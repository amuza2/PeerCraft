//! Pure-data offline binary-search GeoIP prefix resolver (`PCGEOIP1`).
//!
//! Zero disk I/O and zero external dependencies: callers load `geoip.bin` bytes once at
//! startup and construct a [`GeoIpDb`] via [`GeoIpDb::from_bytes`].
//!
//! # Binary Format (`PCGEOIP1`)
//! All integers are little-endian:
//! - Header (16 bytes): `b"PCGEOIP1"` (8 B) | `v4_count: u32` (4 B) | `v6_count: u32` (4 B)
//! - IPv4 records (`v4_count * 10` bytes): `(start: u32, end: u32, iso2: [u8; 2])`
//! - IPv6 records (`v6_count * 34` bytes): `(start: u128, end: u128, iso2: [u8; 2])`
//!
//! Ranges must satisfy `start <= end`, strict ascending `start` order, and non-overlapping
//! bounds within each table so binary search (`partition_point`) is exact.

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// 8-byte file magic identifying version 1 of PeerCraft's compact GeoIP table.
pub const GEOIP_MAGIC: &[u8; 8] = b"PCGEOIP1";
/// Fixed binary header size in bytes (`magic` + `v4_count` + `v6_count`).
pub const GEOIP_HEADER_LEN: usize = 16;
/// Packed IPv4 record size in bytes (`u32` start + `u32` end + `[u8; 2]` ISO-2).
pub const GEOIP_V4_RECORD_LEN: usize = 10;
/// Packed IPv6 record size in bytes (`u128` start + `u128` end + `[u8; 2]` ISO-2).
pub const GEOIP_V6_RECORD_LEN: usize = 34;

/// Errors returned when parsing or validating a `PCGEOIP1` binary database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GeoIpError {
    /// Input buffer is shorter than the 16-byte `PCGEOIP1` header.
    TruncatedHeader,
    /// Leading 8 bytes do not match [`GEOIP_MAGIC`].
    InvalidMagic,
    /// Record counts overflow address space or do not match the total buffer size.
    LengthMismatch { expected: usize, actual: usize },
    /// A record has `start > end`.
    InvalidRange { index: usize, is_ipv6: bool },
    /// Ranges are not in strictly ascending `start` order (or overlap the previous range).
    UnsortedRange { index: usize, is_ipv6: bool },
    /// Record country code is not two ASCII uppercase letters (`A`..=`Z`).
    InvalidCountryCode { index: usize, is_ipv6: bool },
}

impl fmt::Display for GeoIpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TruncatedHeader => write!(f, "GeoIP database header is truncated (< 16 bytes)"),
            Self::InvalidMagic => write!(f, "GeoIP database magic does not match PCGEOIP1"),
            Self::LengthMismatch { expected, actual } => write!(
                f,
                "GeoIP database length mismatch: expected {expected} bytes, got {actual}"
            ),
            Self::InvalidRange { index, is_ipv6 } => write!(
                f,
                "GeoIP {} record #{index} has start > end",
                if *is_ipv6 { "IPv6" } else { "IPv4" }
            ),
            Self::UnsortedRange { index, is_ipv6 } => write!(
                f,
                "GeoIP {} record #{index} is out of order or overlaps previous range",
                if *is_ipv6 { "IPv6" } else { "IPv4" }
            ),
            Self::InvalidCountryCode { index, is_ipv6 } => write!(
                f,
                "GeoIP {} record #{index} has non-ASCII-uppercase ISO-2 country code",
                if *is_ipv6 { "IPv6" } else { "IPv4" }
            ),
        }
    }
}

impl std::error::Error for GeoIpError {}

/// Resolved location of a peer IP address.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PeerLocation {
    /// Loopback, RFC1918 private, IPv6 ULA (`fc00::/7`), or link-local address.
    Local,
    /// Public IP resolved to a validated two-letter ASCII uppercase ISO 3166-1 alpha-2 code.
    Country([u8; 2]),
}

impl PeerLocation {
    /// Formats the location as PeerCraft's snapshot country string (`"LAN"` or `"US"`, etc.).
    pub fn to_code_string(self) -> String {
        match self {
            Self::Local => "LAN".to_owned(),
            Self::Country(code) => {
                let mut s = String::with_capacity(2);
                s.push(char::from(code[0]));
                s.push(char::from(code[1]));
                s
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IpClass {
    Public,
    Local,
    NonRoutable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct V4Range {
    start: u32,
    end: u32,
    iso2: [u8; 2],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct V6Range {
    start: u128,
    end: u128,
    iso2: [u8; 2],
}

/// Compact in-memory binary-search GeoIP database (`PCGEOIP1`).
#[derive(Debug, Clone, Default)]
pub struct GeoIpDb {
    v4: Vec<V4Range>,
    v6: Vec<V6Range>,
}

impl GeoIpDb {
    /// Parses and validates a `PCGEOIP1` binary payload.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, GeoIpError> {
        if bytes.len() < GEOIP_HEADER_LEN {
            return Err(GeoIpError::TruncatedHeader);
        }
        if &bytes[..8] != GEOIP_MAGIC {
            return Err(GeoIpError::InvalidMagic);
        }

        let v4_count = read_u32_le(bytes, 8)? as usize;
        let v6_count = read_u32_le(bytes, 12)? as usize;

        let v4_bytes =
            v4_count
                .checked_mul(GEOIP_V4_RECORD_LEN)
                .ok_or(GeoIpError::LengthMismatch {
                    expected: usize::MAX,
                    actual: bytes.len(),
                })?;
        let v6_bytes =
            v6_count
                .checked_mul(GEOIP_V6_RECORD_LEN)
                .ok_or(GeoIpError::LengthMismatch {
                    expected: usize::MAX,
                    actual: bytes.len(),
                })?;
        let expected_len = GEOIP_HEADER_LEN
            .checked_add(v4_bytes)
            .and_then(|n| n.checked_add(v6_bytes))
            .ok_or(GeoIpError::LengthMismatch {
                expected: usize::MAX,
                actual: bytes.len(),
            })?;

        if bytes.len() != expected_len {
            return Err(GeoIpError::LengthMismatch {
                expected: expected_len,
                actual: bytes.len(),
            });
        }

        let mut v4 = Vec::with_capacity(v4_count);
        let mut offset = GEOIP_HEADER_LEN;
        let mut prev_v4_end: Option<u32> = None;
        for index in 0..v4_count {
            let start = read_u32_le(bytes, offset)?;
            let end = read_u32_le(bytes, offset + 4)?;
            let iso2 = [bytes[offset + 8], bytes[offset + 9]];
            offset += GEOIP_V4_RECORD_LEN;

            if start > end {
                return Err(GeoIpError::InvalidRange {
                    index,
                    is_ipv6: false,
                });
            }
            if let Some(prev_end) = prev_v4_end {
                if start <= prev_end {
                    return Err(GeoIpError::UnsortedRange {
                        index,
                        is_ipv6: false,
                    });
                }
            }
            if !is_valid_iso2(iso2) {
                return Err(GeoIpError::InvalidCountryCode {
                    index,
                    is_ipv6: false,
                });
            }
            prev_v4_end = Some(end);
            v4.push(V4Range { start, end, iso2 });
        }

        let mut v6 = Vec::with_capacity(v6_count);
        let mut prev_v6_end: Option<u128> = None;
        for index in 0..v6_count {
            let start = read_u128_le(bytes, offset)?;
            let end = read_u128_le(bytes, offset + 16)?;
            let iso2 = [bytes[offset + 32], bytes[offset + 33]];
            offset += GEOIP_V6_RECORD_LEN;

            if start > end {
                return Err(GeoIpError::InvalidRange {
                    index,
                    is_ipv6: true,
                });
            }
            if let Some(prev_end) = prev_v6_end {
                if start <= prev_end {
                    return Err(GeoIpError::UnsortedRange {
                        index,
                        is_ipv6: true,
                    });
                }
            }
            if !is_valid_iso2(iso2) {
                return Err(GeoIpError::InvalidCountryCode {
                    index,
                    is_ipv6: true,
                });
            }
            prev_v6_end = Some(end);
            v6.push(V6Range { start, end, iso2 });
        }

        Ok(Self { v4, v6 })
    }

    /// Number of IPv4 prefix ranges loaded.
    pub fn ipv4_count(&self) -> usize {
        self.v4.len()
    }

    /// Number of IPv6 prefix ranges loaded.
    pub fn ipv6_count(&self) -> usize {
        self.v6.len()
    }

    /// Looks up the two-letter ASCII uppercase ISO-3166-1 alpha-2 country code for `ip`.
    ///
    /// Unwraps IPv4-mapped IPv6 (`::ffff:a.b.c.d`) to IPv4 first, and returns `None` for all
    /// local, private, CGNAT, loopback, link-local, documentation, multicast, broadcast,
    /// unspecified, or unmapped addresses.
    pub fn lookup(&self, ip: IpAddr) -> Option<[u8; 2]> {
        let normalized = unwrap_mapped_ipv4(ip);
        if classify_ip(normalized) != IpClass::Public {
            return None;
        }
        match normalized {
            IpAddr::V4(v4) => {
                let key = u32::from(v4);
                let idx = self.v4.partition_point(|r| r.start <= key);
                let rec = idx.checked_sub(1).and_then(|i| self.v4.get(i))?;
                if rec.start <= key && key <= rec.end && is_valid_iso2(rec.iso2) {
                    Some(rec.iso2)
                } else {
                    None
                }
            }
            IpAddr::V6(v6) => {
                let key = u128::from(v6);
                let idx = self.v6.partition_point(|r| r.start <= key);
                let rec = idx.checked_sub(1).and_then(|i| self.v6.get(i))?;
                if rec.start <= key && key <= rec.end && is_valid_iso2(rec.iso2) {
                    Some(rec.iso2)
                } else {
                    None
                }
            }
        }
    }

    /// Resolves `ip` to [`PeerLocation::Local`], [`PeerLocation::Country`], or `None`.
    pub fn resolve(&self, ip: IpAddr) -> Option<PeerLocation> {
        resolve_peer_location(Some(self), ip)
    }
}

/// Resolves `ip` against an optional [`GeoIpDb`].
///
/// Even when `db` is `None`, local network addresses (loopback, RFC1918, IPv6 ULA, and
/// link-local) resolve to [`PeerLocation::Local`], while non-routable and unknown public
/// addresses return `None` (never guessed).
pub fn resolve_peer_location(db: Option<&GeoIpDb>, ip: IpAddr) -> Option<PeerLocation> {
    let normalized = unwrap_mapped_ipv4(ip);
    match classify_ip(normalized) {
        IpClass::Local => Some(PeerLocation::Local),
        IpClass::NonRoutable => None,
        IpClass::Public => db
            .and_then(|d| d.lookup(normalized))
            .map(PeerLocation::Country),
    }
}

/// Formats `resolve_peer_location(db, ip)` into PeerCraft's peer snapshot country code
/// (`"LAN"`, 2-letter ISO code, or `"--"` when unknown/unloaded).
pub fn resolve_country_code(db: Option<&GeoIpDb>, ip: IpAddr) -> String {
    match resolve_peer_location(db, ip) {
        Some(loc) => loc.to_code_string(),
        None => "--".to_owned(),
    }
}

fn unwrap_mapped_ipv4(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
        IpAddr::V4(v4) => IpAddr::V4(v4),
    }
}

fn classify_ip(ip: IpAddr) -> IpClass {
    match ip {
        IpAddr::V4(v4) => classify_ipv4(v4),
        IpAddr::V6(v6) => classify_ipv6(v6),
    }
}

fn classify_ipv4(v4: Ipv4Addr) -> IpClass {
    if v4.is_loopback() || v4.is_private() || v4.is_link_local() {
        return IpClass::Local;
    }
    let [a, b, ..] = v4.octets();
    let is_cgnat = a == 100 && (b & 0b1100_0000) == 64; // 100.64.0.0/10
    if is_cgnat
        || v4.is_documentation()
        || v4.is_multicast()
        || v4.is_broadcast()
        || v4.is_unspecified()
    {
        return IpClass::NonRoutable;
    }
    IpClass::Public
}

fn classify_ipv6(v6: Ipv6Addr) -> IpClass {
    let segs = v6.segments();
    let is_ula = (segs[0] & 0xfe00) == 0xfc00; // fc00::/7
    let is_link_local = (segs[0] & 0xffc0) == 0xfe80; // fe80::/10
    if v6.is_loopback() || is_ula || is_link_local {
        return IpClass::Local;
    }
    let is_documentation = segs[0] == 0x2001 && segs[1] == 0x0db8; // 2001:db8::/32
    if v6.is_unspecified() || v6.is_multicast() || is_documentation {
        return IpClass::NonRoutable;
    }
    IpClass::Public
}

fn is_valid_iso2(code: [u8; 2]) -> bool {
    code[0].is_ascii_uppercase() && code[1].is_ascii_uppercase()
}

fn read_u32_le(bytes: &[u8], offset: usize) -> Result<u32, GeoIpError> {
    let slice = bytes
        .get(offset..offset + 4)
        .ok_or(GeoIpError::TruncatedHeader)?;
    let arr: [u8; 4] = slice.try_into().map_err(|_| GeoIpError::TruncatedHeader)?;
    Ok(u32::from_le_bytes(arr))
}

fn read_u128_le(bytes: &[u8], offset: usize) -> Result<u128, GeoIpError> {
    let slice = bytes
        .get(offset..offset + 16)
        .ok_or(GeoIpError::TruncatedHeader)?;
    let arr: [u8; 16] = slice.try_into().map_err(|_| GeoIpError::TruncatedHeader)?;
    Ok(u128::from_le_bytes(arr))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode_db(
        v4: &[(Ipv4Addr, Ipv4Addr, [u8; 2])],
        v6: &[(Ipv6Addr, Ipv6Addr, [u8; 2])],
    ) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(GEOIP_MAGIC);
        out.extend_from_slice(&(v4.len() as u32).to_le_bytes());
        out.extend_from_slice(&(v6.len() as u32).to_le_bytes());
        for &(s, e, iso2) in v4 {
            out.extend_from_slice(&u32::from(s).to_le_bytes());
            out.extend_from_slice(&u32::from(e).to_le_bytes());
            out.extend_from_slice(&iso2);
        }
        for &(s, e, iso2) in v6 {
            out.extend_from_slice(&u128::from(s).to_le_bytes());
            out.extend_from_slice(&u128::from(e).to_le_bytes());
            out.extend_from_slice(&iso2);
        }
        out
    }

    #[test]
    fn resolves_ipv4_start_middle_end_and_gaps() {
        let raw = encode_db(
            &[
                (
                    Ipv4Addr::new(1, 1, 1, 0),
                    Ipv4Addr::new(1, 1, 1, 255),
                    *b"AU",
                ),
                (
                    Ipv4Addr::new(8, 8, 8, 0),
                    Ipv4Addr::new(8, 8, 8, 255),
                    *b"US",
                ),
                (
                    Ipv4Addr::new(41, 96, 0, 0),
                    Ipv4Addr::new(41, 111, 255, 255),
                    *b"DZ",
                ),
            ],
            &[],
        );
        let db = GeoIpDb::from_bytes(&raw).expect("valid db");
        assert_eq!(db.ipv4_count(), 3);
        assert_eq!(db.ipv6_count(), 0);

        // Start, middle, end of range
        assert_eq!(
            db.lookup(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 0))),
            Some(*b"US")
        );
        assert_eq!(
            db.lookup(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))),
            Some(*b"US")
        );
        assert_eq!(
            db.lookup(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 255))),
            Some(*b"US")
        );
        assert_eq!(
            db.lookup(IpAddr::V4(Ipv4Addr::new(41, 100, 1, 1))),
            Some(*b"DZ")
        );

        // Gaps before, between, and after ranges return None
        assert_eq!(db.lookup(IpAddr::V4(Ipv4Addr::new(1, 1, 0, 255))), None);
        assert_eq!(db.lookup(IpAddr::V4(Ipv4Addr::new(1, 1, 2, 0))), None);
        assert_eq!(db.lookup(IpAddr::V4(Ipv4Addr::new(8, 8, 7, 255))), None);
        assert_eq!(db.lookup(IpAddr::V4(Ipv4Addr::new(8, 8, 9, 0))), None);
        assert_eq!(db.lookup(IpAddr::V4(Ipv4Addr::new(200, 1, 2, 3))), None);
    }

    #[test]
    fn resolves_ipv6_and_unwraps_ipv4_mapped_ipv6() {
        let v6_start: Ipv6Addr = "2606:4700::".parse().expect("v6");
        let v6_end: Ipv6Addr = "2606:4700:ffff:ffff:ffff:ffff:ffff:ffff"
            .parse()
            .expect("v6");
        let raw = encode_db(
            &[(
                Ipv4Addr::new(8, 8, 8, 0),
                Ipv4Addr::new(8, 8, 8, 255),
                *b"US",
            )],
            &[(v6_start, v6_end, *b"CA")],
        );
        let db = GeoIpDb::from_bytes(&raw).expect("valid db");
        assert_eq!(db.ipv6_count(), 1);

        let v6_mid: Ipv6Addr = "2606:4700:4700::1111".parse().expect("v6");
        let v6_miss: Ipv6Addr = "2001:4860:4860::8888".parse().expect("v6");
        assert_eq!(db.lookup(IpAddr::V6(v6_start)), Some(*b"CA"));
        assert_eq!(db.lookup(IpAddr::V6(v6_mid)), Some(*b"CA"));
        assert_eq!(db.lookup(IpAddr::V6(v6_end)), Some(*b"CA"));
        assert_eq!(db.lookup(IpAddr::V6(v6_miss)), None);

        // IPv4-mapped IPv6 unwraps cleanly to IPv4 lookup
        let mapped: Ipv6Addr = "::ffff:8.8.8.8".parse().expect("mapped");
        assert_eq!(db.lookup(IpAddr::V6(mapped)), Some(*b"US"));
        assert_eq!(
            db.resolve(IpAddr::V6(mapped)),
            Some(PeerLocation::Country(*b"US"))
        );

        let mapped_lan: Ipv6Addr = "::ffff:192.168.1.42".parse().expect("mapped lan");
        assert_eq!(db.lookup(IpAddr::V6(mapped_lan)), None);
        assert_eq!(
            db.resolve(IpAddr::V6(mapped_lan)),
            Some(PeerLocation::Local)
        );
    }

    #[test]
    fn special_ipv4_and_ipv6_ranges_override_broad_db_entries() {
        // Broad catch-all ranges covering the entire IPv4 and IPv6 space.
        let raw = encode_db(
            &[(
                Ipv4Addr::new(0, 0, 0, 0),
                Ipv4Addr::new(255, 255, 255, 255),
                *b"US",
            )],
            &[(Ipv6Addr::UNSPECIFIED, Ipv6Addr::from(u128::MAX), *b"DE")],
        );
        let db = GeoIpDb::from_bytes(&raw).expect("valid broad db");

        // Local IPv4 -> lookup() is None, resolve() is Local ("LAN")
        for ip in [
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5)),
            IpAddr::V4(Ipv4Addr::new(172, 16, 4, 2)),
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1)),
            IpAddr::V4(Ipv4Addr::new(169, 254, 10, 20)),
        ] {
            assert_eq!(db.lookup(ip), None, "expected None lookup for {ip}");
            assert_eq!(
                db.resolve(ip),
                Some(PeerLocation::Local),
                "expected Local for {ip}"
            );
            assert_eq!(resolve_country_code(Some(&db), ip), "LAN");
        }

        // Non-routable IPv4 (CGNAT, documentation, multicast, broadcast, unspecified) -> None ("--")
        for ip in [
            IpAddr::V4(Ipv4Addr::new(100, 64, 0, 1)),
            IpAddr::V4(Ipv4Addr::new(100, 127, 255, 254)),
            IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)),
            IpAddr::V4(Ipv4Addr::new(198, 51, 100, 42)),
            IpAddr::V4(Ipv4Addr::new(203, 0, 113, 9)),
            IpAddr::V4(Ipv4Addr::new(224, 0, 0, 251)),
            IpAddr::V4(Ipv4Addr::BROADCAST),
            IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        ] {
            assert_eq!(db.lookup(ip), None, "expected None lookup for {ip}");
            assert_eq!(db.resolve(ip), None, "expected None resolve for {ip}");
            assert_eq!(resolve_country_code(Some(&db), ip), "--");
        }

        // Public neighbor just outside CGNAT (100.63.255.255 and 100.128.0.0) IS public
        assert_eq!(
            db.lookup(IpAddr::V4(Ipv4Addr::new(100, 63, 255, 255))),
            Some(*b"US")
        );
        assert_eq!(
            db.lookup(IpAddr::V4(Ipv4Addr::new(100, 128, 0, 0))),
            Some(*b"US")
        );

        // Local IPv6 (::1, ULA fc00::/7, link-local fe80::/10) -> Local ("LAN")
        for s in ["::1", "fc00::1", "fd12:3456:789a::1", "fe80::1", "febf::1"] {
            let ip: IpAddr = IpAddr::V6(s.parse().expect("v6"));
            assert_eq!(db.lookup(ip), None, "expected None lookup for {ip}");
            assert_eq!(
                db.resolve(ip),
                Some(PeerLocation::Local),
                "expected Local for {ip}"
            );
        }

        // Non-routable IPv6 (::, multicast ff00::/8, documentation 2001:db8::/32) -> None ("--")
        for s in ["::", "ff02::1", "2001:db8::1", "2001:db8:abcd::42"] {
            let ip: IpAddr = IpAddr::V6(s.parse().expect("v6"));
            assert_eq!(db.lookup(ip), None, "expected None lookup for {ip}");
            assert_eq!(db.resolve(ip), None, "expected None resolve for {ip}");
        }

        // Without any DB loaded: local is still LAN, public is strictly "--" (never guessed)
        assert_eq!(
            resolve_country_code(None, IpAddr::V4(Ipv4Addr::LOCALHOST)),
            "LAN"
        );
        assert_eq!(
            resolve_country_code(None, IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))),
            "--"
        );
    }

    #[test]
    fn rejects_corrupt_truncated_unsorted_and_invalid_binary_inputs() {
        // Truncated header
        assert_eq!(
            GeoIpDb::from_bytes(b"PCGEO").unwrap_err(),
            GeoIpError::TruncatedHeader
        );

        // Wrong magic
        let mut bad_magic = encode_db(&[], &[]);
        bad_magic[7] = b'2';
        assert_eq!(
            GeoIpDb::from_bytes(&bad_magic).unwrap_err(),
            GeoIpError::InvalidMagic
        );

        // Truncated body / trailing bytes
        let valid = encode_db(
            &[(
                Ipv4Addr::new(1, 0, 0, 0),
                Ipv4Addr::new(1, 0, 0, 255),
                *b"AU",
            )],
            &[],
        );
        assert!(matches!(
            GeoIpDb::from_bytes(&valid[..valid.len() - 1]),
            Err(GeoIpError::LengthMismatch { .. })
        ));
        let mut trailing = valid.clone();
        trailing.push(0);
        assert!(matches!(
            GeoIpDb::from_bytes(&trailing),
            Err(GeoIpError::LengthMismatch { .. })
        ));

        // start > end
        let inverted = encode_db(
            &[(
                Ipv4Addr::new(8, 8, 8, 10),
                Ipv4Addr::new(8, 8, 8, 1),
                *b"US",
            )],
            &[],
        );
        assert_eq!(
            GeoIpDb::from_bytes(&inverted).unwrap_err(),
            GeoIpError::InvalidRange {
                index: 0,
                is_ipv6: false
            }
        );

        // Unsorted / overlapping ranges
        let unsorted = encode_db(
            &[
                (
                    Ipv4Addr::new(8, 8, 8, 0),
                    Ipv4Addr::new(8, 8, 8, 255),
                    *b"US",
                ),
                (
                    Ipv4Addr::new(1, 1, 1, 0),
                    Ipv4Addr::new(1, 1, 1, 255),
                    *b"AU",
                ),
            ],
            &[],
        );
        assert_eq!(
            GeoIpDb::from_bytes(&unsorted).unwrap_err(),
            GeoIpError::UnsortedRange {
                index: 1,
                is_ipv6: false
            }
        );

        let overlapping = encode_db(
            &[
                (
                    Ipv4Addr::new(8, 8, 8, 0),
                    Ipv4Addr::new(8, 8, 8, 20),
                    *b"US",
                ),
                (
                    Ipv4Addr::new(8, 8, 8, 15),
                    Ipv4Addr::new(8, 8, 8, 30),
                    *b"CA",
                ),
            ],
            &[],
        );
        assert_eq!(
            GeoIpDb::from_bytes(&overlapping).unwrap_err(),
            GeoIpError::UnsortedRange {
                index: 1,
                is_ipv6: false
            }
        );

        // Non-uppercase ISO-2 code
        let bad_iso = encode_db(
            &[(
                Ipv4Addr::new(8, 8, 8, 0),
                Ipv4Addr::new(8, 8, 8, 255),
                *b"us",
            )],
            &[],
        );
        assert_eq!(
            GeoIpDb::from_bytes(&bad_iso).unwrap_err(),
            GeoIpError::InvalidCountryCode {
                index: 0,
                is_ipv6: false
            }
        );
    }
}
