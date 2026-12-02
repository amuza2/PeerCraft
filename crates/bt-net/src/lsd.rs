//! BEP 14 Local Peer Discovery (LSD) multicast framing, parsing, and UDP socket wrapper.
//!
//! Uses IPv4 multicast group `239.192.152.143:6771` with HTTP-over-UDP `BT-SEARCH`
//! announcements to discover peers on the local machine and LAN.

use std::collections::hash_map::RandomState;
use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bt_core::{normalize_ip, InfoHash};
use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use tokio::net::UdpSocket;

use crate::WireCounters;

/// BEP 14 IPv4 multicast group address (`239.192.152.143`).
pub const LSD_MULTICAST_V4: Ipv4Addr = Ipv4Addr::new(239, 192, 152, 143);

/// BEP 14 IPv6 site-local multicast group address (`ff15::efc0:988f`).
pub const LSD_MULTICAST_V6: Ipv6Addr = Ipv6Addr::new(0xff15, 0, 0, 0, 0, 0, 0xefc0, 0x988f);

/// BEP 14 UDP multicast port (`6771`).
pub const LSD_PORT: u16 = 6771;

/// BEP 14 IPv4 multicast destination socket address (`239.192.152.143:6771`).
pub const LSD_MULTICAST_ADDR_V4: SocketAddrV4 = SocketAddrV4::new(LSD_MULTICAST_V4, LSD_PORT);

/// BEP 14 IPv6 multicast destination socket address (`[ff15::efc0:988f]:6771`).
pub const LSD_MULTICAST_ADDR_V6: SocketAddrV6 = SocketAddrV6::new(LSD_MULTICAST_V6, LSD_PORT, 0, 0);

/// Recommended BEP 14 periodic re-announce interval (`5 minutes`).
pub const LSD_ANNOUNCE_INTERVAL: Duration = Duration::from_secs(300);

/// Minimum spacing between consecutive multi-torrent LSD broadcasts (`1 second`).
pub const LSD_MIN_SPACING: Duration = Duration::from_secs(1);

const REQUEST_LINE: &str = "BT-SEARCH * HTTP/1.1";

static COOKIE_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Errors returned while parsing a BEP 14 `BT-SEARCH` datagram.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LsdError {
    InvalidUtf8,
    MissingTerminator,
    InvalidRequestLine,
    MalformedHeader,
    MissingHost,
    MissingPort,
    InvalidPort,
    MissingInfoHash,
    InvalidInfoHash,
}

impl fmt::Display for LsdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidUtf8 => write!(f, "LSD packet is not valid UTF-8"),
            Self::MissingTerminator => write!(f, "LSD packet missing CRLFCRLF terminator"),
            Self::InvalidRequestLine => write!(f, "LSD packet missing `BT-SEARCH * HTTP/1.1`"),
            Self::MalformedHeader => write!(f, "LSD packet contains malformed header line"),
            Self::MissingHost => write!(f, "LSD packet missing `Host` header"),
            Self::MissingPort => write!(f, "LSD packet missing `Port` header"),
            Self::InvalidPort => write!(f, "LSD packet contains invalid `Port` value"),
            Self::MissingInfoHash => write!(f, "LSD packet contains no `Infohash` headers"),
            Self::InvalidInfoHash => {
                write!(f, "LSD packet contains invalid 40-char hex `Infohash`")
            }
        }
    }
}

impl std::error::Error for LsdError {}

/// Parsed BEP 14 local peer announcement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LsdAnnouncement {
    /// Discovered peer socket address (`src_addr.ip()` combined with advertised `Port`).
    pub peer_addr: SocketAddr,
    /// Advertised TCP listening port (`1..=65535`).
    pub port: u16,
    /// Deduplicated list of info-hashes advertised in this packet.
    pub info_hashes: Vec<InfoHash>,
    /// Optional BEP 14 sender cookie used for self-broadcast filtering.
    pub cookie: Option<String>,
}

/// Generates a random 16-character lowercase hex cookie for BEP 14 self-filtering.
pub fn generate_lsd_cookie() -> String {
    let mut hasher = RandomState::new().build_hasher();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    hasher.write_u128(nanos);
    hasher.write_u32(std::process::id());
    hasher.write_u64(COOKIE_COUNTER.fetch_add(1, Ordering::Relaxed));
    format!("{:016x}", hasher.finish())
}

/// Formats a BEP 14 `BT-SEARCH` IPv4 multicast announcement for a single torrent.
pub fn format_announce(listen_port: u16, info_hash: InfoHash, cookie: &str) -> Vec<u8> {
    format_announce_multi(listen_port, &[info_hash], cookie)
}

/// Formats a BEP 14 `BT-SEARCH` IPv4 multicast announcement for one or more torrents.
pub fn format_announce_multi(listen_port: u16, info_hashes: &[InfoHash], cookie: &str) -> Vec<u8> {
    format_announce_for_host(
        &LSD_MULTICAST_ADDR_V4.to_string(),
        listen_port,
        info_hashes,
        cookie,
    )
}

/// Formats a BEP 14 `BT-SEARCH` IPv6 multicast announcement (`[ff15::efc0:988f]:6771`) for a single torrent.
pub fn format_announce_v6(listen_port: u16, info_hash: InfoHash, cookie: &str) -> Vec<u8> {
    format_announce_multi_v6(listen_port, &[info_hash], cookie)
}

/// Formats a BEP 14 `BT-SEARCH` IPv6 multicast announcement (`[ff15::efc0:988f]:6771`) for one or more torrents.
pub fn format_announce_multi_v6(
    listen_port: u16,
    info_hashes: &[InfoHash],
    cookie: &str,
) -> Vec<u8> {
    format_announce_for_host(
        &LSD_MULTICAST_ADDR_V6.to_string(),
        listen_port,
        info_hashes,
        cookie,
    )
}

fn format_announce_for_host(
    host: &str,
    listen_port: u16,
    info_hashes: &[InfoHash],
    cookie: &str,
) -> Vec<u8> {
    let mut msg = String::with_capacity(128 + info_hashes.len() * 52);
    msg.push_str(REQUEST_LINE);
    msg.push_str("\r\nHost: ");
    msg.push_str(host);
    msg.push_str("\r\nPort: ");
    msg.push_str(&listen_port.to_string());
    msg.push_str("\r\n");
    for ih in info_hashes {
        msg.push_str("Infohash: ");
        msg.push_str(&ih.to_hex());
        msg.push_str("\r\n");
    }
    if !cookie.is_empty() {
        msg.push_str("cookie: ");
        msg.push_str(cookie);
        msg.push_str("\r\n");
    }
    msg.push_str("\r\n");
    msg.into_bytes()
}

/// Parses an incoming BEP 14 `BT-SEARCH` packet.
///
/// Returns `Ok(None)` when the packet's `cookie` matches `own_cookie` so local
/// self-broadcasts are ignored cleanly. Returns `Ok(Some(..))` with the sender's
/// IP combined with the advertised `Port` header for each valid `Infohash` line.
pub fn parse_announce(
    data: &[u8],
    src_addr: SocketAddr,
    own_cookie: Option<&str>,
) -> Result<Option<LsdAnnouncement>, LsdError> {
    let text = std::str::from_utf8(data).map_err(|_| LsdError::InvalidUtf8)?;
    let (header_block, _rest) = text
        .split_once("\r\n\r\n")
        .ok_or(LsdError::MissingTerminator)?;

    let mut lines = header_block.split("\r\n");
    let first = lines.next().ok_or(LsdError::InvalidRequestLine)?;
    if first != REQUEST_LINE {
        return Err(LsdError::InvalidRequestLine);
    }

    let mut has_host = false;
    let mut port: Option<u16> = None;
    let mut info_hashes: Vec<InfoHash> = Vec::new();
    let mut cookie: Option<String> = None;

    for line in lines {
        let (raw_name, raw_val) = line.split_once(':').ok_or(LsdError::MalformedHeader)?;
        let name = raw_name.trim();
        let val = raw_val.trim();

        if name.eq_ignore_ascii_case("host") {
            if val.is_empty() {
                return Err(LsdError::MalformedHeader);
            }
            has_host = true;
        } else if name.eq_ignore_ascii_case("port") {
            if port.is_some() {
                return Err(LsdError::InvalidPort);
            }
            let parsed: u16 = val.parse().map_err(|_| LsdError::InvalidPort)?;
            if parsed == 0 {
                return Err(LsdError::InvalidPort);
            }
            port = Some(parsed);
        } else if name.eq_ignore_ascii_case("infohash") {
            let ih = InfoHash::from_hex(val).map_err(|_| LsdError::InvalidInfoHash)?;
            if !info_hashes.contains(&ih) {
                info_hashes.push(ih);
            }
        } else if name.eq_ignore_ascii_case("cookie") && !val.is_empty() {
            cookie = Some(val.to_owned());
        }
    }

    if !has_host {
        return Err(LsdError::MissingHost);
    }
    let port = port.ok_or(LsdError::MissingPort)?;
    if info_hashes.is_empty() {
        return Err(LsdError::MissingInfoHash);
    }

    if let (Some(mine), Some(theirs)) = (own_cookie, cookie.as_deref()) {
        if !mine.is_empty() && mine == theirs {
            return Ok(None);
        }
    }

    Ok(Some(LsdAnnouncement {
        peer_addr: SocketAddr::new(normalize_ip(src_addr.ip()), port),
        port,
        info_hashes,
        cookie,
    }))
}

/// Async BEP 14 dual-stack multicast UDP socket (`239.192.152.143:6771` + optional
/// `[ff15::efc0:988f]:6771`) with `SO_REUSEADDR` (+ `SO_REUSEPORT` on Unix) and multicast loopback.
pub struct LsdSocket {
    socket: UdpSocket,
    multicast_addr: SocketAddrV4,
    socket_v6: Option<UdpSocket>,
    multicast_addr_v6: SocketAddrV6,
    cookie: String,
}

impl LsdSocket {
    /// Binds `0.0.0.0:6771` (`239.192.152.143`) and attempts to bind a paired IPv6-only
    /// `[::]:6771` (`ff15::efc0:988f`) multicast socket. If the host has no IPv6 multicast
    /// route or IPv6 is disabled, gracefully continues with IPv4-only LSD.
    pub fn bind() -> std::io::Result<Self> {
        let mut lsd = Self::bind_on(
            SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, LSD_PORT),
            LSD_MULTICAST_ADDR_V4,
        )?;
        lsd.socket_v6 = bind_lsd_v6_socket(
            SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, LSD_PORT, 0, 0),
            LSD_MULTICAST_ADDR_V6,
        )
        .ok();
        Ok(lsd)
    }

    /// Binds a custom IPv4 socket address and joins `multicast_addr` (IPv4-only).
    pub fn bind_on(bind_addr: SocketAddrV4, multicast_addr: SocketAddrV4) -> std::io::Result<Self> {
        let sock = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
        sock.set_reuse_address(true)?;
        #[cfg(unix)]
        sock.set_reuse_port(true)?;
        sock.set_nonblocking(true)?;
        sock.bind(&SockAddr::from(bind_addr))?;

        // Join on all interfaces (`0.0.0.0`); fall back to loopback (`127.0.0.1`) on hosts
        // without an active default route so same-machine discovery still works.
        if sock
            .join_multicast_v4(multicast_addr.ip(), &Ipv4Addr::UNSPECIFIED)
            .is_err()
        {
            sock.join_multicast_v4(multicast_addr.ip(), &Ipv4Addr::LOCALHOST)?;
        }
        sock.set_multicast_loop_v4(true)?;
        let _ = sock.set_multicast_ttl_v4(1);

        let std_udp: std::net::UdpSocket = sock.into();
        let socket = UdpSocket::from_std(std_udp)?;
        Ok(Self {
            socket,
            multicast_addr,
            socket_v6: None,
            multicast_addr_v6: LSD_MULTICAST_ADDR_V6,
            cookie: generate_lsd_cookie(),
        })
    }

    /// Returns `true` when IPv6 multicast `[ff15::efc0:988f]:6771` is also active.
    pub fn has_ipv6(&self) -> bool {
        self.socket_v6.is_some()
    }

    /// Returns this socket's random BEP 14 cookie used to filter self-broadcasts.
    pub fn cookie(&self) -> &str {
        &self.cookie
    }

    /// Broadcasts a BEP 14 `BT-SEARCH` packet for `info_hash` and `listen_port` on IPv4
    /// (and IPv6 site-local multicast when active).
    pub async fn announce(
        &self,
        listen_port: u16,
        info_hash: InfoHash,
        wire: Option<&WireCounters>,
    ) -> std::io::Result<usize> {
        let packet_v4 = format_announce(listen_port, info_hash, &self.cookie);
        let mut total_sent = self.socket.send_to(&packet_v4, self.multicast_addr).await?;
        if let Some(ref sock_v6) = self.socket_v6 {
            let packet_v6 = format_announce_v6(listen_port, info_hash, &self.cookie);
            // Ignore transient IPv6 multicast route errors so IPv4 LSD continues unaffected.
            if let Ok(n6) = sock_v6.send_to(&packet_v6, self.multicast_addr_v6).await {
                total_sent += n6;
            }
        }
        if let Some(w) = wire {
            w.record_tx(total_sent as u64);
        }
        Ok(total_sent)
    }

    /// Receives the next datagram from either the IPv4 or IPv6 multicast group.
    ///
    /// Returns `Ok(None)` for self-broadcasts (matching our own cookie) or malformed packets
    /// so transient LAN UDP noise never interrupts the listener loop.
    pub async fn recv(
        &self,
        wire: Option<&WireCounters>,
    ) -> std::io::Result<Option<LsdAnnouncement>> {
        let mut buf_v4 = [0u8; 2048];
        let mut buf_v6 = [0u8; 2048];
        let (data, src_addr) = if let Some(ref sock_v6) = self.socket_v6 {
            tokio::select! {
                res = self.socket.recv_from(&mut buf_v4) => {
                    let (len, src) = res?;
                    (&buf_v4[..len], src)
                }
                res = sock_v6.recv_from(&mut buf_v6) => {
                    let (len, src) = res?;
                    (&buf_v6[..len], src)
                }
            }
        } else {
            let (len, src) = self.socket.recv_from(&mut buf_v4).await?;
            (&buf_v4[..len], src)
        };
        if let Some(w) = wire {
            w.record_rx(data.len() as u64);
        }
        match parse_announce(data, src_addr, Some(&self.cookie)) {
            Ok(ann) => Ok(ann),
            Err(_) => Ok(None),
        }
    }
}

fn bind_lsd_v6_socket(
    bind_addr: SocketAddrV6,
    multicast_addr: SocketAddrV6,
) -> std::io::Result<UdpSocket> {
    let sock = Socket::new(Domain::IPV6, Type::DGRAM, Some(Protocol::UDP))?;
    sock.set_only_v6(true)?;
    sock.set_reuse_address(true)?;
    #[cfg(unix)]
    sock.set_reuse_port(true)?;
    sock.set_nonblocking(true)?;
    sock.bind(&SockAddr::from(bind_addr))?;
    if sock.join_multicast_v6(multicast_addr.ip(), 0).is_err() {
        sock.join_multicast_v6(multicast_addr.ip(), 1)?;
    }
    sock.set_multicast_loop_v6(true)?;
    let _ = sock.set_multicast_hops_v6(1);
    let std_udp: std::net::UdpSocket = sock.into();
    UdpSocket::from_std(std_udp)
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    use bt_core::InfoHash;

    use super::{
        format_announce, format_announce_multi, generate_lsd_cookie, parse_announce,
        LsdAnnouncement, LsdError, LsdSocket,
    };

    #[test]
    fn formats_bep14_bt_search_packet_and_roundtrips() {
        let ih = InfoHash::new([0xab; 20]);
        let cookie = "deadbeef01234567";
        let raw = format_announce(51413, ih, cookie);
        let text = std::str::from_utf8(&raw).expect("valid utf8");

        assert_eq!(
            text,
            concat!(
                "BT-SEARCH * HTTP/1.1\r\n",
                "Host: 239.192.152.143:6771\r\n",
                "Port: 51413\r\n",
                "Infohash: abababababababababababababababababababab\r\n",
                "cookie: deadbeef01234567\r\n",
                "\r\n",
            )
        );

        let src = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 42)), 6771);
        let parsed = parse_announce(&raw, src, Some("othercookie9999"))
            .expect("valid packet")
            .expect("not filtered");
        assert_eq!(
            parsed,
            LsdAnnouncement {
                peer_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 42)), 51413),
                port: 51413,
                info_hashes: vec![ih],
                cookie: Some(cookie.to_owned()),
            }
        );
    }

    #[test]
    fn parses_multi_infohash_packet_with_uppercase_hex_and_deduplicates() {
        let ih1 = InfoHash::new([0x12; 20]);
        let ih2 = InfoHash::new([0xef; 20]);
        let raw = format_announce_multi(6881, &[ih1, ih2], "c0ffee1234");
        let src = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 15)), 49152);
        let parsed = parse_announce(&raw, src, Some("different"))
            .expect("valid multi-infohash packet")
            .expect("not filtered");
        assert_eq!(
            parsed.peer_addr,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 15)), 6881)
        );
        assert_eq!(parsed.info_hashes, vec![ih1, ih2]);

        // Also accept uppercase hex infohashes, mixed header casing, and duplicate entries.
        let upper_pkt = format!(
            "BT-SEARCH * HTTP/1.1\r\n\
             host: 239.192.152.143:6771\r\n\
             PORT: 6889\r\n\
             INFOHASH: {}\r\n\
             Infohash: {}\r\n\
             Infohash: {}\r\n\
             Cookie: peer-abc\r\n\r\n",
            ih1.to_hex().to_uppercase(),
            ih1.to_hex(),
            ih2.to_hex().to_uppercase(),
        );
        let parsed_upper = parse_announce(upper_pkt.as_bytes(), src, Some("mine"))
            .expect("valid uppercase packet")
            .expect("not filtered");
        assert_eq!(parsed_upper.port, 6889);
        assert_eq!(
            parsed_upper.peer_addr,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 15)), 6889)
        );
        assert_eq!(parsed_upper.info_hashes, vec![ih1, ih2]);
        assert_eq!(parsed_upper.cookie.as_deref(), Some("peer-abc"));
    }

    #[test]
    fn filters_self_broadcast_matching_own_cookie() {
        let ih = InfoHash::new([0x33; 20]);
        let my_cookie = generate_lsd_cookie();
        assert_eq!(my_cookie.len(), 16);
        let raw = format_announce(51413, ih, &my_cookie);
        let src = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 6771);

        let filtered = parse_announce(&raw, src, Some(&my_cookie)).expect("parse ok");
        assert!(
            filtered.is_none(),
            "packet matching own cookie must be ignored"
        );

        let other_cookie = generate_lsd_cookie();
        assert_ne!(my_cookie, other_cookie);
        let accepted = parse_announce(&raw, src, Some(&other_cookie)).expect("parse ok");
        assert!(accepted.is_some());
    }

    #[test]
    fn rejects_malformed_lsd_packets() {
        let src = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 0, 9)), 6771);
        let valid_ih = InfoHash::new([0x55; 20]).to_hex();

        // Invalid UTF-8
        assert_eq!(
            parse_announce(&[0xff, 0xfe, 0x00], src, None),
            Err(LsdError::InvalidUtf8)
        );

        // Missing CRLFCRLF terminator
        assert_eq!(
            parse_announce(
                format!(
                    "BT-SEARCH * HTTP/1.1\r\nHost: 239.192.152.143:6771\r\nPort: 6881\r\nInfohash: {valid_ih}\r\n"
                )
                .as_bytes(),
                src,
                None
            ),
            Err(LsdError::MissingTerminator)
        );

        // Wrong request line
        assert_eq!(
            parse_announce(
                format!(
                    "GET / HTTP/1.1\r\nHost: 239.192.152.143:6771\r\nPort: 6881\r\nInfohash: {valid_ih}\r\n\r\n"
                )
                .as_bytes(),
                src,
                None
            ),
            Err(LsdError::InvalidRequestLine)
        );

        // Missing Host header
        assert_eq!(
            parse_announce(
                format!("BT-SEARCH * HTTP/1.1\r\nPort: 6881\r\nInfohash: {valid_ih}\r\n\r\n")
                    .as_bytes(),
                src,
                None
            ),
            Err(LsdError::MissingHost)
        );

        // Missing Port header
        assert_eq!(
            parse_announce(
                format!(
                    "BT-SEARCH * HTTP/1.1\r\nHost: 239.192.152.143:6771\r\nInfohash: {valid_ih}\r\n\r\n"
                )
                .as_bytes(),
                src,
                None
            ),
            Err(LsdError::MissingPort)
        );

        // Zero or non-numeric port
        assert_eq!(
            parse_announce(
                format!(
                    "BT-SEARCH * HTTP/1.1\r\nHost: 239.192.152.143:6771\r\nPort: 0\r\nInfohash: {valid_ih}\r\n\r\n"
                )
                .as_bytes(),
                src,
                None
            ),
            Err(LsdError::InvalidPort)
        );
        assert_eq!(
            parse_announce(
                format!(
                    "BT-SEARCH * HTTP/1.1\r\nHost: 239.192.152.143:6771\r\nPort: abc\r\nInfohash: {valid_ih}\r\n\r\n"
                )
                .as_bytes(),
                src,
                None
            ),
            Err(LsdError::InvalidPort)
        );

        // Missing Infohash header
        assert_eq!(
            parse_announce(
                b"BT-SEARCH * HTTP/1.1\r\nHost: 239.192.152.143:6771\r\nPort: 6881\r\n\r\n",
                src,
                None
            ),
            Err(LsdError::MissingInfoHash)
        );

        // Malformed Infohash (too short / non-hex)
        assert_eq!(
            parse_announce(
                b"BT-SEARCH * HTTP/1.1\r\nHost: 239.192.152.143:6771\r\nPort: 6881\r\nInfohash: 1234\r\n\r\n",
                src,
                None
            ),
            Err(LsdError::InvalidInfoHash)
        );

        // Malformed header without colon
        assert_eq!(
            parse_announce(
                format!(
                    "BT-SEARCH * HTTP/1.1\r\nHost: 239.192.152.143:6771\r\nBadLine\r\nPort: 6881\r\nInfohash: {valid_ih}\r\n\r\n"
                )
                .as_bytes(),
                src,
                None
            ),
            Err(LsdError::MalformedHeader)
        );
    }

    #[tokio::test]
    async fn allows_concurrent_binds_on_multicast_port_6771() {
        let sock_a = LsdSocket::bind().expect("first LsdSocket bind on 0.0.0.0:6771");
        let sock_b = LsdSocket::bind().expect("second concurrent LsdSocket bind on 0.0.0.0:6771");
        assert_ne!(sock_a.cookie(), sock_b.cookie());
    }

    #[test]
    fn formats_and_parses_ipv6_lsd_and_normalizes_ipv4_mapped_source() {
        use std::net::Ipv6Addr;

        let ih = InfoHash::new([0xcd; 20]);
        let raw = super::format_announce_v6(51413, ih, "v6cookie12345678");
        let text = std::str::from_utf8(&raw).expect("valid utf8");
        assert!(text.contains("Host: [ff15::efc0:988f]:6771\r\n"));

        let v6_src = SocketAddr::new(IpAddr::V6(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1)), 6771);
        let parsed = parse_announce(&raw, v6_src, Some("other"))
            .expect("valid v6 packet")
            .expect("not self");
        assert_eq!(
            parsed.peer_addr,
            SocketAddr::new(
                IpAddr::V6(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1)),
                51413
            )
        );
        assert_eq!(parsed.info_hashes, vec![ih]);

        // IPv4-mapped IPv6 source normalizes to IPv4.
        let mapped_src = SocketAddr::new(
            IpAddr::V6(Ipv4Addr::new(192, 168, 1, 55).to_ipv6_mapped()),
            6771,
        );
        let parsed_mapped = parse_announce(&raw, mapped_src, Some("other"))
            .expect("valid mapped packet")
            .expect("not self");
        assert_eq!(
            parsed_mapped.peer_addr,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 55)), 51413)
        );
    }
}
