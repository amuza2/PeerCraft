//! BEP 10 (Extension Protocol), BEP 9 (`ut_metadata`), BEP 11 (`ut_pex`), and BEP 55
//! (`ut_holepunch`) pure-data codecs.
//!
//! Used for magnet metadata exchange, peer exchange, and uTP NAT hole-punching signaling.

use std::collections::BTreeMap;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

use crate::bencode::{self, BencodeError, BencodeValue};
use crate::sha1::{sha1, InfoHash};

/// Extended message sub-id reserved for the BEP 10 extended handshake.
pub const EXTENDED_HANDSHAKE_ID: u8 = 0;
/// The `ut_metadata` id we advertise in our own extended handshake (`m` dictionary).
pub const LOCAL_UT_METADATA_ID: u8 = 1;
/// The `ut_pex` id we advertise in our own extended handshake (`m` dictionary, BEP 11).
pub const LOCAL_UT_PEX_ID: u8 = 2;
/// The `ut_holepunch` id we advertise in our own extended handshake (`m` dictionary, BEP 55).
pub const LOCAL_UT_HOLEPUNCH_ID: u8 = 3;
/// BEP 55 wire frame length for IPv4 messages.
pub const HOLEPUNCH_IPV4_LEN: usize = 12;
/// BEP 55 wire frame length for IPv6 messages.
pub const HOLEPUNCH_IPV6_LEN: usize = 24;
/// BEP 11 `added.f` bit indicating the peer is a seeder (upload-only).
pub const PEX_FLAG_SEED: u8 = 0x02;
/// BEP 9 metadata piece size (16 KiB).
pub const METADATA_PIECE_SIZE: usize = 16 * 1024;
/// Safety cap on accepted metadata size.
pub const MAX_METADATA_SIZE: usize = 16 * 1024 * 1024;

/// Errors from decoding extension messages or assembling metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExtensionError {
    Bencode(BencodeError),
    InvalidMessage(&'static str),
    InvalidMetadataSize(usize),
    UnexpectedPiece(u32),
    InvalidPieceLength {
        piece: u32,
        expected: usize,
        actual: usize,
    },
    Incomplete,
    HashMismatch,
}

impl fmt::Display for ExtensionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bencode(e) => write!(f, "extension bencode error: {e}"),
            Self::InvalidMessage(why) => write!(f, "invalid extension message: {why}"),
            Self::InvalidMetadataSize(n) => write!(f, "invalid metadata size: {n} bytes"),
            Self::UnexpectedPiece(p) => write!(f, "unexpected metadata piece #{p}"),
            Self::InvalidPieceLength {
                piece,
                expected,
                actual,
            } => write!(
                f,
                "metadata piece #{piece} has length {actual}, expected {expected}"
            ),
            Self::Incomplete => write!(f, "metadata is incomplete"),
            Self::HashMismatch => write!(f, "metadata SHA-1 does not match info-hash"),
        }
    }
}

impl std::error::Error for ExtensionError {}

impl From<BencodeError> for ExtensionError {
    fn from(value: BencodeError) -> Self {
        Self::Bencode(value)
    }
}

/// BEP 55 `ut_holepunch` error codes (`err_code` big-endian `u32`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u32)]
pub enum HolepunchErrorCode {
    /// `0x01`: target endpoint is invalid or unknown to the relay.
    NoSuchPeer = 0x01,
    /// `0x02`: relay is not currently connected to the target peer.
    NotConnected = 0x02,
    /// `0x03`: target peer does not support the `ut_holepunch` extension.
    NoSupport = 0x03,
    /// `0x04`: target endpoint belongs to the requesting peer itself.
    NoSelf = 0x04,
}

impl HolepunchErrorCode {
    pub const fn as_u32(self) -> u32 {
        self as u32
    }

    pub const fn from_u32(code: u32) -> Option<Self> {
        match code {
            0x01 => Some(Self::NoSuchPeer),
            0x02 => Some(Self::NotConnected),
            0x03 => Some(Self::NoSupport),
            0x04 => Some(Self::NoSelf),
            _ => None,
        }
    }
}

impl fmt::Display for HolepunchErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoSuchPeer => write!(f, "NoSuchPeer (1)"),
            Self::NotConnected => write!(f, "NotConnected (2)"),
            Self::NoSupport => write!(f, "NoSupport (3)"),
            Self::NoSelf => write!(f, "NoSelf (4)"),
        }
    }
}

/// Errors from decoding a BEP 55 `ut_holepunch` binary frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HolepunchError {
    InvalidLength { expected: usize, actual: usize },
    UnknownMessageType(u8),
    UnknownAddrType(u8),
    UnknownErrorCode(u32),
}

impl fmt::Display for HolepunchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLength { expected, actual } => write!(
                f,
                "invalid ut_holepunch frame length: expected {expected} bytes, got {actual}"
            ),
            Self::UnknownMessageType(t) => write!(f, "unknown ut_holepunch msg_type: 0x{t:02x}"),
            Self::UnknownAddrType(t) => write!(f, "unknown ut_holepunch addr_type: 0x{t:02x}"),
            Self::UnknownErrorCode(c) => write!(f, "unknown ut_holepunch err_code: 0x{c:08x}"),
        }
    }
}

impl std::error::Error for HolepunchError {}

/// BEP 55 `ut_holepunch` fixed-size message (`12` bytes IPv4 / `24` bytes IPv6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HolepunchMessage {
    /// `0x00`: Ask an introducer to relay `Connect` messages between requester and target.
    Rendezvous(SocketAddr),
    /// `0x01`: Instruct a peer to initiate a simultaneous outbound uTP connection to `SocketAddr`.
    Connect(SocketAddr),
    /// `0x02`: Relay error returned to the requester of a failed `Rendezvous`.
    Error {
        addr: SocketAddr,
        code: HolepunchErrorCode,
    },
}

impl HolepunchMessage {
    /// Encodes the message into its fixed BEP 55 wire representation
    /// (`12` bytes for IPv4, `24` bytes for IPv6).
    pub fn encode(&self) -> Vec<u8> {
        let (msg_type, addr, err_code) = match *self {
            Self::Rendezvous(addr) => (0x00u8, addr, 0u32),
            Self::Connect(addr) => (0x01u8, addr, 0u32),
            Self::Error { addr, code } => (0x02u8, addr, code.as_u32()),
        };

        match addr {
            SocketAddr::V4(v4) => {
                let mut out = Vec::with_capacity(HOLEPUNCH_IPV4_LEN);
                out.push(msg_type);
                out.push(0x00u8);
                out.extend_from_slice(&v4.ip().octets());
                out.extend_from_slice(&v4.port().to_be_bytes());
                out.extend_from_slice(&err_code.to_be_bytes());
                out
            }
            SocketAddr::V6(v6) => {
                let mut out = Vec::with_capacity(HOLEPUNCH_IPV6_LEN);
                out.push(msg_type);
                out.push(0x01u8);
                out.extend_from_slice(&v6.ip().octets());
                out.extend_from_slice(&v6.port().to_be_bytes());
                out.extend_from_slice(&err_code.to_be_bytes());
                out
            }
        }
    }

    /// Strictly decodes a BEP 55 wire frame, rejecting truncated, oversized, or malformed frames.
    pub fn decode(payload: &[u8]) -> Result<Self, HolepunchError> {
        let Some(&msg_type) = payload.first() else {
            return Err(HolepunchError::InvalidLength {
                expected: HOLEPUNCH_IPV4_LEN,
                actual: 0,
            });
        };
        let Some(&addr_type) = payload.get(1) else {
            return Err(HolepunchError::InvalidLength {
                expected: HOLEPUNCH_IPV4_LEN,
                actual: payload.len(),
            });
        };

        let (addr, err_code) = match addr_type {
            0x00 => {
                if payload.len() != HOLEPUNCH_IPV4_LEN {
                    return Err(HolepunchError::InvalidLength {
                        expected: HOLEPUNCH_IPV4_LEN,
                        actual: payload.len(),
                    });
                }
                let ip = Ipv4Addr::new(payload[2], payload[3], payload[4], payload[5]);
                let port = u16::from_be_bytes([payload[6], payload[7]]);
                let err_code =
                    u32::from_be_bytes([payload[8], payload[9], payload[10], payload[11]]);
                (SocketAddr::new(IpAddr::V4(ip), port), err_code)
            }
            0x01 => {
                if payload.len() != HOLEPUNCH_IPV6_LEN {
                    return Err(HolepunchError::InvalidLength {
                        expected: HOLEPUNCH_IPV6_LEN,
                        actual: payload.len(),
                    });
                }
                let mut octets = [0u8; 16];
                octets.copy_from_slice(&payload[2..18]);
                let ip = Ipv6Addr::from(octets);
                let port = u16::from_be_bytes([payload[18], payload[19]]);
                let err_code =
                    u32::from_be_bytes([payload[20], payload[21], payload[22], payload[23]]);
                (SocketAddr::new(IpAddr::V6(ip), port), err_code)
            }
            other => return Err(HolepunchError::UnknownAddrType(other)),
        };

        match msg_type {
            0x00 => Ok(Self::Rendezvous(addr)),
            0x01 => Ok(Self::Connect(addr)),
            0x02 => {
                let code = HolepunchErrorCode::from_u32(err_code)
                    .ok_or(HolepunchError::UnknownErrorCode(err_code))?;
                Ok(Self::Error { addr, code })
            }
            other => Err(HolepunchError::UnknownMessageType(other)),
        }
    }
}

/// BEP 10 extended handshake payload (subset relevant to BEP 9, BEP 11 & BEP 55).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExtendedHandshake {
    /// Peer's message id for `ut_metadata` (`None` if unsupported or disabled).
    pub ut_metadata: Option<u8>,
    /// Peer's message id for `ut_pex` (`None` if unsupported or disabled).
    pub ut_pex: Option<u8>,
    /// Peer's message id for `ut_holepunch` (`None` if unsupported or disabled).
    pub ut_holepunch: Option<u8>,
    /// Size of the bencoded `info` dictionary, if the peer has it.
    pub metadata_size: Option<usize>,
    /// Client name/version string (`v`).
    pub client: Option<String>,
    /// Peer-observed external IP address of the local client (`yourip`, 4 or 16 bytes, BEP 10).
    pub yourip: Option<IpAddr>,
}

impl ExtendedHandshake {
    /// Builds our own extended handshake advertising `ut_metadata` (and `ut_pex`).
    pub fn local(metadata_size: Option<usize>) -> Self {
        Self::local_with_pex(metadata_size, true)
    }

    /// Builds our own extended handshake with explicit `ut_pex` advertisement control.
    pub fn local_with_pex(metadata_size: Option<usize>, enable_pex: bool) -> Self {
        Self::local_with_extensions(metadata_size, enable_pex, false)
    }

    /// Builds our own extended handshake with explicit `ut_pex` and `ut_holepunch` advertisement control.
    pub fn local_with_extensions(
        metadata_size: Option<usize>,
        enable_pex: bool,
        enable_holepunch: bool,
    ) -> Self {
        Self {
            ut_metadata: Some(LOCAL_UT_METADATA_ID),
            ut_pex: enable_pex.then_some(LOCAL_UT_PEX_ID),
            ut_holepunch: enable_holepunch.then_some(LOCAL_UT_HOLEPUNCH_ID),
            metadata_size,
            client: Some(concat!("PeerCraft/", env!("CARGO_PKG_VERSION")).to_owned()),
            yourip: None,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut m = BTreeMap::new();
        if let Some(id) = self.ut_metadata {
            m.insert(b"ut_metadata".to_vec(), BencodeValue::Int(i64::from(id)));
        }
        if let Some(id) = self.ut_pex {
            m.insert(b"ut_pex".to_vec(), BencodeValue::Int(i64::from(id)));
        }
        if let Some(id) = self.ut_holepunch {
            m.insert(b"ut_holepunch".to_vec(), BencodeValue::Int(i64::from(id)));
        }
        let mut root = BTreeMap::new();
        root.insert(b"m".to_vec(), BencodeValue::Dict(m));
        if let Some(size) = self.metadata_size {
            root.insert(b"metadata_size".to_vec(), BencodeValue::Int(size as i64));
        }
        if let Some(ref v) = self.client {
            root.insert(b"v".to_vec(), BencodeValue::Bytes(v.as_bytes().to_vec()));
        }
        if let Some(ip) = self.yourip {
            let bytes = match ip {
                IpAddr::V4(v4) => v4.octets().to_vec(),
                IpAddr::V6(v6) => v6.octets().to_vec(),
            };
            root.insert(b"yourip".to_vec(), BencodeValue::Bytes(bytes));
        }
        BencodeValue::Dict(root).encode()
    }

    pub fn decode(payload: &[u8]) -> Result<Self, ExtensionError> {
        let (val, _) = bencode::decode_prefix(payload)?;
        let dict = val.as_dict().ok_or(ExtensionError::InvalidMessage(
            "extended handshake is not a dictionary",
        ))?;
        let m_dict = dict.get(b"m".as_slice()).and_then(BencodeValue::as_dict);
        // BEP 10: an id of 0 means the extension is disabled.
        let ut_metadata = m_dict
            .and_then(|m| m.get(b"ut_metadata".as_slice()))
            .and_then(BencodeValue::as_int)
            .and_then(|id| u8::try_from(id).ok())
            .filter(|&id| id != 0);
        let ut_pex = m_dict
            .and_then(|m| m.get(b"ut_pex".as_slice()))
            .and_then(BencodeValue::as_int)
            .and_then(|id| u8::try_from(id).ok())
            .filter(|&id| id != 0);
        let ut_holepunch = m_dict
            .and_then(|m| m.get(b"ut_holepunch".as_slice()))
            .and_then(BencodeValue::as_int)
            .and_then(|id| u8::try_from(id).ok())
            .filter(|&id| id != 0);
        let metadata_size = dict
            .get(b"metadata_size".as_slice())
            .and_then(BencodeValue::as_int)
            .and_then(|n| usize::try_from(n).ok());
        let client = dict
            .get(b"v".as_slice())
            .and_then(BencodeValue::as_str)
            .map(str::to_owned);
        let yourip = dict
            .get(b"yourip".as_slice())
            .and_then(BencodeValue::as_bytes)
            .and_then(|bytes| match bytes.len() {
                4 => Some(IpAddr::V4(Ipv4Addr::new(
                    bytes[0], bytes[1], bytes[2], bytes[3],
                ))),
                16 => <[u8; 16]>::try_from(bytes)
                    .ok()
                    .map(|octets| IpAddr::V6(Ipv6Addr::from(octets))),
                _ => None,
            });
        Ok(Self {
            ut_metadata,
            ut_pex,
            ut_holepunch,
            metadata_size,
            client,
            yourip,
        })
    }
}

/// BEP 11 Peer Exchange (`ut_pex`) compact IPv4/IPv6 message.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PexMessage {
    pub added: Vec<SocketAddrV4>,
    pub added_flags: Vec<u8>,
    pub added6: Vec<SocketAddrV6>,
    pub added6_flags: Vec<u8>,
    pub dropped: Vec<SocketAddrV4>,
    pub dropped6: Vec<SocketAddrV6>,
}

impl PexMessage {
    pub fn encode(&self) -> Vec<u8> {
        let mut root = BTreeMap::new();
        if !self.added.is_empty() {
            root.insert(
                b"added".to_vec(),
                BencodeValue::Bytes(encode_compact_v4(&self.added)),
            );
            let mut flags = self.added_flags.clone();
            flags.resize(self.added.len(), 0);
            root.insert(b"added.f".to_vec(), BencodeValue::Bytes(flags));
        }
        if !self.added6.is_empty() {
            root.insert(
                b"added6".to_vec(),
                BencodeValue::Bytes(encode_compact_v6(&self.added6)),
            );
            let mut flags6 = self.added6_flags.clone();
            flags6.resize(self.added6.len(), 0);
            root.insert(b"added6.f".to_vec(), BencodeValue::Bytes(flags6));
        }
        if !self.dropped.is_empty() {
            root.insert(
                b"dropped".to_vec(),
                BencodeValue::Bytes(encode_compact_v4(&self.dropped)),
            );
        }
        if !self.dropped6.is_empty() {
            root.insert(
                b"dropped6".to_vec(),
                BencodeValue::Bytes(encode_compact_v6(&self.dropped6)),
            );
        }
        BencodeValue::Dict(root).encode()
    }

    pub fn decode(payload: &[u8]) -> Result<Self, ExtensionError> {
        let (val, _) = bencode::decode_prefix(payload)?;
        let dict = val.as_dict().ok_or(ExtensionError::InvalidMessage(
            "ut_pex message is not a dictionary",
        ))?;
        let added = dict
            .get(b"added".as_slice())
            .and_then(BencodeValue::as_bytes)
            .map(decode_compact_v4)
            .unwrap_or_default();
        let added_flags = dict
            .get(b"added.f".as_slice())
            .and_then(BencodeValue::as_bytes)
            .map(<[u8]>::to_vec)
            .unwrap_or_default();
        let added6 = dict
            .get(b"added6".as_slice())
            .and_then(BencodeValue::as_bytes)
            .map(decode_compact_v6)
            .unwrap_or_default();
        let added6_flags = dict
            .get(b"added6.f".as_slice())
            .and_then(BencodeValue::as_bytes)
            .map(<[u8]>::to_vec)
            .unwrap_or_default();
        let dropped = dict
            .get(b"dropped".as_slice())
            .and_then(BencodeValue::as_bytes)
            .map(decode_compact_v4)
            .unwrap_or_default();
        let dropped6 = dict
            .get(b"dropped6".as_slice())
            .and_then(BencodeValue::as_bytes)
            .map(decode_compact_v6)
            .unwrap_or_default();
        Ok(Self {
            added,
            added_flags,
            added6,
            added6_flags,
            dropped,
            dropped6,
        })
    }
}

fn encode_compact_v4(peers: &[SocketAddrV4]) -> Vec<u8> {
    let mut out = Vec::with_capacity(peers.len() * 6);
    for p in peers {
        out.extend_from_slice(&p.ip().octets());
        out.extend_from_slice(&p.port().to_be_bytes());
    }
    out
}

fn decode_compact_v4(bytes: &[u8]) -> Vec<SocketAddrV4> {
    bytes
        .as_chunks::<6>()
        .0
        .iter()
        .filter_map(|chunk| {
            let ip = Ipv4Addr::new(chunk[0], chunk[1], chunk[2], chunk[3]);
            let port = u16::from_be_bytes([chunk[4], chunk[5]]);
            if port == 0 || ip.is_unspecified() {
                None
            } else {
                Some(SocketAddrV4::new(ip, port))
            }
        })
        .collect()
}

fn encode_compact_v6(peers: &[SocketAddrV6]) -> Vec<u8> {
    let mut out = Vec::with_capacity(peers.len() * 18);
    for p in peers {
        out.extend_from_slice(&p.ip().octets());
        out.extend_from_slice(&p.port().to_be_bytes());
    }
    out
}

fn decode_compact_v6(bytes: &[u8]) -> Vec<SocketAddrV6> {
    bytes
        .as_chunks::<18>()
        .0
        .iter()
        .filter_map(|chunk| {
            let mut octets = [0u8; 16];
            octets.copy_from_slice(&chunk[..16]);
            let ip = Ipv6Addr::from(octets);
            let port = u16::from_be_bytes([chunk[16], chunk[17]]);
            if port == 0 || ip.is_unspecified() {
                None
            } else {
                Some(SocketAddrV6::new(ip, port, 0, 0))
            }
        })
        .collect()
}

/// BEP 9 `ut_metadata` message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetadataMessage {
    Request {
        piece: u32,
    },
    Data {
        piece: u32,
        total_size: usize,
        data: Vec<u8>,
    },
    Reject {
        piece: u32,
    },
}

impl MetadataMessage {
    /// Builds a BEP 9 `data` (msg_type 1) or `reject` (msg_type 2) reply for an incoming
    /// `request` (msg_type 0) against the raw bencoded `info` dictionary bytes.
    pub fn reply_for_request(raw_info: &[u8], piece: u32) -> Self {
        if raw_info.is_empty() {
            return Self::Reject { piece };
        }
        let Some(start) = (piece as usize).checked_mul(METADATA_PIECE_SIZE) else {
            return Self::Reject { piece };
        };
        if start >= raw_info.len() {
            return Self::Reject { piece };
        }
        let end = start
            .saturating_add(METADATA_PIECE_SIZE)
            .min(raw_info.len());
        Self::Data {
            piece,
            total_size: raw_info.len(),
            data: raw_info[start..end].to_vec(),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let (msg_type, piece, total_size) = match self {
            Self::Request { piece } => (0, *piece, None),
            Self::Data {
                piece, total_size, ..
            } => (1, *piece, Some(*total_size)),
            Self::Reject { piece } => (2, *piece, None),
        };
        let mut d = BTreeMap::new();
        d.insert(b"msg_type".to_vec(), BencodeValue::Int(msg_type));
        d.insert(b"piece".to_vec(), BencodeValue::Int(i64::from(piece)));
        if let Some(total) = total_size {
            d.insert(b"total_size".to_vec(), BencodeValue::Int(total as i64));
        }
        let mut out = BencodeValue::Dict(d).encode();
        if let Self::Data { data, .. } = self {
            out.extend_from_slice(data);
        }
        out
    }

    pub fn decode(payload: &[u8]) -> Result<Self, ExtensionError> {
        let (val, consumed) = bencode::decode_prefix(payload)?;
        let dict = val.as_dict().ok_or(ExtensionError::InvalidMessage(
            "ut_metadata message is not a dictionary",
        ))?;
        let msg_type = dict
            .get(b"msg_type".as_slice())
            .and_then(BencodeValue::as_int)
            .ok_or(ExtensionError::InvalidMessage("missing msg_type"))?;
        let piece = dict
            .get(b"piece".as_slice())
            .and_then(BencodeValue::as_int)
            .and_then(|p| u32::try_from(p).ok())
            .ok_or(ExtensionError::InvalidMessage("missing or invalid piece"))?;
        match msg_type {
            0 => Ok(Self::Request { piece }),
            1 => {
                let total_size = dict
                    .get(b"total_size".as_slice())
                    .and_then(BencodeValue::as_int)
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or(ExtensionError::InvalidMessage("missing total_size"))?;
                Ok(Self::Data {
                    piece,
                    total_size,
                    data: payload[consumed..].to_vec(),
                })
            }
            2 => Ok(Self::Reject { piece }),
            _ => Err(ExtensionError::InvalidMessage("unknown msg_type")),
        }
    }
}

/// Collects BEP 9 metadata pieces and verifies the result against the info-hash.
#[derive(Debug, Clone)]
pub struct MetadataAssembler {
    info_hash: InfoHash,
    total_size: usize,
    pieces: Vec<Option<Vec<u8>>>,
}

impl MetadataAssembler {
    pub fn new(info_hash: InfoHash, total_size: usize) -> Result<Self, ExtensionError> {
        if total_size == 0 || total_size > MAX_METADATA_SIZE {
            return Err(ExtensionError::InvalidMetadataSize(total_size));
        }
        let n = total_size.div_ceil(METADATA_PIECE_SIZE);
        Ok(Self {
            info_hash,
            total_size,
            pieces: vec![None; n],
        })
    }

    pub const fn total_size(&self) -> usize {
        self.total_size
    }

    pub fn num_pieces(&self) -> usize {
        self.pieces.len()
    }

    /// Expected byte length of metadata piece `piece` (the last one may be shorter).
    pub fn expected_piece_len(&self, piece: u32) -> Option<usize> {
        let idx = piece as usize;
        if idx >= self.pieces.len() {
            return None;
        }
        let start = idx * METADATA_PIECE_SIZE;
        Some((self.total_size - start).min(METADATA_PIECE_SIZE))
    }

    pub fn missing_pieces(&self) -> Vec<u32> {
        self.pieces
            .iter()
            .enumerate()
            .filter(|(_, p)| p.is_none())
            .map(|(i, _)| i as u32)
            .collect()
    }

    pub fn insert(&mut self, piece: u32, data: Vec<u8>) -> Result<(), ExtensionError> {
        let expected = self
            .expected_piece_len(piece)
            .ok_or(ExtensionError::UnexpectedPiece(piece))?;
        if data.len() != expected {
            return Err(ExtensionError::InvalidPieceLength {
                piece,
                expected,
                actual: data.len(),
            });
        }
        if let Some(slot) = self.pieces.get_mut(piece as usize) {
            *slot = Some(data);
        }
        Ok(())
    }

    pub fn is_complete(&self) -> bool {
        self.pieces.iter().all(Option::is_some)
    }

    /// Concatenates all pieces and verifies SHA-1 == info-hash.
    pub fn finish(self) -> Result<Vec<u8>, ExtensionError> {
        let mut out = Vec::with_capacity(self.total_size);
        for piece in self.pieces {
            out.extend_from_slice(&piece.ok_or(ExtensionError::Incomplete)?);
        }
        if InfoHash::new(sha1(&out)) != self.info_hash {
            return Err(ExtensionError::HashMismatch);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extended_handshake_roundtrip_and_disabled_id() {
        let hs = ExtendedHandshake {
            ut_metadata: Some(3),
            ut_pex: Some(2),
            ut_holepunch: Some(4),
            metadata_size: Some(31_235),
            client: Some("Test 1.0".to_owned()),
            yourip: Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 42))),
        };
        assert_eq!(ExtendedHandshake::decode(&hs.encode()).unwrap(), hs);

        let hs_v6 = ExtendedHandshake {
            yourip: Some(IpAddr::V6(Ipv6Addr::new(
                0x2001, 0xdb8, 0, 0, 0, 0, 0, 0x42,
            ))),
            ..ExtendedHandshake::default()
        };
        assert_eq!(ExtendedHandshake::decode(&hs_v6.encode()).unwrap(), hs_v6);

        let disabled = b"d1:md12:ut_holepunchi0e11:ut_metadatai0e6:ut_pexi0ee6:yourip3:abce";
        let decoded = ExtendedHandshake::decode(disabled).unwrap();
        assert_eq!(decoded.ut_metadata, None);
        assert_eq!(decoded.ut_pex, None);
        assert_eq!(decoded.ut_holepunch, None);
        assert_eq!(decoded.yourip, None);
    }

    #[test]
    fn pex_message_roundtrip_and_malformed_handling() {
        let msg = PexMessage {
            added: vec![
                SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 10), 6881),
                SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, 42), 51413),
            ],
            added_flags: vec![0x00, PEX_FLAG_SEED],
            added6: Vec::new(),
            added6_flags: Vec::new(),
            dropped: vec![SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 7), 6889)],
            dropped6: Vec::new(),
        };
        let encoded = msg.encode();
        let decoded = PexMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);

        // Unspecified IPv6 entries and truncated trailing bytes are gracefully ignored.
        let mut dict = BTreeMap::new();
        dict.insert(
            b"added".to_vec(),
            BencodeValue::Bytes(vec![198, 51, 100, 1, 0x1A, 0xE1, 0xFF, 0xFE]), // 1 valid + 2 truncated
        );
        dict.insert(b"added6".to_vec(), BencodeValue::Bytes(vec![0u8; 20]));
        dict.insert(b"dropped6".to_vec(), BencodeValue::Bytes(vec![0u8; 20]));
        let parsed = PexMessage::decode(&BencodeValue::Dict(dict).encode()).unwrap();
        assert_eq!(
            parsed.added,
            vec![SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 1), 6881)]
        );
        assert!(parsed.added6.is_empty());
        assert!(parsed.dropped6.is_empty());

        // Non-dict payload returns a clean error.
        assert!(PexMessage::decode(b"i42e").is_err());

        // Round-trip added + added.f + dropped + added6 + added6.f + dropped6 (IPv6 18-byte compact).
        let v6_peer_1 =
            SocketAddrV6::new(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1), 51413, 0, 0);
        let v6_peer_2 =
            SocketAddrV6::new(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 2), 6881, 0, 0);
        let v6_dropped =
            SocketAddrV6::new(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 9), 6889, 0, 0);
        let full = PexMessage {
            added: vec![SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 1), 6881)],
            added_flags: vec![PEX_FLAG_SEED],
            added6: vec![v6_peer_1, v6_peer_2],
            added6_flags: vec![PEX_FLAG_SEED, 0x00],
            dropped: vec![SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, 9), 6882)],
            dropped6: vec![v6_dropped],
        };
        let encoded_full = full.encode();
        let decoded = PexMessage::decode(&encoded_full).unwrap();
        assert_eq!(decoded, full);
        // Verify wire dictionary contains `added6.f` and `dropped6` keys.
        let wire = bencode::decode(&encoded_full).unwrap();
        let wire_dict = wire.as_dict().unwrap();
        assert_eq!(
            wire_dict
                .get(b"added6.f".as_slice())
                .and_then(BencodeValue::as_bytes),
            Some([PEX_FLAG_SEED, 0x00].as_slice())
        );
        assert_eq!(
            wire_dict
                .get(b"dropped6".as_slice())
                .and_then(BencodeValue::as_bytes)
                .map(<[u8]>::len),
            Some(18)
        );
    }

    #[test]
    fn metadata_messages_roundtrip() {
        let msgs = [
            MetadataMessage::Request { piece: 2 },
            MetadataMessage::Reject { piece: 7 },
            MetadataMessage::Data {
                piece: 1,
                total_size: 20_000,
                data: vec![9u8; 3_616],
            },
        ];
        for msg in msgs {
            assert_eq!(MetadataMessage::decode(&msg.encode()).unwrap(), msg);
        }
    }

    #[test]
    fn assembler_verifies_info_hash() {
        let metadata: Vec<u8> = (0..20_000u32).map(|i| (i % 253) as u8).collect();
        let hash = InfoHash::new(sha1(&metadata));

        let mut asm = MetadataAssembler::new(hash, metadata.len()).unwrap();
        assert_eq!(asm.num_pieces(), 2);
        assert_eq!(
            asm.expected_piece_len(1),
            Some(20_000 - METADATA_PIECE_SIZE)
        );
        assert!(asm.insert(1, vec![0u8; 10]).is_err());
        asm.insert(0, metadata[..METADATA_PIECE_SIZE].to_vec())
            .unwrap();
        asm.insert(1, metadata[METADATA_PIECE_SIZE..].to_vec())
            .unwrap();
        assert!(asm.is_complete());
        assert_eq!(asm.finish().unwrap(), metadata);

        let mut bad = MetadataAssembler::new(InfoHash::new([0u8; 20]), 4).unwrap();
        bad.insert(0, vec![1, 2, 3, 4]).unwrap();
        assert_eq!(bad.finish(), Err(ExtensionError::HashMismatch));
    }
}
