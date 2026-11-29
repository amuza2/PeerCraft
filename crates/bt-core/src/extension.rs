//! BEP 10 (Extension Protocol) and BEP 9 (`ut_metadata`) pure-data codecs.
//!
//! Used to download a torrent's `info` dictionary from peers when only a magnet
//! link (info-hash) is known.

use std::collections::BTreeMap;
use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};

use crate::bencode::{self, BencodeError, BencodeValue};
use crate::sha1::{sha1, InfoHash};

/// Extended message sub-id reserved for the BEP 10 extended handshake.
pub const EXTENDED_HANDSHAKE_ID: u8 = 0;
/// The `ut_metadata` id we advertise in our own extended handshake (`m` dictionary).
pub const LOCAL_UT_METADATA_ID: u8 = 1;
/// The `ut_pex` id we advertise in our own extended handshake (`m` dictionary, BEP 11).
pub const LOCAL_UT_PEX_ID: u8 = 2;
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

/// BEP 10 extended handshake payload (subset relevant to BEP 9 & BEP 11).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExtendedHandshake {
    /// Peer's message id for `ut_metadata` (`None` if unsupported or disabled).
    pub ut_metadata: Option<u8>,
    /// Peer's message id for `ut_pex` (`None` if unsupported or disabled).
    pub ut_pex: Option<u8>,
    /// Size of the bencoded `info` dictionary, if the peer has it.
    pub metadata_size: Option<usize>,
    /// Client name/version string (`v`).
    pub client: Option<String>,
}

impl ExtendedHandshake {
    /// Builds our own extended handshake advertising `ut_metadata` (and optionally `ut_pex`).
    pub fn local(metadata_size: Option<usize>) -> Self {
        Self::local_with_pex(metadata_size, true)
    }

    /// Builds our own extended handshake with explicit `ut_pex` advertisement control.
    pub fn local_with_pex(metadata_size: Option<usize>, enable_pex: bool) -> Self {
        Self {
            ut_metadata: Some(LOCAL_UT_METADATA_ID),
            ut_pex: enable_pex.then_some(LOCAL_UT_PEX_ID),
            metadata_size,
            client: Some(concat!("PeerCraft/", env!("CARGO_PKG_VERSION")).to_owned()),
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
        let mut root = BTreeMap::new();
        root.insert(b"m".to_vec(), BencodeValue::Dict(m));
        if let Some(size) = self.metadata_size {
            root.insert(b"metadata_size".to_vec(), BencodeValue::Int(size as i64));
        }
        if let Some(ref v) = self.client {
            root.insert(b"v".to_vec(), BencodeValue::Bytes(v.as_bytes().to_vec()));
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
        let metadata_size = dict
            .get(b"metadata_size".as_slice())
            .and_then(BencodeValue::as_int)
            .and_then(|n| usize::try_from(n).ok());
        let client = dict
            .get(b"v".as_slice())
            .and_then(BencodeValue::as_str)
            .map(str::to_owned);
        Ok(Self {
            ut_metadata,
            ut_pex,
            metadata_size,
            client,
        })
    }
}

/// BEP 11 Peer Exchange (`ut_pex`) compact IPv4/IPv6 message.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PexMessage {
    pub added: Vec<SocketAddrV4>,
    pub added_flags: Vec<u8>,
    pub added6: Vec<SocketAddrV6>,
    pub dropped: Vec<SocketAddrV4>,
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
        }
        if !self.dropped.is_empty() {
            root.insert(
                b"dropped".to_vec(),
                BencodeValue::Bytes(encode_compact_v4(&self.dropped)),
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
        let dropped = dict
            .get(b"dropped".as_slice())
            .and_then(BencodeValue::as_bytes)
            .map(decode_compact_v4)
            .unwrap_or_default();
        Ok(Self {
            added,
            added_flags,
            added6,
            dropped,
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
            metadata_size: Some(31_235),
            client: Some("Test 1.0".to_owned()),
        };
        assert_eq!(ExtendedHandshake::decode(&hs.encode()).unwrap(), hs);

        let disabled = b"d1:md11:ut_metadatai0e6:ut_pexi0eee";
        let decoded = ExtendedHandshake::decode(disabled).unwrap();
        assert_eq!(decoded.ut_metadata, None);
        assert_eq!(decoded.ut_pex, None);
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
            dropped: vec![SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 7), 6889)],
        };
        let encoded = msg.encode();
        let decoded = PexMessage::decode(&encoded).unwrap();
        assert_eq!(decoded, msg);

        // Unknown keys (added6/dropped6) and truncated trailing bytes are gracefully ignored.
        let mut dict = BTreeMap::new();
        dict.insert(
            b"added".to_vec(),
            BencodeValue::Bytes(vec![198, 51, 100, 1, 0x1A, 0xE1, 0xFF, 0xFE]), // 1 valid + 2 truncated
        );
        dict.insert(b"added6".to_vec(), BencodeValue::Bytes(vec![0u8; 18]));
        dict.insert(b"dropped6".to_vec(), BencodeValue::Bytes(vec![0u8; 18]));
        let parsed = PexMessage::decode(&BencodeValue::Dict(dict).encode()).unwrap();
        assert_eq!(
            parsed.added,
            vec![SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 1), 6881)]
        );

        // Non-dict payload returns a clean error.
        assert!(PexMessage::decode(b"i42e").is_err());

        // Round-trip added + added.f + added6 (IPv6 18-byte compact).
        let v6_peer =
            SocketAddrV6::new(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1), 51413, 0, 0);
        let full = PexMessage {
            added: vec![SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 1), 6881)],
            added_flags: vec![PEX_FLAG_SEED],
            added6: vec![v6_peer],
            dropped: vec![SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, 9), 6882)],
        };
        let decoded = PexMessage::decode(&full.encode()).unwrap();
        assert_eq!(decoded, full);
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
