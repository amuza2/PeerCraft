//! BEP 3 Peer Wire Protocol framing, handshake, and pure peer state machine.

use std::fmt;
use std::net::{IpAddr, SocketAddr};

use crate::bitfield::Bitfield;
use crate::sha1::InfoHash;

/// Protocol identifier string for BEP 3 handshakes.
pub const PROTOCOL_STRING: &[u8; 19] = b"BitTorrent protocol";

/// Fixed length of a BEP 3 handshake message.
pub const HANDSHAKE_LEN: usize = 68;

/// Reserved-byte flag (`reserved[5] & 0x10`) advertising BEP 10 extension protocol support.
pub const EXTENSION_PROTOCOL_FLAG: u8 = 0x10;

/// BEP 10 extended message id on the peer wire.
pub const EXTENDED_MESSAGE_ID: u8 = 20;

/// 20-byte peer identifier.
pub type PeerId = [u8; 20];

/// Normalizes IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) to their canonical `IpAddr::V4` form.
pub fn normalize_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
        v4 => v4,
    }
}

/// Normalizes a socket address by converting any IPv4-mapped IPv6 IP to IPv4 while preserving the port.
pub fn normalize_socket_addr(addr: SocketAddr) -> SocketAddr {
    SocketAddr::new(normalize_ip(addr.ip()), addr.port())
}

/// BEP 3 68-byte peer handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Handshake {
    pub reserved: [u8; 8],
    pub info_hash: InfoHash,
    pub peer_id: PeerId,
}

/// Errors encountered decoding handshakes or peer wire messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerWireError {
    InvalidHandshakeLength(usize),
    InvalidProtocolHeader,
    IncompleteFrame,
    UnknownMessageId(u8),
    InvalidPayloadLength {
        id: u8,
        expected: usize,
        actual: usize,
    },
}

impl fmt::Display for PeerWireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidHandshakeLength(n) => {
                write!(f, "invalid handshake length: expected 68, got {n}")
            }
            Self::InvalidProtocolHeader => write!(f, "invalid BitTorrent protocol header"),
            Self::IncompleteFrame => write!(f, "incomplete peer wire message frame"),
            Self::UnknownMessageId(id) => write!(f, "unknown peer message id: {id}"),
            Self::InvalidPayloadLength {
                id,
                expected,
                actual,
            } => write!(
                f,
                "invalid payload length for message {id}: expected {expected}, got {actual}"
            ),
        }
    }
}

impl std::error::Error for PeerWireError {}

impl Handshake {
    pub const fn new(info_hash: InfoHash, peer_id: PeerId) -> Self {
        Self {
            reserved: [0, 0, 0, 0, 0, EXTENSION_PROTOCOL_FLAG, 0, 0],
            info_hash,
            peer_id,
        }
    }

    /// Returns `true` if the handshake advertises BEP 10 extension protocol support.
    pub const fn supports_extensions(&self) -> bool {
        self.reserved[5] & EXTENSION_PROTOCOL_FLAG != 0
    }

    pub fn encode(&self) -> [u8; HANDSHAKE_LEN] {
        let mut buf = [0u8; HANDSHAKE_LEN];
        buf[0] = 19;
        buf[1..20].copy_from_slice(PROTOCOL_STRING);
        buf[20..28].copy_from_slice(&self.reserved);
        buf[28..48].copy_from_slice(self.info_hash.as_bytes());
        buf[48..68].copy_from_slice(&self.peer_id);
        buf
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, PeerWireError> {
        if bytes.len() != HANDSHAKE_LEN {
            return Err(PeerWireError::InvalidHandshakeLength(bytes.len()));
        }
        if bytes[0] != 19 || &bytes[1..20] != PROTOCOL_STRING {
            return Err(PeerWireError::InvalidProtocolHeader);
        }
        let mut reserved = [0u8; 8];
        reserved.copy_from_slice(&bytes[20..28]);
        let mut hash = [0u8; 20];
        hash.copy_from_slice(&bytes[28..48]);
        let mut peer_id = [0u8; 20];
        peer_id.copy_from_slice(&bytes[48..68]);
        Ok(Self {
            reserved,
            info_hash: InfoHash::new(hash),
            peer_id,
        })
    }
}

/// BEP 3 + BEP 5 (Port) peer wire messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerMessage {
    KeepAlive,
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have(u32),
    Bitfield(Vec<u8>),
    Request {
        index: u32,
        begin: u32,
        length: u32,
    },
    Piece {
        index: u32,
        begin: u32,
        block: Vec<u8>,
    },
    Cancel {
        index: u32,
        begin: u32,
        length: u32,
    },
    Port(u16),
    /// BEP 10 extended message: `id` 0 is the extended handshake, others are negotiated.
    Extended {
        id: u8,
        payload: Vec<u8>,
    },
}

impl PeerMessage {
    /// Encodes this message with its 4-byte big-endian length prefix.
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        match self {
            Self::KeepAlive => buf.extend_from_slice(&0u32.to_be_bytes()),
            Self::Choke => {
                buf.extend_from_slice(&1u32.to_be_bytes());
                buf.push(0);
            }
            Self::Unchoke => {
                buf.extend_from_slice(&1u32.to_be_bytes());
                buf.push(1);
            }
            Self::Interested => {
                buf.extend_from_slice(&1u32.to_be_bytes());
                buf.push(2);
            }
            Self::NotInterested => {
                buf.extend_from_slice(&1u32.to_be_bytes());
                buf.push(3);
            }
            Self::Have(index) => {
                buf.extend_from_slice(&5u32.to_be_bytes());
                buf.push(4);
                buf.extend_from_slice(&index.to_be_bytes());
            }
            Self::Bitfield(bits) => {
                let len = (1 + bits.len()) as u32;
                buf.extend_from_slice(&len.to_be_bytes());
                buf.push(5);
                buf.extend_from_slice(bits);
            }
            Self::Request {
                index,
                begin,
                length,
            } => {
                buf.extend_from_slice(&13u32.to_be_bytes());
                buf.push(6);
                buf.extend_from_slice(&index.to_be_bytes());
                buf.extend_from_slice(&begin.to_be_bytes());
                buf.extend_from_slice(&length.to_be_bytes());
            }
            Self::Piece {
                index,
                begin,
                block,
            } => {
                let len = (9 + block.len()) as u32;
                buf.extend_from_slice(&len.to_be_bytes());
                buf.push(7);
                buf.extend_from_slice(&index.to_be_bytes());
                buf.extend_from_slice(&begin.to_be_bytes());
                buf.extend_from_slice(block);
            }
            Self::Cancel {
                index,
                begin,
                length,
            } => {
                buf.extend_from_slice(&13u32.to_be_bytes());
                buf.push(8);
                buf.extend_from_slice(&index.to_be_bytes());
                buf.extend_from_slice(&begin.to_be_bytes());
                buf.extend_from_slice(&length.to_be_bytes());
            }
            Self::Port(port) => {
                buf.extend_from_slice(&3u32.to_be_bytes());
                buf.push(9);
                buf.extend_from_slice(&port.to_be_bytes());
            }
            Self::Extended { id, payload } => {
                let len = (2 + payload.len()) as u32;
                buf.extend_from_slice(&len.to_be_bytes());
                buf.push(EXTENDED_MESSAGE_ID);
                buf.push(*id);
                buf.extend_from_slice(payload);
            }
        }
        buf
    }

    /// Total encoded wire length in bytes, including the 4-byte length prefix.
    pub fn wire_len(&self) -> usize {
        match self {
            Self::KeepAlive => 4,
            Self::Choke | Self::Unchoke | Self::Interested | Self::NotInterested => 5,
            Self::Have(_) => 9,
            Self::Bitfield(bits) => 5 + bits.len(),
            Self::Request { .. } | Self::Cancel { .. } => 17,
            Self::Piece { block, .. } => 13 + block.len(),
            Self::Port(_) => 7,
            Self::Extended { payload, .. } => 6 + payload.len(),
        }
    }

    /// Wire protocol overhead bytes for this message (excluding `Piece` block payload).
    pub fn overhead_len(&self) -> usize {
        match self {
            Self::Piece { .. } => 13,
            _ => self.wire_len(),
        }
    }

    /// Decodes a single length-prefixed frame, returning `(message, bytes_consumed)`.
    pub fn decode_frame(buf: &[u8]) -> Result<(Self, usize), PeerWireError> {
        if buf.len() < 4 {
            return Err(PeerWireError::IncompleteFrame);
        }
        let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
        let total = 4usize
            .checked_add(len)
            .ok_or(PeerWireError::IncompleteFrame)?;
        if buf.len() < total {
            return Err(PeerWireError::IncompleteFrame);
        }
        if len == 0 {
            return Ok((Self::KeepAlive, 4));
        }
        let id = buf[4];
        let payload = &buf[5..total];

        let msg = match id {
            0 => {
                expect_len(id, 0, payload.len())?;
                Self::Choke
            }
            1 => {
                expect_len(id, 0, payload.len())?;
                Self::Unchoke
            }
            2 => {
                expect_len(id, 0, payload.len())?;
                Self::Interested
            }
            3 => {
                expect_len(id, 0, payload.len())?;
                Self::NotInterested
            }
            4 => {
                expect_len(id, 4, payload.len())?;
                Self::Have(u32::from_be_bytes([
                    payload[0], payload[1], payload[2], payload[3],
                ]))
            }
            5 => Self::Bitfield(payload.to_vec()),
            6 => {
                expect_len(id, 12, payload.len())?;
                Self::Request {
                    index: u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]),
                    begin: u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]),
                    length: u32::from_be_bytes([payload[8], payload[9], payload[10], payload[11]]),
                }
            }
            7 => {
                if payload.len() < 8 {
                    return Err(PeerWireError::InvalidPayloadLength {
                        id,
                        expected: 8,
                        actual: payload.len(),
                    });
                }
                Self::Piece {
                    index: u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]),
                    begin: u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]),
                    block: payload[8..].to_vec(),
                }
            }
            8 => {
                expect_len(id, 12, payload.len())?;
                Self::Cancel {
                    index: u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]),
                    begin: u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]),
                    length: u32::from_be_bytes([payload[8], payload[9], payload[10], payload[11]]),
                }
            }
            9 => {
                expect_len(id, 2, payload.len())?;
                Self::Port(u16::from_be_bytes([payload[0], payload[1]]))
            }
            EXTENDED_MESSAGE_ID => {
                let Some((&ext_id, rest)) = payload.split_first() else {
                    return Err(PeerWireError::InvalidPayloadLength {
                        id,
                        expected: 1,
                        actual: 0,
                    });
                };
                Self::Extended {
                    id: ext_id,
                    payload: rest.to_vec(),
                }
            }
            _ => return Err(PeerWireError::UnknownMessageId(id)),
        };

        Ok((msg, total))
    }
}

fn expect_len(id: u8, expected: usize, actual: usize) -> Result<(), PeerWireError> {
    if expected != actual {
        return Err(PeerWireError::InvalidPayloadLength {
            id,
            expected,
            actual,
        });
    }
    Ok(())
}

/// Pure BEP 3 connection state machine for a single peer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerState {
    pub am_choking: bool,
    pub am_interested: bool,
    pub peer_choking: bool,
    pub peer_interested: bool,
    pub bitfield: Bitfield,
}

impl PeerState {
    /// Initializes a peer connection in BEP 3 default state (both sides choking, not interested).
    pub fn new(num_pieces: usize) -> Self {
        Self {
            am_choking: true,
            am_interested: false,
            peer_choking: true,
            peer_interested: false,
            bitfield: Bitfield::new(num_pieces),
        }
    }

    /// Applies an incoming message from the remote peer to this state machine.
    pub fn on_remote_message(&mut self, msg: &PeerMessage) {
        match msg {
            PeerMessage::Choke => self.peer_choking = true,
            PeerMessage::Unchoke => self.peer_choking = false,
            PeerMessage::Interested => self.peer_interested = true,
            PeerMessage::NotInterested => self.peer_interested = false,
            PeerMessage::Have(idx) => {
                self.bitfield.set_piece(*idx as usize);
            }
            PeerMessage::Bitfield(bytes) => {
                if let Some(bf) = Bitfield::from_bytes(bytes.clone(), self.bitfield.num_pieces()) {
                    self.bitfield = bf;
                }
            }
            PeerMessage::KeepAlive
            | PeerMessage::Request { .. }
            | PeerMessage::Piece { .. }
            | PeerMessage::Cancel { .. }
            | PeerMessage::Port(_)
            | PeerMessage::Extended { .. } => {}
        }
    }

    /// Returns `true` if we are allowed to send `Request` messages to this peer.
    pub const fn can_request(&self) -> bool {
        self.am_interested && !self.peer_choking
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handshake_roundtrip() {
        let info_hash = InfoHash::new([0xAB; 20]);
        let peer_id = *b"-PC0001-123456789012";
        let hs = Handshake::new(info_hash, peer_id);
        let encoded = hs.encode();
        assert_eq!(encoded.len(), HANDSHAKE_LEN);
        let decoded = Handshake::decode(&encoded).unwrap();
        assert_eq!(decoded, hs);
        assert!(decoded.supports_extensions());
    }

    #[test]
    fn peer_message_roundtrip_and_state_transitions() {
        let messages = vec![
            PeerMessage::KeepAlive,
            PeerMessage::Choke,
            PeerMessage::Unchoke,
            PeerMessage::Interested,
            PeerMessage::NotInterested,
            PeerMessage::Have(7),
            PeerMessage::Bitfield(vec![0b1010_0000]),
            PeerMessage::Request {
                index: 1,
                begin: 16384,
                length: 16384,
            },
            PeerMessage::Piece {
                index: 1,
                begin: 0,
                block: vec![1, 2, 3, 4],
            },
            PeerMessage::Cancel {
                index: 1,
                begin: 16384,
                length: 16384,
            },
            PeerMessage::Port(6881),
            PeerMessage::Extended {
                id: 1,
                payload: b"d8:msg_typei0e5:piecei0ee".to_vec(),
            },
        ];

        for msg in messages {
            let encoded = msg.encode();
            let (decoded, consumed) = PeerMessage::decode_frame(&encoded).unwrap();
            assert_eq!(consumed, encoded.len());
            assert_eq!(decoded, msg);
        }

        let mut state = PeerState::new(8);
        assert!(!state.can_request());
        state.am_interested = true;
        state.on_remote_message(&PeerMessage::Unchoke);
        assert!(state.can_request());
        state.on_remote_message(&PeerMessage::Have(3));
        assert!(state.bitfield.has_piece(3));
    }

    #[test]
    fn normalizes_ipv4_mapped_ipv6_addresses() {
        use std::net::{Ipv4Addr, Ipv6Addr};

        let mapped_ip = IpAddr::V6(Ipv4Addr::new(203, 0, 113, 42).to_ipv6_mapped());
        assert_eq!(
            normalize_ip(mapped_ip),
            IpAddr::V4(Ipv4Addr::new(203, 0, 113, 42))
        );

        let mapped_sock = SocketAddr::new(mapped_ip, 51413);
        assert_eq!(
            normalize_socket_addr(mapped_sock),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 42)), 51413)
        );
        assert_eq!(
            normalize_socket_addr(mapped_sock).to_string(),
            "203.0.113.42:51413"
        );

        let native_v6 = IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 1));
        assert_eq!(normalize_ip(native_v6), native_v6);
        assert_eq!(
            normalize_socket_addr(SocketAddr::new(native_v6, 6881)),
            SocketAddr::new(native_v6, 6881)
        );

        let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);
        assert_eq!(normalize_ip(v4), v4);
    }
}
