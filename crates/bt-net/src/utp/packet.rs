//! BEP 29 (uTP — Micro Transport Protocol) version 1 packet framing,
//! Selective ACK extension chain codec, and fast UDP demux classifier.

use std::fmt;

/// Fixed 20-byte BEP 29 v1 header length.
pub const HEADER_LEN: usize = 20;

/// BEP 29 protocol version (`1`).
pub const UTP_VERSION: u8 = 1;

/// No further extension follows.
pub const EXT_NONE: u8 = 0;

/// BEP 29 Selective ACK extension type (`1`).
pub const EXT_SELECTIVE_ACK: u8 = 1;

/// Maximum Selective ACK bitmask size in bytes (`32` bytes = 256 out-of-order packets).
pub const MAX_SACK_BYTES: usize = 32;

/// BEP 29 packet types encoded in the high nibble of byte 0 (`(type << 4) | 1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PacketType {
    /// `ST_DATA` (`0`): regular data payload packet.
    Data = 0,
    /// `ST_FIN` (`1`): finalizes the connection (consumes a sequence number).
    Fin = 1,
    /// `ST_STATE` (`2`): pure ACK / state update (does NOT consume a sequence number).
    State = 2,
    /// `ST_RESET` (`3`): abrupt connection termination.
    Reset = 3,
    /// `ST_SYN` (`4`): connection initiation (consumes a sequence number).
    Syn = 4,
}

impl PacketType {
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Data),
            1 => Some(Self::Fin),
            2 => Some(Self::State),
            3 => Some(Self::Reset),
            4 => Some(Self::Syn),
            _ => None,
        }
    }
}

/// Errors returned when decoding a BEP 29 packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UtpPacketError {
    TooShort(usize),
    UnsupportedVersion(u8),
    InvalidType(u8),
    TruncatedExtension,
}

impl fmt::Display for UtpPacketError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooShort(len) => write!(f, "uTP packet too short: {len} bytes"),
            Self::UnsupportedVersion(v) => write!(f, "unsupported uTP version: {v}"),
            Self::InvalidType(t) => write!(f, "invalid uTP packet type: {t}"),
            Self::TruncatedExtension => write!(f, "truncated uTP extension chain"),
        }
    }
}

impl std::error::Error for UtpPacketError {}

/// Decoded 20-byte BEP 29 v1 header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UtpHeader {
    pub packet_type: PacketType,
    pub extension: u8,
    pub connection_id: u16,
    pub timestamp_us: u32,
    pub timestamp_diff_us: u32,
    pub wnd_size: u32,
    pub seq_nr: u16,
    pub ack_nr: u16,
}

/// Complete BEP 29 packet with optional Selective ACK bitmask and payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UtpPacket {
    pub header: UtpHeader,
    pub selective_ack: Option<Vec<u8>>,
    pub payload: Vec<u8>,
}

impl UtpPacket {
    /// Creates a packet without extensions.
    pub fn new(header: UtpHeader, payload: Vec<u8>) -> Self {
        Self {
            header,
            selective_ack: None,
            payload,
        }
    }

    /// Creates a packet carrying a Selective ACK extension bitmask.
    pub fn with_sack(mut header: UtpHeader, sack: Option<Vec<u8>>, payload: Vec<u8>) -> Self {
        header.extension = if sack.as_ref().is_some_and(|s| !s.is_empty()) {
            EXT_SELECTIVE_ACK
        } else {
            EXT_NONE
        };
        Self {
            header,
            selective_ack: sack.filter(|s| !s.is_empty()),
            payload,
        }
    }

    /// Returns the wire length of the header plus any encoded extension chain (excluding payload).
    pub fn header_and_ext_len(&self) -> usize {
        let ext_len = match self.selective_ack.as_ref() {
            Some(sack) if !sack.is_empty() => {
                let padded = pad_sack_len(sack.len().min(MAX_SACK_BYTES));
                2 + padded
            }
            _ => 0,
        };
        HEADER_LEN + ext_len
    }

    /// Serializes this packet in network byte order (big-endian).
    pub fn encode(&self) -> Vec<u8> {
        let sack_slice = self
            .selective_ack
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(|s| &s[..s.len().min(MAX_SACK_BYTES)]);
        let padded_sack_len = sack_slice.map_or(0, |s| pad_sack_len(s.len()));
        let ext_byte = if sack_slice.is_some() {
            EXT_SELECTIVE_ACK
        } else {
            EXT_NONE
        };

        let total = HEADER_LEN
            + if padded_sack_len > 0 {
                2 + padded_sack_len
            } else {
                0
            }
            + self.payload.len();
        let mut out = Vec::with_capacity(total);

        out.push((self.header.packet_type.as_u8() << 4) | (UTP_VERSION & 0x0F));
        out.push(ext_byte);
        out.extend_from_slice(&self.header.connection_id.to_be_bytes());
        out.extend_from_slice(&self.header.timestamp_us.to_be_bytes());
        out.extend_from_slice(&self.header.timestamp_diff_us.to_be_bytes());
        out.extend_from_slice(&self.header.wnd_size.to_be_bytes());
        out.extend_from_slice(&self.header.seq_nr.to_be_bytes());
        out.extend_from_slice(&self.header.ack_nr.to_be_bytes());

        if let Some(sack) = sack_slice {
            out.push(EXT_NONE);
            out.push(padded_sack_len as u8);
            out.extend_from_slice(sack);
            let pad = padded_sack_len.saturating_sub(sack.len());
            out.resize(out.len() + pad, 0);
        }

        out.extend_from_slice(&self.payload);
        out
    }

    /// Decodes a BEP 29 packet, parsing Selective ACK extensions and safely skipping unknown ones.
    pub fn decode(buf: &[u8]) -> Result<Self, UtpPacketError> {
        if buf.len() < HEADER_LEN {
            return Err(UtpPacketError::TooShort(buf.len()));
        }
        let version = buf[0] & 0x0F;
        if version != UTP_VERSION {
            return Err(UtpPacketError::UnsupportedVersion(version));
        }
        let raw_type = buf[0] >> 4;
        let packet_type =
            PacketType::from_u8(raw_type).ok_or(UtpPacketError::InvalidType(raw_type))?;
        let first_ext = buf[1];

        let connection_id = u16::from_be_bytes([buf[2], buf[3]]);
        let timestamp_us = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
        let timestamp_diff_us = u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]);
        let wnd_size = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
        let seq_nr = u16::from_be_bytes([buf[16], buf[17]]);
        let ack_nr = u16::from_be_bytes([buf[18], buf[19]]);

        let mut cursor = HEADER_LEN;
        let mut cur_ext = first_ext;
        let mut selective_ack: Option<Vec<u8>> = None;

        while cur_ext != EXT_NONE {
            if cursor + 2 > buf.len() {
                return Err(UtpPacketError::TruncatedExtension);
            }
            let next_ext = buf[cursor];
            let ext_len = usize::from(buf[cursor + 1]);
            cursor += 2;
            if cursor + ext_len > buf.len() {
                return Err(UtpPacketError::TruncatedExtension);
            }
            if cur_ext == EXT_SELECTIVE_ACK && ext_len > 0 {
                selective_ack = Some(buf[cursor..cursor + ext_len].to_vec());
            }
            cursor += ext_len;
            cur_ext = next_ext;
        }

        let header = UtpHeader {
            packet_type,
            extension: first_ext,
            connection_id,
            timestamp_us,
            timestamp_diff_us,
            wnd_size,
            seq_nr,
            ack_nr,
        };
        Ok(Self {
            header,
            selective_ack,
            payload: buf[cursor..].to_vec(),
        })
    }
}

/// Fast UDP datagram classifier distinguishing BEP 29 v1 uTP packets from bencoded KRPC DHT
/// packets (where `buf[0] == b'd'`, i.e. `0x64`, low nibble `4 != 1`).
#[inline]
pub fn is_utp_packet(buf: &[u8]) -> bool {
    buf.len() >= HEADER_LEN && (buf[0] & 0x0F) == UTP_VERSION && (buf[0] >> 4) <= 4
}

/// Rounds a Selective ACK bitmask length up to a multiple of 4 bytes per BEP 29.
#[inline]
fn pad_sack_len(len: usize) -> usize {
    if len == 0 {
        0
    } else {
        len.div_ceil(4) * 4
    }
}

/// Builds a BEP 29 Selective ACK bitmask for out-of-order received sequence numbers
/// starting at `ack_nr.wrapping_add(2)` (LSB of byte 0 = `ack_nr + 2`).
pub fn build_sack_mask(ack_nr: u16, ooo_seqs: impl IntoIterator<Item = u16>) -> Option<Vec<u8>> {
    let base = ack_nr.wrapping_add(2);
    let max_bits = MAX_SACK_BYTES * 8;
    let mut offsets: Vec<usize> = Vec::new();
    let mut max_offset = 0usize;

    for seq in ooo_seqs {
        let diff = seq_diff(seq, base);
        if diff >= 0 {
            let idx = diff as usize;
            if idx < max_bits {
                offsets.push(idx);
                if idx > max_offset {
                    max_offset = idx;
                }
            }
        }
    }
    if offsets.is_empty() {
        return None;
    }

    let raw_bytes = (max_offset / 8) + 1;
    let padded = pad_sack_len(raw_bytes).min(MAX_SACK_BYTES);
    let mut mask = vec![0u8; padded];
    for idx in offsets {
        let byte_idx = idx / 8;
        let bit_idx = idx % 8;
        if let Some(slot) = mask.get_mut(byte_idx) {
            *slot |= 1u8 << bit_idx;
        }
    }
    Some(mask)
}

/// Returns `true` if `seq` is acknowledged by the Selective ACK bitmask anchored at `ack_nr`.
pub fn sack_contains(mask: &[u8], ack_nr: u16, seq: u16) -> bool {
    let base = ack_nr.wrapping_add(2);
    let diff = seq_diff(seq, base);
    if diff < 0 {
        return false;
    }
    let idx = diff as usize;
    let byte_idx = idx / 8;
    let bit_idx = idx % 8;
    mask.get(byte_idx)
        .is_some_and(|&b| (b & (1u8 << bit_idx)) != 0)
}

/// Decodes all sequence numbers marked as received in a Selective ACK bitmask.
pub fn sack_acked_seqs(mask: &[u8], ack_nr: u16) -> Vec<u16> {
    let base = ack_nr.wrapping_add(2);
    let mut out = Vec::new();
    for (byte_idx, &byte) in mask.iter().enumerate() {
        if byte == 0 {
            continue;
        }
        for bit_idx in 0..8usize {
            if (byte & (1u8 << bit_idx)) != 0 {
                let offset = (byte_idx * 8 + bit_idx) as u16;
                out.push(base.wrapping_add(offset));
            }
        }
    }
    out
}

/// Signed modular difference `a - b` in 16-bit wrapping sequence space.
#[inline]
pub const fn seq_diff(a: u16, b: u16) -> i16 {
    a.wrapping_sub(b) as i16
}

/// Wrapping 16-bit sequence comparison `a < b`.
#[inline]
pub const fn seq_lt(a: u16, b: u16) -> bool {
    seq_diff(a, b) < 0
}

/// Wrapping 16-bit sequence comparison `a <= b`.
#[inline]
pub const fn seq_le(a: u16, b: u16) -> bool {
    seq_diff(a, b) <= 0
}

/// Wrapping 16-bit sequence comparison `a > b`.
#[inline]
pub const fn seq_gt(a: u16, b: u16) -> bool {
    seq_diff(a, b) > 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_and_payload_roundtrip_all_packet_types() {
        for pkt_type in [
            PacketType::Data,
            PacketType::Fin,
            PacketType::State,
            PacketType::Reset,
            PacketType::Syn,
        ] {
            let hdr = UtpHeader {
                packet_type: pkt_type,
                extension: EXT_NONE,
                connection_id: 0xBEEF,
                timestamp_us: 0x1234_5678,
                timestamp_diff_us: 0x0000_9ABC,
                wnd_size: 262_144,
                seq_nr: 65_530,
                ack_nr: 65_528,
            };
            let payload = if pkt_type == PacketType::Data {
                b"hello bep29 utp".to_vec()
            } else {
                Vec::new()
            };
            let pkt = UtpPacket::new(hdr, payload.clone());
            let wire = pkt.encode();
            assert_eq!(wire[0], (pkt_type.as_u8() << 4) | 1);
            assert!(is_utp_packet(&wire));

            let decoded = UtpPacket::decode(&wire).expect("decode ok");
            assert_eq!(decoded.header, hdr);
            assert_eq!(decoded.selective_ack, None);
            assert_eq!(decoded.payload, payload);
        }
    }

    #[test]
    fn selective_ack_roundtrip_and_unknown_extension_skipping() {
        let ack_nr = 65_534u16;
        // ack_nr + 2 = 0 (bit 0), ack_nr + 4 = 2 (bit 2), ack_nr + 11 = 9 (byte 1 bit 1)
        let ooo = [0u16, 2u16, 9u16];
        let mask = build_sack_mask(ack_nr, ooo).expect("non-empty sack");
        assert_eq!(mask.len(), 4, "BEP 29 SACK bitmask must be 4-byte aligned");
        assert!(sack_contains(&mask, ack_nr, 0));
        assert!(!sack_contains(&mask, ack_nr, 1));
        assert!(sack_contains(&mask, ack_nr, 2));
        assert!(sack_contains(&mask, ack_nr, 9));
        assert_eq!(sack_acked_seqs(&mask, ack_nr), vec![0, 2, 9]);

        let hdr = UtpHeader {
            packet_type: PacketType::State,
            extension: EXT_SELECTIVE_ACK,
            connection_id: 42,
            timestamp_us: 1000,
            timestamp_diff_us: 500,
            wnd_size: 131_072,
            seq_nr: 10,
            ack_nr,
        };
        let pkt = UtpPacket::with_sack(hdr, Some(mask.clone()), Vec::new());
        let wire = pkt.encode();
        let decoded = UtpPacket::decode(&wire).expect("decode sack ok");
        assert_eq!(decoded.header.extension, EXT_SELECTIVE_ACK);
        assert_eq!(decoded.selective_ack, Some(mask));
        assert!(decoded.payload.is_empty());

        // Build a packet with an unknown extension (type 2, 3 bytes) chained before SACK (type 1)
        let mut custom = UtpPacket::new(
            UtpHeader {
                packet_type: PacketType::Data,
                extension: 2,
                connection_id: 7,
                timestamp_us: 1,
                timestamp_diff_us: 2,
                wnd_size: 4096,
                seq_nr: 5,
                ack_nr: 4,
            },
            Vec::new(),
        )
        .encode();
        custom[1] = 2; // first extension = unknown type 2
        custom.extend_from_slice(&[EXT_SELECTIVE_ACK, 3, 0xaa, 0xbb, 0xcc]); // unknown ext -> SACK
        custom.extend_from_slice(&[EXT_NONE, 4, 0b0000_0001, 0, 0, 0]); // SACK -> none
        custom.extend_from_slice(b"payload");

        let parsed = UtpPacket::decode(&custom).expect("skip unknown ext cleanly");
        assert_eq!(parsed.selective_ack, Some(vec![0b0000_0001, 0, 0, 0]));
        assert_eq!(parsed.payload, b"payload");
    }

    #[test]
    fn is_utp_packet_distinguishes_utp_from_krpc_dht_and_garbage() {
        let syn = UtpPacket::new(
            UtpHeader {
                packet_type: PacketType::Syn,
                extension: EXT_NONE,
                connection_id: 1234,
                timestamp_us: 10,
                timestamp_diff_us: 0,
                wnd_size: 65_536,
                seq_nr: 1,
                ack_nr: 0,
            },
            Vec::new(),
        )
        .encode();
        assert!(is_utp_packet(&syn));

        // Bencoded KRPC DHT ping / get_peers always start with 'd' (0x64 -> version nibble 4)
        let dht_ping = b"d1:ad2:id20:abcdefghij0123456789e1:q4:ping1:t2:aa1:y1:qe";
        assert!(!is_utp_packet(dht_ping));

        // Too short
        assert!(!is_utp_packet(&syn[..19]));

        // Invalid type nibble (> 4)
        let mut bad_type = syn.clone();
        bad_type[0] = (5 << 4) | 1;
        assert!(!is_utp_packet(&bad_type));

        // Wrong version nibble (!= 1)
        let mut bad_ver = syn;
        bad_ver[0] = (PacketType::Syn.as_u8() << 4) | 2;
        assert!(!is_utp_packet(&bad_ver));
    }

    #[test]
    fn wrapping_sequence_arithmetic_handles_u16_rollover() {
        assert!(seq_lt(65_535, 0));
        assert!(seq_lt(65_530, 5));
        assert!(seq_gt(0, 65_535));
        assert!(seq_le(100, 100));
        assert_eq!(seq_diff(1, 65_535), 2);
    }
}
