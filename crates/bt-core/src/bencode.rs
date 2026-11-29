//! BEP 3 Bencode parser and canonical encoder.

use std::collections::BTreeMap;
use std::fmt;

/// A decoded Bencode value (BEP 3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BencodeValue {
    Bytes(Vec<u8>),
    Int(i64),
    List(Vec<BencodeValue>),
    Dict(BTreeMap<Vec<u8>, BencodeValue>),
}

/// Errors that can occur while decoding Bencode data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BencodeError {
    UnexpectedEof,
    InvalidByte { offset: usize, byte: u8 },
    InvalidInteger { offset: usize },
    InvalidLength { offset: usize },
    NonByteStringDictKey { offset: usize },
    TrailingBytes { offset: usize },
    NestingTooDeep,
}

impl fmt::Display for BencodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnexpectedEof => write!(f, "unexpected end of bencode input"),
            Self::InvalidByte { offset, byte } => {
                write!(f, "unexpected byte 0x{byte:02x} at offset {offset}")
            }
            Self::InvalidInteger { offset } => {
                write!(f, "invalid bencode integer at offset {offset}")
            }
            Self::InvalidLength { offset } => {
                write!(f, "invalid byte-string length at offset {offset}")
            }
            Self::NonByteStringDictKey { offset } => {
                write!(f, "dictionary key must be a byte string at offset {offset}")
            }
            Self::TrailingBytes { offset } => {
                write!(f, "trailing bytes after bencode value at offset {offset}")
            }
            Self::NestingTooDeep => write!(f, "bencode nesting depth exceeded"),
        }
    }
}

impl std::error::Error for BencodeError {}

const MAX_DEPTH: usize = 128;

impl BencodeValue {
    /// Returns this value as raw bytes if it is [`BencodeValue::Bytes`].
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Bytes(b) => Some(b),
            _ => None,
        }
    }

    /// Returns this value as a UTF-8 string if it is [`BencodeValue::Bytes`] with valid UTF-8.
    pub fn as_str(&self) -> Option<&str> {
        self.as_bytes().and_then(|b| std::str::from_utf8(b).ok())
    }

    /// Returns this value as `i64` if it is [`BencodeValue::Int`].
    pub fn as_int(&self) -> Option<i64> {
        match self {
            Self::Int(n) => Some(*n),
            _ => None,
        }
    }

    /// Returns this value as a slice if it is [`BencodeValue::List`].
    pub fn as_list(&self) -> Option<&[BencodeValue]> {
        match self {
            Self::List(l) => Some(l),
            _ => None,
        }
    }

    /// Returns this value as a map if it is [`BencodeValue::Dict`].
    pub fn as_dict(&self) -> Option<&BTreeMap<Vec<u8>, BencodeValue>> {
        match self {
            Self::Dict(d) => Some(d),
            _ => None,
        }
    }

    /// Encodes this value into canonical BEP 3 Bencode bytes.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode_into(&mut out);
        out
    }

    fn encode_into(&self, out: &mut Vec<u8>) {
        match self {
            Self::Bytes(b) => {
                out.extend_from_slice(b.len().to_string().as_bytes());
                out.push(b':');
                out.extend_from_slice(b);
            }
            Self::Int(n) => {
                out.push(b'i');
                out.extend_from_slice(n.to_string().as_bytes());
                out.push(b'e');
            }
            Self::List(items) => {
                out.push(b'l');
                for item in items {
                    item.encode_into(out);
                }
                out.push(b'e');
            }
            Self::Dict(map) => {
                out.push(b'd');
                for (k, v) in map {
                    out.extend_from_slice(k.len().to_string().as_bytes());
                    out.push(b':');
                    out.extend_from_slice(k);
                    v.encode_into(out);
                }
                out.push(b'e');
            }
        }
    }
}

/// Decodes a single Bencode value from `input`, rejecting trailing bytes.
pub fn decode(input: &[u8]) -> Result<BencodeValue, BencodeError> {
    let mut parser = Parser { input, pos: 0 };
    let value = parser.parse_value(0)?;
    if parser.pos != input.len() {
        return Err(BencodeError::TrailingBytes { offset: parser.pos });
    }
    Ok(value)
}

/// Decodes one Bencode value from the start of `input`, returning it together with
/// the number of bytes consumed. Trailing bytes are allowed (BEP 9 data messages
/// append raw metadata after the dictionary).
pub fn decode_prefix(input: &[u8]) -> Result<(BencodeValue, usize), BencodeError> {
    let mut parser = Parser { input, pos: 0 };
    let value = parser.parse_value(0)?;
    Ok((value, parser.pos))
}

/// Extracts the exact raw byte slice of a top-level dictionary value for `target_key`.
///
/// This is essential for BEP 3 `.torrent` files so the SHA-1 `info_hash` is computed
/// over the original `info` bytes rather than re-encoded bytes.
pub fn extract_top_level_dict_value_raw<'a>(
    input: &'a [u8],
    target_key: &[u8],
) -> Result<Option<&'a [u8]>, BencodeError> {
    let mut parser = Parser { input, pos: 0 };
    if parser.peek() != Some(b'd') {
        return Err(match parser.peek() {
            Some(byte) => BencodeError::InvalidByte {
                offset: parser.pos,
                byte,
            },
            None => BencodeError::UnexpectedEof,
        });
    }
    parser.pos += 1;

    while let Some(b) = parser.peek() {
        if b == b'e' {
            return Ok(None);
        }
        let key = parser.parse_bytes()?;
        let val_start = parser.pos;
        parser.skip_value(0)?;
        let val_end = parser.pos;
        if key.as_slice() == target_key {
            return Ok(Some(&input[val_start..val_end]));
        }
    }
    Err(BencodeError::UnexpectedEof)
}

struct Parser<'a> {
    input: &'a [u8],
    pos: usize,
}

impl<'a> Parser<'a> {
    fn peek(&self) -> Option<u8> {
        self.input.get(self.pos).copied()
    }

    fn parse_value(&mut self, depth: usize) -> Result<BencodeValue, BencodeError> {
        if depth > MAX_DEPTH {
            return Err(BencodeError::NestingTooDeep);
        }
        match self.peek() {
            Some(b'i') => self.parse_int().map(BencodeValue::Int),
            Some(b'l') => self.parse_list(depth + 1),
            Some(b'd') => self.parse_dict(depth + 1),
            Some(b'0'..=b'9') => self.parse_bytes().map(BencodeValue::Bytes),
            Some(byte) => Err(BencodeError::InvalidByte {
                offset: self.pos,
                byte,
            }),
            None => Err(BencodeError::UnexpectedEof),
        }
    }

    fn skip_value(&mut self, depth: usize) -> Result<(), BencodeError> {
        if depth > MAX_DEPTH {
            return Err(BencodeError::NestingTooDeep);
        }
        match self.peek() {
            Some(b'i') => {
                let _ = self.parse_int()?;
                Ok(())
            }
            Some(b'l') => {
                self.pos += 1;
                while let Some(b) = self.peek() {
                    if b == b'e' {
                        self.pos += 1;
                        return Ok(());
                    }
                    self.skip_value(depth + 1)?;
                }
                Err(BencodeError::UnexpectedEof)
            }
            Some(b'd') => {
                self.pos += 1;
                while let Some(b) = self.peek() {
                    if b == b'e' {
                        self.pos += 1;
                        return Ok(());
                    }
                    let _ = self.parse_bytes()?;
                    self.skip_value(depth + 1)?;
                }
                Err(BencodeError::UnexpectedEof)
            }
            Some(b'0'..=b'9') => {
                let _ = self.parse_bytes()?;
                Ok(())
            }
            Some(byte) => Err(BencodeError::InvalidByte {
                offset: self.pos,
                byte,
            }),
            None => Err(BencodeError::UnexpectedEof),
        }
    }

    fn parse_int(&mut self) -> Result<i64, BencodeError> {
        let start_offset = self.pos;
        self.pos += 1; // consume 'i'
        let num_start = self.pos;
        let end_rel = self.input[num_start..]
            .iter()
            .position(|&b| b == b'e')
            .ok_or(BencodeError::UnexpectedEof)?;
        let num_bytes = &self.input[num_start..num_start + end_rel];
        self.pos = num_start + end_rel + 1;

        if num_bytes.is_empty() {
            return Err(BencodeError::InvalidInteger {
                offset: start_offset,
            });
        }
        // BEP 3 forbids "-0" and leading zeros like "03" or "-03".
        if num_bytes == b"-0" {
            return Err(BencodeError::InvalidInteger {
                offset: start_offset,
            });
        }
        if num_bytes.len() > 1 && num_bytes[0] == b'0' {
            return Err(BencodeError::InvalidInteger {
                offset: start_offset,
            });
        }
        if num_bytes.len() > 2 && num_bytes[0] == b'-' && num_bytes[1] == b'0' {
            return Err(BencodeError::InvalidInteger {
                offset: start_offset,
            });
        }

        let s = std::str::from_utf8(num_bytes).map_err(|_| BencodeError::InvalidInteger {
            offset: start_offset,
        })?;
        s.parse::<i64>().map_err(|_| BencodeError::InvalidInteger {
            offset: start_offset,
        })
    }

    fn parse_bytes(&mut self) -> Result<Vec<u8>, BencodeError> {
        let start_offset = self.pos;
        if !matches!(self.peek(), Some(b'0'..=b'9')) {
            return Err(BencodeError::NonByteStringDictKey {
                offset: start_offset,
            });
        }
        let colon_rel = self.input[start_offset..]
            .iter()
            .position(|&b| b == b':')
            .ok_or(BencodeError::UnexpectedEof)?;
        let len_bytes = &self.input[start_offset..start_offset + colon_rel];
        if len_bytes.len() > 1 && len_bytes[0] == b'0' {
            return Err(BencodeError::InvalidLength {
                offset: start_offset,
            });
        }
        let len_str = std::str::from_utf8(len_bytes).map_err(|_| BencodeError::InvalidLength {
            offset: start_offset,
        })?;
        let len: usize = len_str.parse().map_err(|_| BencodeError::InvalidLength {
            offset: start_offset,
        })?;

        let data_start = start_offset + colon_rel + 1;
        let data_end = data_start
            .checked_add(len)
            .ok_or(BencodeError::InvalidLength {
                offset: start_offset,
            })?;
        if data_end > self.input.len() {
            return Err(BencodeError::UnexpectedEof);
        }
        self.pos = data_end;
        Ok(self.input[data_start..data_end].to_vec())
    }

    fn parse_list(&mut self, depth: usize) -> Result<BencodeValue, BencodeError> {
        self.pos += 1; // consume 'l'
        let mut items = Vec::new();
        while let Some(b) = self.peek() {
            if b == b'e' {
                self.pos += 1;
                return Ok(BencodeValue::List(items));
            }
            items.push(self.parse_value(depth)?);
        }
        Err(BencodeError::UnexpectedEof)
    }

    fn parse_dict(&mut self, depth: usize) -> Result<BencodeValue, BencodeError> {
        self.pos += 1; // consume 'd'
        let mut map = BTreeMap::new();
        while let Some(b) = self.peek() {
            if b == b'e' {
                self.pos += 1;
                return Ok(BencodeValue::Dict(map));
            }
            let key = self.parse_bytes()?;
            let val = self.parse_value(depth)?;
            map.insert(key, val);
        }
        Err(BencodeError::UnexpectedEof)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_and_encode_roundtrip() {
        let raw = b"d3:bar4:spam3:fooi42e4:listli-7e0:ee";
        let val = decode(raw).unwrap();
        assert_eq!(val.encode(), raw);
    }

    #[test]
    fn rejects_invalid_integers() {
        assert!(matches!(
            decode(b"i-0e"),
            Err(BencodeError::InvalidInteger { .. })
        ));
        assert!(matches!(
            decode(b"i03e"),
            Err(BencodeError::InvalidInteger { .. })
        ));
        assert!(matches!(
            decode(b"i-03e"),
            Err(BencodeError::InvalidInteger { .. })
        ));
        assert!(matches!(
            decode(b"ie"),
            Err(BencodeError::InvalidInteger { .. })
        ));
    }

    #[test]
    fn extracts_raw_info_slice_even_when_outer_dict_unsorted() {
        let raw = b"d4:infod4:name4:teste8:announce3:urle";
        let slice = extract_top_level_dict_value_raw(raw, b"info")
            .unwrap()
            .unwrap();
        assert_eq!(slice, b"d4:name4:teste");
    }
}
