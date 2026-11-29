//! Pure-Rust SHA-1 (FIPS 180-4 / RFC 3174) and BitTorrent [`InfoHash`] utilities.

use std::fmt;

/// A 20-byte SHA-1 BitTorrent info-hash (BEP 3).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InfoHash(pub [u8; 20]);

/// Errors returned when parsing an [`InfoHash`] from hex or base32.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InfoHashError {
    InvalidLength { expected: usize, actual: usize },
    InvalidCharacter(char),
}

impl fmt::Display for InfoHashError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLength { expected, actual } => {
                write!(
                    f,
                    "invalid info-hash length: expected {expected}, got {actual}"
                )
            }
            Self::InvalidCharacter(c) => write!(f, "invalid info-hash character: '{c}'"),
        }
    }
}

impl std::error::Error for InfoHashError {}

impl InfoHash {
    /// Creates an `InfoHash` from raw 20-byte digest.
    pub const fn new(bytes: [u8; 20]) -> Self {
        Self(bytes)
    }

    /// Computes the SHA-1 info-hash of raw bencoded `info` dictionary bytes.
    pub fn from_info_bytes(info_bytes: &[u8]) -> Self {
        Self(sha1(info_bytes))
    }

    /// Returns the underlying 20-byte slice.
    pub const fn as_bytes(&self) -> &[u8; 20] {
        &self.0
    }

    /// Parses a 40-character hexadecimal info-hash (case-insensitive).
    pub fn from_hex(hex: &str) -> Result<Self, InfoHashError> {
        if hex.len() != 40 {
            return Err(InfoHashError::InvalidLength {
                expected: 40,
                actual: hex.len(),
            });
        }
        let mut out = [0u8; 20];
        let bytes = hex.as_bytes();
        for i in 0..20 {
            let hi = decode_hex_nibble(bytes[i * 2])?;
            let lo = decode_hex_nibble(bytes[i * 2 + 1])?;
            out[i] = (hi << 4) | lo;
        }
        Ok(Self(out))
    }

    /// Parses a 32-character RFC 4648 base32 info-hash (case-insensitive, used in legacy magnets).
    pub fn from_base32(b32: &str) -> Result<Self, InfoHashError> {
        if b32.len() != 32 {
            return Err(InfoHashError::InvalidLength {
                expected: 32,
                actual: b32.len(),
            });
        }
        let mut out = [0u8; 20];
        let mut buffer: u32 = 0;
        let mut bits: u8 = 0;
        let mut idx = 0;

        for ch in b32.chars() {
            let val = match ch.to_ascii_uppercase() {
                'A'..='Z' => (ch.to_ascii_uppercase() as u8) - b'A',
                '2'..='7' => (ch as u8) - b'2' + 26,
                _ => return Err(InfoHashError::InvalidCharacter(ch)),
            };
            buffer = (buffer << 5) | u32::from(val);
            bits += 5;
            if bits >= 8 {
                bits -= 8;
                out[idx] = ((buffer >> bits) & 0xFF) as u8;
                idx += 1;
            }
        }
        Ok(Self(out))
    }

    /// Returns the lowercase 40-character hex representation.
    pub fn to_hex(&self) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut s = String::with_capacity(40);
        for &b in &self.0 {
            s.push(HEX[(b >> 4) as usize] as char);
            s.push(HEX[(b & 0x0F) as usize] as char);
        }
        s
    }

    /// Percent-encodes the 20 raw bytes for HTTP tracker announce URLs (BEP 3).
    pub fn to_url_encoded(&self) -> String {
        const HEX: &[u8; 16] = b"0123456789ABCDEF";
        let mut out = String::with_capacity(60);
        for &b in &self.0 {
            if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
                out.push(b as char);
            } else {
                out.push('%');
                out.push(HEX[(b >> 4) as usize] as char);
                out.push(HEX[(b & 0x0F) as usize] as char);
            }
        }
        out
    }
}

impl fmt::Display for InfoHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl fmt::Debug for InfoHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "InfoHash({})", self.to_hex())
    }
}

fn decode_hex_nibble(b: u8) -> Result<u8, InfoHashError> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(InfoHashError::InvalidCharacter(b as char)),
    }
}

/// Incremental SHA-1 hasher (FIPS 180-4).
#[derive(Clone)]
pub struct Sha1 {
    state: [u32; 5],
    len_bits: u64,
    buffer: [u8; 64],
    buf_len: usize,
}

impl Default for Sha1 {
    fn default() -> Self {
        Self::new()
    }
}

impl Sha1 {
    pub const fn new() -> Self {
        Self {
            state: [
                0x6745_2301,
                0xEFCD_AB89,
                0x98BA_DCFE,
                0x1032_5476,
                0xC3D2_E1F0,
            ],
            len_bits: 0,
            buffer: [0u8; 64],
            buf_len: 0,
        }
    }

    pub fn update(&mut self, mut data: &[u8]) {
        self.len_bits = self.len_bits.wrapping_add((data.len() as u64) * 8);

        if self.buf_len > 0 {
            let take = (64 - self.buf_len).min(data.len());
            self.buffer[self.buf_len..self.buf_len + take].copy_from_slice(&data[..take]);
            self.buf_len += take;
            data = &data[take..];

            if self.buf_len == 64 {
                let block = self.buffer;
                self.compress(&block);
                self.buf_len = 0;
            }
        }

        while data.len() >= 64 {
            let mut block = [0u8; 64];
            block.copy_from_slice(&data[..64]);
            self.compress(&block);
            data = &data[64..];
        }

        if !data.is_empty() {
            self.buffer[..data.len()].copy_from_slice(data);
            self.buf_len = data.len();
        }
    }

    pub fn finalize(mut self) -> [u8; 20] {
        let total_bits = self.len_bits;
        self.buffer[self.buf_len] = 0x80;
        self.buf_len += 1;

        if self.buf_len > 56 {
            self.buffer[self.buf_len..64].fill(0);
            let block = self.buffer;
            self.compress(&block);
            self.buf_len = 0;
        }

        self.buffer[self.buf_len..56].fill(0);
        self.buffer[56..64].copy_from_slice(&total_bits.to_be_bytes());
        let block = self.buffer;
        self.compress(&block);

        let mut out = [0u8; 20];
        for (i, word) in self.state.iter().enumerate() {
            out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
        }
        out
    }

    fn compress(&mut self, block: &[u8; 64]) {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }

        let [mut a, mut b, mut c, mut d, mut e] = self.state;

        for (i, &word) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC_u32),
                _ => (b ^ c ^ d, 0xCA62_C1D6u32),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(word);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }

        self.state[0] = self.state[0].wrapping_add(a);
        self.state[1] = self.state[1].wrapping_add(b);
        self.state[2] = self.state[2].wrapping_add(c);
        self.state[3] = self.state[3].wrapping_add(d);
        self.state[4] = self.state[4].wrapping_add(e);
    }
}

/// Computes the 20-byte SHA-1 digest of `data`.
pub fn sha1(data: &[u8]) -> [u8; 20] {
    let mut hasher = Sha1::new();
    hasher.update(data);
    hasher.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nist_sha1_vectors() {
        assert_eq!(
            InfoHash::new(sha1(b"")).to_hex(),
            "da39a3ee5e6b4b0d3255bfef95601890afd80709"
        );
        assert_eq!(
            InfoHash::new(sha1(b"abc")).to_hex(),
            "a9993e364706816aba3e25717850c26c9cd0d89d"
        );
        assert_eq!(
            InfoHash::new(sha1(
                b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"
            ))
            .to_hex(),
            "84983e441c3bd26ebaae4aa1f95129e5e54670f1"
        );
    }

    #[test]
    fn info_hash_hex_and_base32_roundtrip() {
        let hex = "0123456789abcdef0123456789abcdef01234567";
        let hash = InfoHash::from_hex(hex).unwrap();
        assert_eq!(hash.to_hex(), hex);

        // RFC 4648 base32 for 20 bytes of 0x00 is 32 'A's
        let zeros = InfoHash::from_base32("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA").unwrap();
        assert_eq!(zeros.as_bytes(), &[0u8; 20]);
    }
}
