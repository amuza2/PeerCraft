//! BEP 9 / BEP 53 Magnet URI parser.

use std::fmt;

use crate::sha1::{InfoHash, InfoHashError};

/// Parsed BitTorrent magnet link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MagnetLink {
    pub info_hash: InfoHash,
    pub display_name: Option<String>,
    pub trackers: Vec<String>,
    pub exact_length: Option<u64>,
}

/// Errors returned while parsing a magnet URI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MagnetError {
    InvalidScheme,
    MissingInfoHash,
    InvalidInfoHash(InfoHashError),
    InvalidExactLength(String),
    InvalidPercentEncoding,
}

impl fmt::Display for MagnetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidScheme => write!(f, "magnet URI must start with 'magnet:?'"),
            Self::MissingInfoHash => write!(f, "magnet URI missing 'xt=urn:btih:...' parameter"),
            Self::InvalidInfoHash(e) => write!(f, "invalid magnet info-hash: {e}"),
            Self::InvalidExactLength(v) => write!(f, "invalid 'xl' parameter: '{v}'"),
            Self::InvalidPercentEncoding => write!(f, "invalid percent-encoding in magnet URI"),
        }
    }
}

impl std::error::Error for MagnetError {}

impl From<InfoHashError> for MagnetError {
    fn from(value: InfoHashError) -> Self {
        Self::InvalidInfoHash(value)
    }
}

impl MagnetLink {
    /// Parses a `magnet:?...` URI into a [`MagnetLink`].
    pub fn parse(uri: &str) -> Result<Self, MagnetError> {
        let query = uri
            .strip_prefix("magnet:?")
            .ok_or(MagnetError::InvalidScheme)?;

        let mut info_hash: Option<InfoHash> = None;
        let mut display_name: Option<String> = None;
        let mut trackers = Vec::new();
        let mut exact_length: Option<u64> = None;

        for pair in query.split('&').filter(|s| !s.is_empty()) {
            let (key, raw_val) = match pair.split_once('=') {
                Some(kv) => kv,
                None => continue,
            };

            match key {
                "xt" => {
                    let decoded = percent_decode(raw_val)?;
                    if let Some(hash_str) = decoded
                        .strip_prefix("urn:btih:")
                        .or_else(|| decoded.strip_prefix("URN:BTIH:"))
                    {
                        let parsed = match hash_str.len() {
                            40 => InfoHash::from_hex(hash_str)?,
                            32 => InfoHash::from_base32(hash_str)?,
                            actual => {
                                return Err(MagnetError::InvalidInfoHash(
                                    InfoHashError::InvalidLength {
                                        expected: 40,
                                        actual,
                                    },
                                ));
                            }
                        };
                        info_hash = Some(parsed);
                    }
                }
                "dn" => {
                    display_name = Some(percent_decode(raw_val)?);
                }
                "tr" => {
                    trackers.push(percent_decode(raw_val)?);
                }
                "xl" => {
                    let decoded = percent_decode(raw_val)?;
                    let len = decoded
                        .parse::<u64>()
                        .map_err(|_| MagnetError::InvalidExactLength(decoded))?;
                    exact_length = Some(len);
                }
                _ => {}
            }
        }

        Ok(Self {
            info_hash: info_hash.ok_or(MagnetError::MissingInfoHash)?,
            display_name,
            trackers,
            exact_length,
        })
    }
}

fn percent_decode(input: &str) -> Result<String, MagnetError> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' => {
                if i + 2 >= bytes.len() {
                    return Err(MagnetError::InvalidPercentEncoding);
                }
                let hi = hex_val(bytes[i + 1]).ok_or(MagnetError::InvalidPercentEncoding)?;
                let lo = hex_val(bytes[i + 2]).ok_or(MagnetError::InvalidPercentEncoding)?;
                out.push((hi << 4) | lo);
                i += 3;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out).map_err(|_| MagnetError::InvalidPercentEncoding)
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_hex_magnet_link() {
        let uri = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=Ubuntu+ISO&tr=udp%3A%2F%2Ftracker.opentrackr.org%3A1337%2Fannounce&xl=1024";
        let magnet = MagnetLink::parse(uri).unwrap();
        assert_eq!(
            magnet.info_hash.to_hex(),
            "0123456789abcdef0123456789abcdef01234567"
        );
        assert_eq!(magnet.display_name.as_deref(), Some("Ubuntu ISO"));
        assert_eq!(
            magnet.trackers,
            vec!["udp://tracker.opentrackr.org:1337/announce"]
        );
        assert_eq!(magnet.exact_length, Some(1024));
    }

    #[test]
    fn parses_base32_magnet_link() {
        let uri = "magnet:?xt=urn:btih:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        let magnet = MagnetLink::parse(uri).unwrap();
        assert_eq!(magnet.info_hash.as_bytes(), &[0u8; 20]);
    }
}
