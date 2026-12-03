//! BEP 3 & BEP 12 `.torrent` metainfo parser.

use std::fmt;

use crate::bencode::{self, BencodeError, BencodeValue};
use crate::sha1::InfoHash;

/// Parsed `.torrent` metainfo file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Metainfo {
    pub announce: Option<String>,
    pub announce_list: Vec<Vec<String>>,
    pub comment: Option<String>,
    pub created_by: Option<String>,
    pub creation_date: Option<i64>,
    pub info: Info,
    pub info_hash: InfoHash,
    /// Exact raw bencoded `info` dictionary bytes (used for SHA-1 `info_hash` and BEP 9 `ut_metadata` serving).
    pub raw_info: Vec<u8>,
}

/// The `info` dictionary inside a `.torrent` file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Info {
    pub name: String,
    pub piece_length: u64,
    pub pieces: Vec<[u8; 20]>,
    pub private: bool,
    pub mode: FileMode,
}

/// Single-file vs multi-file torrent layout (BEP 3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileMode {
    SingleFile { length: u64 },
    MultiFile { files: Vec<TorrentFile> },
}

/// One file entry inside a multi-file torrent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TorrentFile {
    pub length: u64,
    pub path: Vec<String>,
}

/// Errors returned while parsing a `.torrent` file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetainfoError {
    Bencode(BencodeError),
    NotADict,
    MissingField(&'static str),
    InvalidField(&'static str),
    InvalidPiecesLength(usize),
    InvalidPieceLength(i64),
    UnsafePathSegment(String),
}

impl fmt::Display for MetainfoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bencode(e) => write!(f, "bencode error: {e}"),
            Self::NotADict => write!(f, "torrent root must be a bencode dictionary"),
            Self::MissingField(name) => write!(f, "missing required field '{name}'"),
            Self::InvalidField(name) => write!(f, "invalid value for field '{name}'"),
            Self::InvalidPiecesLength(n) => {
                write!(f, "'pieces' byte length ({n}) is not a multiple of 20")
            }
            Self::InvalidPieceLength(n) => write!(f, "'piece length' must be positive, got {n}"),
            Self::UnsafePathSegment(seg) => write!(f, "unsafe path segment in torrent: '{seg}'"),
        }
    }
}

impl std::error::Error for MetainfoError {}

impl From<BencodeError> for MetainfoError {
    fn from(value: BencodeError) -> Self {
        Self::Bencode(value)
    }
}

impl Metainfo {
    /// Parses a `.torrent` file from raw bytes and computes its exact SHA-1 `info_hash`.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, MetainfoError> {
        let root_val = bencode::decode(bytes)?;
        let root = root_val.as_dict().ok_or(MetainfoError::NotADict)?;

        let raw_info = bencode::extract_top_level_dict_value_raw(bytes, b"info")?
            .ok_or(MetainfoError::MissingField("info"))?;
        let info_hash = InfoHash::from_info_bytes(raw_info);

        let info_dict = root
            .get(b"info".as_slice())
            .and_then(BencodeValue::as_dict)
            .ok_or(MetainfoError::InvalidField("info"))?;

        let name = info_dict
            .get(b"name".as_slice())
            .and_then(BencodeValue::as_str)
            .ok_or(MetainfoError::MissingField("info.name"))?
            .to_owned();
        validate_path_segment(&name)?;

        let piece_length_i64 = info_dict
            .get(b"piece length".as_slice())
            .and_then(BencodeValue::as_int)
            .ok_or(MetainfoError::MissingField("info.piece length"))?;
        if piece_length_i64 <= 0 {
            return Err(MetainfoError::InvalidPieceLength(piece_length_i64));
        }
        let piece_length = piece_length_i64 as u64;

        let pieces_raw = info_dict
            .get(b"pieces".as_slice())
            .and_then(BencodeValue::as_bytes)
            .ok_or(MetainfoError::MissingField("info.pieces"))?;
        if pieces_raw.len() % 20 != 0 {
            return Err(MetainfoError::InvalidPiecesLength(pieces_raw.len()));
        }
        let pieces: Vec<[u8; 20]> = pieces_raw.as_chunks::<20>().0.to_vec();

        let private = info_dict
            .get(b"private".as_slice())
            .and_then(BencodeValue::as_int)
            .unwrap_or(0)
            == 1;

        let mode = if let Some(files_val) = info_dict.get(b"files".as_slice()) {
            let files_list = files_val
                .as_list()
                .ok_or(MetainfoError::InvalidField("info.files"))?;
            let mut files = Vec::with_capacity(files_list.len());
            for entry in files_list {
                let d = entry
                    .as_dict()
                    .ok_or(MetainfoError::InvalidField("info.files[]"))?;
                let len = d
                    .get(b"length".as_slice())
                    .and_then(BencodeValue::as_int)
                    .ok_or(MetainfoError::MissingField("info.files[].length"))?;
                if len < 0 {
                    return Err(MetainfoError::InvalidField("info.files[].length"));
                }
                let path_list = d
                    .get(b"path".as_slice())
                    .and_then(BencodeValue::as_list)
                    .ok_or(MetainfoError::MissingField("info.files[].path"))?;
                if path_list.is_empty() {
                    return Err(MetainfoError::InvalidField("info.files[].path"));
                }
                let mut path = Vec::with_capacity(path_list.len());
                for seg_val in path_list {
                    let seg = seg_val
                        .as_str()
                        .ok_or(MetainfoError::InvalidField("info.files[].path[]"))?;
                    validate_path_segment(seg)?;
                    path.push(seg.to_owned());
                }
                files.push(TorrentFile {
                    length: len as u64,
                    path,
                });
            }
            FileMode::MultiFile { files }
        } else {
            let len = info_dict
                .get(b"length".as_slice())
                .and_then(BencodeValue::as_int)
                .ok_or(MetainfoError::MissingField("info.length"))?;
            if len < 0 {
                return Err(MetainfoError::InvalidField("info.length"));
            }
            FileMode::SingleFile { length: len as u64 }
        };

        let announce = root
            .get(b"announce".as_slice())
            .and_then(BencodeValue::as_str)
            .map(str::to_owned);

        let mut announce_list = Vec::new();
        if let Some(tiers) = root
            .get(b"announce-list".as_slice())
            .and_then(BencodeValue::as_list)
        {
            for tier in tiers {
                if let Some(urls) = tier.as_list() {
                    let parsed: Vec<String> = urls
                        .iter()
                        .filter_map(BencodeValue::as_str)
                        .map(str::to_owned)
                        .collect();
                    if !parsed.is_empty() {
                        announce_list.push(parsed);
                    }
                }
            }
        }

        let comment = root
            .get(b"comment".as_slice())
            .and_then(BencodeValue::as_str)
            .map(str::to_owned);
        let created_by = root
            .get(b"created by".as_slice())
            .and_then(BencodeValue::as_str)
            .map(str::to_owned);
        let creation_date = root
            .get(b"creation date".as_slice())
            .and_then(BencodeValue::as_int);

        Ok(Self {
            announce,
            announce_list,
            comment,
            created_by,
            creation_date,
            info: Info {
                name,
                piece_length,
                pieces,
                private,
                mode,
            },
            info_hash,
            raw_info: raw_info.to_vec(),
        })
    }

    /// Builds a [`Metainfo`] from a raw bencoded `info` dictionary (e.g. fetched via BEP 9)
    /// plus tracker tiers taken from a magnet link. The info-hash is computed over `info_bytes`.
    pub fn from_info_bytes(
        info_bytes: &[u8],
        tracker_tiers: &[Vec<String>],
    ) -> Result<Self, MetainfoError> {
        let mut root = Vec::with_capacity(info_bytes.len() + 64);
        root.push(b'd');
        if !tracker_tiers.is_empty() {
            let list = BencodeValue::List(
                tracker_tiers
                    .iter()
                    .map(|tier| {
                        BencodeValue::List(
                            tier.iter()
                                .map(|url| BencodeValue::Bytes(url.as_bytes().to_vec()))
                                .collect(),
                        )
                    })
                    .collect(),
            );
            root.extend_from_slice(b"13:announce-list");
            root.extend_from_slice(&list.encode());
        }
        root.extend_from_slice(b"4:info");
        root.extend_from_slice(info_bytes);
        root.push(b'e');
        Self::from_bytes(&root)
    }

    /// Total payload size in bytes across all files.
    pub fn total_length(&self) -> u64 {
        self.info.total_length()
    }

    /// Number of pieces in this torrent.
    pub fn num_pieces(&self) -> usize {
        self.info.pieces.len()
    }

    /// Exact byte length of piece `index` (handles the shorter final piece).
    pub fn piece_size(&self, index: usize) -> Option<u64> {
        self.info.piece_size(index)
    }

    /// Returns all tracker URLs (BEP 12 `announce-list` if present, otherwise `announce`).
    pub fn tracker_tiers(&self) -> Vec<Vec<String>> {
        if !self.announce_list.is_empty() {
            self.announce_list.clone()
        } else if let Some(ref url) = self.announce {
            vec![vec![url.clone()]]
        } else {
            Vec::new()
        }
    }
}

impl Info {
    pub fn total_length(&self) -> u64 {
        match &self.mode {
            FileMode::SingleFile { length } => *length,
            FileMode::MultiFile { files } => files.iter().map(|f| f.length).sum(),
        }
    }

    pub fn piece_size(&self, index: usize) -> Option<u64> {
        let count = self.pieces.len();
        if index >= count {
            return None;
        }
        let total = self.total_length();
        let offset = (index as u64).checked_mul(self.piece_length)?;
        if offset >= total {
            return Some(0);
        }
        Some(self.piece_length.min(total - offset))
    }

    /// Returns `(byte_offset, byte_length)` within the torrent's concatenated byte space
    /// for `file_index`, or `None` if `file_index` is out of bounds.
    pub fn file_byte_range(&self, file_index: usize) -> Option<(u64, u64)> {
        match &self.mode {
            FileMode::SingleFile { length } => {
                if file_index == 0 {
                    Some((0, *length))
                } else {
                    None
                }
            }
            FileMode::MultiFile { files } => {
                let mut offset = 0u64;
                for (idx, file) in files.iter().enumerate() {
                    if idx == file_index {
                        return Some((offset, file.length));
                    }
                    offset = offset.saturating_add(file.length);
                }
                None
            }
        }
    }

    /// Returns the display/relative file name for `file_index`, or `None` if out of bounds.
    pub fn file_name(&self, file_index: usize) -> Option<String> {
        match &self.mode {
            FileMode::SingleFile { .. } => {
                if file_index == 0 {
                    Some(self.name.clone())
                } else {
                    None
                }
            }
            FileMode::MultiFile { files } => files.get(file_index).map(|f| f.path.join("/")),
        }
    }

    pub fn piece_hash(&self, index: usize) -> Option<&[u8; 20]> {
        self.pieces.get(index)
    }
}

/// Builds a BEP 53 magnet URI from raw 20-byte `info_hash`, optional display `name`,
/// and deduplicated `trackers` list.
pub fn build_magnet_uri(info_hash: &[u8; 20], name: &str, trackers: &[String]) -> String {
    let hex = InfoHash::new(*info_hash).to_hex();
    let mut uri = format!("magnet:?xt=urn:btih:{hex}");
    let trimmed_name = name.trim();
    if !trimmed_name.is_empty() {
        uri.push_str("&dn=");
        uri.push_str(&percent_encode_uri_component(trimmed_name.as_bytes()));
    }
    let mut seen: Vec<&str> = Vec::new();
    for tr in trackers {
        let trimmed = tr.trim();
        if !trimmed.is_empty() && !seen.contains(&trimmed) {
            seen.push(trimmed);
            uri.push_str("&tr=");
            uri.push_str(&percent_encode_uri_component(trimmed.as_bytes()));
        }
    }
    uri
}

/// Exports a canonical bencoded `.torrent` file by splicing `raw_info` directly under
/// the `"info"` key (preserving its exact SHA-1 `info_hash`) alongside sorted `"announce"`
/// and `"announce-list"` keys when `trackers` is non-empty.
pub fn export_torrent_bytes(
    raw_info: &[u8],
    trackers: &[String],
) -> Result<Vec<u8>, MetainfoError> {
    if raw_info.is_empty() {
        return Err(MetainfoError::MissingField("info"));
    }
    let mut dedup: Vec<&str> = Vec::new();
    for tr in trackers {
        let trimmed = tr.trim();
        if !trimmed.is_empty() && !dedup.contains(&trimmed) {
            dedup.push(trimmed);
        }
    }

    let mut out = Vec::with_capacity(raw_info.len() + 128);
    out.push(b'd');
    if let Some(first) = dedup.first() {
        // Lexicographical key order: "announce" < "announce-list" < "info"
        out.extend_from_slice(b"8:announce");
        out.extend_from_slice(&BencodeValue::Bytes(first.as_bytes().to_vec()).encode());

        let tiers = BencodeValue::List(
            dedup
                .iter()
                .map(|url| BencodeValue::List(vec![BencodeValue::Bytes(url.as_bytes().to_vec())]))
                .collect(),
        );
        out.extend_from_slice(b"13:announce-list");
        out.extend_from_slice(&tiers.encode());
    }
    out.extend_from_slice(b"4:info");
    out.extend_from_slice(raw_info);
    out.push(b'e');
    Ok(out)
}

fn percent_encode_uri_component(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(bytes.len() * 3);
    for &b in bytes {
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

fn validate_path_segment(seg: &str) -> Result<(), MetainfoError> {
    if seg.is_empty() || seg == "." || seg == ".." || seg.contains('/') || seg.contains('\\') {
        return Err(MetainfoError::UnsafePathSegment(seg.to_owned()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::sha1::sha1;

    fn sample_single_file_torrent() -> Vec<u8> {
        let piece_hash = sha1(b"hello peercraft");
        let mut info = BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(15));
        info.insert(b"name".to_vec(), BencodeValue::Bytes(b"hello.txt".to_vec()));
        info.insert(b"piece length".to_vec(), BencodeValue::Int(16384));
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(piece_hash.to_vec()));

        let mut root = BTreeMap::new();
        root.insert(
            b"announce".to_vec(),
            BencodeValue::Bytes(b"http://tracker.example.com:6969/announce".to_vec()),
        );
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        BencodeValue::Dict(root).encode()
    }

    #[test]
    fn parses_single_file_torrent_and_info_hash() {
        let raw = sample_single_file_torrent();
        let meta = Metainfo::from_bytes(&raw).unwrap();
        assert_eq!(meta.info.name, "hello.txt");
        assert_eq!(meta.total_length(), 15);
        assert_eq!(meta.num_pieces(), 1);
        assert_eq!(meta.piece_size(0), Some(15));
        assert_eq!(meta.piece_size(1), None);
        assert_eq!(
            meta.announce.as_deref(),
            Some("http://tracker.example.com:6969/announce")
        );

        let raw_info = bencode::extract_top_level_dict_value_raw(&raw, b"info")
            .unwrap()
            .unwrap();
        assert_eq!(meta.info_hash, InfoHash::from_info_bytes(raw_info));
    }

    #[test]
    fn builds_metainfo_from_raw_info_bytes_for_magnets() {
        let mut info = BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(15));
        info.insert(b"name".to_vec(), BencodeValue::Bytes(b"book.epub".to_vec()));
        info.insert(b"piece length".to_vec(), BencodeValue::Int(16384));
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(vec![0u8; 20]));
        let info_bytes = BencodeValue::Dict(info).encode();

        let tiers = vec![vec!["udp://tracker.example:1337/announce".to_owned()]];
        let meta = Metainfo::from_info_bytes(&info_bytes, &tiers).unwrap();
        assert_eq!(meta.info_hash, InfoHash::from_info_bytes(&info_bytes));
        assert_eq!(meta.info.name, "book.epub");
        assert_eq!(meta.tracker_tiers(), tiers);
    }

    #[test]
    fn rejects_path_traversal_in_name() {
        let mut info = BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(10));
        info.insert(b"name".to_vec(), BencodeValue::Bytes(b"../evil".to_vec()));
        info.insert(b"piece length".to_vec(), BencodeValue::Int(16384));
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(vec![0u8; 20]));

        let mut root = BTreeMap::new();
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let raw = BencodeValue::Dict(root).encode();

        assert!(matches!(
            Metainfo::from_bytes(&raw),
            Err(MetainfoError::UnsafePathSegment(_))
        ));
    }

    #[test]
    fn builds_magnet_uri_with_encoded_name_and_deduped_trackers() {
        let hash = [
            0xed, 0x0f, 0x01, 0x34, 0x75, 0x53, 0x5f, 0x19, 0xb5, 0x41, 0x0d, 0x68, 0xfd, 0x20,
            0xf6, 0x27, 0xe4, 0x95, 0x0b, 0x1f,
        ];
        let trackers = vec![
            "udp://tracker.opentrackr.org:1337/announce".to_owned(),
            "https://tracker.example.com/announce?k=1".to_owned(),
            "udp://tracker.opentrackr.org:1337/announce".to_owned(),
        ];
        let uri = build_magnet_uri(&hash, "Arch Linux [2026].iso", &trackers);
        assert_eq!(
            uri,
            "magnet:?xt=urn:btih:ed0f013475535f19b5410d68fd20f627e4950b1f\
             &dn=Arch%20Linux%20%5B2026%5D.iso\
             &tr=udp%3A%2F%2Ftracker.opentrackr.org%3A1337%2Fannounce\
             &tr=https%3A%2F%2Ftracker.example.com%2Fannounce%3Fk%3D1"
        );
        // Empty name omits &dn=
        let bare = build_magnet_uri(&hash, "", &[]);
        assert_eq!(
            bare,
            "magnet:?xt=urn:btih:ed0f013475535f19b5410d68fd20f627e4950b1f"
        );
    }

    #[test]
    fn export_torrent_bytes_preserves_info_hash_and_rejects_empty_raw_info() {
        assert!(matches!(
            export_torrent_bytes(&[], &[]),
            Err(MetainfoError::MissingField("info"))
        ));

        let mut info = BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(4096));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"sample.iso".to_vec()),
        );
        info.insert(b"piece length".to_vec(), BencodeValue::Int(16384));
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(vec![0xAB; 20]));
        let raw_info = BencodeValue::Dict(info).encode();
        let expected_hash = InfoHash::from_info_bytes(&raw_info);

        let trackers = vec![
            "http://t1.example/announce".to_owned(),
            "udp://t2.example:6969/announce".to_owned(),
        ];
        let exported = export_torrent_bytes(&raw_info, &trackers).unwrap();
        let parsed = Metainfo::from_bytes(&exported).unwrap();

        assert_eq!(parsed.info_hash, expected_hash);
        assert_eq!(parsed.raw_info, raw_info);
        assert_eq!(
            parsed.announce.as_deref(),
            Some("http://t1.example/announce")
        );
        assert_eq!(
            parsed.announce_list,
            vec![
                vec!["http://t1.example/announce".to_owned()],
                vec!["udp://t2.example:6969/announce".to_owned()],
            ]
        );
    }
}
