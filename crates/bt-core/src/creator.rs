//! Deterministic `.torrent` metainfo creator with streaming SHA-1 piece hashing,
//! progress reporting, and cooperative cancellation.

use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::bencode::BencodeValue;
use crate::metainfo::{Metainfo, MetainfoError};
use crate::sha1::Sha1;

/// Minimum auto-detected piece length (32 KiB).
pub const MIN_PIECE_LENGTH: u32 = 32 * 1024;
/// Maximum auto-detected piece length (16 MiB).
pub const MAX_PIECE_LENGTH: u32 = 16 * 1024 * 1024;
/// Supported manual power-of-two piece sizes for UI selectors.
pub const PIECE_SIZE_CHOICES: &[u32] = &[
    32 * 1024,
    64 * 1024,
    128 * 1024,
    256 * 1024,
    512 * 1024,
    1024 * 1024,
    2 * 1024 * 1024,
    4 * 1024 * 1024,
    8 * 1024 * 1024,
    16 * 1024 * 1024,
];

const STREAM_BUF_SIZE: usize = 64 * 1024;
const TARGET_MAX_PIECES: u64 = 1_500;

/// Configuration for building a new `.torrent` file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateTorrentOptions {
    pub source_path: PathBuf,
    pub tracker_tiers: Vec<Vec<String>>,
    pub web_seeds: Vec<String>,
    pub comment: Option<String>,
    pub piece_length: Option<u32>,
    pub is_private: bool,
    pub source_tag: Option<String>,
    pub exclude_patterns: Vec<String>,
}

/// Errors returned while creating a `.torrent` file.
#[derive(Debug)]
pub enum CreateTorrentError {
    Io(io::Error),
    EmptyPayload,
    InvalidSourceName,
    InvalidPieceLength(u32),
    Cancelled,
    Metainfo(MetainfoError),
}

impl fmt::Display for CreateTorrentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::EmptyPayload => write!(f, "source contains 0 payload bytes"),
            Self::InvalidSourceName => write!(f, "source path has no valid UTF-8 file/folder name"),
            Self::InvalidPieceLength(n) => {
                write!(
                    f,
                    "invalid piece length {n} (must be a power of two >= 16 KiB)"
                )
            }
            Self::Cancelled => write!(f, "torrent creation cancelled"),
            Self::Metainfo(e) => write!(f, "generated metainfo failed verification: {e}"),
        }
    }
}

impl std::error::Error for CreateTorrentError {}

impl From<io::Error> for CreateTorrentError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<MetainfoError> for CreateTorrentError {
    fn from(value: MetainfoError) -> Self {
        Self::Metainfo(value)
    }
}

/// Auto-selects a power-of-two piece length between 32 KiB and 16 MiB targeting ~1,000–2,000 pieces.
pub fn auto_piece_length(total_bytes: u64) -> u32 {
    let mut piece_len = MIN_PIECE_LENGTH;
    while piece_len < MAX_PIECE_LENGTH
        && total_bytes.div_ceil(u64::from(piece_len)) > TARGET_MAX_PIECES
    {
        piece_len <<= 1;
    }
    piece_len
}

/// Builds a canonical bencoded `.torrent` file from `opts`, streaming file contents
/// sequentially across piece boundaries without loading entire files into RAM.
///
/// Calls `on_progress(bytes_hashed, total_bytes)` as data is hashed and aborts with
/// [`CreateTorrentError::Cancelled`] if `cancel` becomes `true`.
pub fn create_torrent_bytes<F>(
    opts: &CreateTorrentOptions,
    mut on_progress: F,
    cancel: &AtomicBool,
) -> Result<Vec<u8>, CreateTorrentError>
where
    F: FnMut(u64, u64),
{
    if cancel.load(Ordering::Relaxed) {
        return Err(CreateTorrentError::Cancelled);
    }

    let meta = fs::metadata(&opts.source_path)?;
    let source_name = opts
        .source_path
        .file_name()
        .and_then(|n| n.to_str())
        .filter(|n| !n.is_empty())
        .ok_or(CreateTorrentError::InvalidSourceName)?
        .to_owned();

    let is_dir = meta.is_dir();
    let mut entries: Vec<(Vec<String>, PathBuf, u64)> = Vec::new();
    if is_dir {
        collect_dir_files(
            &opts.source_path,
            &[],
            &opts.exclude_patterns,
            &mut entries,
            cancel,
        )?;
        entries.sort_by(|a, b| a.0.cmp(&b.0));
    } else {
        entries.push((
            vec![source_name.clone()],
            opts.source_path.clone(),
            meta.len(),
        ));
    }

    let total_bytes: u64 = entries.iter().map(|(_, _, len)| *len).sum();
    if total_bytes == 0 {
        return Err(CreateTorrentError::EmptyPayload);
    }

    let piece_length = match opts.piece_length {
        Some(pl) => {
            if pl < 16 * 1024 || !pl.is_power_of_two() {
                return Err(CreateTorrentError::InvalidPieceLength(pl));
            }
            pl
        }
        None => auto_piece_length(total_bytes),
    };

    on_progress(0, total_bytes);

    let piece_len_usize = piece_length as usize;
    let num_pieces = total_bytes.div_ceil(u64::from(piece_length)) as usize;
    let mut pieces_hashes = Vec::with_capacity(num_pieces * 20);
    let mut hasher = Sha1::new();
    let mut in_piece: usize = 0;
    let mut bytes_hashed: u64 = 0;
    let mut read_buf = vec![0u8; STREAM_BUF_SIZE];

    for (_, abs_path, file_len) in &entries {
        if *file_len == 0 {
            continue;
        }
        let mut file = File::open(abs_path)?;
        loop {
            if cancel.load(Ordering::Relaxed) {
                return Err(CreateTorrentError::Cancelled);
            }
            let n = file.read(&mut read_buf)?;
            if n == 0 {
                break;
            }
            let mut slice = &read_buf[..n];
            while !slice.is_empty() {
                let take = (piece_len_usize - in_piece).min(slice.len());
                hasher.update(&slice[..take]);
                in_piece += take;
                slice = &slice[take..];
                if in_piece == piece_len_usize {
                    let digest = hasher.finalize();
                    pieces_hashes.extend_from_slice(&digest);
                    hasher = Sha1::new();
                    in_piece = 0;
                }
            }
            bytes_hashed = bytes_hashed.saturating_add(n as u64);
            on_progress(bytes_hashed.min(total_bytes), total_bytes);
        }
    }

    if in_piece > 0 {
        let digest = hasher.finalize();
        pieces_hashes.extend_from_slice(&digest);
    }

    // Build `info` dictionary (BTreeMap guarantees strictly sorted keys).
    let mut info = BTreeMap::new();
    if is_dir {
        let files_list: Vec<BencodeValue> = entries
            .iter()
            .map(|(rel_parts, _, len)| {
                let mut fd = BTreeMap::new();
                fd.insert(b"length".to_vec(), BencodeValue::Int(*len as i64));
                fd.insert(
                    b"path".to_vec(),
                    BencodeValue::List(
                        rel_parts
                            .iter()
                            .map(|p| BencodeValue::Bytes(p.as_bytes().to_vec()))
                            .collect(),
                    ),
                );
                BencodeValue::Dict(fd)
            })
            .collect();
        info.insert(b"files".to_vec(), BencodeValue::List(files_list));
    } else {
        info.insert(b"length".to_vec(), BencodeValue::Int(total_bytes as i64));
    }
    info.insert(
        b"name".to_vec(),
        BencodeValue::Bytes(source_name.as_bytes().to_vec()),
    );
    info.insert(
        b"piece length".to_vec(),
        BencodeValue::Int(i64::from(piece_length)),
    );
    info.insert(b"pieces".to_vec(), BencodeValue::Bytes(pieces_hashes));
    if opts.is_private {
        info.insert(b"private".to_vec(), BencodeValue::Int(1));
    }
    if let Some(ref src) = opts.source_tag {
        let trimmed = src.trim();
        if !trimmed.is_empty() {
            info.insert(
                b"source".to_vec(),
                BencodeValue::Bytes(trimmed.as_bytes().to_vec()),
            );
        }
    }

    // Build top-level dictionary (BTreeMap guarantees strictly sorted keys).
    let mut root = BTreeMap::new();
    let clean_tiers: Vec<Vec<String>> = opts
        .tracker_tiers
        .iter()
        .map(|tier| {
            tier.iter()
                .map(|u| u.trim().to_owned())
                .filter(|u| !u.is_empty())
                .collect::<Vec<_>>()
        })
        .filter(|tier| !tier.is_empty())
        .collect();

    if let Some(first_url) = clean_tiers.first().and_then(|t| t.first()) {
        root.insert(
            b"announce".to_vec(),
            BencodeValue::Bytes(first_url.as_bytes().to_vec()),
        );
        let tiers_val = BencodeValue::List(
            clean_tiers
                .iter()
                .map(|tier| {
                    BencodeValue::List(
                        tier.iter()
                            .map(|u| BencodeValue::Bytes(u.as_bytes().to_vec()))
                            .collect(),
                    )
                })
                .collect(),
        );
        root.insert(b"announce-list".to_vec(), tiers_val);
    }

    if let Some(ref comment) = opts.comment {
        let trimmed = comment.trim();
        if !trimmed.is_empty() {
            root.insert(
                b"comment".to_vec(),
                BencodeValue::Bytes(trimmed.as_bytes().to_vec()),
            );
        }
    }

    root.insert(
        b"created by".to_vec(),
        BencodeValue::Bytes(
            concat!("PeerCraft/", env!("CARGO_PKG_VERSION"))
                .as_bytes()
                .to_vec(),
        ),
    );
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    root.insert(b"creation date".to_vec(), BencodeValue::Int(now_secs));
    root.insert(b"info".to_vec(), BencodeValue::Dict(info));

    let clean_web_seeds: Vec<String> = opts
        .web_seeds
        .iter()
        .map(|u| u.trim().to_owned())
        .filter(|u| !u.is_empty())
        .collect();
    if !clean_web_seeds.is_empty() {
        let val = if clean_web_seeds.len() == 1 {
            BencodeValue::Bytes(clean_web_seeds[0].as_bytes().to_vec())
        } else {
            BencodeValue::List(
                clean_web_seeds
                    .iter()
                    .map(|u| BencodeValue::Bytes(u.as_bytes().to_vec()))
                    .collect(),
            )
        };
        root.insert(b"url-list".to_vec(), val);
    }

    let encoded = BencodeValue::Dict(root).encode();
    // Verify round-trip validity before returning.
    let _ = Metainfo::from_bytes(&encoded)?;
    Ok(encoded)
}

fn collect_dir_files(
    dir: &Path,
    prefix: &[String],
    excludes: &[String],
    out: &mut Vec<(Vec<String>, PathBuf, u64)>,
    cancel: &AtomicBool,
) -> Result<(), CreateTorrentError> {
    if cancel.load(Ordering::Relaxed) {
        return Err(CreateTorrentError::Cancelled);
    }
    let mut children: Vec<(String, PathBuf)> = Vec::new();
    for entry_res in fs::read_dir(dir)? {
        let entry = entry_res?;
        let path = entry.path();
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if matches_exclude_pattern(&name, excludes) {
            continue;
        }
        children.push((name, path));
    }
    children.sort_by(|a, b| a.0.cmp(&b.0));

    for (name, path) in children {
        let meta = fs::metadata(&path)?;
        let mut rel = prefix.to_vec();
        rel.push(name);
        if meta.is_dir() {
            collect_dir_files(&path, &rel, excludes, out, cancel)?;
        } else if meta.is_file() {
            out.push((rel, path, meta.len()));
        }
    }
    Ok(())
}

/// Matches a filename against optional substring or simple `*`/`?` glob patterns (case-insensitive).
pub fn matches_exclude_pattern(name: &str, patterns: &[String]) -> bool {
    let name_lc = name.to_ascii_lowercase();
    for pat in patterns {
        let trimmed = pat.trim();
        if trimmed.is_empty() {
            continue;
        }
        let pat_lc = trimmed.to_ascii_lowercase();
        if pat_lc.contains('*') || pat_lc.contains('?') {
            if glob_match(pat_lc.as_bytes(), name_lc.as_bytes()) {
                return true;
            }
        } else if name_lc.contains(&pat_lc) {
            return true;
        }
    }
    false
}

fn glob_match(pat: &[u8], text: &[u8]) -> bool {
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_idx: Option<usize> = None;
    let mut match_idx: usize = 0;

    while ti < text.len() {
        if pi < pat.len() && (pat[pi] == b'?' || pat[pi] == text[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < pat.len() && pat[pi] == b'*' {
            star_idx = Some(pi);
            match_idx = ti;
            pi += 1;
        } else if let Some(si) = star_idx {
            pi = si + 1;
            match_idx += 1;
            ti = match_idx;
        } else {
            return false;
        }
    }
    while pi < pat.len() && pat[pi] == b'*' {
        pi += 1;
    }
    pi == pat.len()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bencode;
    use crate::metainfo::FileMode;

    fn make_temp_dir(tag: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "peercraft-creator-{tag}-{}-{nanos}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn auto_piece_length_picks_valid_powers_of_two() {
        for &size in &[
            1024u64,
            10 * 1024 * 1024,
            500 * 1024 * 1024,
            4 * 1024 * 1024 * 1024,
            100 * 1024 * 1024 * 1024,
        ] {
            let pl = auto_piece_length(size);
            assert!(pl.is_power_of_two(), "piece_length {pl} must be power of 2");
            assert!((MIN_PIECE_LENGTH..=MAX_PIECE_LENGTH).contains(&pl));
        }
    }

    #[test]
    fn creates_single_file_and_multi_file_torrents_with_private_source_trackers_and_web_seeds() {
        let tmp = make_temp_dir("roundtrip");
        let single = tmp.join("movie.mkv");
        let single_data: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
        fs::write(&single, &single_data).unwrap();

        let cancel = AtomicBool::new(false);
        let mut last_progress = (0u64, 0u64);
        let base_opts = CreateTorrentOptions {
            source_path: single.clone(),
            tracker_tiers: vec![
                vec!["https://t1.example/announce".to_owned()],
                vec![
                    "udp://t2.example:6969/announce".to_owned(),
                    "http://t3.example/announce".to_owned(),
                ],
            ],
            web_seeds: vec![
                "https://cdn1.example/files/".to_owned(),
                "https://cdn2.example/files/".to_owned(),
            ],
            comment: Some("Created by test".to_owned()),
            piece_length: Some(32 * 1024),
            is_private: true,
            source_tag: None,
            exclude_patterns: Vec::new(),
        };

        let bytes_no_src = create_torrent_bytes(
            &base_opts,
            |done, total| last_progress = (done, total),
            &cancel,
        )
        .unwrap();
        assert_eq!(
            last_progress,
            (single_data.len() as u64, single_data.len() as u64)
        );

        let meta_no_src = Metainfo::from_bytes(&bytes_no_src).unwrap();
        assert_eq!(meta_no_src.info.name, "movie.mkv");
        assert!(meta_no_src.info.private);
        assert_eq!(meta_no_src.comment.as_deref(), Some("Created by test"));
        assert_eq!(
            meta_no_src.announce.as_deref(),
            Some("https://t1.example/announce")
        );
        assert_eq!(meta_no_src.announce_list, base_opts.tracker_tiers);
        assert_eq!(
            meta_no_src.info.mode,
            FileMode::SingleFile {
                length: single_data.len() as u64
            }
        );

        // Verify web seeds (`url-list`) encoded accurately in top-level dict.
        let root_val = bencode::decode(&bytes_no_src).unwrap();
        let url_list = root_val
            .as_dict()
            .unwrap()
            .get(b"url-list".as_slice())
            .and_then(BencodeValue::as_list)
            .unwrap();
        assert_eq!(url_list.len(), 2);

        // Setting `source_tag` must change the info_hash.
        let mut tagged_opts = base_opts.clone();
        tagged_opts.source_tag = Some("MYTRACKER".to_owned());
        let bytes_with_src = create_torrent_bytes(&tagged_opts, |_, _| {}, &cancel).unwrap();
        let meta_with_src = Metainfo::from_bytes(&bytes_with_src).unwrap();
        assert_ne!(meta_no_src.info_hash, meta_with_src.info_hash);

        // Multi-file directory with exclude patterns (.DS_Store, *.tmp).
        let album = tmp.join("Album");
        fs::create_dir_all(album.join("sub")).unwrap();
        fs::write(album.join("b.txt"), vec![0x22u8; 20_000]).unwrap();
        fs::write(album.join("a.txt"), vec![0x11u8; 20_000]).unwrap();
        fs::write(album.join(".DS_Store"), b"junk").unwrap();
        fs::write(album.join("sub/c.txt"), vec![0x33u8; 20_000]).unwrap();
        fs::write(album.join("sub/ignore.tmp"), b"temp").unwrap();

        let dir_opts = CreateTorrentOptions {
            source_path: album,
            tracker_tiers: Vec::new(),
            web_seeds: Vec::new(),
            comment: None,
            piece_length: None,
            is_private: false,
            source_tag: None,
            exclude_patterns: vec![".DS_Store".to_owned(), "*.tmp".to_owned()],
        };
        let dir_bytes = create_torrent_bytes(&dir_opts, |_, _| {}, &cancel).unwrap();
        let dir_meta = Metainfo::from_bytes(&dir_bytes).unwrap();
        assert!(!dir_meta.info.private);
        let FileMode::MultiFile { files } = &dir_meta.info.mode else {
            panic!("expected MultiFile mode");
        };
        let rels: Vec<String> = files.iter().map(|f| f.path.join("/")).collect();
        assert_eq!(rels, vec!["a.txt", "b.txt", "sub/c.txt"]);

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn cancel_flag_aborts_hashing_cleanly() {
        let tmp = make_temp_dir("cancel");
        let file = tmp.join("big.bin");
        fs::write(&file, vec![0xABu8; 256 * 1024]).unwrap();

        let cancel = AtomicBool::new(true);
        let opts = CreateTorrentOptions {
            source_path: file,
            tracker_tiers: Vec::new(),
            web_seeds: Vec::new(),
            comment: None,
            piece_length: Some(32 * 1024),
            is_private: false,
            source_tag: None,
            exclude_patterns: Vec::new(),
        };
        let res = create_torrent_bytes(&opts, |_, _| {}, &cancel);
        assert!(matches!(res, Err(CreateTorrentError::Cancelled)));

        let _ = fs::remove_dir_all(&tmp);
    }
}
