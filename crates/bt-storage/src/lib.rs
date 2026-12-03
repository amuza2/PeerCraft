//! `bt-storage`: Piece storage, SHA-1 verification, and torrent file-offset mapping.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, UNIX_EPOCH};

use bt_core::{bencode, verify_piece, BencodeValue, Bitfield, FileMode, FilePriority, Info};

type PartSliceMap = HashMap<usize, Vec<(usize, Vec<u8>)>>;

/// Copies exact bytes covering piece-relative range `[start..end]` from stored `.peercraft.parts`
/// slices into `dst`. Returns `true` only if the entire range is covered without gaps.
fn copy_part_range(slices: &[(usize, Vec<u8>)], start: usize, end: usize, dst: &mut [u8]) -> bool {
    if end < start || dst.len() != end - start {
        return false;
    }
    let mut cursor = start;
    while cursor < end {
        let mut advanced = false;
        for (slice_off, bytes) in slices {
            let slice_end = slice_off.saturating_add(bytes.len());
            if *slice_off <= cursor && cursor < slice_end {
                let take_end = end.min(slice_end);
                let src_start = cursor - *slice_off;
                let src_end = take_end - *slice_off;
                let dst_start = cursor - start;
                let dst_end = take_end - start;
                dst[dst_start..dst_end].copy_from_slice(&bytes[src_start..src_end]);
                cursor = take_end;
                advanced = true;
                break;
            }
        }
        if !advanced {
            return false;
        }
    }
    true
}

/// Errors produced by piece storage backends.
#[derive(Debug)]
pub enum StorageError {
    Io(io::Error),
    InvalidPieceIndex(usize),
    InvalidFileIndex(usize),
    InvalidRange {
        offset: u64,
        len: usize,
        file_length: u64,
    },
    InvalidPieceLength {
        expected: usize,
        actual: usize,
    },
    HashMismatch {
        piece_index: usize,
    },
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "storage I/O error: {e}"),
            Self::InvalidPieceIndex(idx) => write!(f, "piece index out of range: {idx}"),
            Self::InvalidFileIndex(idx) => write!(f, "file index out of range: {idx}"),
            Self::InvalidRange {
                offset,
                len,
                file_length,
            } => write!(
                f,
                "byte range {offset}..+{} out of bounds for file of length {file_length}",
                len
            ),
            Self::InvalidPieceLength { expected, actual } => {
                write!(f, "invalid piece length: expected {expected}, got {actual}")
            }
            Self::HashMismatch { piece_index } => {
                write!(f, "SHA-1 hash mismatch for piece {piece_index}")
            }
        }
    }
}

impl std::error::Error for StorageError {}

impl From<io::Error> for StorageError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

/// Abstract piece storage interface.
pub trait PieceStore {
    fn write_verified_piece(&mut self, piece_index: usize, data: &[u8])
        -> Result<(), StorageError>;
    fn read_piece(&self, piece_index: usize) -> Result<Vec<u8>, StorageError>;
}

/// In-memory [`PieceStore`] for fast deterministic tests.
pub struct MemoryPieceStore {
    info: Info,
    pieces: HashMap<usize, Vec<u8>>,
}

impl MemoryPieceStore {
    pub fn new(info: Info) -> Self {
        Self {
            info,
            pieces: HashMap::new(),
        }
    }
}

impl PieceStore for MemoryPieceStore {
    fn write_verified_piece(
        &mut self,
        piece_index: usize,
        data: &[u8],
    ) -> Result<(), StorageError> {
        let expected_len =
            self.info
                .piece_size(piece_index)
                .ok_or(StorageError::InvalidPieceIndex(piece_index))? as usize;
        if data.len() != expected_len {
            return Err(StorageError::InvalidPieceLength {
                expected: expected_len,
                actual: data.len(),
            });
        }
        let expected_hash = self
            .info
            .piece_hash(piece_index)
            .ok_or(StorageError::InvalidPieceIndex(piece_index))?;
        if !verify_piece(data, expected_hash) {
            return Err(StorageError::HashMismatch { piece_index });
        }
        self.pieces.insert(piece_index, data.to_vec());
        Ok(())
    }

    fn read_piece(&self, piece_index: usize) -> Result<Vec<u8>, StorageError> {
        self.pieces
            .get(&piece_index)
            .cloned()
            .ok_or(StorageError::InvalidPieceIndex(piece_index))
    }
}

/// File-backed [`PieceStore`] supporting single-file and multi-file torrents.
#[derive(Clone)]
pub struct FilePieceStore {
    info: Info,
    files: Vec<FileSpan>,
    file_priorities: Vec<FilePriority>,
    parts_path: PathBuf,
}

#[derive(Clone)]
struct FileSpan {
    path: PathBuf,
    start: u64,
    length: u64,
}

impl FilePieceStore {
    /// Creates a disk-backed store rooted at `base_dir`.
    pub fn new(info: Info, base_dir: impl AsRef<Path>) -> Self {
        let base = base_dir.as_ref();
        let mut files = Vec::new();
        let mut cursor = 0u64;

        let parts_path = match &info.mode {
            FileMode::SingleFile { length } => {
                files.push(FileSpan {
                    path: base.join(&info.name),
                    start: 0,
                    length: *length,
                });
                base.join(format!(".{}.peercraft.parts", info.name))
            }
            FileMode::MultiFile { files: entries } => {
                let root = base.join(&info.name);
                for entry in entries {
                    let mut path = root.clone();
                    for seg in &entry.path {
                        path.push(seg);
                    }
                    files.push(FileSpan {
                        path,
                        start: cursor,
                        length: entry.length,
                    });
                    cursor += entry.length;
                }
                root.join(".peercraft.parts")
            }
        };

        let file_priorities = vec![FilePriority::Normal; files.len()];
        Self {
            info,
            files,
            file_priorities,
            parts_path,
        }
    }

    /// Updates per-file priorities so skipped files are never created on disk when
    /// boundary pieces overlap them (skipped slices are kept in `.peercraft.parts`).
    pub fn set_file_priorities(&mut self, priorities: Vec<FilePriority>) {
        self.file_priorities = priorities;
        if self.file_priorities.len() < self.files.len() {
            self.file_priorities
                .resize(self.files.len(), FilePriority::Normal);
        }
    }

    fn is_file_skipped(&self, idx: usize) -> bool {
        self.file_priorities
            .get(idx)
            .copied()
            .unwrap_or(FilePriority::Normal)
            == FilePriority::Skip
    }

    fn load_parts_map(&self) -> PartSliceMap {
        let Ok(bytes) = fs::read(&self.parts_path) else {
            return HashMap::new();
        };
        let Ok(val) = bencode::decode(&bytes) else {
            return HashMap::new();
        };
        let Some(dict) = val.as_dict() else {
            return HashMap::new();
        };
        let mut out = HashMap::new();
        for (k, v) in dict {
            let Ok(k_str) = std::str::from_utf8(k) else {
                continue;
            };
            let Ok(idx) = k_str.parse::<usize>() else {
                continue;
            };
            if let Some(entries) = v.as_list() {
                let mut slices = Vec::new();
                for entry in entries {
                    let Some(pair) = entry.as_list() else {
                        continue;
                    };
                    let Some(offset_i64) = pair.first().and_then(BencodeValue::as_int) else {
                        continue;
                    };
                    let Some(data) = pair.get(1).and_then(BencodeValue::as_bytes) else {
                        continue;
                    };
                    if offset_i64 >= 0 && !data.is_empty() {
                        slices.push((offset_i64 as usize, data.to_vec()));
                    }
                }
                if !slices.is_empty() {
                    out.insert(idx, slices);
                }
            } else if let Some(data) = v.as_bytes() {
                // Backwards compatibility with legacy full-piece `.peercraft.parts` files.
                if !data.is_empty() {
                    out.insert(idx, vec![(0usize, data.to_vec())]);
                }
            }
        }
        out
    }

    fn write_parts_map(&self, parts: &PartSliceMap) -> io::Result<()> {
        if parts.is_empty() {
            if self.parts_path.exists() {
                let _ = fs::remove_file(&self.parts_path);
            }
            return Ok(());
        }
        if let Some(parent) = self.parts_path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut dict = BTreeMap::new();
        for (idx, slices) in parts {
            let encoded_slices: Vec<BencodeValue> = slices
                .iter()
                .map(|(offset, bytes)| {
                    BencodeValue::List(vec![
                        BencodeValue::Int(*offset as i64),
                        BencodeValue::Bytes(bytes.clone()),
                    ])
                })
                .collect();
            dict.insert(
                idx.to_string().into_bytes(),
                BencodeValue::List(encoded_slices),
            );
        }
        let encoded = BencodeValue::Dict(dict).encode();
        let tmp = self.parts_path.with_extension("parts.tmp");
        fs::write(&tmp, &encoded)?;
        fs::rename(&tmp, &self.parts_path)?;
        Ok(())
    }

    fn save_part_slices(
        &self,
        piece_index: usize,
        slices: Vec<(usize, Vec<u8>)>,
    ) -> io::Result<()> {
        let mut parts = self.load_parts_map();
        if slices.is_empty() {
            if parts.remove(&piece_index).is_none() {
                return Ok(());
            }
        } else {
            parts.insert(piece_index, slices);
        }
        self.write_parts_map(&parts)
    }

    /// Reads `piece_index` from disk (combining wanted files and `.peercraft.parts` boundary
    /// slices) and verifies it against the torrent's SHA-1 hash.
    pub fn verify_piece(&self, piece_index: usize) -> Result<bool, StorageError> {
        let expected_hash = self
            .info
            .piece_hash(piece_index)
            .ok_or(StorageError::InvalidPieceIndex(piece_index))?;
        let data = self.read_piece(piece_index)?;
        Ok(verify_piece(&data, expected_hash))
    }

    /// Verifies any already-existing files on disk against the `.torrent` SHA-1 piece hashes,
    /// returning a [`Bitfield`] of valid pieces (and total verified bytes).
    pub fn verify_existing_pieces(&self) -> (Bitfield, u64) {
        self.verify_existing_pieces_with_progress(|_, _, _, _| {})
    }

    /// Verifies existing files on disk while invoking `on_progress(checked_pieces, total_pieces, verified_bytes, &bitfield)`
    /// roughly every 8 pieces or every 50 ms so callers can stream smooth Checking progress.
    ///
    /// Optimized to reuse a single piece buffer and keep file handles open sequentially
    /// across pieces instead of reopening files per piece.
    pub fn verify_existing_pieces_with_progress<F>(&self, mut on_progress: F) -> (Bitfield, u64)
    where
        F: FnMut(usize, usize, u64, &Bitfield),
    {
        let num_pieces = self.info.pieces.len();
        let mut bitfield = Bitfield::new(num_pieces);
        let parts_map = self.load_parts_map();
        if !self.files.iter().any(|span| span.path.exists()) && parts_map.is_empty() {
            return (bitfield, 0);
        }

        // Open each existing file once and track its sequential read cursor.
        let mut handles: Vec<Option<(File, u64, u64)>> = self
            .files
            .iter()
            .map(|span| {
                let f = OpenOptions::new().read(true).open(&span.path).ok()?;
                let len = f.metadata().ok()?.len();
                Some((f, 0u64, len))
            })
            .collect();

        // Reuse a single heap buffer across all pieces.
        let mut piece_buf = vec![0u8; self.info.piece_length as usize];
        let mut verified_bytes = 0u64;
        let mut last_report = Instant::now();

        for idx in 0..num_pieces {
            if let (Some(expected_hash), Some(piece_len_u64)) =
                (self.info.piece_hash(idx), self.info.piece_size(idx))
            {
                let expected_len = piece_len_u64 as usize;
                let buf = &mut piece_buf[..expected_len];
                let piece_start = (idx as u64) * self.info.piece_length;
                let piece_end = piece_start + piece_len_u64;

                let mut piece_ok = true;
                for (span_idx, span) in self.files.iter().enumerate() {
                    let span_end = span.start + span.length;
                    let overlap_start = piece_start.max(span.start);
                    let overlap_end = piece_end.min(span_end);
                    if overlap_start >= overlap_end {
                        continue;
                    }
                    let buf_start = (overlap_start - piece_start) as usize;
                    let buf_end = (overlap_end - piece_start) as usize;
                    let file_offset = overlap_start - span.start;
                    let read_len = overlap_end - overlap_start;

                    let mut read_span_from_disk = |dst: &mut [u8]| -> bool {
                        if let Some((ref mut file, ref mut cursor, file_len)) = handles[span_idx] {
                            if file_offset + read_len <= file_len {
                                let seek_ok = if *cursor != file_offset {
                                    file.seek(SeekFrom::Start(file_offset)).is_ok()
                                } else {
                                    true
                                };
                                if seek_ok && file.read_exact(dst).is_ok() {
                                    *cursor = file_offset + read_len;
                                    return true;
                                }
                            }
                        }
                        false
                    };

                    if self.is_file_skipped(span_idx) {
                        // For skipped files, always prefer the verified `.peercraft.parts` slice
                        // over any stale/partial file on disk, falling back to disk only if absent.
                        let loaded_from_parts = parts_map.get(&idx).is_some_and(|slices| {
                            copy_part_range(
                                slices,
                                buf_start,
                                buf_end,
                                &mut buf[buf_start..buf_end],
                            )
                        });
                        if !loaded_from_parts && !read_span_from_disk(&mut buf[buf_start..buf_end])
                        {
                            piece_ok = false;
                            break;
                        }
                    } else if !read_span_from_disk(&mut buf[buf_start..buf_end]) {
                        // Wanted files must exist on disk at their exact offsets.
                        piece_ok = false;
                        break;
                    }
                }

                if piece_ok && verify_piece(buf, expected_hash) {
                    bitfield.set_piece(idx);
                    verified_bytes = verified_bytes.saturating_add(piece_len_u64);
                }
            }

            let checked = idx + 1;
            if checked == num_pieces
                || checked.is_multiple_of(8)
                || last_report.elapsed() >= Duration::from_millis(50)
            {
                on_progress(checked, num_pieces, verified_bytes, &bitfield);
                last_report = Instant::now();
            }
        }
        (bitfield, verified_bytes)
    }

    /// Returns `(size_bytes, mtime_unix_secs)` for each file in this torrent (for fast-resume).
    pub fn file_fingerprints(&self) -> Vec<(u64, u64)> {
        self.files
            .iter()
            .map(|span| match fs::metadata(&span.path) {
                Ok(meta) => {
                    let mtime = meta
                        .modified()
                        .ok()
                        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                        .map_or(0, |d| d.as_secs());
                    (meta.len(), mtime)
                }
                Err(_) => (0, 0),
            })
            .collect()
    }

    /// Validates whether every file on disk matches the persisted `(size, mtime_secs)`
    /// fingerprints (whole-second mtime precision). Returns `Ok(())` on hit or an
    /// explanatory miss reason on mismatch.
    pub fn check_fingerprints(&self, saved: &[(u64, u64)]) -> Result<(), String> {
        if saved.is_empty() {
            return Err("no saved file fingerprints".to_owned());
        }
        if saved.len() != self.files.len() {
            return Err(format!(
                "file count changed (saved {}, torrent {})",
                saved.len(),
                self.files.len()
            ));
        }
        let current = self.file_fingerprints();
        for (i, (&(cur_sz, cur_mt), &(sav_sz, sav_mt))) in
            current.iter().zip(saved.iter()).enumerate()
        {
            let name = self.files[i]
                .path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("file");
            if cur_mt == 0 && cur_sz == 0 && (sav_sz > 0 || sav_mt > 0) {
                return Err(format!("'{name}' missing on disk"));
            }
            if cur_sz != sav_sz {
                return Err(format!("'{name}' size changed ({sav_sz} -> {cur_sz})"));
            }
            if cur_mt != sav_mt {
                return Err(format!("'{name}' mtime changed ({sav_mt}s -> {cur_mt}s)"));
            }
        }
        Ok(())
    }

    /// Returns `true` if every file on disk matches the persisted `(size, mtime_secs)`
    /// fingerprints (enabling fast-resume without full SHA-1 re-hashing).
    pub fn matches_fingerprints(&self, saved: &[(u64, u64)]) -> bool {
        self.check_fingerprints(saved).is_ok()
    }

    /// Reads a single block `(begin..begin+length)` from `piece_index` directly from disk
    /// without loading the entire piece into memory.
    pub fn read_block(
        &self,
        piece_index: usize,
        begin: u32,
        length: u32,
    ) -> Result<Vec<u8>, StorageError> {
        let expected_len =
            self.info
                .piece_size(piece_index)
                .ok_or(StorageError::InvalidPieceIndex(piece_index))? as usize;
        let start = begin as usize;
        let len = length as usize;
        let end = start.saturating_add(len);
        if end > expected_len {
            return Err(StorageError::InvalidPieceLength {
                expected: expected_len,
                actual: end,
            });
        }
        let mut buf = vec![0u8; len];
        let block_start = (piece_index as u64) * self.info.piece_length + (begin as u64);
        let block_end = block_start + (len as u64);

        let mut parts_cache: Option<PartSliceMap> = None;
        for (span_idx, span) in self.files.iter().enumerate() {
            let span_end = span.start + span.length;
            let overlap_start = block_start.max(span.start);
            let overlap_end = block_end.min(span_end);
            if overlap_start >= overlap_end {
                continue;
            }
            let buf_start = (overlap_start - block_start) as usize;
            let buf_end = (overlap_end - block_start) as usize;
            let piece_slice_start =
                (overlap_start - (piece_index as u64) * self.info.piece_length) as usize;
            let piece_slice_end = piece_slice_start + (buf_end - buf_start);
            if self.is_file_skipped(span_idx) {
                let parts = parts_cache.get_or_insert_with(|| self.load_parts_map());
                let loaded_from_parts = parts.get(&piece_index).is_some_and(|slices| {
                    copy_part_range(
                        slices,
                        piece_slice_start,
                        piece_slice_end,
                        &mut buf[buf_start..buf_end],
                    )
                });
                if !loaded_from_parts {
                    let mut f = OpenOptions::new().read(true).open(&span.path)?;
                    f.seek(SeekFrom::Start(overlap_start - span.start))?;
                    f.read_exact(&mut buf[buf_start..buf_end])?;
                }
            } else {
                let mut f = OpenOptions::new().read(true).open(&span.path)?;
                f.seek(SeekFrom::Start(overlap_start - span.start))?;
                f.read_exact(&mut buf[buf_start..buf_end])?;
            }
        }

        Ok(buf)
    }

    /// Reads an arbitrary byte slice `[offset .. offset + len]` from `file_index` using an
    /// independent read-only handle so active piece writes to other offsets are never disturbed.
    ///
    /// Also resolves boundary slices stored in `.peercraft.parts` (e.g. if a previously skipped
    /// file was just promoted to `High` for streaming and shares an already-verified boundary piece).
    /// Callers must ensure all pieces overlapping `[offset .. offset + len]` are already verified.
    pub fn read_file_range(
        &self,
        file_index: usize,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, StorageError> {
        let span = self
            .files
            .get(file_index)
            .ok_or(StorageError::InvalidFileIndex(file_index))?;
        let end = offset
            .checked_add(len as u64)
            .ok_or(StorageError::InvalidRange {
                offset,
                len,
                file_length: span.length,
            })?;
        if end > span.length {
            return Err(StorageError::InvalidRange {
                offset,
                len,
                file_length: span.length,
            });
        }
        if len == 0 {
            return Ok(Vec::new());
        }

        let mut buf = vec![0u8; len];
        if !self.parts_path.exists() {
            let mut file = OpenOptions::new().read(true).open(&span.path)?;
            file.seek(SeekFrom::Start(offset))?;
            file.read_exact(&mut buf)?;
            return Ok(buf);
        }

        // Sidecar-aware read path: consult `.peercraft.parts` per overlapping piece before
        // falling back to the independent read-only file handle.
        let parts = self.load_parts_map();
        let piece_len = self.info.piece_length.max(1);
        let global_start = span.start.saturating_add(offset);
        let global_end = global_start.saturating_add(len as u64);
        let mut cursor = global_start;
        let mut file_handle: Option<File> = None;

        while cursor < global_end {
            let piece_idx = (cursor / piece_len) as usize;
            let piece_origin = (piece_idx as u64).saturating_mul(piece_len);
            let piece_end = piece_origin.saturating_add(piece_len);
            let chunk_end = global_end.min(piece_end);
            let dst_start = (cursor - global_start) as usize;
            let dst_end = (chunk_end - global_start) as usize;
            let piece_rel_start = (cursor - piece_origin) as usize;
            let piece_rel_end = (chunk_end - piece_origin) as usize;

            let loaded_from_parts = parts.get(&piece_idx).is_some_and(|slices| {
                copy_part_range(
                    slices,
                    piece_rel_start,
                    piece_rel_end,
                    &mut buf[dst_start..dst_end],
                )
            });

            if !loaded_from_parts {
                let file = match file_handle {
                    Some(ref mut f) => f,
                    None => {
                        let f = OpenOptions::new().read(true).open(&span.path)?;
                        file_handle.insert(f)
                    }
                };
                file.seek(SeekFrom::Start(cursor - span.start))?;
                file.read_exact(&mut buf[dst_start..dst_end])?;
            }

            cursor = chunk_end;
        }

        Ok(buf)
    }

    /// Removes downloaded files on disk for this torrent.
    pub fn delete_files_on_disk(&self) -> Result<(), StorageError> {
        for span in &self.files {
            if span.path.exists() {
                let _ = fs::remove_file(&span.path);
            }
        }
        if self.parts_path.exists() {
            let _ = fs::remove_file(&self.parts_path);
        }
        Ok(())
    }
}

impl PieceStore for FilePieceStore {
    fn write_verified_piece(
        &mut self,
        piece_index: usize,
        data: &[u8],
    ) -> Result<(), StorageError> {
        let expected_len =
            self.info
                .piece_size(piece_index)
                .ok_or(StorageError::InvalidPieceIndex(piece_index))? as usize;
        if data.len() != expected_len {
            return Err(StorageError::InvalidPieceLength {
                expected: expected_len,
                actual: data.len(),
            });
        }
        let expected_hash = self
            .info
            .piece_hash(piece_index)
            .ok_or(StorageError::InvalidPieceIndex(piece_index))?;
        // Verify SHA-1 over the full assembled piece buffer in memory before writing
        // wanted spans to disk or persisting skipped boundary slices to `.peercraft.parts`.
        if !verify_piece(data, expected_hash) {
            return Err(StorageError::HashMismatch { piece_index });
        }

        let piece_start = (piece_index as u64) * self.info.piece_length;
        let piece_end = piece_start + (data.len() as u64);
        let mut skipped_slices: Vec<(usize, Vec<u8>)> = Vec::new();

        for (span_idx, span) in self.files.iter().enumerate() {
            let span_end = span.start + span.length;
            let overlap_start = piece_start.max(span.start);
            let overlap_end = piece_end.min(span_end);
            if overlap_start >= overlap_end {
                continue;
            }
            let data_start = (overlap_start - piece_start) as usize;
            let data_end = (overlap_end - piece_start) as usize;
            if self.is_file_skipped(span_idx) {
                skipped_slices.push((data_start, data[data_start..data_end].to_vec()));
                continue;
            }
            if let Some(parent) = span.path.parent() {
                fs::create_dir_all(parent)?;
            }
            let mut f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .open(&span.path)?;
            f.seek(SeekFrom::Start(overlap_start - span.start))?;
            f.write_all(&data[data_start..data_end])?;
        }

        if !skipped_slices.is_empty() {
            self.save_part_slices(piece_index, skipped_slices)?;
        } else if self.parts_path.exists() {
            self.save_part_slices(piece_index, Vec::new())?;
        }

        Ok(())
    }

    fn read_piece(&self, piece_index: usize) -> Result<Vec<u8>, StorageError> {
        let expected_len =
            self.info
                .piece_size(piece_index)
                .ok_or(StorageError::InvalidPieceIndex(piece_index))? as usize;
        let mut buf = vec![0u8; expected_len];

        let piece_start = (piece_index as u64) * self.info.piece_length;
        let piece_end = piece_start + (expected_len as u64);
        let mut parts_cache: Option<PartSliceMap> = None;

        for (span_idx, span) in self.files.iter().enumerate() {
            let span_end = span.start + span.length;
            let overlap_start = piece_start.max(span.start);
            let overlap_end = piece_end.min(span_end);
            if overlap_start >= overlap_end {
                continue;
            }
            let buf_start = (overlap_start - piece_start) as usize;
            let buf_end = (overlap_end - piece_start) as usize;
            if self.is_file_skipped(span_idx) {
                let parts = parts_cache.get_or_insert_with(|| self.load_parts_map());
                let loaded_from_parts = parts.get(&piece_index).is_some_and(|slices| {
                    copy_part_range(slices, buf_start, buf_end, &mut buf[buf_start..buf_end])
                });
                if !loaded_from_parts {
                    let mut f = OpenOptions::new().read(true).open(&span.path)?;
                    f.seek(SeekFrom::Start(overlap_start - span.start))?;
                    f.read_exact(&mut buf[buf_start..buf_end])?;
                }
            } else {
                let mut f = OpenOptions::new().read(true).open(&span.path)?;
                f.seek(SeekFrom::Start(overlap_start - span.start))?;
                f.read_exact(&mut buf[buf_start..buf_end])?;
            }
        }

        Ok(buf)
    }
}

#[cfg(test)]
mod tests {
    use bt_core::sha1;

    use super::*;

    #[test]
    fn memory_store_verifies_and_reads_piece() {
        let payload = b"hello storage layer".to_vec();
        let info = Info {
            name: "hello.txt".to_owned(),
            piece_length: 64,
            pieces: vec![sha1(&payload)],
            private: false,
            mode: FileMode::SingleFile {
                length: payload.len() as u64,
            },
        };

        let mut store = MemoryPieceStore::new(info);
        assert!(matches!(
            store.write_verified_piece(0, b"wrong data........."),
            Err(StorageError::HashMismatch { piece_index: 0 })
        ));
        store.write_verified_piece(0, &payload).unwrap();
        assert_eq!(store.read_piece(0).unwrap(), payload);
    }

    #[test]
    fn file_store_verifies_existing_pieces_on_disk() {
        let piece0 = vec![0xAAu8; 64];
        let piece1 = vec![0xBBu8; 32];
        let info = Info {
            name: "existing.bin".to_owned(),
            piece_length: 64,
            pieces: vec![sha1(&piece0), sha1(&piece1)],
            private: false,
            mode: FileMode::SingleFile { length: 96 },
        };

        let tmp_dir = std::env::temp_dir().join("peercraft-storage-recheck-test");
        let _ = fs::remove_dir_all(&tmp_dir);
        let mut store = FilePieceStore::new(info.clone(), &tmp_dir);

        // Before writing anything, 0 pieces are verified.
        let (bf0, bytes0) = store.verify_existing_pieces();
        assert_eq!(bf0.count_ones(), 0);
        assert_eq!(bytes0, 0);

        // Write piece 0 only -> re-check detects piece 0 as valid and piece 1 as missing.
        store.write_verified_piece(0, &piece0).unwrap();
        let (bf1, bytes1) = store.verify_existing_pieces();
        assert!(bf1.has_piece(0));
        assert!(!bf1.has_piece(1));
        assert_eq!(bytes1, 64);

        // Write piece 1 -> re-check detects full completion.
        store.write_verified_piece(1, &piece1).unwrap();
        let (bf2, bytes2) = store.verify_existing_pieces();
        assert!(bf2.is_complete());
        assert_eq!(bytes2, 96);

        store.delete_files_on_disk().unwrap();
        assert!(!tmp_dir.join("existing.bin").exists());
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn boundary_piece_with_skipped_file_verifies_via_parts_sidecar_without_writing_skipped_file() {
        use bt_core::TorrentFile;

        // 2-file torrent where File 0 (40 bytes) is Skip, File 1 (40 bytes) is Normal,
        // and Piece 0 (64 bytes) spans the boundary across File 0 (0..40) and File 1 (40..64).
        let file0_bytes = vec![0xAAu8; 40];
        let file1_bytes = vec![0xBBu8; 40];
        let mut full = Vec::new();
        full.extend_from_slice(&file0_bytes);
        full.extend_from_slice(&file1_bytes);

        let piece0 = &full[0..64];
        let piece1 = &full[64..80];

        let info = Info {
            name: "boundary_bundle".to_owned(),
            piece_length: 64,
            pieces: vec![sha1(piece0), sha1(piece1)],
            private: false,
            mode: FileMode::MultiFile {
                files: vec![
                    TorrentFile {
                        length: 40,
                        path: vec!["skipped.bin".to_owned()],
                    },
                    TorrentFile {
                        length: 40,
                        path: vec!["wanted.bin".to_owned()],
                    },
                ],
            },
        };

        let tmp_dir = std::env::temp_dir().join(format!(
            "peercraft-storage-boundary-skip-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&tmp_dir);

        let mut store = FilePieceStore::new(info, &tmp_dir);
        store.set_file_priorities(vec![FilePriority::Skip, FilePriority::Normal]);

        store.write_verified_piece(0, piece0).unwrap();

        let skipped_path = tmp_dir.join("boundary_bundle").join("skipped.bin");
        let wanted_path = tmp_dir.join("boundary_bundle").join("wanted.bin");
        assert!(
            !skipped_path.exists(),
            "File 0 (Skip) must NOT be created in the download folder"
        );
        assert!(wanted_path.exists(), "File 1 (Normal) must be written");
        assert_eq!(fs::read(&wanted_path).unwrap(), &file1_bytes[0..24]);

        // verify_piece(0) and verify_existing_pieces() must both pass SHA-1 cleanly.
        assert!(store.verify_piece(0).unwrap());
        let (bf, verified_bytes) = store.verify_existing_pieces();
        assert!(bf.has_piece(0));
        assert!(!bf.has_piece(1));
        assert_eq!(verified_bytes, 64);

        // read_block across the skipped boundary must also return exact bytes.
        let blk = store.read_block(0, 32, 16).unwrap();
        assert_eq!(blk, &piece0[32..48]);

        store.delete_files_on_disk().unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn wanted_small_file_and_skipped_neighbor_share_piece_zero_with_exact_sidecar_offsets() {
        use bt_core::TorrentFile;

        // File A (Normal, 20 bytes < 64-byte piece) + File B (Skip, 100 bytes) share piece 0.
        let file_a: Vec<u8> = (0u8..20)
            .map(|i| i.wrapping_mul(7).wrapping_add(1))
            .collect();
        let file_b: Vec<u8> = (0u8..100)
            .map(|i| i.wrapping_mul(13).wrapping_add(5))
            .collect();
        let mut full = Vec::new();
        full.extend_from_slice(&file_a);
        full.extend_from_slice(&file_b);

        let piece0 = &full[0..64];
        let piece1 = &full[64..120];

        let info = Info {
            name: "small_wanted_bundle".to_owned(),
            piece_length: 64,
            pieces: vec![sha1(piece0), sha1(piece1)],
            private: false,
            mode: FileMode::MultiFile {
                files: vec![
                    TorrentFile {
                        length: file_a.len() as u64,
                        path: vec!["readme.nfo".to_owned()],
                    },
                    TorrentFile {
                        length: file_b.len() as u64,
                        path: vec!["skipped_payload.bin".to_owned()],
                    },
                ],
            },
        };

        let tmp_dir = std::env::temp_dir().join(format!(
            "peercraft-storage-wanted-skip-p0-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&tmp_dir);

        let mut store = FilePieceStore::new(info.clone(), &tmp_dir);
        store.set_file_priorities(vec![FilePriority::Normal, FilePriority::Skip]);

        store.write_verified_piece(0, piece0).unwrap();

        let file_a_path = tmp_dir.join("small_wanted_bundle").join("readme.nfo");
        let file_b_path = tmp_dir
            .join("small_wanted_bundle")
            .join("skipped_payload.bin");
        assert!(file_a_path.exists(), "wanted File A must be written");
        assert_eq!(fs::read(&file_a_path).unwrap(), file_a);
        assert!(
            !file_b_path.exists(),
            "skipped File B must NOT be written to disk"
        );

        // `.peercraft.parts` must contain ONLY File B's exact skipped slice at piece-relative offset 20.
        let parts_map = store.load_parts_map();
        let slices = parts_map.get(&0).expect("piece 0 skipped slice persisted");
        assert_eq!(slices.len(), 1);
        assert_eq!(slices[0].0, 20);
        assert_eq!(slices[0].1, file_b[0..44]);

        // Verification and cross-boundary reads pass cleanly.
        assert!(store.verify_piece(0).unwrap());
        assert_eq!(store.read_piece(0).unwrap(), piece0);
        assert_eq!(store.read_block(0, 12, 16).unwrap(), &piece0[12..28]);
        let (bf, verified_bytes) = store.verify_existing_pieces();
        assert!(bf.has_piece(0));
        assert!(!bf.has_piece(1));
        assert_eq!(verified_bytes, 64);

        // Fast-resume fingerprints match cleanly across reload.
        let saved_fps = store.file_fingerprints();
        let mut reloaded = FilePieceStore::new(info, &tmp_dir);
        reloaded.set_file_priorities(vec![FilePriority::Normal, FilePriority::Skip]);
        assert!(reloaded.check_fingerprints(&saved_fps).is_ok());

        // Even if a stale/corrupt skipped File B appears on disk, verification prefers `.peercraft.parts`.
        fs::write(&file_b_path, vec![0x00u8; 100]).unwrap();
        assert!(reloaded.verify_piece(0).unwrap());
        let (bf_stale, _) = reloaded.verify_existing_pieces();
        assert!(bf_stale.has_piece(0));

        // Removing the wanted File A must cause verification to fail (sidecar must not mask missing wanted file).
        fs::remove_file(&file_a_path).unwrap();
        let (bf_missing, _) = reloaded.verify_existing_pieces();
        assert!(!bf_missing.has_piece(0));
        assert!(reloaded.read_piece(0).is_err());

        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn read_file_range_reads_arbitrary_slices_across_pieces_and_parts_sidecar() {
        use bt_core::TorrentFile;

        let file0: Vec<u8> = (0u8..50)
            .map(|i| i.wrapping_mul(3).wrapping_add(1))
            .collect();
        let file1: Vec<u8> = (0u8..130)
            .map(|i| i.wrapping_mul(5).wrapping_add(7))
            .collect();
        let mut full = Vec::new();
        full.extend_from_slice(&file0);
        full.extend_from_slice(&file1);

        let piece_len = 64usize;
        let pieces: Vec<[u8; 20]> = full.chunks(piece_len).map(sha1).collect();
        let info = Info {
            name: "stream_range_test".to_owned(),
            piece_length: piece_len as u64,
            pieces,
            private: false,
            mode: FileMode::MultiFile {
                files: vec![
                    TorrentFile {
                        length: file0.len() as u64,
                        path: vec!["notes.txt".to_owned()],
                    },
                    TorrentFile {
                        length: file1.len() as u64,
                        path: vec!["video.mp4".to_owned()],
                    },
                ],
            },
        };

        let tmp_dir = std::env::temp_dir().join(format!(
            "peercraft-storage-file-range-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&tmp_dir);

        let mut store = FilePieceStore::new(info, &tmp_dir);
        // Simulate File 1 initially Skipped when Piece 0 (covering 50..64 = first 14 bytes of video.mp4) arrived.
        store.set_file_priorities(vec![FilePriority::Normal, FilePriority::Skip]);
        store.write_verified_piece(0, &full[0..64]).unwrap();

        // Promote File 1 to High for streaming and write pieces 1 and 2 directly to video.mp4.
        store.set_file_priorities(vec![FilePriority::Normal, FilePriority::High]);
        store.write_verified_piece(1, &full[64..128]).unwrap();
        store.write_verified_piece(2, &full[128..180]).unwrap();

        // Read across piece 0 (in `.peercraft.parts`), piece 1, and piece 2 seamlessly!
        let head_and_mid = store.read_file_range(1, 0, 80).unwrap();
        assert_eq!(head_and_mid, &file1[0..80]);

        let tail = store.read_file_range(1, 90, 40).unwrap();
        assert_eq!(tail, &file1[90..130]);

        let empty = store.read_file_range(1, 130, 0).unwrap();
        assert!(empty.is_empty());

        // Error checks: invalid file index and out-of-bounds byte range.
        assert!(matches!(
            store.read_file_range(5, 0, 10),
            Err(StorageError::InvalidFileIndex(5))
        ));
        assert!(matches!(
            store.read_file_range(1, 120, 20),
            Err(StorageError::InvalidRange { .. })
        ));

        let _ = fs::remove_dir_all(&tmp_dir);
    }
}
