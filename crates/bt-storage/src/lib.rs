//! `bt-storage`: Piece storage, SHA-1 verification, and torrent file-offset mapping.

use std::collections::HashMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, UNIX_EPOCH};

use bt_core::{verify_piece, Bitfield, FileMode, Info};

/// Errors produced by piece storage backends.
#[derive(Debug)]
pub enum StorageError {
    Io(io::Error),
    InvalidPieceIndex(usize),
    InvalidPieceLength { expected: usize, actual: usize },
    HashMismatch { piece_index: usize },
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "storage I/O error: {e}"),
            Self::InvalidPieceIndex(idx) => write!(f, "piece index out of range: {idx}"),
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

        match &info.mode {
            FileMode::SingleFile { length } => {
                files.push(FileSpan {
                    path: base.join(&info.name),
                    start: 0,
                    length: *length,
                });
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
            }
        }

        Self { info, files }
    }

    /// Verifies any already-existing files on disk against the `.torrent` SHA-1 piece hashes,
    /// returning a [`Bitfield`] of valid pieces (and total verified bytes).
    pub fn verify_existing_pieces(&self) -> (Bitfield, u64) {
        self.verify_existing_pieces_with_progress(|_, _, _, _| {})
    }

    /// Verifies existing files on disk while invoking `on_progress(checked_pieces, total_pieces, verified_bytes, &bitfield)`
    /// roughly every 5 pieces or every 50 ms so callers can stream smooth Checking progress.
    ///
    /// Optimized to reuse a single piece buffer and keep file handles open sequentially
    /// across pieces instead of reopening files per piece.
    pub fn verify_existing_pieces_with_progress<F>(&self, mut on_progress: F) -> (Bitfield, u64)
    where
        F: FnMut(usize, usize, u64, &Bitfield),
    {
        let num_pieces = self.info.pieces.len();
        let mut bitfield = Bitfield::new(num_pieces);
        if !self.files.iter().any(|span| span.path.exists()) {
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
                    let Some((ref mut file, ref mut cursor, file_len)) = handles[span_idx] else {
                        piece_ok = false;
                        break;
                    };
                    let file_offset = overlap_start - span.start;
                    let read_len = overlap_end - overlap_start;
                    if file_offset + read_len > file_len {
                        piece_ok = false;
                        break;
                    }
                    if *cursor != file_offset {
                        if file.seek(SeekFrom::Start(file_offset)).is_err() {
                            piece_ok = false;
                            break;
                        }
                        *cursor = file_offset;
                    }
                    let buf_start = (overlap_start - piece_start) as usize;
                    let buf_end = (overlap_end - piece_start) as usize;
                    if file.read_exact(&mut buf[buf_start..buf_end]).is_err() {
                        piece_ok = false;
                        break;
                    }
                    *cursor += read_len;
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

        for span in &self.files {
            let span_end = span.start + span.length;
            let overlap_start = block_start.max(span.start);
            let overlap_end = block_end.min(span_end);
            if overlap_start >= overlap_end {
                continue;
            }
            let mut f = OpenOptions::new().read(true).open(&span.path)?;
            f.seek(SeekFrom::Start(overlap_start - span.start))?;
            let buf_start = (overlap_start - block_start) as usize;
            let buf_end = (overlap_end - block_start) as usize;
            f.read_exact(&mut buf[buf_start..buf_end])?;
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
        if !verify_piece(data, expected_hash) {
            return Err(StorageError::HashMismatch { piece_index });
        }

        let piece_start = (piece_index as u64) * self.info.piece_length;
        let piece_end = piece_start + (data.len() as u64);

        for span in &self.files {
            let span_end = span.start + span.length;
            let overlap_start = piece_start.max(span.start);
            let overlap_end = piece_end.min(span_end);
            if overlap_start >= overlap_end {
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
            let data_start = (overlap_start - piece_start) as usize;
            let data_end = (overlap_end - piece_start) as usize;
            f.write_all(&data[data_start..data_end])?;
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

        for span in &self.files {
            let span_end = span.start + span.length;
            let overlap_start = piece_start.max(span.start);
            let overlap_end = piece_end.min(span_end);
            if overlap_start >= overlap_end {
                continue;
            }
            let mut f = OpenOptions::new().read(true).open(&span.path)?;
            f.seek(SeekFrom::Start(overlap_start - span.start))?;
            let buf_start = (overlap_start - piece_start) as usize;
            let buf_end = (overlap_end - piece_start) as usize;
            f.read_exact(&mut buf[buf_start..buf_end])?;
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
}
