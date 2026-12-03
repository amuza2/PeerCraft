//! Piece selection (rarest-first, sequential, streaming), block slicing, and SHA-1 verification.

use crate::bitfield::Bitfield;
use crate::engine::FilePriority;
use crate::metainfo::{FileMode, Info};
use crate::sha1::sha1;

/// Standard BitTorrent block request size (16 KiB).
pub const DEFAULT_BLOCK_SIZE: u32 = 16 * 1024;

/// A single sub-piece block request specification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockSpec {
    pub piece_index: u32,
    pub begin: u32,
    pub length: u32,
}

/// Per-torrent streaming priority window for watch-without-waiting playback.
///
/// Guides [`PiecePicker`] to prioritize:
/// 1. `start_piece` (current playback cursor piece),
/// 2. `head_pieces` and `tail_pieces` (container header/footer boundary pieces of the streamed file),
/// 3. remaining lookahead window pieces in ascending order (clamped to `file_last_piece`),
/// 4. normal file priority / rarest-first (or sequential) order for everything else.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamCursor {
    /// Index of the file currently being streamed within the torrent's file list.
    pub file_index: usize,
    /// First piece overlapping the streamed file (inclusive).
    pub file_first_piece: u32,
    /// Last piece overlapping the streamed file (inclusive).
    pub file_last_piece: u32,
    /// Current playback cursor piece index.
    pub start_piece: u32,
    /// Number of sequential lookahead pieces starting at `start_piece` (inclusive).
    pub window_pieces: u32,
    /// Leading boundary pieces of the streamed file (e.g. MP4 `ftyp`/`moov`, MKV EBML header).
    pub head_pieces: Vec<u32>,
    /// Trailing boundary pieces of the streamed file (e.g. MP4 trailing `moov`, MKV cues).
    pub tail_pieces: Vec<u32>,
}

impl StreamCursor {
    /// Returns a sensible lookahead window in pieces (~16 MiB, clamped to `4..=64` pieces).
    pub fn default_window_pieces(piece_length: u64) -> u32 {
        let target_bytes: u64 = 16 * 1024 * 1024;
        (target_bytes / piece_length.max(1)).clamp(4, 64) as u32
    }

    /// Builds a [`StreamCursor`] scoped to `file_index` in `info`, computing leading and trailing
    /// boundary pieces for container headers/indices. Returns `None` if `file_index` is out of
    /// bounds, empty (`length == 0`), or the torrent has no pieces.
    pub fn for_file(info: &Info, file_index: usize, window_pieces: u32) -> Option<Self> {
        let num_pieces = info.pieces.len();
        if num_pieces == 0 {
            return None;
        }
        let (file_start, file_len) = info.file_byte_range(file_index)?;
        if file_len == 0 {
            return None;
        }
        let piece_len = info.piece_length.max(1);
        let max_piece = (num_pieces - 1) as u32;
        let first_piece = ((file_start / piece_len) as u32).min(max_piece);
        let last_piece = (((file_start.saturating_add(file_len - 1)) / piece_len) as u32)
            .min(max_piece)
            .max(first_piece);

        let span = last_piece - first_piece + 1;
        // Fetch up to ~2 MiB (1..=2 pieces) from the start and end of the file for container headers/footers.
        let boundary_count = ((2 * 1024 * 1024) / piece_len).clamp(1, 2) as u32;
        let head_count = boundary_count.min(span);
        let head_pieces: Vec<u32> = (first_piece..first_piece + head_count).collect();

        let tail_start = last_piece
            .saturating_sub(boundary_count.saturating_sub(1))
            .max(first_piece);
        let tail_pieces: Vec<u32> = (tail_start..=last_piece)
            .filter(|p| !head_pieces.contains(p))
            .collect();

        Some(Self {
            file_index,
            file_first_piece: first_piece,
            file_last_piece: last_piece,
            start_piece: first_piece,
            window_pieces: window_pieces.max(1),
            head_pieces,
            tail_pieces,
        })
    }

    /// Moves the playback cursor to `piece_index`, clamped to `[file_first_piece, file_last_piece]`.
    /// Returns `true` if `start_piece` changed.
    pub fn seek_to_piece(&mut self, piece_index: u32) -> bool {
        let clamped = piece_index.clamp(self.file_first_piece, self.file_last_piece);
        if clamped != self.start_piece {
            self.start_piece = clamped;
            true
        } else {
            false
        }
    }

    /// Moves the playback cursor to the piece covering `file_offset` bytes into the streamed file.
    /// Returns `true` if `start_piece` changed.
    pub fn seek_to_file_offset(
        &mut self,
        file_start_byte: u64,
        file_offset: u64,
        piece_length: u64,
    ) -> bool {
        let piece_index =
            (file_start_byte.saturating_add(file_offset) / piece_length.max(1)) as u32;
        self.seek_to_piece(piece_index)
    }

    /// Inclusive end of the sequential lookahead window, clamped to `file_last_piece`.
    fn lookahead_end_inclusive(&self, num_pieces: usize) -> u32 {
        let max_valid = num_pieces.saturating_sub(1) as u32;
        self.start_piece
            .saturating_add(self.window_pieces.saturating_sub(1))
            .min(self.file_last_piece)
            .min(max_valid)
    }
}

/// Splits a piece of `piece_size` bytes into sequential [`BlockSpec`] requests.
pub fn blocks_for_piece(piece_index: u32, piece_size: u64, block_size: u32) -> Vec<BlockSpec> {
    let bs = u64::from(block_size.max(1));
    let mut blocks = Vec::new();
    let mut offset = 0u64;
    while offset < piece_size {
        let len = (piece_size - offset).min(bs) as u32;
        blocks.push(BlockSpec {
            piece_index,
            begin: offset as u32,
            length: len,
        });
        offset += u64::from(len);
    }
    blocks
}

/// Verifies a downloaded piece against its expected 20-byte SHA-1 digest.
pub fn verify_piece(data: &[u8], expected_hash: &[u8; 20]) -> bool {
    &sha1(data) == expected_hash
}

/// Computes each piece's effective [`FilePriority`] from the files whose byte ranges
/// overlap `[piece_index * piece_length .. end]`:
/// - All overlapping files `Skip` -> `FilePriority::Skip`
/// - Any overlapping file `High` -> `FilePriority::High`
/// - Otherwise (at least one `Normal`) -> `FilePriority::Normal`
pub fn compute_piece_priorities(
    info: &Info,
    file_priorities: &[FilePriority],
) -> Vec<FilePriority> {
    let num_pieces = info.pieces.len();
    let mut piece_prios = vec![FilePriority::Skip; num_pieces];
    if num_pieces == 0 {
        return piece_prios;
    }

    let piece_len = info.piece_length.max(1);
    match &info.mode {
        FileMode::SingleFile { length } => {
            if *length > 0 {
                let prio = file_priorities
                    .first()
                    .copied()
                    .unwrap_or(FilePriority::Normal);
                piece_prios.fill(prio);
            }
        }
        FileMode::MultiFile { files } => {
            let mut offset = 0u64;
            for (idx, f) in files.iter().enumerate() {
                let end = offset.saturating_add(f.length);
                let prio = file_priorities
                    .get(idx)
                    .copied()
                    .unwrap_or(FilePriority::Normal);
                if f.length > 0 && prio != FilePriority::Skip {
                    let first_piece = (offset / piece_len) as usize;
                    let last_piece = ((end - 1) / piece_len) as usize;
                    let end_piece = last_piece.min(num_pieces - 1);
                    for slot in &mut piece_prios[first_piece..=end_piece] {
                        if prio > *slot {
                            *slot = prio;
                        }
                    }
                }
                offset = end;
            }
        }
    }
    piece_prios
}

/// Pure rarest-first, sequential, and streaming piece selector.
pub struct PiecePicker;

impl PiecePicker {
    fn is_stream_candidate(
        piece_idx: u32,
        num_pieces: usize,
        our_bitfield: &Bitfield,
        peer_bitfield: &Bitfield,
        in_flight: Option<&Bitfield>,
        piece_priorities: &[FilePriority],
    ) -> bool {
        let idx = piece_idx as usize;
        if idx >= num_pieces {
            return false;
        }
        let prio = piece_priorities
            .get(idx)
            .copied()
            .unwrap_or(FilePriority::Normal);
        prio != FilePriority::Skip
            && !our_bitfield.has_piece(idx)
            && peer_bitfield.has_piece(idx)
            && in_flight.is_none_or(|inf| !inf.has_piece(idx))
    }

    fn select_from_stream_cursor(
        cursor: &StreamCursor,
        our_bitfield: &Bitfield,
        peer_bitfield: &Bitfield,
        in_flight: Option<&Bitfield>,
        piece_priorities: &[FilePriority],
    ) -> Option<u32> {
        let num_pieces = our_bitfield.num_pieces().min(peer_bitfield.num_pieces());
        if num_pieces == 0 {
            return None;
        }

        // 1. Current cursor piece.
        if Self::is_stream_candidate(
            cursor.start_piece,
            num_pieces,
            our_bitfield,
            peer_bitfield,
            in_flight,
            piece_priorities,
        ) {
            return Some(cursor.start_piece);
        }

        // 2. Leading boundary (head) pieces of the streamed file.
        for &p in &cursor.head_pieces {
            if Self::is_stream_candidate(
                p,
                num_pieces,
                our_bitfield,
                peer_bitfield,
                in_flight,
                piece_priorities,
            ) {
                return Some(p);
            }
        }

        // 3. Trailing boundary (tail) pieces of the streamed file.
        for &p in &cursor.tail_pieces {
            if Self::is_stream_candidate(
                p,
                num_pieces,
                our_bitfield,
                peer_bitfield,
                in_flight,
                piece_priorities,
            ) {
                return Some(p);
            }
        }

        // 4. Remaining lookahead window pieces in ascending order.
        let win_start = cursor.start_piece.saturating_add(1);
        let win_end = cursor.lookahead_end_inclusive(num_pieces);
        if win_start <= win_end {
            for p in win_start..=win_end {
                if Self::is_stream_candidate(
                    p,
                    num_pieces,
                    our_bitfield,
                    peer_bitfield,
                    in_flight,
                    piece_priorities,
                ) {
                    return Some(p);
                }
            }
        }

        None
    }

    /// Streaming-aware piece selector:
    /// prioritizes **current cursor piece** -> **head/tail boundary pieces** ->
    /// **lookahead window pieces** (ascending), then falls back to normal prioritized
    /// sequential or rarest-first selection while strictly preserving `FilePriority::Skip`.
    pub fn select_streaming(
        cursor: &StreamCursor,
        our_bitfield: &Bitfield,
        peer_bitfield: &Bitfield,
        in_flight: &Bitfield,
        availability: &[u32],
        piece_priorities: &[FilePriority],
        sequential_fallback: bool,
    ) -> Option<u32> {
        if let Some(p) = Self::select_from_stream_cursor(
            cursor,
            our_bitfield,
            peer_bitfield,
            Some(in_flight),
            piece_priorities,
        ) {
            return Some(p);
        }

        if sequential_fallback {
            Self::select_sequential_prioritized(
                our_bitfield,
                peer_bitfield,
                in_flight,
                piece_priorities,
            )
        } else {
            Self::select_rarest_first_prioritized(
                our_bitfield,
                peer_bitfield,
                in_flight,
                availability,
                piece_priorities,
            )
        }
    }

    /// Streaming-aware block-level endgame selector:
    /// prioritizes any missing piece in the active streaming cursor/head/tail/lookahead window
    /// (even if already in-flight so fast peers can assist slow peers on the playback frontier),
    /// then falls back to [`Self::select_endgame_least_active`], strictly respecting `Skip`.
    pub fn select_streaming_endgame(
        cursor: &StreamCursor,
        our_bitfield: &Bitfield,
        peer_bitfield: &Bitfield,
        piece_priorities: &[FilePriority],
        active_workers: &[usize],
    ) -> Option<u32> {
        if let Some(p) = Self::select_from_stream_cursor(
            cursor,
            our_bitfield,
            peer_bitfield,
            None,
            piece_priorities,
        ) {
            return Some(p);
        }

        Self::select_endgame_least_active(
            our_bitfield,
            peer_bitfield,
            piece_priorities,
            active_workers,
        )
    }

    /// Selects the rarest piece that:
    /// 1. We do not already have (`!our_bitfield.has_piece(i)`),
    /// 2. The candidate peer has (`peer_bitfield.has_piece(i)`),
    /// 3. Is not already in-flight (`!in_flight.has_piece(i)`).
    ///
    /// `availability[i]` is the number of connected peers advertising piece `i`.
    pub fn select_rarest_first(
        our_bitfield: &Bitfield,
        peer_bitfield: &Bitfield,
        in_flight: &Bitfield,
        availability: &[u32],
    ) -> Option<u32> {
        let num_pieces = our_bitfield.num_pieces().min(availability.len());
        let mut best: Option<(u32, u32)> = None; // (availability_count, piece_index)

        for (idx, &count) in availability.iter().enumerate().take(num_pieces) {
            if our_bitfield.has_piece(idx)
                || in_flight.has_piece(idx)
                || !peer_bitfield.has_piece(idx)
            {
                continue;
            }
            match best {
                None => best = Some((count, idx as u32)),
                Some((best_count, _)) if count < best_count => best = Some((count, idx as u32)),
                _ => {}
            }
        }

        best.map(|(_, idx)| idx)
    }

    /// Sequential piece picker: selects the lowest-index missing piece that
    /// `peer_bitfield` has and that is not already `in_flight`.
    pub fn select_sequential(
        our_bitfield: &Bitfield,
        peer_bitfield: &Bitfield,
        in_flight: &Bitfield,
    ) -> Option<u32> {
        let num_pieces = our_bitfield.num_pieces().min(peer_bitfield.num_pieces());
        (0..num_pieces)
            .find(|&idx| {
                !our_bitfield.has_piece(idx)
                    && !in_flight.has_piece(idx)
                    && peer_bitfield.has_piece(idx)
            })
            .map(|idx| idx as u32)
    }

    /// Priority-aware rarest-first piece selector:
    /// evaluates priority tiers (`High`, then `Normal`) per peer against the pieces
    /// that `peer_bitfield` actually has, skips `FilePriority::Skip`, and selects
    /// rarest-first (lowest `availability`) within each tier.
    pub fn select_rarest_first_prioritized(
        our_bitfield: &Bitfield,
        peer_bitfield: &Bitfield,
        in_flight: &Bitfield,
        availability: &[u32],
        piece_priorities: &[FilePriority],
    ) -> Option<u32> {
        let num_pieces = our_bitfield
            .num_pieces()
            .min(availability.len())
            .min(peer_bitfield.num_pieces());

        for target_prio in [FilePriority::High, FilePriority::Normal] {
            let mut best: Option<(u32, u32)> = None;
            for (idx, &count) in availability.iter().enumerate().take(num_pieces) {
                let prio = piece_priorities
                    .get(idx)
                    .copied()
                    .unwrap_or(FilePriority::Normal);
                if prio != target_prio
                    || our_bitfield.has_piece(idx)
                    || in_flight.has_piece(idx)
                    || !peer_bitfield.has_piece(idx)
                {
                    continue;
                }
                match best {
                    None => best = Some((count, idx as u32)),
                    Some((best_count, _)) if count < best_count => {
                        best = Some((count, idx as u32));
                    }
                    _ => {}
                }
            }
            if let Some((_, idx)) = best {
                return Some(idx);
            }
        }

        None
    }

    /// Priority-aware sequential piece selector:
    /// skips `FilePriority::Skip` pieces, prefers `High` over `Normal`,
    /// and picks ascending piece index within each priority tier.
    pub fn select_sequential_prioritized(
        our_bitfield: &Bitfield,
        peer_bitfield: &Bitfield,
        in_flight: &Bitfield,
        piece_priorities: &[FilePriority],
    ) -> Option<u32> {
        let num_pieces = our_bitfield.num_pieces().min(peer_bitfield.num_pieces());
        for target_prio in [FilePriority::High, FilePriority::Normal] {
            if let Some(idx) = (0..num_pieces).find(|&idx| {
                let prio = piece_priorities
                    .get(idx)
                    .copied()
                    .unwrap_or(FilePriority::Normal);
                prio == target_prio
                    && !our_bitfield.has_piece(idx)
                    && !in_flight.has_piece(idx)
                    && peer_bitfield.has_piece(idx)
            }) {
                return Some(idx as u32);
            }
        }
        None
    }

    /// Priority-aware block-level endgame selector: skips `Skip` pieces, prefers `High` over
    /// `Normal`, and balances concurrent endgame peers across the least-active missing pieces
    /// (fewest `active_workers`) before stacking additional peers onto the same piece.
    pub fn select_endgame_least_active(
        our_bitfield: &Bitfield,
        peer_bitfield: &Bitfield,
        piece_priorities: &[FilePriority],
        active_workers: &[usize],
    ) -> Option<u32> {
        let num_pieces = our_bitfield.num_pieces().min(peer_bitfield.num_pieces());
        for target_prio in [FilePriority::High, FilePriority::Normal] {
            let mut best: Option<(usize, u32)> = None;
            for idx in 0..num_pieces {
                let prio = piece_priorities
                    .get(idx)
                    .copied()
                    .unwrap_or(FilePriority::Normal);
                if prio != target_prio
                    || our_bitfield.has_piece(idx)
                    || !peer_bitfield.has_piece(idx)
                {
                    continue;
                }
                let workers = active_workers.get(idx).copied().unwrap_or(0);
                match best {
                    None => best = Some((workers, idx as u32)),
                    Some((best_workers, _)) if workers < best_workers => {
                        best = Some((workers, idx as u32));
                    }
                    _ => {}
                }
            }
            if let Some((_, idx)) = best {
                return Some(idx);
            }
        }
        None
    }

    /// Priority-aware endgame fallback: skips `Skip` pieces, prefers `High` over `Normal`.
    pub fn select_endgame_prioritized(
        our_bitfield: &Bitfield,
        peer_bitfield: &Bitfield,
        piece_priorities: &[FilePriority],
    ) -> Option<u32> {
        let num_pieces = our_bitfield.num_pieces().min(peer_bitfield.num_pieces());
        for target_prio in [FilePriority::High, FilePriority::Normal] {
            if let Some(idx) = (0..num_pieces).find(|&idx| {
                let prio = piece_priorities
                    .get(idx)
                    .copied()
                    .unwrap_or(FilePriority::Normal);
                prio == target_prio && !our_bitfield.has_piece(idx) && peer_bitfield.has_piece(idx)
            }) {
                return Some(idx as u32);
            }
        }
        None
    }

    /// Endgame fallback: selects any missing piece that `peer_bitfield` has,
    /// even if another peer already has it `in_flight`, so a single slow peer
    /// cannot stall completion at 99%.
    pub fn select_endgame(our_bitfield: &Bitfield, peer_bitfield: &Bitfield) -> Option<u32> {
        (0..our_bitfield.num_pieces())
            .find(|&idx| !our_bitfield.has_piece(idx) && peer_bitfield.has_piece(idx))
            .map(|idx| idx as u32)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slices_piece_into_blocks() {
        let blocks = blocks_for_piece(2, 40_000, DEFAULT_BLOCK_SIZE);
        assert_eq!(blocks.len(), 3);
        assert_eq!(
            blocks[0],
            BlockSpec {
                piece_index: 2,
                begin: 0,
                length: 16384
            }
        );
        assert_eq!(
            blocks[1],
            BlockSpec {
                piece_index: 2,
                begin: 16384,
                length: 16384
            }
        );
        assert_eq!(
            blocks[2],
            BlockSpec {
                piece_index: 2,
                begin: 32768,
                length: 7232
            }
        );
    }

    #[test]
    fn picks_rarest_available_piece() {
        let mut ours = Bitfield::new(4);
        ours.set_piece(0);

        let mut peer = Bitfield::new(4);
        peer.set_piece(0);
        peer.set_piece(1);
        peer.set_piece(2);
        peer.set_piece(3);

        let mut in_flight = Bitfield::new(4);
        in_flight.set_piece(2);

        let availability = [10, 5, 1, 3];
        // Piece 0: already have; Piece 2: rarest (1) but in-flight; Piece 3 (3) beats Piece 1 (5).
        let picked = PiecePicker::select_rarest_first(&ours, &peer, &in_flight, &availability);
        assert_eq!(picked, Some(3));

        // Endgame ignores `in_flight` when picking remaining missing pieces.
        in_flight.set_piece(1);
        in_flight.set_piece(3);
        assert_eq!(
            PiecePicker::select_rarest_first(&ours, &peer, &in_flight, &availability),
            None
        );
        assert_eq!(PiecePicker::select_endgame(&ours, &peer), Some(1));
    }

    #[test]
    fn verifies_piece_sha1() {
        let data = b"peercraft piece payload";
        let expected = sha1(data);
        assert!(verify_piece(data, &expected));
        assert!(!verify_piece(b"corrupted", &expected));
    }

    #[test]
    fn picks_sequential_ascending_vs_rarest_first() {
        let mut ours = Bitfield::new(4);
        let mut peer = Bitfield::new(4);
        for i in 0..4 {
            peer.set_piece(i);
        }
        let in_flight = Bitfield::new(4);
        // Piece 3 is rarest (count 1), piece 0 is most common (count 10).
        let avail = [10, 8, 5, 1];

        assert_eq!(
            PiecePicker::select_rarest_first(&ours, &peer, &in_flight, &avail),
            Some(3)
        );
        for expected in 0..4u32 {
            assert_eq!(
                PiecePicker::select_sequential(&ours, &peer, &in_flight),
                Some(expected)
            );
            ours.set_piece(expected as usize);
        }
        assert_eq!(
            PiecePicker::select_sequential(&ours, &peer, &in_flight),
            None
        );
    }

    #[test]
    fn piece_priorities_handle_boundary_pieces_and_prioritize_high_over_normal() {
        use crate::metainfo::TorrentFile;

        // Single-file torrent with 2 pieces: Skip -> all Skip, High -> all High.
        let single_info = Info {
            name: "single.bin".to_owned(),
            piece_length: 100,
            pieces: vec![[0u8; 20]; 2],
            mode: FileMode::SingleFile { length: 150 },
            private: false,
        };
        assert_eq!(
            compute_piece_priorities(&single_info, &[FilePriority::Skip]),
            vec![FilePriority::Skip, FilePriority::Skip]
        );
        assert_eq!(
            compute_piece_priorities(&single_info, &[FilePriority::High]),
            vec![FilePriority::High, FilePriority::High]
        );

        // Multi-file torrent with piece_length = 100 and 4 pieces [0..100, 100..200, 200..300, 300..400]:
        // - file 0: 0..150   (pieces 0, 1) -> Skip
        // - file 1: 150..250 (pieces 1, 2) -> Normal  (piece 1 is a Skip+Normal boundary -> Normal!)
        // - file 2: 250..350 (pieces 2, 3) -> High    (piece 2 is a Normal+High boundary -> High!)
        let multi_info = Info {
            name: "bundle".to_owned(),
            piece_length: 100,
            pieces: vec![[0u8; 20]; 4],
            mode: FileMode::MultiFile {
                files: vec![
                    TorrentFile {
                        length: 150,
                        path: vec!["skip.bin".to_owned()],
                    },
                    TorrentFile {
                        length: 100,
                        path: vec!["normal.bin".to_owned()],
                    },
                    TorrentFile {
                        length: 100,
                        path: vec!["high.bin".to_owned()],
                    },
                ],
            },
            private: false,
        };
        let prios = compute_piece_priorities(
            &multi_info,
            &[FilePriority::Skip, FilePriority::Normal, FilePriority::High],
        );
        assert_eq!(
            prios,
            vec![
                FilePriority::Skip,
                FilePriority::Normal,
                FilePriority::High,
                FilePriority::High,
            ]
        );

        // Prioritized rarest-first: skips piece 0 (Skip), picks High (2, 3) before Normal (1)
        // even though piece 1 has lower availability (1) than pieces 2 (10) and 3 (5).
        let mut ours = Bitfield::new(4);
        let mut peer = Bitfield::new(4);
        for i in 0..4 {
            peer.set_piece(i);
        }
        let in_flight = Bitfield::new(4);
        let avail = [1, 1, 10, 5];

        assert_eq!(
            PiecePicker::select_rarest_first_prioritized(&ours, &peer, &in_flight, &avail, &prios),
            Some(3)
        );
        ours.set_piece(3);
        assert_eq!(
            PiecePicker::select_rarest_first_prioritized(&ours, &peer, &in_flight, &avail, &prios),
            Some(2)
        );
        ours.set_piece(2);
        assert_eq!(
            PiecePicker::select_rarest_first_prioritized(&ours, &peer, &in_flight, &avail, &prios),
            Some(1)
        );
        ours.set_piece(1);
        // Piece 0 is Skip -> must return None!
        assert_eq!(
            PiecePicker::select_rarest_first_prioritized(&ours, &peer, &in_flight, &avail, &prios),
            None
        );

        // Prioritized sequential: High ascending (2, 3), then Normal (1), never Skip (0).
        let mut ours_seq = Bitfield::new(4);
        assert_eq!(
            PiecePicker::select_sequential_prioritized(&ours_seq, &peer, &in_flight, &prios),
            Some(2)
        );
        ours_seq.set_piece(2);
        assert_eq!(
            PiecePicker::select_sequential_prioritized(&ours_seq, &peer, &in_flight, &prios),
            Some(3)
        );
        ours_seq.set_piece(3);
        assert_eq!(
            PiecePicker::select_sequential_prioritized(&ours_seq, &peer, &in_flight, &prios),
            Some(1)
        );
        ours_seq.set_piece(1);
        assert_eq!(
            PiecePicker::select_sequential_prioritized(&ours_seq, &peer, &in_flight, &prios),
            None
        );
    }

    #[test]
    fn per_peer_priority_fallback_selects_normal_when_peer_lacks_high() {
        // Piece 0 = Normal, Piece 1 = High, Piece 2 = Skip.
        let prios = [FilePriority::Normal, FilePriority::High, FilePriority::Skip];
        let ours = Bitfield::new(3);
        let in_flight = Bitfield::new(3);
        let avail = [5, 1, 1];

        // Peer holds only Piece 0 (Normal) -> must fall back from High to Normal and return Some(0).
        let mut peer_normal_only = Bitfield::new(3);
        peer_normal_only.set_piece(0);
        assert_eq!(
            PiecePicker::select_rarest_first_prioritized(
                &ours,
                &peer_normal_only,
                &in_flight,
                &avail,
                &prios,
            ),
            Some(0)
        );
        assert_eq!(
            PiecePicker::select_sequential_prioritized(
                &ours,
                &peer_normal_only,
                &in_flight,
                &prios,
            ),
            Some(0)
        );
        assert_eq!(
            PiecePicker::select_endgame_prioritized(&ours, &peer_normal_only, &prios),
            Some(0)
        );

        // Peer holding only Skip piece -> must return None across all pickers.
        let mut peer_skip_only = Bitfield::new(3);
        peer_skip_only.set_piece(2);
        assert_eq!(
            PiecePicker::select_rarest_first_prioritized(
                &ours,
                &peer_skip_only,
                &in_flight,
                &avail,
                &prios,
            ),
            None
        );
        assert_eq!(
            PiecePicker::select_sequential_prioritized(&ours, &peer_skip_only, &in_flight, &prios),
            None
        );
        assert_eq!(
            PiecePicker::select_endgame_prioritized(&ours, &peer_skip_only, &prios),
            None
        );
    }

    #[test]
    fn endgame_least_active_balances_peers_and_respects_priorities() {
        let ours = Bitfield::new(4);
        let mut peer = Bitfield::new(4);
        for i in 0..4 {
            peer.set_piece(i);
        }
        let prios = vec![
            FilePriority::Normal,
            FilePriority::Normal,
            FilePriority::High,
            FilePriority::Skip,
        ];

        // High-priority piece 2 wins even if Normal pieces have fewer workers.
        assert_eq!(
            PiecePicker::select_endgame_least_active(&ours, &peer, &prios, &[0, 0, 2, 0]),
            Some(2)
        );

        // Once High piece 2 is verified, picks least-active Normal piece (piece 1 has 1 worker vs piece 0's 2).
        let mut ours_done_high = Bitfield::new(4);
        ours_done_high.set_piece(2);
        assert_eq!(
            PiecePicker::select_endgame_least_active(&ours_done_high, &peer, &prios, &[2, 1, 0, 0]),
            Some(1)
        );
        // Never picks Skip piece 3 even when it has 0 workers.
        let mut ours_only_skip = Bitfield::new(4);
        ours_only_skip.set_piece(0);
        ours_only_skip.set_piece(1);
        ours_only_skip.set_piece(2);
        assert_eq!(
            PiecePicker::select_endgame_least_active(&ours_only_skip, &peer, &prios, &[1, 1, 1, 0]),
            None
        );
    }

    #[test]
    fn streaming_picker_prioritizes_cursor_head_tail_lookahead_and_handles_seeks() {
        // 12-piece torrent; piece 8 is rarest (avail=1) and High priority,
        // while streamed file spans pieces 0..=11 with cursor at 4, window=3 (4,5,6),
        // head=[0, 1], tail=[11].
        let num_pieces = 12;
        let mut ours = Bitfield::new(num_pieces);
        let mut peer = Bitfield::new(num_pieces);
        for i in 0..num_pieces {
            peer.set_piece(i);
        }
        let in_flight = Bitfield::new(num_pieces);
        let avail = [10, 10, 9, 8, 10, 10, 10, 7, 1, 6, 5, 10];
        let mut prios = vec![FilePriority::Normal; num_pieces];
        prios[8] = FilePriority::High;
        prios[2] = FilePriority::Skip;

        let mut cursor = StreamCursor {
            file_index: 0,
            file_first_piece: 0,
            file_last_piece: 11,
            start_piece: 4,
            window_pieces: 3,
            head_pieces: vec![0, 1],
            tail_pieces: vec![11],
        };

        // Expected order:
        // 1. cursor start_piece (4)
        // 2. head_pieces (0, 1)
        // 3. tail_pieces (11)
        // 4. remaining lookahead window (5, 6)
        // 5. normal rarest-first / priority fallback: High piece 8 before Normal pieces (10, 9, 7, 3)
        //    and NEVER Skip piece 2!
        let expected_before_seek = [4u32, 0, 1, 11, 5, 6, 8];
        for &exp in &expected_before_seek {
            let picked = PiecePicker::select_streaming(
                &cursor, &ours, &peer, &in_flight, &avail, &prios, false,
            );
            assert_eq!(picked, Some(exp));
            ours.set_piece(exp as usize);
        }

        // Now seek cursor to piece 9 (window 3 -> 9, 10, 11; 11 already verified).
        assert!(cursor.seek_to_piece(9));
        assert_eq!(
            PiecePicker::select_streaming(&cursor, &ours, &peer, &in_flight, &avail, &prios, true),
            Some(9)
        );
        ours.set_piece(9);
        assert_eq!(
            PiecePicker::select_streaming(&cursor, &ours, &peer, &in_flight, &avail, &prios, true),
            Some(10)
        );
        ours.set_piece(10);

        // Next falls back to sequential (piece 3; piece 2 is Skip -> never picked!).
        assert_eq!(
            PiecePicker::select_streaming(&cursor, &ours, &peer, &in_flight, &avail, &prios, true),
            Some(3)
        );
        ours.set_piece(3);
        assert_eq!(
            PiecePicker::select_streaming(&cursor, &ours, &peer, &in_flight, &avail, &prios, true),
            Some(7)
        );
        ours.set_piece(7);
        // Only Skip piece 2 remains -> must return None!
        assert_eq!(
            PiecePicker::select_streaming(&cursor, &ours, &peer, &in_flight, &avail, &prios, true),
            None
        );
    }

    #[test]
    fn streaming_cursor_respects_skip_file_bounds_and_endgame() {
        use crate::metainfo::TorrentFile;

        // Multi-file torrent:
        // - file 0: 0..400 (pieces 0..=3)
        // - file 1: 400..800 (pieces 4..=7)
        let info = Info {
            name: "series".to_owned(),
            piece_length: 100,
            pieces: vec![[0u8; 20]; 8],
            private: false,
            mode: FileMode::MultiFile {
                files: vec![
                    TorrentFile {
                        length: 400,
                        path: vec!["ep1.mkv".to_owned()],
                    },
                    TorrentFile {
                        length: 400,
                        path: vec!["ep2.mkv".to_owned()],
                    },
                ],
            },
        };

        let mut cursor = StreamCursor::for_file(&info, 0, 6).expect("valid file 0");
        assert_eq!(cursor.file_first_piece, 0);
        assert_eq!(cursor.file_last_piece, 3);
        assert_eq!(cursor.head_pieces, vec![0, 1]);
        assert_eq!(cursor.tail_pieces, vec![2, 3]);

        // Seeking past file 0's end clamps to file_last_piece (3).
        cursor.seek_to_piece(7);
        assert_eq!(cursor.start_piece, 3);

        // If file 0 is Skip, streaming picker must NOT violate Skip isolation.
        let ours = Bitfield::new(8);
        let mut peer = Bitfield::new(8);
        for i in 0..8 {
            peer.set_piece(i);
        }
        let mut in_flight = Bitfield::new(8);
        let avail = [5u32; 8];
        let skip_file0 =
            compute_piece_priorities(&info, &[FilePriority::Skip, FilePriority::Normal]);
        assert_eq!(
            PiecePicker::select_streaming(
                &cursor,
                &ours,
                &peer,
                &in_flight,
                &avail,
                &skip_file0,
                true,
            ),
            Some(4)
        );

        // Streaming endgame selects cursor piece even while in-flight before falling back to least-active.
        let normal_all = vec![FilePriority::Normal; 8];
        in_flight.set_piece(3);
        assert_eq!(
            PiecePicker::select_streaming_endgame(
                &cursor,
                &ours,
                &peer,
                &normal_all,
                &[0, 0, 0, 2, 0, 0, 0, 0],
            ),
            Some(3)
        );
    }
}
