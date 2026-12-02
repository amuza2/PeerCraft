//! Piece selection (rarest-first), block slicing, and SHA-1 piece verification.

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

/// Pure rarest-first piece selector.
pub struct PiecePicker;

impl PiecePicker {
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
}
