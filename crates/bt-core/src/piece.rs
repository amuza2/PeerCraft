//! Piece selection (rarest-first), block slicing, and SHA-1 piece verification.

use crate::bitfield::Bitfield;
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
}
