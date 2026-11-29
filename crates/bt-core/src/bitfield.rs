//! Piece availability bitfield (BEP 3).

/// Compact bitset tracking which pieces a client or peer has.
///
/// Bit ordering follows BEP 3: the high bit (`0x80`) of byte 0 is piece 0.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bitfield {
    bytes: Vec<u8>,
    num_pieces: usize,
}

impl Bitfield {
    /// Creates an empty bitfield for `num_pieces` pieces.
    pub fn new(num_pieces: usize) -> Self {
        let byte_len = num_pieces.div_ceil(8);
        Self {
            bytes: vec![0u8; byte_len],
            num_pieces,
        }
    }

    /// Creates a bitfield from wire bytes, validating length and spare trailing bits.
    pub fn from_bytes(bytes: Vec<u8>, num_pieces: usize) -> Option<Self> {
        let expected_len = num_pieces.div_ceil(8);
        if bytes.len() != expected_len {
            return None;
        }
        let spare_bits = expected_len * 8 - num_pieces;
        if spare_bits > 0 {
            let mask = (1u8 << spare_bits) - 1;
            if let Some(&last) = bytes.last() {
                if last & mask != 0 {
                    return None;
                }
            }
        }
        Some(Self { bytes, num_pieces })
    }

    /// Returns total piece count represented by this bitfield.
    pub const fn num_pieces(&self) -> usize {
        self.num_pieces
    }

    /// Returns the underlying BEP 3 wire bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Returns `true` if piece `index` is present.
    pub fn has_piece(&self, index: usize) -> bool {
        if index >= self.num_pieces {
            return false;
        }
        let byte = self.bytes[index / 8];
        let mask = 0x80u8 >> (index % 8);
        (byte & mask) != 0
    }

    /// Marks piece `index` as present. Returns `false` if out of range.
    pub fn set_piece(&mut self, index: usize) -> bool {
        if index >= self.num_pieces {
            return false;
        }
        let mask = 0x80u8 >> (index % 8);
        self.bytes[index / 8] |= mask;
        true
    }

    /// Clears piece `index`. Returns `false` if out of range.
    pub fn clear_piece(&mut self, index: usize) -> bool {
        if index >= self.num_pieces {
            return false;
        }
        let mask = 0x80u8 >> (index % 8);
        self.bytes[index / 8] &= !mask;
        true
    }

    /// Counts how many pieces are set.
    pub fn count_ones(&self) -> usize {
        self.bytes.iter().map(|b| b.count_ones() as usize).sum()
    }

    /// Returns `true` if all pieces are set.
    pub fn is_complete(&self) -> bool {
        self.count_ones() == self.num_pieces
    }

    /// Returns `true` if `other` has at least one piece that `self` is missing.
    pub fn has_interesting_pieces_in(&self, other: &Bitfield) -> bool {
        let len = self.bytes.len().min(other.bytes.len());
        (0..len).any(|i| (other.bytes[i] & !self.bytes[i]) != 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bitfield_set_get_and_spare_bits() {
        let mut bf = Bitfield::new(10);
        assert!(!bf.has_piece(0));
        assert!(bf.set_piece(0));
        assert!(bf.set_piece(9));
        assert!(!bf.set_piece(10));
        assert!(bf.has_piece(0));
        assert!(bf.has_piece(9));
        assert_eq!(bf.count_ones(), 2);
        assert_eq!(bf.as_bytes(), &[0b1000_0000, 0b0100_0000]);

        // Spare trailing bit set should be rejected
        assert!(Bitfield::from_bytes(vec![0, 0b0000_0001], 10).is_none());
        assert!(Bitfield::from_bytes(vec![0b1000_0000, 0b0100_0000], 10).is_some());
    }
}
