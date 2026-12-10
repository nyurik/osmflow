//! Lists of IDs as bytes, as the node lists of ways are kept: each ID as its step from the one before.

use osmflow::varint;

use crate::cursor::Cursor;

/// The IDs [`pack_ids`] wrote; none if `bytes` are damaged.
#[must_use]
pub fn unpack_ids(bytes: &[u8]) -> Option<Vec<i64>> {
    let mut cursor = Cursor::new(bytes);
    let mut prev = 0_i64;
    let mut ids = Vec::new();
    while !cursor.is_empty() {
        prev = prev.wrapping_add(cursor.signed()?);
        ids.push(prev);
    }
    Some(ids)
}

/// Appends IDs as the step from the one before (from 0 for the first), zigzagged, as varints.
pub fn pack_ids(out: &mut Vec<u8>, ids: impl Iterator<Item = i64>) {
    let mut prev = 0_i64;
    for id in ids {
        varint::write(out, varint::zigzag(id.wrapping_sub(prev)));
        prev = id;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn packed(ids: &[i64]) -> Vec<u8> {
        let mut b = Vec::new();
        pack_ids(&mut b, ids.iter().copied());
        b
    }

    #[test]
    fn ids_round_trip() {
        let big = 1_i64 << 36;
        for ids in [
            &[][..],
            &[7],
            &[1, 2, 3, 1000, 1001],
            &[1000, 999, 5, 4],
            &[big, big + 1, big - 3, big + 70_000],
            &[big, -big, 3, i64::MAX, i64::MIN, 0],
        ] {
            assert_eq!(unpack_ids(&packed(ids)).as_deref(), Some(ids));
        }
        assert_eq!(packed(&[]), b"");
    }

    #[test]
    fn damaged_ids_are_none() {
        assert_eq!(unpack_ids(&[0x80]), None);
        assert_eq!(unpack_ids(&[0xff; 11]), None);
    }

    #[test]
    fn ids_have_known_bytes() {
        // Steps 100, +1, -2, +300 zigzag to 200, 2, 3, 600: LEB128 of 200 is c8 01, of 600 d8 04
        assert_eq!(
            packed(&[100, 101, 99, 399]),
            [0xc8, 0x01, 0x02, 0x03, 0xd8, 0x04]
        );
    }
}
