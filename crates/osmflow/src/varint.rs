//! Variable-length integers, as protobuf and osmflow's own files write them: 7 bits per byte, low bits first, the high
//! bit set on every byte but the last. A `u64` takes at most 10 bytes. Signed numbers are zigzag-encoded first, so
//! small steps in either direction are short.

/// Appends `v`, in 1 to 10 bytes.
#[inline]
pub fn write(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let low = u8::try_from(v & 0x7f).unwrap_or_default();
        v >>= 7;
        if v == 0 {
            out.push(low);
            return;
        }
        out.push(low | 0x80);
    }
}

/// Reads the number at `buf[*pos..]` and moves `*pos` past it.
///
/// None if `buf` ends inside the number or it does not fit 64 bits (the tenth byte may only hold the top bit); `*pos`
/// is then somewhere inside the damaged number.
#[inline]
#[must_use]
pub fn read(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let mut value = 0_u64;
    for shift in (0..64).step_by(7) {
        let byte = *buf.get(*pos)?;
        *pos += 1;
        if shift == 63 && byte > 1 {
            return None;
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Some(value);
        }
    }
    None
}

/// The number of bytes [`write`](fn@write) appends for `v`: 1 to 10.
#[must_use]
#[inline]
pub const fn len(v: u64) -> usize {
    ((64 - (v | 1).leading_zeros()) as usize).div_ceil(7)
}

/// Maps a signed number to an unsigned one, 0, -1, 1, -2, ... to 0, 1, 2, 3, ...: `(v << 1) ^ (v >> 63)`.
#[must_use]
#[inline]
pub const fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)).cast_unsigned()
}

/// The number [`zigzag`] made `v` of.
#[inline]
#[must_use]
pub const fn unzigzag(v: u64) -> i64 {
    (v >> 1).cast_signed() ^ -((v & 1).cast_signed())
}

#[cfg(test)]
mod tests {
    use super::*;

    const EDGES: [u64; 9] = [
        0,
        1,
        127,
        128,
        16_383,
        16_384,
        u32::MAX as u64,
        u64::MAX - 1,
        u64::MAX,
    ];

    #[test]
    fn numbers_round_trip_with_their_length() {
        for v in EDGES {
            let mut b = vec![0x55];
            write(&mut b, v);
            assert_eq!(b.len() - 1, len(v), "{v}");
            let mut pos = 1;
            assert_eq!(read(&b, &mut pos), Some(v));
            assert_eq!(pos, b.len());
        }
        let mut b = Vec::new();
        write(&mut b, 300);
        assert_eq!(b, [0xac, 0x02]);
    }

    #[test]
    fn damaged_numbers_are_none() {
        let mut ten = vec![0xff; 9];
        ten.push(0x02);
        let mut ok = vec![0xff; 9];
        ok.push(0x01);
        let mut eleven = vec![0xff; 10];
        eleven.push(0x01);
        for (bytes, good) in [
            (&[][..], false),
            (&[0x80], false),
            (&[0x01, 0x80], true),
            (&eleven, false),
            (&ten, false),
            (&ok, true),
        ] {
            let mut pos = 0;
            assert_eq!(read(bytes, &mut pos).is_some(), good, "{bytes:?}");
        }
    }

    #[test]
    fn signed_numbers_zigzag() {
        for v in [0, -1, 1, i64::MIN, i64::MAX, 1 << 40, -(1 << 40)] {
            assert_eq!(unzigzag(zigzag(v)), v);
        }
        assert_eq!([0, -1, 1, -2].map(zigzag), [0, 1, 2, 3]);
    }
}
