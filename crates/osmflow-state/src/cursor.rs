//! Reading what the state wrote, from the front of its bytes. Every read says whether the bytes were damaged, so a
//! cut-off or garbled value is an error and never a zero.

use osmflow::varint;

/// Bytes being read from the front.
#[derive(Clone)]
pub(crate) struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    pub(crate) const fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    /// Whether all the bytes were read.
    pub(crate) const fn is_empty(&self) -> bool {
        self.pos >= self.buf.len()
    }

    pub(crate) fn byte(&mut self) -> Option<u8> {
        let byte = *self.buf.get(self.pos)?;
        self.pos += 1;
        Some(byte)
    }

    pub(crate) fn varint(&mut self) -> Option<u64> {
        varint::read(self.buf, &mut self.pos)
    }

    /// A zigzagged number.
    pub(crate) fn signed(&mut self) -> Option<i64> {
        self.varint().map(varint::unzigzag)
    }

    /// A count of what follows, each taking at least a byte: none if more than the bytes left, so a damaged count
    /// cannot ask for a huge allocation.
    pub(crate) fn count(&mut self) -> Option<usize> {
        let n = usize::try_from(self.varint()?).ok()?;
        (n <= self.buf.len() - self.pos).then_some(n)
    }

    /// A length-prefixed run of bytes.
    pub(crate) fn bytes(&mut self) -> Option<&'a [u8]> {
        let len = usize::try_from(self.varint()?).ok()?;
        let end = self.pos.checked_add(len)?;
        let bytes = self.buf.get(self.pos..end)?;
        self.pos = end;
        Some(bytes)
    }

    pub(crate) fn string(&mut self) -> Option<String> {
        self.str().map(str::to_owned)
    }

    /// A length-prefixed string, borrowed.
    pub(crate) fn str(&mut self) -> Option<&'a str> {
        str::from_utf8(self.bytes()?).ok()
    }
}
