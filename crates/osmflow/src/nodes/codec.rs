//! The encoding of node locations shared by all stores.
//!
//! Locations are 1e-7 degree integers, as in OSM PBF files, so they come back exactly. Node IDs are
//! grouped into blocks of 64 consecutive IDs. A block stores which of its IDs are present, its
//! first location as the step from its page's base location, and each further location as the step
//! from the previous one: bit-packed, as varints, or as plain integers, whichever is smallest.
//!
//! A page is a run of blocks in ID order, starting with a table of its blocks, so a lookup goes
//! straight to its block. Its header has a CRC-32 of the page, to find damaged pages.

use bytemuck::zeroed_slice_box;

use crate::Location;
use crate::varint::{self, unzigzag, zigzag};

pub(crate) const BLOCK_SHIFT: u32 = 6;
pub(crate) const BLOCK_LEN: usize = 1 << BLOCK_SHIFT;
/// Blocks a reader keeps decoded: 2 MiB, which a way's nodes seldom go beyond
const READER_SLOTS: usize = 4096;

/// first block (u64), bytes used (u16), block count (u16), base location (2 × i32), CRC-32 of the
/// page with this field zero (u32)
pub(crate) const PAGE_HEADER: usize = 24;
const CRC_AT: usize = 20;
/// per block: its number above the page's first block (u32), and where it ends (u16)
pub(crate) const ENTRY: usize = 6;

pub(crate) const MASK_FULL: u8 = 0;
pub(crate) const MASK_RUN: u8 = 1;
pub(crate) const MASK_BITS: u8 = 2;
pub(crate) const CODEC_RAW: u8 = 0;
pub(crate) const CODEC_VARINT: u8 = 1;
pub(crate) const CODEC_PACKED: u8 = 2;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Block {
    pub(crate) num: u64,
    pub(crate) mask: u64,
    pub(crate) locs: Vec<Location>,
}

impl Block {
    pub(crate) fn single(num: u64, bit: u64, loc: Location) -> Self {
        Self {
            num,
            mask: bit,
            locs: vec![loc],
        }
    }

    /// The block's nodes and their locations, in ID order
    pub(crate) fn nodes(&self) -> impl Iterator<Item = (u64, Location)> + '_ {
        let mut mask = self.mask;
        self.locs.iter().map(move |&loc| {
            let id = (self.num << BLOCK_SHIFT) | u64::from(mask.trailing_zeros());
            mask &= mask - 1;
            (id, loc)
        })
    }
}

/// The block number of node `id`, and the node's bit in the block's mask
#[inline]
pub(crate) fn block_of(id: u64) -> (u64, u64) {
    (id >> BLOCK_SHIFT, 1 << (id & (BLOCK_LEN as u64 - 1)))
}

/// The index of the node at `bit` among the block's present nodes
#[inline]
pub(crate) fn rank(mask: u64, bit: u64) -> usize {
    (mask & (bit - 1)).count_ones() as usize
}

pub(crate) struct PageHeader {
    pub(crate) first_block: u64,
    pub(crate) used: usize,
    pub(crate) n_blocks: usize,
    pub(crate) base: Location,
}

#[inline]
pub(crate) fn u16_at(b: &[u8], at: usize) -> u16 {
    u16::from_le_bytes(b[at..at + 2].try_into().unwrap())
}

#[inline]
pub(crate) fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

#[inline]
pub(crate) fn i32_at(b: &[u8], at: usize) -> i32 {
    i32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

#[inline]
pub(crate) fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

#[inline]
pub(crate) fn page_header(page: &[u8]) -> PageHeader {
    PageHeader {
        first_block: u64_at(page, 0),
        used: usize::from(u16_at(page, 8)),
        n_blocks: usize::from(u16_at(page, 10)),
        base: Location::new(i32_at(page, 12), i32_at(page, 16)),
    }
}

pub(crate) fn set_page_header(page: &mut [u8], first_block: u64, n_blocks: usize, base: Location) {
    let used = u16::try_from(page.len()).expect("page too large");
    let n_blocks = u16::try_from(n_blocks).expect("too many blocks");
    page[0..8].copy_from_slice(&first_block.to_le_bytes());
    page[8..10].copy_from_slice(&used.to_le_bytes());
    page[10..12].copy_from_slice(&n_blocks.to_le_bytes());
    page[12..16].copy_from_slice(&base.lat.to_le_bytes());
    page[16..20].copy_from_slice(&base.lon.to_le_bytes());
}

/// Block `i`'s number above its page's first block, and where it ends
#[inline]
pub(crate) fn entry(page: &[u8], i: usize) -> (u32, usize) {
    let at = PAGE_HEADER + ENTRY * i;
    (u32_at(page, at), usize::from(u16_at(page, at + 4)))
}

pub(crate) fn set_entry(page: &mut [u8], i: usize, rel: u32, end: usize) {
    let at = PAGE_HEADER + ENTRY * i;
    let end = u16::try_from(end).expect("page too large");
    page[at..at + 4].copy_from_slice(&rel.to_le_bytes());
    page[at + 4..at + 6].copy_from_slice(&end.to_le_bytes());
}

/// The CRC-32 a page stores, and the one its bytes have.
pub(crate) fn page_crcs(page: &[u8]) -> (u32, u32) {
    let used = usize::from(u16_at(page, 8)).clamp(PAGE_HEADER, page.len());
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&page[..CRC_AT]);
    hasher.update(&[0; 4]);
    hasher.update(&page[CRC_AT + 4..used]);
    (u32_at(page, CRC_AT), hasher.finalize())
}

/// Stores the CRC-32 of an encoded page in its header.
pub(crate) fn set_page_crc(page: &mut [u8]) {
    page[CRC_AT..CRC_AT + 4].fill(0);
    let crc = crc32fast::hash(page);
    page[CRC_AT..CRC_AT + 4].copy_from_slice(&crc.to_le_bytes());
}

pub(crate) fn bit_width(v: u64) -> u32 {
    64 - v.leading_zeros()
}

/// A page whose bytes cannot be decoded: a number in it is cut off or too long. Only [`PagedStore::open_and_fix`]
/// checks a page's CRC, so a store opened as it is can meet one, as after a disk error.
///
/// [`PagedStore::open_and_fix`]: super::PagedStore
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Damaged;

/// The number at `b[*pos..]`.
#[inline]
pub(crate) fn read_varint(b: &[u8], pos: &mut usize) -> Result<u64, Damaged> {
    varint::read(b, pos).ok_or(Damaged)
}

/// Reads `width` bits (at most 57) starting at bit `bit` of `b`.
#[inline]
pub(crate) fn read_bits(b: &[u8], bit: usize, width: usize) -> u64 {
    let start = bit / 8;
    let word = if let Some(w) = b.get(start..start + 8) {
        u64::from_le_bytes(w.try_into().unwrap())
    } else {
        let mut word = [0_u8; 8];
        let tail = b.get(start..).unwrap_or_default();
        word[..tail.len()].copy_from_slice(tail);
        u64::from_le_bytes(word)
    };
    (word >> (bit % 8)) & ((1 << width) - 1)
}

pub(crate) struct BitWriter<'a> {
    pub(crate) out: &'a mut Vec<u8>,
    pub(crate) acc: u64,
    pub(crate) bits: u32,
}

#[expect(clippy::cast_possible_truncation)]
impl BitWriter<'_> {
    pub(crate) fn push(&mut self, v: u64, width: u32) {
        self.acc |= v << self.bits;
        self.bits += width;
        while self.bits >= 8 {
            self.out.push(self.acc as u8);
            self.acc >>= 8;
            self.bits -= 8;
        }
    }

    pub(crate) fn finish(self) {
        if self.bits > 0 {
            self.out.push(self.acc as u8);
        }
    }
}

pub(crate) fn step(from: Location, to: Location) -> (u64, u64) {
    (
        zigzag(i64::from(to.lat) - i64::from(from.lat)),
        zigzag(i64::from(to.lon) - i64::from(from.lon)),
    )
}

#[inline]
pub(crate) fn apply(from: Location, (dlat, dlon): (u64, u64)) -> Result<Location, Damaged> {
    let step = |from: i32, d: u64| {
        i64::from(from)
            .checked_add(unzigzag(d))
            .and_then(|v| i32::try_from(v).ok())
            .ok_or(Damaged)
    };
    Ok(Location::new(step(from.lat, dlat)?, step(from.lon, dlon)?))
}

/// The start and length of `mask`'s bits, if they are one run shorter than a block
#[expect(clippy::cast_possible_truncation)]
pub(crate) fn as_run(mask: u64) -> Option<(u8, u8)> {
    let start = mask.trailing_zeros();
    let count = (mask >> start).trailing_ones();
    (mask >> start >> count == 0 && count < 64).then_some((start as u8, count as u8))
}

/// Encodes a block whose page's base location is `base`.
pub(crate) fn encode_block(out: &mut Vec<u8>, b: &Block, base: Location) {
    encode_parts(out, b, Some(step(base, b.locs[0])));
}

/// Encodes a block without its first location, which is a step from its page's base: the kind and
/// mask, then the steps. Returns where the steps start, for [`pack_block`]. Encoding blocks this
/// way needs no page, so it can run on many threads.
pub(crate) fn encode_detached(out: &mut Vec<u8>, b: &Block) -> usize {
    encode_parts(out, b, None)
}

/// Appends a block from [`encode_detached`] to a page whose base location is `base`.
pub(crate) fn pack_block(
    out: &mut Vec<u8>,
    detached: &[u8],
    steps: usize,
    first: Location,
    base: Location,
) {
    out.extend_from_slice(&detached[..steps]);
    let (dlat, dlon) = step(base, first);
    varint::write(out, dlat);
    varint::write(out, dlon);
    out.extend_from_slice(&detached[steps..]);
}

/// The size of a block from [`encode_detached`] in a page whose base location is `base`.
pub(crate) fn packed_len(detached_len: usize, first: Location, base: Location) -> usize {
    let (dlat, dlon) = step(base, first);
    detached_len + varint::len(dlat) + varint::len(dlon)
}

/// Encodes the kind and mask, the first location's step if given, and the other steps. Returns
/// where the step of the first location is, or would be.
#[expect(clippy::cast_possible_truncation)]
fn encode_parts(out: &mut Vec<u8>, b: &Block, first: Option<(u64, u64)>) -> usize {
    let mut buf = [(0, 0); BLOCK_LEN - 1];
    let steps = &mut buf[..b.locs.len() - 1];
    for (s, w) in steps.iter_mut().zip(b.locs.windows(2)) {
        *s = step(w[0], w[1]);
    }
    let n = steps.len();
    let (wlat, wlon) = steps.iter().fold((0, 0), |(wlat, wlon), &(dlat, dlon)| {
        (wlat.max(bit_width(dlat)), wlon.max(bit_width(dlon)))
    });
    let varint: usize = steps
        .iter()
        .map(|&(dlat, dlon)| varint::len(dlat) + varint::len(dlon))
        .sum();
    let packed = 2 + ((wlat + wlon) as usize * n).div_ceil(8);
    let codec = if 8 * n <= varint.min(packed) {
        CODEC_RAW
    } else if varint <= packed {
        CODEC_VARINT
    } else {
        CODEC_PACKED
    };

    let start = out.len();
    let kind = codec << 2;
    if b.mask == u64::MAX {
        out.push(MASK_FULL | kind);
    } else if let Some((start, count)) = as_run(b.mask) {
        out.extend_from_slice(&[MASK_RUN | kind, start, count]);
    } else {
        out.push(MASK_BITS | kind);
        out.extend_from_slice(&b.mask.to_le_bytes());
    }
    let head = out.len() - start;
    if let Some((dlat, dlon)) = first {
        varint::write(out, dlat);
        varint::write(out, dlon);
    }
    match codec {
        CODEC_RAW => {
            for l in &b.locs[1..] {
                out.extend_from_slice(&l.lat.to_le_bytes());
                out.extend_from_slice(&l.lon.to_le_bytes());
            }
        }
        CODEC_VARINT => {
            for &(dlat, dlon) in &*steps {
                varint::write(out, dlat);
                varint::write(out, dlon);
            }
        }
        _ => {
            out.extend_from_slice(&[wlat as u8, wlon as u8]);
            let mut w = BitWriter {
                out,
                acc: 0,
                bits: 0,
            };
            for &(dlat, _) in &*steps {
                w.push(dlat, wlat);
            }
            for &(_, dlon) in &*steps {
                w.push(dlon, wlon);
            }
            w.finish();
        }
    }
    head
}

/// A block's header, read from its page.
pub(crate) struct Head {
    pub(crate) num: u64,
    pub(crate) mask: u64,
    pub(crate) mask_kind: u8,
    pub(crate) codec: u8,
    pub(crate) first: Location,
    /// where the block's steps start in the page
    pub(crate) steps: usize,
}

/// The header of block `num`, if `page` has it
#[inline]
pub(crate) fn find_in_page(page: &[u8], num: u64) -> Result<Option<Head>, Damaged> {
    let h = page_header(page);
    let Some(rel) = num
        .checked_sub(h.first_block)
        .and_then(|r| u32::try_from(r).ok())
    else {
        return Ok(None);
    };
    let table = page
        .get(PAGE_HEADER..PAGE_HEADER + ENTRY * h.n_blocks)
        .ok_or(Damaged)?
        .as_chunks::<ENTRY>()
        .0;
    let found = table.binary_search_by_key(&rel, |e| u32::from_le_bytes([e[0], e[1], e[2], e[3]]));
    found.ok().map(|i| read_block(page, &h, i)).transpose()
}

/// The header of block `i` of a page
#[inline]
pub(crate) fn read_block(page: &[u8], h: &PageHeader, i: usize) -> Result<Head, Damaged> {
    let table_end = PAGE_HEADER + ENTRY * h.n_blocks;
    if i >= h.n_blocks || table_end > page.len() {
        return Err(Damaged);
    }
    let pos = if i == 0 {
        table_end
    } else {
        entry(page, i - 1).1
    };
    let kind = *page.get(pos).ok_or(Damaged)?;
    let (mask, mask_len) = match kind & 3 {
        MASK_FULL => (u64::MAX, 0),
        MASK_RUN => {
            let [start, count] = *page
                .get(pos + 1..pos + 3)
                .ok_or(Damaged)?
                .first_chunk()
                .ok_or(Damaged)?;
            let run = 1_u64.checked_shl(count.into()).ok_or(Damaged)? - 1;
            (run.checked_shl(start.into()).ok_or(Damaged)?, 2)
        }
        _ => (u64_in(page, pos + 1)?, 8),
    };
    // a block has at least its first node
    if mask == 0 {
        return Err(Damaged);
    }
    let mut pos = pos + 1 + mask_len;
    let dlat = read_varint(page, &mut pos)?;
    let dlon = read_varint(page, &mut pos)?;
    Ok(Head {
        num: h
            .first_block
            .checked_add(u64::from(entry(page, i).0))
            .ok_or(Damaged)?,
        mask,
        mask_kind: kind & 3,
        codec: kind >> 2,
        first: apply(h.base, (dlat, dlon))?,
        steps: pos,
    })
}

/// The number at `b[at..]`, if `b` is long enough.
fn u64_in(b: &[u8], at: usize) -> Result<u64, Damaged> {
    let bytes = b.get(at..at + 8).ok_or(Damaged)?;
    Ok(u64::from_le_bytes(bytes.try_into().map_err(|_| Damaged)?))
}

impl Head {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.mask.count_ones() as usize
    }

    /// The location of the block's `rank`-th present node.
    #[inline]
    pub(crate) fn location(&self, page: &[u8], rank: usize) -> Result<Location, Damaged> {
        if self.codec == CODEC_RAW && rank > 0 {
            return raw_location(page.get(self.steps..).ok_or(Damaged)?, rank);
        }
        let mut out = self.first;
        self.decode(page, rank + 1, |_, loc| out = loc)?;
        Ok(out)
    }

    /// Decodes the locations of the block's present nodes into the start of `locs`.
    #[inline]
    pub(crate) fn decode_into(
        &self,
        page: &[u8],
        locs: &mut [Location; BLOCK_LEN],
    ) -> Result<(), Damaged> {
        locs[0] = self.first;
        self.decode(page, self.len(), |r, loc| locs[r] = loc)
    }

    /// Calls `f` with the rank and location of each present node from rank 1 to below `end`.
    #[inline]
    pub(crate) fn decode(
        &self,
        page: &[u8],
        end: usize,
        mut f: impl FnMut(usize, Location),
    ) -> Result<(), Damaged> {
        let p = page.get(self.steps..).ok_or(Damaged)?;
        let mut loc = self.first;
        match self.codec {
            CODEC_RAW => {
                for r in 1..end {
                    f(r, raw_location(p, r)?);
                }
            }
            CODEC_VARINT => {
                let mut pos = 0;
                for r in 1..end {
                    let dlat = read_varint(p, &mut pos)?;
                    loc = apply(loc, (dlat, read_varint(p, &mut pos)?))?;
                    f(r, loc);
                }
            }
            _ => {
                let [wlat, wlon, bits @ ..] = p else {
                    return Err(Damaged);
                };
                let (wlat, wlon) = (usize::from(*wlat), usize::from(*wlon));
                // `read_bits` reads at most 57 bits
                if wlat > 57 || wlon > 57 {
                    return Err(Damaged);
                }
                // the bits run on to the end of the page, so most reads need no bounds care
                let lon_start = (self.len() - 1) * wlat;
                for r in 1..end {
                    let i = r - 1;
                    let dlat = read_bits(bits, i * wlat, wlat);
                    loc = apply(loc, (dlat, read_bits(bits, lon_start + i * wlon, wlon)))?;
                    f(r, loc);
                }
            }
        }
        Ok(())
    }
}

/// The plain location of rank `rank`, from a block's steps
#[inline]
pub(crate) fn raw_location(steps: &[u8], rank: usize) -> Result<Location, Damaged> {
    let at = 8 * rank - 8;
    let bytes = steps.get(at..at + 8).ok_or(Damaged)?;
    let (lat, lon) = bytes.split_at(4);
    Ok(Location::new(
        i32::from_le_bytes(lat.try_into().map_err(|_| Damaged)?),
        i32::from_le_bytes(lon.try_into().map_err(|_| Damaged)?),
    ))
}

pub(crate) fn decode_page(page: &[u8]) -> Result<(u64, Vec<Block>), Damaged> {
    let h = page_header(page);
    let blocks = (0..h.n_blocks)
        .map(|i| {
            let head = read_block(page, &h, i)?;
            let mut locs = [Location::default(); BLOCK_LEN];
            head.decode_into(page, &mut locs)?;
            Ok(Block {
                num: head.num,
                mask: head.mask,
                locs: locs[..head.len()].to_vec(),
            })
        })
        .collect::<Result<_, Damaged>>()?;
    Ok((h.first_block, blocks))
}

/// Encodes a page; its blocks must be within `u32::MAX` of `first_block`, as node IDs up to
/// [`super::MAX_NODE_ID`] are.
pub(crate) fn encode_page(first_block: u64, blocks: &[Block], out: &mut Vec<u8>) {
    out.clear();
    out.resize(PAGE_HEADER + ENTRY * blocks.len(), 0);
    let base = blocks.first().map_or_else(Location::default, |b| b.locs[0]);
    for (i, b) in blocks.iter().enumerate() {
        encode_block(out, b, base);
        let rel = u32::try_from(b.num - first_block).expect("block too far above its page's first");
        let end = out.len();
        set_entry(out, i, rel, end);
    }
    set_page_header(out, first_block, blocks.len(), base);
}

/// Reads locations for one thread, keeping blocks it read decoded, as a way's nodes are mostly in a
/// few blocks: block `num` in slot `num % READER_SLOTS`, so finding it is one comparison.
pub(crate) struct Slots {
    /// each slot's block number plus 1, or 0 for none
    nums: Box<[u64]>,
    masks: Box<[u64]>,
    locs: Box<[[Location; BLOCK_LEN]]>,
}

impl Default for Slots {
    fn default() -> Self {
        Self {
            // Zeroed by the allocator, so the OS gives memory only to the parts that are used
            nums: zeroed_slice_box(READER_SLOTS),
            masks: zeroed_slice_box(READER_SLOTS),
            locs: zeroed_slice_box(READER_SLOTS),
        }
    }
}

impl Slots {
    /// The location of node `id`. A block not kept is decoded into its slot by `load`, which
    /// returns the block's mask (0 if it is not stored).
    #[inline]
    pub(crate) fn get(
        &mut self,
        id: u64,
        load: impl FnOnce(u64, &mut [Location; BLOCK_LEN]) -> u64,
    ) -> Option<Location> {
        let (num, bit) = block_of(id);
        #[expect(clippy::cast_possible_truncation)]
        let slot = num as usize % READER_SLOTS;
        if self.nums[slot] != num + 1 {
            self.nums[slot] = num + 1;
            self.masks[slot] = load(num, &mut self.locs[slot]);
        }
        let mask = self.masks[slot];
        (mask & bit != 0).then(|| self.locs[slot][rank(mask, bit)])
    }
}
