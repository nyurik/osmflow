//! Sorting more records than fit in memory: records are partitioned by the range their first number is in, each
//! range's records are gathered in a file, and a range is sorted in memory when it is needed.
//!
//! The ranges are of a fixed width, so the order of ranges is the order of keys, and the sorted ranges, one after the
//! other, are the sorted records: there is no merge. A range is read and sorted on all threads, so the next one can be
//! made ready while the one before is being written.

use std::collections::BTreeMap;
use std::env;
use std::fs::File;
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Once, PoisonError, RwLock};
use std::{iter, mem, vec};

use rayon::prelude::*;
use tempfile::tempfile_in;
use tracing::warn;

use crate::blocks::BLOCK;

/// Bytes a range gathers in memory before they are written out: 1 MiB.
const STAGE: usize = 1 << 20;
/// Bytes gathered in memory across all ranges, after which the range that was added to is written out whatever its
/// size: 1 GiB.
const BUDGET: usize = 1 << 30;
/// Records of a part, at most, when a range has more: 16 Mi, 256 MiB when sorted. A range with more is read and sorted
/// in several parts, of whole blocks.
const PART: usize = 1 << 24;
/// Bytes of a record in a range: the low 32 bits of its first number, and its second number.
const WIDTH: usize = 12;
/// The most bits a range's width can have, so that a record's place in its range fits 32 bits.
const MAX_SHIFT: u32 = 32;

/// The environment variable that replaces the limits of memory.
const LIMITS_VAR: &str = "OSMFLOW_STATE_SORT_LIMITS";

/// Says once that the variable is in effect.
static IN_EFFECT: Once = Once::new();

/// The limits `value` of the variable sets: `<stage>,<budget>,<part>`, exactly three, each a whole number that is not
/// zero, as bytes for the first two, with an optional suffix `K`, `M` or `G` for 1024 times as many, 1024 squared or
/// 1024 cubed, and as records for the third, which is at least 256, a block of keys.
pub(crate) fn limits_from(value: &str) -> io::Result<[usize; 3]> {
    let invalid = |why: String| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{LIMITS_VAR}={value:?}: {why}"),
        )
    };
    let fields: Vec<&str> = value.split(',').map(str::trim).collect();
    let [stage, budget, part] = fields.as_slice() else {
        return Err(invalid(format!(
            "expected <stage bytes>,<budget bytes>,<part records>, got {} field(s)",
            fields.len()
        )));
    };
    let number = |field: &str| -> io::Result<usize> {
        let (digits, scale) = match field.char_indices().last() {
            Some((i, 'K' | 'k')) => (&field[..i], 1 << 10),
            Some((i, 'M' | 'm')) => (&field[..i], 1 << 20),
            Some((i, 'G' | 'g')) => (&field[..i], 1 << 30),
            _ => (field, 1),
        };
        let n: usize = digits.parse().map_err(|_| {
            invalid(format!(
                "{field:?} is not a whole number, with an optional K, M or G"
            ))
        })?;
        match n.checked_mul(scale) {
            Some(n) if n > 0 => Ok(n),
            Some(_) => Err(invalid(format!("{field:?} is zero"))),
            None => Err(invalid(format!("{field:?} is too large"))),
        }
    };
    let part = number(part)?;
    if u64::try_from(part).is_ok_and(|p| p < BLOCK) {
        return Err(invalid(format!(
            "a part of {part} records is below a block of {BLOCK} keys"
        )));
    }
    Ok([number(stage)?, number(budget)?, part])
}

/// The limits of memory of a sort: those of the environment variable `OSMFLOW_STATE_SORT_LIMITS`, which replace them
/// so that a small file can be made to go through the temporary file and the parts a planet does, for tests and
/// measurements; see [`limits_from`]. It touches no file, so it can be asked for before anything is changed.
///
/// # Errors
/// If the variable is set to something that is not valid.
pub(crate) fn env_limits() -> io::Result<[usize; 3]> {
    match env::var(LIMITS_VAR) {
        Ok(value) => {
            let limits = limits_from(&value)?;
            IN_EFFECT.call_once(|| warn!(value, "{LIMITS_VAR} is set: the sort uses these limits"));
            Ok(limits)
        }
        Err(env::VarError::NotPresent) => Ok([STAGE, BUDGET, PART]),
        Err(e) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{LIMITS_VAR}: {e}"),
        )),
    }
}

/// A record to sort, by its first number, then its second: a (node, way) pair of the reverse index, or a member and a
/// relation that has it.
pub(crate) type Record = (u64, u64);

/// What a range has: the bytes it gathered that are not written out yet, and where the others are in the file.
#[derive(Default)]
struct Range {
    tail: Vec<u8>,
    /// The offset and length of each piece written to the file.
    pieces: Vec<(u64, usize)>,
}

impl Range {
    fn records(&self) -> usize {
        (self.tail.len() + self.pieces.iter().map(|p| p.1).sum::<usize>()) / WIDTH
    }
}

/// The file the ranges' pieces are appended to, made when the first is.
#[derive(Default)]
struct Spill {
    file: Option<File>,
    len: u64,
}

/// Collects records from any thread; [`finish`](Self::finish) gives them sorted, without duplicates.
///
/// A record goes into the range of its first number's high bits, which is a fixed number of keys wide. A range keeps
/// what it gets in memory, and when that is a megabyte, or the ranges together have a gigabyte, it is appended to one
/// temporary file. The file takes 12 bytes for each record. A thread that adds records takes a range's lock only to
/// add to it, one range at a time, and the file's lock to write a piece.
pub(crate) struct Sorter {
    shift: u32,
    stage: usize,
    budget: usize,
    part: usize,
    dir: PathBuf,
    ranges: RwLock<BTreeMap<u64, Arc<Mutex<Range>>>>,
    spill: Mutex<Spill>,
    /// Bytes of memory the ranges' vectors take, across all ranges.
    staged: AtomicUsize,
}

impl Sorter {
    /// A sorter whose ranges are `1 << shift` keys wide, from 8 to 32 bits, and whose file is an unnamed temporary
    /// file in `dir`, with `limits` of memory: [`env_limits`] for an import.
    pub(crate) fn with_limits(dir: &Path, shift: u32, [stage, budget, part]: [usize; 3]) -> Self {
        assert!(
            (BLOCK.trailing_zeros()..=MAX_SHIFT).contains(&shift),
            "a range of 2^{shift} keys is not a whole number of blocks, or is too wide"
        );
        assert!(part >= 1, "a part of no records");
        Self {
            shift,
            stage,
            budget,
            part,
            dir: dir.to_path_buf(),
            ranges: RwLock::default(),
            spill: Mutex::default(),
            staged: AtomicUsize::new(0),
        }
    }

    /// Adds `records`, from any thread.
    ///
    /// # Errors
    /// If a piece cannot be written to the file.
    pub(crate) fn extend(&self, records: impl IntoIterator<Item = Record>) -> io::Result<()> {
        let mut records: Vec<Record> = records.into_iter().collect();
        // A way that has a node twice is common: closed ways
        records.sort_unstable();
        records.dedup();
        let mask = (1_u64 << self.shift) - 1;
        let mut packed = Vec::new();
        for group in records.chunk_by(|a, b| a.0 >> self.shift == b.0 >> self.shift) {
            packed.clear();
            for &(key, id) in group {
                packed.extend_from_slice(&low(key & mask).to_le_bytes());
                packed.extend_from_slice(&id.to_le_bytes());
            }
            self.add(group[0].0 >> self.shift, &packed)?;
        }
        Ok(())
    }

    /// Adds the packed `records` to range `index`, and writes the range out if it, or the ranges together, have too
    /// many.
    fn add(&self, index: u64, records: &[u8]) -> io::Result<()> {
        let range = self.range(index);
        let full = {
            let mut r = range.lock().unwrap_or_else(PoisonError::into_inner);
            // What the memory takes is its capacity, which a vector grows by doubling
            let before = r.tail.capacity();
            r.tail.extend_from_slice(records);
            let grown = r.tail.capacity() - before;
            let staged = self.staged.fetch_add(grown, Ordering::Relaxed) + grown;
            (r.tail.len() >= self.stage || staged > self.budget).then(|| mem::take(&mut r.tail))
        };
        let Some(full) = full else { return Ok(()) };
        self.staged.fetch_sub(full.capacity(), Ordering::Relaxed);
        let at = self.append(&full)?;
        range
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pieces
            .push((at, full.len()));
        Ok(())
    }

    fn range(&self, index: u64) -> Arc<Mutex<Range>> {
        if let Some(r) = self
            .ranges
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&index)
        {
            return Arc::clone(r);
        }
        let mut ranges = self.ranges.write().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(ranges.entry(index).or_default())
    }

    /// Appends `bytes` to the file, and returns where they start.
    fn append(&self, bytes: &[u8]) -> io::Result<u64> {
        let mut spill = self.spill.lock().unwrap_or_else(PoisonError::into_inner);
        let at = spill.len;
        if spill.file.is_none() {
            spill.file = Some(tempfile_in(&self.dir)?);
        }
        if let Some(file) = &mut spill.file {
            file.write_all(bytes)?;
        }
        spill.len += bytes.len() as u64;
        Ok(at)
    }

    /// The records added, sorted, without duplicates, as the parts [`Sorted`] gives.
    pub(crate) fn finish(self) -> Sorted {
        let ranges: Vec<(u64, Range)> = self
            .ranges
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
            .into_iter()
            .map(|(index, range)| {
                let range = Arc::into_inner(range).unwrap_or_default();
                (
                    index,
                    range.into_inner().unwrap_or_else(PoisonError::into_inner),
                )
            })
            .collect();
        let file = self
            .spill
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
            .file;
        Sorted {
            shift: self.shift,
            part: self.part,
            file,
            ranges: ranges.into_iter(),
            current: None,
        }
    }
}

/// The part of a key that is its place in its range, which fits 32 bits.
fn low(place: u64) -> u32 {
    u32::try_from(place).unwrap_or(u32::MAX)
}

/// The range being read, in parts of `step` keys.
struct Current {
    index: u64,
    range: Range,
    /// Where the next part starts, in keys from the start of the range.
    next: u64,
    step: u64,
}

/// The sorted records of a [`Sorter`], in parts: each is sorted, without duplicates, and not empty, and its keys are
/// below those of the next part. A part has whole [`BLOCK`]s of keys. Reading and sorting a part uses all threads.
pub(crate) struct Sorted {
    shift: u32,
    part: usize,
    file: Option<File>,
    ranges: vec::IntoIter<(u64, Range)>,
    current: Option<Current>,
}

impl Sorted {
    /// The next range, as its first part is to be read.
    fn start(&mut self) -> Option<Current> {
        let (index, range) = self.ranges.next()?;
        // The number of parts the range's records make, and the keys of each: a whole number of blocks
        let parts = u64::try_from(range.records().div_ceil(self.part)).unwrap_or(1);
        let step = (1_u64 << self.shift)
            .div_ceil(parts.max(1))
            .next_multiple_of(BLOCK);
        Some(Current {
            index,
            range,
            next: 0,
            step,
        })
    }

    /// The records of `current` in the keys `from` to `to`, counted from the range's start, sorted.
    fn read(&self, current: &Current, from: u64, to: u64) -> io::Result<Vec<Record>> {
        let base = current.index << self.shift;
        let width = 1_u64 << self.shift;
        let decode = |bytes: &[u8], out: &mut Vec<Record>| {
            for r in bytes.as_chunks::<WIDTH>().0 {
                let place = u64::from(u32::from_le_bytes([r[0], r[1], r[2], r[3]]));
                if (from..to).contains(&place) {
                    let id = [r[4], r[5], r[6], r[7], r[8], r[9], r[10], r[11]];
                    out.push((base | place, u64::from_le_bytes(id)));
                }
            }
        };
        let pieces: Vec<Vec<Record>> = current
            .range
            .pieces
            .par_iter()
            .map(|&(at, len)| {
                let mut bytes = vec![0; len];
                if let Some(file) = &self.file {
                    read_exact_at(file, &mut bytes, at)?;
                }
                // The part's share of the piece, by its share of the range's keys, and some more
                let share = u128::try_from(len / WIDTH).unwrap_or(0)
                    * u128::from((to - from).min(width))
                    / u128::from(width);
                let mut out = Vec::with_capacity(usize::try_from(share + share / 8).unwrap_or(0));
                decode(&bytes, &mut out);
                Ok(out)
            })
            .collect::<io::Result<_>>()?;
        let tail = current.range.tail.len() / WIDTH;
        let mut records = Vec::with_capacity(pieces.iter().map(Vec::len).sum::<usize>() + tail);
        for piece in pieces {
            records.extend(piece);
        }
        decode(&current.range.tail, &mut records);
        records.par_sort_unstable();
        records.dedup();
        Ok(records)
    }
}

impl Iterator for Sorted {
    type Item = io::Result<Vec<Record>>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let mut current = match self.current.take() {
                Some(c) => c,
                None => self.start()?,
            };
            if current.next >= 1 << self.shift {
                continue;
            }
            let (from, to) = (current.next, current.next.saturating_add(current.step));
            current.next = to;
            let part = self.read(&current, from, to);
            self.current = Some(current);
            match part {
                Ok(records) if records.is_empty() => {}
                part => return Some(part),
            }
        }
    }
}

impl iter::FusedIterator for Sorted {}

/// Reads `buf.len()` bytes of `file` from `offset`, without moving the file's cursor, so that threads can read the
/// same file.
#[cfg(unix)]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt as _;
    file.read_exact_at(buf, offset)
}

/// Reads `buf.len()` bytes of `file` from `offset`; the file is only read once all of it is written.
#[cfg(windows)]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt as _;
    let mut done = 0;
    while done < buf.len() {
        match file.seek_read(&mut buf[done..], offset + done as u64)? {
            0 => return Err(io::ErrorKind::UnexpectedEof.into()),
            n => done += n,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    /// The records of every part, in order, and the number of parts.
    fn collect(sorted: Sorted) -> (Vec<Record>, usize) {
        let parts: Vec<Vec<Record>> = sorted.map(Result::unwrap).collect();
        (parts.concat(), parts.len())
    }

    /// A sorter with the limits a planet has, whatever the environment of the test process.
    fn sorter_with_defaults(dir: &Path, shift: u32) -> Sorter {
        Sorter::with_limits(dir, shift, [STAGE, BUDGET, PART])
    }

    #[test]
    fn limits_are_three_whole_numbers_with_suffixes() {
        assert_eq!(limits_from("4096,1M, 300").unwrap(), [4096, 1 << 20, 300]);
        assert_eq!(
            limits_from("1k,2K,1G").unwrap(),
            [1 << 10, 2 << 10, 1 << 30]
        );
        for bad in [
            "",
            "1,2",
            "1,2,3,4",
            "a,2,300",
            "1,2,",
            "0,1,300",
            "1,0,300",
            "1,2,0",
            "1,2,255",
            "1,2,-5",
            "1,2,1.5",
            "1,2,K",
            "99999999999999999999,2,300",
            "1,2,99999999999G",
        ] {
            let e = limits_from(bad).unwrap_err();
            assert_eq!(e.kind(), io::ErrorKind::InvalidInput, "{bad}");
            assert!(e.to_string().contains(LIMITS_VAR), "{e}");
        }
    }

    #[test]
    #[should_panic(expected = "not a whole number of blocks")]
    fn a_range_narrower_than_a_block_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        Sorter::with_limits(dir.path(), 7, [1, 1, 1000]);
    }

    #[test]
    fn staging_counts_the_capacity_of_what_it_keeps() {
        let dir = tempfile::tempdir().unwrap();
        let sorter = sorter_with_defaults(dir.path(), 8);
        sorter.extend((0..1000_u64).map(|i| (i, i))).unwrap();
        let kept: usize = sorter
            .ranges
            .read()
            .unwrap()
            .values()
            .map(|r| r.lock().unwrap().tail.capacity())
            .sum();
        assert!(kept >= 1000 * WIDTH);
        assert_eq!(sorter.staged.load(Ordering::Relaxed), kept);
    }

    fn sorted_unique(mut records: Vec<Record>) -> Vec<Record> {
        records.sort_unstable();
        records.dedup();
        records
    }

    #[test]
    fn nothing_added_gives_no_parts() {
        let dir = tempfile::tempdir().unwrap();
        let sorter = sorter_with_defaults(dir.path(), 8);
        sorter.extend([]).unwrap();
        assert_eq!(collect(sorter.finish()), (vec![], 0));
    }

    #[test]
    fn a_few_records_stay_in_memory() {
        let dir = tempfile::tempdir().unwrap();
        let sorter = sorter_with_defaults(dir.path(), 8);
        sorter.extend([(300, 2), (5, 9), (5, 9), (5, 1)]).unwrap();
        let out = sorter.finish();
        assert!(out.file.is_none());
        assert_eq!(collect(out), (vec![(5, 1), (5, 9), (300, 2)], 2));
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn one_range_is_one_part() {
        let dir = tempfile::tempdir().unwrap();
        let sorter = sorter_with_defaults(dir.path(), 32);
        let records: Vec<Record> = (0..1000_u64).rev().map(|i| (i * 3, i % 7)).collect();
        sorter.extend(records.iter().copied()).unwrap();
        let (got, parts) = collect(sorter.finish());
        assert_eq!(parts, 1);
        assert_eq!(got, sorted_unique(records));
    }

    #[test]
    fn keys_at_the_edges_of_ranges_go_to_the_range_they_are_in() {
        let dir = tempfile::tempdir().unwrap();
        let sorter = sorter_with_defaults(dir.path(), 8);
        // Ranges of 256 keys: 255 is the last of the first, 256 the first of the next, and far ones
        let records = [
            (511, 1),
            (256, 2),
            (255, 3),
            (0, 4),
            (512, 5),
            (u64::MAX >> 1, 6),
            (1 << 40, 7),
            (1 << 40, 7),
        ];
        sorter.extend(records).unwrap();
        let (got, parts) = collect(sorter.finish());
        // 0 and 255, 256 and 511, 512, and the two far ones
        assert_eq!(parts, 5);
        assert_eq!(got, sorted_unique(records.to_vec()));
    }

    #[test]
    fn a_range_with_too_many_records_is_read_in_parts_of_whole_blocks() {
        let dir = tempfile::tempdir().unwrap();
        let sorter = Sorter::with_limits(dir.path(), 16, [200, 1 << 20, 500]);
        // 2000 keys, 3 records each, in one range of 65536 keys
        let records: Vec<Record> = (0..6000_u64)
            .map(|i| (i % 2000 * 31, i * 7919 % 100))
            .collect();
        for chunk in records.chunks(100) {
            sorter.extend(chunk.iter().copied()).unwrap();
        }
        let out = sorter.finish();
        assert!(out.file.is_some());
        let mut seen = Vec::new();
        let mut last_block = None;
        for part in out {
            let part = part.unwrap();
            assert!(part.windows(2).all(|w| w[0] < w[1]));
            let (first, last) = (part[0].0 / BLOCK, part[part.len() - 1].0 / BLOCK);
            assert!(
                last_block.is_none_or(|b| b < first),
                "a block is in two parts"
            );
            last_block = Some(last);
            seen.push(part.len());
        }
        assert!(seen.len() > 3, "{seen:?}");
        assert_eq!(seen.iter().sum::<usize>(), sorted_unique(records).len());
    }

    #[test]
    fn threads_adding_in_chunks_with_pieces_on_disk_sort_with_duplicates_removed() {
        let dir = tempfile::tempdir().unwrap();
        // Tiny pieces and a tiny budget, so records go through the file in many pieces
        let sorter = Sorter::with_limits(dir.path(), 8, [120, 600, PART]);
        let records: Vec<Record> = (0..1000_u64).map(|i| (i * 7919 % 1000, i % 3)).collect();
        (0..8).into_par_iter().for_each(|_| {
            for chunk in records.chunks(7) {
                sorter.extend(chunk.iter().copied()).unwrap();
            }
        });
        let out = sorter.finish();
        assert!(out.file.is_some());
        assert!(
            out.ranges
                .as_slice()
                .iter()
                .all(|(_, r)| r.pieces.len() > 1)
        );
        assert_eq!(collect(out).0, sorted_unique(records));
    }

    #[test]
    fn a_file_that_cannot_be_made_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let sorter = Sorter::with_limits(&dir.path().join("missing"), 8, [1, 1, PART]);
        assert!(sorter.extend([(1, 1)]).is_err());
    }
}
