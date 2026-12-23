//! Tables of blocks, the one scheme of every table keyed by ID.
//!
//! IDs are grouped in blocks of [`BLOCK`] consecutive IDs, and a table has one entry per block that has items, so a
//! billion objects are millions of entries, not a billion. An entry's value is its items in order, encoded by the
//! table's [`Codec`].

use std::collections::HashMap;
use std::marker::PhantomData;
use std::ops::RangeInclusive;
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::vec;

use rayon::prelude::*;
use redb::{
    ReadOnlyTable, ReadTransaction, ReadableTable, Table, TableDefinition, TableError,
    WriteTransaction,
};

use crate::{DamageError, StateStoreError};

/// IDs per block.
pub(crate) const BLOCK: u64 = 256;

/// The definition of the table named `name`: block number to encoded items.
fn table(name: &'static str) -> TableDefinition<'static, u64, &'static [u8]> {
    TableDefinition::new(name)
}

/// What a table of blocks keeps: items with an ID, sorted, and how a block's items are written.
pub(crate) trait Codec {
    /// An item; they sort by ID first.
    type Item: Clone + Ord;

    /// The ID the item belongs to, which says its block.
    fn id(item: &Self::Item) -> u64;

    /// The items of block `block`, from [`encode`](Self::encode), whose ID `wanted` accepts; none if `bytes` are
    /// damaged. The others are stepped over without a copy.
    fn decode_where(
        block: u64,
        bytes: &[u8],
        wanted: impl Fn(u64) -> bool,
    ) -> Option<Vec<Self::Item>>;

    /// All items of block `block`, as [`decode_where`](Self::decode_where) reads them.
    fn decode(block: u64, bytes: &[u8]) -> Option<Vec<Self::Item>> {
        Self::decode_where(block, bytes, |_| true)
    }

    /// A block's items, which are sorted, not empty, and all of the same block.
    fn encode(items: &[Self::Item]) -> Vec<u8>;
}

/// Entries of tables of blocks, read as they are in a transaction: a read transaction's snapshot, or a write
/// transaction's with the changes it has made.
pub(crate) trait Snapshot {
    /// Gives `read` the value of block `key` as `redb` has it, without a copy, if the block exists.
    ///
    /// The table may be locked while `read` runs, so it must not read the snapshot, nor run code of the library's user.
    ///
    /// # Errors
    /// If `redb` fails to read.
    fn with_block(
        &self,
        table: &'static str,
        key: u64,
        read: &mut dyn FnMut(&[u8]),
    ) -> Result<(), redb::Error>;

    /// The first block of the table with a number in `keys`, if there is one.
    ///
    /// # Errors
    /// If `redb` fails to read.
    fn next_block(
        &self,
        table: &'static str,
        keys: RangeInclusive<u64>,
    ) -> Result<Option<(u64, Vec<u8>)>, redb::Error>;

    /// The number of the last block of the table with a number in `keys`, if there is one.
    ///
    /// # Errors
    /// If `redb` fails to read.
    fn last_block(
        &self,
        table: &'static str,
        keys: RangeInclusive<u64>,
    ) -> Result<Option<u64>, redb::Error>;
}

/// Gives `read` the value of `key` in a table, if it has one.
fn with_value(
    table: &impl ReadableTable<u64, &'static [u8]>,
    key: u64,
    read: &mut dyn FnMut(&[u8]),
) -> Result<(), redb::Error> {
    if let Some(value) = table.get(key)? {
        read(value.value());
    }
    Ok(())
}

/// The last key of a table in `keys`.
fn last(
    table: &impl ReadableTable<u64, &'static [u8]>,
    keys: RangeInclusive<u64>,
) -> Result<Option<u64>, redb::Error> {
    Ok(table
        .range(keys)?
        .next_back()
        .transpose()?
        .map(|(k, _)| k.value()))
}

/// The first entry of a table with a key in `keys`.
fn first(
    table: &impl ReadableTable<u64, &'static [u8]>,
    keys: RangeInclusive<u64>,
) -> Result<Option<(u64, Vec<u8>)>, redb::Error> {
    Ok(table
        .range(keys)?
        .next()
        .transpose()?
        .map(|(k, v)| (k.value(), v.value().to_vec())))
}

impl Snapshot for ReadTransaction {
    fn with_block(
        &self,
        name: &'static str,
        key: u64,
        read: &mut dyn FnMut(&[u8]),
    ) -> Result<(), redb::Error> {
        match self.open_table(table(name)) {
            Ok(t) => with_value(&t, key, read),
            Err(TableError::TableDoesNotExist(_)) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    fn next_block(
        &self,
        name: &'static str,
        keys: RangeInclusive<u64>,
    ) -> Result<Option<(u64, Vec<u8>)>, redb::Error> {
        match self.open_table(table(name)) {
            Ok(t) => first(&t, keys),
            Err(TableError::TableDoesNotExist(_)) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    fn last_block(
        &self,
        name: &'static str,
        keys: RangeInclusive<u64>,
    ) -> Result<Option<u64>, redb::Error> {
        match self.open_table(table(name)) {
            Ok(t) => last(&t, keys),
            Err(TableError::TableDoesNotExist(_)) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
}

/// A table of a read transaction, which threads share.
type Handle = Arc<ReadOnlyTable<u64, &'static [u8]>>;

/// A read transaction that opens each table once, however many threads read it or blocks they read.
pub(crate) struct ReadSnapshot {
    txn: ReadTransaction,
    /// The tables opened so far; none for one the file does not have.
    tables: RwLock<HashMap<&'static str, Option<Handle>>>,
}

impl ReadSnapshot {
    pub(crate) fn new(txn: ReadTransaction) -> Self {
        Self {
            txn,
            tables: RwLock::default(),
        }
    }

    fn table(&self, name: &'static str) -> Result<Option<Handle>, redb::Error> {
        if let Some(t) = self
            .tables
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
        {
            return Ok(t.clone());
        }
        let opened = match self.txn.open_table(table(name)) {
            Ok(t) => Some(Arc::new(t)),
            Err(TableError::TableDoesNotExist(_)) => None,
            Err(e) => return Err(e.into()),
        };
        let mut tables = self.tables.write().unwrap_or_else(PoisonError::into_inner);
        Ok(tables.entry(name).or_insert(opened).clone())
    }
}

impl Snapshot for ReadSnapshot {
    fn with_block(
        &self,
        name: &'static str,
        key: u64,
        read: &mut dyn FnMut(&[u8]),
    ) -> Result<(), redb::Error> {
        self.table(name)?
            .map_or(Ok(()), |t| with_value(&*t, key, read))
    }

    fn next_block(
        &self,
        name: &'static str,
        keys: RangeInclusive<u64>,
    ) -> Result<Option<(u64, Vec<u8>)>, redb::Error> {
        self.table(name)?.map_or(Ok(None), |t| first(&*t, keys))
    }

    fn last_block(
        &self,
        name: &'static str,
        keys: RangeInclusive<u64>,
    ) -> Result<Option<u64>, redb::Error> {
        self.table(name)?.map_or(Ok(None), |t| last(&*t, keys))
    }
}

/// A write transaction read while it is being written, as a sink reads the batch it is given. `redb` allows a table
/// to be open once in a write transaction, so the tables are opened on first use, kept, and read one thread at a
/// time: threads that read the same transaction take turns, and a table can be written only once this is dropped.
pub(crate) struct WriteSnapshot<'t> {
    txn: &'t WriteTransaction,
    tables: Mutex<HashMap<&'static str, Table<'t, u64, &'static [u8]>>>,
}

impl<'t> WriteSnapshot<'t> {
    pub(crate) fn new(txn: &'t WriteTransaction) -> Self {
        Self {
            txn,
            tables: Mutex::default(),
        }
    }

    fn with<R>(
        &self,
        name: &'static str,
        read: impl FnOnce(&Table<'t, u64, &'static [u8]>) -> Result<R, redb::Error>,
    ) -> Result<R, redb::Error> {
        let mut tables = self.tables.lock().unwrap_or_else(PoisonError::into_inner);
        if !tables.contains_key(name) {
            tables.insert(name, self.txn.open_table(table(name))?);
        }
        read(&tables[name])
    }
}

impl Snapshot for WriteSnapshot<'_> {
    fn with_block(
        &self,
        name: &'static str,
        key: u64,
        read: &mut dyn FnMut(&[u8]),
    ) -> Result<(), redb::Error> {
        self.with(name, |t| with_value(t, key, read))
    }

    fn next_block(
        &self,
        name: &'static str,
        keys: RangeInclusive<u64>,
    ) -> Result<Option<(u64, Vec<u8>)>, redb::Error> {
        self.with(name, |t| first(t, keys))
    }

    fn last_block(
        &self,
        name: &'static str,
        keys: RangeInclusive<u64>,
    ) -> Result<Option<u64>, redb::Error> {
        self.with(name, |t| last(t, keys))
    }
}

/// `ids` sorted without repeats.
fn sorted(ids: impl IntoIterator<Item = u64>) -> Vec<u64> {
    let mut ids: Vec<u64> = ids.into_iter().collect();
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// Runs of blocks a parallel scan makes for each thread, so that threads with cheap runs take more.
const PIECES_PER_THREAD: usize = 8;

/// A table of blocks, with the items `C` codes.
pub(crate) struct Blocks<C> {
    name: &'static str,
    items: PhantomData<C>,
}

/// Items grouped into the blocks they belong in, and encoded, ready to be written without more work in the
/// transaction.
pub(crate) struct Staged<C: Codec> {
    blocks: Vec<StagedBlock<C>>,
}

struct StagedBlock<C: Codec> {
    block: u64,
    bytes: Vec<u8>,
    /// The items, kept for the first and last block only: a neighbouring set of items can share those, and what is
    /// stored there is merged with them.
    items: Option<Vec<C::Item>>,
}

impl<C: Codec> Staged<C> {
    /// The bytes the blocks take.
    pub(crate) fn len(&self) -> usize {
        self.blocks.iter().map(|b| b.bytes.len()).sum()
    }
}

/// `items`, sorted by ID, as slices of the items of one block each.
fn by_block<C: Codec>(items: &[C::Item]) -> Vec<&[C::Item]> {
    items
        .chunk_by(|a, b| C::id(a) / BLOCK == C::id(b) / BLOCK)
        .collect()
}

/// The number of the block that `items`, sorted and of one block, belong to, and their encoding.
fn encode_block<C: Codec>(items: &[C::Item]) -> (u64, Vec<u8>) {
    (C::id(&items[0]) / BLOCK, C::encode(items))
}

impl<C: Codec> Blocks<C> {
    pub(crate) const fn new(name: &'static str) -> Self {
        Self {
            name,
            items: PhantomData,
        }
    }

    fn damaged(&self, block: u64) -> StateStoreError {
        DamageError::Table {
            table: self.name,
            key: block,
        }
        .into()
    }

    fn decode(&self, block: u64, bytes: &[u8]) -> Result<Vec<C::Item>, StateStoreError> {
        C::decode(block, bytes).ok_or_else(|| self.damaged(block))
    }

    /// The items with these IDs, in any order and with repeats, sorted.
    pub(crate) fn lookup(
        &self,
        snapshot: &impl Snapshot,
        ids: impl IntoIterator<Item = u64>,
    ) -> Result<Vec<C::Item>, StateStoreError> {
        self.lookup_map(snapshot, ids, |item| Ok(Some(item)))
    }

    /// What `map` makes of the items [`lookup`](Self::lookup) gives, without those it makes none of.
    ///
    /// Blocks are read one at a time, and only the wanted items are copied out of each: IDs far apart have a block
    /// each, so together their blocks can be a hundred times the size of the items. `map` runs between the reads of
    /// blocks, not during one, so it may read the snapshot.
    pub(crate) fn lookup_map<T>(
        &self,
        snapshot: &impl Snapshot,
        ids: impl IntoIterator<Item = u64>,
        mut map: impl FnMut(C::Item) -> Result<Option<T>, StateStoreError>,
    ) -> Result<Vec<T>, StateStoreError> {
        let mut out = Vec::new();
        for ids in sorted(ids).chunk_by(|a, b| a / BLOCK == b / BLOCK) {
            let block = ids[0] / BLOCK;
            let mut items = Some(Vec::new());
            snapshot.with_block(self.name, block, &mut |bytes| {
                items = C::decode_where(block, bytes, |id| ids.binary_search(&id).is_ok());
            })?;
            for item in items.ok_or_else(|| self.damaged(block))? {
                out.extend(map(item)?);
            }
        }
        Ok(out)
    }

    /// The items with IDs in `ids`, in ID order, read a block at a time as the iterator goes.
    pub(crate) fn scan<'a, S: Snapshot>(
        &self,
        snapshot: &'a S,
        ids: RangeInclusive<u64>,
    ) -> Scan<'a, S, C> {
        let last = *ids.end() / BLOCK;
        Scan {
            table: Self::new(self.name),
            snapshot,
            next: if ids.is_empty() {
                last + 1
            } else {
                *ids.start() / BLOCK
            },
            last,
            ids,
            items: Vec::new().into_iter(),
        }
    }

    /// The items with IDs in `ids`, as [`scan`](Self::scan) has them, read on all threads of the current rayon pool.
    ///
    /// The blocks from the first to the last the table has in `ids` are cut into [`PIECES_PER_THREAD`] runs of
    /// consecutive blocks per thread, so empty key space costs two lookups and threads that finish early take more
    /// runs. The runs are in key order, so a collect keeps ID order.
    pub(crate) fn par_scan<'a, S: Snapshot + Sync>(
        &self,
        snapshot: &'a S,
        ids: RangeInclusive<u64>,
    ) -> impl ParallelIterator<Item = Result<C::Item, StateStoreError>> + 'a
    where
        C::Item: Send + 'a,
    {
        let name = self.name;
        let runs = if ids.is_empty() {
            Ok(Vec::new())
        } else {
            self.runs(snapshot, &ids)
        };
        let (runs, error) = match runs {
            Ok(runs) => (runs, None),
            Err(e) => (Vec::new(), Some(Err(e))),
        };
        runs.into_par_iter()
            .flat_map_iter(move |blocks| {
                let (first, last) = (*blocks.start() * BLOCK, *blocks.end() * BLOCK + (BLOCK - 1));
                let ids = (*ids.start()).max(first)..=(*ids.end()).min(last);
                Self::new(name).scan(snapshot, ids)
            })
            .chain(error.into_par_iter())
    }

    /// Runs of consecutive block numbers that cover the blocks the table has in `ids`, in order.
    fn runs(
        &self,
        snapshot: &impl Snapshot,
        ids: &RangeInclusive<u64>,
    ) -> Result<Vec<RangeInclusive<u64>>, StateStoreError> {
        let keys = *ids.start() / BLOCK..=*ids.end() / BLOCK;
        let Some((first, _)) = snapshot.next_block(self.name, keys.clone())? else {
            return Ok(Vec::new());
        };
        let last = snapshot
            .last_block(self.name, first..=*keys.end())?
            .unwrap_or(first);
        let total = last - first + 1;
        let wanted = rayon::current_num_threads().saturating_mul(PIECES_PER_THREAD);
        let step = total.div_ceil(u64::try_from(wanted).unwrap_or(u64::MAX));
        Ok((first..=last)
            .step_by(usize::try_from(step).unwrap_or(usize::MAX))
            .map(|start| start..=last.min(start.saturating_add(step - 1)))
            .collect())
    }

    /// Writes `puts`, which are sorted by ID, over the items with their IDs or as new ones, and removes the items
    /// with the IDs `deletes`, which are sorted.
    pub(crate) fn put(
        &self,
        txn: &WriteTransaction,
        puts: &[C::Item],
        deletes: &[u64],
    ) -> Result<(), StateStoreError> {
        let ids = sorted(puts.iter().map(C::id).chain(deletes.iter().copied()));
        let mut blocks: Vec<u64> = ids.iter().map(|id| id / BLOCK).collect();
        blocks.dedup();
        self.edit(txn, blocks, |block, items| {
            let replaced = in_block(&ids, |&id| id, block);
            items.retain(|i| replaced.binary_search(&C::id(i)).is_err());
            items.extend_from_slice(in_block(puts, C::id, block));
            items.sort_unstable();
        })
    }

    /// Changes the blocks `blocks`, which are sorted: `edit` gets each one's items and its number, and what it leaves is
    /// written back, or the block is removed if nothing is left.
    pub(crate) fn edit(
        &self,
        txn: &WriteTransaction,
        blocks: impl IntoIterator<Item = u64>,
        mut edit: impl FnMut(u64, &mut Vec<C::Item>),
    ) -> Result<(), StateStoreError> {
        let mut table = txn.open_table(table(self.name))?;
        for block in blocks {
            let mut items = table
                .get(block)?
                .map(|v| self.decode(block, v.value()))
                .transpose()?
                .unwrap_or_default();
            edit(block, &mut items);
            if items.is_empty() {
                table.remove(block)?;
            } else {
                table.insert(block, C::encode(&items).as_slice())?;
            }
        }
        Ok(())
    }

    /// Encodes `items`, which are sorted, into blocks, without a transaction: it can be done on any thread, and
    /// [`insert`](Self::insert) writes them.
    pub(crate) fn stage(items: &[C::Item]) -> Staged<C> {
        let chunks = by_block::<C>(items);
        let last = chunks.len().saturating_sub(1);
        let blocks = chunks
            .into_iter()
            .enumerate()
            .map(|(i, items)| {
                let (block, bytes) = encode_block::<C>(items);
                StagedBlock {
                    block,
                    bytes,
                    items: (i == 0 || i == last).then(|| items.to_vec()),
                }
            })
            .collect();
        Staged { blocks }
    }

    /// Writes staged blocks. Blocks the table has no entry for are written as they are, and the first and last are
    /// merged with an entry that a neighbouring set of items made.
    pub(crate) fn insert(
        &self,
        txn: &WriteTransaction,
        staged: &Staged<C>,
    ) -> Result<(), StateStoreError> {
        let mut table = txn.open_table(table(self.name))?;
        for StagedBlock {
            block,
            bytes,
            items,
        } in &staged.blocks
        {
            let stored = match items {
                Some(_) => table
                    .get(block)?
                    .map(|v| self.decode(*block, v.value()))
                    .transpose()?,
                None => None,
            };
            if let (Some(mut merged), Some(items)) = (stored, items) {
                merged.extend_from_slice(items);
                merged.sort_unstable();
                table.insert(block, C::encode(&merged).as_slice())?;
            } else {
                let before = table.insert(block, bytes.as_slice())?;
                // A block that is not at the edge of its items is whole: another set of items having a block of
                // it too means IDs came twice, or out of order
                if before.is_some() && items.is_none() {
                    return Err(StateStoreError::NotAscending {
                        table: self.name,
                        block: *block,
                    });
                }
            }
        }
        Ok(())
    }

    /// Encodes `items`, which are sorted and fill whole blocks, on all threads, without a transaction;
    /// [`insert_encoded`](Self::insert_encoded) writes them.
    pub(crate) fn encode_all(items: &[C::Item]) -> Vec<(u64, Vec<u8>)>
    where
        C::Item: Sync,
    {
        by_block::<C>(items)
            .into_par_iter()
            .map(|items| encode_block::<C>(items))
            .collect()
    }

    /// Writes blocks from [`encode_all`](Self::encode_all), over what the table has for them.
    pub(crate) fn insert_encoded(
        &self,
        txn: &WriteTransaction,
        blocks: &[(u64, Vec<u8>)],
    ) -> Result<(), StateStoreError> {
        let mut table = txn.open_table(table(self.name))?;
        for (block, value) in blocks {
            table.insert(block, value.as_slice())?;
        }
        Ok(())
    }
}

/// The items of a range of IDs, from [`Blocks::scan`].
pub(crate) struct Scan<'a, S, C: Codec> {
    table: Blocks<C>,
    snapshot: &'a S,
    ids: RangeInclusive<u64>,
    /// The next block to read, and the last.
    next: u64,
    last: u64,
    items: vec::IntoIter<C::Item>,
}

impl<S: Snapshot, C: Codec> Iterator for Scan<'_, S, C> {
    type Item = Result<C::Item, StateStoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            for item in self.items.by_ref() {
                if self.ids.contains(&C::id(&item)) {
                    return Some(Ok(item));
                }
            }
            if self.next > self.last {
                return None;
            }
            let name = self.table.name;
            match self.snapshot.next_block(name, self.next..=self.last) {
                Err(e) => {
                    self.next = self.last + 1;
                    return Some(Err(e.into()));
                }
                Ok(None) => self.next = self.last + 1,
                Ok(Some((block, bytes))) => {
                    self.next = block + 1;
                    match self.table.decode(block, &bytes) {
                        Ok(items) => self.items = items.into_iter(),
                        Err(e) => {
                            self.next = self.last + 1;
                            return Some(Err(e));
                        }
                    }
                }
            }
        }
    }
}

/// The range of `items`, sorted by ID, that is in block `block`.
pub(crate) fn in_block<T>(items: &[T], id: impl Fn(&T) -> u64, block: u64) -> &[T] {
    let start = items.partition_point(|i| id(i) < block * BLOCK);
    let end = items.partition_point(|i| id(i) < (block + 1) * BLOCK);
    &items[start..end]
}
