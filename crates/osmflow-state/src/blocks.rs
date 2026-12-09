//! Tables of blocks, the one scheme of every table keyed by ID.
//!
//! IDs are grouped in blocks of [`BLOCK`] consecutive IDs, and a table has one entry per block that has items, so a
//! billion objects are millions of entries, not a billion. An entry's value is its items in order, encoded by the
//! table's [`Codec`].

use std::marker::PhantomData;
use std::ops::RangeInclusive;
use std::vec;

use rayon::prelude::*;
use redb::{ReadTransaction, ReadableTable, TableDefinition, TableError, WriteTransaction};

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

    /// The items of block `block`, from [`encode`](Self::encode).
    fn decode(block: u64, bytes: &[u8]) -> Vec<Self::Item>;

    /// A block's items, which are sorted, not empty, and all of the same block.
    fn encode(items: &[Self::Item]) -> Vec<u8>;
}

/// Entries of tables of blocks, read as they are in a transaction: a read transaction's snapshot, or a write
/// transaction's with the changes it has made.
pub trait Snapshot {
    /// The values of the blocks `keys`, which are sorted, for those that exist.
    ///
    /// # Errors
    /// If `redb` fails to read.
    fn blocks(&self, table: &'static str, keys: &[u64])
    -> Result<Vec<(u64, Vec<u8>)>, redb::Error>;

    /// The first block of the table with a number in `keys`, if there is one.
    ///
    /// # Errors
    /// If `redb` fails to read.
    fn next_block(
        &self,
        table: &'static str,
        keys: RangeInclusive<u64>,
    ) -> Result<Option<(u64, Vec<u8>)>, redb::Error>;
}

/// Copies the values of `keys` out of a table.
fn read(
    table: &impl ReadableTable<u64, &'static [u8]>,
    keys: &[u64],
) -> Result<Vec<(u64, Vec<u8>)>, redb::Error> {
    let mut out = Vec::with_capacity(keys.len());
    for &key in keys {
        if let Some(value) = table.get(key)? {
            out.push((key, value.value().to_vec()));
        }
    }
    Ok(out)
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
    fn blocks(&self, name: &'static str, keys: &[u64]) -> Result<Vec<(u64, Vec<u8>)>, redb::Error> {
        match self.open_table(table(name)) {
            Ok(t) => read(&t, keys),
            Err(TableError::TableDoesNotExist(_)) => Ok(Vec::new()),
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
}

impl Snapshot for WriteTransaction {
    fn blocks(&self, name: &'static str, keys: &[u64]) -> Result<Vec<(u64, Vec<u8>)>, redb::Error> {
        read(&self.open_table(table(name))?, keys)
    }

    fn next_block(
        &self,
        name: &'static str,
        keys: RangeInclusive<u64>,
    ) -> Result<Option<(u64, Vec<u8>)>, redb::Error> {
        first(&self.open_table(table(name))?, keys)
    }
}

/// `ids` sorted without repeats, and the numbers of the blocks they fall in.
fn sorted_with_blocks(mut ids: Vec<u64>) -> (Vec<u64>, Vec<u64>) {
    ids.sort_unstable();
    ids.dedup();
    let mut blocks: Vec<u64> = ids.iter().map(|id| id / BLOCK).collect();
    blocks.dedup();
    (ids, blocks)
}

/// A table of blocks, with the items `C` codes.
pub(crate) struct Blocks<C> {
    name: &'static str,
    items: PhantomData<C>,
}

impl<C: Codec> Blocks<C> {
    pub(crate) const fn new(name: &'static str) -> Self {
        Self {
            name,
            items: PhantomData,
        }
    }

    /// The items with these IDs, in any order and with repeats, sorted.
    pub(crate) fn lookup(
        &self,
        snapshot: &impl Snapshot,
        ids: impl IntoIterator<Item = u64>,
    ) -> Result<Vec<C::Item>, redb::Error> {
        let (ids, blocks) = sorted_with_blocks(ids.into_iter().collect());
        let mut out = Vec::new();
        for (block, bytes) in snapshot.blocks(self.name, &blocks)? {
            out.extend(
                C::decode(block, &bytes)
                    .into_iter()
                    .filter(|item| ids.binary_search(&C::id(item)).is_ok()),
            );
        }
        Ok(out)
    }

    /// The items with IDs in `ids`, in ID order, read a block at a time as the iterator goes.
    pub(crate) fn scan<'a, S: Snapshot>(
        &self,
        snapshot: &'a S,
        ids: RangeInclusive<u64>,
    ) -> Scan<'a, S, C> {
        Scan {
            name: self.name,
            snapshot,
            next: *ids.start() / BLOCK,
            last: *ids.end() / BLOCK,
            ids,
            items: Vec::new().into_iter(),
        }
    }

    /// Writes `puts`, which are sorted by ID, over the items with their IDs or as new ones, and removes the items
    /// with the IDs `deletes`, which are sorted.
    pub(crate) fn put(
        &self,
        txn: &WriteTransaction,
        puts: &[C::Item],
        deletes: &[u64],
    ) -> Result<(), redb::Error> {
        let (ids, blocks) = sorted_with_blocks(
            puts.iter()
                .map(C::id)
                .chain(deletes.iter().copied())
                .collect(),
        );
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
    ) -> Result<(), redb::Error> {
        let mut table = txn.open_table(table(self.name))?;
        for block in blocks {
            let mut items = table
                .get(block)?
                .map(|v| C::decode(block, v.value()))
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

    /// Writes `items`, which are sorted and fill whole blocks, encoding the blocks on all threads.
    pub(crate) fn write(&self, txn: &WriteTransaction, items: &[C::Item]) -> Result<(), redb::Error>
    where
        C::Item: Sync,
    {
        let blocks: Vec<(u64, Vec<u8>)> = items
            .chunk_by(|a, b| C::id(a) / BLOCK == C::id(b) / BLOCK)
            .collect::<Vec<_>>()
            .into_par_iter()
            .map(|items| (C::id(&items[0]) / BLOCK, C::encode(items)))
            .collect();
        let mut table = txn.open_table(table(self.name))?;
        for (block, value) in &blocks {
            table.insert(block, value.as_slice())?;
        }
        Ok(())
    }
}

/// The items of a range of IDs, from [`Blocks::scan`].
pub(crate) struct Scan<'a, S, C: Codec> {
    name: &'static str,
    snapshot: &'a S,
    ids: RangeInclusive<u64>,
    /// The next block to read, and the last.
    next: u64,
    last: u64,
    items: vec::IntoIter<C::Item>,
}

impl<S: Snapshot, C: Codec> Iterator for Scan<'_, S, C> {
    type Item = Result<C::Item, redb::Error>;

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
            match self.snapshot.next_block(self.name, self.next..=self.last) {
                Err(e) => {
                    self.next = self.last + 1;
                    return Some(Err(e));
                }
                Ok(None) => self.next = self.last + 1,
                Ok(Some((block, bytes))) => {
                    self.next = block + 1;
                    self.items = C::decode(block, &bytes).into_iter();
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
