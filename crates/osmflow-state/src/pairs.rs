//! Pair indexes: for each key (a node, or a relation's member), the IDs that have it (the ways through the node, or
//! the relations with the member), in a `redb` table of [`blocks`](crate::blocks).
//!
//! A block's value lists its (key, ID) pairs in order, delta-coded as varints.

use std::io;

use osmflow::varint;
use redb::{Database, Durability, WriteTransaction};

use crate::StateStoreError;
use crate::blocks::{BLOCK, Blocks, Codec, Snapshot, in_block};
use crate::cursor::Cursor;

/// A (key, ID) pair: a node and a way through it, or a member and a relation that has it.
pub type Pair = (u64, u64);

/// Pairs, coded: for each key, the step from the key before it (from the block's first ID for the first), the number
/// of its IDs, and each ID as the step from the one before it.
struct Pairs;

impl Codec for Pairs {
    type Item = Pair;

    fn id(pair: &Pair) -> u64 {
        pair.0
    }

    fn decode(block: u64, bytes: &[u8]) -> Option<Vec<Pair>> {
        let mut b = Cursor::new(bytes);
        let mut out = Vec::new();
        let mut key = block * BLOCK;
        while !b.is_empty() {
            key = key.checked_add(b.varint()?)?;
            let mut id = 0_u64;
            for _ in 0..b.count()? {
                id = id.checked_add(b.varint()?)?;
                out.push((key, id));
            }
        }
        Some(out)
    }

    fn encode(pairs: &[Pair]) -> Vec<u8> {
        let mut out = Vec::with_capacity(pairs.len() * 4);
        let mut key = pairs[0].0 / BLOCK * BLOCK;
        for ids in pairs.chunk_by(|a, b| a.0 == b.0) {
            varint::write(&mut out, ids[0].0 - key);
            key = ids[0].0;
            varint::write(&mut out, ids.len() as u64);
            let mut id = 0;
            for &(_, i) in ids {
                varint::write(&mut out, i - id);
                id = i;
            }
        }
        out
    }
}

/// Pairs written in one commit while filling an index, at least.
const CHUNK: usize = 1 << 22;

/// A pair index: a `redb` table of the (key, ID) pairs, in blocks of 256 keys. The state has one for the ways through
/// each node and one for the relations with each member; the reverse index of `osmflow-sync` is another, in a file of
/// its own. The index does not decide what its keys and IDs are, or keep the table's other entries: callers do, in
/// their own transaction.
pub struct PairIndex(Blocks<Pairs>);

impl PairIndex {
    /// The keys of a block: the table has one entry for each 256 consecutive keys that have pairs.
    pub const BLOCK: u64 = BLOCK;

    /// The index in the table named `name`.
    #[must_use]
    pub const fn new(name: &'static str) -> Self {
        Self(Blocks::new(name))
    }

    /// The pairs of `keys`, which may be in any order and repeat, sorted.
    ///
    /// # Errors
    /// If `redb` fails to read, or a block is damaged.
    pub fn lookup(
        &self,
        snapshot: &impl Snapshot,
        keys: impl IntoIterator<Item = u64>,
    ) -> Result<Vec<Pair>, StateStoreError> {
        self.0.lookup(snapshot, keys)
    }

    /// Removes the pairs `remove` and adds `add`, both sorted, in `txn`.
    ///
    /// # Errors
    /// If `redb` fails to read or write.
    pub fn apply(
        &self,
        txn: &WriteTransaction,
        remove: &[Pair],
        add: &[Pair],
    ) -> Result<(), StateStoreError> {
        let mut blocks: Vec<u64> = remove.iter().chain(add).map(|p| p.0 / BLOCK).collect();
        blocks.sort_unstable();
        blocks.dedup();
        self.0.edit(txn, blocks, |block, pairs| {
            let gone = in_block(remove, |p| p.0, block);
            pairs.retain(|p| gone.binary_search(p).is_err());
            pairs.extend_from_slice(in_block(add, |p| p.0, block));
            pairs.sort_unstable();
            pairs.dedup();
        })
    }

    /// Fills the index of a new `redb` file from `pairs`, sorted and without duplicates; returns their number. They are
    /// written in chunks, each committed without waiting for the disk, and `last` runs in the last commit, which is
    /// durable: what it writes, such as an identity, tells that the index is whole.
    ///
    /// # Errors
    /// If reading a pair or writing the index fails.
    pub fn fill(
        &self,
        db: &Database,
        pairs: impl Iterator<Item = io::Result<Pair>>,
        last: impl FnOnce(&WriteTransaction) -> Result<(), StateStoreError>,
    ) -> Result<u64, StateStoreError> {
        let mut chunk: Vec<Pair> = Vec::with_capacity(CHUNK);
        let mut count = 0;
        for pair in pairs {
            let pair = pair?;
            if chunk.len() >= CHUNK && chunk.last().is_some_and(|l| l.0 / BLOCK != pair.0 / BLOCK) {
                self.commit(db, &chunk, |_| Ok(()), Durability::None)?;
                chunk.clear();
            }
            chunk.push(pair);
            count += 1;
        }
        self.commit(db, &chunk, last, Durability::Immediate)?;
        Ok(count)
    }

    fn commit(
        &self,
        db: &Database,
        pairs: &[Pair],
        extra: impl FnOnce(&WriteTransaction) -> Result<(), StateStoreError>,
        durability: Durability,
    ) -> Result<(), StateStoreError> {
        let mut txn = db.begin_write()?;
        txn.set_durability(durability)?;
        self.write(&txn, pairs)?;
        extra(&txn)?;
        txn.commit()?;
        Ok(())
    }

    /// Adds `pairs`, which are sorted, without duplicates, and fill whole blocks that the table does not have yet: the
    /// blocks are encoded on all threads.
    ///
    /// # Errors
    /// If `redb` fails to write.
    pub(crate) fn write(
        &self,
        txn: &WriteTransaction,
        pairs: &[Pair],
    ) -> Result<(), StateStoreError> {
        self.0.write(txn, pairs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocks_round_trip() {
        let pairs = [(512, 3), (512, 1_000_000_000), (513, 3), (767, 0)];
        assert_eq!(Pairs::decode(2, &Pairs::encode(&pairs)).unwrap(), pairs);
        assert_eq!(Pairs::decode(2, &[0x80]), None);
        assert_eq!(Pairs::decode(2, &[1, 9]), None, "more ids than bytes");
    }
}
