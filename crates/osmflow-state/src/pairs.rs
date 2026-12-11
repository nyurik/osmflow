//! Pair indexes: for each key (a node, or a relation's member), the IDs that have it (the ways through the node, or
//! the relations with the member), in a `redb` table of [`blocks`](crate::blocks).
//!
//! A block's value lists its (key, ID) pairs in order, delta-coded as varints.

use std::{io, thread};

use crossbeam_channel::{Receiver, bounded};

use osmflow::varint;
use redb::{Database, Durability, WriteTransaction};

use crate::StateStoreError;
use crate::blocks::{BLOCK, Blocks, Codec, Snapshot, in_block};
use crate::cursor::Cursor;

/// A (key, ID) pair: a node and a way through it, or a member and a relation that has it.
pub(crate) type Pair = (u64, u64);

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
        let mut key = block.checked_mul(BLOCK)?;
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

/// A part of the pairs, whose blocks are encoded, and the number of pairs.
type Encoded = (usize, Vec<(u64, Vec<u8>)>);

/// A pair index: a `redb` table of the (key, ID) pairs, in blocks of 256 keys. The state has one for the ways through
/// each node and one for the relations with each member. The index does not decide what its keys and IDs are, or keep the table's other entries: callers do, in
/// their own transaction.
pub(crate) struct PairIndex(Blocks<Pairs>);

impl PairIndex {
    /// The index in the table named `name`.
    #[must_use]
    pub(crate) const fn new(name: &'static str) -> Self {
        Self(Blocks::new(name))
    }

    /// The pairs of `keys`, which may be in any order and repeat, sorted.
    ///
    /// # Errors
    /// If `redb` fails to read, or a block is damaged.
    pub(crate) fn lookup(
        &self,
        snapshot: &impl Snapshot,
        keys: impl IntoIterator<Item = u64>,
    ) -> Result<Vec<Pair>, StateStoreError> {
        self.0.lookup(snapshot, keys)
    }

    /// Removes the pairs `remove` and adds `add`, both sorted, in `txn`.
    ///
    /// # Errors
    /// If `redb` fails to read or write, or a block of the table that the pairs change is damaged
    /// ([`StateStoreError::Damaged`]).
    pub(crate) fn apply(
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

    /// Fills the index of a new `redb` file from `parts`, which are sorted, without duplicates, in key order, and
    /// of whole blocks; returns the number of pairs. A thread encodes the blocks of a part while this one writes
    /// those of the part before, and commits after about [`CHUNK`] pairs, without waiting for the disk. `last` runs
    /// in the last commit, which is durable: what it writes, such as an identity, tells that the index is whole.
    ///
    /// # Errors
    /// If reading a part or writing the index fails.
    pub(crate) fn fill(
        &self,
        db: &Database,
        parts: impl Iterator<Item = io::Result<Vec<Pair>>> + Send,
        last: impl FnOnce(&WriteTransaction) -> Result<(), StateStoreError>,
    ) -> Result<u64, StateStoreError> {
        // Not more than one part encoded and waiting
        let (tx, rx) = bounded::<Result<Encoded, StateStoreError>>(1);
        thread::scope(|scope| {
            scope.spawn(move || {
                for part in parts {
                    let encoded = part
                        .map(|p| (p.len(), Blocks::<Pairs>::encode_all(&p)))
                        .map_err(StateStoreError::from);
                    let failed = encoded.is_err();
                    // Stops when the writing has failed, or on an error
                    if tx.send(encoded).is_err() || failed {
                        break;
                    }
                }
            });
            let result = self.write_parts(db, &rx, last);
            // The thread, if it waits to hand over a part, is let go
            drop(rx);
            result
        })
    }

    /// Writes the parts that `parts` gives, and `last`, in the last commit.
    fn write_parts(
        &self,
        db: &Database,
        parts: &Receiver<Result<Encoded, StateStoreError>>,
        last: impl FnOnce(&WriteTransaction) -> Result<(), StateStoreError>,
    ) -> Result<u64, StateStoreError> {
        let mut txn = None;
        let (mut count, mut uncommitted) = (0, 0);
        for part in parts {
            let (pairs, blocks) = part?;
            let open = match txn.take() {
                Some(t) => txn.insert(t),
                None => {
                    let mut t = db.begin_write()?;
                    t.set_durability(Durability::None)?;
                    txn.insert(t)
                }
            };
            self.0.insert_encoded(open, &blocks)?;
            count += pairs as u64;
            uncommitted += pairs;
            if uncommitted >= CHUNK && let Some(t) = txn.take() {
                t.commit()?;
                uncommitted = 0;
            }
        }
        let mut txn = match txn {
            Some(t) => t,
            None => db.begin_write()?,
        };
        txn.set_durability(Durability::Immediate)?;
        last(&txn)?;
        txn.commit()?;
        Ok(count)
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
