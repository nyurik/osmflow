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

    fn decode_where(block: u64, bytes: &[u8], wanted: impl Fn(u64) -> bool) -> Option<Vec<Pair>> {
        let mut b = Cursor::new(bytes);
        let mut out = Vec::new();
        let mut key = block.checked_mul(BLOCK)?;
        while !b.is_empty() {
            key = key.checked_add(b.varint()?)?;
            let wanted = wanted(key);
            let mut id = 0_u64;
            for _ in 0..b.count()? {
                id = id.checked_add(b.varint()?)?;
                if wanted {
                    out.push((key, id));
                }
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

/// What the thread that encodes the parts of the pairs tells the one that writes them.
enum Message {
    /// The number of pairs of a part, and its encoded blocks.
    Part(usize, Vec<(u64, Vec<u8>)>),
    /// Every part has been given.
    Done,
    /// Reading a part failed.
    Failed(StateStoreError),
}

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
    /// in the last commit, which is durable: what it writes, such as an identity, tells that the index is whole, so
    /// it runs only once the thread has said that it gave every part. A thread that stops without it is an error;
    /// one that panics makes this panic too, as the scope re-raises it; and either way nothing that tells the index
    /// whole is committed.
    ///
    /// # Errors
    /// If reading a part or writing the index fails, or the thread encoding the parts stops early.
    pub(crate) fn fill(
        &self,
        db: &Database,
        parts: impl Iterator<Item = io::Result<Vec<Pair>>> + Send,
        last: impl FnOnce(&WriteTransaction) -> Result<(), StateStoreError>,
    ) -> Result<u64, StateStoreError> {
        // Not more than one part encoded and waiting
        let (tx, rx) = bounded::<Message>(1);
        thread::scope(|scope| {
            scope.spawn(move || {
                for part in parts {
                    let message = match part {
                        Ok(p) => Message::Part(p.len(), Blocks::<Pairs>::encode_all(&p)),
                        Err(e) => Message::Failed(e.into()),
                    };
                    let failed = matches!(message, Message::Failed(_));
                    // Stops when the writing has failed, or on an error
                    if tx.send(message).is_err() || failed {
                        return;
                    }
                }
                // Without this, the receiver would only see that the thread is gone
                tx.send(Message::Done).ok();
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
        parts: &Receiver<Message>,
        last: impl FnOnce(&WriteTransaction) -> Result<(), StateStoreError>,
    ) -> Result<u64, StateStoreError> {
        let mut txn = None;
        let (mut count, mut uncommitted) = (0, 0);
        loop {
            let (pairs, blocks) = match parts.recv() {
                Ok(Message::Part(pairs, blocks)) => (pairs, blocks),
                Ok(Message::Done) => break,
                Ok(Message::Failed(e)) => return Err(e),
                Err(_) => {
                    return Err(io::Error::other("the thread encoding the pairs stopped").into());
                }
            };
            let open = if let Some(t) = txn.take() {
                txn.insert(t)
            } else {
                let mut t = db.begin_write()?;
                t.set_durability(Durability::None)?;
                txn.insert(t)
            };
            self.0.insert_encoded(open, &blocks)?;
            count += pairs as u64;
            uncommitted += pairs;
            if uncommitted >= CHUNK
                && let Some(t) = txn.take()
            {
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
    use std::iter;

    use super::*;
    use crate::blocks::ReadSnapshot;

    const NODE_WAYS_TEST: PairIndex = PairIndex::new("test_pairs");

    #[test]
    fn blocks_round_trip() {
        let pairs = [(512, 3), (512, 1_000_000_000), (513, 3), (767, 0)];
        assert_eq!(Pairs::decode(2, &Pairs::encode(&pairs)).unwrap(), pairs);
        assert_eq!(
            Pairs::decode_where(2, &Pairs::encode(&pairs), |key| key == 512).as_deref(),
            Some(&pairs[..2])
        );
        assert_eq!(Pairs::decode(2, &[0x80]), None);
        assert_eq!(Pairs::decode(2, &[1, 9]), None, "more ids than bytes");
    }

    use std::panic::{self, AssertUnwindSafe};

    use redb::ReadableDatabase as _;

    use crate::sort::Sorter;

    fn database(dir: &tempfile::TempDir) -> Database {
        Database::create(dir.path().join("test.redb")).unwrap()
    }

    #[test]
    fn a_part_that_fails_to_read_is_an_error_and_nothing_tells_the_index_whole() {
        let dir = tempfile::tempdir().unwrap();
        let db = database(&dir);
        let mut ran = false;
        let parts = vec![
            Ok(vec![(1, 1)]),
            Err(io::Error::other("no part")),
            Ok(vec![(512, 1)]),
        ];
        let error = NODE_WAYS_TEST
            .fill(&db, parts.into_iter(), |_| {
                ran = true;
                Ok(())
            })
            .unwrap_err();
        assert!(error.to_string().contains("no part"), "{error}");
        assert!(!ran);
    }

    #[test]
    fn a_thread_that_panics_makes_fill_panic_and_commits_no_last() {
        let dir = tempfile::tempdir().unwrap();
        let db = database(&dir);
        let mut ran = false;
        let mut sent = false;
        // The iterator runs in the encoding thread
        let parts = iter::from_fn(|| {
            assert!(!sent, "the encoder fails");
            sent = true;
            Some(Ok(vec![(1, 1)]))
        });
        let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
            NODE_WAYS_TEST.fill(&db, parts, |_| {
                ran = true;
                Ok(())
            })
        }));
        assert!(outcome.is_err(), "the scope re-raises the thread's panic");
        assert!(!ran, "an index that is not whole was told whole");
    }

    #[test]
    fn more_than_a_chunk_is_written_in_several_commits_and_parts() {
        let dir = tempfile::tempdir().unwrap();
        let db = database(&dir);
        // Two ranges of 2^21 keys, the first in 8 parts, and more pairs than a commit has
        let sorter = Sorter::with_limits(dir.path(), 21, [1 << 16, 1 << 24, 1 << 19]);
        let keys = 2_250_000_u64;
        assert!(keys * 2 > CHUNK as u64);
        for chunk in (0..keys).collect::<Vec<_>>().chunks(100_000) {
            sorter
                .extend(chunk.iter().flat_map(|&k| [(k, 1), (k, 2), (k, 2)]))
                .unwrap();
        }
        let mut ran = false;
        let count = NODE_WAYS_TEST
            .fill(&db, sorter.finish(), |_| {
                ran = true;
                Ok(())
            })
            .unwrap();
        assert_eq!(count, keys * 2);
        assert!(ran);
        let read = ReadSnapshot::new(db.begin_read().unwrap());
        let pairs = NODE_WAYS_TEST
            .lookup(&read, [0, 2_097_151, 2_097_152, keys - 1])
            .unwrap();
        assert_eq!(
            pairs,
            [0, 2_097_151, 2_097_152, keys - 1]
                .map(|k| [(k, 1), (k, 2)])
                .concat()
        );
    }
}
