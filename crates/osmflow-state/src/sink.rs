//! What a state hands its batches to.

use std::error::Error;
use std::ops::RangeInclusive;

use osmflow::Timestamp;

use crate::{Changes, Reader};

/// Receives the batches of changes the state applies, to keep something else current: a database, a SPARQL store,
/// derived tables.
pub trait Sink {
    /// What a batch can fail with.
    type Error: Error + Send + Sync + 'static;

    /// The last revision this sink has committed, if it knows; recovery uses it to skip a batch it already has, so a
    /// sink that cannot tell returns none, and may be sent the batch of an interrupted update again.
    ///
    /// # Errors
    /// If the sink cannot be read.
    fn applied(&mut self) -> Result<Option<u64>, Self::Error>;

    /// One batch. It must be safe to receive the same batch twice: recovery after a crash may send it again.
    ///
    /// The state has the batch's changes while this runs, but they are not kept until it returns: an error stops the
    /// update, the state keeps its place before the batch, and the next update sends the batch again.
    ///
    /// # Errors
    /// Whatever the sink fails with.
    fn apply(&mut self, batch: &Batch<'_>) -> Result<(), Self::Error>;
}

/// The changes of one batch of diffs, with the state as it is after them.
pub struct Batch<'a> {
    /// The state's revision after this batch: the import is 1, and each batch adds one.
    pub revision: u64,
    /// The sequences of the diffs merged into the batch.
    pub sequences: RangeInclusive<u64>,
    /// The time of the last diff's state, if the stream gives it.
    pub timestamp: Option<Timestamp>,
    /// Each changed object's last version, or its deletion: every changed node, untagged ones included, and the ways
    /// and relations, deleted ones too.
    pub changes: &'a Changes,
    /// The ways not in `changes` whose geometry changed because a node of theirs moved or was deleted or added, by
    /// ID. A deleted way is never here.
    pub moved_ways: &'a [i64],
    /// The relations not in `changes` with a member node that moved, or a member way that changed, was deleted or
    /// moved, by ID. Only direct members count: relations of relations are not followed.
    pub moved_relations: &'a [i64],
    /// The state as it is after this batch. It is `Sync`, so a sink may read it from several threads.
    pub reader: &'a Reader<'a>,
}
