//! What a state hands its batches to.

use std::error::Error;
use std::ops::RangeInclusive;

use osmflow::Timestamp;

use crate::{Changes, Reader};

/// Receives the batches of changes the state applies, to keep something else current: a database, a SPARQL store,
/// derived tables.
///
/// Each batch has a revision, higher than the one before. A revision names one batch, with one range of sequences: a
/// batch sent again after a crash or an error has its revision, and a batch the sink did not get that the state
/// discards, to batch its diffs again in smaller batches ([`State::update`](crate::State::update)), takes its revision
/// with it, so the next batch's revision is more than one after the sink's. A sink that keeps something of a batch it
/// failed, by revision, can tell from the revision whether a batch is that one again.
pub trait Sink {
    /// What a batch can fail with.
    type Error: Error + Send + Sync + 'static;

    /// The last batch this sink has committed, if it knows. The state asks once in each update that has work to do
    /// or an unfinished batch to run again: it refuses a sink that follows another state or is out of step (not at the
    /// state's revision and sequence), and skips the unfinished batch if the sink has it, which is when the sink's
    /// revision and sequence are the unfinished batch's. At the state's revision and sequence, the sink does not have
    /// the unfinished batch, which is sent again, or discarded if it has more diffs than
    /// [`UpdateOpts::max_diffs`](crate::UpdateOpts::max_diffs). A sink that cannot tell returns none, and is sent an
    /// unfinished batch again as it was.
    ///
    /// # Errors
    /// If the sink cannot be read.
    fn applied(&mut self) -> Result<Option<Applied>, Self::Error>;

    /// One batch. It must be safe to receive the same batch twice: recovery after a crash may send it again.
    ///
    /// While this runs, [`Batch::reader`] reads the state as it will be after the batch. The state commits the batch
    /// after this returns: an error stops the update, the state keeps its place before the batch, and the next update
    /// sends the batch again; or, if [`applied`](Self::applied) shows that the sink does not have it and it has more
    /// diffs than that update's [`max_diffs`](crate::UpdateOpts::max_diffs), discards it and sends its diffs in
    /// smaller batches, under new revisions.
    ///
    /// A read of [`Batch::reader`] that fails, as one of a damaged node page does, must fail this: a sink that
    /// commits after ignoring it has a batch the state cannot take back.
    ///
    /// # Errors
    /// Whatever the sink fails with.
    fn apply(&mut self, batch: &Batch<'_>) -> Result<(), Self::Error>;
}

/// What a sink has committed: the batch's revision and last sequence, and the state it is of, so a sink cannot be
/// mixed up with another state's or an earlier import's. A sink stores all three from the [`Batch`] it commits, in
/// the same commit as the batch's data.
///
/// The sequence is needed besides the revision: copies of a state directory share the identity, and where their
/// batches end depends on [`UpdateOpts::max_diffs`](crate::UpdateOpts::max_diffs), so two copies can reach one
/// revision at different sequences.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Applied {
    /// The identity of the state ([`Batch::id`]).
    pub id: i64,
    /// The revision of the batch ([`Batch::revision`]).
    pub revision: u64,
    /// The last sequence of the batch ([`Batch::sequences`] ends at it).
    pub sequence: u64,
}

/// The changes of one batch of diffs, with the state as it is after them.
pub struct Batch<'a> {
    /// The state's identity, which an import makes and updates keep: a sink stores it with
    /// [`revision`](Self::revision) and the end of [`sequences`](Self::sequences).
    pub id: i64,
    /// The state's revision after this batch: the import is 1, and each batch's is higher than the one before. It is
    /// one more, unless batches were discarded before this one: their revisions are skipped, never given to another
    /// batch.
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
