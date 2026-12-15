//! What a state hands its batches to.

use std::cmp::Ordering;
use std::error::Error;
use std::ops::RangeInclusive;

use osmflow::{Location, Timestamp};

use crate::{Changes, Details, Reader, RelationRecord, StateStoreError, WayRecord};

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
    /// While this runs, [`Batch::reader`] reads the state as it will be after the batch, and [`Batch::before`] as it
    /// was before. The state commits the batch after this returns: an error stops the update, the state keeps its
    /// place before the batch, and the next update sends the batch again; or, if [`applied`](Self::applied) shows that
    /// the sink does not have it and it has more diffs than that update's
    /// [`max_diffs`](crate::UpdateOpts::max_diffs), discards it and sends its diffs in smaller batches, under new
    /// revisions.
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

/// The changes of one batch of diffs, with the state as it was before them and as it is after them.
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
    /// The state as committed before this batch: the records of the last commit, and the node locations as they were
    /// before the batch. It is `Sync` as [`reader`](Self::reader) is; it is one `redb` read transaction, and
    /// nothing is read through it unless a sink uses it.
    pub before: &'a Reader<'a>,
}

/// An object's change in a batch: what it was before, and what it is after.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change<T> {
    /// The object did not exist before the batch.
    Created(T),
    /// The object existed before and after the batch.
    Modified {
        /// The object as it was before the batch.
        before: T,
        /// The object as it is after the batch.
        after: T,
    },
    /// The object does not exist after the batch.
    Deleted(T),
}

impl<T> Change<T> {
    /// The object before the batch, none if it was created.
    #[must_use]
    pub fn before(&self) -> Option<&T> {
        match self {
            Self::Created(_) => None,
            Self::Modified { before, .. } | Self::Deleted(before) => Some(before),
        }
    }

    /// The object after the batch, none if it was deleted.
    #[must_use]
    pub fn after(&self) -> Option<&T> {
        match self {
            Self::Deleted(_) => None,
            Self::Created(after) | Self::Modified { after, .. } => Some(after),
        }
    }
}

/// A node as the state holds it at one time: where it is and its tags, each none if the state has none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeVersion {
    /// The node's ID.
    pub id: i64,
    /// Its location, none if the state does not hold one.
    pub location: Option<Location>,
    /// Its tags and metadata, none if it has no tags or the state does not keep them.
    pub details: Option<Details>,
}

/// A way as the state holds it at one time: its record and the locations of its nodes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WayVersion {
    /// The way's record.
    pub way: WayRecord,
    /// The locations of the way's nodes, parallel to [`WayRecord::nodes`]: none for a node the state does not hold.
    pub locations: Vec<Option<Location>>,
}

impl Batch<'_> {
    /// The nodes of [`changes`](Self::changes) as they were before the batch and are after it. A node is created if
    /// the state held neither a location nor tags of it before, and deleted if it holds neither after, so a node the
    /// state never held, deleted by a diff, is in neither and not reported.
    ///
    /// A node several diffs of the batch touch is reported once, from the committed state to the last version, and
    /// one created and deleted inside the batch is not reported. Versions are as stored, including one lower than
    /// before. Nothing is read until this is called.
    ///
    /// # Errors
    /// If `state.redb` or a node page cannot be read.
    pub fn node_changes(&self) -> Result<Vec<Change<NodeVersion>>, StateStoreError> {
        let ids: Vec<i64> = self.changes.nodes().keys().copied().collect();
        Ok(merge(
            node_versions(self.before, &ids)?,
            node_versions(self.reader, &ids)?,
            |n| n.id,
        ))
    }

    /// The ways of [`changes`](Self::changes) and [`moved_ways`](Self::moved_ways) as they were before the batch and
    /// are after it, with the locations of their nodes. A way that only moved is modified with equal records and
    /// different locations.
    ///
    /// A way several diffs of the batch touch is reported once, from the committed state to the last version. One
    /// created and deleted inside the batch is not reported, and one deleted and created again is modified. Nothing
    /// is read until this is called.
    ///
    /// # Errors
    /// If `state.redb` or a node page cannot be read.
    pub fn way_changes(&self) -> Result<Vec<Change<WayVersion>>, StateStoreError> {
        let ids: Vec<i64> = self
            .changes
            .ways()
            .keys()
            .chain(self.moved_ways)
            .copied()
            .collect();
        Ok(merge(
            way_versions(self.before, &ids)?,
            way_versions(self.reader, &ids)?,
            |w| w.way.id,
        ))
    }

    /// The relations of [`changes`](Self::changes) and [`moved_relations`](Self::moved_relations) as they were before
    /// the batch and are after it. A relation that only moved is modified with equal records; its members' locations
    /// are read from [`before`](Self::before) and [`reader`](Self::reader).
    ///
    /// A relation several diffs of the batch touch is reported once, from the committed state to the last version.
    /// One created and deleted inside the batch is not reported, and one deleted and created again is modified.
    /// Nothing is read until this is called.
    ///
    /// # Errors
    /// If `state.redb` cannot be read.
    pub fn relation_changes(&self) -> Result<Vec<Change<RelationRecord>>, StateStoreError> {
        let ids: Vec<i64> = self
            .changes
            .relations()
            .keys()
            .chain(self.moved_relations)
            .copied()
            .collect();
        Ok(merge(
            self.before.relations(&ids)?,
            self.reader.relations(&ids)?,
            |r| r.id,
        ))
    }
}

/// The nodes `ids`, sorted and without repeats, that `reader` holds a location or tags of, in ID order.
fn node_versions(reader: &Reader<'_>, ids: &[i64]) -> Result<Vec<NodeVersion>, StateStoreError> {
    let locations = reader.locations(ids)?;
    let mut tagged = reader.tagged_nodes(ids)?.into_iter().peekable();
    let mut found = Vec::new();
    for (&id, location) in ids.iter().zip(locations) {
        let details = tagged.next_if(|n| n.id == id).map(|n| n.details);
        if location.is_some() || details.is_some() {
            found.push(NodeVersion {
                id,
                location,
                details,
            });
        }
    }
    Ok(found)
}

/// The ways `ids` that `reader` holds, in ID order, with their nodes' locations.
fn way_versions(reader: &Reader<'_>, ids: &[i64]) -> Result<Vec<WayVersion>, StateStoreError> {
    let mut nodes = reader.node_reader();
    reader
        .ways(ids)?
        .into_iter()
        .map(|way| {
            let mut locations = Vec::new();
            nodes.locations(&way.nodes, &mut locations)?;
            Ok(WayVersion { way, locations })
        })
        .collect()
}

/// Joins the objects before and after, each in ID order, into changes in ID order.
fn merge<T>(before: Vec<T>, after: Vec<T>, id: impl Fn(&T) -> i64) -> Vec<Change<T>> {
    let (mut before, mut after) = (before.into_iter().peekable(), after.into_iter().peekable());
    let mut changes = Vec::new();
    loop {
        let change = match (before.peek(), after.peek()) {
            (None, None) => return changes,
            (Some(_), None) => Change::Deleted(before.next().expect("peeked")),
            (None, Some(_)) => Change::Created(after.next().expect("peeked")),
            (Some(b), Some(a)) => match id(b).cmp(&id(a)) {
                Ordering::Less => Change::Deleted(before.next().expect("peeked")),
                Ordering::Greater => Change::Created(after.next().expect("peeked")),
                Ordering::Equal => Change::Modified {
                    before: before.next().expect("peeked"),
                    after: after.next().expect("peeked"),
                },
            },
        };
        changes.push(change);
    }
}
