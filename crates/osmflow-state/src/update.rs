//! Updates: the diffs of a replication stream merged into the changes of one batch, and the checks around them.

use std::collections::BTreeMap;
use std::ops::RangeInclusive;

use osmflow::nodes::prelude::*;
use osmflow::osc::{self, Action, Change, Object, Replication, State, StateSource as _};
use osmflow::{Location, Timestamp};
use tracing::warn;

use crate::pairs::Pair;
use crate::{StateStoreError, Stop, StopReason, StreamError};

/// How to update.
#[derive(Debug, Clone)]
pub struct UpdateOpts {
    /// The most diffs applied in one batch, 60 by default. Merged, they cost far less than one at a time, as an
    /// object changed in several is written once. An unfinished batch of more diffs that the sink does not have is
    /// discarded, and its diffs applied in batches of this many, as [`State::update`](crate::State::update) says.
    pub max_diffs: u64,
    /// The last sequence to apply, instead of the stream's latest. It is not clamped: a sequence the stream has not
    /// published yet makes the batch that reaches it fail with [`OscError::NotPublished`](osmflow::osc::OscError::NotPublished),
    /// after the batches before it were applied and kept. A state already at or past it applies nothing.
    pub until: Option<u64>,
    /// Asks to stop: checked before each batch, so the batch in progress is finished and the update returns with
    /// [`UpdateStats::stopped`] set. Never asks by default.
    pub stop: Stop,
}

impl Default for UpdateOpts {
    fn default() -> Self {
        Self {
            max_diffs: 60,
            until: None,
            stop: Stop::default(),
        }
    }
}

/// What an update applied.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UpdateStats {
    /// Batches, each a new revision.
    pub batches: u64,
    /// Diffs read.
    pub diffs: u64,
    /// Objects changed: those of the merged diffs, nodes, ways and relations, deleted ones too.
    pub objects: u64,
    /// Ways whose geometry changed only because their nodes did.
    pub moved_ways: u64,
    /// Relations that changed only because a member node moved, or a member way changed or moved.
    pub moved_relations: u64,
    /// The sequence the data is now at.
    pub sequence: i64,
    /// Why the update ended before the last sequence it was to apply, if a stop was asked for; none if it got there.
    /// [`follow`](crate::State::follow) sets it the same way, except when the time limit passes with the data up to
    /// date.
    pub stopped: Option<StopReason>,
}

impl UpdateStats {
    /// Adds the batches of `later`, an update that followed this one, and takes its sequence and stop.
    pub(crate) fn add(&mut self, later: &Self) {
        self.batches += later.batches;
        self.diffs += later.diffs;
        self.objects += later.objects;
        self.moved_ways += later.moved_ways;
        self.moved_relations += later.moved_relations;
        self.sequence = later.sequence;
        self.stopped = later.stopped;
    }
}

/// An object's last version among the changes of a batch, or that it was deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Edit<T> {
    /// Whether the object was deleted: the last change to it was a deletion, which may give only its ID and version.
    pub deleted: bool,
    /// The last version the changes give.
    pub object: T,
}

/// The changes of one or more diffs: of each object, its last version, or that it was deleted.
#[derive(Debug, Default)]
pub struct Changes {
    nodes: BTreeMap<i64, Edit<osc::Node>>,
    ways: BTreeMap<i64, Edit<osc::Way>>,
    relations: BTreeMap<i64, Edit<osc::Relation>>,
}

impl Changes {
    /// Adds the changes of a diff, which replace those of the same objects added before.
    pub(crate) fn add(&mut self, changes: Vec<Change>) {
        for c in changes {
            let deleted = c.action == Action::Delete;
            match c.object {
                Object::Node(n) => self
                    .nodes
                    .insert(n.id, Edit { deleted, object: n })
                    .map(drop),
                Object::Way(w) => self
                    .ways
                    .insert(w.id, Edit { deleted, object: w })
                    .map(drop),
                Object::Relation(r) => self
                    .relations
                    .insert(r.id, Edit { deleted, object: r })
                    .map(drop),
            };
        }
    }

    /// The changed nodes by ID.
    #[must_use]
    pub fn nodes(&self) -> &BTreeMap<i64, Edit<osc::Node>> {
        &self.nodes
    }

    /// The changed ways by ID.
    #[must_use]
    pub fn ways(&self) -> &BTreeMap<i64, Edit<osc::Way>> {
        &self.ways
    }

    /// The changed relations by ID.
    #[must_use]
    pub fn relations(&self) -> &BTreeMap<i64, Edit<osc::Relation>> {
        &self.relations
    }

    /// Each changed node's new location, or none if it was deleted, in ID order. Nodes with negative IDs, which only
    /// editors' files have, are left out.
    pub(crate) fn locations(&self) -> impl Iterator<Item = (u64, Option<Location>)> + '_ {
        self.nodes.iter().filter_map(|(&id, e)| {
            Some((
                u64::try_from(id).ok()?,
                if e.deleted { None } else { e.object.location },
            ))
        })
    }

    /// The number of changed objects.
    #[must_use]
    pub fn len(&self) -> usize {
        self.nodes.len() + self.ways.len() + self.relations.len()
    }

    /// Whether nothing changed.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// The last sequence of the batch that starts at `next`: at most `max_diffs` of them, one at least, up to `latest`.
#[must_use]
pub(crate) fn batch_end(next: u64, latest: u64, max_diffs: u64) -> u64 {
    latest.min(next + max_diffs.max(1) - 1)
}

/// Reads the diffs of `sequences`, merged, and the state of the last.
///
/// # Errors
/// If a diff or its state cannot be read.
pub(crate) fn read_diffs(
    replication: &Replication,
    sequences: RangeInclusive<u64>,
) -> Result<(Changes, Option<State>), StateStoreError> {
    let mut changes = Changes::default();
    let mut last = None;
    for diff in replication.diffs(sequences)? {
        let diff = diff?;
        changes.add(diff.changes);
        last = Some(diff.state);
    }
    Ok((changes, last))
}

/// A node's change of location in a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Moved {
    /// The node's ID.
    pub id: u64,
    /// Its location before, none if it was not stored.
    pub old: Option<Location>,
    /// Its location after, none if it was deleted.
    pub new: Option<Location>,
}

/// The nodes of `changes` whose location differs from `store`'s: moved, added or deleted, in ID order.
pub(crate) fn moved_nodes(store: &impl NodeRead, changes: &Changes) -> Vec<Moved> {
    let mut reader = store.reader();
    changes
        .locations()
        .filter_map(|(id, new)| {
            let old = reader.get(id);
            (old != new).then_some(Moved { id, old, new })
        })
        .collect()
}

/// Sets the location of node `id` in `store`, or removes the node if there is none.
///
/// # Errors
/// If the store refuses it, as for an ID or a location it cannot hold.
pub(crate) fn put_location(
    store: &mut impl NodeStore,
    id: u64,
    loc: Option<Location>,
) -> Result<(), StateStoreError> {
    match loc {
        Some(loc) => store.set(id, loc)?,
        None => store.remove(id)?,
    }
    Ok(())
}

/// Sets the node locations of `changes` in `store`, and returns the IDs of the nodes whose location changed, moved,
/// added or deleted, in order.
///
/// # Errors
/// If the store refuses a location.
pub(crate) fn set_locations(
    store: &mut impl NodeStore,
    changes: &Changes,
) -> Result<Vec<u64>, StateStoreError> {
    let moved = moved_nodes(store, changes);
    for m in &moved {
        put_location(store, m.id, m.new)?;
    }
    Ok(moved.into_iter().map(|m| m.id).collect())
}

/// The (node, way) pairs of way `id`; node IDs below 0, which only editors' files have, are left out.
pub(crate) fn way_pairs(id: i64, nodes: &[i64]) -> impl Iterator<Item = Pair> + '_ {
    nodes
        .iter()
        .filter_map(move |&n| Some((u64::try_from(n).ok()?, id.cast_unsigned())))
}

/// Checks that `replication` is the stream of the data that is at `sequence`, whose state has `time` and which was made
/// from the stream at `url`: its diff at `sequence` has that time. A stream without that diff's state, such as a
/// directory of only the diffs after it, cannot be checked: a warning, unless the stream ends before it.
///
/// # Errors
/// If the stream ends before `sequence`, or has another time at it, so it is not the data's stream; or its state
/// cannot be read.
pub(crate) fn check_stream(
    url: Option<&str>,
    sequence: u64,
    time: Option<Timestamp>,
    replication: &Replication,
) -> Result<(), StateStoreError> {
    let Some(time) = time else {
        return Ok(());
    };
    let Some(theirs) = replication.get(sequence)? else {
        let latest = replication.state()?.sequence;
        if latest < sequence {
            return Err(StreamError::EndsBefore {
                latest,
                sequence,
                url: url.map(str::to_owned),
            }
            .into());
        }
        warn!(
            sequence,
            "the replication stream has no state of this diff, so it cannot be checked to be the data's stream"
        );
        return Ok(());
    };
    if theirs.timestamp == time {
        Ok(())
    } else {
        Err(StreamError::TimeDiffers {
            sequence,
            stream: theirs.timestamp,
            state: time,
            url: url.map(str::to_owned),
        }
        .into())
    }
}
