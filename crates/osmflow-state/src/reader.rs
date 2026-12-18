//! Reading the state.

use std::ops::{Bound, RangeBounds, RangeInclusive};

use geo_types::{Coord, LineString};
use osmflow::nodes::prelude::*;
use osmflow::nodes::{PagedReader, PagedStore};
use osmflow::{GeometryError, Location, MemberType};
use rayon::iter::ParallelIterator;

use crate::blocks::{Blocks, Codec, ReadSnapshot, Scan, Snapshot};
use crate::pairs::PairIndex;
use crate::records::{
    Damaged, NodeRecord, Record, RecordTags, Records, RelationRecord, WayRecord, kind_number,
    kind_of_key, member_key,
};
use crate::update::Moved;
use crate::{DamageError, StateStoreError};

pub(crate) const WAYS: Blocks<Records> = Blocks::new("ways");
pub(crate) const RELATIONS: Blocks<Records> = Blocks::new("relations");
pub(crate) const NODES: Blocks<Records> = Blocks::new("tagged_nodes");
pub(crate) const NODE_WAYS: PairIndex = PairIndex::new("node_ways");
const MEMBER_RELATIONS_TABLE: &str = "member_relations";
pub(crate) const MEMBER_RELATIONS: PairIndex = PairIndex::new(MEMBER_RELATIONS_TABLE);

/// What a [`Reader`] reads: a snapshot of the committed state, or the transaction of a batch being applied, with its
/// changes.
pub(crate) enum Snap<'a> {
    Read(Box<ReadSnapshot>),
    Write(&'a (dyn Snapshot + Sync)),
}

impl Snapshot for Snap<'_> {
    fn blocks(
        &self,
        table: &'static str,
        keys: &[u64],
    ) -> Result<Vec<(u64, Vec<u8>)>, redb::Error> {
        match self {
            Self::Read(t) => t.blocks(table, keys),
            Self::Write(t) => t.blocks(table, keys),
        }
    }

    fn next_block(
        &self,
        table: &'static str,
        keys: RangeInclusive<u64>,
    ) -> Result<Option<(u64, Vec<u8>)>, redb::Error> {
        match self {
            Self::Read(t) => t.next_block(table, keys),
            Self::Write(t) => t.next_block(table, keys),
        }
    }

    fn last_block(
        &self,
        table: &'static str,
        keys: RangeInclusive<u64>,
    ) -> Result<Option<u64>, redb::Error> {
        match self {
            Self::Read(t) => t.last_block(table, keys),
            Self::Write(t) => t.last_block(table, keys),
        }
    }
}

/// A way through a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeWay {
    /// The node's ID.
    pub node: i64,
    /// The way's ID.
    pub way: i64,
}

/// A relation that has an object as a member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemberRelation {
    /// The member's type.
    pub kind: MemberType,
    /// The member's ID.
    pub member: i64,
    /// The relation's ID.
    pub relation: i64,
}

/// One snapshot of the state: node locations, ways, relations and tagged nodes, and which ways go through a node and
/// which relations have a member. It does not change while it is held, from [`State::reader`](crate::State::reader),
/// or while a sink reads it in [`Sink::apply`](crate::Sink::apply), where it is the state after the batch.
///
/// A reader is `Sync` and every lookup takes `&self`, so threads may share one, as a sink's parallel passes do. Object
/// IDs are `i64` as in the data; negative IDs, which only editors' files have, are not kept, and finding them is
/// not an error: they are missing. Lookups take IDs in any order and with repeats, and give the objects found, in ID
/// order.
///
/// The state's files are locked: only one process opens a state at a time.
pub struct Reader<'a> {
    pub(crate) store: &'a PagedStore,
    pub(crate) snapshot: Snap<'a>,
    pub(crate) tags: bool,
    /// The node locations a batch changed, as they were before it, by ID, for the reader of the state before a batch;
    /// empty otherwise. A lookup of one of them gives that location, not the node file's.
    pub(crate) undo: &'a [Moved],
}

/// Reads node locations for one thread, from [`Reader::node_reader`]. It keeps the blocks it read decoded, so it is
/// faster than [`Reader::locations`] for many lookups, such as a batch's ways; it has the same contract, and checks
/// the node file's pages once per call.
pub struct LocationReader<'a> {
    store: &'a PagedStore,
    reader: PagedReader<'a>,
    undo: &'a [Moved],
}

impl LocationReader<'_> {
    /// The location of node `id`: as the reader's `undo` has it, else the node file's.
    fn get(&mut self, id: i64) -> Option<Location> {
        let id = u64::try_from(id).ok()?;
        undone(self.undo, id).map_or_else(|| self.reader.get(id), |m| m.old)
    }

    /// The coordinates of the nodes `ids`, or the first without a location.
    fn coords(&mut self, ids: &[i64]) -> Result<Vec<Coord<f64>>, GeometryError> {
        // Not a `collect` of a `Result`, which cannot reserve the room
        let mut coords = Vec::with_capacity(ids.len());
        for &id in ids {
            coords.push(self.get(id).ok_or(GeometryError::MissingNode(id))?.into());
        }
        Ok(coords)
    }

    /// Replaces the contents of `found` with the locations of the nodes `ids`, in the same order: none for a node that
    /// is not in the file.
    ///
    /// # Errors
    /// [`StateStoreError::Nodes`] naming the page, if a page a lookup needed cannot be decoded, as
    /// [`Reader::location`] does. `found` is then not to be used.
    pub fn locations(
        &mut self,
        ids: &[i64],
        found: &mut Vec<Option<Location>>,
    ) -> Result<(), StateStoreError> {
        found.clear();
        found.extend(ids.iter().map(|&id| self.get(id)));
        Ok(self.store.check()?)
    }

    /// The line through the nodes `ids`, as a way's [`nodes`](WayRecord::nodes) go: their locations in order, in
    /// degrees, as [`Locator::line_string`](osmflow::Locator::line_string) gives them for a PBF way. The locations
    /// are the reader's, as [`locations`](Self::locations) has them.
    ///
    /// The outer result is the state's: a page of the node file that cannot be decoded is an error whatever the way,
    /// as in [`locations`](Self::locations). The inner one is the way's: [`GeometryError::MissingNode`] names the
    /// first node that has no location, as when the way leaves an extract (the nodes after it are not read, so, unlike
    /// [`locations`](Self::locations), a damaged page only they need is not found), and [`GeometryError::TooFewNodes`] is
    /// a way of fewer than two nodes. Such a way is one to skip or log, not a reason to stop.
    ///
    /// ```no_run
    /// use osmflow_state::{State, StateStoreError};
    ///
    /// fn lengths(state: &State, ways: &[i64]) -> Result<Vec<usize>, StateStoreError> {
    ///     let reader = state.reader()?;
    ///     let mut nodes = reader.node_reader();
    ///     let mut lengths = Vec::new();
    ///     for way in reader.ways(ways)? {
    ///         if let Ok(line) = nodes.line_string(&way.nodes)? {
    ///             lengths.push(line.0.len());
    ///         }
    ///     }
    ///     Ok(lengths)
    /// }
    /// ```
    ///
    /// # Errors
    /// [`StateStoreError::Nodes`] as [`locations`](Self::locations) gives it; the way's own failures are in the
    /// inner result.
    pub fn line_string(
        &mut self,
        ids: &[i64],
    ) -> Result<Result<LineString<f64>, GeometryError>, StateStoreError> {
        let coords = self.coords(ids);
        self.store.check()?;
        Ok(match coords {
            Ok(coords) if coords.len() < 2 => Err(GeometryError::TooFewNodes),
            coords => coords.map(LineString::new),
        })
    }
}

/// The entry of `undo` for node `id`, if the batch changed it: its `old` is the location before the batch.
fn undone(undo: &[Moved], id: u64) -> Option<&Moved> {
    undo.binary_search_by_key(&id, |m| m.id)
        .ok()
        .map(|at| &undo[at])
}

/// The IDs of `range` that can be kept: not below 0. Empty if none are.
fn ids(range: impl RangeBounds<i64>) -> RangeInclusive<u64> {
    const NONE: RangeInclusive<u64> = RangeInclusive::new(1, 0);
    let start = match range.start_bound() {
        Bound::Included(&s) => s.max(0),
        Bound::Excluded(&s) => s.saturating_add(1).max(0),
        Bound::Unbounded => 0,
    };
    let end = match range.end_bound() {
        Bound::Included(&e) => Some(e),
        Bound::Excluded(&e) => e.checked_sub(1),
        Bound::Unbounded => Some(i64::MAX),
    };
    match end.and_then(|e| u64::try_from(e).ok()) {
        Some(end) if start <= end.cast_signed() => start.cast_unsigned()..=end,
        _ => NONE,
    }
}

fn keys(ids: &[i64]) -> impl Iterator<Item = u64> + '_ {
    ids.iter().filter_map(|&id| u64::try_from(id).ok())
}

impl Reader<'_> {
    /// Whether the state keeps tags and metadata, which its options say. Without them, [`WayRecord::details`] and
    /// [`RelationRecord::details`] are none and there are no tagged nodes.
    #[must_use]
    pub fn tags(&self) -> bool {
        self.tags
    }

    /// A reader of node locations for one thread, faster than [`locations`](Self::locations) for many lookups, as
    /// a way's nodes are mostly in a few blocks.
    #[must_use]
    pub fn node_reader(&self) -> LocationReader<'_> {
        LocationReader {
            store: self.store,
            reader: self.store.reader(),
            undo: self.undo,
        }
    }

    /// The location of node `id`, none if it is not in the file.
    ///
    /// # Errors
    /// [`StateStoreError::Nodes`] naming the page, if a page the lookup needed cannot be decoded, which would
    /// otherwise read as a missing node.
    pub fn location(&self, id: i64) -> Result<Option<Location>, StateStoreError> {
        let found = u64::try_from(id)
            .ok()
            .and_then(|id| undone(self.undo, id).map_or_else(|| self.store.get(id), |m| m.old));
        self.store.check()?;
        Ok(found)
    }

    /// The locations of the nodes `ids`, in the same order: none for a node that is not in the file.
    ///
    /// # Errors
    /// As [`location`](Self::location): a lookup never gives a damaged page's nodes as missing.
    pub fn locations(&self, ids: &[i64]) -> Result<Vec<Option<Location>>, StateStoreError> {
        let mut found = Vec::with_capacity(ids.len());
        self.node_reader().locations(ids, &mut found)?;
        Ok(found)
    }

    /// The ways `ids`, which exist.
    ///
    /// # Errors
    /// If `state.redb` cannot be read.
    pub fn ways(&self, ids: &[i64]) -> Result<Vec<WayRecord>, StateStoreError> {
        decode_all(
            "ways",
            &WAYS.lookup(&self.snapshot, keys(ids))?,
            WayRecord::decode,
        )
    }

    /// The ways `ids` that exist and whose tags `keep` accepts, as [`ways_in_where`](Self::ways_in_where) reads them.
    ///
    /// # Errors
    /// If `state.redb` cannot be read, or a way's record is damaged, one `keep` turns down included.
    pub fn ways_where(
        &self,
        ids: &[i64],
        keep: impl Fn(RecordTags<'_>) -> bool,
    ) -> Result<Vec<WayRecord>, StateStoreError> {
        WAYS.lookup(&self.snapshot, keys(ids))?
            .into_iter()
            .filter_map(|r| way_where(Ok(r), &keep))
            .collect()
    }

    /// The relations `ids`, which exist.
    ///
    /// # Errors
    /// If `state.redb` cannot be read.
    pub fn relations(&self, ids: &[i64]) -> Result<Vec<RelationRecord>, StateStoreError> {
        decode_all(
            "relations",
            &RELATIONS.lookup(&self.snapshot, keys(ids))?,
            RelationRecord::decode,
        )
    }

    /// The tags and metadata of the nodes `ids` that have tags; none at all when the state does not keep them.
    ///
    /// # Errors
    /// If `state.redb` cannot be read.
    pub fn tagged_nodes(&self, ids: &[i64]) -> Result<Vec<NodeRecord>, StateStoreError> {
        decode_all(
            "tagged_nodes",
            &NODES.lookup(&self.snapshot, keys(ids))?,
            NodeRecord::decode,
        )
    }

    /// The ways with IDs in `range`, in ID order, read as the iterator goes: a full scan can be cut into ranges for
    /// threads.
    pub fn ways_in(
        &self,
        range: impl RangeBounds<i64>,
    ) -> impl Iterator<Item = Result<WayRecord, StateStoreError>> + '_ {
        scan(
            "ways",
            WAYS.scan(&self.snapshot, ids(range)),
            WayRecord::decode,
        )
    }

    /// The ways with IDs in `range` whose tags `keep` accepts, in ID order, as [`ways_in`](Self::ways_in) reads them.
    ///
    /// `keep` looks at each way's [`RecordTags`], borrowed from the stored record, before anything else of it is read: a
    /// way it turns down costs no node list and no tag strings, which is most of what a scan that keeps a few ways
    /// would otherwise spend. The ways it accepts are the same as `ways_in` gives. A state that keeps no tags
    /// ([`tags`](Self::tags)) gives `keep` empty tags. A damaged record is an error item whatever `keep` would say:
    /// it is checked first, so `keep` sees only the tags of well-formed records.
    ///
    /// ```no_run
    /// use osmflow_state::{State, StateStoreError};
    ///
    /// fn road_ids(state: &State) -> Result<Vec<i64>, StateStoreError> {
    ///     let reader = state.reader()?;
    ///     reader
    ///         .ways_in_where(.., |tags| tags.get("highway").is_some())
    ///         .map(|way| Ok(way?.id))
    ///         .collect()
    /// }
    /// ```
    pub fn ways_in_where<'a>(
        &'a self,
        range: impl RangeBounds<i64>,
        keep: impl Fn(RecordTags<'_>) -> bool + 'a,
    ) -> impl Iterator<Item = Result<WayRecord, StateStoreError>> + 'a {
        WAYS.scan(&self.snapshot, ids(range))
            .filter_map(move |r| way_where(r, &keep))
    }

    /// The relations with IDs in `range`, in ID order, as [`ways_in`](Self::ways_in) reads.
    pub fn relations_in(
        &self,
        range: impl RangeBounds<i64>,
    ) -> impl Iterator<Item = Result<RelationRecord, StateStoreError>> + '_ {
        scan(
            "relations",
            RELATIONS.scan(&self.snapshot, ids(range)),
            RelationRecord::decode,
        )
    }

    /// The tagged nodes with IDs in `range`, in ID order, as [`ways_in`](Self::ways_in) reads.
    pub fn tagged_nodes_in(
        &self,
        range: impl RangeBounds<i64>,
    ) -> impl Iterator<Item = Result<NodeRecord, StateStoreError>> + '_ {
        scan(
            "tagged_nodes",
            NODES.scan(&self.snapshot, ids(range)),
            NodeRecord::decode,
        )
    }

    /// The ways with IDs in `range`, as [`ways_in`](Self::ways_in) gives them, read on all threads of the current
    /// rayon pool: the table's blocks in the range are cut into runs, several for each thread, and threads that finish
    /// early take more.
    ///
    /// The items are in ID order when collected, as rayon's `collect` keeps the order of a sequential scan, and an
    /// error is one of those the scan met: collecting into a `Result` gives some `Err` and stops early. Threads
    /// share the snapshot; the reader a sink gets in [`Sink::apply`](crate::Sink::apply) reads its table one thread
    /// at a time, so only decoding and the caller's work run in parallel there.
    ///
    /// Per-thread state, such as a [`node_reader`](Self::node_reader), goes in rayon's `map_init`:
    ///
    /// ```no_run
    /// use osmflow_state::{State, StateStoreError};
    /// use rayon::prelude::*;
    ///
    /// fn way_lengths(state: &State) -> Result<Vec<(i64, usize)>, StateStoreError> {
    ///     let reader = state.reader()?;
    ///     reader
    ///         .par_ways_in(..)
    ///         .map_init(
    ///             || (reader.node_reader(), Vec::new()),
    ///             |(nodes, found), way| {
    ///                 let way = way?;
    ///                 nodes.locations(&way.nodes, found)?;
    ///                 Ok((way.id, found.iter().flatten().count()))
    ///             },
    ///         )
    ///         .collect()
    /// }
    /// ```
    pub fn par_ways_in(
        &self,
        range: impl RangeBounds<i64>,
    ) -> impl ParallelIterator<Item = Result<WayRecord, StateStoreError>> + '_ {
        par_scan(
            "ways",
            WAYS.par_scan(&self.snapshot, ids(range)),
            WayRecord::decode,
        )
    }

    /// The ways [`ways_in_where`](Self::ways_in_where) gives, read on all threads as [`par_ways_in`](Self::par_ways_in)
    /// reads them, in ID order when collected. `keep` runs on those threads.
    ///
    /// ```no_run
    /// use osmflow_state::{State, StateStoreError};
    /// use rayon::prelude::*;
    ///
    /// fn road_count(state: &State) -> Result<usize, StateStoreError> {
    ///     let reader = state.reader()?;
    ///     let roads: Result<Vec<_>, _> = reader
    ///         .par_ways_in_where(.., |tags| tags.get("highway").is_some())
    ///         .collect();
    ///     Ok(roads?.len())
    /// }
    /// ```
    pub fn par_ways_in_where<'a>(
        &'a self,
        range: impl RangeBounds<i64>,
        keep: impl Fn(RecordTags<'_>) -> bool + Sync + Send + 'a,
    ) -> impl ParallelIterator<Item = Result<WayRecord, StateStoreError>> + 'a {
        WAYS.par_scan(&self.snapshot, ids(range))
            .filter_map(move |r| way_where(r, &keep))
    }

    /// The relations with IDs in `range`, as [`relations_in`](Self::relations_in) gives them, read on all threads as
    /// [`par_ways_in`](Self::par_ways_in) reads ways, in ID order when collected.
    pub fn par_relations_in(
        &self,
        range: impl RangeBounds<i64>,
    ) -> impl ParallelIterator<Item = Result<RelationRecord, StateStoreError>> + '_ {
        par_scan(
            "relations",
            RELATIONS.par_scan(&self.snapshot, ids(range)),
            RelationRecord::decode,
        )
    }

    /// The tagged nodes with IDs in `range`, as [`tagged_nodes_in`](Self::tagged_nodes_in) gives them, read on all
    /// threads as [`par_ways_in`](Self::par_ways_in) reads ways, in ID order when collected.
    pub fn par_tagged_nodes_in(
        &self,
        range: impl RangeBounds<i64>,
    ) -> impl ParallelIterator<Item = Result<NodeRecord, StateStoreError>> + '_ {
        par_scan(
            "tagged_nodes",
            NODES.par_scan(&self.snapshot, ids(range)),
            NodeRecord::decode,
        )
    }

    /// The ways through the nodes `nodes`, as (node, way) pairs sorted by node and way, each once.
    ///
    /// # Errors
    /// If `state.redb` cannot be read.
    pub fn ways_through(&self, nodes: &[i64]) -> Result<Vec<NodeWay>, StateStoreError> {
        Ok(NODE_WAYS
            .lookup(&self.snapshot, keys(nodes))?
            .into_iter()
            .map(|(node, way)| NodeWay {
                node: node.cast_signed(),
                way: way.cast_signed(),
            })
            .collect())
    }

    /// The relations that have the objects `members` as members, sorted by member type, member and relation, each
    /// once. A relation that has an object in several roles is listed once for it.
    ///
    /// # Errors
    /// If `state.redb` cannot be read.
    pub fn relations_with(
        &self,
        members: &[(MemberType, i64)],
    ) -> Result<Vec<MemberRelation>, StateStoreError> {
        let wanted = members
            .iter()
            .filter_map(|&(kind, id)| Some(member_key(kind, u64::try_from(id).ok()?)));
        let mut found = MEMBER_RELATIONS
            .lookup(&self.snapshot, wanted)?
            .into_iter()
            .map(|(key, relation)| {
                Ok(MemberRelation {
                    kind: kind_of_key(key).ok_or(DamageError::Table {
                        table: MEMBER_RELATIONS_TABLE,
                        key,
                    })?,
                    member: (key >> 2).cast_signed(),
                    relation: relation.cast_signed(),
                })
            })
            .collect::<Result<Vec<_>, StateStoreError>>()?;
        found.sort_by_key(|m| (kind_number(m.kind), m.member, m.relation));
        Ok(found)
    }
}

/// What `decode` makes of a record; a record it cannot read is a damaged entry of `table`.
fn decoded<T>(
    table: &'static str,
    record: &Record,
    decode: fn(&Record) -> Option<T>,
) -> Result<T, StateStoreError> {
    decode(record).ok_or_else(|| {
        DamageError::Table {
            table,
            key: record.id,
        }
        .into()
    })
}

/// The way of a record if `keep` accepts its tags: none if not; an error if the record is damaged.
fn way_where(
    record: Result<Record, StateStoreError>,
    keep: impl FnOnce(RecordTags<'_>) -> bool,
) -> Option<Result<WayRecord, StateStoreError>> {
    let record = match record {
        Ok(r) => r,
        Err(e) => return Some(Err(e)),
    };
    match WayRecord::decode_where(&record, keep) {
        Ok(way) => way.map(Ok),
        Err(Damaged) => Some(Err(DamageError::Table {
            table: "ways",
            key: record.id,
        }
        .into())),
    }
}

fn decode_all<T>(
    table: &'static str,
    records: &[Record],
    decode: fn(&Record) -> Option<T>,
) -> Result<Vec<T>, StateStoreError> {
    records.iter().map(|r| decoded(table, r, decode)).collect()
}

/// A scan of records as objects, with its errors as the state's.
fn scan<S: Snapshot, C: Codec<Item = Record>, T>(
    table: &'static str,
    scan: Scan<'_, S, C>,
    decode: fn(&Record) -> Option<T>,
) -> impl Iterator<Item = Result<T, StateStoreError>> {
    scan.map(move |r| decoded(table, &r?, decode))
}

/// A parallel scan of records as objects, with its errors as the state's.
fn par_scan<T: Send>(
    table: &'static str,
    scan: impl ParallelIterator<Item = Result<Record, StateStoreError>>,
    decode: fn(&Record) -> Option<T>,
) -> impl ParallelIterator<Item = Result<T, StateStoreError>> {
    scan.map(move |r| decoded(table, &r?, decode))
}
