//! The state's behavior, on small files described in `osmflow_testkit`.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;
use std::{fs, io, slice, thread};

use MemberType::{Node, Relation, Way};
use geo_types::{Coord, LineString};
use osmflow::nodes::PagedStore;
use osmflow::nodes::prelude::*;
use osmflow::osc::{Fetch, Meta, OscError, Replication};
use osmflow::{GeometryError, Location, MemberType, PbfError, PbfReader, Select, Timestamp};
use osmflow_testkit::scenario::{damage_nodes, diffs, new, old, short_way};
use osmflow_testkit::{Do, Obj, node, pbf, rel, stream, way};
use rayon::iter::ParallelIterator as _;
use redb::{Database, TableDefinition};
use tempfile::TempDir;

use crate::Change::{Created, Deleted, Modified};
use crate::blocks::Codec as _;
use crate::meta::{Journal, Position, write_journal};
use crate::records::{Record, Records, way_payload};
use crate::sort::limits_from;
use crate::state::{SinkHas, sink_has};
use crate::{
    Applied, Batch, Change, DamageError, Details, FilesError, FollowOpts, ImportOpts, MemberRecord,
    MemberRelation, NodeVersion, NodeWay, Reader, RecordTags, RelationRecord, ReplicationStart,
    Sink, SinkCheckError, State, StateBuilder, StateStoreError, Stop, StopReason, UpdateError,
    UpdateOpts, UpdateStats, WayRecord, WayVersion,
};

/// Imports `objects` into `dir`, as at replication sequence 100.
fn import(dir: &Path, objects: &[Obj], tags: bool) {
    let file = dir.join("in.osm.pbf");
    fs::create_dir_all(dir).unwrap();
    fs::write(&file, pbf(objects, None)).unwrap();
    let import = ImportOpts {
        tags,
        sequence: Some(100),
        ..ImportOpts::default()
    };
    StateBuilder::import(dir.join("state"), &file, None, &import).unwrap();
}

fn state_dir(dir: &Path) -> PathBuf {
    dir.join("state")
}

/// What a sink keeps of the batches: the ways' node lists, which each batch sets or removes.
#[derive(Default)]
struct Log {
    applied: Option<Applied>,
    /// Whether the sink cannot tell what it has applied.
    blind: bool,
    /// A revision to fail once.
    fail: Option<u64>,
    /// The revision and sequences of every batch `apply` was given, the failed ones too.
    tried: Vec<(u64, RangeInclusive<u64>)>,
    revisions: Vec<u64>,
    seen: Vec<Seen>,
    /// The revision and the changed nodes, ways and relations of every batch `apply` was given, the failed ones too.
    recorded: Vec<Recorded>,
    ways: BTreeMap<i64, Vec<i64>>,
    /// Runs at the end of each batch.
    after: Option<Box<dyn Fn()>>,
}

/// A batch's revision and its changes as the batch lists them.
type Recorded = (
    u64,
    Vec<Change<NodeVersion>>,
    Vec<Change<WayVersion>>,
    Vec<Change<RelationRecord>>,
);

/// What a batch showed the sink.
#[derive(Debug, Clone, PartialEq)]
struct Seen {
    sequences: RangeInclusive<u64>,
    /// The nodes, ways and relations in the changes.
    changed: [usize; 3],
    moved_ways: Vec<i64>,
    moved_relations: Vec<i64>,
    /// What the batch's reader gave: node locations 1 to 9, and ways 10 to 13.
    locations: Vec<Option<Location>>,
    ways: Vec<WayRecord>,
}

impl Sink for Log {
    type Error = io::Error;

    fn applied(&mut self) -> Result<Option<Applied>, io::Error> {
        Ok(self.applied.filter(|_| !self.blind))
    }

    fn apply(&mut self, batch: &Batch<'_>) -> Result<(), io::Error> {
        self.tried.push((batch.revision, batch.sequences.clone()));
        self.recorded.push((
            batch.revision,
            batch.node_changes().unwrap(),
            batch.way_changes().unwrap(),
            batch.relation_changes().unwrap(),
        ));
        if self.fail == Some(batch.revision) {
            self.fail = None;
            return Err(io::Error::other("the sink fails"));
        }
        self.revisions.push(batch.revision);
        for (&id, e) in batch.changes.ways() {
            if e.deleted {
                self.ways.remove(&id);
            } else {
                self.ways.insert(id, e.object.refs.clone());
            }
        }
        let changes = batch.changes;
        self.seen.push(Seen {
            sequences: batch.sequences.clone(),
            changed: [
                changes.nodes().len(),
                changes.ways().len(),
                changes.relations().len(),
            ],
            moved_ways: batch.moved_ways.to_vec(),
            moved_relations: batch.moved_relations.to_vec(),
            locations: batch
                .reader
                .locations(&(1..=9).collect::<Vec<_>>())
                .unwrap(),
            ways: batch.reader.ways(&(10..=13).collect::<Vec<_>>()).unwrap(),
        });
        self.applied = Some(Applied {
            id: batch.id,
            revision: batch.revision,
            sequence: *batch.sequences.end(),
        });
        if let Some(after) = &self.after {
            after();
        }
        Ok(())
    }
}

fn one_by_one(until: u64) -> UpdateOpts {
    UpdateOpts {
        max_diffs: 1,
        until: Some(until),
        ..UpdateOpts::default()
    }
}

/// Everything a reader gives, for comparing two states.
#[derive(Debug, PartialEq)]
struct Dump {
    locations: Vec<Option<Location>>,
    ways: Vec<WayRecord>,
    relations: Vec<RelationRecord>,
    nodes: Vec<crate::NodeRecord>,
    through: Vec<NodeWay>,
    with: Vec<MemberRelation>,
}

fn dump(state: &State) -> Dump {
    let r = state.reader().unwrap();
    let ids: Vec<i64> = (1..=80).collect();
    let members: Vec<_> = [Node, Way, Relation]
        .into_iter()
        .flat_map(|kind| ids.iter().map(move |&id| (kind, id)))
        .collect();
    Dump {
        locations: r.locations(&ids).unwrap(),
        ways: r.ways_in(..).collect::<Result<_, _>>().unwrap(),
        relations: r.relations_in(..).collect::<Result<_, _>>().unwrap(),
        nodes: r.tagged_nodes_in(..).collect::<Result<_, _>>().unwrap(),
        through: r.ways_through(&ids).unwrap(),
        with: r.relations_with(&members).unwrap(),
    }
}

#[test]
fn the_state_and_its_readers_are_shared_between_threads() {
    fn sync<T: Send + Sync>() {}
    sync::<State>();
    sync::<Reader<'static>>();
}

#[test]
fn an_old_import_with_diffs_equals_a_new_import() {
    for tags in [true, false] {
        let dir = TempDir::new().unwrap();
        import(&dir.path().join("old"), &old(), tags);
        import(&dir.path().join("new"), &new(), tags);
        let replication = stream(
            &dir.path().join("diffs"),
            101,
            &diffs().each_ref().map(Vec::as_slice),
        );
        let mut updated = State::open(state_dir(&dir.path().join("old"))).unwrap();
        // One batch for every diff, and one for all of them
        let mut log = Log::default();
        let stats = updated
            .update(&replication, &mut log, &one_by_one(102))
            .unwrap();
        assert_eq!((stats.batches, stats.diffs, stats.sequence), (2, 2, 102));
        updated
            .update(&replication, &mut log, &UpdateOpts::default())
            .unwrap();
        let position = updated.position().unwrap();
        assert_eq!((position.sequence, position.revision), (103, 4));

        let fresh = State::open(state_dir(&dir.path().join("new"))).unwrap();
        let (got, expected) = (dump(&updated), dump(&fresh));
        assert_eq!(got, expected, "tags: {tags}");
        // Spot checks that the dumps are not both empty
        assert_eq!(
            got.ways.iter().map(|w| w.id).collect::<Vec<_>>(),
            [10, 11, 12]
        );
        assert_eq!(
            got.ways.iter().map(|w| w.area).collect::<Vec<_>>(),
            [false, true, false]
        );
        assert_eq!(
            got.relations.iter().map(|r| r.area).collect::<Vec<_>>(),
            [true, false, true]
        );
        assert_eq!(got.ways[0].details.is_some(), tags);
        assert_eq!(got.nodes.len(), usize::from(tags));
        assert_eq!(
            got.locations[1],
            Some(Location::new(21_000_000, 21_000_000))
        );
        assert_eq!(got.locations[5], None);
        // The sink followed the same ways
        assert_eq!(log.ways.keys().copied().collect::<Vec<_>>(), [10, 12]);
    }
}

#[test]
fn scans_split_by_range() {
    let dir = TempDir::new().unwrap();
    import(dir.path(), &old(), true);
    let state = State::open(state_dir(dir.path())).unwrap();
    let r = state.reader().unwrap();
    let ids = |range: RangeInclusive<i64>| -> Vec<i64> {
        r.ways_in(range).map(|w| w.unwrap().id).collect()
    };
    assert_eq!(ids(0..=100), [10, 11, 12]);
    assert_eq!(ids(11..=11), [11]);
    assert_eq!(ids(-5..=10), [10]);
    assert_eq!(ids(13..=100), Vec::<i64>::new());
    assert_eq!(r.ways_in(..11).count() + r.ways_in(11..).count(), 3);
    assert_eq!(r.relations_in(21..).count(), 2);
    assert_eq!(
        r.tagged_nodes_in(..).next().unwrap().unwrap().details.tags,
        [("amenity".into(), "cafe".into())]
    );
    // Lookups give the objects found, once each, in ID order
    let ways: Vec<i64> = r
        .ways(&[12, 10, 10, 99, -1])
        .unwrap()
        .iter()
        .map(|w| w.id)
        .collect();
    assert_eq!(ways, [10, 12]);
    assert_eq!(
        r.ways_through(&[3, 3, 6]).unwrap(),
        [
            NodeWay { node: 3, way: 10 },
            NodeWay { node: 3, way: 11 },
            NodeWay { node: 6, way: 12 }
        ]
    );
    let with = r
        .relations_with(&[(Way, 10), (Node, 6), (Node, 99)])
        .unwrap();
    assert_eq!(
        with,
        [
            MemberRelation {
                kind: Node,
                member: 6,
                relation: 20
            },
            MemberRelation {
                kind: Way,
                member: 10,
                relation: 20
            },
        ]
    );
}

#[test]
fn moved_ways_and_relations_are_exact() {
    let dir = TempDir::new().unwrap();
    import(dir.path(), &old(), true);
    let diffs: [Vec<(Do, Obj)>; 6] = [
        // A node moves under way 11, which is a member of relation 21
        vec![(Do::Modify, node(4, 41, 41).ver(2))],
        // A node of way 10 is deleted: way 10 is moved, and so are the relations with it or the node
        vec![(Do::Delete, node(2, 20, 20).ver(3))],
        // Node 3 of ways 10 and 11 moves, and way 10 changes in the same batch: it is not moved, but changed
        vec![
            (Do::Modify, node(3, 31, 31).ver(2)),
            (
                Do::Modify,
                way(10, &[1, 3]).tag("highway", "residential").ver(2),
            ),
        ],
        // A node of relation 20 and way 12 moves, and relation 20 changes in the same batch
        vec![
            (Do::Modify, node(6, 61, 61).ver(2)),
            (
                Do::Modify,
                rel(20, &[(Way, 10, "outer"), (Node, 6, "")])
                    .tag("type", "multipolygon")
                    .ver(2),
            ),
        ],
        // A way is deleted: it is a change, never moved, and its relation is moved
        vec![(Do::Delete, way(11, &[]).ver(2))],
        // Only the tags of way 10 change: it is a change, and its relation counts it as a changed member
        vec![(
            Do::Modify,
            way(10, &[1, 3])
                .tag("highway", "residential")
                .tag("lit", "yes")
                .ver(3),
        )],
    ];
    let replication = stream(
        &dir.path().join("diffs"),
        101,
        &diffs.each_ref().map(Vec::as_slice),
    );
    let mut state = State::open(state_dir(dir.path())).unwrap();
    let mut log = Log::default();
    state
        .update(&replication, &mut log, &one_by_one(106))
        .unwrap();
    let got: Vec<_> = log
        .seen
        .iter()
        .map(|s| (&s.moved_ways[..], &s.moved_relations[..]))
        .collect();
    let expected: [(&[i64], &[i64]); 6] = [
        (&[11], &[21]),
        (&[10], &[20, 21]),
        (&[11], &[20, 21]),
        (&[12], &[]),
        (&[], &[21]),
        (&[], &[20]),
    ];
    assert_eq!(got, expected);
    // Every changed node counts, untagged ones included, and deletions too
    assert_eq!(log.seen[1].changed, [1, 0, 0]);
    assert_eq!(log.seen[4].changed, [0, 1, 0]);
    // The reader inside `apply` is the state after the batch: node 4 moved, and way 10 is as the batch made it
    assert_eq!(
        log.seen[0].locations[3],
        Some(Location::new(41_000_000, 41_000_000))
    );
    assert_eq!(log.seen[1].locations[1], None);
    assert_eq!(
        log.seen[2].ways.iter().find(|w| w.id == 10).unwrap().nodes,
        [1, 3]
    );
    assert!(log.seen[4].ways.iter().all(|w| w.id != 11));
    assert_eq!(
        log.seen[0].ways.iter().find(|w| w.id == 10).unwrap().nodes,
        [1, 2, 3]
    );
}

/// An import of `old()` with the stream of `diffs()` ready, a sink log and the opened state.
fn started(dir: &Path, tags: bool) -> (Replication, Log, State) {
    import(dir, &old(), tags);
    let replication = stream(
        &dir.join("diffs"),
        101,
        &diffs().each_ref().map(Vec::as_slice),
    );
    (
        replication,
        Log::default(),
        State::open(state_dir(dir)).unwrap(),
    )
}

/// As [`started`], with the diffs up to `until` applied one batch each.
fn started_until(dir: &Path, until: u64) -> (Replication, Log, State) {
    let (replication, mut log, mut state) = started(dir, true);
    state
        .update(&replication, &mut log, &one_by_one(until))
        .unwrap();
    (replication, log, state)
}

/// Sets an entry of `meta` in the closed state in `state_files`.
fn set_meta(state_files: &Path, key: &str, value: &[u8]) {
    let db = Database::open(state_files.join("state.redb")).unwrap();
    let txn = db.begin_write().unwrap();
    txn.open_table(meta_table())
        .unwrap()
        .insert(key, value)
        .unwrap();
    txn.commit().unwrap();
}

/// The state after all of `diffs()`, and what a sink kept.
fn complete(dir: &Path, tags: bool) -> (Dump, BTreeMap<i64, Vec<i64>>) {
    import(dir, &old(), tags);
    let replication = stream(
        &dir.join("diffs"),
        101,
        &diffs().each_ref().map(Vec::as_slice),
    );
    let mut state = State::open(state_dir(dir)).unwrap();
    let mut log = Log::default();
    state
        .update(&replication, &mut log, &one_by_one(103))
        .unwrap();
    (dump(&state), log.ways)
}

/// How a second batch fails.
#[derive(Debug, Clone, Copy)]
enum Failure {
    /// The process ends after this step: 1 to 5 of a batch, 6 and 7 of the discard of an unfinished batch.
    Crash(u8),
    /// The sink fails, and the same state updates again.
    Sink,
}

/// A crash after each of `steps`, then a sink's error.
fn failures(steps: &[u8]) -> impl Iterator<Item = Failure> + '_ {
    steps
        .iter()
        .map(|&step| Failure::Crash(step))
        .chain([Failure::Sink])
}

/// Makes the update to 103, one diff per batch, fail as `failure` says while it applies revision 3, and returns the
/// state in `dir`, opened again after a crash. Until the batch is finished it cannot be read, but after step 7, when
/// the journal of a discarded batch is dropped.
fn fail_revision_3(
    failure: Failure,
    dir: &Path,
    replication: &Replication,
    log: &mut Log,
    mut state: State,
) -> State {
    match failure {
        Failure::Crash(step) => state.crash_after = Some(step),
        Failure::Sink => log.fail = Some(3),
    }
    let err = state
        .update(replication, log, &one_by_one(103))
        .unwrap_err();
    match (failure, err) {
        (Failure::Crash(step), UpdateError::State(StateStoreError::Injected(at))) => {
            assert_eq!(at, step);
        }
        (Failure::Sink, UpdateError::Sink(_)) => {}
        (_, e) => panic!("{failure:?}: {e}"),
    }
    let half_way = !matches!(failure, Failure::Crash(7));
    for reopened in [false, true] {
        let read = state.reader().err();
        assert_eq!(
            matches!(read, Some(StateStoreError::Interrupted)),
            half_way,
            "{failure:?}, reopened: {reopened}"
        );
        if reopened || matches!(failure, Failure::Sink) {
            break;
        }
        drop(read);
        state = reopen(dir, state);
    }
    state
}

/// Closes `state` and opens it again from `dir`, as a new process after a crash does.
fn reopen(dir: &Path, state: State) -> State {
    drop(state);
    State::open(state_dir(dir)).unwrap()
}

/// Updates `state` to 103, one diff per batch, and checks that the state and the sink end as `expected` says, the
/// sink given `revisions` and the state at `revision`.
fn finish_and_check(
    state: &mut State,
    replication: &Replication,
    log: &mut Log,
    expected: &(Dump, BTreeMap<i64, Vec<i64>>),
    (revisions, revision): (&[u64], u64),
    case: &str,
) {
    state.update(replication, log, &one_by_one(103)).unwrap();
    assert_eq!(dump(state), expected.0, "{case}");
    assert_eq!(log.ways, expected.1, "{case}");
    let mut sent = log.revisions.clone();
    sent.dedup();
    assert_eq!(sent, revisions, "{case}");
    let position = state.position().unwrap();
    assert_eq!(
        (position.sequence, position.revision),
        (103, revision),
        "{case}"
    );
}

#[test]
fn a_batch_cut_short_is_finished_by_the_next_update() {
    let expected_dir = TempDir::new().unwrap();
    let expected = complete(expected_dir.path(), true);
    for failure in failures(&[1, 2, 3, 4, 5]) {
        let dir = TempDir::new().unwrap();
        let (replication, mut log, state) = started_until(dir.path(), 101);
        let mut state = fail_revision_3(failure, dir.path(), &replication, &mut log, state);
        let case = format!("{failure:?}");
        finish_and_check(
            &mut state,
            &replication,
            &mut log,
            &expected,
            (&[2, 3, 4], 4),
            &case,
        );
    }
}

/// As [`started`], with a sink at the import, which fails the batch of all three diffs, revision 2: the state is left
/// with the batch pending, and the sink at the state's revision and sequence.
fn failed_large_batch(dir: &Path) -> (Replication, Log, State) {
    let (replication, mut log, mut state) = started(dir, true);
    log.applied = Some(Applied {
        id: state.position().unwrap().id,
        revision: 1,
        sequence: 100,
    });
    log.fail = Some(2);
    let all = UpdateOpts {
        max_diffs: 3,
        until: Some(103),
        ..UpdateOpts::default()
    };
    let err = state.update(&replication, &mut log, &all).unwrap_err();
    assert!(matches!(err, UpdateError::Sink(_)), "{err}");
    assert!(state.pending());
    assert_eq!(log.tried, [(2, 101..=103)]);
    (replication, log, state)
}

/// Fails if `log` was given two batches of different sequences under one revision.
fn assert_one_batch_per_revision(log: &Log, case: &str) {
    let mut batches = BTreeMap::new();
    for (revision, sequences) in &log.tried {
        let first = batches.entry(*revision).or_insert(sequences);
        assert_eq!(*first, sequences, "revision {revision}, {case}");
    }
}

#[test]
fn a_pending_batch_the_sink_does_not_have_is_batched_again_with_a_smaller_max_diffs() {
    let expected_dir = TempDir::new().unwrap();
    let (expected, expected_ways) = complete(expected_dir.path(), true);
    // The same process goes on, or a new one opens the state, as after a halt; an update or a follow
    for (reopen, follow) in [(false, false), (true, false), (false, true), (true, true)] {
        let case = format!("reopen: {reopen}, follow: {follow}");
        let dir = TempDir::new().unwrap();
        let (replication, mut log, mut state) = failed_large_batch(dir.path());
        if reopen {
            drop(state);
            state = State::open(state_dir(dir.path())).unwrap();
            assert!(state.pending(), "{case}");
        }
        let applied = if follow {
            let opts = FollowOpts {
                max_diffs: 1,
                once: true,
                ..FollowOpts::default()
            };
            state.follow(&replication, &mut log, &opts).unwrap()
        } else {
            state
                .update(&replication, &mut log, &one_by_one(103))
                .unwrap()
        };
        assert_eq!(
            (applied.batches, applied.diffs, applied.sequence),
            (3, 3, 103),
            "{case}"
        );
        // One diff per batch, and the discarded batch's revision is not given again
        assert_eq!(
            log.tried,
            [
                (2, 101..=103),
                (3, 101..=101),
                (4, 102..=102),
                (5, 103..=103)
            ],
            "{case}"
        );
        assert_eq!(dump(&state), expected, "{case}");
        assert_eq!(log.ways, expected_ways, "{case}");
        let position = state.position().unwrap();
        assert_eq!((position.sequence, position.revision), (103, 5), "{case}");
        drop(state);
        let state = State::open(state_dir(dir.path())).unwrap();
        assert!(!state.pending(), "{case}");
        assert_eq!(dump(&state), expected, "{case}");
    }
}

#[test]
fn a_crash_or_an_error_in_a_discard_or_in_the_batch_after_it_is_recovered() {
    let expected_dir = TempDir::new().unwrap();
    let expected = complete(expected_dir.path(), true);
    // 6 and 7 are the steps of the discard of revision 2, 1 to 5 those of the first batch after it, revision 3
    for failure in failures(&[6, 7, 1, 2, 3, 4, 5]) {
        let dir = TempDir::new().unwrap();
        let (replication, mut log, state) = failed_large_batch(dir.path());
        let mut state = fail_revision_3(failure, dir.path(), &replication, &mut log, state);
        if let Failure::Crash(7) = failure {
            // The journal is dropped: the state is as imported
            assert!(!state.pending());
            let position = state.position().unwrap();
            assert_eq!((position.sequence, position.revision), (100, 1));
        }
        let case = format!("{failure:?}");
        finish_and_check(
            &mut state,
            &replication,
            &mut log,
            &expected,
            (&[3, 4, 5], 5),
            &case,
        );
        assert_one_batch_per_revision(&log, &case);
        drop(state);
        State::open(state_dir(dir.path())).unwrap();
    }
}

#[test]
fn a_pending_batch_the_sink_has_or_cannot_tell_or_that_fits_max_diffs_is_not_batched_again() {
    let expected_dir = TempDir::new().unwrap();
    let (expected, _) = complete(expected_dir.path(), true);
    let two = |until| UpdateOpts {
        max_diffs: 2,
        until: Some(until),
        ..UpdateOpts::default()
    };

    // The sink has it: the state's side is finished as it was, and the batches after it are smaller
    let dir = TempDir::new().unwrap();
    let (replication, mut log, mut state) = started(dir.path(), true);
    state.crash_after = Some(4);
    state.update(&replication, &mut log, &two(103)).unwrap_err();
    let mut state = reopen(dir.path(), state);
    state
        .update(&replication, &mut log, &one_by_one(103))
        .unwrap();
    assert_eq!(log.tried, [(2, 101..=102), (3, 103..=103)]);
    assert_eq!(dump(&state), expected);

    // The sink cannot tell: it may have the batch, which is sent again as it was
    let dir = TempDir::new().unwrap();
    let (replication, mut log, mut state) = failed_large_batch(dir.path());
    log.blind = true;
    state
        .update(&replication, &mut log, &one_by_one(103))
        .unwrap();
    assert_eq!(log.tried, [(2, 101..=103), (2, 101..=103)]);
    assert_eq!(dump(&state), expected);

    // No more diffs than `max_diffs`: sent again as it was, and not merged with the diffs after it
    let dir = TempDir::new().unwrap();
    let (replication, mut log, mut state) = started(dir.path(), true);
    log.applied = Some(Applied {
        id: state.position().unwrap().id,
        revision: 1,
        sequence: 100,
    });
    log.fail = Some(2);
    state.update(&replication, &mut log, &two(102)).unwrap_err();
    state.update(&replication, &mut log, &two(103)).unwrap();
    assert_eq!(log.tried, [(2, 101..=102), (2, 101..=102), (3, 103..=103)]);
    assert_eq!(dump(&state), expected);
}

const BASE: &str = "https://example.org/replication";

/// A server that serves the files of a directory, and keeps the paths it was asked for.
#[derive(Clone)]
struct Serve {
    dir: PathBuf,
    requests: Arc<Mutex<Vec<String>>>,
}

impl Fetch for Serve {
    fn fetch(&self, url: &str) -> io::Result<Option<Vec<u8>>> {
        let path = url.strip_prefix(&format!("{BASE}/")).unwrap();
        self.requests.lock().unwrap().push(path.to_owned());
        match fs::read(self.dir.join(path)) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }
}

/// The files of a cache, relative to it.
fn cached(cache: &Path) -> Vec<String> {
    let mut files = Vec::new();
    let mut dirs = vec![cache.to_owned()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                let relative = path.strip_prefix(cache).unwrap();
                files.push(relative.to_string_lossy().replace('\\', "/"));
            }
        }
    }
    files.sort();
    files
}

/// As [`started`], and the same stream read through a server's cache in `dir/cache`.
fn started_remote(dir: &Path) -> (Replication, Serve, Log, State) {
    let (local, log, state) = started(dir, true);
    let server = Serve {
        dir: local.dir().to_owned(),
        requests: Arc::default(),
    };
    let remote = Replication::remote(BASE, dir.join("cache"), server.clone());
    (remote, server, log, state)
}

#[test]
fn a_remote_streams_cache_is_pruned_to_the_last_diff_of_each_batch() {
    let dir = TempDir::new().unwrap();
    let (replication, server, mut log, mut state) = started_remote(dir.path());
    let cache = dir.path().join("cache");
    let files = |sequences: &[u64]| -> Vec<String> {
        let mut files: Vec<_> = sequences
            .iter()
            .flat_map(|s| {
                [
                    format!("000/000/{s}.osc.gz"),
                    format!("000/000/{s}.state.txt"),
                ]
            })
            .chain(["state.txt".to_owned(), "stream.url".to_owned()])
            .collect();
        files.sort();
        files
    };

    // Each batch's last diff stays, for the next update to check the stream with; the ones before it go
    state
        .update(&replication, &mut log, &one_by_one(101))
        .unwrap();
    assert_eq!(cached(&cache), files(&[101]));
    state
        .update(&replication, &mut log, &one_by_one(102))
        .unwrap();
    assert_eq!(cached(&cache), files(&[102]));

    // A crash leaves the batch's diffs in the cache; a cache that lost them is filled again
    state.crash_after = Some(4);
    state
        .update(&replication, &mut log, &one_by_one(103))
        .unwrap_err();
    assert_eq!(cached(&cache), files(&[102, 103]));
    fs::remove_file(cache.join("000/000/103.osc.gz")).unwrap();
    server.requests.lock().unwrap().clear();
    state
        .update(&replication, &mut log, &one_by_one(103))
        .unwrap();
    assert!(
        server
            .requests
            .lock()
            .unwrap()
            .contains(&"000/000/103.osc.gz".to_owned())
    );
    assert_eq!(cached(&cache), files(&[103]));
    assert_eq!(state.position().unwrap().sequence, 103);

    // A batch of several diffs prunes the ones it merged, and a local stream is never touched
    let dir = TempDir::new().unwrap();
    let (local, mut log, mut state) = started(dir.path(), true);
    let before = cached(local.dir());
    state
        .update(&local, &mut log, &UpdateOpts::default())
        .unwrap();
    assert_eq!(cached(local.dir()), before);
    let dir = TempDir::new().unwrap();
    let (replication, _, mut log, mut state) = started_remote(dir.path());
    state
        .update(&replication, &mut log, &UpdateOpts::default())
        .unwrap();
    assert_eq!(cached(&dir.path().join("cache")), files(&[103]));
}

#[test]
fn a_batch_the_sink_has_is_not_sent_again() {
    let dir = TempDir::new().unwrap();
    let (replication, mut log, mut state) = started(dir.path(), false);
    state.crash_after = Some(4);
    state
        .update(&replication, &mut log, &one_by_one(101))
        .unwrap_err();
    assert_eq!(log.revisions, [2]);
    drop(state);
    let mut state = State::open(state_dir(dir.path())).unwrap();
    state
        .update(&replication, &mut log, &one_by_one(102))
        .unwrap();
    assert_eq!(log.revisions, [2, 3]);
}

#[test]
fn an_empty_state_is_filled_by_creations_from_a_stream() {
    let dir = TempDir::new().unwrap();
    let start = ReplicationStart {
        url: Some("https://example.org/".into()),
        sequence: 41,
        timestamp: None,
    };
    StateBuilder::create(dir.path(), true, start)
        .unwrap()
        .finish()
        .unwrap();
    let diffs: [Vec<(Do, Obj)>; 2] = [
        vec![
            (Do::Create, node(1, 10, 10)),
            (Do::Create, node(2, 20, 20).tag("shop", "bakery")),
            (Do::Create, way(5, &[1, 2]).tag("highway", "path")),
            (Do::Create, rel(9, &[(Way, 5, "")]).tag("type", "route")),
        ],
        vec![(Do::Modify, node(2, 21, 21).tag("shop", "bakery").ver(2))],
    ];
    // Sequence numbers need not start at anything in particular
    let replication = stream(
        &dir.path().join("diffs"),
        42,
        &diffs.each_ref().map(Vec::as_slice),
    );
    let mut state = State::open(dir.path()).unwrap();
    let before = state.position().unwrap();
    assert_eq!(
        (before.sequence, before.revision, before.url.as_deref()),
        (41, 1, Some("https://example.org/"))
    );
    let mut log = Log::default();
    let updated = state
        .update(&replication, &mut log, &one_by_one(43))
        .unwrap();
    assert_eq!(
        (
            updated.batches,
            updated.objects,
            updated.moved_ways,
            updated.moved_relations
        ),
        (2, 5, 1, 1)
    );
    assert_eq!(log.seen[1].moved_ways, [5]);
    assert_eq!(log.seen[1].moved_relations, [9]);
    let after = state.position().unwrap();
    assert_eq!(
        (after.sequence, after.revision, after.id),
        (43, 3, before.id)
    );
    let r = state.reader().unwrap();
    assert_eq!(r.ways(&[5]).unwrap()[0].nodes, [1, 2]);
    assert_eq!(
        r.location(2).unwrap(),
        Some(Location::new(21_000_000, 21_000_000))
    );
    assert_eq!(r.tagged_nodes(&[1, 2]).unwrap().len(), 1);
    assert_eq!(r.relations_with(&[(Way, 5)]).unwrap()[0].relation, 9);
}

#[test]
fn files_that_do_not_fit_are_refused() {
    let dir = TempDir::new().unwrap();
    assert!(matches!(
        State::open(dir.path().join("none")),
        Err(StateStoreError::Files(FilesError::Missing(_)))
    ));
    import(&dir.path().join("a"), &old(), true);
    import(&dir.path().join("b"), &new(), true);
    State::open(state_dir(&dir.path().join("a"))).unwrap();
    // The node file of another import
    fs::copy(
        state_dir(&dir.path().join("b")).join("nodes.cache"),
        state_dir(&dir.path().join("a")).join("nodes.cache"),
    )
    .unwrap();
    let err = State::open(state_dir(&dir.path().join("a"))).err().unwrap();
    assert!(
        matches!(
            err,
            StateStoreError::Files(FilesError::NodesOfOtherImport { .. })
        ),
        "{err}"
    );
}

/// A sink whose `apply` reads the batch's state from several threads at once.
struct Threads {
    count: usize,
    /// The reads that failed.
    failed: usize,
    /// The reads that succeeded.
    done: usize,
}

impl Sink for Threads {
    type Error = io::Error;

    fn applied(&mut self) -> Result<Option<Applied>, io::Error> {
        Ok(None)
    }

    fn apply(&mut self, batch: &Batch<'_>) -> Result<(), io::Error> {
        let reader = batch.reader;
        let barrier = Barrier::new(self.count);
        let results: Vec<[bool; 3]> = thread::scope(|scope| {
            let handles: Vec<_> = (0..self.count)
                .map(|_| scope.spawn(|| read_a_lot(reader, &barrier)))
                .collect();
            handles
                .into_iter()
                .flat_map(|h| h.join().unwrap())
                .collect()
        });
        self.failed += results.iter().flatten().filter(|&&ok| !ok).count();
        self.done += results.iter().flatten().filter(|&&ok| ok).count();
        Ok(())
    }
}

/// What `read_a_lot` reads: ways, the relations with members, and the ways through nodes.
type Reads = (Vec<WayRecord>, Vec<MemberRelation>, Vec<NodeWay>);

fn reads(reader: &Reader<'_>) -> Option<Reads> {
    Some((
        reader.ways(&[10, 11, 12]).ok()?,
        reader.relations_with(&[(Way, 10), (Node, 6)]).ok()?,
        reader.ways_through(&[1, 2, 3]).ok()?,
    ))
}

/// Reads ways, relations and both pair indexes many times, all threads starting together, saying for each read
/// whether it gave what the first read of the thread did, which is not empty.
fn read_a_lot(reader: &Reader<'_>, barrier: &Barrier) -> Vec<[bool; 3]> {
    let first = reads(reader).expect("the first read works");
    assert!(!first.0.is_empty() && !first.1.is_empty() && !first.2.is_empty());
    barrier.wait();
    (0..200)
        .map(|_| {
            let now = reads(reader);
            [
                now.as_ref().is_some_and(|n| n.0 == first.0),
                now.as_ref().is_some_and(|n| n.1 == first.1),
                now.as_ref().is_some_and(|n| n.2 == first.2),
            ]
        })
        .collect()
}

#[test]
fn the_reader_inside_apply_is_safe_from_several_threads() {
    let dir = TempDir::new().unwrap();
    let (replication, _, mut state) = started(dir.path(), true);
    let mut sink = Threads {
        count: 8,
        failed: 0,
        done: 0,
    };
    state
        .update(&replication, &mut sink, &one_by_one(102))
        .unwrap();
    assert_eq!((sink.failed, sink.done), (0, 2 * 8 * 200 * 3));
    // The reader outside `apply` too
    let reader = state.reader().unwrap();
    let barrier = Barrier::new(8);
    let results: Vec<_> = thread::scope(|scope| {
        let handles: Vec<_> = (0..8)
            .map(|_| scope.spawn(|| read_a_lot(&reader, &barrier)))
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect()
    });
    assert!(results.iter().flatten().all(|&ok| ok));
}

#[test]
fn a_state_holds_its_node_file_locked_until_it_is_dropped() {
    let dir = TempDir::new().unwrap();
    let state_files = state_dir(dir.path());
    let (_, _, state) = started(dir.path(), true);
    let locked = || {
        let file = fs::File::open(state_files.join("nodes.cache")).unwrap();
        matches!(file.try_lock(), Err(fs::TryLockError::WouldBlock))
    };
    assert!(locked());
    drop(state);
    assert!(!locked());
    // and `state.redb` is free for another database
    Database::open(state_files.join("state.redb")).unwrap();
}

#[test]
fn a_state_open_elsewhere_is_in_use() {
    let dir = TempDir::new().unwrap();
    let state_files = state_dir(dir.path());
    let (_, _, state) = started(dir.path(), true);
    // `state.redb` is held by the open state
    let err = State::open(&state_files).err().unwrap();
    assert!(
        matches!(err, StateStoreError::Files(FilesError::InUse(_))),
        "{err}"
    );
    drop(state);
    // `state.redb` is free, but the node file is held by a store of another process
    let nodes_path = state_files.join("nodes.cache");
    let nodes = PagedStore::open(&nodes_path).unwrap();
    let err = State::open(&state_files).err().unwrap();
    assert!(
        matches!(&err, StateStoreError::Files(FilesError::InUse(path)) if *path == nodes_path),
        "{err}"
    );
    drop(nodes);
    State::open(&state_files).unwrap();
}

#[test]
fn an_until_past_the_latest_published_sequence_is_an_error_after_the_batches_before_it() {
    let dir = TempDir::new().unwrap();
    let (replication, _, mut log, mut state) = started_remote(dir.path());
    let latest = replication.state().unwrap().sequence;
    let err = state
        .update(&replication, &mut log, &one_by_one(latest + 5))
        .unwrap_err();
    assert!(
        matches!(
            &err,
            UpdateError::State(StateStoreError::Osc(OscError::NotPublished { sequence, latest: l }))
                if *sequence == latest + 1 && *l == latest
        ),
        "{err}"
    );
    // The published diffs were applied, one batch each, and the state is not left half done
    assert_eq!(state.position().unwrap().sequence, latest);
    assert!(!state.pending());
}

#[test]
fn a_new_state_does_not_replace_files_that_are_open_elsewhere() {
    let dir = TempDir::new().unwrap();
    let state_files = state_dir(dir.path());
    let (_, _, state) = started(dir.path(), true);
    let pbf_file = dir.path().join("in.osm.pbf");
    let files =
        || ["state.redb", "nodes.cache"].map(|f| fs::metadata(state_files.join(f)).unwrap().len());
    let before = files();
    // The state is held open, as a follow holds it
    let start = ReplicationStart {
        url: None,
        sequence: 1,
        timestamp: None,
    };
    let err = StateBuilder::create(&state_files, true, start)
        .err()
        .unwrap();
    assert!(
        matches!(err, StateStoreError::Files(FilesError::InUse(_))),
        "{err}"
    );
    let import_opts = ImportOpts {
        sequence: Some(100),
        ..ImportOpts::default()
    };
    let err = StateBuilder::import(&state_files, &pbf_file, None, &import_opts)
        .err()
        .unwrap();
    assert!(
        matches!(err, StateStoreError::Files(FilesError::InUse(_))),
        "{err}"
    );
    // Nothing was removed or changed, and the open state is still the state
    assert_eq!(files(), before);
    state.position().unwrap();
    drop(state);
    // The node file alone held by another store is enough
    let nodes_path = state_files.join("nodes.cache");
    let nodes = PagedStore::open(&nodes_path).unwrap();
    let err = StateBuilder::import(&state_files, &pbf_file, None, &import_opts)
        .err()
        .unwrap();
    assert!(
        matches!(&err, StateStoreError::Files(FilesError::InUse(path)) if *path == nodes_path),
        "{err}"
    );
    drop(nodes);
    // Once nothing holds them, the files are replaced
    StateBuilder::import(&state_files, &pbf_file, None, &import_opts).unwrap();
    State::open(&state_files).unwrap();
}

fn meta_table() -> TableDefinition<'static, &'static str, &'static [u8]> {
    TableDefinition::new("meta")
}

#[test]
fn files_that_do_not_agree_on_the_revision_are_refused() {
    let dir = TempDir::new().unwrap();
    let state_files = state_dir(dir.path());
    let nodes = state_files.join("nodes.cache");
    let (replication, mut log, state) = started(dir.path(), true);
    let at_import = dir.path().join("nodes-at-import.cache");
    // The open state locks its files, and Windows refuses to read a locked file through another handle
    drop(state);
    fs::copy(&nodes, &at_import).unwrap();
    let mut state = State::open(&state_files).unwrap();
    state
        .update(&replication, &mut log, &one_by_one(102))
        .unwrap();
    drop(state);
    // The node file as of the import, restored from a backup: two revisions behind
    fs::copy(&nodes, dir.path().join("nodes-now.cache")).unwrap();
    fs::copy(&at_import, &nodes).unwrap();
    assert!(matches!(
        State::open(&state_files).err(),
        Some(StateStoreError::Files(FilesError::NodesBehind {
            nodes: 1,
            state: 3
        }))
    ));
    // Ahead of the state
    fs::copy(dir.path().join("nodes-now.cache"), &nodes).unwrap();
    PagedStore::open(&nodes).unwrap().commit(9).unwrap();
    assert!(matches!(
        State::open(&state_files).err(),
        Some(StateStoreError::Files(FilesError::NodesAhead {
            nodes: 9,
            state: 3
        }))
    ));
    // As it was
    fs::copy(dir.path().join("nodes-now.cache"), &nodes).unwrap();
    State::open(&state_files).unwrap();
}

#[test]
fn a_journal_of_another_revision_and_another_format_are_refused() {
    let dir = TempDir::new().unwrap();
    import(dir.path(), &old(), true);
    let state_files = state_dir(dir.path());
    let journal = Journal {
        revision: 7,
        first: 101,
        last: 101,
        old: Vec::new(),
    };
    let db = Database::open(state_files.join("state.redb")).unwrap();
    write_journal(&db, &journal).unwrap();
    drop(db);
    assert!(matches!(
        State::open(&state_files).err(),
        Some(StateStoreError::Files(FilesError::JournalRevision {
            journal: 7,
            state: 1,
            expected: 2
        }))
    ));
    let db = Database::open(state_files.join("state.redb")).unwrap();
    write_journal(
        &db,
        &Journal {
            revision: 2,
            ..journal.clone()
        },
    )
    .unwrap();
    drop(db);
    State::open(&state_files).unwrap();
    // After discarded batches, the next batch's revision is the one recorded, and no other
    set_meta(&state_files, "next", &4_u64.to_le_bytes());
    assert!(matches!(
        State::open(&state_files).err(),
        Some(StateStoreError::Files(FilesError::JournalRevision {
            journal: 2,
            state: 1,
            expected: 4
        }))
    ));
    let db = Database::open(state_files.join("state.redb")).unwrap();
    write_journal(
        &db,
        &Journal {
            revision: 4,
            ..journal
        },
    )
    .unwrap();
    drop(db);
    State::open(&state_files).unwrap();
    // A next revision that is not after the state's, or a previous one that is not before it, is damage
    for entry in ["next", "previous"] {
        set_meta(&state_files, entry, &1_u64.to_le_bytes());
        let err = State::open(&state_files).err().unwrap();
        assert!(
            matches!(&err, StateStoreError::Damaged(DamageError::Meta { entry: e }) if *e == entry),
            "{err}"
        );
        set_meta(
            &state_files,
            entry,
            &if entry == "next" { 4_u64 } else { 0 }.to_le_bytes(),
        );
    }
    State::open(&state_files).unwrap();

    set_meta(&state_files, "format", &99_u64.to_le_bytes());
    assert!(matches!(
        State::open(&state_files).err(),
        Some(StateStoreError::Files(FilesError::Format {
            found: 99,
            expected: 1
        }))
    ));
}

/// IDs around block edges (256 IDs per block), far apart, and in a few blocks together.
const SPREAD: [i64; 12] = [
    1, 2, 255, 256, 257, 511, 512, 1000, 5000, 70_000, 70_001, 9_000_000,
];

#[test]
fn parallel_scans_equal_sequential_scans() {
    let dir = TempDir::new().unwrap();
    let mut objects = vec![node(1, 1, 1), node(2, 2, 2)];
    for id in SPREAD {
        objects.push(node(id + 100_000_000, 3, 3).tag("amenity", "cafe"));
        objects.push(way(id, &[1, 2]).tag("highway", "path"));
        objects.push(rel(id, &[(Node, 1, "")]).tag("type", "site"));
    }
    import(dir.path(), &objects, true);
    let state = State::open(state_dir(dir.path())).unwrap();
    let r = state.reader().unwrap();
    let ranges = [
        (i64::MIN, i64::MAX),
        (0, 300),
        (256, 511),
        (255, 256),
        (257, 257),
        (512, 69_999),
        (70_001, 9_000_000),
        (300, 400),
        (10_000_000, 99_999_999),
        (-5, 2),
        (5, 4),
    ];
    for (lo, hi) in ranges {
        let shifted = (
            lo.saturating_add(100_000_000),
            hi.saturating_add(100_000_000),
        );
        assert_eq!(
            r.par_ways_in(lo..=hi)
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            r.ways_in(lo..=hi).collect::<Result<Vec<_>, _>>().unwrap(),
            "ways {lo}..={hi}"
        );
        assert_eq!(
            r.par_relations_in(lo..=hi)
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            r.relations_in(lo..=hi)
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            "relations {lo}..={hi}"
        );
        assert_eq!(
            r.par_tagged_nodes_in(shifted.0..=shifted.1)
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            r.tagged_nodes_in(shifted.0..=shifted.1)
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            "nodes {lo}..={hi}"
        );
    }
    // The counts, so that equal empty scans do not pass
    assert_eq!(r.par_ways_in(..).count(), SPREAD.len());
    assert_eq!(r.par_ways_in(256..512).count(), 3);
    assert_eq!(r.par_ways_in(300..400).count(), 0);
    assert_eq!(r.par_tagged_nodes_in(..).count(), SPREAD.len());
    // Few pieces and many: the same items on pools of one and of many threads
    for threads in [1, 3, 64] {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .build()
            .unwrap();
        let ids: Vec<i64> =
            pool.install(|| r.par_ways_in(..).map(|w| w.unwrap().id).collect::<Vec<_>>());
        assert_eq!(ids, SPREAD, "{threads} threads");
    }
}

#[test]
fn parallel_scans_give_damage_as_errors() {
    let dir = TempDir::new().unwrap();
    import(dir.path(), &old(), true);
    let state_files = state_dir(dir.path());
    let db = Database::open(state_files.join("state.redb")).unwrap();
    let txn = db.begin_write().unwrap();
    txn.open_table(TableDefinition::<u64, &[u8]>::new("ways"))
        .unwrap()
        .insert(5, [10_u8, 200, 1].as_slice())
        .unwrap();
    txn.commit().unwrap();
    drop(db);
    let state = State::open(&state_files).unwrap();
    let r = state.reader().unwrap();
    let err = r
        .par_ways_in(..)
        .collect::<Result<Vec<_>, _>>()
        .unwrap_err();
    assert!(
        matches!(
            err,
            StateStoreError::Damaged(DamageError::Table {
                table: "ways",
                key: 5
            })
        ),
        "{err}"
    );
    // The damaged block (IDs 1280..1536) is one error among the other ways, and below it the scan is fine
    let (ok, damaged): (Vec<_>, Vec<_>) = r.par_ways_in(..2000).partition(Result::is_ok);
    assert_eq!((ok.len(), damaged.len()), (3, 1));
    assert_eq!(
        r.par_ways_in(..1280)
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .len(),
        3
    );
}

#[test]
fn damaged_values_are_errors_not_zeros() {
    let dir = TempDir::new().unwrap();
    import(dir.path(), &old(), true);
    let state_files = state_dir(dir.path());
    // A way's block cut off in the middle of a record, and a meta number of the wrong size
    let db = Database::open(state_files.join("state.redb")).unwrap();
    let txn = db.begin_write().unwrap();
    txn.open_table(TableDefinition::<u64, &[u8]>::new("ways"))
        .unwrap()
        .insert(0, [10_u8, 200, 1].as_slice())
        .unwrap();
    txn.commit().unwrap();
    drop(db);
    set_meta(&state_files, "sequence", &[1]);
    let err = State::open(&state_files).err().unwrap();
    assert!(
        matches!(
            err,
            StateStoreError::Damaged(DamageError::Meta { entry: "sequence" })
        ),
        "{err}"
    );
    set_meta(&state_files, "sequence", &100_u64.to_le_bytes());
    let state = State::open(&state_files).unwrap();
    let err = state.reader().unwrap().ways(&[10]).unwrap_err();
    assert!(
        matches!(
            err,
            StateStoreError::Damaged(DamageError::Table {
                table: "ways",
                key: 0
            })
        ),
        "{err}"
    );
}

/// A sink that reads the locations of nodes 1 to 3 and keeps what it was given: a batch it applies is committed.
#[derive(Default)]
struct Reading {
    applied: Option<Applied>,
    committed: Vec<u64>,
}

impl Sink for Reading {
    type Error = StateStoreError;

    fn applied(&mut self) -> Result<Option<Applied>, StateStoreError> {
        Ok(self.applied)
    }

    fn apply(&mut self, batch: &Batch<'_>) -> Result<(), StateStoreError> {
        batch.reader.locations(&[1, 2, 3])?;
        self.committed.push(batch.revision);
        self.applied = Some(Applied {
            id: batch.id,
            revision: batch.revision,
            sequence: *batch.sequences.end(),
        });
        Ok(())
    }
}

#[test]
fn a_batch_that_read_a_damaged_page_is_committed_by_neither_side() {
    let dir = TempDir::new().unwrap();
    let (objects, diff) = short_way();
    import(dir.path(), &objects, true);
    let replication = stream(&dir.path().join("diffs"), 101, &[&diff]);
    damage_nodes(&state_dir(dir.path()).join("nodes.cache"));

    let mut sink = Reading::default();
    for attempt in 0..3 {
        // a new process each time: the state remembers nothing of the last
        let mut state = State::open(state_dir(dir.path())).unwrap();
        let err = state
            .update(&replication, &mut sink, &UpdateOpts::default())
            .unwrap_err();
        assert!(
            matches!(
                &err,
                UpdateError::Sink(StateStoreError::Nodes(e)) if e.to_string().contains("page 1")
            ),
            "attempt {attempt}: {err}"
        );
        assert_eq!(sink.committed, Vec::<u64>::new());
        assert_eq!(state.position().unwrap().revision, 1);
        assert_eq!(state.position().unwrap().sequence, 100);
    }
}

/// What a sink that says it is at `applied` makes of the next update.
fn update_with(dir: &Path, applied: impl FnOnce(i64) -> Option<Applied>) -> SinkCheckError {
    let (replication, mut log, mut state) = started(dir, true);
    log.applied = applied(state.position().unwrap().id);
    match state.update(&replication, &mut log, &one_by_one(103)) {
        Err(UpdateError::SinkCheck(e)) => e,
        other => panic!("{:?}", other.map(|s| s.batches)),
    }
}

#[test]
fn a_sink_of_another_state_or_out_of_step_is_refused() {
    let dir = TempDir::new().unwrap();
    let other = update_with(&dir.path().join("a"), |id| {
        Some(Applied {
            id: id ^ 1,
            revision: 1,
            sequence: 100,
        })
    });
    assert!(
        matches!(other, SinkCheckError::OfOtherState { .. }),
        "{other}"
    );
    let ahead = update_with(&dir.path().join("b"), |id| {
        Some(Applied {
            id,
            revision: 5,
            sequence: 105,
        })
    });
    assert!(
        matches!(
            ahead,
            SinkCheckError::OutOfStep {
                sink: 5,
                sink_sequence: 105,
                state: 1,
                state_sequence: 100,
                journal: None
            }
        ),
        "{ahead}"
    );
}

/// The position `sink_has` checks against: the state at `revision` and `sequence`.
fn at(revision: u64, sequence: u64) -> Position {
    Position {
        id: 7,
        url: None,
        sequence,
        timestamp: None,
        revision,
    }
}

fn applied(revision: u64, sequence: u64) -> Applied {
    Applied {
        id: 7,
        revision,
        sequence,
    }
}

/// A journal of the batch that makes revision `revision` of the diffs `first..=last`.
fn journal(revision: u64, first: u64, last: u64) -> Journal {
    Journal {
        revision,
        first,
        last,
        old: Vec::new(),
    }
}

#[test]
fn a_sink_is_in_step_only_at_the_revision_and_sequence_of_the_state_or_its_unfinished_batch() {
    let batch = journal(3, 102, 103);
    // Nothing known, nothing to skip
    assert_eq!(sink_has(None, &at(2, 101), None).unwrap(), SinkHas::Unknown);
    // At the state, with or without an unfinished batch the sink has not got
    let state = sink_has(Some(applied(2, 101)), &at(2, 101), None).unwrap();
    assert_eq!(state, SinkHas::State);
    let state = sink_has(Some(applied(2, 101)), &at(2, 101), Some(&batch)).unwrap();
    assert_eq!(state, SinkHas::State);
    // At the unfinished batch's revision and last sequence
    let has = sink_has(Some(applied(3, 103)), &at(2, 101), Some(&batch)).unwrap();
    assert_eq!(has, SinkHas::Batch);
    // An unfinished batch after discarded ones has a revision more than one after the state's
    let after_discard = journal(5, 102, 103);
    let has = sink_has(Some(applied(5, 103)), &at(2, 101), Some(&after_discard)).unwrap();
    assert_eq!(has, SinkHas::Batch);
    // Another state
    assert!(matches!(
        sink_has(
            Some(Applied {
                id: 8,
                revision: 2,
                sequence: 101
            }),
            &at(2, 101),
            None
        ),
        Err(SinkCheckError::OfOtherState { sink: 8, state: 7 })
    ));
    // The same identity and revision, but another sequence: a copy of the state with other batches
    let err = sink_has(Some(applied(2, 101)), &at(2, 103), None).unwrap_err();
    assert!(
        matches!(
            err,
            SinkCheckError::OutOfStep {
                sink: 2,
                sink_sequence: 101,
                state: 2,
                state_sequence: 103,
                journal: None
            }
        ),
        "{err}"
    );
    // The unfinished batch's revision, but not its last sequence
    let err = sink_has(Some(applied(3, 102)), &at(2, 101), Some(&batch)).unwrap_err();
    assert!(
        matches!(&err, SinkCheckError::OutOfStep { journal: Some((3, s)), .. } if *s == (102..=103)),
        "{err}"
    );
    assert!(
        err.to_string()
            .contains("sequence 102), but the state is at 2 (sequence 101) and its unfinished batch is revision 3, sequences 102..=103"),
        "{err}"
    );
}

#[test]
fn a_sink_of_a_copy_of_the_state_that_reached_the_revision_by_other_batches_is_refused() {
    let dir = TempDir::new().unwrap();
    let (replication, _, one) = started(&dir.path().join("one"), true);
    // A copy of the state as imported: the same identity
    let copy = dir.path().join("copy");
    fs::create_dir_all(&copy).unwrap();
    // The open state locks its files, and Windows refuses to read a locked file through another handle
    drop(one);
    for entry in fs::read_dir(state_dir(&dir.path().join("one"))).unwrap() {
        let file = entry.unwrap().path();
        fs::copy(&file, copy.join(file.file_name().unwrap())).unwrap();
    }
    let mut one = State::open(state_dir(&dir.path().join("one"))).unwrap();
    let mut other = State::open(&copy).unwrap();
    assert_eq!(one.position().unwrap().id, other.position().unwrap().id);

    // Both reach revision 2: one with the diff 101, the other with 101..=102
    let mut sink = Log::default();
    one.update(&replication, &mut sink, &one_by_one(101))
        .unwrap();
    let merged = UpdateOpts {
        max_diffs: 2,
        until: Some(102),
        ..UpdateOpts::default()
    };
    other
        .update(&replication, &mut Log::default(), &merged)
        .unwrap();
    assert_eq!(one.position().unwrap().revision, 2);
    assert_eq!(other.position().unwrap().revision, 2);
    assert_eq!(sink.applied.unwrap().sequence, 101);

    // The sink of the first is at revision 2 of the identity, but not at where the copy is: it would miss the diff 102
    let err = other
        .update(&replication, &mut sink, &UpdateOpts::default())
        .unwrap_err();
    assert!(
        matches!(
            err,
            UpdateError::SinkCheck(SinkCheckError::OutOfStep {
                sink: 2,
                sink_sequence: 101,
                state: 2,
                state_sequence: 102,
                journal: None
            })
        ),
        "{err}"
    );
    assert_eq!(sink.revisions, [2], "nothing more was sent");
}

#[test]
fn a_sink_two_revisions_behind_is_refused_and_one_that_cannot_tell_is_trusted() {
    let dir = TempDir::new().unwrap();
    let (replication, _, mut state) = started_until(dir.path(), 102);
    let id = state.position().unwrap().id;
    let mut behind = Log {
        applied: Some(Applied {
            id,
            revision: 1,
            sequence: 100,
        }),
        ..Log::default()
    };
    let err = state
        .update(&replication, &mut behind, &one_by_one(103))
        .unwrap_err();
    assert!(
        matches!(
            err,
            UpdateError::SinkCheck(SinkCheckError::OutOfStep {
                sink: 1,
                sink_sequence: 100,
                state: 3,
                state_sequence: 102,
                journal: None
            })
        ),
        "{err}"
    );
    assert_eq!(behind.revisions, Vec::<u64>::new());
    // Nothing to do is not checked: the sink is only asked when there is work
    let mut blind = Log {
        blind: true,
        applied: Some(Applied {
            id,
            revision: 1,
            sequence: 100,
        }),
        ..Log::default()
    };
    let none = state
        .update(&replication, &mut blind, &one_by_one(102))
        .unwrap();
    assert_eq!(none.batches, 0);
    state
        .update(&replication, &mut blind, &one_by_one(103))
        .unwrap();
    assert_eq!(blind.revisions, [4]);
}

#[test]
fn a_sink_that_cannot_tell_is_sent_the_batch_again_after_a_crash() {
    for step in [3, 4, 5] {
        let dir = TempDir::new().unwrap();
        let (replication, mut log, mut state) = started(dir.path(), true);
        log.blind = true;
        state.crash_after = Some(step);
        state
            .update(&replication, &mut log, &one_by_one(101))
            .unwrap_err();
        drop(state);
        let mut state = State::open(state_dir(dir.path())).unwrap();
        state
            .update(&replication, &mut log, &one_by_one(103))
            .unwrap();
        // A crash after the sink took revision 2 sends it again, as the sink cannot say it has it
        let expected: &[u64] = if step == 4 { &[2, 2, 3, 4] } else { &[2, 3, 4] };
        assert_eq!(log.revisions, expected, "step {step}");
        assert_eq!(dump(&state), complete(&dir.path().join("whole"), true).0);
    }
}

#[test]
fn follow_finishes_a_batch_left_pending_when_the_stream_has_nothing_newer() {
    let expected_dir = TempDir::new().unwrap();
    let (expected, expected_ways) = complete(expected_dir.path(), true);
    // The crash between the commit of the state and that of the node file leaves the state's position at the stream's
    // last sequence, with the node file behind; with the files reopened, and without
    for (step, reopen) in [(5, true), (5, false)] {
        let dir = TempDir::new().unwrap();
        let (replication, mut log, mut state) = started_until(dir.path(), 102);
        state.crash_after = Some(step);
        state
            .update(&replication, &mut log, &one_by_one(103))
            .unwrap_err();
        assert_eq!(log.revisions, [2, 3, 4], "step {step}");
        if reopen {
            drop(state);
            state = State::open(state_dir(dir.path())).unwrap();
        }
        assert!(state.pending(), "step {step}");
        assert_eq!(state.position().unwrap().sequence, 103, "step {step}");
        let opts = FollowOpts {
            once: true,
            ..FollowOpts::default()
        };
        let total = state.follow(&replication, &mut log, &opts).unwrap();
        assert_eq!((total.batches, total.sequence), (0, 103), "step {step}");
        assert!(!state.pending(), "step {step}");
        assert_eq!(dump(&state), expected, "step {step}");
        // The sink had the batch: it is not sent again
        assert_eq!(log.revisions, [2, 3, 4], "step {step}");
        assert_eq!(log.ways, expected_ways, "step {step}");
    }
}

#[test]
fn diffs_merged_into_one_batch_equal_an_import() {
    for tags in [true, false] {
        let dir = TempDir::new().unwrap();
        let (_, mut log, mut state) = started(dir.path(), tags);
        let diffs: [Vec<(Do, Obj)>; 3] = [
            vec![
                // Deleted, then created again; created, then deleted; changed twice
                (Do::Delete, node(5, 50, 50).ver(2)),
                (Do::Delete, way(11, &[]).ver(2)),
                (Do::Create, node(30, 3, 3)),
                (Do::Create, way(30, &[1, 30]).tag("highway", "path")),
                (Do::Modify, node(4, 41, 41).ver(2)),
            ],
            vec![
                (Do::Delete, way(30, &[]).ver(2)),
                (Do::Delete, node(30, 3, 3).ver(2)),
                (Do::Create, way(11, &[4, 5]).tag("building", "yes").ver(3)),
                (Do::Modify, node(4, 42, 42).ver(3)),
            ],
            vec![(Do::Create, node(5, 55, 55).ver(3))],
        ];
        let merged = stream(
            &dir.path().join("merged"),
            101,
            &diffs.each_ref().map(Vec::as_slice),
        );
        state
            .update(&merged, &mut log, &UpdateOpts::default())
            .unwrap();
        assert_eq!(log.revisions, [2], "one batch");
        assert_eq!(log.seen[0].changed, [3, 2, 0]);
        let mut expected: Vec<Obj> = old()
            .into_iter()
            .filter(|o| !matches!(o, Obj::Node { id: 4 | 5, .. } | Obj::Way { id: 11, .. }))
            .collect();
        expected.extend([
            node(4, 42, 42).ver(3),
            node(5, 55, 55).ver(3),
            way(11, &[4, 5]).tag("building", "yes").ver(3),
        ]);
        import(&dir.path().join("fresh"), &expected, tags);
        let fresh = State::open(state_dir(&dir.path().join("fresh"))).unwrap();
        assert_eq!(dump(&state), dump(&fresh), "tags: {tags}");
    }
}

#[test]
fn follow_applies_what_the_stream_has_and_returns() {
    let dir = TempDir::new().unwrap();
    let (replication, mut log, mut state) = started(dir.path(), true);
    let opts = FollowOpts {
        max_diffs: 2,
        once: true,
        ..FollowOpts::default()
    };
    let first = state.follow(&replication, &mut log, &opts).unwrap();
    assert_eq!((first.batches, first.diffs, first.sequence), (2, 3, 103));
    assert_eq!(log.revisions, [2, 3]);
    let again = state.follow(&replication, &mut log, &opts).unwrap();
    assert_eq!((again.batches, again.sequence), (0, 103));
    assert_eq!(dump(&state), complete(&dir.path().join("whole"), true).0);
}

/// Follows the stream of `started` with `opts`, `after` running at the end of each batch, and returns what it applied
/// with the pieces to go on from.
fn follow_in(
    dir: &Path,
    opts: &FollowOpts,
    after: Option<Box<dyn Fn()>>,
) -> (UpdateStats, Replication, Log, State) {
    let (replication, mut log, mut state) = started(dir, true);
    log.after = after;
    let total = state.follow(&replication, &mut log, opts).unwrap();
    (total, replication, log, state)
}

/// What a stop of `follow_in` shows: batches, sequence and why it stopped.
fn ended(total: &UpdateStats) -> (u64, i64, Option<StopReason>) {
    (total.batches, total.sequence, total.stopped)
}

#[test]
fn follow_finishes_the_batch_and_then_stops_when_requested() {
    let dir = TempDir::new().unwrap();
    let stop = Stop::new();
    let asker = stop.clone();
    let opts = FollowOpts {
        max_diffs: 1,
        stop,
        ..FollowOpts::default()
    };
    let (total, .., state) = follow_in(dir.path(), &opts, Some(Box::new(move || asker.request())));
    assert_eq!(ended(&total), (1, 101, Some(StopReason::Requested)));
    assert_eq!(state.position().unwrap().sequence, 101);
}

#[test]
fn a_time_limit_that_has_passed_applies_nothing() {
    let dir = TempDir::new().unwrap();
    let stop = Stop::new().with_max_runtime(Duration::ZERO);
    let opts = FollowOpts {
        stop: stop.clone(),
        ..FollowOpts::default()
    };
    let (total, replication, mut log, mut state) = follow_in(dir.path(), &opts, None);
    assert_eq!(ended(&total), (0, 100, Some(StopReason::TimeLimit)));
    // An update stops the same way, and says why it did not reach the sequence it was asked for
    let update = UpdateOpts {
        stop,
        ..UpdateOpts::default()
    };
    let total = state.update(&replication, &mut log, &update).unwrap();
    assert_eq!(ended(&total), (0, 100, Some(StopReason::TimeLimit)));
    // One that reaches its sequence has no reason
    let total = state
        .update(&replication, &mut log, &one_by_one(102))
        .unwrap();
    assert_eq!(ended(&total), (2, 102, None));
}

#[test]
fn follow_waits_for_newer_diffs_until_the_time_limit() {
    let dir = TempDir::new().unwrap();
    let (replication, mut log, mut state) = started(dir.path(), true);
    // The limit counts from here, after the import: long enough for the one batch to start before it, even on a slow
    // machine
    let opts = FollowOpts {
        wait: Duration::from_millis(20),
        stop: Stop::new().with_max_runtime(Duration::from_secs(1)),
        ..FollowOpts::default()
    };
    let total = state.follow(&replication, &mut log, &opts).unwrap();
    // It applied all three diffs, then waited and ended at the limit, up to date
    assert_eq!((total.diffs, total.sequence, total.stopped), (3, 103, None));
}

#[test]
fn a_time_limit_that_passes_during_the_last_batch_ends_the_follow_up_to_date() {
    let dir = TempDir::new().unwrap();
    let (replication, mut log, mut state) = started(dir.path(), true);
    // The limit counts from here, after the import
    let stop = Stop::new().with_max_runtime(Duration::from_secs(1));
    let watch = stop.clone();
    log.after = Some(Box::new(move || {
        // The batch has every diff, and the limit passes before the loop looks again
        while watch.reason().is_none() {
            thread::sleep(Duration::from_millis(10));
        }
    }));
    let opts = FollowOpts {
        stop,
        ..FollowOpts::default()
    };
    let total = state.follow(&replication, &mut log, &opts).unwrap();
    assert_eq!(ended(&total), (1, 103, None));
}

/// A builder for a state in `dir/state`, as at sequence 100, with nodes 1 and 2 loaded from a file of its own.
fn builder_with_nodes(dir: &Path) -> StateBuilder {
    fs::create_dir_all(dir).unwrap();
    let nodes = dir.join("nodes.osm.pbf");
    fs::write(&nodes, pbf(&[node(1, 10, 10), node(2, 20, 20)], None)).unwrap();
    let start = ReplicationStart {
        url: None,
        sequence: 100,
        timestamp: None,
    };
    let mut builder = StateBuilder::create(state_dir(dir), false, start).unwrap();
    builder
        .load_nodes(&PbfReader::open(&nodes).unwrap())
        .unwrap();
    builder
}

/// Pushes every block of a PBF file with the ways `ids`, each through nodes 1 and 2.
fn push_ways(
    builder: &StateBuilder,
    dir: &Path,
    name: &str,
    ids: impl Iterator<Item = i64>,
) -> Result<(), PbfError> {
    let ways: Vec<Obj> = ids.map(|id| way(id, &[1, 2])).collect();
    let file = dir.join(name);
    fs::write(&file, pbf(&ways, None)).unwrap();
    PbfReader::open(&file)?.par_unordered(Select::all(), |block| Ok(builder.push(&block)?))
}

#[test]
fn an_import_that_commits_in_the_middle_goes_on_with_blocks_in_any_order() {
    let dir = TempDir::new().unwrap();
    let mut builder = builder_with_nodes(dir.path());
    // Every push commits, as an import does after a large part of a planet
    builder.commit_bytes = 1;
    for part in [3, 1, 2, 5, 4, 0] {
        let ids = 1000 + part * 100..1000 + (part + 1) * 100;
        push_ways(&builder, dir.path(), "ways.osm.pbf", ids).unwrap();
    }
    builder.finish().unwrap();
    let state = State::open(state_dir(dir.path())).unwrap();
    let ways: Vec<i64> = state
        .reader()
        .unwrap()
        .ways_in(..)
        .map(|w| w.unwrap().id)
        .collect();
    assert_eq!(ways, (1000..1600).collect::<Vec<_>>());
}

#[test]
fn ways_that_come_twice_or_out_of_order_are_an_error_not_lost() {
    let dir = TempDir::new().unwrap();
    let builder = builder_with_nodes(dir.path());
    push_ways(
        &builder,
        dir.path(),
        "even.osm.pbf",
        (1000..1600).step_by(2),
    )
    .unwrap();
    let odd = push_ways(&builder, dir.path(), "odd.osm.pbf", (1001..1600).step_by(2));
    // The records are written by another thread, so the error comes with a push after it, or at the end
    let error = match odd {
        Err(e) => e.to_string(),
        Ok(()) => builder.finish().unwrap_err().to_string(),
    };
    assert!(error.contains("came twice or out of order"), "{error}");
}

#[test]
fn the_failure_of_the_record_writer_is_kept_and_finish_commits_nothing() {
    let dir = TempDir::new().unwrap();
    let builder = builder_with_nodes(dir.path());
    push_ways(
        &builder,
        dir.path(),
        "even.osm.pbf",
        (1000..1600).step_by(2),
    )
    .unwrap();
    // Whether this push, or only the finish, hears of it
    let pushed = push_ways(&builder, dir.path(), "odd.osm.pbf", (1001..1600).step_by(2));
    // A push after the failure is an error too, once the writer has seen it
    let again = (0..200).find_map(|_| {
        thread::sleep(Duration::from_millis(10));
        push_ways(&builder, dir.path(), "odd.osm.pbf", (1001..1600).step_by(2)).err()
    });
    assert!(again.is_some() || pushed.is_err());
    let error = builder.finish().unwrap_err().to_string();
    assert!(error.contains("came twice or out of order"), "{error}");
    assert!(State::open(state_dir(dir.path())).is_err());
}

/// How long a record writer that was cancelled keeps its database open before it ends, in milliseconds.
pub(crate) static EXIT_DELAY_MS: AtomicU64 = AtomicU64::new(0);

#[test]
fn a_builder_dropped_in_the_middle_waits_for_its_writer_and_lets_go_of_its_files() {
    let dir = TempDir::new().unwrap();
    let builder = builder_with_nodes(dir.path());
    push_ways(&builder, dir.path(), "ways.osm.pbf", 1000..1600).unwrap();
    // The writer, once cancelled, holds the database for this long: a drop that did not wait for it would leave the
    // files in use for the `create` after it. Other tests that drop a builder wait this long too.
    EXIT_DELAY_MS.store(300, Ordering::Relaxed);
    drop(builder);
    EXIT_DELAY_MS.store(0, Ordering::Relaxed);
    // The state it was filling is not one that opens
    assert!(State::open(state_dir(dir.path())).is_err());
    let again = builder_with_nodes(dir.path());
    push_ways(&again, dir.path(), "ways.osm.pbf", 1000..1600).unwrap();
    again.finish().unwrap();
    State::open(state_dir(dir.path())).unwrap();
}

#[test]
fn limits_that_are_not_valid_fail_before_the_state_that_is_there_is_touched() {
    let dir = TempDir::new().unwrap();
    let builder = builder_with_nodes(dir.path());
    push_ways(&builder, dir.path(), "ways.osm.pbf", 1000..1600).unwrap();
    builder.finish().unwrap();
    let before = fs::read(state_dir(dir.path()).join("state.redb")).unwrap();
    let start = ReplicationStart {
        url: None,
        sequence: 100,
        timestamp: None,
    };
    let bad = limits_from("1,2");
    let error = StateBuilder::create_with(&state_dir(dir.path()), false, start, bad).err();
    assert!(
        error
            .unwrap()
            .to_string()
            .contains("OSMFLOW_STATE_SORT_LIMITS")
    );
    assert_eq!(
        fs::read(state_dir(dir.path()).join("state.redb")).unwrap(),
        before
    );
    let state = State::open(state_dir(dir.path())).unwrap();
    assert_eq!(state.reader().unwrap().ways_in(..).count(), 600);
}

/// A location in whole degrees, as the testkit's nodes have them.
fn degrees(lat: i32, lon: i32) -> Location {
    Location::new(lat * 1_000_000, lon * 1_000_000)
}

/// The tags and metadata of an object the testkit writes at `version`.
fn details(tags: &[(&str, &str)], version: i32) -> Details {
    Details {
        tags: tags
            .iter()
            .map(|&(k, v)| (k.to_owned(), v.to_owned()))
            .collect(),
        meta: Meta {
            version: Some(version),
            timestamp: Some(Timestamp::from_secs(1_700_000_000 + i64::from(version))),
            changeset: Some(100 + i64::from(version)),
            uid: Some(7),
            user: Some("bob".into()),
        },
    }
}

fn node_version(id: i64, lat_lon: (i32, i32), details: Option<Details>) -> NodeVersion {
    NodeVersion {
        id,
        location: Some(degrees(lat_lon.0, lat_lon.1)),
        details,
    }
}

/// A way with the locations of its nodes, given in whole degrees as both coordinates.
fn way_version(
    id: i64,
    nodes: &[i64],
    whole: &[Option<i32>],
    details: Option<Details>,
) -> WayVersion {
    let area = nodes.first() == nodes.last()
        && details.as_ref().is_some_and(|d| d.tags[0].0 == "building");
    WayVersion {
        way: WayRecord {
            id,
            nodes: nodes.to_vec(),
            area,
            details,
        },
        locations: whole.iter().map(|d| d.map(|d| degrees(d, d))).collect(),
    }
}

fn relation(
    id: i64,
    members: &[(MemberType, i64, &str)],
    details: Option<Details>,
) -> RelationRecord {
    RelationRecord {
        id,
        members: members
            .iter()
            .map(|&(kind, id, role)| MemberRecord {
                kind,
                id,
                role: role.to_owned(),
            })
            .collect(),
        area: details
            .as_ref()
            .is_some_and(|d| d.tags[0].1 == "multipolygon"),
        details,
    }
}

fn modified<T>(before: T, after: T) -> Change<T> {
    Modified { before, after }
}

/// What each batch of the diffs `diffs()` makes lists as changes, in one batch.
#[test]
fn a_batch_lists_what_it_created_modified_and_deleted_against_the_import() {
    let dir = TempDir::new().unwrap();
    let (replication, mut log, mut state) = started(dir.path(), true);
    let all = UpdateOpts {
        max_diffs: 3,
        ..UpdateOpts::default()
    };
    state.update(&replication, &mut log, &all).unwrap();
    let [(revision, nodes, ways, relations)] = &log.recorded[..] else {
        panic!("one batch");
    };
    assert_eq!(*revision, 2);
    assert_eq!(
        nodes[..],
        [
            modified(
                node_version(2, (20, 20), Some(details(&[("amenity", "cafe")], 1))),
                node_version(
                    2,
                    (21, 21),
                    Some(details(&[("amenity", "cafe"), ("name", "X")], 2))
                ),
            ),
            Deleted(node_version(6, (60, 60), None)),
            Created(node_version(7, (71, 71), None)),
        ]
    );
    // Way 13 was created and deleted in the batch, so it is in neither state; way 12 lost node 6, which is not stored
    // after the batch
    assert_eq!(
        ways[..],
        [
            modified(
                way_version(
                    10,
                    &[1, 2, 3],
                    &[Some(10), Some(20), Some(30)],
                    Some(details(&[("highway", "residential")], 1))
                ),
                way_version(
                    10,
                    &[1, 3],
                    &[Some(10), Some(30)],
                    Some(details(&[("highway", "residential")], 2))
                ),
            ),
            modified(
                way_version(
                    12,
                    &[5, 6],
                    &[Some(50), Some(60)],
                    Some(details(&[("highway", "path")], 1))
                ),
                way_version(
                    12,
                    &[5, 6, 7],
                    &[Some(50), None, Some(71)],
                    Some(details(&[("highway", "path")], 2))
                ),
            ),
        ]
    );
    // Relation 20 only moved: its node 6 is deleted
    let moved = relation(
        20,
        &[(Way, 10, "outer"), (Node, 6, "")],
        Some(details(&[("type", "multipolygon")], 1)),
    );
    assert_eq!(
        relations[..],
        [
            modified(moved.clone(), moved),
            modified(
                relation(
                    21,
                    &[(Way, 11, ""), (Node, 2, "stop")],
                    Some(details(&[("type", "route")], 1))
                ),
                relation(
                    21,
                    &[(Way, 11, ""), (Way, 12, "x")],
                    Some(details(&[("type", "route"), ("name", "r")], 2))
                ),
            ),
        ]
    );
}

/// The nine diffs of revisions 2 to 7 of the batches test.
fn batch_diffs() -> [Vec<(Do, Obj)>; 9] {
    [
        // Revision 2: created. Node 30 is not in the state, so it is created though the diff modifies it, and node 31
        // is deleted without having been there; way 14 has node 40, which is not stored
        vec![
            (Do::Create, node(8, 80, 80).tag("shop", "bakery")),
            (Do::Modify, node(30, 30, 30).ver(2)),
            (Do::Delete, node(31, 31, 31).ver(2)),
            (Do::Create, way(14, &[1, 2, 40]).tag("highway", "path")),
            (Do::Create, rel(23, &[(Way, 14, "")]).tag("type", "route")),
        ],
        // Revision 3: deleted
        vec![
            (Do::Delete, node(8, 80, 80).ver(2)),
            (Do::Delete, way(14, &[]).ver(2)),
            (Do::Delete, rel(23, &[]).ver(2)),
        ],
        // Revision 4: created and deleted in one batch
        vec![
            (Do::Create, way(15, &[1, 3])),
            (Do::Create, node(9, 90, 90)),
        ],
        vec![
            (Do::Delete, way(15, &[]).ver(2)),
            (Do::Delete, node(9, 90, 90).ver(2)),
        ],
        // Revision 5: deleted and created again in one batch; way 11 and relation 21 only move with node 4
        vec![
            (Do::Delete, way(12, &[]).ver(2)),
            (Do::Delete, node(4, 40, 40).ver(2)),
        ],
        vec![
            (Do::Create, way(12, &[5, 6]).tag("highway", "foot").ver(3)),
            (Do::Create, node(4, 44, 44).ver(3)),
        ],
        // Revision 6: one way in two diffs
        vec![(
            Do::Modify,
            way(10, &[1, 2])
                .tag("highway", "residential")
                .tag("lit", "yes")
                .ver(2),
        )],
        vec![(
            Do::Modify,
            way(10, &[1, 3]).tag("highway", "residential").ver(3),
        )],
        // Revision 7: a version that goes backwards
        vec![(
            Do::Modify,
            way(10, &[1, 3]).tag("highway", "residential").ver(2),
        )],
    ]
}

#[test]
fn changes_are_created_deleted_moved_and_merged_across_the_diffs_of_a_batch() {
    let dir = TempDir::new().unwrap();
    import(dir.path(), &old(), true);
    let diffs = batch_diffs();
    let replication = stream(
        &dir.path().join("diffs"),
        101,
        &diffs.each_ref().map(Vec::as_slice),
    );
    let mut state = State::open(state_dir(dir.path())).unwrap();
    let mut log = Log::default();
    for (max_diffs, until) in [(1, 102), (2, 106), (2, 108), (1, 109)] {
        let opts = UpdateOpts {
            max_diffs,
            until: Some(until),
            ..UpdateOpts::default()
        };
        state.update(&replication, &mut log, &opts).unwrap();
    }
    assert_eq!(
        log.recorded.iter().map(|r| r.0).collect::<Vec<_>>(),
        [2, 3, 4, 5, 6, 7]
    );
    let recorded = &log.recorded;
    assert_created_and_deleted(recorded);
    assert_moved_nodes(recorded);
    assert_merged_ways(recorded);
}

/// Revisions 2 to 4: created, deleted, and created and deleted in one batch.
fn assert_created_and_deleted(recorded: &[Recorded]) {
    let bakery = node_version(8, (80, 80), Some(details(&[("shop", "bakery")], 1)));
    let path = way_version(
        14,
        &[1, 2, 40],
        &[Some(10), Some(20), None],
        Some(details(&[("highway", "path")], 1)),
    );
    let route = relation(23, &[(Way, 14, "")], Some(details(&[("type", "route")], 1)));
    assert_eq!(
        recorded[0].1[..],
        [
            Created(bakery.clone()),
            Created(node_version(30, (30, 30), None))
        ]
    );
    assert_eq!(recorded[0].2[..], [Created(path.clone())]);
    assert_eq!(recorded[0].3[..], [Created(route.clone())]);
    assert_eq!(recorded[1].1[..], [Deleted(bakery)]);
    assert_eq!(recorded[1].2[..], [Deleted(path)]);
    assert_eq!(recorded[1].3[..], [Deleted(route)]);

    assert_eq!(
        (&recorded[2].1, &recorded[2].2, &recorded[2].3),
        (&vec![], &vec![], &vec![])
    );
}

/// Revision 5: node 4 deleted and created again moves what has it.
fn assert_moved_nodes(recorded: &[Recorded]) {
    let building = Some(details(&[("building", "yes")], 1));
    assert_eq!(
        recorded[3].1[..],
        [modified(
            node_version(4, (40, 40), None),
            node_version(4, (44, 44), None)
        )]
    );
    let way_11 =
        |degrees: [Option<i32>; 4]| way_version(11, &[3, 4, 5, 3], &degrees, building.clone());
    assert_eq!(
        recorded[3].2[..],
        [
            modified(
                way_11([Some(30), Some(40), Some(50), Some(30)]),
                way_11([Some(30), Some(44), Some(50), Some(30)])
            ),
            modified(
                way_version(
                    12,
                    &[5, 6],
                    &[Some(50), Some(60)],
                    Some(details(&[("highway", "path")], 1))
                ),
                way_version(
                    12,
                    &[5, 6],
                    &[Some(50), Some(60)],
                    Some(details(&[("highway", "foot")], 3))
                ),
            ),
        ]
    );
    let stop = relation(
        21,
        &[(Way, 11, ""), (Node, 2, "stop")],
        Some(details(&[("type", "route")], 1)),
    );
    assert_eq!(recorded[3].3[..], [modified(stop.clone(), stop)]);
}

/// Revisions 6 and 7: a way in two diffs, and a version that goes backwards.
fn assert_merged_ways(recorded: &[Recorded]) {
    // Way 10 has the same two diffs' last version as after, and the committed one as before; its relation 20 moved
    let way_10 = |nodes: &[i64], tags: &[(&str, &str)], version| {
        let degrees: Vec<_> = nodes
            .iter()
            .map(|&n| Some(i32::try_from(n).unwrap() * 10))
            .collect();
        way_version(10, nodes, &degrees, Some(details(tags, version)))
    };
    let residential = [("highway", "residential")];
    assert_eq!(
        recorded[4].2[..],
        [modified(
            way_10(&[1, 2, 3], &residential, 1),
            way_10(&[1, 3], &residential, 3)
        )]
    );
    // The version goes back from 3 to 2, as stored
    assert_eq!(
        recorded[5].2[..],
        [modified(
            way_10(&[1, 3], &residential, 3),
            way_10(&[1, 3], &residential, 2)
        )]
    );
    let outer = relation(
        20,
        &[(Way, 10, "outer"), (Node, 6, "")],
        Some(details(&[("type", "multipolygon")], 1)),
    );
    for batch in &recorded[4..] {
        assert_eq!(batch.3[..], [modified(outer.clone(), outer.clone())]);
        assert_eq!(batch.1[..], []);
    }
}

/// A batch's node, way and relation changes, without its revision.
type Lists<'a> = (
    &'a [Change<NodeVersion>],
    &'a [Change<WayVersion>],
    &'a [Change<RelationRecord>],
);

/// The changes of each batch, without its revision.
fn lists(log: &Log) -> Vec<Lists<'_>> {
    log.recorded
        .iter()
        .map(|r| (&r.1[..], &r.2[..], &r.3[..]))
        .collect()
}

#[test]
fn batches_after_a_discarded_one_see_the_committed_state_as_before() {
    let (expected_dir, dir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let (replication, mut expected, mut state) = started(expected_dir.path(), true);
    state
        .update(&replication, &mut expected, &one_by_one(103))
        .unwrap();

    // The batch of all three diffs fails, and the diffs are batched again one by one
    let (replication, mut log, mut state) = failed_large_batch(dir.path());
    assert_eq!(log.recorded.len(), 1);
    state
        .update(&replication, &mut log, &one_by_one(103))
        .unwrap();
    assert_eq!(
        log.recorded.iter().map(|r| r.0).collect::<Vec<_>>(),
        [2, 3, 4, 5]
    );
    assert_eq!(lists(&log)[1..], lists(&expected));
    // Node 2 moved in the first batch: the third batch's way 10 has it there before, and the second batch's node 6
    // was where the committed state had it, though the discarded batch deleted it
    let way = log.recorded[3].2[0].before().unwrap();
    assert_eq!(
        way.locations,
        [
            Some(degrees(10, 10)),
            Some(degrees(21, 21)),
            Some(degrees(30, 30))
        ]
    );
    assert_eq!(
        log.recorded[2].1[..],
        [Deleted(node_version(6, (60, 60), None))]
    );
}

#[test]
fn a_batch_sent_again_has_the_same_changes() {
    let dir = TempDir::new().unwrap();
    let (replication, mut log, mut state) = started(dir.path(), true);
    log.fail = Some(2);
    state
        .update(&replication, &mut log, &one_by_one(102))
        .unwrap_err();
    state
        .update(&replication, &mut log, &one_by_one(102))
        .unwrap();
    assert_eq!(log.tried[..2], [(2, 101..=101), (2, 101..=101)]);
    assert_eq!(lists(&log)[0], lists(&log)[1]);
    assert_eq!(log.recorded[0].1.len(), 2);
}

/// Whole-degree coordinates of the testkit's nodes as the line has them: longitude first.
fn xy(lat: i32, lon: i32) -> Coord<f64> {
    Coord {
        x: degrees(lat, lon).lon_degrees(),
        y: degrees(lat, lon).lat_degrees(),
    }
}

#[test]
fn line_strings_are_the_nodes_locations_or_a_ways_failure() {
    let dir = TempDir::new().unwrap();
    let objects = [node(1, 10, 20), node(2, 30, 40), node(3, 50, 60)];
    import(dir.path(), &objects, true);
    let state = State::open(state_dir(dir.path())).unwrap();
    let reader = state.reader().unwrap();
    let mut nodes = reader.node_reader();
    let line = nodes.line_string(&[3, 1, 2, 1]).unwrap().unwrap();
    assert_eq!(
        line.0,
        [xy(50, 60), xy(10, 20), xy(30, 40), xy(10, 20)],
        "in the order given"
    );
    assert_eq!(line.0[0], Coord { x: 6.0, y: 5.0 });
    assert_eq!(
        nodes.line_string(&[1, 99, 2, 98]).unwrap(),
        Err(GeometryError::MissingNode(99))
    );
    assert_eq!(
        nodes.line_string(&[1, -5]).unwrap(),
        Err(GeometryError::MissingNode(-5))
    );
    assert_eq!(
        nodes.line_string(&[1]).unwrap(),
        Err(GeometryError::TooFewNodes)
    );
    assert_eq!(
        nodes.line_string(&[]).unwrap(),
        Err(GeometryError::TooFewNodes)
    );
}

#[test]
fn a_damaged_page_wins_over_a_missing_node_in_a_line_string() {
    let dir = TempDir::new().unwrap();
    let (objects, _) = short_way();
    import(dir.path(), &objects, true);
    damage_nodes(&state_dir(dir.path()).join("nodes.cache"));
    let state = State::open(state_dir(dir.path())).unwrap();
    let reader = state.reader().unwrap();
    let err = reader.node_reader().line_string(&[1, 99]).unwrap_err();
    assert!(matches!(err, StateStoreError::Nodes(_)), "{err}");
}

#[test]
fn a_line_string_over_a_damaged_page_is_a_state_error() {
    let dir = TempDir::new().unwrap();
    let (objects, _) = short_way();
    import(dir.path(), &objects, true);
    damage_nodes(&state_dir(dir.path()).join("nodes.cache"));
    let state = State::open(state_dir(dir.path())).unwrap();
    let reader = state.reader().unwrap();
    let err = reader.node_reader().line_string(&[1, 2]).unwrap_err();
    assert!(
        matches!(&err, StateStoreError::Nodes(e) if e.to_string().contains("page 1")),
        "{err}"
    );
}

/// A sink that reads the line of way 11, which has nodes 3, 4, 5 and 3, as the state was before each batch and as it
/// is after.
#[derive(Default)]
struct Lines {
    applied: Option<Applied>,
    /// The batch's revision, and the line before and after.
    lines: Vec<(u64, LineString<f64>, LineString<f64>)>,
}

impl Sink for Lines {
    type Error = StateStoreError;

    fn applied(&mut self) -> Result<Option<Applied>, StateStoreError> {
        Ok(self.applied)
    }

    fn apply(&mut self, batch: &Batch<'_>) -> Result<(), StateStoreError> {
        let line = |reader: &Reader<'_>| {
            reader
                .node_reader()
                .line_string(&[3, 4, 5, 3])
                .map(Result::unwrap)
        };
        self.lines
            .push((batch.revision, line(batch.before)?, line(batch.reader)?));
        self.applied = Some(Applied {
            id: batch.id,
            revision: batch.revision,
            sequence: *batch.sequences.end(),
        });
        Ok(())
    }
}

#[test]
fn a_line_string_in_a_batch_has_the_locations_of_the_reader_it_is_made_on() {
    let dir = TempDir::new().unwrap();
    import(dir.path(), &old(), true);
    let diffs = batch_diffs();
    let replication = stream(
        &dir.path().join("diffs"),
        101,
        &diffs.each_ref().map(Vec::as_slice),
    );
    let mut state = State::open(state_dir(dir.path())).unwrap();
    let mut sink = Lines::default();
    for (max_diffs, until) in [(1, 102), (2, 106), (2, 108), (1, 109)] {
        let opts = UpdateOpts {
            max_diffs,
            until: Some(until),
            ..UpdateOpts::default()
        };
        state.update(&replication, &mut sink, &opts).unwrap();
    }
    // Node 4 moves from 40 to 44 degrees in revision 5, which is diffs 5 and 6 as one batch: delete and create
    let moved: Vec<_> = sink
        .lines
        .iter()
        .filter(|(_, before, after)| before != after)
        .collect();
    assert!(!moved.is_empty(), "no batch moved node 4");
    for (revision, before, after) in moved {
        assert_eq!(before.0[1], xy(40, 40), "revision {revision}");
        assert_eq!(after.0[1], xy(44, 44), "revision {revision}");
        assert_eq!((before.0[0], before.0[2]), (xy(30, 30), xy(50, 50)));
    }
}

/// Ways in several blocks with and without `highway` tags and details, and one with no tags.
fn tagged_ways() -> Vec<Obj> {
    let mut objects = vec![node(1, 1, 1), node(2, 2, 2)];
    for (n, id) in SPREAD.into_iter().enumerate() {
        let way = way(id, &[1, 2]);
        objects.push(match n % 3 {
            0 => way.tag("highway", "path").tag("name", "a"),
            1 => way.tag("name", "b").tag("highway", "foot"),
            _ => way.tag("building", "yes"),
        });
    }
    objects.push(way(20_000_000, &[1, 2]));
    objects
}

#[test]
fn filtered_way_reads_equal_unfiltered_reads_and_a_filter() {
    let dir = TempDir::new().unwrap();
    import(dir.path(), &tagged_ways(), true);
    let state = State::open(state_dir(dir.path())).unwrap();
    let r = state.reader().unwrap();
    let highway = |tags: RecordTags<'_>| tags.get("highway").is_some();
    let ranges = [
        (i64::MIN, i64::MAX),
        (0, 300),
        (256, 511),
        (255, 256),
        (257, 257),
        (512, 69_999),
        (70_001, 9_000_000),
        (300, 400),
        (-5, 2),
        (5, 4),
    ];
    for (lo, hi) in ranges {
        let expected: Vec<_> = r
            .ways_in(lo..=hi)
            .map(Result::unwrap)
            .filter(|w| {
                w.details
                    .as_ref()
                    .is_some_and(|d| d.tags.iter().any(|(k, _)| k == "highway"))
            })
            .collect();
        assert_eq!(
            r.ways_in_where(lo..=hi, highway)
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            expected,
            "sequential {lo}..={hi}"
        );
        assert_eq!(
            r.par_ways_in_where(lo..=hi, highway)
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
            expected,
            "parallel {lo}..={hi}"
        );
    }
    let all: Vec<i64> = r.ways_in(..).map(|w| w.unwrap().id).collect();
    assert_eq!(all.len(), SPREAD.len() + 1);
    let roads = r.ways_in_where(.., highway).count();
    assert_eq!(roads, 8, "counts, so that equal empty reads do not pass");
    let found = r.ways_where(&all, highway).unwrap();
    assert_eq!(found.len(), roads);
    assert_eq!(
        found,
        r.ways_in_where(.., highway)
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    );
    assert_eq!(r.ways_where(&[], |_| true).unwrap(), []);
    assert_eq!(r.ways_where(&all, |_| true).unwrap(), r.ways(&all).unwrap());
    assert_eq!(r.ways_where(&all, |_| false).unwrap(), []);
}

#[test]
fn tags_are_borrowed_in_order_and_empty_without_tags() {
    let dir = TempDir::new().unwrap();
    import(dir.path(), &tagged_ways(), true);
    let state = State::open(state_dir(dir.path())).unwrap();
    let r = state.reader().unwrap();
    let seen: Vec<_> = r
        .ways_in_where(1..=1, |tags| {
            assert_eq!(tags.get("highway"), Some("path"));
            assert_eq!(tags.get("highways"), None);
            assert_eq!(
                tags.clone().collect::<Vec<_>>(),
                [("highway", "path"), ("name", "a")]
            );
            true
        })
        .collect();
    assert_eq!(seen.len(), 1);

    let without = TempDir::new().unwrap();
    import(without.path(), &tagged_ways(), false);
    let state = State::open(state_dir(without.path())).unwrap();
    let r = state.reader().unwrap();
    assert!(!r.tags());
    let all = r.ways_in(..).collect::<Result<Vec<_>, _>>().unwrap();
    let kept = |keep: fn(RecordTags<'_>) -> bool| {
        r.par_ways_in_where(.., keep)
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    assert_eq!(kept(|tags| tags.count() == 0), all, "no tags to see");
    assert_eq!(kept(|tags| tags.get("highway").is_some()), []);
}

#[test]
fn keyed_reads_give_the_wanted_records_once_in_id_order() {
    let dir = TempDir::new().unwrap();
    let mut objects = tagged_ways();
    for id in SPREAD {
        objects.push(node(id + 100_000_000, 3, 3).tag("amenity", "cafe"));
        objects.push(rel(id, &[(Node, 1, "")]).tag("type", "site"));
    }
    import(dir.path(), &objects, true);
    let state = State::open(state_dir(dir.path())).unwrap();
    let r = state.reader().unwrap();
    // Out of order and repeated; 3 and 258 are missing from blocks that exist, 100_000 is in a block that does not
    let asked = [70_001, 256, -1, 3, 2, 258, 256, 100_000, 9_000_000];
    let found = [2, 256, 70_001, 9_000_000];
    let ways = r.ways(&asked).unwrap();
    assert_eq!(ways.iter().map(|w| w.id).collect::<Vec<_>>(), found);
    let scanned: Vec<_> = r
        .ways_in(..)
        .map(Result::unwrap)
        .filter(|w| found.contains(&w.id))
        .collect();
    assert_eq!(ways, scanned);
    let relations = r.relations(&asked).unwrap();
    assert_eq!(relations.iter().map(|r| r.id).collect::<Vec<_>>(), found);
    let nodes = r.tagged_nodes(&asked.map(|id| id + 100_000_000)).unwrap();
    assert_eq!(
        nodes.iter().map(|n| n.id).collect::<Vec<_>>(),
        found.map(|id| id + 100_000_000)
    );
}

/// A sink whose tag predicate reads the reader it filters ways of.
#[derive(Default)]
struct ReadsInPredicate {
    applied: Option<Applied>,
    calls: usize,
    /// Whether the filtered ways were those the predicate accepts, for each reader of each batch.
    right: Vec<bool>,
}

impl Sink for ReadsInPredicate {
    type Error = StateStoreError;

    fn applied(&mut self) -> Result<Option<Applied>, StateStoreError> {
        Ok(self.applied)
    }

    fn apply(&mut self, batch: &Batch<'_>) -> Result<(), StateStoreError> {
        let calls = Cell::new(0);
        let ids: Vec<i64> = (0..1000).collect();
        for reader in [batch.reader, batch.before] {
            let all = reader.ways(&ids)?;
            let kept = reader.ways_where(&ids, |_| {
                calls.set(calls.get() + 1);
                reader.ways(&ids).is_ok_and(|ways| ways == all)
            })?;
            self.right.push(kept == all);
        }
        self.calls += calls.get();
        self.applied = Some(Applied {
            id: batch.id,
            revision: batch.revision,
            sequence: *batch.sequences.end(),
        });
        Ok(())
    }
}

#[test]
fn a_tag_predicate_may_read_the_reader_of_a_batch() {
    let dir = TempDir::new().unwrap();
    import(dir.path(), &old(), true);
    let diffs = batch_diffs();
    let replication = stream(
        &dir.path().join("diffs"),
        101,
        &diffs.each_ref().map(Vec::as_slice),
    );
    let mut state = State::open(state_dir(dir.path())).unwrap();
    let mut sink = ReadsInPredicate::default();
    state
        .update(&replication, &mut sink, &UpdateOpts::default())
        .unwrap();
    assert!(sink.calls > 0, "no way was filtered");
    assert!(sink.right.iter().all(|&right| right));
}

/// Replaces block 5 of `table`, which holds the IDs 1280 to 1535, with `records`.
fn put_block(state_files: &Path, table: &str, records: &[Record]) {
    let block = Records::encode(records);
    let db = Database::open(state_files.join("state.redb")).unwrap();
    let txn = db.begin_write().unwrap();
    txn.open_table(TableDefinition::<u64, &[u8]>::new(table))
        .unwrap()
        .insert(5, block.as_slice())
        .unwrap();
    txn.commit().unwrap();
}

#[test]
fn keyed_reads_give_a_damaged_record_as_an_error() {
    let dir = TempDir::new().unwrap();
    import(dir.path(), &old(), true);
    let state_files = state_dir(dir.path());
    let bad = Record {
        id: 1300,
        payload: vec![],
    };
    for name in ["ways", "relations", "tagged_nodes"] {
        put_block(&state_files, name, slice::from_ref(&bad));
    }
    let state = State::open(&state_files).unwrap();
    let r = state.reader().unwrap();
    for (name, err) in [
        ("ways", r.ways(&[1300]).unwrap_err()),
        ("relations", r.relations(&[1300]).unwrap_err()),
        ("tagged_nodes", r.tagged_nodes(&[1300]).unwrap_err()),
    ] {
        assert!(
            matches!(err, StateStoreError::Damaged(DamageError::Table { table, key: 1300 }) if table == name),
            "{name}: {err}"
        );
    }
}

#[test]
fn of_two_damaged_records_the_first_is_the_error() {
    let dir = TempDir::new().unwrap();
    import(dir.path(), &old(), true);
    let state_files = state_dir(dir.path());
    let bad = |id| Record {
        id,
        payload: vec![2, 0],
    };
    put_block(&state_files, "ways", &[bad(1300), bad(1301)]);
    let state = State::open(&state_files).unwrap();
    let r = state.reader().unwrap();
    let first = |e: StateStoreError| {
        matches!(
            e,
            StateStoreError::Damaged(DamageError::Table { key: 1300, .. })
        )
    };
    for keep in [true, false] {
        let err = r.ways_in_where(.., |_| keep).collect::<Result<Vec<_>, _>>();
        assert!(first(err.unwrap_err()), "scan, keep {keep}");
        let err = r.ways_where(&[1301, 1300], |_| keep);
        assert!(first(err.unwrap_err()), "keyed, keep {keep}");
    }
}

#[test]
fn filtered_way_reads_give_damage_as_errors_whatever_the_filter_says() {
    let dir = TempDir::new().unwrap();
    import(dir.path(), &old(), true);
    let state_files = state_dir(dir.path());
    let meta = Meta {
        version: Some(3),
        user: Some("bob".into()),
        ..Meta::default()
    };
    let tags = [("highway", "path"), ("name", "a")];
    let good = way_payload(false, [1, 2].into_iter(), Some((tags.into_iter(), &meta)));
    let cut = good[..good.len() - 1].to_vec();
    let mut trailing = good.clone();
    trailing.push(0);
    for (case, payload) in [
        ("metadata cut off", cut),
        ("trailing bytes", trailing),
        ("node bytes", vec![2, 1, 0x80, 0, 0]),
        ("no payload", vec![]),
        ("tags flagged, none there", vec![2, 0]),
    ] {
        put_block(&state_files, "ways", &[Record { id: 1300, payload }]);
        let state = State::open(&state_files).unwrap();
        let r = state.reader().unwrap();
        for keep in [true, false] {
            let damaged = |e: &StateStoreError| {
                matches!(
                    e,
                    StateStoreError::Damaged(DamageError::Table {
                        table: "ways",
                        key: 1300
                    })
                )
            };
            let err = r
                .ways_in_where(.., |_| keep)
                .collect::<Result<Vec<_>, _>>()
                .unwrap_err();
            assert!(damaged(&err), "{case}, keep {keep}: {err}");
            let err = r
                .par_ways_in_where(.., |_| keep)
                .collect::<Result<Vec<_>, _>>()
                .unwrap_err();
            assert!(damaged(&err), "{case}, keep {keep}: {err}");
            let err = r.ways_where(&[1300], |_| keep).unwrap_err();
            assert!(damaged(&err), "{case}, keep {keep}: {err}");
        }
    }
}
