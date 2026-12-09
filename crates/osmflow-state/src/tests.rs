//! The state's behavior, on small files described in [`crate::testing`].

use std::collections::BTreeMap;
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::{fs, io};

use MemberType::{Node, Relation, Way};
use osmflow::osc::Replication;
use osmflow::{Location, MemberType};
use tempfile::TempDir;

use crate::testing::{Do, Obj, node, pbf, rel, stream, way};
use crate::{
    Batch, ImportOpts, MemberRelation, NodeWay, Reader, ReplicationStart, Sink, State,
    StateBuilder, StateError, StateOpts, UpdateError, UpdateOpts, WayRecord,
};

fn old() -> Vec<Obj> {
    vec![
        node(1, 10, 10),
        node(2, 20, 20).tag("amenity", "cafe"),
        node(3, 30, 30),
        node(4, 40, 40),
        node(5, 50, 50),
        node(6, 60, 60),
        way(10, &[1, 2, 3]).tag("highway", "residential"),
        way(11, &[3, 4, 5, 3]).tag("building", "yes"),
        way(12, &[5, 6]).tag("highway", "path"),
        rel(20, &[(Way, 10, "outer"), (Node, 6, "")]).tag("type", "multipolygon"),
        rel(21, &[(Way, 11, ""), (Node, 2, "stop")]).tag("type", "route"),
        rel(22, &[(Relation, 20, "")]).tag("type", "boundary"),
    ]
}

/// Three diffs, 101 to 103, that change `old()` into `new()`.
fn diffs() -> [Vec<(Do, Obj)>; 3] {
    [
        vec![
            (
                Do::Modify,
                node(2, 21, 21)
                    .tag("amenity", "cafe")
                    .tag("name", "X")
                    .ver(2),
            ),
            (Do::Create, node(7, 70, 70)),
            (Do::Create, way(13, &[6, 7]).tag("highway", "service")),
            (
                Do::Modify,
                way(12, &[5, 6, 7]).tag("highway", "path").ver(2),
            ),
        ],
        vec![
            (Do::Delete, node(6, 60, 60).ver(2)),
            (Do::Delete, way(13, &[]).ver(2)),
            (
                Do::Modify,
                rel(21, &[(Way, 11, ""), (Way, 12, "x")])
                    .tag("type", "route")
                    .tag("name", "r")
                    .ver(2),
            ),
        ],
        vec![
            (
                Do::Modify,
                way(10, &[1, 3]).tag("highway", "residential").ver(2),
            ),
            (Do::Modify, node(7, 71, 71).ver(2)),
        ],
    ]
}

fn new() -> Vec<Obj> {
    vec![
        node(1, 10, 10),
        node(2, 21, 21)
            .tag("amenity", "cafe")
            .tag("name", "X")
            .ver(2),
        node(3, 30, 30),
        node(4, 40, 40),
        node(5, 50, 50),
        node(7, 71, 71).ver(2),
        way(10, &[1, 3]).tag("highway", "residential").ver(2),
        way(11, &[3, 4, 5, 3]).tag("building", "yes"),
        way(12, &[5, 6, 7]).tag("highway", "path").ver(2),
        rel(20, &[(Way, 10, "outer"), (Node, 6, "")]).tag("type", "multipolygon"),
        rel(21, &[(Way, 11, ""), (Way, 12, "x")])
            .tag("type", "route")
            .tag("name", "r")
            .ver(2),
        rel(22, &[(Relation, 20, "")]).tag("type", "boundary"),
    ]
}

fn opts(tags: bool) -> StateOpts {
    StateOpts {
        tags,
        ..StateOpts::default()
    }
}

/// Imports `objects` into `dir`, as at replication sequence 100.
fn import(dir: &Path, objects: &[Obj], tags: bool) {
    let file = dir.join("in.osm.pbf");
    fs::create_dir_all(dir).unwrap();
    fs::write(&file, pbf(objects, None)).unwrap();
    let import = ImportOpts {
        state: opts(tags),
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
    applied: Option<u64>,
    /// A revision to fail once.
    fail: Option<u64>,
    revisions: Vec<u64>,
    seen: Vec<Seen>,
    ways: BTreeMap<i64, Vec<i64>>,
}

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

    fn applied(&mut self) -> Result<Option<u64>, io::Error> {
        Ok(self.applied)
    }

    fn apply(&mut self, batch: &Batch<'_>) -> Result<(), io::Error> {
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
            locations: batch.reader.locations(&(1..=9).collect::<Vec<_>>()),
            ways: batch.reader.ways(&(10..=13).collect::<Vec<_>>()).unwrap(),
        });
        self.applied = Some(batch.revision);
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
    relations: Vec<crate::RelationRecord>,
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
        locations: r.locations(&ids),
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
    let diffs: [Vec<(Do, Obj)>; 5] = [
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
    ];
    let replication = stream(
        &dir.path().join("diffs"),
        101,
        &diffs.each_ref().map(Vec::as_slice),
    );
    let mut state = State::open(state_dir(dir.path())).unwrap();
    let mut log = Log::default();
    state
        .update(&replication, &mut log, &one_by_one(105))
        .unwrap();
    let got: Vec<_> = log
        .seen
        .iter()
        .map(|s| (&s.moved_ways[..], &s.moved_relations[..]))
        .collect();
    let expected: [(&[i64], &[i64]); 5] = [
        (&[11], &[21]),
        (&[10], &[20, 21]),
        (&[11], &[20, 21]),
        (&[12], &[]),
        (&[], &[21]),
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
    /// The process ends after this step of the batch, for 1 to 5.
    Crash(u8),
    /// The sink fails, and the same state updates again.
    Sink,
}

#[test]
fn a_batch_cut_short_is_finished_by_the_next_update() {
    let expected_dir = TempDir::new().unwrap();
    let (expected, expected_ways) = complete(expected_dir.path(), true);
    for failure in [1, 2, 3, 4, 5]
        .map(Failure::Crash)
        .into_iter()
        .chain([Failure::Sink])
    {
        let dir = TempDir::new().unwrap();
        let (replication, mut log, mut state) = started(dir.path(), true);
        state
            .update(&replication, &mut log, &one_by_one(101))
            .unwrap();
        match failure {
            Failure::Crash(step) => state.crash_after = Some(step),
            Failure::Sink => log.fail = Some(3),
        }
        let err = state
            .update(&replication, &mut log, &one_by_one(103))
            .unwrap_err();
        match (failure, err) {
            (Failure::Crash(step), UpdateError::State(StateError::Injected(at))) => {
                assert_eq!(at, step);
            }
            (Failure::Sink, UpdateError::Sink(_)) => {}
            (_, e) => panic!("{failure:?}: {e}"),
        }
        // The state cannot be read half way
        assert!(
            matches!(state.reader().err(), Some(StateError::Interrupted)),
            "{failure:?}"
        );
        if let Failure::Crash(_) = failure {
            drop(state);
            state = State::open(state_dir(dir.path())).unwrap();
            assert!(
                matches!(state.reader().err(), Some(StateError::Interrupted)),
                "{failure:?}"
            );
        }
        state
            .update(&replication, &mut log, &one_by_one(103))
            .unwrap();
        assert_eq!(dump(&state), expected, "{failure:?}");
        assert_eq!(log.ways, expected_ways, "{failure:?}");
        let mut revisions = log.revisions.clone();
        revisions.dedup();
        assert_eq!(revisions, [2, 3, 4], "{failure:?}");
        let position = state.position().unwrap();
        assert_eq!(
            (position.sequence, position.revision),
            (103, 4),
            "{failure:?}"
        );
    }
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
    StateBuilder::create(dir.path(), opts(true), start)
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
            updated.rows,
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
    assert_eq!(r.location(2), Some(Location::new(21_000_000, 21_000_000)));
    assert_eq!(r.tagged_nodes(&[1, 2]).unwrap().len(), 1);
    assert_eq!(r.relations_with(&[(Way, 5)]).unwrap()[0].relation, 9);
}

#[test]
fn files_that_do_not_fit_are_refused() {
    let dir = TempDir::new().unwrap();
    assert!(matches!(
        State::open(dir.path().join("none")),
        Err(StateError::Missing(_))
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
    assert!(matches!(err, StateError::Mismatch(_)), "{err}");
}
