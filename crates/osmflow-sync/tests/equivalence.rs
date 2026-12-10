//! An old import plus diffs gives the rows of a new import, a crash between the database's commit and the state's is
//! recovered, and a batch that read a damaged node page is committed by neither. Against the database
//! `OSMFLOW_SYNC_TEST_DB` names, as `sync.rs`; the first two also use a second database next to it, which they make.
//! Without the variable, the tests do nothing.

use std::sync::{Mutex, PoisonError};
use std::{env, fs, io};

use MemberType::{Node, Relation, Way};
use osmflow::MemberType;
use osmflow_state::{Applied, Batch, Sink, State};
use osmflow_sync::{ImportOpts, Mirror, PgSink, SyncError, TableLayout, UpdateOpts};
use osmflow_testkit::{Do, Obj, node, pbf, rel, stream, way};
use postgres::{Client, NoTls, SimpleQueryMessage};

/// The tests share the databases' `osm` schemas, so they run one at a time.
static DB: Mutex<()> = Mutex::new(());

/// The second database's URL: the first's, with another database name, which is created if it is not there.
fn second(url: &str) -> String {
    let (head, query) = url.split_once('?').map_or((url, ""), |(h, q)| (h, q));
    let (base, _) = head.rsplit_once('/').unwrap();
    let mut db = Client::connect(url, NoTls).unwrap();
    // an error is the database being there already
    let _ = db.batch_execute("CREATE DATABASE osmflow_sync_equivalence");
    let query = if query.is_empty() {
        String::new()
    } else {
        format!("?{query}")
    };
    format!("{base}/osmflow_sync_equivalence{query}")
}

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

/// `old()` with `diffs()` applied.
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

/// The rows of the nodes, ways and relations, geometries included, as text.
fn dump(url: &str) -> Vec<String> {
    let mut db = Client::connect(url, NoTls).unwrap();
    let mut out = vec![];
    for q in [
        "select 'N',id,version,ts,changeset,tags::text,ST_AsEWKT(geom) from osm.nodes order by id",
        "select 'W',id,version,ts,nodes::text,tags::text,ST_AsEWKT(geom) from osm.ways order by id",
        "select 'R',id,version,ts,tags::text,member_types::text,member_ids::text,member_roles::text from osm.relations order by id",
    ] {
        for row in db.simple_query(q).unwrap() {
            if let SimpleQueryMessage::Row(row) = row {
                let columns: Vec<_> = (0..row.len())
                    .map(|i| row.get(i).unwrap_or("NULL"))
                    .collect();
                out.push(columns.join("|"));
            }
        }
    }
    out
}

fn revision(url: &str) -> i32 {
    let mut db = Client::connect(url, NoTls).unwrap();
    db.query_one("SELECT rev FROM osm.state", &[])
        .unwrap()
        .get(0)
}

fn updates(max_diffs: u64) -> UpdateOpts {
    UpdateOpts {
        max_diffs,
        ..UpdateOpts::default()
    }
}

#[test]
fn an_old_import_plus_diffs_equals_a_new_import() {
    let Ok(url) = env::var("OSMFLOW_SYNC_TEST_DB") else {
        return;
    };
    let _db = DB.lock().unwrap_or_else(PoisonError::into_inner);
    let url_new = second(&url);
    for tables in [TableLayout::Packed, TableLayout::Plain] {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path();
        fs::write(p.join("old.pbf"), pbf(&old(), None)).unwrap();
        fs::write(p.join("new.pbf"), pbf(&new(), None)).unwrap();
        let opts = ImportOpts {
            replace: true,
            sequence: Some(100),
            tables,
            ..ImportOpts::default()
        };
        let mirror = Mirror::new(&url, p.join("a"));
        mirror.import(p.join("old.pbf"), None, &opts).unwrap();
        Mirror::new(&url_new, p.join("b"))
            .import(p.join("new.pbf"), None, &opts)
            .unwrap();
        let replication = stream(
            &p.join("diffs"),
            101,
            &diffs().each_ref().map(Vec::as_slice),
        );
        let expected = dump(&url_new);
        assert!(expected.len() > 5, "{expected:?}");
        for max_diffs in [1, 60] {
            mirror.import(p.join("old.pbf"), None, &opts).unwrap();
            assert_ne!(dump(&url), expected);
            mirror.update(&replication, &updates(max_diffs)).unwrap();
            assert_eq!(
                dump(&url),
                expected,
                "{tables:?}, {max_diffs} diffs a batch"
            );
        }
    }
}

/// A sink that fails once after the database committed a batch, as a lost acknowledgement does.
struct FailAfter {
    inner: PgSink,
    at: u64,
    failed: bool,
}

impl Sink for FailAfter {
    type Error = SyncError;

    fn applied(&mut self) -> Result<Option<Applied>, SyncError> {
        self.inner.applied()
    }

    fn apply(&mut self, batch: &Batch<'_>) -> Result<(), SyncError> {
        self.inner.apply(batch)?;
        if batch.revision == self.at && !self.failed {
            self.failed = true;
            return Err(io::Error::other("the acknowledgement was lost").into());
        }
        Ok(())
    }
}

#[test]
fn a_batch_the_database_committed_and_the_state_did_not_is_recovered() {
    let Ok(url) = env::var("OSMFLOW_SYNC_TEST_DB") else {
        return;
    };
    let _db = DB.lock().unwrap_or_else(PoisonError::into_inner);
    let url_new = second(&url);
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path();
    fs::write(p.join("old.pbf"), pbf(&old(), None)).unwrap();
    fs::write(p.join("new.pbf"), pbf(&new(), None)).unwrap();
    let opts = ImportOpts {
        replace: true,
        sequence: Some(100),
        ..ImportOpts::default()
    };
    let mirror = Mirror::new(&url, p.join("a"));
    mirror.import(p.join("old.pbf"), None, &opts).unwrap();
    Mirror::new(&url_new, p.join("b"))
        .import(p.join("new.pbf"), None, &opts)
        .unwrap();
    let replication = stream(
        &p.join("diffs"),
        101,
        &diffs().each_ref().map(Vec::as_slice),
    );

    // The database commits revision 3, the second diff, and the state does not
    let mut sink = FailAfter {
        inner: mirror.sink().unwrap(),
        at: 3,
        failed: false,
    };
    let mut state = State::open(p.join("a")).unwrap();
    state
        .update(&replication, &mut sink, &updates(1))
        .unwrap_err();
    assert!(state.pending());
    assert_eq!(state.position().unwrap().revision, 2);
    assert_eq!(revision(&url), 3);
    drop(state);

    // A new process finds the database at the batch, does not apply it again, and goes on
    mirror.update(&replication, &updates(1)).unwrap();
    assert_eq!(revision(&url), 4);
    let mut db = Client::connect(&url, NoTls).unwrap();
    let times: i64 = db
        .query_one("SELECT count(*) FROM osm.batches WHERE rev = 3", &[])
        .unwrap()
        .get(0);
    assert_eq!(times, 1);
    let state = State::open(p.join("a")).unwrap();
    assert_eq!(state.position().unwrap().revision, 4);
    assert!(!state.pending());
    assert_eq!(dump(&url), dump(&url_new));
}

#[test]
fn a_batch_that_read_a_damaged_node_page_is_committed_by_neither() {
    let Ok(url) = env::var("OSMFLOW_SYNC_TEST_DB") else {
        return;
    };
    let _db = DB.lock().unwrap_or_else(PoisonError::into_inner);
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path();
    let objects = [
        node(1, 10, 10),
        node(2, 20, 20),
        node(3, 30, 30),
        way(10, &[1, 2]).tag("highway", "path"),
    ];
    fs::write(p.join("o.pbf"), pbf(&objects, None)).unwrap();
    let opts = ImportOpts {
        replace: true,
        sequence: Some(100),
        ..ImportOpts::default()
    };
    let mirror = Mirror::new(&url, p.join("a"));
    mirror.import(p.join("o.pbf"), None, &opts).unwrap();
    let before = dump(&url);
    // The diff changes a way and no node, so only the sink reads the nodes
    let diff = [(
        Do::Modify,
        way(10, &[1, 2, 3]).tag("highway", "path").ver(2),
    )];
    let replication = stream(&p.join("diffs"), 101, &[&diff]);
    let cache = p.join("a/nodes.cache");
    let mut bytes = fs::read(&cache).unwrap();
    let at = 4096 + 24 + 6 + 3;
    bytes[at..at + 22].fill(0xff);
    fs::write(&cache, bytes).unwrap();

    // each update is a new process: the damage is found again, whatever the one before did
    for _ in 0..2 {
        let err = mirror.update(&replication, &updates(1)).unwrap_err();
        assert!(err.to_string().contains("page 1"), "{err}");
        assert_eq!(revision(&url), 1);
        assert_eq!(dump(&url), before);
        assert_eq!(
            State::open(p.join("a"))
                .unwrap()
                .position()
                .unwrap()
                .revision,
            1
        );
    }
}
