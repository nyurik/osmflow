//! The import: a PBF file into the `osm` schema, the node file and the reverse index.

use std::hash::{BuildHasher as _, Hasher as _, RandomState};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Instant, SystemTime};
use std::{fs, io, thread};

use osmflow::nodes::PagedStore;
use osmflow::nodes::prelude::*;
use osmflow::osc::Replication;
use osmflow::{Location, PbfError, PbfReader, Select, Timestamp};
use osmflow_state::sort::Sorter;
use osmflow_state::{ReplicationStart, replication_start};
use postgres::Client;
use tracing::{debug, info};

use crate::copy::Rows;
use crate::db::{self, DbState, SCHEMA_VERSION, Table, Writers};
use crate::files::{ID_KEY, remove_node_file};
use crate::index::{self, ReverseIndex};
use crate::{Mirror, SyncError, TableLayout};

/// The revision of the imported data.
pub(crate) const IMPORT_REV: i32 = 1;

/// How to import.
#[derive(Debug, Clone)]
pub struct ImportOpts {
    /// Drop an existing `osm` schema first; without it, one is an error.
    pub replace: bool,
    /// The URL of the replication stream that continues the file, kept for updates, instead of the one its header
    /// names.
    pub replication_url: Option<String>,
    /// The stream's sequence the file is up to, instead of the one its header gives. Without either, it is found from
    /// the file's timestamp in the stream, as for a planet file.
    pub sequence: Option<u64>,
    /// The database connections rows are copied on, at once.
    pub connections: usize,
    /// The layout of `osm.nodes` and `osm.ways`, from then on; packed by default: see [`TableLayout`].
    pub tables: TableLayout,
}

impl Default for ImportOpts {
    fn default() -> Self {
        Self {
            replace: false,
            replication_url: None,
            sequence: None,
            connections: crate::default_connections(),
            tables: TableLayout::default(),
        }
    }
}

/// What an import loaded.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ImportStats {
    /// Nodes in the node file.
    pub nodes: u64,
    /// Rows of `osm.nodes`: the tagged nodes.
    pub tagged_nodes: u64,
    /// Rows of `osm.ways`.
    pub ways: u64,
    /// Rows of `osm.relations`.
    pub relations: u64,
    /// (node, way) pairs in the reverse index.
    pub pairs: u64,
}

pub(crate) fn import(
    m: &Mirror,
    pbf: &Path,
    replication: Option<&Replication>,
    opts: &ImportOpts,
) -> Result<ImportStats, SyncError> {
    let reader = PbfReader::open(pbf)?;
    let ReplicationStart {
        url,
        sequence,
        timestamp,
    } = replication_start(
        reader.header(),
        opts.replication_url.as_deref(),
        opts.sequence,
        replication,
    )?;
    let sequence = sequence.cast_signed();

    let mut client = db::connect(&m.url)?;
    create_schema(&mut client, opts.replace, opts.tables)?;
    fs::create_dir_all(&m.dir)?;
    remove_node_file(&m.node_path())?;
    index::remove(&m.index_path())?;
    let id = random_id();

    let t = Instant::now();
    let mut store = PagedStore::open(m.node_path())?;
    let mut stats = ImportStats {
        nodes: reader.load_nodes(&mut store)?,
        ..ImportStats::default()
    };
    store.preload()?;
    info!(
        nodes = stats.nodes,
        secs = t.elapsed().as_secs_f32(),
        "loaded the node file"
    );

    let t = Instant::now();
    let pairs = copy_objects(
        &reader,
        &store,
        &m.url,
        opts.connections,
        opts.tables,
        &mut stats,
        &m.dir,
    )?;
    info!(
        tagged_nodes = stats.tagged_nodes,
        ways = stats.ways,
        relations = stats.relations,
        secs = t.elapsed().as_secs_f32(),
        "copied the objects"
    );

    // The files and the database are finished at once: the index on this thread, the tables on connections of
    // their own
    let t = Instant::now();
    let (index, tables) = thread::scope(|s| {
        let tables = s.spawn(|| finish_tables(&m.url, opts.tables));
        let t = Instant::now();
        let index = pairs.finish().map_err(SyncError::from).and_then(|sorted| {
            ReverseIndex::create(
                &m.index_path(),
                id,
                IMPORT_REV.into(),
                sorted.map(|p| p.map_err(SyncError::from)),
            )
        });
        debug!(secs = t.elapsed().as_secs_f32(), "built the reverse index");
        (
            index,
            tables
                .join()
                .unwrap_or_else(|_| Err(SyncError::state("finishing the tables panicked"))),
        )
    });
    stats.pairs = index?.1;
    tables?;
    store.set_metadata(ID_KEY, &id.to_le_bytes())?;
    store.commit(u64::from(IMPORT_REV.cast_unsigned()))?;
    info!(
        pairs = stats.pairs,
        secs = t.elapsed().as_secs_f32(),
        "built the reverse index and the primary keys"
    );

    let position = DbState {
        id,
        rev: IMPORT_REV.into(),
        url,
        sequence,
        timestamp,
        tables: opts.tables,
    };
    record(&mut client, &position, &stats)?;
    Ok(stats)
}

/// Records the import's batch and the database's state, which marks the import done.
fn record(client: &mut Client, at: &DbState, loaded: &ImportStats) -> Result<(), SyncError> {
    let timestamp = at.timestamp.map(Timestamp::as_millis);
    let mut tx = client.transaction()?;
    tx.execute(
        "INSERT INTO osm.batches (rev, first_sequence, last_sequence, timestamp, nodes, ways, relations) \
         VALUES ($1, $2, $2, to_timestamp($3::int8 / 1000.0), $4, $5, $6)",
        &[
            &IMPORT_REV,
            &at.sequence,
            &timestamp,
            &loaded.tagged_nodes.cast_signed(),
            &loaded.ways.cast_signed(),
            &loaded.relations.cast_signed(),
        ],
    )?;
    tx.execute(
        "INSERT INTO osm.state (id, version, rev, url, sequence, timestamp, tables) \
         VALUES ($1, $2, $3, $4, $5, to_timestamp($6::int8 / 1000.0), $7)",
        &[
            &at.id,
            &SCHEMA_VERSION,
            &IMPORT_REV,
            &at.url,
            &at.sequence,
            &timestamp,
            &at.tables.as_ref(),
        ],
    )?;
    tx.commit()?;
    Ok(())
}

/// Creates the `osm` schema, with `layout`'s column types and, when packed, the functions and views, after dropping
/// an existing one if `replace`.
fn create_schema(client: &mut Client, replace: bool, layout: TableLayout) -> Result<(), SyncError> {
    if replace {
        client.batch_execute("DROP SCHEMA IF EXISTS osm CASCADE")?;
    } else if client
        .query_one("SELECT to_regnamespace('osm') IS NOT NULL", &[])?
        .get(0)
    {
        return Err(SyncError::state(
            "the database already has an osm schema: replace it, or update it",
        ));
    }
    // PostGIS first, so the function can name its schema
    client.batch_execute("CREATE EXTENSION IF NOT EXISTS postgis")?;
    let postgis: String = client
        .query_one(
            "SELECT n.nspname FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace \
             WHERE e.extname = 'postgis'",
            &[],
        )?
        .get(0);
    let sql = layout.sql(&postgis);
    let schema = include_str!("schema.sql")
        .replace("{nodes}", Table::Nodes.name(layout))
        .replace("{ways}", Table::Ways.name(layout))
        .replace("{point}", sql.point)
        .replace("{line}", sql.line)
        .replace("{ids}", sql.ids)
        .replace("{views}", &sql.after);
    client.batch_execute(&schema)?;
    Ok(())
}

/// Copies the tagged nodes, the ways and the relations into their tables, and returns the reverse index's pairs, to
/// sort with temporary files in `dir`.
fn copy_objects(
    reader: &PbfReader,
    store: &PagedStore,
    url: &str,
    connections: usize,
    layout: TableLayout,
    stats: &mut ImportStats,
    dir: &Path,
) -> Result<Sorter, SyncError> {
    let writers = Writers::start(url, connections, layout)?;
    let pairs = Sorter::new(dir)?;
    let counts = [const { AtomicU64::new(0) }; 3];
    let read = reader.par_resolve(Select::all(), store, |block, locator| {
        let mut rows = [Rows::new(layout), Rows::new(layout), Rows::default()];
        for n in block.nodes().filter(|n| n.tags().len() > 0) {
            let loc = Location::new(n.decimicro_lat(), n.decimicro_lon());
            rows[0].node(n.id(), n.info().into(), IMPORT_REV, n.tags(), Some(loc));
        }
        let mut block_pairs = Vec::new();
        let mut locs = Vec::new();
        for w in block.ways() {
            locs.clear();
            let complete = w
                .refs()
                .all(|r| locator.location(r).map(|l| locs.push(l)).is_some());
            block_pairs.extend(
                w.refs()
                    .filter_map(|n| Some((u64::try_from(n).ok()?, w.id().cast_unsigned()))),
            );
            let line = complete.then_some(&locs[..]);
            rows[1].way(
                w.id(),
                w.info().into(),
                IMPORT_REV,
                w.tags(),
                w.refs(),
                line,
            );
        }
        for r in block.relations() {
            rows[2].relation(r.id(), r.info().into(), IMPORT_REV, r.tags(), r.members());
        }
        let mut sent = true;
        for ((rows, count), table) in
            rows.into_iter()
                .zip(&counts)
                .zip([Table::Nodes, Table::Ways, Table::Relations])
        {
            count.fetch_add(rows.count, Ordering::Relaxed);
            sent &= writers.send(table, rows);
        }
        pairs.extend(block_pairs).map_err(PbfError::Io)?;
        if sent {
            Ok(())
        } else {
            Err(PbfError::Io(io::Error::other(
                "the database connections stopped",
            )))
        }
    });
    // A failed connection stops the read too, so its error goes first
    writers.finish()?;
    read?;
    [stats.tagged_nodes, stats.ways, stats.relations] = counts.map(AtomicU64::into_inner);
    Ok(pairs)
}

/// Adds the primary keys and analyzes, each table on a connection of its own. Autovacuum, off during the load,
/// vacuums them later.
fn finish_tables(url: &str, layout: TableLayout) -> Result<(), SyncError> {
    thread::scope(|s| {
        let tables = [Table::Nodes, Table::Ways, Table::Relations].map(|t| {
            let t = t.name(layout);
            s.spawn(move || -> Result<(), SyncError> {
                let mut client = db::connect(url)?;
                for sql in [
                    format!("ALTER TABLE {t} ADD PRIMARY KEY (id)"),
                    format!("ANALYZE {t}"),
                    format!("ALTER TABLE {t} RESET (autovacuum_enabled)"),
                ] {
                    let t = Instant::now();
                    client.batch_execute(&sql)?;
                    debug!(secs = t.elapsed().as_secs_f32(), sql, "finished");
                }
                Ok(())
            })
        });
        tables.into_iter().try_for_each(|t| {
            t.join()
                .unwrap_or_else(|_| Err(SyncError::state("finishing a table panicked")))
        })
    })
}

/// A random positive identity for a new database. `RandomState` is keyed from the system's random source, once per
/// thread and then stepped; the time is hashed too, to tell apart imports that start alike.
fn random_id() -> i64 {
    let mut h = RandomState::new().build_hasher();
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    h.write_u128(now.map_or(0, |d| d.as_nanos()));
    (h.finish() >> 1).cast_signed()
}
