//! The import: a PBF file into the `osm` schema and the state directory, in one pass.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use std::{io, thread};

use osmflow::osc::Replication;
use osmflow::{Location, PbfError, PbfReader, Select, Timestamp};
use osmflow_state::{StateBuilder, replication_start};
use postgres::Client;
use tracing::{debug, info};

use crate::copy::Rows;
use crate::db::{self, DbState, SCHEMA_VERSION, Table, Writers};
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
    /// Nodes in the state's node file.
    pub nodes: u64,
    /// Rows of `osm.nodes`: the tagged nodes.
    pub tagged_nodes: u64,
    /// Rows of `osm.ways`.
    pub ways: u64,
    /// Rows of `osm.relations`.
    pub relations: u64,
}

pub(crate) fn import(
    m: &Mirror,
    pbf: &Path,
    replication: Option<&Replication>,
    opts: &ImportOpts,
) -> Result<ImportStats, SyncError> {
    let reader = PbfReader::open(pbf)?;
    let start = replication_start(
        reader.header(),
        opts.replication_url.as_deref(),
        opts.sequence,
        replication,
    )?;

    let mut client = db::connect(&m.url)?;
    create_schema(&mut client, opts.replace, opts.tables)?;
    // The database keeps the tags, so the state does not
    let mut builder = StateBuilder::create(&m.dir, false, start.clone())?;

    let t = Instant::now();
    let mut stats = ImportStats {
        nodes: builder.load_nodes(&reader)?,
        ..ImportStats::default()
    };
    info!(
        nodes = stats.nodes,
        secs = t.elapsed().as_secs_f32(),
        "loaded the node file"
    );

    let t = Instant::now();
    copy_objects(
        &reader,
        &builder,
        &m.url,
        opts.connections,
        opts.tables,
        &mut stats,
    )?;
    info!(
        tagged_nodes = stats.tagged_nodes,
        ways = stats.ways,
        relations = stats.relations,
        secs = t.elapsed().as_secs_f32(),
        "copied the objects"
    );

    // The state and the database's tables are finished at once: the state on this thread, the tables on connections
    // of their own
    let t = Instant::now();
    let id = builder.id();
    let (built, tables) = thread::scope(|s| {
        let tables = s.spawn(|| finish_tables(&m.url, opts.tables));
        (
            builder.finish().map_err(SyncError::from),
            tables
                .join()
                .unwrap_or_else(|_| Err(SyncError::schema("finishing the tables panicked"))),
        )
    });
    built?;
    tables?;
    info!(
        secs = t.elapsed().as_secs_f32(),
        "finished the state and the primary keys"
    );

    let position = DbState {
        id,
        rev: IMPORT_REV.into(),
        url: start.url,
        sequence: start.sequence.cast_signed(),
        timestamp: start.timestamp,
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
        return Err(SyncError::schema(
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

/// Copies the tagged nodes, the ways and the relations into their tables, and pushes the same blocks into the state
/// `builder`, which gives the ways' locations.
fn copy_objects(
    reader: &PbfReader,
    builder: &StateBuilder,
    url: &str,
    connections: usize,
    layout: TableLayout,
    stats: &mut ImportStats,
) -> Result<(), SyncError> {
    let writers = Writers::start(url, connections, layout)?;
    let counts = [const { AtomicU64::new(0) }; 3];
    let read = reader.par_resolve(Select::all(), builder.nodes(), |block, locator| {
        let mut rows = [Rows::new(layout), Rows::new(layout), Rows::default()];
        for n in block.nodes().filter(|n| n.tags().len() > 0) {
            let loc = Location::new(n.decimicro_lat(), n.decimicro_lon());
            rows[0].node(n.id(), n.info().into(), IMPORT_REV, n.tags(), Some(loc));
        }
        let mut locs = Vec::new();
        for w in block.ways() {
            locs.clear();
            let complete = w
                .refs()
                .all(|r| locator.location(r).map(|l| locs.push(l)).is_some());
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
        builder.push(&block)?;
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
    Ok(())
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
                .unwrap_or_else(|_| Err(SyncError::schema("finishing a table panicked")))
        })
    })
}
