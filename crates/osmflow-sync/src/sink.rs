//! The sink: each batch of the state written into the database, in one transaction.

use std::time::Instant;

use osmflow::{Location, Timestamp};
use osmflow_state::{Applied, Batch, Edit, LocationReader, Sink};
use postgres::{Client, Transaction};
use tracing::debug;

use crate::copy::Rows;
use crate::db::{self, DbState, Table};
use crate::{SyncError, TableLayout};

/// A database that follows a state: a [`Sink`] that writes each batch the state applies into the `osm` tables, in one
/// transaction that commits before the state does, with the state's identity, revision and sequence in `osm.state`.
/// From [`Mirror::sink`](crate::Mirror::sink).
///
/// [`applied`](Sink::applied) reads that identity, revision and sequence, so a state that finds the database at its
/// own revision and sequence or at its unfinished batch's goes on from there, and one that finds another state's
/// database refuses it.
/// A batch received again is not applied again: the state skips what the database has.
///
/// The connection keeps the temporary tables a batch copies its rows into.
pub struct PgSink {
    client: Client,
    tables: TableLayout,
}

impl PgSink {
    /// Connects to the database at `url` and checks its `osm` schema.
    pub(crate) fn connect(url: &str) -> Result<Self, SyncError> {
        let mut client = db::connect(url)?;
        let tables = DbState::read(&mut client)?.tables;
        create_temp_tables(&mut client, tables)?;
        Ok(Self { client, tables })
    }
}

impl Sink for PgSink {
    type Error = SyncError;

    fn applied(&mut self) -> Result<Option<Applied>, SyncError> {
        let state = DbState::read(&mut self.client)?;
        Ok(Some(Applied {
            id: state.id,
            revision: state.rev.cast_unsigned(),
            sequence: state.sequence.cast_unsigned(),
        }))
    }

    fn apply(&mut self, batch: &Batch<'_>) -> Result<(), SyncError> {
        let t = Instant::now();
        let rev = i32::try_from(batch.revision)
            .map_err(|_| SyncError::RevisionsUsedUp(batch.revision))?;
        // A commit whose acknowledgement is lost still recovers: the database's revision is the state's journal's, so
        // `Sink::applied` says the batch is there and the state does not send it again
        let plan = plan(batch, self.tables, rev)?;
        let planned = t.elapsed();
        write(&mut self.client, batch, &plan, self.tables, rev)?;
        debug!(
            encode_secs = planned.as_secs_f32(),
            db_secs = t.elapsed().saturating_sub(planned).as_secs_f32(),
            "batch steps"
        );
        Ok(())
    }
}

/// Rows to write into a table, and IDs to delete from it.
#[derive(Default)]
struct Writes {
    rows: Rows,
    written: Vec<i64>,
    deleted: Vec<i64>,
}

/// What a batch writes into the database.
#[derive(Default)]
struct Plan {
    nodes: Writes,
    ways: Writes,
    relations: Writes,
    /// The new geometries of the ways whose nodes moved but which did not change themselves.
    geoms: Rows,
    moved_ways: Vec<i64>,
}

/// Encodes the rows of the batch's changes, and the geometries of the ways its moved nodes changed, whose node lists
/// and locations the batch's reader gives. The batch's `moved_relations` need nothing: the schema keeps no
/// geometry of a relation.
fn plan(batch: &Batch<'_>, layout: TableLayout, rev: i32) -> Result<Plan, SyncError> {
    let changes = batch.changes;
    let mut plan = Plan::default();
    plan.nodes.rows = Rows::new(layout);
    plan.ways.rows = Rows::new(layout);
    plan.geoms = Rows::new(layout);
    let mut reader = batch.reader.node_reader();
    let mut locs = Locations::default();
    for (&id, Edit { deleted, object: n }) in changes.nodes() {
        if *deleted || n.tags.is_empty() {
            plan.nodes.deleted.push(id);
        } else {
            plan.nodes.written.push(id);
            plan.nodes
                .rows
                .node(id, (&n.meta).into(), rev, n.tags.iter(), n.location);
        }
    }
    for (&id, Edit { deleted, object: w }) in changes.ways() {
        if *deleted {
            plan.ways.deleted.push(id);
        } else {
            plan.ways.written.push(id);
            let complete = locate(&mut reader, &w.refs, &mut locs)?;
            let line = complete.then_some(&locs.line[..]);
            let nodes = w.refs.iter().copied();
            plan.ways
                .rows
                .way(id, (&w.meta).into(), rev, w.tags.iter(), nodes, line);
        }
    }
    for way in batch.reader.ways(batch.moved_ways)? {
        let complete = locate(&mut reader, &way.nodes, &mut locs)?;
        plan.geoms
            .row(2)
            .i64(way.id)
            .line(complete.then_some(&locs.line[..]));
        plan.moved_ways.push(way.id);
    }
    for (&id, Edit { deleted, object: r }) in changes.relations() {
        if *deleted {
            plan.relations.deleted.push(id);
        } else {
            plan.relations.written.push(id);
            plan.relations
                .rows
                .relation(id, (&r.meta).into(), rev, r.tags.iter(), r.members());
        }
    }
    Ok(plan)
}

/// Writes `plan` into the database in one transaction, with the change log, the batch and the new state.
fn write(
    client: &mut Client,
    batch: &Batch<'_>,
    plan: &Plan,
    layout: TableLayout,
    rev: i32,
) -> Result<(), SyncError> {
    let changes = batch.changes;
    let mut tx = client.transaction()?;
    let mut log = Rows::default();
    for (table, kind, w) in [
        (Table::Nodes, b'n', &plan.nodes),
        (Table::Ways, b'w', &plan.ways),
        (Table::Relations, b'r', &plan.relations),
    ] {
        let gone = if w.deleted.is_empty() {
            Vec::new()
        } else {
            tx.query(
                &format!(
                    "DELETE FROM {} WHERE id = ANY($1) RETURNING id",
                    table.name(layout)
                ),
                &[&w.deleted],
            )?
        };
        for row in &gone {
            log.row(4).i64(row.get(0)).i32(rev).char(kind).char(b'd');
        }
        upsert(&mut tx, table, layout, &w.rows)?;
        for &id in &w.written {
            log.row(4).i64(id).i32(rev).char(kind).char(b'u');
        }
    }
    if plan.geoms.count > 0 {
        db::copy(&mut tx, "osm_geoms", "id, geom", &plan.geoms)?;
        tx.execute(
            &format!(
                "UPDATE {} w SET geom = g.geom, minor = w.minor + 1, rev = $1 FROM osm_geoms g WHERE w.id = g.id",
                Table::Ways.name(layout)
            ),
            &[&rev],
        )?;
        for &id in &plan.moved_ways {
            log.row(4).i64(id).i32(rev).char(b'w').char(b'g');
        }
    }
    if log.count > 0 {
        db::copy(&mut tx, "osm.changes", "id, rev, kind, action", &log)?;
    }
    let (first, last) = batch.sequences.clone().into_inner();
    let (first, last) = (first.cast_signed(), last.cast_signed());
    let timestamp = batch.timestamp.map(Timestamp::as_millis);
    let count = |n: usize| i64::try_from(n).unwrap_or(i64::MAX);
    tx.execute(
        "INSERT INTO osm.batches (rev, first_sequence, last_sequence, timestamp, nodes, ways, relations) \
         VALUES ($1, $2, $3, to_timestamp($4::int8 / 1000.0), $5, $6, $7)",
        &[
            &rev,
            &first,
            &last,
            &timestamp,
            &count(changes.nodes().len()),
            &count(changes.ways().len()),
            &count(changes.relations().len()),
        ],
    )?;
    tx.execute(
        "UPDATE osm.state SET rev = $1, sequence = $2, timestamp = to_timestamp($3::int8 / 1000.0)",
        &[&rev, &last, &timestamp],
    )?;
    tx.commit()?;
    Ok(())
}

/// Creates the session's temporary tables that each batch copies its rows into, emptied at every commit.
fn create_temp_tables(client: &mut Client, layout: TableLayout) -> Result<(), SyncError> {
    let tables = [Table::Nodes, Table::Ways, Table::Relations].map(|t| {
        format!(
            "CREATE TEMP TABLE {} (LIKE {}) ON COMMIT DELETE ROWS;",
            temp_name(t),
            t.name(layout)
        )
    });
    client.batch_execute(&format!(
        "CREATE TEMP TABLE osm_geoms ON COMMIT DELETE ROWS AS SELECT id, geom FROM {} WITH NO DATA; {}",
        Table::Ways.name(layout),
        tables.concat()
    ))?;
    Ok(())
}

/// The temporary table rows of `table` are copied into.
fn temp_name(table: Table) -> String {
    <&str>::from(table).replace('.', "_")
}

/// Writes `rows` of `table` over the rows with their IDs, or as new rows: copied into its temporary table, then
/// merged.
fn upsert(
    tx: &mut Transaction<'_>,
    table: Table,
    layout: TableLayout,
    rows: &Rows,
) -> Result<(), SyncError> {
    if rows.count == 0 {
        return Ok(());
    }
    let (list, tmp) = (table.columns(), temp_name(table));
    // Every column but `id`, set to the new row's
    let rest = list.strip_prefix("id, ").unwrap_or(list);
    let new = rest.replace(", ", ", EXCLUDED.");
    db::copy(tx, &tmp, list, rows)?;
    tx.execute(&format!("INSERT INTO {} ({list}) SELECT {list} FROM {tmp} ON CONFLICT (id) DO UPDATE SET ({rest}) = ROW(EXCLUDED.{new})", table.name(layout)), &[])?;
    Ok(())
}

/// The locations a way's nodes have, and the buffers they are read into.
#[derive(Default)]
struct Locations {
    found: Vec<Option<Location>>,
    line: Vec<Location>,
}

/// Puts the locations of `refs` in `locs.line`; false if one is missing. A damaged node file is an error, never a
/// missing node: a batch that read it is not committed.
fn locate(
    reader: &mut LocationReader<'_>,
    refs: &[i64],
    locs: &mut Locations,
) -> Result<bool, SyncError> {
    reader.locations(refs, &mut locs.found)?;
    locs.line.clear();
    locs.line.extend(locs.found.iter().flatten());
    Ok(locs.line.len() == refs.len())
}
