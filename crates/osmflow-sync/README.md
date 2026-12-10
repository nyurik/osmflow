# osmflow-sync

[![GitHub repo](https://img.shields.io/badge/github-nyurik/osmflow-8da0cb?logo=github)](https://github.com/nyurik/osmflow)
[![crates.io version](https://img.shields.io/crates/v/osmflow-sync)](https://crates.io/crates/osmflow-sync)
[![crate usage](https://img.shields.io/crates/d/osmflow-sync)](https://crates.io/crates/osmflow-sync)
[![docs.rs status](https://img.shields.io/docsrs/osmflow-sync)](https://docs.rs/osmflow-sync)
[![crates.io license](https://img.shields.io/crates/l/osmflow-sync)](https://github.com/nyurik/osmflow/blob/main/LICENSE-APACHE)
[![CI build status](https://github.com/nyurik/osmflow/actions/workflows/ci.yml/badge.svg)](https://github.com/nyurik/osmflow/actions)
[![Codecov](https://img.shields.io/codecov/c/github/nyurik/osmflow?component=osmflow-sync)](https://app.codecov.io/gh/nyurik/osmflow/components)

Keeps OpenStreetMap data in PostgreSQL with PostGIS: imports a PBF file, a planet or an extract, then applies the
replication diffs after it, so the database follows OpenStreetMap minute by minute, hour by hour or day by day. Every
row says when it last changed, and a log lists every change, so tables made from these can be kept current too.

The `osmflow` command runs it ([`osmflow sync`](https://github.com/nyurik/osmflow/tree/main/crates/osmflow-cli#osmflow-sync)); this crate is the library
behind it, built on [`osmflow`](https://crates.io/crates/osmflow) and on [`osmflow-state`](https://crates.io/crates/osmflow-state),
a copy of OpenStreetMap's topology in local files that applies the diffs and hands each batch to a sink: the database
is that sink ([`PgSink`]).

```rust,no_run
use osmflow::osc::Replication;
use osmflow_sync::{ImportOpts, Mirror, UpdateOpts};

fn import_and_update() -> Result<(), Box<dyn std::error::Error>> {
    let mirror = Mirror::new("postgresql://postgres@localhost/osm", "osm-state");
    // A Geofabrik extract's header gives its replication stream and sequence
    mirror.import("district-of-columbia.osm.pbf", None, &ImportOpts::default())?;
    // The diffs after the extract's sequence, from the directory a replication server's files were saved in
    let replication = Replication::local("district-of-columbia-updates");
    let applied = mirror.update(&replication, &UpdateOpts::default())?;
    println!("now at sequence {}", applied.sequence);
    Ok(())
}
```

## What is where

| What | Where | Holds |
|---|---|---|
| `osm.nodes` | the database | tagged nodes: `id, changeset, ts, version, rev, tags jsonb, geom` (a point); a view over `osm.nodes_packed` when packed |
| `osm.ways` | the database | every way: the same, with `minor`, `nodes int8[]` and `geom` (a line string with a point per node); a view over `osm.ways_packed` when packed, whose `nodes` is a `bytea` |
| `osm.relations` | the database | every relation: the same, with `member_types`, `member_ids` and `member_roles` |
| `osm.changes` | the database | each row change after the import: `id, rev, kind, action` |
| `osm.batches`, `osm.state` | the database | each revision's sequences, and where the database is in its stream |
| `nodes.cache`, `state.redb` | the state directory | the [`osmflow-state`](https://crates.io/crates/osmflow-state) files: every node's location, about 5 bytes per node, and each way's node list with the ways through each node, in a [`redb`](https://www.redb.org) file. The state keeps no tags: the database has them |

* **A revision** (`rev`) numbers each transaction: 1 is the import, and each update batch's is higher than the one
  before, one more unless the state discarded a batch the database refused (below), whose revision no batch gets. A
  row's `rev` is the revision that last wrote it, so `WHERE rev > $last` finds what changed since, and `osm.changes`
  adds the deletions.
* **A way's `minor`** counts the batches that changed its geometry since its version: OSM gives a way a new version
  when its tags or node list change, not when one of its nodes moves. A moved node rewrites the geometry of every way
  through it, adds 1 to their `minor`, and logs them with action `g`. A new version of the way sets `minor` back to 0.
* **The ways through a node** come from the state's reader, `State::reader` and `Reader::ways_through`, the lookup an
  update makes itself. A way's `nodes` column also lists its nodes, as the state has them.
* **`rev`, `minor` and `osm.changes` depend on the batches:** a way whose nodes move in two diffs has `minor` 2 if the
  diffs were applied in two batches, and 1 if in one, and the log lists each object once per batch. Two databases
  kept from one stream have the same rows otherwise.
* **Rows are stored packed or plain,** as [`ImportOpts::tables`] says, for good. Either way, SQL reads `osm.nodes` and
  `osm.ways` with `geom` as a PostGIS geometry and `nodes` as an `int8[]`. Packed, the default, makes the tables
  `osm.nodes_packed` and `osm.ways_packed`, and `osm.nodes` and `osm.ways` are views that decode them with `osm.geom`
  and `osm.node_ids`. `geom` is TWKB with OSM's 7 decimal digits in a `bytea`, which PostGIS reads back exactly as the
  locations were; a way's `nodes` is a `bytea` of its IDs, each as the step from the one before, zigzag-encoded and
  written as an LEB128 varint. In the District of Columbia the geometries take 11.5 MB against 48.3 MB of WKB and the
  ways' node lists 6.0 MB against 25.9 MB as `int8[]` (New York City: 17.6 MB against 86.7 MB), imported with
  `osmflow sync import` and summed with `pg_column_size`, on PostgreSQL 18 in Docker on a laptop. `osm.node_ids` decodes
  about 1.3 µs per node (all ways of New York City: 9.1 s
  against 0.28 s reading `int8[]`), so bulk readers should read `osm.ways_packed` and decode the bytes with [`NodeIds`].
  Postgres inlines `osm.geom`, so `CREATE INDEX ON osm.ways_packed USING gist (osm.geom(geom))` serves queries on the
  view. Plain, `osm.nodes` and `osm.ways` are the tables, with PostGIS's `geometry`, which needs no decoding and an
  `int8[]`, and the index is `osm.ways USING gist (geom)`.
* **Geometry** is NULL for a way with fewer than two nodes, or with a node the data does not have, as at the edge of
  an extract.
* **Untagged nodes** are only in the state's node file. Their locations are in the ways' geometries.
* **Metadata** (`version`, `changeset`, `ts`) is NULL where the data leaves it out: Geofabrik's public files have no
  changesets. User names and IDs are not kept.

## The import's sequence

The database's place in its stream is the sequence of the last diff the file has. A Geofabrik extract's header gives
it. A planet file's header gives only its timestamp, the newest change in it, so the import reads the stream's state
files to find the last diff before the changes the file may not have: a change can show in a diff up to 6 minutes
after it is made, so the diffs from then on are applied, and the first of them may repeat changes the file has, which
changes nothing. A sequence given in [`ImportOpts`] is checked against the header's, on the stream the header names,
or else against the file's time: one after it is an error, as its diffs would be skipped. An earlier one is a
warning: its diffs repeat changes the file has, so until they are applied the database has older versions of those
objects, and the nodes they move add to their ways' `minor`.

## Updates

An update is the state's: it reads the diffs after the state's sequence, from a replication server through a cache
directory or from a directory, after checking that the stream is the state's: its diff at the state's sequence must
have the time the state has for it. It merges up to `max_diffs` of them (60 by default) into one batch: of each object
changed, only its last version. The state applies the batch to its own files, and hands it to the database, which
writes it in one transaction that commits before the state does:

1. the rows of the changed objects are written with `COPY` into temporary tables, merged into the tables with one
   statement each, and the deleted ones are deleted;
2. the ways whose geometry changed only because a node of theirs moved, which the batch lists, get their new geometry
   from the state's node locations, with `minor` and `rev` raised;
3. the change log, the batch, and the state's identity, revision and sequence in `osm.state` are written, and the
   transaction commits.

The ways' old node lists are not read from the database: the state has them. The database keeps no geometry of a
relation, so the relations whose members moved need nothing.

A remote stream's cached diffs of earlier sequences are deleted after each batch, so the cache stays small; a diff
needed again is downloaded again.

## Following the stream, and stopping

[`Mirror::follow`] applies the diffs one batch at a time and keeps doing it as the stream grows: it waits for a newer
diff when the database is up to date, or returns at once with [`FollowOpts::once`]. To do more with each batch, such
as updating tables derived from the database, make the state's [`State::follow`](osmflow_state::State::follow) a sink
of your own that calls [`PgSink`], from [`Mirror::sink`].

A [`Stop`] ends it between batches, never in the middle of one, so the database and the state stay consistent. It
asks when its time limit passes ([`Stop::with_max_runtime`]), when any thread calls [`Stop::request`], and with the
`signals` feature on Ctrl+C, SIGTERM and SIGHUP (`Stop::on_signals`, while the guard it returns lives): the first
signal finishes the batch in progress and stops; a second ends the process at once with exit status 130, rolling the
batch back, and the next update does it again, as after a crash. osmflow prints nothing itself: the
function given to `on_signals` tells the user. [`UpdateOpts::stop`] gives a plain [`update`](Mirror::update) the same
check, and [`UpdateStats::stopped`] says why either ended early.

```rust,no_run
use std::time::Duration;

use osmflow::osc::Replication;
use osmflow_sync::{FollowOpts, Mirror, Stop};

fn follow_for_twenty_minutes() -> Result<(), Box<dyn std::error::Error>> {
    let mirror = Mirror::new("postgresql://postgres@localhost/osm", "osm-state");
    let replication = Replication::local("district-of-columbia-updates");
    let opts = FollowOpts {
        stop: Stop::new().with_max_runtime(Duration::from_secs(20 * 60)),
        ..FollowOpts::default()
    };
    let stats = mirror.follow(&replication, &opts)?;
    match stats.stopped {
        None => println!("up to date at sequence {}", stats.sequence),
        Some(reason) => println!("stopped early at sequence {}: {reason:?}", stats.sequence),
    }
    Ok(())
}
```

## The state and the database after a crash, and when they are lost

The database commits a batch before the state does, in the order the state's update documents. `osm.state` holds the
identity of the state the database follows and the revision and sequence of the last batch applied, committed in the batch's transaction, which [`PgSink`] gives the state
when it asks.

* **A crash between the two commits** leaves the database a batch ahead of the state. The next update sees that the
  database has the batch, and finishes the state's side without writing it again.
* **A batch the database refuses** is rolled back whole; the state keeps its place before it, and the next update
  applies the batch again. If the batch has more diffs than that update's `max_diffs`, the state discards it instead
  and applies its diffs in batches of `max_diffs`, so a batch too large for the database, as one that runs into a
  statement timeout, gets through with a lower `max_diffs`. The first of them skips the discarded batch's revision,
  which leaves a gap in `osm.batches`.
* **A state or a database lost or damaged,** a state of another import than the database's, or either restored from a
  backup so that they no longer fit (the revision of one is not the other's), is an error that says so. Nothing is
  rebuilt from anything else: import the PBF file again, which makes both anew. A database made by an older version of
  this crate, whose `osm.state` has another format, is the same: import again.

## Connections

The database is given as libpq takes it: `postgresql://user:password@host:port/db?param=value`, or
`host=… user=… dbname=…`. Connections use TLS as its `sslmode` parameter asks, with
[rustls](https://crates.io/crates/rustls), as libpq does:

| `sslmode` | TLS | The server's certificate |
|---|---|---|
| `disable` | never | |
| `prefer`, the default | if the server has it | not checked |
| `require` | always | not checked, unless `sslrootcert` is given: then as `verify-ca` |
| `verify-ca` | always | issued by an authority in `sslrootcert`, for any host name |
| `verify-full` | always | issued by an authority in `sslrootcert`, or the system's without it, for the host connected to |

`sslrootcert` is a PEM file of the certificate authorities to trust, such as the bundle a cloud provider publishes for
its managed databases: `postgresql://user@host/osm?sslmode=verify-full&sslrootcert=/etc/ssl/db-ca.pem`. `prefer` and
`require` encrypt the connection, but cannot tell the server from another that answers in its place; `verify-full`
can. `verify-ca` needs `sslrootcert`, as the system's authorities would accept a certificate for any host. libpq's
`allow`, client certificates (`sslcert`, `sslkey`) and its environment variables (`PGSSLMODE` and the others) are not
supported, nor is its `sslrootcert=system`: `verify-full` without `sslrootcert` uses the system's authorities, where
libpq would read `~/.postgresql/root.crt`, which is never read here.

## Performance

* **The import is bound by the database:** the rows are copied on several connections at once, and parsing `jsonb`
  is the largest part of the database's work.
* **Settings that help an import:** a large `maintenance_work_mem` and `max_parallel_maintenance_workers` for the
  primary keys, and a large `max_wal_size`. The import turns autovacuum off on its tables while it loads them.

## Limits

* The import's state sorts the (node, way) pairs of its indexes, 16 bytes each, in runs of 1 GiB sorted on all cores,
  written to temporary files in the state directory and merged, with at most three runs in memory: District of
  Columbia's 2.3 million pairs fit in one run in memory, and the planet's 13 billion would take 13 billion times 16
  bytes, about 210 GB, of disk while they are sorted (computed, not measured).
* Each update is one replication stream, the one the database was imported with; the planet's minute, hour and day
  streams number their diffs each their own way.
