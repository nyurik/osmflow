# osmflow-state

[![GitHub repo](https://img.shields.io/badge/github-nyurik/osmflow-8da0cb?logo=github)](https://github.com/nyurik/osmflow)
[![crates.io version](https://img.shields.io/crates/v/osmflow-state)](https://crates.io/crates/osmflow-state)
[![crate usage](https://img.shields.io/crates/d/osmflow-state)](https://crates.io/crates/osmflow-state)
[![docs.rs status](https://img.shields.io/docsrs/osmflow-state)](https://docs.rs/osmflow-state)
[![crates.io license](https://img.shields.io/crates/l/osmflow-state)](https://github.com/nyurik/osmflow/blob/main/LICENSE-APACHE)
[![CI build status](https://github.com/nyurik/osmflow/actions/workflows/ci.yml/badge.svg)](https://github.com/nyurik/osmflow/actions)

A complete current copy of OpenStreetMap's topology in local files, with no database: filled from a PBF file, then
kept current by applying the replication diffs after it. Each batch of diffs goes to a `Sink`, with the objects that
changed, the ways and relations that changed only because their members moved, and a `Reader` of the state as it was
before the batch and one as it is after. A sink keeps something else current from it: a database, a SPARQL store,
derived tables.

```rust,no_run
use std::io;

use osmflow_state::osmflow::osc::Replication;
use osmflow_state::{
    Applied, Batch, ImportOpts, Sink, State, StateBuilder, StateStoreError, UpdateError,
    UpdateOpts,
};

/// Counts the ways a batch changes, directly or through their nodes.
struct CountWays {
    ways: u64,
    done: Option<Applied>,
}

impl Sink for CountWays {
    type Error = io::Error;

    fn applied(&mut self) -> Result<Option<Applied>, io::Error> {
        Ok(self.done)
    }

    fn apply(&mut self, batch: &Batch<'_>) -> Result<(), io::Error> {
        self.ways += (batch.changes.ways().len() + batch.moved_ways.len()) as u64;
        // A sink with a database commits these three with its changes, in one transaction
        self.done = Some(Applied {
            id: batch.id,
            revision: batch.revision,
            sequence: *batch.sequences.end(),
        });
        Ok(())
    }
}

fn import_and_update() -> Result<(), UpdateError<io::Error>> {
    // A Geofabrik extract's header gives its replication stream and sequence
    StateBuilder::import("state", "district-of-columbia.osm.pbf", None, &ImportOpts::default())?;
    let mut state = State::open("state")?;
    // The diffs after the extract's sequence, from the directory a replication server's files were saved in
    let replication = Replication::local("district-of-columbia-updates");
    let mut sink = CountWays { ways: 0, done: None };
    let applied = state.update(&replication, &mut sink, &UpdateOpts::default())?;
    println!("now at sequence {}, {} ways changed", applied.sequence, sink.ways);
    Ok(())
}

fn read() -> Result<(), StateStoreError> {
    let state = State::open("state")?;
    let reader = state.reader()?;
    for way in reader.ways_through(&[1_886_651_627])? {
        println!("node {} is in way {}", way.node, way.way);
    }
    Ok(())
}
```

## What is where

A state is a directory of two files:

| File | Holds |
|---|---|
| `nodes.cache` | every node's location: an [`osmflow::nodes::PagedStore`](https://docs.rs/osmflow/latest/osmflow/nodes/struct.PagedStore.html), about 5 bytes per node. Its stamp is the state's revision |
| `state.redb` | everything else, in [`redb`](https://www.redb.org) tables |

The tables of `state.redb`:

* **`meta`**: the format, a random identity, the revision (1 after the import, higher after each batch), the
  replication stream's URL, sequence and time, whether tags are kept, the journal of a batch in progress, and, after a
  discarded batch, the revision the next batch gets and the one the node file may be at.
* **`node_ways`**: the ways through each node. **`member_relations`**: the relations that have each node, way or
  relation as a member. Both are one pair index, stored in blocks of 256 keys.
* **`ways`**: each way's node IDs and a flag byte whose bit 0 says its tags make it an area, by
  [`AreaRules::default`](https://docs.rs/osmflow/latest/osmflow/struct.AreaRules.html).
  **`relations`**: each relation's members, and the area flag, `type=multipolygon` or `type=boundary`.
* **`tagged_nodes`**: the tags and metadata of nodes that have tags; untagged nodes are only in `nodes.cache`.

IDs are grouped in blocks of 256, with one entry in a table for each block that has objects, so a billion objects are
millions of entries. Without tags (`ImportOpts::tags` off), the ways and relations keep no tags and `tagged_nodes` is
empty; a consumer that needs geometry only is smaller and faster. With them, a way's, a relation's and a tagged node's
tags, version, time, changeset, user ID and user name are kept. Objects with negative IDs, which only editors' files
have, are not kept.

## Updates and crashes

There is no database to referee, so an update orders its writes to recover from a crash at any point. For each batch:

1. the diffs are read and merged, and a journal of the batch (its revision and sequences, and the old locations of the
   nodes it moves) is committed in `state.redb`;
2. the new locations are written to `nodes.cache`, not yet committed;
3. in one `redb` transaction, not yet committed: the records, both pair indexes and the revision;
4. the sink's `apply` runs, reading the uncommitted transaction and the node file through `Batch::reader`, so it sees
   the state as it is after the batch, and the last commit and the journal's old locations through `Batch::before`,
   so it sees the state as it was before; an error from it ends the update, and the transaction is dropped;
5. the transaction is committed;
6. `nodes.cache` is committed, stamped with the revision;
7. a remote stream's cached diffs of the sequences before the batch's last are deleted
   ([`Replication::prune_before`](https://docs.rs/osmflow/latest/osmflow/osc/struct.Replication.html#method.prune_before)),
   which keeps the cache from growing by about 100 MB a day for the planet. The last sequence's state file stays, as
   the next update checks the stream with it. A stream read from a local directory is never pruned: those are the
   user's own files. A remote stream downloads again anything missing, so recovery after a crash needs no cached
   file, and so does a replay of older sequences, whose diffs the server sends again; a failure to prune is a
   warning, not an error.

A remote stream's cache directory holds `stream.url`, the server's base URL (`osmflow::osc::STREAM_FILE`), which
`Replication` writes with the first file it caches. A directory that names another stream, as after an import with
another replication URL, is refused with `OscError::CacheOfOtherStream`, which gives both URLs; a directory with cached
files and no such file is taken as the stream's own and gets the file. A wrong URL, which fails before anything is
cached, leaves no file behind. A local directory is never given one.

`UpdateOpts::until` is not clamped to the stream: a sequence past the latest one the stream has published fails the
batch that reaches it with `OscError::NotPublished` (`UpdateError::State`), after the batches before it were applied
and kept, and the state is not left pending. Without `until`, an update goes to the stream's latest.

The next update begins by finishing what was left. A node file behind `state.redb` (a crash between 5 and 6) takes
the missing locations from the diffs of the last batch, which the stream must still serve. A journal (a crash or an
error before 5) is run again: the old locations go back into the node file, and the batch is applied again, to the
sink too, unless `Sink::applied` says the sink has it. So a sink must accept a batch twice. Until the next `update`
finishes the batch, `State::reader` is an error (`Interrupted`).

A journaled batch the sink does not have, which `Sink::applied` shows by being at the state's revision and sequence,
and that has more diffs than the update's `max_diffs`, is discarded instead: the old locations go back, the journal
is dropped in one commit, and the update goes on from the state's sequence in batches of `max_diffs`. So when a sink
fails a batch because it is too large, as when its server times out, an update with a lower `max_diffs` gets past
it. A crash before the journal is dropped leaves it for the next update to look at again, and a crash after leaves
the state as it was before the batch. A batch that fits `max_diffs` is sent again as it was, and so is any batch to a
sink whose `applied` returns none, which may have it. A sink that does not record the import's revision and sequence
(`StateBuilder::id`, revision 1) returns none until its first batch, so its first batch is never discarded.

Revisions only grow, and each names one batch, with one range of sequences: a batch sent again keeps its revision,
and a discarded batch's revision is given to no other batch. The first batch after a discard skips it, as the
commit that drops the journal records, so a sink's revisions can go from 7 to 9. A sink that keeps something of a
batch it failed by its revision, such as what it wrote of it, can tell from the revision whether a batch is that one
again, and must accept a revision more than one after its own.

`Sink::applied` gives the identity, revision and sequence the sink committed last: a sink stores all three, committed
with the batch's data, from `Batch::id`, `Batch::revision` and the end of `Batch::sequences`. The state asks once per
update that has work or a journal, and refuses a sink that follows another state or is out of step: at the state's
revision and sequence, or, if the sink has the unfinished batch, at the journal's revision and last sequence. The
sequence is checked as well as the revision because copies of a state directory share the identity, and where their
batches end depends on `max_diffs`: two copies can reach one revision at different sequences, and a sink moved from
one to the other would otherwise miss diffs without a word. A sink that returns none is trusted. A node file of
another import, ahead of `state.redb` or behind it by more than the last batch, a journal that is not of the next
batch's revision, or a format this version does not read, is an error that an import again fixes: nothing is rebuilt
from anything else.

`Batch::changes` has every changed object as the diffs give it, negative IDs included; the records, the pair indexes
and the node locations leave those out. `moved_ways` and `moved_relations` are objects that are not in `changes`: a
relation is in `moved_relations` when a member node moved, or a member way changed, was deleted or moved, so a way
whose tags alone changed counts, though its geometry did not.

Only one process opens a state at a time: `redb` and the node file lock their files, and an open state's files are
`FilesError::InUse` to `State::open`, and to `StateBuilder::create` and `import` too, which check before they remove
anything, so an import never replaces the files of a running follow. Inside the process, `Reader` is
`Sync` and every lookup takes `&self`, so threads may share one, a sink's `apply` included. The `redb` reads of the
reader inside `apply` take turns, as `redb` opens a table in a write transaction once; node location lookups do not.
`Reader::ways_in`, `relations_in`, `tagged_nodes_in` and `relations_with` are specified surface for library users, who
read a state that is not being updated: the first three scan an ID range, and the last finds the relations that have
members. `par_ways_in`, `par_relations_in` and `par_tagged_nodes_in` scan a range on the threads of the current rayon
pool, as rayon `ParallelIterator`s that cut the range along the table's blocks and skip empty ID space; collecting
them gives the items in ID order, as the sequential scans do. Per-thread state, such as `Reader::node_reader`, goes in
rayon's `map_init`.

Reads by ID (`ways`, `ways_where`, `relations`, `tagged_nodes`, `ways_through` and `relations_with`) go through the
blocks of 256 IDs one at a time and copy only the records asked for, so the memory they take is that of the result
and of the list of IDs, however far apart the IDs are. To read many on several threads, split the IDs among threads that
share the reader of `State::reader` or `Batch::before`. The threads that share the `Batch::reader` of a sink take turns
for each block, so splitting a lookup there can be slower than one thread.

`Reader::ways_where`, `ways_in_where` and `par_ways_in_where` read only the ways whose tags a predicate accepts. It gets
the record's `RecordTags`, borrowed from the stored bytes, before the way's node list and tag strings are decoded, so a
scan that keeps a few ways skips most of the work. A state that keeps no tags gives the predicate empty tags. A damaged
record is an error whatever the predicate would say: records are checked first, so it sees only well-formed ones.

`LocationReader::line_string` turns a way's node IDs into a `geo_types::LineString` in degrees, as
`Locator::line_string` does for PBF ways: a missing node or fewer than two nodes is the way's `GeometryError`, a damaged
node page the state's error.

`Batch::before` reads the records as the last commit has them, which the batch's transaction does not touch until it
commits, and the node locations the batch changed as the journal keeps them; nothing is read or copied until a sink
uses it. `Batch::node_changes`, `way_changes` and `relation_changes` list the changed objects as `Change::Created`,
`Modified` or `Deleted`, with the object before, after, or both, by joining the two readers' answers for the IDs of
`changes` and, for ways and relations, `moved_ways` and `moved_relations`. An object that several diffs of the batch
touch is listed once, from the committed state to its last version; one created and deleted in the batch is not listed.

```rust,no_run
use osmflow_state::{Applied, Batch, Sink, StateStoreError};

/// Prints each changed way's nodes and their locations before and after a batch.
struct PrintWays;

impl Sink for PrintWays {
    type Error = StateStoreError;

    fn applied(&mut self) -> Result<Option<Applied>, StateStoreError> {
        Ok(None)
    }

    fn apply(&mut self, batch: &Batch<'_>) -> Result<(), StateStoreError> {
        for change in batch.way_changes()? {
            let before = change.before().map(|w| (&w.way.nodes, &w.locations));
            let after = change.after().map(|w| (&w.way.nodes, &w.locations));
            println!("before {before:?}, after {after:?}");
        }
        Ok(())
    }
}
```

### Damaged node pages

A read of `nodes.cache` does not check a page's CRC, so a page that a disk error damaged is found when it is
decoded. A read of one is never a missing node: `Reader::location`, `Reader::locations` and
`LocationReader::locations` return an error, `StateStoreError::Nodes`, that names the page. A sink passes it on from
`apply` with `?`, so the batch is not committed. The state also checks the file before it journals a batch, and after
`apply` returns, which fails a batch whose sink read a damaged page and went on; but what a sink committed itself, by
ignoring that error, is not the state's to undo, and a new process, which knows nothing of the page, sends the batch
again to a sink that says it has it. A sink must not ignore the error.

## Filling a state

`StateBuilder::import` reads a PBF file, which must be sorted by type and ID as published files are. A caller that
makes something else from the same pass over the file, as `osmflow-sync` copies rows into PostgreSQL, uses the
builder's steps: `create`, `load_nodes`, `push` for each block from its own `PbfReader::par_resolve` or `par_unordered`
pass, and `finish`. A builder made and finished without a file is an empty state at a replication position, which
updates fill with the creations of the diffs of a local replication directory, whatever their sequence numbers.

The replication position of an import, from the file's header or found from its timestamp in the stream, is
`replication_start`. `StateBuilder::id` is the identity the state will have, which a sink that follows it stores with
the revision. A lost, damaged or mismatched state is not rebuilt from anything: it is imported again, and so is a sink
that followed it.

A state made by `osmflow state import` is kept current through the library: a program opens it with `State::open` and
runs `update` or `follow` with a sink, which can be as small as the one above. The command imports and shows the state
(`osmflow state status`) but applies no diffs, since nothing is kept current by it but a sink.

### Testing and measuring an import

An import partitions the pairs of ways through nodes, and of relations with members, by the range of keys they are in,
gathers each range in memory, up to 1 MiB, or 1 GiB for all, and then in one temporary file in the state's directory,
12 bytes for each pair; a range is sorted in memory, at most 16 Mi pairs at a time, when the index is written. The
environment variable `OSMFLOW_STATE_SORT_LIMITS=<stage>,<budget>,<part>` replaces those three limits, in bytes and
records, with an optional `K`, `M` or `G` on a number (`64K,16M,100000`): a small file then goes through the temporary
file and the parts a planet does. All three are required, none may be zero, and a part is at least 256 records; anything
else fails the import. It logs a warning when it is in effect, and is meant for tests and measurements only.
`RUST_LOG=info` shows the time of each phase of an import.

## Features

* `signals`: `Stop::on_signals`, which asks an update to stop on Ctrl+C, SIGTERM and SIGHUP.
* `http`: turns on osmflow's `http` feature, so `osmflow_state::osmflow::osc::Replication::http` reads replication
  streams from servers without a dependency on `osmflow` of your own.

## Updating in a loop

`State::follow` applies the diffs one batch at a time and keeps doing it as the stream grows, until the state is up to
date with `FollowOpts::once`, or a `Stop` asks to stop: when its time limit passes, when any thread calls
`Stop::request`, and with the `signals` feature on Ctrl+C, SIGTERM and SIGHUP (`Stop::on_signals`). A stop is looked at
between batches, never in the middle of one. `UpdateStats::stopped` says why either ended early; a time limit that
passes while the state is up to date, waiting for a newer diff, is how a follow ends when all went well.
`State::tags` and `State::pending` say what the state keeps and whether a batch is left to finish.
