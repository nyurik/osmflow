# osmflow-state

[![GitHub repo](https://img.shields.io/badge/github-nyurik/osmflow-8da0cb?logo=github)](https://github.com/nyurik/osmflow)
[![crates.io version](https://img.shields.io/crates/v/osmflow-state)](https://crates.io/crates/osmflow-state)
[![crate usage](https://img.shields.io/crates/d/osmflow-state)](https://crates.io/crates/osmflow-state)
[![docs.rs status](https://img.shields.io/docsrs/osmflow-state)](https://docs.rs/osmflow-state)
[![crates.io license](https://img.shields.io/crates/l/osmflow-state)](https://github.com/nyurik/osmflow/blob/main/LICENSE-APACHE)
[![CI build status](https://github.com/nyurik/osmflow/actions/workflows/ci.yml/badge.svg)](https://github.com/nyurik/osmflow/actions)

A complete current copy of OpenStreetMap's topology in local files, with no database: filled from a PBF file, then
kept current by applying the replication diffs after it. Each batch of diffs goes to a `Sink`, with the objects that
changed, the ways and relations that changed only because their members moved, and a `Reader` of the state as it is
after the batch. A sink keeps something else current from it: a database, a SPARQL store, derived tables.

```rust,no_run
use std::io;

use osmflow_state::osmflow::osc::Replication;
use osmflow_state::{
    Batch, ImportOpts, Sink, State, StateBuilder, StateError, UpdateError, UpdateOpts,
};

/// Counts the ways a batch changes, directly or through their nodes.
struct CountWays(u64);

impl Sink for CountWays {
    type Error = io::Error;

    fn applied(&mut self) -> Result<Option<u64>, io::Error> {
        Ok(None)
    }

    fn apply(&mut self, batch: &Batch<'_>) -> Result<(), io::Error> {
        self.0 += (batch.changes.ways().len() + batch.moved_ways.len()) as u64;
        Ok(())
    }
}

fn import_and_update() -> Result<(), UpdateError<io::Error>> {
    // A Geofabrik extract's header gives its replication stream and sequence
    StateBuilder::import("state", "district-of-columbia.osm.pbf", None, &ImportOpts::default())?;
    let mut state = State::open("state")?;
    // The diffs after the extract's sequence, from the directory a replication server's files were saved in
    let replication = Replication::local("district-of-columbia-updates");
    let mut sink = CountWays(0);
    let applied = state.update(&replication, &mut sink, &UpdateOpts::default())?;
    println!("now at sequence {}, {} ways changed", applied.sequence, sink.0);
    Ok(())
}

fn read() -> Result<(), StateError> {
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

* **`meta`**: the format, a random identity, the revision (1 after the import, one more per batch), the replication
  stream's URL, sequence and time, whether tags are kept, and the journal of a batch in progress.
* **`node_ways`**: the ways through each node. **`member_relations`**: the relations that have each node, way or
  relation as a member. Both are one [`PairIndex`].
* **`ways`**: each way's node IDs and a flag byte whose bit 0 says its tags make it an area, by the
  [`AreaRules`](https://docs.rs/osmflow/latest/osmflow/struct.AreaRules.html) of the state's options.
  **`relations`**: each relation's members, and the area flag, `type=multipolygon` or `type=boundary`.
* **`tagged_nodes`**: the tags and metadata of nodes that have tags; untagged nodes are only in `nodes.cache`.

IDs are grouped in blocks of 256, with one entry in a table for each block that has objects, so a billion objects are
millions of entries. Without tags (`StateOpts::tags` off), the ways and relations keep no tags and `tagged_nodes` is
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
   the state as it is after the batch; an error from it ends the update, and the transaction is dropped;
5. the transaction is committed;
6. `nodes.cache` is committed, stamped with the revision.

The next update begins by finishing what was left. A node file behind `state.redb` (a crash between 5 and 6) takes
the missing locations from the cached diffs. A journal (a crash or an error before 5) is run again: the old locations
go back into the node file, and the batch is applied again, to the sink too, unless `Sink::applied` says the sink has
it. So a sink must accept a batch twice. Until then, `State::reader` is an error. A node file of another import, or
ahead of `state.redb`, or a format this version does not read, is an error that an import again fixes: nothing is
rebuilt from anything else.

Only one process opens a state at a time: `redb` and the node file lock their files. Inside the process, `Reader` is
`Sync`, every lookup takes `&self`, and `Reader::ways_in`, `relations_in` and `tagged_nodes_in` scan an ID range, so a
sink can split a pass over everything between threads.

## Filling a state

`StateBuilder::import` reads a PBF file, which must be sorted by type and ID as published files are. A caller that
makes something else from the same pass over the file, as `osmflow-sync` copies rows into PostgreSQL, uses the
builder's steps: `create`, `load_nodes`, `push` for each block from its own `PbfReader::par_resolve` or `par_unordered`
pass, and `finish`. A builder made and finished without a file is an empty state at a replication position, which
updates fill with the creations of the diffs of a local replication directory, whatever their sequence numbers.

The replication position of an import, from the file's header or found from its timestamp in the stream, is
`replication_start`. The same crate holds what `osmflow-sync` shares with it: the update loop's `Stop` and
`FollowOpts`, `follow_with`, `Changes`, the external `sort`, and the `varint` coding.
