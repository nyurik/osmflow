//! The two files beside the database: the node file, a `PagedStore`, and the reverse index. Both follow the
//! database: it commits first, then they do, with its revision as their stamp, so a file is never ahead of it. A file
//! behind it catches up when it is opened: the node file from the cached diffs, the index from the database's rows.

use std::path::Path;
use std::{fs, io};

use osmflow::nodes::PagedStore;
use osmflow::nodes::prelude::*;
use osmflow::osc::Replication;
use osmflow_state::{read_diffs, set_locations, way_pairs};
use tracing::info;

use crate::db::{DbState, NodeIds, Table};
use crate::index::Pair;
use crate::{OpenMirror, SyncError};

/// The node file's metadata entry with the database's identity.
pub(crate) const ID_KEY: &str = "osmflow-sync.id";

/// The identity of the database a node file was built for, if it was finished.
pub(crate) fn node_file_id(store: &impl NodeRead) -> Option<i64> {
    let bytes = store.metadata().get(ID_KEY)?;
    Some(i64::from_le_bytes(bytes.try_into().ok()?))
}

/// Removes a node file, with the files kept beside it.
pub(crate) fn remove_node_file(path: &Path) -> Result<(), SyncError> {
    for ext in ["", ".dir", ".undo"] {
        let mut p = path.as_os_str().to_owned();
        p.push(ext);
        match fs::remove_file(p) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
    }
    Ok(())
}

/// Checks that a file with identity `id` and revision `rev` belongs to the database and is not ahead of it.
fn check(path: &Path, id: Option<i64>, rev: i64, state: &DbState) -> Result<(), SyncError> {
    let path = path.display();
    if id != Some(state.id) {
        return Err(SyncError::state(format!(
            "{path} was not made for this database, or its rebuild was cut short: rebuild it"
        )));
    }
    if rev > state.rev {
        return Err(SyncError::state(format!(
            "{path} is at revision {rev}, ahead of the database's {}, as after restoring the database from a \
             backup: rebuild it",
            state.rev
        )));
    }
    Ok(())
}

impl OpenMirror {
    /// Checks the reverse index against the database, and brings it up to the database from its rows if it is behind.
    pub(crate) fn sync_index(&mut self, state: &DbState) -> Result<(), SyncError> {
        let (id, rev) = self.index.stamp()?;
        check(&self.mirror.index_path(), Some(id), rev, state)?;
        if rev == state.rev {
            return Ok(());
        }
        let rows = self.client.query(
            &format!(
                "SELECT id, nodes FROM {} WHERE id IN \
                 (SELECT id FROM osm.changes WHERE kind = 'w' AND action = 'u' AND rev > $1::int8)",
                Table::Ways.name(state.tables)
            ),
            &[&rev],
        )?;
        let mut add: Vec<Pair> = Vec::new();
        for row in rows {
            add.extend(way_pairs(row.get(0), &row.get::<_, NodeIds>(1).0));
        }
        add.sort_unstable();
        add.dedup();
        self.index.apply(&[], &add, state.rev)?;
        info!(
            from = rev,
            to = state.rev,
            ways = add.len(),
            "brought the reverse index up to the database"
        );
        Ok(())
    }

    /// Takes the node file, opening it if it is not open, checks it against the database, and brings it up to the
    /// database from the cached diffs if it is behind.
    pub(crate) fn take_node_file(
        &mut self,
        state: &DbState,
        replication: &Replication,
    ) -> Result<PagedStore, SyncError> {
        let path = self.mirror.node_path();
        let mut store = match self.store.take() {
            Some(store) => store,
            None if path.exists() => PagedStore::open(&path)?,
            None => return Err(SyncError::Missing(path)),
        };
        let rev = store.stamp().cast_signed();
        check(&path, node_file_id(&store), rev, state)?;
        if rev == state.rev {
            return Ok(store);
        }
        let batches = self.client.query(
            "SELECT rev::int8, first_sequence, last_sequence FROM osm.batches WHERE rev > $1::int8 ORDER BY rev",
            &[&rev],
        )?;
        for b in batches {
            let (rev, first, last): (i64, i64, i64) = (b.get(0), b.get(1), b.get(2));
            let (changes, _) =
                read_diffs(replication, first.cast_unsigned()..=last.cast_unsigned())?;
            set_locations(&mut store, &changes)?;
            store.commit(rev.cast_unsigned())?;
        }
        info!(
            from = rev,
            to = state.rev,
            "brought the node file up to the database"
        );
        Ok(store)
    }
}
