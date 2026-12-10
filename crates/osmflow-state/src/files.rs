//! The state's files and identities.

use std::hash::{BuildHasher as _, Hasher as _, RandomState};
use std::path::Path;
use std::time::SystemTime;
use std::{fs, io};

use osmflow::nodes::prelude::*;
use osmflow::nodes::{NodeStoreError, PagedStore};
use redb::{Builder, Database, DatabaseError, RepairSession};

use crate::{FilesError, StateStoreError};

/// Removes a node file, with the files kept beside it.
///
/// # Errors
/// If a file exists and cannot be removed.
pub(crate) fn remove_node_file(path: &Path) -> io::Result<()> {
    for ext in ["", ".dir", ".undo"] {
        let mut p = path.as_os_str().to_owned();
        p.push(ext);
        match fs::remove_file(p) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    Ok(())
}

/// Opens `state.redb`, which is [`FilesError::InUse`] if another process or state holds it open.
pub(crate) fn open_db(path: &Path) -> Result<Database, StateStoreError> {
    db_in_use(path, Database::open(path))
}

/// `opened`, with the database another process or state holds open as [`FilesError::InUse`].
fn db_in_use(
    path: &Path,
    opened: Result<Database, DatabaseError>,
) -> Result<Database, StateStoreError> {
    match opened {
        Err(DatabaseError::DatabaseAlreadyOpen) => Err(FilesError::InUse(path.to_owned()).into()),
        result => Ok(result?),
    }
}

/// Opens the node file, which is [`FilesError::InUse`] if another process or state holds it open.
pub(crate) fn open_store(path: &Path) -> Result<PagedStore, StateStoreError> {
    match PagedStore::open(path) {
        Err(NodeStoreError::Locked(path)) => Err(FilesError::InUse(path).into()),
        result => Ok(result?),
    }
}

/// Fails with [`FilesError::InUse`] if another process or state holds a file of the state in `dir` open, which a new
/// state must not replace. Files that are missing, or that cannot be opened for another reason, are no one's. A
/// database a crash left unclean is not repaired to find that out: the new state replaces it.
pub(crate) fn ensure_unused(dir: &Path) -> Result<(), StateStoreError> {
    let (db_path, nodes_path) = (dir.join(STATE_FILE), dir.join(NODES_FILE));
    let unrepaired = || {
        Builder::new()
            .set_repair_callback(RepairSession::abort)
            .open(&db_path)
    };
    let opened = [
        db_path
            .exists()
            .then(|| db_in_use(&db_path, unrepaired()).map(drop)),
        nodes_path
            .exists()
            .then(|| open_store(&nodes_path).map(drop)),
    ];
    match opened.into_iter().flatten().find_map(Result::err) {
        Some(e @ StateStoreError::Files(FilesError::InUse(_))) => Err(e),
        _ => Ok(()),
    }
}

/// A random positive identity for new data, which the files made with it carry. `RandomState` is keyed from the
/// system's random source, once per thread and then stepped; the time is hashed too, to tell apart imports that
/// start alike.
#[must_use]
pub(crate) fn random_id() -> i64 {
    let mut h = RandomState::new().build_hasher();
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    h.write_u128(now.map_or(0, |d| d.as_nanos()));
    (h.finish() >> 1).cast_signed()
}

/// The node file's name in a state's directory.
pub(crate) const NODES_FILE: &str = "nodes.cache";
/// The `redb` file's name in a state's directory.
pub(crate) const STATE_FILE: &str = "state.redb";
/// The node file's metadata entry with the state's identity.
pub(crate) const ID_KEY: &str = "osmflow-state.id";
