//! Files and identities shared by the state and osmflow-sync's mirror.

use std::hash::{BuildHasher as _, Hasher as _, RandomState};
use std::path::Path;
use std::time::SystemTime;
use std::{fs, io};

/// Removes a node file, with the files kept beside it.
///
/// # Errors
/// If a file exists and cannot be removed.
pub fn remove_node_file(path: &Path) -> io::Result<()> {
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

/// A random positive identity for new data, which the files made with it carry. `RandomState` is keyed from the
/// system's random source, once per thread and then stepped; the time is hashed too, to tell apart imports that
/// start alike.
#[must_use]
pub fn random_id() -> i64 {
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
