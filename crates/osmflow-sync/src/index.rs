//! The reverse index: the ways through each node, in a `redb` file beside the node file.
//!
//! Entries may be outdated, never missing: a way that lost a node may still be listed for it after a crash between the
//! database's commit and the index's, so every way it gives is checked against the way's node list.

use std::path::{Path, PathBuf};
use std::{fs, io};

pub(crate) use osmflow_state::Pair;
use osmflow_state::PairIndex;
use redb::{Database, Durability, ReadableDatabase as _, ReadableTable as _, TableDefinition};

use crate::SyncError;

const WAYS: PairIndex = PairIndex::new("ways");
const META: TableDefinition<&str, i64> = TableDefinition::new("meta");
/// Pairs written in one commit while creating an index, at least.
const CHUNK: usize = 1 << 22;

/// The reverse index file.
pub(crate) struct ReverseIndex {
    db: Database,
    path: PathBuf,
}

impl ReverseIndex {
    /// Creates the index anew from `pairs`, sorted and without duplicates, with the database's identity and revision;
    /// returns it and the number of pairs. The pairs are written in chunks, each committed without waiting for the
    /// disk, and the identity only with the last, so an index cut short is never taken as made for the database.
    pub(crate) fn create(
        path: &Path,
        id: i64,
        rev: i64,
        pairs: impl Iterator<Item = Result<Pair, SyncError>>,
    ) -> Result<(Self, u64), SyncError> {
        remove(path)?;
        let at = |e: redb::Error| SyncError::index(path, e);
        let db = Database::create(path).map_err(|e| at(e.into()))?;
        let mut chunk: Vec<Pair> = Vec::with_capacity(CHUNK);
        let mut count = 0;
        for pair in pairs {
            let pair = pair?;
            if chunk.len() >= CHUNK
                && chunk
                    .last()
                    .is_some_and(|l| l.0 / PairIndex::BLOCK != pair.0 / PairIndex::BLOCK)
            {
                write_blocks(&db, &chunk, None).map_err(at)?;
                chunk.clear();
            }
            chunk.push(pair);
            count += 1;
        }
        write_blocks(&db, &chunk, Some((id, rev))).map_err(at)?;
        let index = Self {
            db,
            path: path.to_path_buf(),
        };
        Ok((index, count))
    }

    /// Opens an existing index.
    pub(crate) fn open(path: &Path) -> Result<Self, SyncError> {
        if !path.exists() {
            return Err(SyncError::Missing(path.to_path_buf()));
        }
        let db = Database::open(path).map_err(|e| SyncError::index(path, e.into()))?;
        Ok(Self {
            db,
            path: path.to_path_buf(),
        })
    }

    /// The identity of the database the index was built for, and the revision it is up to.
    pub(crate) fn stamp(&self) -> Result<(i64, i64), SyncError> {
        (|| -> Result<_, redb::Error> {
            let txn = self.db.begin_read()?;
            let meta = txn.open_table(META)?;
            let get = |k| meta.get(k).map(|v| v.map_or(0, |v| v.value()));
            Ok((get("id")?, get("rev")?))
        })()
        .map_err(|e| SyncError::index(&self.path, e))
    }

    /// The (node, way) pairs of `nodes`, in any order and with repeats, sorted.
    pub(crate) fn ways_of(
        &self,
        nodes: impl IntoIterator<Item = u64>,
    ) -> Result<Vec<Pair>, SyncError> {
        (|| -> Result<_, redb::Error> { WAYS.lookup(&self.db.begin_read()?, nodes) })()
            .map_err(|e| SyncError::index(&self.path, e))
    }

    /// Removes `remove` and adds `add`, both sorted, and records `rev`, in one commit.
    pub(crate) fn apply(&self, remove: &[Pair], add: &[Pair], rev: i64) -> Result<(), SyncError> {
        (|| -> Result<(), redb::Error> {
            let txn = self.db.begin_write()?;
            WAYS.apply(&txn, remove, add)?;
            txn.open_table(META)?.insert("rev", rev)?;
            txn.commit()?;
            Ok(())
        })()
        .map_err(|e| SyncError::index(&self.path, e))
    }
}

/// Writes the blocks of `pairs`, which are whole blocks; with the stamp, durably.
fn write_blocks(
    db: &Database,
    pairs: &[Pair],
    stamp: Option<(i64, i64)>,
) -> Result<(), redb::Error> {
    let mut txn = db.begin_write()?;
    if stamp.is_none() {
        txn.set_durability(Durability::None)?;
    }
    WAYS.write(&txn, pairs)?;
    if let Some((id, rev)) = stamp {
        let mut meta = txn.open_table(META)?;
        meta.insert("id", id)?;
        meta.insert("rev", rev)?;
    }
    txn.commit()?;
    Ok(())
}

/// Removes the index file at `path`, if there is one.
pub(crate) fn remove(path: &Path) -> Result<(), SyncError> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(SyncError::Io(e)),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn index_finds_adds_and_removes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ways.redb");
        let pairs = [(1, 10), (1, 11), (300, 10)];
        let (index, count) = ReverseIndex::create(&path, 7, 1, pairs.into_iter().map(Ok)).unwrap();
        assert_eq!(count, 3);
        assert_eq!(index.stamp().unwrap(), (7, 1));
        assert_eq!(index.ways_of([2, 1, 2]).unwrap(), [(1, 10), (1, 11)]);
        index.apply(&[(1, 10), (300, 10)], &[(2, 12)], 2).unwrap();
        drop(index);
        let index = ReverseIndex::open(&path).unwrap();
        assert_eq!(index.stamp().unwrap(), (7, 2));
        assert_eq!(index.ways_of([1, 2, 300]).unwrap(), [(1, 11), (2, 12)]);
    }
}
