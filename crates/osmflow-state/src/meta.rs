//! The `meta` table: the state's format, identity, revision, place in its replication stream, the options it was made
//! with, the journal of a batch in progress, and the revisions around the last batch when batches were discarded.

use osmflow::{Location, Timestamp, varint};
use redb::{
    Database, ReadableDatabase as _, ReadableTable, TableDefinition, TableError, WriteTransaction,
};

use crate::cursor::Cursor;
use crate::{DamageError, StateStoreError};

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");

/// The format of `state.redb` this crate reads and writes.
pub(crate) const FORMAT: u64 = 1;

/// Where a state is, and what it was made with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Position {
    /// A random number made by the import, which the node file carries too. A state imported again has another, so a
    /// sink can tell it from the one it followed.
    pub id: i64,
    /// The replication stream's base URL, if known.
    pub url: Option<String>,
    /// The last sequence of the stream applied.
    pub sequence: u64,
    /// The time of that sequence's state, if known.
    pub timestamp: Option<Timestamp>,
    /// 1 after the import, and higher after each batch: one more, or more when batches were discarded before it, as
    /// [`State::update`](crate::State::update) says.
    pub revision: u64,
}

/// Everything in `meta`.
#[derive(Debug, Clone)]
pub(crate) struct Meta {
    pub(crate) position: Position,
    /// Whether tags and metadata are kept.
    pub(crate) tags: bool,
    /// The first sequence of the last batch.
    pub(crate) first: u64,
    /// The revision before the last batch, which the node file is at after a crash between the batch's two commits:
    /// one less than the position's, unless the batch came after discarded ones, whose revisions it skipped.
    pub(crate) previous: u64,
    /// The revision the next batch gets: one more than the position's, unless batches were discarded since, whose
    /// revisions are not given again.
    pub(crate) next: u64,
    pub(crate) journal: Option<Journal>,
}

/// A batch begun and not committed: what recovery needs to run it again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Journal {
    pub(crate) revision: u64,
    pub(crate) first: u64,
    pub(crate) last: u64,
    /// The nodes the batch moves, and their locations before it.
    pub(crate) old: Vec<(u64, Option<Location>)>,
}

impl Journal {
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for v in [self.revision, self.first, self.last] {
            varint::write(&mut out, v);
        }
        varint::write(&mut out, self.old.len() as u64);
        for &(id, loc) in &self.old {
            varint::write(&mut out, id);
            match loc {
                Some(l) => {
                    out.push(1);
                    varint::write(&mut out, varint::zigzag(l.lat.into()));
                    varint::write(&mut out, varint::zigzag(l.lon.into()));
                }
                None => out.push(0),
            }
        }
        out
    }

    /// The journal `encode` wrote; none if the bytes are damaged.
    fn decode(bytes: &[u8]) -> Option<Self> {
        let mut b = Cursor::new(bytes);
        let (revision, first, last) = (b.varint()?, b.varint()?, b.varint()?);
        let old = (0..b.count()?)
            .map(|_| {
                let id = b.varint()?;
                let loc = match b.byte()? {
                    0 => None,
                    1 => {
                        let y = i32::try_from(b.signed()?).ok()?;
                        let x = i32::try_from(b.signed()?).ok()?;
                        Some(Location::new(y, x))
                    }
                    _ => return None,
                };
                Some((id, loc))
            })
            .collect::<Option<_>>()?;
        b.is_empty().then_some(Self {
            revision,
            first,
            last,
            old,
        })
    }
}

fn damaged(entry: &'static str) -> StateStoreError {
    DamageError::Meta { entry }.into()
}

fn number(
    table: &impl ReadableTable<&'static str, &'static [u8]>,
    key: &'static str,
) -> Result<Option<u64>, StateStoreError> {
    table
        .get(key)?
        .map(|v| {
            <[u8; 8]>::try_from(v.value())
                .map(u64::from_le_bytes)
                .map_err(|_| damaged(key))
        })
        .transpose()
}

/// Reads `meta`; none if the table or its format entry is missing, as when an import did not finish.
pub(crate) fn read(db: &Database) -> Result<Option<(u64, Meta)>, StateStoreError> {
    let txn = db.begin_read()?;
    let table = match txn.open_table(META) {
        Ok(t) => t,
        Err(TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let Some(format) = number(&table, "format")? else {
        return Ok(None);
    };
    let n = |key| number(&table, key)?.ok_or_else(|| damaged(key));
    let timestamp = number(&table, "timestamp")?.map(|t| Timestamp::from_millis(t.cast_signed()));
    let url = table
        .get("url")?
        .map(|v| String::from_utf8(v.value().to_vec()).map_err(|_| damaged("url")))
        .transpose()?;
    let journal = table
        .get("journal")?
        .map(|v| Journal::decode(v.value()).ok_or_else(|| damaged("journal")))
        .transpose()?;
    let revision = n("revision")?;
    // Each is written only when it is not the revision next to the state's; one on the state's other side is damage
    let previous = number(&table, "previous")?.unwrap_or(revision.saturating_sub(1));
    if previous >= revision {
        return Err(damaged("previous"));
    }
    let next = number(&table, "next")?.unwrap_or(revision.saturating_add(1));
    if next <= revision {
        return Err(damaged("next"));
    }
    let meta = Meta {
        position: Position {
            id: n("id")?.cast_signed(),
            url,
            sequence: n("sequence")?,
            timestamp,
            revision,
        },
        tags: n("tags")? != 0,
        first: n("first")?,
        previous,
        next,
        journal,
    };
    Ok(Some((format, meta)))
}

fn put(txn: &WriteTransaction, entries: &[(&str, Option<Vec<u8>>)]) -> Result<(), StateStoreError> {
    let mut table = txn.open_table(META)?;
    for (key, value) in entries {
        match value {
            Some(v) => table.insert(*key, v.as_slice()).map(drop)?,
            None => table.remove(*key).map(drop)?,
        }
    }
    Ok(())
}

fn le(v: u64) -> Vec<u8> {
    v.to_le_bytes().to_vec()
}

/// Writes everything, as the import's last step does: the state is whole once this commits.
pub(crate) fn write_all(txn: &WriteTransaction, meta: &Meta) -> Result<(), StateStoreError> {
    let p = &meta.position;
    put(
        txn,
        &[
            ("format", Some(le(FORMAT))),
            ("id", Some(le(p.id.cast_unsigned()))),
            ("tags", Some(le(u64::from(meta.tags)))),
            ("url", p.url.as_ref().map(|u| u.as_bytes().to_vec())),
        ],
    )?;
    set_position(txn, p, meta.first, meta.previous)
}

/// Records the place after a batch that began at sequence `first` and at revision `previous`, and clears the journal.
/// The next batch's revision is one more than this one's.
pub(crate) fn set_position(
    txn: &WriteTransaction,
    p: &Position,
    first: u64,
    previous: u64,
) -> Result<(), StateStoreError> {
    put(
        txn,
        &[
            ("revision", Some(le(p.revision))),
            ("sequence", Some(le(p.sequence))),
            (
                "timestamp",
                p.timestamp.map(|t| le(t.as_millis().cast_unsigned())),
            ),
            ("first", Some(le(first))),
            (
                "previous",
                (previous + 1 != p.revision).then(|| le(previous)),
            ),
            ("next", None),
            ("journal", None),
        ],
    )
}

/// Commits the journal of a batch about to start.
pub(crate) fn write_journal(db: &Database, journal: &Journal) -> Result<(), StateStoreError> {
    let txn = db.begin_write()?;
    put(&txn, &[("journal", Some(journal.encode()))])?;
    txn.commit()?;
    Ok(())
}

/// Commits the drop of the journal of a batch that is not to be finished, with the revision after the batch's as the
/// next batch's, so the batch's revision is never given to another batch.
pub(crate) fn discard_journal(db: &Database, journal: &Journal) -> Result<(), StateStoreError> {
    let txn = db.begin_write()?;
    put(
        &txn,
        &[("journal", None), ("next", Some(le(journal.revision + 1)))],
    )?;
    txn.commit()?;
    Ok(())
}
