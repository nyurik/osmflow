//! The `meta` table: the state's format, identity, revision, place in its replication stream, the options it was made
//! with, and the journal of a batch in progress.

use osmflow::{Location, Timestamp};
use redb::{
    Database, ReadableDatabase as _, ReadableTable, TableDefinition, TableError, WriteTransaction,
};

use crate::varint::{read_varint, unzigzag, varint, zigzag};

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
    /// 1 after the import, one more after each batch.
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
        for v in [self.revision, self.first, self.last, self.old.len() as u64] {
            varint(&mut out, v);
        }
        for &(id, loc) in &self.old {
            varint(&mut out, id);
            match loc {
                Some(l) => {
                    out.push(1);
                    varint(&mut out, zigzag(l.lat.into()));
                    varint(&mut out, zigzag(l.lon.into()));
                }
                None => out.push(0),
            }
        }
        out
    }

    fn decode(mut b: &[u8]) -> Self {
        let [revision, first, last, count] = [(); 4].map(|()| read_varint(&mut b));
        let old = (0..count)
            .map(|_| {
                let id = read_varint(&mut b);
                let some = b.first().is_some_and(|&f| f == 1);
                b = b.get(1..).unwrap_or_default();
                let loc = some.then(|| {
                    let [y, x] = [(); 2].map(|()| unzigzag(read_varint(&mut b)));
                    Location::new(
                        i32::try_from(y).unwrap_or_default(),
                        i32::try_from(x).unwrap_or_default(),
                    )
                });
                (id, loc)
            })
            .collect();
        Self {
            revision,
            first,
            last,
            old,
        }
    }
}

fn number(
    table: &impl ReadableTable<&'static str, &'static [u8]>,
    key: &str,
) -> Result<Option<u64>, redb::Error> {
    Ok(table
        .get(key)?
        .map(|v| u64::from_le_bytes(v.value().try_into().unwrap_or_default())))
}

/// Reads `meta`; none if the table or its format entry is missing, as when an import did not finish.
pub(crate) fn read(db: &Database) -> Result<Option<(u64, Meta)>, redb::Error> {
    let txn = db.begin_read()?;
    let table = match txn.open_table(META) {
        Ok(t) => t,
        Err(TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let Some(format) = number(&table, "format")? else {
        return Ok(None);
    };
    let n = |key| number(&table, key).map(Option::unwrap_or_default);
    let timestamp = number(&table, "timestamp")?.map(|t| Timestamp::from_millis(t.cast_signed()));
    let url = table
        .get("url")?
        .map(|v| String::from_utf8_lossy(v.value()).into_owned());
    let journal = table.get("journal")?.map(|v| Journal::decode(v.value()));
    let meta = Meta {
        position: Position {
            id: n("id")?.cast_signed(),
            url,
            sequence: n("sequence")?,
            timestamp,
            revision: n("revision")?,
        },
        tags: n("tags")? != 0,
        first: n("first")?,
        journal,
    };
    Ok(Some((format, meta)))
}

fn put(txn: &WriteTransaction, entries: &[(&str, Option<Vec<u8>>)]) -> Result<(), redb::Error> {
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
pub(crate) fn write_all(txn: &WriteTransaction, meta: &Meta) -> Result<(), redb::Error> {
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
    set_position(txn, p, meta.first)
}

/// Records the place after a batch, and clears the journal.
pub(crate) fn set_position(
    txn: &WriteTransaction,
    p: &Position,
    first: u64,
) -> Result<(), redb::Error> {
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
            ("journal", None),
        ],
    )
}

/// Commits the journal of a batch about to start.
pub(crate) fn write_journal(db: &Database, journal: &Journal) -> Result<(), redb::Error> {
    let txn = db.begin_write()?;
    put(&txn, &[("journal", Some(journal.encode()))])?;
    txn.commit()?;
    Ok(())
}
