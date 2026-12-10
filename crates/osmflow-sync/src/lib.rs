#![doc = include_str!("../README.md")]

mod copy;
mod db;
mod error;
mod import;
mod sink;
mod tls;

use std::path::{Path, PathBuf};
use std::{fmt, thread};

use osmflow::osc::Replication;
pub use osmflow_state::{FollowOpts, Position, Stop, StopReason, UpdateOpts, UpdateStats};
#[cfg(feature = "signals")]
pub use osmflow_state::{Signal, SignalError, SignalGuard};
use osmflow_state::{State, StateStoreError};

pub use crate::db::{DbState, NodeIds, TableLayout};
pub use crate::error::SyncError;
pub use crate::import::{ImportOpts, ImportStats};
pub use crate::sink::PgSink;
pub use crate::tls::TlsError;

/// A database kept current from replication, and the directory of the state it follows.
#[derive(Clone)]
pub struct Mirror {
    url: String,
    dir: PathBuf,
}

/// Without the database's URL, which may hold a password.
impl fmt::Debug for Mirror {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Mirror")
            .field("dir", &self.dir)
            .finish_non_exhaustive()
    }
}

/// Where the database and the state are.
#[derive(Debug)]
pub struct Status {
    /// The database's position.
    pub db: DbState,
    /// The state's position, or why it could not be read: the state directory is missing or damaged, or another
    /// process has it open.
    pub state: Result<Position, StateStoreError>,
}

impl Mirror {
    /// A mirror in the database at `url` (`postgresql://user@host/db`, or `host=… user=… dbname=…`), following the
    /// state in `dir`. Connections use TLS as its `sslmode` and `sslrootcert` ask, as the
    /// [connections](crate#connections) section says.
    pub fn new(url: impl Into<String>, dir: impl Into<PathBuf>) -> Self {
        Self {
            url: url.into(),
            dir: dir.into(),
        }
    }

    /// Creates the `osm` schema from a PBF file, which must be sorted by type and ID as published files are, and the
    /// state in the directory, replacing any there, in one pass over the file.
    ///
    /// The file's replication sequence is the one [`ImportOpts::sequence`] or its header gives. `replication`, the
    /// stream [`ImportOpts::replication_url`] or the header names, finds it from the file's timestamp when neither
    /// does, as for a planet file, and checks a sequence given in the options against that timestamp when the header
    /// gives none for the stream.
    pub fn import(
        &self,
        pbf: impl AsRef<Path>,
        replication: Option<&Replication>,
        opts: &ImportOpts,
    ) -> Result<ImportStats, SyncError> {
        import::import(self, pbf.as_ref(), replication, opts)
    }

    /// Applies the diffs of `replication` after the state's sequence to the state and the database, up to the
    /// stream's latest or [`UpdateOpts::until`], or until [`UpdateOpts::stop`] asks to stop: the state's
    /// [`update`](State::update) with this database as its sink. A state or a database that does not belong to the
    /// other, or a stream that is not theirs, is an error; the fix is an import again.
    pub fn update(
        &self,
        replication: &Replication,
        opts: &UpdateOpts,
    ) -> Result<UpdateStats, SyncError> {
        let mut sink = self.sink()?;
        Ok(State::open(&self.dir)?.update(replication, &mut sink, opts)?)
    }

    /// Applies the diffs one batch at a time and keeps doing it as the stream grows, as [`update`](Self::update)
    /// does for each batch: the state's [`follow`](State::follow).
    pub fn follow(
        &self,
        replication: &Replication,
        opts: &FollowOpts,
    ) -> Result<UpdateStats, SyncError> {
        let mut sink = self.sink()?;
        Ok(State::open(&self.dir)?.follow(replication, &mut sink, opts)?)
    }

    /// Connects to the database and returns it as a [`Sink`](osmflow_state::Sink), for a state's
    /// [`update`](State::update) of your own, such as one that gives the batches to something else too. An error if
    /// the database has no finished `osm` schema of this format.
    pub fn sink(&self) -> Result<PgSink, SyncError> {
        PgSink::connect(&self.url)
    }

    /// The database's position in its replication stream.
    pub fn state(&self) -> Result<DbState, SyncError> {
        DbState::read(&mut db::connect(&self.url)?)
    }

    /// The database's position, and the state's.
    pub fn status(&self) -> Result<Status, SyncError> {
        let db = self.state()?;
        let state = State::open(&self.dir).and_then(|s| s.position());
        Ok(Status { db, state })
    }
}

/// The connections an import copies on by default: half the cores, from 1 to 8.
fn default_connections() -> usize {
    (thread::available_parallelism().map_or(1, usize::from) / 2).clamp(1, 8)
}
