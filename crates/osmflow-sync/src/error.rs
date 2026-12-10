use std::io;

use osmflow::PbfError;
use osmflow::osc::OscError;
use osmflow_state::{SinkCheckError, StateStoreError, UpdateError};

/// An error of an import, an update or a status.
#[derive(Debug, thiserror::Error)]
pub enum SyncError {
    /// A query failed, or the database could not be reached.
    #[error("database: {0}")]
    Db(#[from] postgres::Error),
    /// Reading the PBF file failed.
    #[error(transparent)]
    Pbf(#[from] PbfError),
    /// Reading a replication diff or state failed.
    #[error(transparent)]
    Osc(#[from] OscError),
    /// The state directory failed: its files are missing, of another import or damaged, or the replication stream is
    /// not the state's. An import again makes them.
    #[error(transparent)]
    Store(#[from] StateStoreError),
    /// The database is another state's, or out of step with this one, as after restoring either from a backup. An
    /// import again makes both.
    #[error(transparent)]
    SinkCheck(#[from] SinkCheckError),
    /// Another I/O error.
    #[error(transparent)]
    Io(#[from] io::Error),
    /// The connection string's `sslmode` or `sslrootcert` cannot be used.
    #[error(transparent)]
    Tls(#[from] crate::TlsError),
    /// A thread of an import panicked: what it was doing.
    #[error("{0} panicked")]
    Panicked(&'static str),
    /// The database counts revisions in 32 bits, and the state's is past them: the sync cannot go on. Import again.
    #[error(
        "the database's revisions are used up: the state is at revision {0}, which a 32-bit column cannot hold"
    )]
    RevisionsUsedUp(u64),
    /// The `osm` schema is missing, unfinished or of an older format, or an import would replace one, as the message
    /// says: only what is wrong with the schema.
    #[error("{0}")]
    Schema(String),
}

impl SyncError {
    pub(crate) fn schema(msg: impl Into<String>) -> Self {
        Self::Schema(msg.into())
    }
}

/// An update's error: the state's, or the database's.
impl From<UpdateError<Self>> for SyncError {
    fn from(e: UpdateError<Self>) -> Self {
        match e {
            UpdateError::State(e) => Self::Store(e),
            UpdateError::SinkCheck(e) => Self::SinkCheck(e),
            UpdateError::Sink(e) => e,
        }
    }
}
