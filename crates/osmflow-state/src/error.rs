use std::error::Error;
use std::io;
use std::path::PathBuf;

use osmflow::PbfError;
use osmflow::nodes::NodeStoreError;
use osmflow::osc::OscError;

use crate::FillError;

/// An error of the state: of importing into it, reading it, or applying diffs to it.
///
/// Not [`osmflow::osc::StateError`], which is a damaged `state.txt` file of a replication stream.
#[derive(Debug, thiserror::Error)]
pub enum StateError {
    /// Reading the PBF file failed.
    #[error(transparent)]
    Pbf(#[from] PbfError),
    /// Reading a replication diff or state failed.
    #[error(transparent)]
    Osc(#[from] OscError),
    /// The node file failed.
    #[error(transparent)]
    Nodes(#[from] NodeStoreError),
    /// `state.redb` failed.
    #[error("state.redb: {0}")]
    Db(#[from] redb::Error),
    /// A file is missing: the state is made by an import.
    #[error("{path} does not exist; import again", path = .0.display())]
    Missing(PathBuf),
    /// The files do not fit together, as the message says, and an import makes them again.
    #[error("{0}")]
    Mismatch(String),
    /// An update failed or was cut short in the middle of a batch: the state cannot be read until the next
    /// [`State::update`](crate::State::update) finishes the batch.
    #[error("an update was interrupted; run `update` to finish it before reading the state")]
    Interrupted,
    /// Another I/O error.
    #[error(transparent)]
    Io(#[from] io::Error),
    /// The data, the replication stream and what the caller gave do not fit together, as the message says.
    #[error("{0}")]
    Input(String),
    /// A crash made by a test.
    #[cfg(test)]
    #[error("injected failure after step {0}")]
    Injected(u8),
}

impl StateError {
    pub(crate) fn input(msg: impl Into<String>) -> Self {
        Self::Input(msg.into())
    }
}

impl From<FillError> for StateError {
    fn from(e: FillError) -> Self {
        match e {
            FillError::Pairs(e) => Self::Io(e),
            FillError::Index(e) => Self::Db(e),
        }
    }
}

impl From<StateError> for PbfError {
    /// For a pass over a PBF file that fills a state: the file's error stays, and any other becomes an I/O error.
    fn from(e: StateError) -> Self {
        let StateError::Pbf(e) = e else {
            return Self::Io(io::Error::other(e));
        };
        e
    }
}

/// An error of [`State::update`](crate::State::update) or [`State::follow`](crate::State::follow): the state's, or
/// the sink's.
#[derive(Debug, thiserror::Error)]
pub enum UpdateError<E: Error + 'static> {
    /// Reading the stream or the state, or writing the state, failed.
    #[error(transparent)]
    State(#[from] StateError),
    /// The sink failed. The batch is not kept: the next update runs it again.
    #[error("the sink failed: {0}")]
    Sink(#[source] E),
}

impl<E: Error + 'static> From<OscError> for UpdateError<E> {
    fn from(e: OscError) -> Self {
        Self::State(e.into())
    }
}

impl<E: Error + 'static> From<redb::Error> for UpdateError<E> {
    fn from(e: redb::Error) -> Self {
        Self::State(e.into())
    }
}

macro_rules! from_redb {
    ($($t:ty),*) => {$(
        impl From<$t> for StateError {
            fn from(e: $t) -> Self {
                Self::Db(e.into())
            }
        }
    )*};
}

from_redb!(
    redb::DatabaseError,
    redb::TransactionError,
    redb::TableError,
    redb::StorageError,
    redb::CommitError,
    redb::SetDurabilityError
);
