use std::io;

use osmflow::nodes::NodeStoreError;
use osmflow::osc::OscError;

/// An error of reading replication diffs or keeping the node file, or of the checks that the stream and the data fit
/// together.
///
/// Not [`osmflow::osc::StateError`], which is a damaged `state.txt` file.
#[derive(Debug, thiserror::Error)]
pub enum StateError {
    /// Reading a replication diff or state failed.
    #[error(transparent)]
    Osc(#[from] OscError),
    /// The node file failed.
    #[error(transparent)]
    Nodes(#[from] NodeStoreError),
    /// Another I/O error.
    #[error(transparent)]
    Io(#[from] io::Error),
    /// The data, the replication stream and what the caller gave do not fit together, as the message says.
    #[error("{0}")]
    Input(String),
}

impl StateError {
    pub(crate) fn input(msg: impl Into<String>) -> Self {
        Self::Input(msg.into())
    }
}
