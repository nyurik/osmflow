use std::error::Error;
use std::io;
use std::ops::RangeInclusive;
use std::path::PathBuf;

use osmflow::nodes::NodeStoreError;
use osmflow::osc::OscError;
use osmflow::{PbfError, Timestamp};

/// An error of the state: of importing into it, reading it, or applying diffs to it.
///
/// The detail enums say what is wrong with the files ([`FilesError`]), the replication stream
/// ([`StreamError`]) or the data in them ([`DamageError`]). Those about files that do not fit together, or damaged
/// data in `state.redb`, are cured by importing again.
#[derive(Debug, thiserror::Error)]
pub enum StateStoreError {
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
    /// Another I/O error.
    #[error(transparent)]
    Io(#[from] io::Error),
    /// The state's files are missing, of different imports, or not at revisions that fit.
    #[error(transparent)]
    Files(#[from] FilesError),
    /// The replication stream is not the state's, or an import has no usable sequence in it.
    #[error(transparent)]
    Stream(#[from] StreamError),
    /// The data in `state.redb` cannot be read.
    #[error(transparent)]
    Damaged(#[from] DamageError),
    /// Objects were pushed out of ascending ID order, or twice: a block of a table was written twice, so one write
    /// would have replaced the other. The PBF file must be sorted by type and ID.
    #[error("{table}: IDs {first} to {last} came twice or out of order; the PBF file must be sorted by type and ID", first = .block * 256, last = .block * 256 + 255)]
    NotAscending {
        /// The table's name.
        table: &'static str,
        /// The block, of 256 IDs.
        block: u64,
    },
    /// An update failed or was cut short in the middle of a batch: the state cannot be read until the next
    /// [`State::update`](crate::State::update) finishes the batch.
    #[error("an update was interrupted; run `update` to finish it before reading the state")]
    Interrupted,
    /// A crash made by a test.
    #[cfg(test)]
    #[error("injected failure after step {0}")]
    Injected(u8),
}

/// What is wrong with a state's files, from [`State::open`](crate::State::open): an import again makes them.
#[derive(Debug, thiserror::Error)]
pub enum FilesError {
    /// A file is missing: the state is made by an import.
    #[error("{path} does not exist; import again", path = .0.display())]
    Missing(PathBuf),
    /// `state.redb` has no record of an import that finished.
    #[error("the import into {path} did not finish; import again", path = .0.display())]
    NotImported(PathBuf),
    /// The file is open in another process, or in another state of this process: close that one first.
    #[error("{path} is open in another process or state", path = .0.display())]
    InUse(PathBuf),
    /// `state.redb` is in another format than this version reads.
    #[error("state.redb has format {found}, but this osmflow-state reads {expected}; import again")]
    Format {
        /// The format the file has.
        found: u64,
        /// The format this version reads.
        expected: u64,
    },
    /// The node file was made by another import than `state.redb`.
    #[error(
        "the node file has identity {nodes:?}, but state.redb has {state}: they are of different imports; import again"
    )]
    NodesOfOtherImport {
        /// The state's identity.
        state: i64,
        /// The node file's, none if it has none or a damaged one.
        nodes: Option<i64>,
    },
    /// The node file is at a later revision than `state.redb`, as after restoring `state.redb` from a backup.
    #[error("the node file is at revision {nodes}, ahead of state.redb's {state}; import again")]
    NodesAhead {
        /// The node file's revision.
        nodes: u64,
        /// The state's revision.
        state: u64,
    },
    /// The node file is behind `state.redb` by more than its last batch, as after restoring the node file from a
    /// backup; at the revision before the last batch is what a crash between the two commits leaves, which an update
    /// repairs.
    #[error("the node file is at revision {nodes}, behind state.redb's {state}; import again")]
    NodesBehind {
        /// The node file's revision.
        nodes: u64,
        /// The state's revision.
        state: u64,
    },
    /// The journal of an unfinished batch is not of the revision the state gives its next batch: one more than its
    /// own, or more after discarded batches.
    #[error(
        "the journal is of revision {journal}, but the batch after revision {state} is {expected}"
    )]
    JournalRevision {
        /// The revision the journal is of.
        journal: u64,
        /// The state's revision.
        state: u64,
        /// The revision the state gives its next batch.
        expected: u64,
    },
}

/// A value in `state.redb` that cannot be read as what its table keeps; an import again makes it.
#[derive(Debug, thiserror::Error)]
pub enum DamageError {
    /// A block, member or record of a table.
    #[error("state.redb is damaged: table {table}, key {key}; import again")]
    Table {
        /// The table's name.
        table: &'static str,
        /// The key of the block, or of the member in the member index, that cannot be read; or the ID of the
        /// object whose record cannot be read.
        key: u64,
    },
    /// An entry of the `meta` table.
    #[error("state.redb is damaged: meta entry {entry}; import again")]
    Meta {
        /// The entry's name.
        entry: &'static str,
    },
}

/// Why a replication stream does not fit a state or an import.
#[derive(Debug, thiserror::Error)]
pub enum StreamError {
    /// The stream ends before the state's sequence, so it is not the data's stream.
    #[error(
        "the replication stream ends at diff {latest}, before the data's {sequence}: it is not the stream of this data{}",
        named(.url.as_deref())
    )]
    EndsBefore {
        /// The stream's latest sequence.
        latest: u64,
        /// The state's sequence.
        sequence: u64,
        /// The stream the state follows, if it names one.
        url: Option<String>,
    },
    /// The stream's diff at the state's sequence has another time, so it is not the data's stream.
    #[error(
        "the replication stream's diff {sequence} is at {stream}, but the data's is at {state}: it is not the stream of \
         this data{}",
        named(.url.as_deref())
    )]
    TimeDiffers {
        /// The state's sequence.
        sequence: u64,
        /// The time of the stream's diff.
        stream: Timestamp,
        /// The state's time.
        state: Timestamp,
        /// The stream the state follows, if it names one.
        url: Option<String>,
    },
    /// The sequence given for an import is after the PBF header's, so diffs would be skipped.
    #[error(
        "the header says the file is up to diff {header}, so diffs {} to {given} would be skipped; give sequence \
         {header} or earlier",
        .header + 1
    )]
    AfterHeader {
        /// The sequence given.
        given: u64,
        /// The header's.
        header: u64,
    },
    /// The sequence given for an import is after the last diff that is certain to be in the file.
    #[error(
        "the file has the changes made up to {file_time}, and a change can show in a diff {delay_minutes} minutes \
         after it is made, so diffs {} to {given} may have changes it does not have; give sequence {bound} or earlier",
        .bound + 1
    )]
    AfterFile {
        /// The sequence given.
        given: u64,
        /// The last sequence the file is known to have.
        bound: u64,
        /// The file's timestamp.
        file_time: Timestamp,
        /// How long after the change a diff may show it, in minutes.
        delay_minutes: u64,
    },
    /// The import has no sequence to start from: the header gives none, and there is no stream and file time to find it.
    #[error(
        "the header gives no replication sequence, and there is no stream and timestamp to find it from; give the \
         replication stream (the file has a timestamp: {has_time}), or the sequence"
    )]
    NoSequence {
        /// Whether the file has a timestamp, so a stream would find the sequence.
        has_time: bool,
    },
}

/// Why a sink does not fit the state it is given batches of, from [`State::update`](crate::State::update): not that it
/// failed, which is [`UpdateError::Sink`].
#[derive(Debug, thiserror::Error)]
pub enum SinkCheckError {
    /// The sink was filled by another state.
    #[error("the sink follows the state {sink}, not this one, {state}")]
    OfOtherState {
        /// The identity the sink has.
        sink: i64,
        /// The state's identity.
        state: i64,
    },
    /// The sink is not where the next batch follows: its revision and sequence are not the state's, nor those of the
    /// batch a crash left unfinished.
    #[error(
        "the sink is at revision {sink} (sequence {sink_sequence}), but the state is at {state} (sequence \
         {state_sequence}){}; the sink is out of step",
        unfinished(.journal.as_ref())
    )]
    OutOfStep {
        /// The revision the sink has.
        sink: u64,
        /// The last sequence the sink has.
        sink_sequence: u64,
        /// The state's revision.
        state: u64,
        /// The state's last sequence.
        state_sequence: u64,
        /// The revision and sequences of the batch a crash left unfinished, if one is.
        journal: Option<(u64, RangeInclusive<u64>)>,
    },
}

/// How a message names the batch a crash left unfinished, if one is.
fn unfinished(journal: Option<&(u64, RangeInclusive<u64>)>) -> String {
    journal.map_or_else(String::new, |(revision, sequences)| {
        format!(
            " and its unfinished batch is revision {revision}, sequences {}..={}",
            sequences.start(),
            sequences.end()
        )
    })
}

/// How the messages name a stream.
fn named(url: Option<&str>) -> String {
    url.map_or_else(String::new, |u| format!(", {u}"))
}

impl From<StateStoreError> for PbfError {
    /// For a pass over a PBF file that fills a state: the file's error stays, and any other becomes an I/O error.
    fn from(e: StateStoreError) -> Self {
        let StateStoreError::Pbf(e) = e else {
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
    State(#[from] StateStoreError),
    /// The sink is another state's, or out of step with this one: it did not fail, it does not fit. Import again, or the
    /// sink.
    #[error(transparent)]
    SinkCheck(#[from] SinkCheckError),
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
        impl From<$t> for StateStoreError {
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
