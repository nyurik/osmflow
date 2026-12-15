//! The state: opening it, and applying replication diffs to it, a batch at a time.

use std::ops::RangeInclusive;
use std::path::Path;
use std::time::Instant;

use osmflow::nodes::PagedStore;
use osmflow::nodes::prelude::*;
use osmflow::osc::Replication;
use redb::{Database, ReadableDatabase as _};
use tracing::{debug, info, warn};

use crate::blocks::{ReadSnapshot, WriteSnapshot};
use crate::files::{ID_KEY, NODES_FILE, STATE_FILE, open_db, open_store};
use crate::follow::follow_with;
use crate::meta::{self, FORMAT, Journal, Meta, Position};
use crate::reader::Snap;
use crate::update::{
    batch_end, check_stream, moved_nodes, put_location, read_diffs, set_locations,
};
use crate::write::write_batch;
use crate::{
    Applied, Batch, FilesError, FollowOpts, Reader, Sink, SinkCheckError, StateStoreError,
    UpdateError, UpdateOpts, UpdateStats,
};

/// A complete current copy of OpenStreetMap's topology, in a directory of two files: `nodes.cache`, every node's
/// location, and `state.redb`, everything else. [`StateBuilder`](crate::StateBuilder) makes it from a PBF file, and
/// [`update`](Self::update) and [`follow`](Self::follow) apply replication diffs to it, handing each batch of changes
/// to a [`Sink`].
///
/// A state is `Send + Sync`. The files are locked, so one process opens a state at a time, and no other process can
/// read it meanwhile; share a state in a process through its [`Reader`]s.
pub struct State {
    db: Database,
    store: PagedStore,
    tags: bool,
    /// Whether a batch was begun and not finished, or finished in `state.redb` and not in the node file.
    pending: bool,
    #[cfg(test)]
    pub(crate) crash_after: Option<u8>,
}

impl State {
    /// Opens the state in `dir`, made by an import. Opening checks that the files are of one import and that the node
    /// file is not ahead of `state.redb` or behind it by more than its last batch, which is what a crash leaves; a batch
    /// cut short by a crash is finished, or discarded, by the next [`update`](Self::update).
    ///
    /// # Errors
    /// If a file is missing, an import did not finish, the files are of different imports, one is restored from a
    /// backup, or `state.redb` is in another format or damaged. An import again makes them. If one of the files is
    /// open in another process or state, it is [`FilesError::InUse`].
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, StateStoreError> {
        let dir = dir.as_ref();
        let (db_path, nodes_path) = (dir.join(STATE_FILE), dir.join(NODES_FILE));
        for path in [&db_path, &nodes_path] {
            if !path.exists() {
                return Err(FilesError::Missing(path.clone()).into());
            }
        }
        let db = open_db(&db_path)?;
        let Some((format, meta)) = meta::read(&db)? else {
            return Err(FilesError::NotImported(db_path).into());
        };
        if format != FORMAT {
            return Err(FilesError::Format {
                found: format,
                expected: FORMAT,
            }
            .into());
        }
        let store = open_store(&nodes_path)?;
        let state = meta.position.id;
        let nodes = store
            .metadata()
            .get(ID_KEY)
            .and_then(|b| Some(i64::from_le_bytes(b.try_into().ok()?)));
        if nodes != Some(state) {
            return Err(FilesError::NodesOfOtherImport { state, nodes }.into());
        }
        let (nodes, state) = (store.stamp(), meta.position.revision);
        if nodes > state {
            return Err(FilesError::NodesAhead { nodes, state }.into());
        }
        if nodes < state && nodes != meta.previous {
            return Err(FilesError::NodesBehind { nodes, state }.into());
        }
        if let Some(journal) = meta.journal.as_ref().map(|j| j.revision)
            && journal != meta.next
        {
            return Err(FilesError::JournalRevision {
                journal,
                state,
                expected: meta.next,
            }
            .into());
        }
        Ok(Self {
            db,
            pending: meta.journal.is_some() || nodes < state,
            store,
            tags: meta.tags,
            #[cfg(test)]
            crash_after: None,
        })
    }

    fn meta(&self) -> Result<Meta, StateStoreError> {
        meta::read(&self.db)?
            .map(|(_, meta)| meta)
            .ok_or_else(|| FilesError::NotImported(STATE_FILE.into()).into())
    }

    /// Where the state is: its identity, its place in the replication stream, and its revision.
    ///
    /// # Errors
    /// If `state.redb` cannot be read.
    pub fn position(&self) -> Result<Position, StateStoreError> {
        Ok(self.meta()?.position)
    }

    /// Whether the state keeps the tags and metadata of ways, relations and tagged nodes, as its import chose.
    #[must_use]
    pub fn tags(&self) -> bool {
        self.tags
    }

    /// Whether a batch was begun and not finished, as after a crash or a sink's error: the next
    /// [`update`](Self::update) finishes it, or discards it, and until then [`reader`](Self::reader) is an error.
    #[must_use]
    pub fn pending(&self) -> bool {
        self.pending
    }

    /// A consistent snapshot of the state, cheap to make; it can be read from any thread, and does not change when an
    /// update later does, which needs `&mut self`, so no reader lives through one.
    ///
    /// # Errors
    /// [`StateStoreError::Interrupted`] if an update was cut short in the middle of a batch: [`update`](Self::update)
    /// finishes it. Or if `state.redb` cannot be read.
    pub fn reader(&self) -> Result<Reader<'_>, StateStoreError> {
        if self.pending {
            return Err(StateStoreError::Interrupted);
        }
        Ok(Reader {
            store: &self.store,
            snapshot: Snap::Read(Box::new(ReadSnapshot::new(self.db.begin_read()?))),
            tags: self.tags,
            undo: &[],
        })
    }

    /// Applies the diffs of `replication` after the state's sequence, up to the stream's latest or
    /// [`UpdateOpts::until`], or until [`UpdateOpts::stop`] asks to stop, between batches, handing each batch to
    /// `sink`.
    ///
    /// A batch is kept in this order: the diffs are read and merged and a journal of the batch is committed; the new
    /// node locations are written; the new records are written in one `redb` transaction, not yet committed; the
    /// sink gets the batch, and reads from the transaction through [`Batch::reader`]; the transaction is committed;
    /// the node file is committed, and a remote stream's cached diffs before the batch's last sequence are deleted
    /// ([`Replication::prune_before`]). A crash or an error before the transaction commits leaves the state before the
    /// batch, with the journal: the next update runs the batch again, after asking the sink whether it has it
    /// already. A crash between the two commits leaves the node file behind: the next update brings it up from the
    /// cached diffs.
    ///
    /// A remote stream's cache therefore holds only the last applied sequence's files after each committed batch,
    /// and a replay of older sequences downloads their diffs from the server again. The cache directory's
    /// [`STREAM_FILE`](osmflow::osc::STREAM_FILE) names its stream, and another stream's directory is refused.
    ///
    /// # Errors
    /// [`UpdateError::State`] if the stream is not the state's, a diff cannot be read, or the files fail; a
    /// [`UpdateOpts::until`] past the stream's latest published sequence is
    /// [`OscError::NotPublished`](osmflow::osc::OscError::NotPublished) for the batch that reaches it; a cache
    /// directory of another stream is [`OscError::CacheOfOtherStream`](osmflow::osc::OscError::CacheOfOtherStream);
    /// [`UpdateError::Sink`] if the sink fails, which is not kept.
    ///
    /// # A batch the sink does not have
    /// A batch begun and not committed, after a crash or a sink's error, is [`pending`](Self::pending), and the next
    /// update deals with it first:
    ///
    /// * If [`Sink::applied`] is the batch's revision and last sequence, the sink has it: the state's side is finished
    ///   without sending it again.
    /// * If it is the state's revision and sequence, the sink does not have it. A batch of more diffs than
    ///   [`UpdateOpts::max_diffs`] is discarded: the old node locations go back, and the journal is dropped, in one
    ///   commit. The update then goes on from the state's sequence in batches of `max_diffs`, as if the batch had never
    ///   begun but for its revision, so lowering `max_diffs` gets past a batch too large for the sink, as one that times
    ///   out. A batch of no more diffs than `max_diffs` is sent again as it was.
    /// * If it is none, the sink cannot tell, and the batch is sent again as it was: it may have it.
    ///
    /// A discarded batch's revision is not given to another batch: the first batch after it skips it, as the commit
    /// that drops the journal records, so a crash does not undo it. Revisions only grow, and each names one batch, with
    /// one range of sequences, whether or not the sink committed it, so a sink that keeps something of a batch it
    /// failed by its revision, such as the part it wrote, never mistakes another batch for it. A sink must therefore
    /// accept a batch whose revision is more than one after its own.
    pub fn update<S: Sink>(
        &mut self,
        replication: &Replication,
        sink: &mut S,
        opts: &UpdateOpts,
    ) -> Result<UpdateStats, UpdateError<S::Error>> {
        let at = self.position()?;
        check_stream(at.url.as_deref(), at.sequence, at.timestamp, replication)?;
        let latest = match opts.until {
            Some(until) => until,
            None => replication.state()?.sequence,
        };
        if !self.pending && at.sequence >= latest {
            return Ok(UpdateStats {
                sequence: at.sequence.cast_signed(),
                ..UpdateStats::default()
            });
        }
        let applied = sink.applied().map_err(UpdateError::Sink)?;
        self.recover(replication, sink, applied, opts.max_diffs)?;
        let meta = self.meta()?;
        let mut total = UpdateStats {
            sequence: meta.position.sequence.cast_signed(),
            ..UpdateStats::default()
        };
        let (mut next, mut revision) = (meta.position.sequence + 1, meta.next);
        while next <= latest {
            if let Some(reason) = opts.stop.reason() {
                total.stopped = Some(reason);
                break;
            }
            let last = batch_end(next, latest, opts.max_diffs);
            let t = Instant::now();
            let batch = self.run(replication, sink, revision, next..=last, None)?;
            info!(
                revision,
                sequences = format!("{next}..={last}"),
                changes = batch.objects,
                moved_ways = batch.moved_ways,
                moved_relations = batch.moved_relations,
                secs = t.elapsed().as_secs_f32(),
                "applied a batch"
            );
            total.add(&batch);
            next = last + 1;
            revision += 1;
        }
        Ok(total)
    }

    /// Applies the diffs of `replication` one batch at a time, and keeps doing it as the stream grows, until the
    /// state is up to date with [`FollowOpts::once`], or a stop is asked for through [`FollowOpts::stop`]. Each batch
    /// is [`update`](Self::update)'s.
    ///
    /// A batch left half done, as after a crash or a sink's error, is finished or discarded first, as
    /// [`update`](Self::update) says, even when the stream has nothing newer, so the state is not
    /// [`pending`](Self::pending) when this returns without an error.
    ///
    /// A stop is looked at before each batch and while waiting, so a batch is always finished before the loop
    /// returns. [`UpdateStats::stopped`] says why a stop ended the loop, except for the time limit passing while the
    /// state is up to date, waiting for a newer diff: that is how a follow with a time limit ends when all went
    /// well, as `once` does.
    ///
    /// # Errors
    /// As [`update`](Self::update).
    pub fn follow<S: Sink>(
        &mut self,
        replication: &Replication,
        sink: &mut S,
        opts: &FollowOpts,
    ) -> Result<UpdateStats, UpdateError<S::Error>> {
        let sequence = self.position()?.sequence;
        let mut total = UpdateStats {
            sequence: sequence.cast_signed(),
            ..UpdateStats::default()
        };
        if self.pending {
            // A batch left half done may have nothing newer after it in the stream, so the loop would not update
            let finished = self.update(
                replication,
                sink,
                &UpdateOpts {
                    max_diffs: opts.max_diffs,
                    until: Some(sequence),
                    stop: opts.stop.clone(),
                },
            )?;
            total.add(&finished);
        }
        let followed = follow_with(replication, opts, total.sequence, |update| {
            self.update(replication, sink, update)
        })?;
        total.add(&followed);
        Ok(total)
    }

    /// Checks that the sink is where the state is, and finishes what an update left half done, if it did, or discards
    /// a batch the sink does not have that has more diffs than `max_diffs`.
    fn recover<S: Sink>(
        &mut self,
        replication: &Replication,
        sink: &mut S,
        applied: Option<Applied>,
        max_diffs: u64,
    ) -> Result<(), UpdateError<S::Error>> {
        let meta = self.meta()?;
        let revision = meta.position.revision;
        let has = sink_has(applied, &meta.position, meta.journal.as_ref())?;
        if !self.pending {
            return Ok(());
        }
        if self.store.stamp() < revision {
            // The batch is in `state.redb`; its locations were not committed in the node file
            let (changes, _) = read_diffs(replication, meta.first..=meta.position.sequence)?;
            set_locations(&mut self.store, &changes)?;
            self.store.commit(revision).map_err(StateStoreError::from)?;
            info!(revision, "brought the node file up to the state");
        }
        if let Some(journal) = meta.journal {
            // Only the journal is committed before the transaction is: the node file's changes are not, but an error
            // leaves them in this process's store
            for &(id, old) in &journal.old {
                put_location(&mut self.store, id, old)?;
            }
            let sequences = journal.first..=journal.last;
            if has == SinkHas::State && journal.last + 1 - journal.first > max_diffs.max(1) {
                self.crash_point(6)?;
                meta::discard_journal(&self.db, &journal)?;
                self.pending = false;
                info!(
                    revision = journal.revision,
                    sequences = format!("{sequences:?}"),
                    max_diffs,
                    "discarded an unfinished batch the sink does not have, to batch its diffs again"
                );
                self.crash_point(7)?;
                return Ok(());
            }
            info!(
                revision = journal.revision,
                sink_has_it = has == SinkHas::Batch,
                "ran an interrupted batch again"
            );
            self.run(
                replication,
                sink,
                journal.revision,
                sequences,
                Some((&journal, has == SinkHas::Batch)),
            )?;
        }
        self.pending = false;
        Ok(())
    }

    /// Applies the diffs `sequences` as revision `revision`, in the order [`update`](Self::update) describes. A batch
    /// run again after a crash has its `journal` already, and is not sent to the sink if it `has` it.
    fn run<S: Sink>(
        &mut self,
        replication: &Replication,
        sink: &mut S,
        revision: u64,
        sequences: RangeInclusive<u64>,
        again: Option<(&Journal, bool)>,
    ) -> Result<UpdateStats, UpdateError<S::Error>> {
        let t = Instant::now();
        let (changes, last_state) = read_diffs(replication, sequences.clone())?;
        let timestamp = last_state.map(|s| s.timestamp);
        let moved = moved_nodes(&self.store, &changes);
        // A damaged page reads as missing nodes: the journal would keep none for the nodes in it, and the sink would
        // see none. This fails the batch before it is journaled, whatever process found the damage; the sink checks
        // its own reads through the reader's contract
        self.store.check().map_err(StateStoreError::from)?;
        let (first, last) = sequences.clone().into_inner();
        if again.is_none() {
            let old = moved.iter().map(|m| (m.id, m.old)).collect();
            let journal = Journal {
                revision,
                first,
                last,
                old,
            };
            meta::write_journal(&self.db, &journal)?;
        }
        self.pending = true;
        self.crash_point(1)?;
        for m in &moved {
            put_location(&mut self.store, m.id, m.new)?;
        }
        self.crash_point(2)?;

        let txn = self.db.begin_write().map_err(StateStoreError::from)?;
        let written = write_batch(&txn, &changes, &moved, self.tags)?;
        let mut at = self.position()?;
        let previous = at.revision;
        at.revision = revision;
        at.sequence = last;
        at.timestamp = timestamp;
        meta::set_position(&txn, &at, first, previous)?;
        self.crash_point(3)?;
        if !again.is_some_and(|(_, has)| has) {
            let snapshot = WriteSnapshot::new(&txn);
            let reader = Reader {
                store: &self.store,
                snapshot: Snap::Write(&snapshot),
                tags: self.tags,
                undo: &[],
            };
            // The write transaction has not committed, so a read transaction sees the state before the batch
            let before = Reader {
                store: &self.store,
                snapshot: Snap::Read(Box::new(ReadSnapshot::new(
                    self.db.begin_read().map_err(StateStoreError::from)?,
                ))),
                tags: self.tags,
                undo: &moved,
            };
            sink.apply(&Batch {
                id: at.id,
                revision,
                sequences,
                timestamp,
                changes: &changes,
                moved_ways: &written.moved_ways,
                moved_relations: &written.moved_relations,
                before: &before,
                reader: &reader,
            })
            .map_err(UpdateError::Sink)?;
        }
        // A sink that read a damaged page without failing, as one that ignores the reader's errors does, fails the batch
        // here, before either side commits
        self.store.check().map_err(StateStoreError::from)?;
        self.crash_point(4)?;
        txn.commit().map_err(StateStoreError::from)?;
        self.crash_point(5)?;
        self.store.commit(revision).map_err(StateStoreError::from)?;
        self.pending = false;
        // The batch is whole, so a remote stream's cache needs its diffs no more, but the state file of the last, which
        // the next update checks the stream with; a failure leaves files, not wrong data
        if let Err(error) = replication.prune_before(last) {
            warn!(%error, sequence = last, "could not prune the diff cache");
        }
        debug!(
            secs = t.elapsed().as_secs_f32(),
            moved_nodes = moved.len(),
            "batch steps"
        );
        Ok(UpdateStats {
            batches: 1,
            diffs: last + 1 - first,
            objects: changes.len() as u64,
            moved_ways: written.moved_ways.len() as u64,
            moved_relations: written.moved_relations.len() as u64,
            sequence: last.cast_signed(),
            stopped: None,
        })
    }

    /// Fails as a crash after `step` would, if a test asked it to.
    #[cfg(test)]
    fn crash_point(&mut self, step: u8) -> Result<(), StateStoreError> {
        if self.crash_after == Some(step) {
            self.crash_after = None;
            return Err(StateStoreError::Injected(step));
        }
        Ok(())
    }

    #[cfg(not(test))]
    #[expect(
        clippy::unused_self,
        clippy::unnecessary_wraps,
        reason = "the same as the test build's"
    )]
    fn crash_point(&mut self, _step: u8) -> Result<(), StateStoreError> {
        Ok(())
    }
}

/// What a sink has of the state, from what it says it has applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SinkHas {
    /// The sink cannot tell.
    Unknown,
    /// The state as committed, without the batch a crash or an error left unfinished, if there is one.
    State,
    /// The unfinished batch.
    Batch,
}

/// What the sink has of the state at `at` and of its unfinished batch, from what it says it has applied; an error if
/// it follows another state, or is at neither the state's revision and sequence nor its unfinished batch's. The
/// sequence matters as well as the revision: copies of a state reach one revision at different sequences if their
/// batches are of different sizes.
pub(crate) fn sink_has(
    applied: Option<Applied>,
    at: &Position,
    journal: Option<&Journal>,
) -> Result<SinkHas, SinkCheckError> {
    let Some(applied) = applied else {
        return Ok(SinkHas::Unknown);
    };
    if applied.id != at.id {
        return Err(SinkCheckError::OfOtherState {
            sink: applied.id,
            state: at.id,
        });
    }
    let sink = (applied.revision, applied.sequence);
    if journal.is_some_and(|j| sink == (j.revision, j.last)) {
        Ok(SinkHas::Batch)
    } else if sink == (at.revision, at.sequence) {
        Ok(SinkHas::State)
    } else {
        Err(SinkCheckError::OutOfStep {
            sink: applied.revision,
            sink_sequence: applied.sequence,
            state: at.revision,
            state_sequence: at.sequence,
            journal: journal.map(|j| (j.revision, j.first..=j.last)),
        })
    }
}
