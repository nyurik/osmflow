//! The state: opening it, and applying replication diffs to it, a batch at a time.

use std::ops::RangeInclusive;
use std::path::Path;
use std::time::Instant;

use osmflow::AreaRules;
use osmflow::nodes::PagedStore;
use osmflow::nodes::prelude::*;
use osmflow::osc::Replication;
use redb::{Database, ReadableDatabase as _};
use tracing::{debug, info};

use crate::files::{ID_KEY, NODES_FILE, STATE_FILE};
use crate::meta::{self, FORMAT, Journal, Meta, Position};
use crate::reader::Snap;
use crate::write::write_batch;
use crate::{
    Batch, FollowOpts, Reader, Sink, StateError, UpdateError, UpdateOpts, UpdateStats, batch_end,
    check_stream, follow_with, moved_nodes, put_location, read_diffs, set_locations,
};

/// What a state keeps, chosen by the import.
#[derive(Debug, Clone)]
pub struct StateOpts {
    /// Whether to keep the tags and metadata of ways, relations and tagged nodes, which a consumer that only needs
    /// geometry does not. On by default. The version, time, changeset and user of an object are kept with its tags.
    pub tags: bool,
    /// Which closed ways are areas, for the ways' `area` flag. The flag is made when a way is written, so updates must
    /// use the rules the import used: [`State::with_area_rules`] gives them. [`AreaRules::default`] by default.
    pub area_rules: AreaRules,
}

impl Default for StateOpts {
    fn default() -> Self {
        Self {
            tags: true,
            area_rules: AreaRules::default(),
        }
    }
}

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
    area_rules: AreaRules,
    /// Whether a batch was begun and not finished, or finished in `state.redb` and not in the node file.
    pending: bool,
    #[cfg(test)]
    pub(crate) crash_after: Option<u8>,
}

impl State {
    /// Opens the state in `dir`, made by an import. Opening checks that the files are of one import and that none
    /// is ahead of the other; a batch cut short by a crash is finished by the next [`update`](Self::update).
    ///
    /// # Errors
    /// If a file is missing, an import did not finish, the files are of different imports or in another format, or
    /// another process or state has them open. An import again makes them.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, StateError> {
        let dir = dir.as_ref();
        let (db_path, nodes_path) = (dir.join(STATE_FILE), dir.join(NODES_FILE));
        for path in [&db_path, &nodes_path] {
            if !path.exists() {
                return Err(StateError::Missing(path.clone()));
            }
        }
        let db = Database::open(&db_path)?;
        let Some((format, meta)) = meta::read(&db)? else {
            return Err(StateError::Mismatch(format!(
                "the import into {} did not finish: import again",
                dir.display()
            )));
        };
        if format != FORMAT {
            return Err(StateError::Mismatch(format!(
                "{} has format {format}, but this osmflow-state reads {FORMAT}: import again",
                db_path.display()
            )));
        }
        let store = PagedStore::open(&nodes_path)?;
        let id = store.metadata().get(ID_KEY);
        if id != Some(&meta.position.id.to_le_bytes()[..]) {
            return Err(StateError::Mismatch(format!(
                "{} was not made with {}: import again",
                nodes_path.display(),
                db_path.display()
            )));
        }
        let stamp = store.stamp();
        if stamp > meta.position.revision {
            return Err(StateError::Mismatch(format!(
                "{} is at revision {stamp}, ahead of {}'s {}, as after restoring one of them from a backup: import \
                 again",
                nodes_path.display(),
                db_path.display(),
                meta.position.revision
            )));
        }
        Ok(Self {
            db,
            pending: meta.journal.is_some() || stamp < meta.position.revision,
            store,
            tags: meta.tags,
            area_rules: AreaRules::default(),
            #[cfg(test)]
            crash_after: None,
        })
    }

    /// Uses `rules` to tell which ways are areas in later updates. They must be the rules the import used, which the
    /// state does not keep.
    #[must_use]
    pub fn with_area_rules(mut self, rules: AreaRules) -> Self {
        self.area_rules = rules;
        self
    }

    fn meta(&self) -> Result<Meta, StateError> {
        meta::read(&self.db)?.map(|(_, meta)| meta).ok_or_else(|| {
            StateError::Mismatch("the state's meta is missing: import again".to_owned())
        })
    }

    /// Where the state is: its identity, its place in the replication stream, and its revision.
    ///
    /// # Errors
    /// If `state.redb` cannot be read.
    pub fn position(&self) -> Result<Position, StateError> {
        Ok(self.meta()?.position)
    }

    /// A consistent snapshot of the state, cheap to make; it can be read from any thread, and does not change when an
    /// update later does, which needs `&mut self`, so no reader lives through one.
    ///
    /// # Errors
    /// [`StateError::Interrupted`] if an update was cut short in the middle of a batch: [`update`](Self::update)
    /// finishes it. Or if `state.redb` cannot be read.
    pub fn reader(&self) -> Result<Reader<'_>, StateError> {
        if self.pending {
            return Err(StateError::Interrupted);
        }
        Ok(Reader {
            store: &self.store,
            snapshot: Snap::Read(self.db.begin_read()?),
            tags: self.tags,
        })
    }

    /// Applies the diffs of `replication` after the state's sequence, up to the stream's latest or
    /// [`UpdateOpts::until`], or until [`UpdateOpts::stop`] asks to stop, between batches, handing each batch to
    /// `sink`.
    ///
    /// A batch is kept in this order: the diffs are read and merged and a journal of the batch is committed; the new
    /// node locations are written; the new records are written in one `redb` transaction, not yet committed; the
    /// sink gets the batch, and reads from the transaction through [`Batch::reader`]; the transaction is committed;
    /// the node file is committed. A crash or an error before the transaction commits leaves the state before the
    /// batch, with the journal: the next update runs the batch again, after asking the sink whether it has it
    /// already. A crash between the two commits leaves the node file behind: the next update brings it up from the
    /// cached diffs.
    ///
    /// # Errors
    /// [`UpdateError::State`] if the stream is not the state's, a diff cannot be read, or the files fail;
    /// [`UpdateError::Sink`] if the sink fails, which is not kept.
    pub fn update<S: Sink>(
        &mut self,
        replication: &Replication,
        sink: &mut S,
        opts: &UpdateOpts,
    ) -> Result<UpdateStats, UpdateError<S::Error>> {
        let at = self.position()?;
        check_stream(
            "the state's",
            at.url.as_deref(),
            at.sequence,
            at.timestamp,
            replication,
        )?;
        self.recover(replication, sink)?;
        let mut at = self.position()?;
        let latest = match opts.until {
            Some(until) => until,
            None => replication.state()?.sequence,
        };
        let mut total = UpdateStats {
            sequence: at.sequence.cast_signed(),
            ..UpdateStats::default()
        };
        let mut next = at.sequence + 1;
        while next <= latest {
            if let Some(reason) = opts.stop.reason() {
                total.stopped = Some(reason);
                break;
            }
            let last = batch_end(next, latest, opts.max_diffs);
            let t = Instant::now();
            at.revision += 1;
            let batch = self.run(replication, sink, at.revision, next..=last, None)?;
            info!(
                revision = at.revision,
                sequences = format!("{next}..={last}"),
                changes = batch.rows,
                moved_ways = batch.moved_ways,
                moved_relations = batch.moved_relations,
                secs = t.elapsed().as_secs_f32(),
                "applied a batch"
            );
            total.add(&batch);
            next = last + 1;
        }
        Ok(total)
    }

    /// Applies the diffs of `replication` one batch at a time, and keeps doing it as the stream grows, until the
    /// state is up to date with [`FollowOpts::once`], or a stop is asked for through [`FollowOpts::stop`]. Each batch
    /// is [`update`](Self::update)'s; see [`follow_with`] for the loop.
    ///
    /// # Errors
    /// As [`update`](Self::update).
    pub fn follow<S: Sink>(
        &mut self,
        replication: &Replication,
        sink: &mut S,
        opts: &FollowOpts,
    ) -> Result<UpdateStats, UpdateError<S::Error>> {
        let sequence = self.position()?.sequence.cast_signed();
        follow_with(replication, opts, sequence, |update| {
            self.update(replication, sink, update)
        })
    }

    /// Finishes what an update left half done, if it did.
    fn recover<S: Sink>(
        &mut self,
        replication: &Replication,
        sink: &mut S,
    ) -> Result<(), UpdateError<S::Error>> {
        if !self.pending {
            return Ok(());
        }
        let meta = self.meta()?;
        let revision = meta.position.revision;
        if self.store.stamp() < revision {
            // The batch is in `state.redb`; its locations were not committed in the node file
            let (changes, _) = read_diffs(replication, meta.first..=meta.position.sequence)?;
            set_locations(&mut self.store, &changes)?;
            self.store.commit(revision).map_err(StateError::from)?;
            info!(revision, "brought the node file up to the state");
        }
        if let Some(journal) = meta.journal {
            for &(id, old) in &journal.old {
                put_location(&mut self.store, id, old)?;
            }
            let has = sink.applied().map_err(UpdateError::Sink)? == Some(journal.revision);
            info!(
                revision = journal.revision,
                sink_has_it = has,
                "ran an interrupted batch again"
            );
            let sequences = journal.first..=journal.last;
            self.run(
                replication,
                sink,
                journal.revision,
                sequences,
                Some((&journal, has)),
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
        let (first, last) = sequences.clone().into_inner();
        if again.is_none() {
            let old = moved.iter().map(|m| (m.id, m.old)).collect();
            let journal = Journal {
                revision,
                first,
                last,
                old,
            };
            meta::write_journal(&self.db, &journal).map_err(StateError::from)?;
        }
        self.pending = true;
        self.crash_point(1)?;
        for m in &moved {
            put_location(&mut self.store, m.id, m.new)?;
        }
        self.crash_point(2)?;

        let txn = self.db.begin_write().map_err(StateError::from)?;
        let written = write_batch(&txn, &changes, &moved, self.tags, &self.area_rules)
            .map_err(StateError::from)?;
        let mut at = self.position()?;
        at.revision = revision;
        at.sequence = last;
        at.timestamp = timestamp;
        meta::set_position(&txn, &at, first).map_err(StateError::from)?;
        self.crash_point(3)?;
        if !again.is_some_and(|(_, has)| has) {
            let reader = Reader {
                store: &self.store,
                snapshot: Snap::Write(&txn),
                tags: self.tags,
            };
            sink.apply(&Batch {
                revision,
                sequences,
                timestamp,
                changes: &changes,
                moved_ways: &written.moved_ways,
                moved_relations: &written.moved_relations,
                reader: &reader,
            })
            .map_err(UpdateError::Sink)?;
        }
        self.crash_point(4)?;
        txn.commit().map_err(StateError::from)?;
        self.crash_point(5)?;
        self.store.commit(revision).map_err(StateError::from)?;
        self.pending = false;
        debug!(
            secs = t.elapsed().as_secs_f32(),
            moved_nodes = moved.len(),
            "batch steps"
        );
        Ok(UpdateStats {
            batches: 1,
            diffs: last + 1 - first,
            rows: changes.len() as u64,
            moved_ways: written.moved_ways.len() as u64,
            moved_relations: written.moved_relations.len() as u64,
            sequence: last.cast_signed(),
            stopped: None,
        })
    }

    /// Fails as a crash after `step` would, if a test asked it to.
    #[cfg(test)]
    fn crash_point(&mut self, step: u8) -> Result<(), StateError> {
        if self.crash_after == Some(step) {
            self.crash_after = None;
            return Err(StateError::Injected(step));
        }
        Ok(())
    }

    #[cfg(not(test))]
    #[expect(
        clippy::unused_self,
        clippy::unnecessary_wraps,
        reason = "the same as the test build's"
    )]
    fn crash_point(&mut self, _step: u8) -> Result<(), StateError> {
        Ok(())
    }
}
