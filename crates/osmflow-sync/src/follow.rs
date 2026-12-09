//! Keeping a database current: updates in a loop that waits for newer diffs and stops when asked.

use std::error::Error;

use osmflow::osc::{OscError, Replication};
use osmflow_state::{FollowOpts, follow_with};

use crate::db::DbState;
use crate::{OpenMirror, SyncError, UpdateStats};

/// An error of [`OpenMirror::follow`]: the update's, or the one the caller's function returned.
#[derive(Debug, thiserror::Error)]
pub enum FollowError<E: Error + 'static> {
    /// Reading the stream or applying a batch failed.
    #[error(transparent)]
    Sync(#[from] SyncError),
    /// The function called after a batch failed. The batch itself was committed.
    #[error(transparent)]
    Batch(E),
}

impl<E: Error + 'static> From<OscError> for FollowError<E> {
    fn from(e: OscError) -> Self {
        Self::Sync(e.into())
    }
}

impl OpenMirror {
    /// Applies the diffs after the database's sequence one batch at a time, and keeps doing it as the stream grows,
    /// until the database is up to date with `once`, or a stop is asked for through [`FollowOpts::stop`].
    ///
    /// After each batch commits, `after_batch` gets the mirror, to read from it, and that batch's statistics: the
    /// place for work that follows the database, such as updating tables derived from it. A stop is looked at before
    /// each batch and while waiting, so the function always runs for a batch before the loop returns. An error from
    /// it ends the loop with [`FollowError::Batch`].
    ///
    /// The statistics returned add up the batches. [`UpdateStats::stopped`] says why a stop ended the loop, except
    /// for the time limit passing while the database is up to date, waiting for a newer diff: that is how a follow
    /// with a time limit ends when all went well, as `once` does.
    pub fn follow<E: Error + 'static>(
        &mut self,
        replication: &Replication,
        opts: &FollowOpts,
        mut after_batch: impl FnMut(&Self, &UpdateStats) -> Result<(), E>,
    ) -> Result<UpdateStats, FollowError<E>> {
        let sequence = DbState::read(&mut self.client)?.sequence;
        follow_with(replication, opts, sequence, |update| {
            let batch = self.update(replication, update)?;
            if batch.stopped.is_none() {
                after_batch(self, &batch).map_err(FollowError::Batch)?;
            }
            Ok(batch)
        })
    }
}
