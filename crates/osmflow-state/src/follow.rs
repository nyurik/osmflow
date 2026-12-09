//! Keeping data current: updates in a loop that waits for newer diffs and stops when asked.

use std::time::Duration;

use osmflow::osc::{OscError, Replication};

use crate::update::batch_end;
use crate::{Stop, StopReason, UpdateOpts, UpdateStats};

/// How to keep up with the replication stream.
#[derive(Debug, Clone)]
pub struct FollowOpts {
    /// The most diffs applied in one batch, as [`UpdateOpts::max_diffs`]; 60 by default.
    pub max_diffs: u64,
    /// How long to wait for a newer diff when up to date, 60 seconds by default. Unused with `once`.
    pub wait: Duration,
    /// Return when up to date instead of waiting for newer diffs.
    pub once: bool,
    /// Asks to stop; checked before each batch and while waiting.
    pub stop: Stop,
}

impl Default for FollowOpts {
    fn default() -> Self {
        Self {
            max_diffs: 60,
            wait: Duration::from_secs(60),
            once: false,
            stop: Stop::default(),
        }
    }
}

/// Applies the diffs after `sequence` one batch at a time with `update`, which applies the diffs of the
/// [`UpdateOpts`] it is given and returns what it applied, and keeps doing it as the stream grows, until the data is
/// up to date with [`FollowOpts::once`], or a stop is asked for through [`FollowOpts::stop`]. This is the loop of
/// [`State::follow`](crate::State::follow), for data kept some other way.
///
/// A stop is looked at before each batch and while waiting, so `update` always runs for a batch before the loop
/// returns. The statistics returned add up the batches. [`UpdateStats::stopped`] says why a stop ended the loop,
/// except for the time limit passing while the data is up to date, waiting for a newer diff: that is how a follow
/// with a time limit ends when all went well, as `once` does.
///
/// # Errors
/// If the stream's state cannot be read, or `update` fails.
pub fn follow_with<E: From<OscError>>(
    replication: &Replication,
    opts: &FollowOpts,
    sequence: i64,
    mut update: impl FnMut(&UpdateOpts) -> Result<UpdateStats, E>,
) -> Result<UpdateStats, E> {
    let mut total = UpdateStats {
        sequence,
        ..UpdateStats::default()
    };
    loop {
        // Up to date is looked at before the stop, so a time limit that passes during the last batch ends the loop as
        // up to date, as it does while waiting
        let next = total.sequence.cast_unsigned() + 1;
        let latest = replication.state()?.sequence;
        if latest < next {
            if opts.once {
                return Ok(total);
            }
            match opts.stop.wait(opts.wait) {
                None => continue,
                Some(StopReason::TimeLimit) => return Ok(total),
                Some(StopReason::Requested) => {
                    total.stopped = Some(StopReason::Requested);
                    return Ok(total);
                }
            }
        }
        let batch = update(&UpdateOpts {
            max_diffs: opts.max_diffs,
            until: Some(batch_end(next, latest, opts.max_diffs)),
            stop: opts.stop.clone(),
        })?;
        total.add(&batch);
        if batch.stopped.is_some() {
            return Ok(total);
        }
    }
}
