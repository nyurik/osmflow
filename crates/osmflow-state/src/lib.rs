//! A complete current copy of OpenStreetMap's topology in local files.

mod blocks;
mod error;
mod files;
mod follow;
mod pairs;
mod position;
pub mod sort;
mod stop;
mod update;
pub mod varint;

pub use crate::blocks::Snapshot;
pub use crate::error::StateError;
pub use crate::files::{random_id, remove_node_file};
pub use crate::follow::{FollowOpts, follow_with};
pub use crate::pairs::{FillError, Pair, PairIndex};
pub use crate::position::{ReplicationStart, replication_start};
#[cfg(feature = "signals")]
pub use crate::stop::{Signal, SignalError, SignalGuard};
pub use crate::stop::{Stop, StopReason};
pub use crate::update::{
    Changes, Edit, Moved, UpdateOpts, UpdateStats, batch_end, check_stream, moved_nodes,
    put_location, read_diffs, set_locations, way_pairs,
};
