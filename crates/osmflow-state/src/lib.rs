#![doc = include_str!("../README.md")]

mod blocks;
mod builder;
mod cursor;
mod error;
mod files;
mod follow;
pub mod ids;
mod meta;
mod pairs;
mod position;
mod reader;
mod records;
mod sink;
pub mod sort;
mod state;
mod stop;
#[cfg(test)]
mod testing;
#[cfg(test)]
mod tests;
mod update;
mod write;

#[doc = "The version of osmflow this crate is built on, so users name `osmflow::osc::Replication`, `Timestamp`, `Location` and `MemberType` from the same one."]
pub use osmflow;

pub use crate::blocks::Snapshot;
pub use crate::builder::{ImportOpts, ImportStats, StateBuilder};
pub use crate::error::{StateStoreError, UpdateError};
pub use crate::files::{random_id, remove_node_file};
pub use crate::follow::{FollowOpts, follow_with};
pub use crate::meta::Position;
pub use crate::pairs::{Pair, PairIndex};
pub use crate::position::{ReplicationStart, replication_start};
pub use crate::reader::{MemberRelation, NodeWay, Reader};
pub use crate::records::{Details, MemberRecord, NodeRecord, RelationRecord, WayRecord};
pub use crate::sink::{Applied, Batch, Sink};
pub use crate::state::State;
#[cfg(feature = "signals")]
pub use crate::stop::{Signal, SignalError, SignalGuard};
pub use crate::stop::{Stop, StopReason};
pub use crate::update::{
    Changes, Edit, UpdateOpts, UpdateStats, batch_end, check_stream, read_diffs, set_locations,
    way_pairs,
};
