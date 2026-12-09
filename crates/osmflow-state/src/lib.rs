#![doc = include_str!("../README.md")]

mod blocks;
mod builder;
mod error;
mod files;
mod follow;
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
pub mod varint;
mod write;

#[doc = "The version of osmflow this crate is built on, so users name `osmflow::osc::Replication`, `Timestamp`, `Location` and `MemberType` from the same one."]
pub use osmflow;

pub use crate::blocks::Snapshot;
pub use crate::builder::{ImportOpts, ImportStats, StateBuilder};
pub use crate::error::{StateError, UpdateError};
pub use crate::files::{random_id, remove_node_file};
pub use crate::follow::{FollowOpts, follow_with};
pub use crate::meta::Position;
pub use crate::pairs::{FillError, Pair, PairIndex};
pub use crate::position::{ReplicationStart, replication_start};
pub use crate::reader::{MemberRelation, NodeWay, Reader};
pub use crate::records::{Details, MemberRecord, NodeRecord, RelationRecord, WayRecord};
pub use crate::sink::{Batch, Sink};
pub use crate::state::{State, StateOpts};
#[cfg(feature = "signals")]
pub use crate::stop::{Signal, SignalError, SignalGuard};
pub use crate::stop::{Stop, StopReason};
pub use crate::update::{
    Changes, Edit, Moved, UpdateOpts, UpdateStats, batch_end, check_stream, moved_nodes,
    put_location, read_diffs, set_locations, way_pairs,
};
