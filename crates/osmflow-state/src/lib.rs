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
mod sort;
mod state;
mod stop;
#[cfg(test)]
mod tests;
mod update;
mod write;

#[doc = "The version of osmflow this crate is built on, so users name `osmflow::osc::Replication`, `Timestamp`, `Location` and `MemberType` from the same one."]
pub use osmflow;

pub use crate::builder::{ImportOpts, ImportStats, StateBuilder};
pub use crate::error::{
    DamageError, FilesError, SinkCheckError, StateStoreError, StreamError, UpdateError,
};
pub use crate::follow::FollowOpts;
pub use crate::meta::Position;
pub use crate::position::{ReplicationStart, replication_start};
pub use crate::reader::{LocationReader, MemberRelation, NodeWay, Reader};
pub use crate::records::{
    Details, MemberRecord, NodeRecord, RecordTags, RelationRecord, WayRecord,
};
pub use crate::sink::{Applied, Batch, Change, NodeVersion, Sink, WayVersion};
pub use crate::state::State;
#[cfg(feature = "signals")]
pub use crate::stop::{Signal, SignalError, SignalGuard};
pub use crate::stop::{Stop, StopReason};
pub use crate::update::{Changes, Edit, UpdateOpts, UpdateStats};
