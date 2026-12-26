pub mod batcher;
pub mod config;
mod directory;
pub mod market_data;
pub mod metrics;
pub mod multi_raft;
pub mod network;
pub mod order_entry;
pub mod relay;
pub mod state_machine;
mod storage {
    pub(crate) mod log;
    pub(crate) mod s3;
    pub(crate) mod snapshot;
}

pub use batcher::{BatcherConfig, BatcherError, CommandBatcher};
pub use config::{GroupId, MatchRaft, NodeId, TypeConfig};
pub use multi_raft::{
    ContractGroupHandle, GroupOptions, MultiRaftNode, SnapshotSchedule, wait_for_leader,
};
pub use network::GrpcRouter;
pub use relay::{
    DeliveryFuture, DownstreamRecord, DownstreamSession, DownstreamSink, MemoryDownstream,
    NoopDownstream, RelayConfig, Route, Routing,
};
pub use state_machine::{MatchStateMachine, NodeRole};
pub use storage::s3::S3Snapshots;

fn invalid(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, error)
}
