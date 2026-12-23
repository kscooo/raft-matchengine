pub mod batcher;
pub mod config;
pub mod market_data;
pub mod metrics;
pub mod multi_raft;
pub mod network;
pub mod relay;
pub mod state_machine;
mod storage {
    pub(crate) mod log;
    pub(crate) mod s3;
    pub(crate) mod snapshot;
}

pub use batcher::{BatcherConfig, BatcherError, CommandBatcher};
pub use config::{GroupId, MatchRaft, NodeId, TypeConfig};
pub use metrics::Telemetry;
pub use multi_raft::{
    ContractGroupHandle, GroupOptions, MultiRaftNode, SnapshotSchedule, wait_for_leader,
    wait_until_this_node_is_leader,
};
pub use network::GrpcRouter;
pub use relay::{
    DeliveryFuture, DownstreamRecord, DownstreamSession, DownstreamSink, MemoryDownstream,
    NoopDownstream, RelayConfig,
};
pub use state_machine::{MarketDataSink, MatchStateMachine, NodeRole};
pub use storage::s3::S3Snapshots;

fn invalid(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, error)
}
