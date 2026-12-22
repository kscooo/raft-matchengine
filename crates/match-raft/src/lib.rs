pub mod batcher;
pub mod config;
pub mod multi_raft;
pub mod network;
mod observer;
pub mod relay;
pub mod state_machine;
pub mod storage;

pub use batcher::{BatcherConfig, BatcherError, CommandBatcher};
pub use config::{GroupId, MatchRaft, NodeId, TypeConfig};
pub use multi_raft::{
    ContractGroupHandle, GroupOptions, MultiRaftNode, SnapshotSchedule, StorageMode,
    wait_for_leader, wait_until_this_node_is_leader,
};
pub use network::grpc::{GrpcRouter, spawn_grpc_server};
pub use network::memory::InMemoryRouter;
pub use relay::{
    DeliveryFuture, DownstreamRecord, DownstreamSession, DownstreamSink, MemoryDownstream,
    NoopDownstream, RelayConfig,
};
pub use state_machine::{MarketDataSink, MatchStateMachine, NodeRole};
pub use storage::S3Snapshots;

fn invalid(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, error)
}
