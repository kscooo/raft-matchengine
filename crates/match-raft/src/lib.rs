//! Raft consensus, segmented WAL storage, delayed-watermark Voting Follower state machine,
//! Learner roles, async Relay, ingress Batcher, and Multi-Raft networking.

pub mod batcher;
pub mod config;
pub mod multi_raft;
pub mod network;
pub mod relay;
pub mod state_machine;
pub mod storage;

pub use batcher::{BatcherConfig, BatcherError, CommandBatcher};
pub use config::{GroupId, MatchRaft, NodeId, TypeConfig};
pub use multi_raft::{
    GroupOptions, MarketGroupHandle, MultiRaftNode, StorageMode, wait_for_leader,
    wait_until_this_node_is_leader,
};
pub use network::memory::InMemoryRouter;
pub use network::tcp::{TcpRouter, spawn_tcp_server};
pub use relay::{DownstreamSink, MemoryDownstream, NoopDownstream, RelayConfig, spawn_relay};
pub use state_machine::{DownstreamBatch, MarketDataSink, MatchStateMachine, NodeRole};
pub use storage::{FlushObserver, MemLogStore, TracedLogStore, WalLogStore};
