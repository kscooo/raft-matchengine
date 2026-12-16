//! Multi-Raft node orchestration: hosts multiple market Raft groups on one node,
//! sharing a single transport router and unified heartbeat scheduling.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use match_core::{MarketId, MatchCommand, RaftResponse};
use match_telemetry::{Telemetry, WalFlushSummary, WriteTrace};
use openraft::async_runtime::WatchReceiver;
use openraft::{BasicNode, Config, ServerState, SnapshotPolicy};
use parking_lot::RwLock;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::batcher::{BatcherConfig, BatcherError, CommandBatcher};
use crate::config::{GroupId, MatchRaft, NodeId, TypeConfig};
use crate::network::{GroupNetworkFactory, GroupRouter};
use crate::relay::{DownstreamSink, NoopDownstream, RelayConfig, spawn_relay};
use crate::state_machine::{DownstreamBatch, MarketDataSink, MatchStateMachine, NodeRole};
use crate::storage::traced_log::AppendStartMap;
use crate::storage::{MemLogStore, TracedLogStore, WalLogStore};

/// Storage backend configuration per Raft group.
#[derive(Debug, Clone)]
pub enum StorageMode {
    Memory,
    Wal {
        root_dir: PathBuf,
        flush_batch_wait: Duration,
    },
}

/// Configuration for building a market Raft group on a node.
#[derive(Debug, Clone)]
pub struct GroupOptions {
    pub market_id: MarketId,
    pub role: NodeRole,
    pub storage: StorageMode,
    pub initial_pool_capacity: usize,
    pub heartbeat_interval_ms: u64,
    pub election_timeout_min_ms: u64,
    pub election_timeout_max_ms: u64,
    pub snapshot_logs_since_last: u64,
    pub max_in_snapshot_log_to_keep: u64,
    pub relay_channel_capacity: usize,
    pub relay_config: RelayConfig,
    pub batcher_config: BatcherConfig,
}

impl GroupOptions {
    pub fn default_for(market_id: MarketId, role: NodeRole, storage: StorageMode) -> Self {
        Self {
            market_id,
            role,
            storage,
            initial_pool_capacity: 16_384,
            heartbeat_interval_ms: 100,
            election_timeout_min_ms: 300,
            election_timeout_max_ms: 600,
            // Offload snapshot generation to SnapshotLearner by keeping a large threshold on Voters.
            snapshot_logs_since_last: match role {
                NodeRole::SnapshotLearner => 500,
                _ => 100_000,
            },
            max_in_snapshot_log_to_keep: 100,
            relay_channel_capacity: 4096,
            relay_config: RelayConfig::default(),
            batcher_config: BatcherConfig::default(),
        }
    }
}

/// Live handles for a single market Raft group hosted on a node.
pub struct MarketGroupHandle {
    pub node_id: NodeId,
    pub market_id: MarketId,
    pub role: NodeRole,
    pub raft: MatchRaft,
    pub state_machine: MatchStateMachine,
    pub batcher: CommandBatcher,
    wal_store: Option<WalLogStore<TypeConfig>>,
    bg_tasks: Vec<JoinHandle<()>>,
}

impl MarketGroupHandle {
    pub async fn submit(&self, cmd: MatchCommand) -> Result<RaftResponse, BatcherError> {
        self.batcher.submit(cmd).await
    }

    pub async fn wal_flush_summary(&self) -> Option<WalFlushSummary> {
        let wal = self.wal_store.as_ref()?;
        let m = wal.flush_metrics().await;
        Some(WalFlushSummary {
            append_count: m.write_request_count,
            write_count: m.batch_count,
            sync_count: m.sync_batch_count,
            write_bytes: m.write_bytes,
        })
    }

    pub async fn shutdown(self) {
        for h in self.bg_tasks {
            h.abort();
        }
        let _ = self.raft.shutdown().await;
    }
}

/// A Multi-Raft node hosting multiple market Raft groups over a shared `GroupRouter`.
pub struct MultiRaftNode<R: GroupRouter> {
    pub node_id: NodeId,
    pub router: R,
    pub telemetry: Arc<Telemetry>,
    pub trace: Arc<WriteTrace>,
    pub groups: BTreeMap<MarketId, MarketGroupHandle>,
    /// Shared map for TCP inbound dispatch when running over `TcpRouter`.
    pub dispatch_table: Arc<RwLock<HashMap<GroupId, MatchRaft>>>,
}

impl<R: GroupRouter> MultiRaftNode<R> {
    pub fn new(node_id: NodeId, router: R, telemetry: Arc<Telemetry>, trace: Arc<WriteTrace>) -> Self {
        Self {
            node_id,
            router,
            telemetry,
            trace,
            groups: BTreeMap::new(),
            dispatch_table: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Spawn and register a new market Raft group on this node.
    pub async fn add_market_group(
        &mut self,
        opts: GroupOptions,
        downstream: Option<Arc<dyn DownstreamSink>>,
        md_sink: Option<MarketDataSink>,
    ) -> Result<&MarketGroupHandle> {
        let market_id = opts.market_id;
        let raft_cfg = Arc::new(
            Config {
                cluster_name: format!("market-{market_id}"),
                heartbeat_interval: opts.heartbeat_interval_ms,
                election_timeout_min: opts.election_timeout_min_ms,
                election_timeout_max: opts.election_timeout_max_ms,
                snapshot_policy: SnapshotPolicy::LogsSinceLast(opts.snapshot_logs_since_last),
                max_in_snapshot_log_to_keep: opts.max_in_snapshot_log_to_keep,
                enable_pre_vote: Some(true),
                ..Default::default()
            }
            .validate()?,
        );

        let (relay_tx, relay_rx) = if opts.role == NodeRole::Voter {
            let (tx, rx) = mpsc::channel::<DownstreamBatch>(opts.relay_channel_capacity);
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };

        let sm = MatchStateMachine::new(
            self.node_id,
            market_id,
            opts.role,
            opts.initial_pool_capacity,
            relay_tx,
            md_sink,
            self.telemetry.clone(),
            self.trace.clone(),
        );

        let network = GroupNetworkFactory::new(self.router.clone(), self.node_id, market_id);
        let append_starts = AppendStartMap::new();

        let (raft, wal_store_opt) = match opts.storage {
            StorageMode::Memory => {
                let log_store = TracedLogStore::new(
                    MemLogStore::<TypeConfig>::default(),
                    self.node_id,
                    market_id,
                    self.telemetry.clone(),
                    self.trace.clone(),
                    append_starts,
                    true,
                );
                let raft = openraft::Raft::new(
                    self.node_id,
                    raft_cfg,
                    network,
                    log_store,
                    sm.clone(),
                )
                .await?;
                (raft, None)
            }
            StorageMode::Wal {
                root_dir,
                flush_batch_wait,
            } => {
                let dir = root_dir.join(format!("node-{}-market-{market_id}", self.node_id));
                let observer = append_starts.make_flush_observer(
                    self.node_id,
                    market_id,
                    self.telemetry.clone(),
                    self.trace.clone(),
                );
                let wal = WalLogStore::<TypeConfig>::open(
                    dir.to_string_lossy().to_string(),
                    flush_batch_wait,
                )?
                .with_flush_observer(observer);
                let wal_clone = wal.clone();
                let log_store = TracedLogStore::new(
                    wal,
                    self.node_id,
                    market_id,
                    self.telemetry.clone(),
                    self.trace.clone(),
                    append_starts,
                    false,
                );
                let raft = openraft::Raft::new(
                    self.node_id,
                    raft_cfg,
                    network,
                    log_store,
                    sm.clone(),
                )
                .await?;
                (raft, Some(wal_clone))
            }
        };

        sm.attach_metrics(raft.metrics()).await;

        let mut bg_tasks = Vec::new();
        if let Some(rx) = relay_rx {
            let sink = downstream.unwrap_or_else(|| Arc::new(NoopDownstream));
            bg_tasks.push(spawn_relay(
                raft.clone(),
                rx,
                sink,
                opts.relay_config,
                self.telemetry.clone(),
            ));
        }

        let (batcher, batcher_task) = CommandBatcher::spawn(
            raft.clone(),
            opts.batcher_config,
            self.telemetry.clone(),
            self.trace.clone(),
        );
        bg_tasks.push(batcher_task);

        self.dispatch_table.write().insert(market_id, raft.clone());
        self.groups.insert(
            market_id,
            MarketGroupHandle {
                node_id: self.node_id,
                market_id,
                role: opts.role,
                raft,
                state_machine: sm,
                batcher,
                wal_store: wal_store_opt,
                bg_tasks,
            },
        );

        Ok(self.groups.get(&market_id).expect("inserted"))
    }

    pub fn group(&self, market_id: MarketId) -> Option<&MarketGroupHandle> {
        self.groups.get(&market_id)
    }

    /// Initialize a cluster for `market_id` with voting members `voters`, then add non-voting `learners`.
    pub async fn bootstrap_market(
        &self,
        market_id: MarketId,
        voters: BTreeMap<NodeId, BasicNode>,
        learners: BTreeMap<NodeId, BasicNode>,
    ) -> Result<()> {
        let g = self
            .groups
            .get(&market_id)
            .ok_or_else(|| anyhow::anyhow!("market {market_id} not found on node {}", self.node_id))?;

        g.raft.initialize(voters).await?;
        wait_for_leader(&g.raft, Duration::from_secs(5)).await?;

        for (lid, node) in learners {
            g.raft.add_learner(lid, node, true).await?;
        }
        Ok(())
    }

    /// Promote existing learners or reconfigure voting membership for `market_id`.
    pub async fn change_membership(&self, market_id: MarketId, voters: BTreeSet<NodeId>) -> Result<()> {
        let g = self
            .groups
            .get(&market_id)
            .ok_or_else(|| anyhow::anyhow!("market {market_id} not found"))?;
        g.raft.change_membership(voters, true).await?;
        Ok(())
    }

    pub async fn shutdown(self) {
        self.dispatch_table.write().clear();
        for (_, g) in self.groups {
            g.shutdown().await;
        }
    }
}

/// Wait until a Raft instance elects a leader AND commits at least its initial blank log.
pub async fn wait_for_leader(raft: &MatchRaft, timeout: Duration) -> Result<NodeId> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let m = raft.metrics().borrow_watched().clone();
        if let Some(lid) = m.current_leader
            && m.last_applied
                .is_some_and(|id| id.committed_leader_id().term == m.current_term && id.index >= 1)
        {
            return Ok(lid);
        }
        if tokio::time::Instant::now() >= deadline {
            anyhow::bail!("timed out waiting for Raft leader election (metrics={m:?})");
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

/// Wait until this specific node becomes `ServerState::Leader` and commits its own term's blank log.
pub async fn wait_until_this_node_is_leader(raft: &MatchRaft, timeout: Duration) -> Result<()> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let m = raft.metrics().borrow_watched().clone();
        if m.state == ServerState::Leader
            && m.last_applied
                .is_some_and(|id| id.committed_leader_id().term == m.current_term && id.index >= 1)
        {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            anyhow::bail!("timed out waiting for node to become leader (metrics={m:?})");
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}
