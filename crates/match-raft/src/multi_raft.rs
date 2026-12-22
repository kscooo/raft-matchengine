use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use match_core::{ContractId, ContractRules, MatchCommand, RaftResponse};
use match_telemetry::{Telemetry, WalFlushSummary, WriteTrace};
use openraft::async_runtime::WatchReceiver;
use openraft::{BasicNode, Config, ServerState, SnapshotPolicy};
use parking_lot::RwLock;
use tokio::task::JoinHandle;

use crate::batcher::{BatcherConfig, BatcherError, CommandBatcher};
use crate::config::{GroupId, MatchRaft, NodeId, TypeConfig};
use crate::network::grpc::{DispatchTable, DispatchTarget};
use crate::network::{GroupNetworkFactory, GroupRouter, ReplicationObserver};
use crate::relay::{Backlog, DownstreamSink, RelayConfig, RelaySender, spawn_relay};
use crate::state_machine::{MarketDataSink, MatchStateMachine, NodeRole};
use crate::storage::recovery::RecoveryLog;
use crate::storage::traced_log::AppendStartMap;
use crate::storage::{MemLogStore, S3Snapshots, TracedLogStore, WalLogStore};

mod schedule;
pub use schedule::SnapshotSchedule;

#[derive(Debug, Clone)]
pub enum StorageMode {
    Memory,
    Wal {
        root_dir: PathBuf,
        flush_batch_wait: Duration,
    },
}

#[derive(Debug, Clone)]
pub struct GroupOptions {
    pub group_id: GroupId,
    pub contracts: BTreeMap<ContractId, ContractRules>,
    pub role: NodeRole,
    pub storage: StorageMode,
    pub initial_pool_capacity: usize,
    pub heartbeat_interval_ms: u64,
    pub election_timeout_min_ms: u64,
    pub election_timeout_max_ms: u64,
    pub s3_snapshots: Option<S3Snapshots>,
    pub install_snapshot_timeout_ms: u64,
    pub snapshot_schedule: Option<SnapshotSchedule>,
    pub max_in_snapshot_log_to_keep: u64,
    pub relay_config: RelayConfig,
    pub batcher_config: BatcherConfig,
}

impl GroupOptions {
    pub fn default_for(contract_id: ContractId, role: NodeRole, storage: StorageMode) -> Self {
        Self::for_contracts(
            contract_id,
            role,
            storage,
            BTreeMap::from([(contract_id, ContractRules::default())]),
        )
    }

    pub fn for_contracts(
        group_id: GroupId,
        role: NodeRole,
        storage: StorageMode,
        contracts: BTreeMap<ContractId, ContractRules>,
    ) -> Self {
        Self {
            group_id,
            contracts,
            role,
            storage,
            initial_pool_capacity: 16_384,
            heartbeat_interval_ms: 100,
            election_timeout_min_ms: 300,
            election_timeout_max_ms: 600,
            s3_snapshots: None,
            install_snapshot_timeout_ms: 5_000,
            snapshot_schedule: Some(SnapshotSchedule::default()),
            max_in_snapshot_log_to_keep: 100,
            relay_config: RelayConfig::default(),
            batcher_config: BatcherConfig::default(),
        }
    }
}

pub struct ContractGroupHandle {
    pub node_id: NodeId,
    pub group_id: GroupId,
    pub contracts: BTreeMap<ContractId, ContractRules>,
    pub role: NodeRole,
    pub raft: MatchRaft,
    pub state_machine: MatchStateMachine,
    batchers: BTreeMap<ContractId, CommandBatcher>,
    wal_store: Option<WalLogStore<TypeConfig>>,
    bg_tasks: Vec<JoinHandle<()>>,
}

impl ContractGroupHandle {
    pub async fn submit(&self, cmd: MatchCommand) -> Result<RaftResponse, BatcherError> {
        if self.batchers.len() != 1 {
            return Err(BatcherError::InvalidContract);
        }
        self.batchers.values().next().unwrap().submit(cmd).await
    }

    pub fn batcher(&self, contract_id: ContractId) -> Option<&CommandBatcher> {
        self.batchers.get(&contract_id)
    }

    pub async fn submit_for(
        &self,
        contract_id: ContractId,
        cmd: MatchCommand,
    ) -> Result<RaftResponse, BatcherError> {
        self.batcher(contract_id)
            .ok_or(BatcherError::InvalidContract)?
            .submit(cmd)
            .await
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
        for h in &self.bg_tasks {
            h.abort();
        }
        for h in self.bg_tasks {
            let _ = h.await;
        }
        let _ = self.raft.shutdown().await;
        if let Some(wal) = self.wal_store {
            wal.wait_for_close().await;
        }
    }
}

pub struct MultiRaftNode<R: GroupRouter> {
    pub node_id: NodeId,
    pub router: R,
    pub telemetry: Arc<Telemetry>,
    pub trace: Arc<WriteTrace>,
    pub groups: BTreeMap<GroupId, ContractGroupHandle>,
    routes: BTreeMap<ContractId, GroupId>,
    pub dispatch_table: DispatchTable,
}

impl<R: GroupRouter> MultiRaftNode<R> {
    pub fn new(
        node_id: NodeId,
        router: R,
        telemetry: Arc<Telemetry>,
        trace: Arc<WriteTrace>,
    ) -> Self {
        Self {
            node_id,
            router,
            telemetry,
            trace,
            groups: BTreeMap::new(),
            routes: BTreeMap::new(),
            dispatch_table: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn add_contract_group(
        &mut self,
        opts: GroupOptions,
        downstream: Option<Arc<dyn DownstreamSink>>,
        md_sink: Option<MarketDataSink>,
    ) -> Result<&ContractGroupHandle> {
        let group_id = opts.group_id;
        anyhow::ensure!(
            !self.groups.contains_key(&group_id),
            "duplicate group {group_id}"
        );
        anyhow::ensure!(!opts.contracts.is_empty(), "empty group");
        for (contract, rules) in &opts.contracts {
            anyhow::ensure!(rules.valid(), "invalid rules for contract {contract}");
            anyhow::ensure!(
                !self.routes.contains_key(contract),
                "contract {contract} already assigned"
            );
        }
        anyhow::ensure!(
            opts.role != NodeRole::Voter || downstream.is_some(),
            "voter requires an explicit downstream sink"
        );
        if let Some(sink) = &downstream {
            for &contract in opts.contracts.keys() {
                anyhow::ensure!(
                    sink.supports(contract),
                    "downstream has no destination for contract {contract}"
                );
            }
        }
        anyhow::ensure!(
            opts.batcher_config.queue_capacity > 0
                && opts.batcher_config.max_batch_size > 0
                && opts.batcher_config.max_batch_wait < opts.batcher_config.max_queue_wait
                && !opts.relay_config.watermark_time_interval.is_zero()
                && opts.relay_config.max_record_bytes > 0
                && opts.relay_config.order_reject_bytes > 0
                && opts.relay_config.order_reject_bytes <= opts.relay_config.apply_stall_bytes,
            "invalid queue or relay limits"
        );
        anyhow::ensure!(
            opts.install_snapshot_timeout_ms > 0,
            "invalid snapshot timeout"
        );
        let schedule = opts
            .snapshot_schedule
            .filter(|_| opts.role == NodeRole::SnapshotLearner);
        if let Some(policy) = schedule {
            policy.validate()?;
        }
        let raft_cfg = Arc::new(
            Config {
                cluster_name: format!("group-{group_id}"),
                heartbeat_interval: opts.heartbeat_interval_ms,
                election_timeout_min: opts.election_timeout_min_ms,
                election_timeout_max: opts.election_timeout_max_ms,
                install_snapshot_timeout: opts.install_snapshot_timeout_ms,
                snapshot_policy: SnapshotPolicy::Never,
                max_in_snapshot_log_to_keep: opts.max_in_snapshot_log_to_keep,
                enable_elect: opts.role == NodeRole::Voter,
                enable_pre_vote: Some(true),
                ..Default::default()
            }
            .validate()?,
        );

        let backlog = Backlog::new(&opts.relay_config, self.telemetry.group(group_id));
        let (relay_tx, relay_rx) = if opts.role == NodeRole::Voter {
            let (tx, rx) = RelaySender::channel(backlog.clone());
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };

        let mut sm = MatchStateMachine::new(
            self.node_id,
            &opts,
            relay_tx,
            md_sink,
            self.telemetry.clone(),
            self.trace.clone(),
        );

        if opts.s3_snapshots.is_none()
            && let Some(hub) = self.router.snapshot_hub()
        {
            sm.publications = hub.channel(group_id);
        }
        let observer = Arc::new(ReplicationObserver {
            node_id: self.node_id,
            group_id,
            metrics: self.telemetry.group(group_id),
            trace: self.trace.clone(),
            pending: Default::default(),
        });
        let network = GroupNetworkFactory::new(self.router.clone(), observer.clone());
        let append_starts = AppendStartMap::new();

        let (raft, wal_store_opt) = match opts.storage {
            StorageMode::Memory => {
                let memory = MemLogStore::<TypeConfig>::default();
                sm.recovery_log = Some(RecoveryLog::Memory(memory.clone()));
                let log_store = TracedLogStore::new(
                    memory,
                    self.node_id,
                    group_id,
                    self.telemetry.clone(),
                    self.trace.clone(),
                    append_starts,
                    true,
                )
                .with_commits(sm.commits.clone());
                let raft =
                    openraft::Raft::build(self.node_id, raft_cfg, network, log_store, sm.clone())
                        .await?;
                (raft, None)
            }
            StorageMode::Wal {
                root_dir,
                flush_batch_wait,
            } => {
                let dir = root_dir.join(format!("node-{}-market-{group_id}", self.node_id));
                crate::storage::recovery::check_wal_identity(
                    &dir,
                    self.node_id,
                    group_id,
                    opts.role,
                    sm.config_id(),
                )?;
                let observer = append_starts.make_flush_observer(
                    self.node_id,
                    group_id,
                    self.telemetry.clone(),
                    self.trace.clone(),
                );
                let mut wal = WalLogStore::<TypeConfig>::open(
                    dir.join("wal").to_string_lossy().to_string(),
                    flush_batch_wait,
                )?
                .with_flush_observer(observer);
                let wal_clone = wal.clone();
                sm.recovery_log = Some(RecoveryLog::Wal(wal.clone()));
                sm.open_snapshot_file(
                    dir.join("snapshot.bin"),
                    &mut wal,
                    opts.s3_snapshots.as_ref(),
                )
                .await?;
                let log_store = TracedLogStore::new(
                    wal,
                    self.node_id,
                    group_id,
                    self.telemetry.clone(),
                    self.trace.clone(),
                    append_starts,
                    false,
                )
                .with_commits(sm.commits.clone());
                let raft =
                    openraft::Raft::build(self.node_id, raft_cfg, network, log_store, sm.clone())
                        .await?;
                (raft, Some(wal_clone))
            }
        };

        sm.attach_metrics(raft.metrics()).await;

        let mut bg_tasks = Vec::new();
        if let (Some(rx), Some(sink)) = (relay_rx, downstream) {
            bg_tasks.push(spawn_relay(
                raft.clone(),
                group_id,
                rx,
                sink,
                backlog.clone(),
                opts.relay_config,
                self.telemetry.clone(),
            ));
        }

        if let Some(policy) = schedule {
            bg_tasks.push(policy.spawn(raft.clone(), wal_store_opt.clone(), &sm));
        }
        raft.run();
        if let Some(exchange) = sm.start_exchange(raft.clone(), opts.s3_snapshots) {
            bg_tasks.push(exchange);
        }
        if wal_store_opt.is_some() {
            sm.recovery_log = None;
        }
        let (batchers, batcher_task) = CommandBatcher::spawn_group(
            raft.clone(),
            opts.contracts.keys().copied(),
            sm.config_id(),
            opts.batcher_config,
            self.telemetry.clone(),
            observer,
            backlog,
        );
        bg_tasks.push(batcher_task);
        for &contract_id in opts.contracts.keys() {
            self.routes.insert(contract_id, group_id);
        }

        self.dispatch_table.write().insert(
            group_id,
            Arc::new(DispatchTarget {
                raft: raft.clone(),
                snapshot_dir: sm.snapshot_dir(),
            }),
        );
        self.groups.insert(
            group_id,
            ContractGroupHandle {
                node_id: self.node_id,
                group_id,
                role: opts.role,
                raft,
                state_machine: sm,
                batchers,
                contracts: opts.contracts,
                wal_store: wal_store_opt,
                bg_tasks,
            },
        );

        Ok(self.groups.get(&group_id).expect("inserted"))
    }

    pub fn group(&self, group_id: GroupId) -> Option<&ContractGroupHandle> {
        self.groups.get(&group_id)
    }

    pub fn group_for(&self, contract_id: ContractId) -> Option<&ContractGroupHandle> {
        self.group(*self.routes.get(&contract_id)?)
    }

    pub async fn submit(
        &self,
        contract_id: ContractId,
        cmd: MatchCommand,
    ) -> Result<RaftResponse, BatcherError> {
        self.group_for(contract_id)
            .ok_or(BatcherError::InvalidContract)?
            .submit_for(contract_id, cmd)
            .await
    }

    async fn check_peer(&self, g: &ContractGroupHandle, target: NodeId, voter: bool) -> Result<()> {
        let (id, role, config_id) = if target == self.node_id {
            g.state_machine.peer_info()
        } else {
            self.router
                .peer_info(self.node_id, target, g.group_id)
                .await?
        };
        anyhow::ensure!(
            id == target && config_id == g.state_machine.config_id(),
            "group configuration mismatch for node {target}"
        );
        anyhow::ensure!(
            !voter || role == NodeRole::Voter,
            "learner {target} cannot become a voter"
        );
        Ok(())
    }

    pub async fn bootstrap_group(
        &self,
        group_id: GroupId,
        voters: BTreeMap<NodeId, BasicNode>,
        learners: BTreeMap<NodeId, BasicNode>,
    ) -> Result<()> {
        let g = self.groups.get(&group_id).ok_or_else(|| {
            anyhow::anyhow!("group {group_id} not found on node {}", self.node_id)
        })?;

        for &id in voters.keys() {
            anyhow::ensure!(!learners.contains_key(&id), "node {id} listed twice");
            self.check_peer(g, id, true).await?;
        }
        for &id in learners.keys() {
            self.check_peer(g, id, false).await?;
        }
        g.raft.initialize(voters).await?;
        wait_for_leader(&g.raft, Duration::from_secs(5)).await?;

        for (lid, node) in learners {
            g.raft.add_learner(lid, node, true).await?;
        }
        Ok(())
    }

    pub async fn change_membership(
        &self,
        group_id: GroupId,
        voters: BTreeSet<NodeId>,
    ) -> Result<()> {
        let g = self
            .groups
            .get(&group_id)
            .ok_or_else(|| anyhow::anyhow!("group {group_id} not found"))?;
        let current = g
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .voter_ids()
            .collect::<BTreeSet<_>>();
        for &id in voters.difference(&current) {
            self.check_peer(g, id, true).await?;
        }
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
