use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use match_core::{ContractId, ContractRules, MatchCommand, RaftResponse};
use match_telemetry::{Telemetry, WalFlushSummary, WriteTrace};
use openraft::async_runtime::WatchReceiver;
use openraft::{BasicNode, Config, RaftMetrics, SnapshotPolicy};
use sha2::{Digest, Sha256};
use tokio::sync::mpsc::unbounded_channel;
use tokio::task::JoinHandle;

use crate::batcher::{BatcherConfig, BatcherError, CommandBatcher};
use crate::config::{GroupId, MatchRaft, NodeId, TypeConfig};
use crate::network::grpc::{DispatchTable, DispatchTarget};
use crate::network::{GroupNetwork, GroupRouter};
use crate::observer::GroupObserver;
use crate::relay::{Backlog, DownstreamSink, RelayConfig, RelaySender, relay};
use crate::state_machine::{MarketDataSink, MatchStateMachine, NodeRole};
use crate::storage::S3Snapshots;
use crate::storage::log::LogStore;

mod schedule;
pub use schedule::SnapshotSchedule;

const GROUP_CONFIG_VERSION: u32 = 5;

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
        let contracts = BTreeMap::from([(contract_id, ContractRules::default())]);
        Self::for_contracts(contract_id, role, storage, contracts)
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

    pub(crate) fn config_id(&self) -> [u8; 32] {
        let config = (GROUP_CONFIG_VERSION, self.group_id, &self.contracts);
        Sha256::digest(bincode::serialize(&config).expect("group config")).into()
    }

    fn raft_config(&self) -> Result<Arc<Config>> {
        let config = Config {
            cluster_name: format!("group-{}", self.group_id),
            heartbeat_interval: self.heartbeat_interval_ms,
            election_timeout_min: self.election_timeout_min_ms,
            election_timeout_max: self.election_timeout_max_ms,
            install_snapshot_timeout: self.install_snapshot_timeout_ms,
            snapshot_policy: SnapshotPolicy::Never,
            max_in_snapshot_log_to_keep: self.max_in_snapshot_log_to_keep,
            enable_elect: self.role == NodeRole::Voter,
            enable_pre_vote: Some(true),
            ..Default::default()
        };
        Ok(Arc::new(config.validate()?))
    }

    fn validate(&self) -> Result<()> {
        ensure!(!self.contracts.is_empty(), "empty group");
        for (contract, rules) in &self.contracts {
            ensure!(rules.valid(), "invalid rules for contract {contract}");
        }
        let batcher = &self.batcher_config;
        ensure!(
            batcher.queue_capacity > 0
                && batcher.max_batch_size > 0
                && batcher.max_batch_wait < batcher.max_queue_wait
                && self.relay_config.valid(),
            "invalid queue or relay limits"
        );
        ensure!(
            self.install_snapshot_timeout_ms > 0,
            "invalid snapshot timeout"
        );
        let schedule = self.schedule();
        ensure!(
            schedule.is_none_or(|schedule| schedule.valid()),
            "invalid snapshot schedule"
        );
        Ok(())
    }

    fn schedule(&self) -> Option<SnapshotSchedule> {
        self.snapshot_schedule
            .filter(|_| self.role == NodeRole::SnapshotLearner)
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
    log: LogStore,
    tasks: Vec<JoinHandle<()>>,
}

impl ContractGroupHandle {
    pub async fn submit(&self, cmd: MatchCommand) -> Result<RaftResponse, BatcherError> {
        let mut batchers = self.batchers.values();
        match (batchers.next(), batchers.next()) {
            (Some(only), None) => only.submit(cmd).await,
            _ => Err(BatcherError::InvalidContract),
        }
    }

    pub fn batcher(&self, contract_id: ContractId) -> Option<&CommandBatcher> {
        self.batchers.get(&contract_id)
    }

    pub async fn submit_for(
        &self,
        contract_id: ContractId,
        cmd: MatchCommand,
    ) -> Result<RaftResponse, BatcherError> {
        let batcher = self.batcher(contract_id);
        let batcher = batcher.ok_or(BatcherError::InvalidContract)?;
        batcher.submit(cmd).await
    }

    pub async fn wal_flush_summary(&self) -> Option<WalFlushSummary> {
        let m = self.log.flush_metrics().await?;
        Some(WalFlushSummary {
            append_count: m.write_request_count,
            write_count: m.batch_count,
            sync_count: m.sync_batch_count,
            write_bytes: m.write_bytes,
        })
    }

    pub async fn shutdown(self) {
        for task in &self.tasks {
            task.abort();
        }
        for task in self.tasks {
            let _ = task.await;
        }
        let _ = self.raft.shutdown().await;
        self.log.wait_for_close().await;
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
            dispatch_table: Default::default(),
        }
    }

    pub async fn add_contract_group(
        &mut self,
        opts: GroupOptions,
        downstream: Option<Arc<dyn DownstreamSink>>,
        md_sink: Option<MarketDataSink>,
    ) -> Result<&ContractGroupHandle> {
        let (node_id, group_id, role) = (self.node_id, opts.group_id, opts.role);
        ensure!(
            !self.groups.contains_key(&group_id),
            "duplicate group {group_id}"
        );
        for contract in opts.contracts.keys() {
            ensure!(
                !self.routes.contains_key(contract),
                "contract {contract} already assigned"
            );
        }
        let downstream = downstream.filter(|_| role == NodeRole::Voter);
        ensure!(
            role != NodeRole::Voter || downstream.is_some(),
            "voter requires an explicit downstream sink"
        );
        for &contract in opts.contracts.keys() {
            let supported = downstream.as_ref().is_none_or(|d| d.supports(contract));
            ensure!(
                supported,
                "downstream has no destination for contract {contract}"
            );
        }
        opts.validate()?;
        let raft_config = opts.raft_config()?;

        let config_id = opts.config_id();
        let observer = Arc::new(GroupObserver {
            node_id,
            group_id,
            telemetry: self.telemetry.clone(),
            metrics: self.telemetry.group(group_id),
            trace: self.trace.clone(),
            unsent_batch: Default::default(),
        });
        let (mut log, dir) = match &opts.storage {
            StorageMode::Memory => (LogStore::memory(observer.clone()), None),
            StorageMode::Wal {
                root_dir,
                flush_batch_wait,
            } => {
                let dir = root_dir.join(format!("node-{node_id}-market-{group_id}"));
                let identity = (b"MATCH-WAL-2", node_id, group_id, role, config_id);
                let log = LogStore::open(&dir, &identity, *flush_batch_wait, observer.clone())?;
                (log, Some(dir))
            }
        };
        let hub = self.router.snapshot_hub();
        let hub = hub.filter(|_| opts.s3_snapshots.is_none());
        let publications = hub.map_or_else(Default::default, |hub| hub.channel(group_id));
        let backlog = Backlog::new(opts.relay_config, observer.clone());
        let (tx, relay_rx) = unbounded_channel();
        let relay_tx = downstream.is_some().then(|| RelaySender {
            tx,
            backlog: backlog.clone(),
        });
        let mut sm = MatchStateMachine::new(
            &opts,
            observer.clone(),
            log.clone(),
            publications,
            relay_tx,
            md_sink,
        );
        if let Some(dir) = dir {
            let s3 = opts.s3_snapshots.as_ref();
            let path = dir.join("snapshot.bin");
            sm.open_snapshot_file(path, &mut log, s3).await?;
        }
        let network = GroupNetwork::new(self.router.clone(), observer.clone());
        let raft = MatchRaft::build(node_id, raft_config, network, log.clone(), sm.clone()).await?;
        sm.attach_metrics(raft.metrics());

        let mut tasks = Vec::new();
        if let Some(sink) = downstream {
            let relay = relay(raft.clone(), relay_rx, sink, backlog.clone());
            tasks.push(tokio::spawn(relay));
        }
        if let Some(schedule) = opts.schedule() {
            let run = schedule.run(raft.clone(), log.clone(), sm.snapshot_progress());
            tasks.push(tokio::spawn(run));
        }
        raft.run();
        tasks.extend(sm.start_exchange(raft.clone(), opts.s3_snapshots));
        sm.recovery_log = None;
        let contracts = opts.contracts.keys().copied();
        let (batchers, writer) = CommandBatcher::spawn_group(
            raft.clone(),
            contracts.clone(),
            config_id,
            opts.batcher_config,
            observer,
            backlog,
        );
        tasks.push(writer);
        self.routes.extend(contracts.map(|id| (id, group_id)));
        let target = DispatchTarget {
            raft: raft.clone(),
            snapshot_dir: sm.snapshot_dir(),
        };
        self.dispatch_table
            .write()
            .insert(group_id, Arc::new(target));
        let handle = ContractGroupHandle {
            node_id,
            group_id,
            role,
            raft,
            state_machine: sm,
            batchers,
            contracts: opts.contracts,
            log,
            tasks,
        };
        Ok(self.groups.entry(group_id).or_insert(handle))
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
        let group = self.group_for(contract_id);
        let group = group.ok_or(BatcherError::InvalidContract)?;
        group.submit_for(contract_id, cmd).await
    }

    fn local_group(&self, group_id: GroupId) -> Result<&ContractGroupHandle> {
        let node_id = self.node_id;
        self.group(group_id)
            .with_context(|| format!("group {group_id} not found on node {node_id}"))
    }

    async fn check_peer(&self, g: &ContractGroupHandle, target: NodeId, voter: bool) -> Result<()> {
        let local = g.state_machine.peer_info();
        let (id, role, config_id) = if target == self.node_id {
            local
        } else {
            let peer = self.router.peer_info(self.node_id, target, g.group_id);
            peer.await?
        };
        ensure!(
            id == target && config_id == local.2,
            "group configuration mismatch for node {target}"
        );
        ensure!(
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
        let g = self.local_group(group_id)?;
        for &id in voters.keys() {
            ensure!(!learners.contains_key(&id), "node {id} listed twice");
            self.check_peer(g, id, true).await?;
        }
        for &id in learners.keys() {
            self.check_peer(g, id, false).await?;
        }
        g.raft.initialize(voters).await?;
        wait_for_leader(&g.raft, Duration::from_secs(5)).await?;
        for (id, node) in learners {
            g.raft.add_learner(id, node, true).await?;
        }
        Ok(())
    }

    pub async fn change_membership(
        &self,
        group_id: GroupId,
        voters: BTreeSet<NodeId>,
    ) -> Result<()> {
        let g = self.local_group(group_id)?;
        let membership = g.raft.metrics().borrow_watched().membership_config.clone();
        let current: BTreeSet<_> = membership.voter_ids().collect();
        for &id in voters.difference(&current) {
            self.check_peer(g, id, true).await?;
        }
        g.raft.change_membership(voters, true).await?;
        Ok(())
    }

    pub async fn shutdown(self) {
        self.dispatch_table.write().clear();
        for g in self.groups.into_values() {
            g.shutdown().await;
        }
    }
}

async fn wait_ready(
    raft: &MatchRaft,
    timeout: Duration,
    ready: impl Fn(&RaftMetrics<TypeConfig>) -> bool + Send + Sync,
) -> Result<NodeId> {
    let applied = |m: &RaftMetrics<TypeConfig>| {
        m.last_applied
            .is_some_and(|id| id.committed_leader_id().term == m.current_term && id.index >= 1)
    };
    let wait = raft.wait(Some(timeout));
    let metrics = wait
        .metrics(|m| ready(m) && applied(m), "leader ready")
        .await?;
    metrics.current_leader.context("no leader")
}

pub async fn wait_for_leader(raft: &MatchRaft, timeout: Duration) -> Result<NodeId> {
    wait_ready(raft, timeout, |m| m.current_leader.is_some()).await
}

pub async fn wait_until_this_node_is_leader(raft: &MatchRaft, timeout: Duration) -> Result<()> {
    wait_ready(raft, timeout, |m| m.state.is_leader()).await?;
    Ok(())
}
