use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use match_core::{ContractId, ContractRules};
use openraft::async_runtime::WatchReceiver;
use openraft::{Config, RaftMetrics, SnapshotPolicy};
use raft_log::FlushMetrics;
use sha2::{Digest, Sha256};
use tokio::sync::mpsc::unbounded_channel;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};

use crate::batcher::{BatcherConfig, CommandBatcher};
use crate::config::{GroupId, LogId, MatchRaft, NodeId, TypeConfig, new_cluster_node};
use crate::market_data::{ServedContracts, market_data_service};
use crate::metrics::{GroupObserver, Telemetry};
use crate::network::{
    DispatchTable, GroupNetwork, GrpcRouter, Lane, PeerInfo, Rpc, raft_service, spawn_grpc_server,
};
use crate::relay::{Backlog, DownstreamSink, RelayConfig, RelaySender, relay};
use crate::state_machine::{MarketDataSink, MatchStateMachine, NodeRole};
use crate::storage::log::LogStore;
use crate::storage::s3::S3Snapshots;

const GROUP_CONFIG_VERSION: u32 = 6;
const PEER_INFO_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, Copy)]
pub struct SnapshotSchedule {
    pub wal_bytes: u64,
    pub max_interval: Duration,
}

impl Default for SnapshotSchedule {
    fn default() -> Self {
        Self {
            wal_bytes: 128 << 20,
            max_interval: Duration::from_secs(300),
        }
    }
}

impl SnapshotSchedule {
    async fn run(self, raft: MatchRaft, log: LogStore, replayed: Option<LogId>) {
        let metrics = raft.metrics();
        let poll = self.max_interval / 10;
        let poll = poll.clamp(Duration::from_millis(10), Duration::from_secs(1));
        let (mut requested, mut baseline) = (Instant::now(), 0);
        loop {
            sleep(poll).await;
            let (applied, snapshot) = {
                let m = metrics.borrow_watched();
                (m.last_applied, m.snapshot)
            };
            let written = log.flush_metrics().await.write_bytes;
            if applied > snapshot
                && (snapshot < replayed
                    || requested.elapsed() >= self.max_interval
                    || written - baseline >= self.wal_bytes)
            {
                if raft.trigger().snapshot().await.is_err() {
                    return;
                }
                (requested, baseline) = (Instant::now(), written);
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct GroupOptions {
    pub group_id: GroupId,
    pub contracts: BTreeMap<ContractId, ContractRules>,
    pub role: NodeRole,
    pub root_dir: PathBuf,
    pub wal_flush_wait: Duration,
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
    pub subscriber_backlog: usize,
}

impl GroupOptions {
    pub fn new(
        group_id: GroupId,
        contracts: BTreeMap<ContractId, ContractRules>,
        role: NodeRole,
        root_dir: impl Into<PathBuf>,
    ) -> Self {
        Self {
            group_id,
            contracts,
            role,
            root_dir: root_dir.into(),
            wal_flush_wait: Duration::ZERO,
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
            subscriber_backlog: 65_536,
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
                && self.relay_config.valid()
                && self.subscriber_backlog > 0,
            "invalid queue or relay limits"
        );
        ensure!(
            self.install_snapshot_timeout_ms > 0,
            "invalid snapshot timeout"
        );
        let schedule = self.snapshot_schedule;
        ensure!(
            schedule.is_none_or(|s| s.wal_bytes > 0 && !s.max_interval.is_zero()),
            "invalid snapshot schedule"
        );
        Ok(())
    }
}

pub struct ContractGroupHandle {
    pub node_id: NodeId,
    pub group_id: GroupId,
    pub contracts: BTreeMap<ContractId, ContractRules>,
    pub role: NodeRole,
    pub raft: MatchRaft,
    pub state_machine: MatchStateMachine,
    pub batcher: CommandBatcher,
    log: LogStore,
    tasks: Vec<JoinHandle<()>>,
}

impl ContractGroupHandle {
    pub async fn wal_metrics(&self) -> FlushMetrics {
        self.log.flush_metrics().await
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

pub struct MultiRaftNode {
    pub node_id: NodeId,
    pub router: GrpcRouter,
    pub telemetry: Arc<Telemetry>,
    pub groups: BTreeMap<GroupId, ContractGroupHandle>,
    routes: BTreeMap<ContractId, GroupId>,
    dispatch_table: DispatchTable,
    market_data: ServedContracts,
}

impl MultiRaftNode {
    pub fn new(node_id: NodeId, router: GrpcRouter) -> Self {
        Self {
            node_id,
            router,
            telemetry: Default::default(),
            groups: BTreeMap::new(),
            routes: BTreeMap::new(),
            dispatch_table: Default::default(),
            market_data: Default::default(),
        }
    }

    pub async fn serve(&self, bind_addr: SocketAddr) -> Result<(SocketAddr, JoinHandle<()>)> {
        let service = raft_service(self.dispatch_table.clone());
        Ok(spawn_grpc_server(bind_addr, "Raft", service).await?)
    }

    pub async fn serve_market_data(
        &self,
        bind_addr: SocketAddr,
    ) -> Result<(SocketAddr, JoinHandle<()>)> {
        let service = market_data_service(self.market_data.clone());
        Ok(spawn_grpc_server(bind_addr, "market data", service).await?)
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
        let downstream = downstream.filter(|_| role == NodeRole::Voter);
        ensure!(
            role != NodeRole::Voter || downstream.is_some(),
            "voter requires an explicit downstream sink"
        );
        for &contract in opts.contracts.keys() {
            ensure!(
                !self.routes.contains_key(&contract),
                "contract {contract} already assigned"
            );
            ensure!(
                downstream.as_ref().is_none_or(|d| d.supports(contract)),
                "downstream has no destination for contract {contract}"
            );
        }
        opts.validate()?;
        let raft_config = opts.raft_config()?;

        let config_id = opts.config_id();
        let observer = Arc::new(GroupObserver {
            node_id,
            group_id,
            metrics: self.telemetry.group(group_id),
            unsent_batch: Default::default(),
        });
        let dir = opts
            .root_dir
            .join(format!("node-{node_id}-market-{group_id}"));
        let identity = (b"MATCH-WAL-2", node_id, group_id, role, config_id);
        let metrics = observer.metrics.clone();
        let mut log = LogStore::open(&dir, &identity, opts.wal_flush_wait, metrics)?;
        let backlog = Backlog::new(opts.relay_config, observer.clone());
        let (tx, relay_rx) = unbounded_channel();
        let relay_tx = downstream.is_some().then(|| RelaySender {
            tx,
            backlog: backlog.clone(),
        });
        let md_sink = md_sink.filter(|_| role == NodeRole::MarketDataLearner);
        let opened =
            MatchStateMachine::open(&opts, &dir, observer.clone(), &mut log, relay_tx, md_sink);
        let sm = opened.await?;
        let network = GroupNetwork::new(self.router.clone(), observer.clone());
        let raft = MatchRaft::build(node_id, raft_config, network, log.clone(), sm.clone()).await?;
        sm.attach_metrics(raft.metrics());

        let mut tasks = Vec::new();
        if let Some(sink) = downstream {
            let relay = relay(raft.clone(), relay_rx, sink, backlog.clone());
            tasks.push(tokio::spawn(relay));
        }
        if role == NodeRole::SnapshotLearner
            && let Some(schedule) = opts.snapshot_schedule
        {
            let run = schedule.run(raft.clone(), log.clone(), sm.last_applied());
            tasks.push(tokio::spawn(run));
        }
        raft.run();
        if let Some(s3) = opts.s3_snapshots {
            let sm = sm.clone();
            tasks.push(match role {
                NodeRole::SnapshotLearner => tokio::spawn(sm.upload_snapshots(s3)),
                _ => tokio::spawn(sm.adopt_snapshots(raft.clone(), log.clone(), s3)),
            });
        }
        let contracts = opts.contracts.keys().copied();
        let (batcher, writer) = CommandBatcher::spawn(
            raft.clone(),
            contracts.clone(),
            config_id,
            opts.batcher_config,
            observer,
            backlog,
        );
        tasks.push(writer);
        self.routes
            .extend(contracts.clone().map(|id| (id, group_id)));
        self.dispatch_table.write().insert(group_id, raft.clone());
        let served = contracts.map(|id| (id, sm.clone()));
        self.market_data.write().extend(served);
        let handle = ContractGroupHandle {
            node_id,
            group_id,
            role,
            raft,
            state_machine: sm,
            batcher,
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

    fn local_group(&self, group_id: GroupId) -> Result<&ContractGroupHandle> {
        let node_id = self.node_id;
        self.group(group_id)
            .with_context(|| format!("group {group_id} not found on node {node_id}"))
    }

    async fn check_peer(&self, g: &ContractGroupHandle, target: NodeId, voter: bool) -> Result<()> {
        let local = g.state_machine.peer_info();
        let (id, role, config_id): PeerInfo = if target == self.node_id {
            local
        } else {
            let (rpc, ttl) = (Rpc::PeerInfo, PEER_INFO_TIMEOUT);
            let peer = self
                .router
                .call(target, Lane::Replication, g.group_id, rpc, ttl);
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
        voters: BTreeSet<NodeId>,
        learners: BTreeSet<NodeId>,
    ) -> Result<()> {
        let g = self.local_group(group_id)?;
        ensure!(voters.is_disjoint(&learners), "a node is listed twice");
        for &id in voters.union(&learners) {
            self.check_peer(g, id, voters.contains(&id)).await?;
        }
        let node = new_cluster_node();
        let voters: BTreeMap<_, _> = voters.into_iter().map(|id| (id, node.clone())).collect();
        g.raft.initialize(voters).await?;
        wait_for_leader(&g.raft, Duration::from_secs(5)).await?;
        for id in learners {
            g.raft.add_learner(id, node.clone(), true).await?;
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
        self.market_data.write().clear();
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
