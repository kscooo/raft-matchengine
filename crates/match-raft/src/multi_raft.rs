use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::ops::RangeInclusive;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use match_api::proto::order_entry_server::OrderEntryServer;
use match_core::ContractId;
use openraft::async_runtime::WatchReceiver;
use openraft::{BasicNode, Config, SnapshotPolicy};
use raft_log::FlushMetrics;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};
use tonic::service::Routes;

use crate::batcher::{BatcherConfig, CommandBatcher};
use crate::config::{
    Directory, GroupId, LogId, MatchRaft, NodeId, NodeRole, ServedGroup, cluster_id,
    new_cluster_node,
};
use crate::market_data::market_data_service;
use crate::metrics::{GroupMetrics, GroupObserver};
use crate::network::{
    GroupNetwork, GrpcRouter, Lane, PeerInfo, Rpc, raft_service, spawn_grpc_server,
};
use crate::order_entry::OrderEntryService;
use crate::relay::{DownstreamSink, Outbox, RelayConfig, relay};
use crate::state_machine::MatchStateMachine;
use crate::storage::log::LogStore;
use crate::storage::s3::S3Snapshots;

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

pub fn check_groups(
    groups: impl IntoIterator<Item = (GroupId, RangeInclusive<ContractId>)>,
) -> Result<()> {
    let mut groups = Vec::from_iter(groups);
    groups.sort_by_key(|(_, range)| *range.start());
    let mut ids = BTreeSet::new();
    for (id, range) in &groups {
        ensure!(ids.insert(id), "duplicate group {id}");
        ensure!(
            !range.is_empty(),
            "the contract range of group {id} is empty"
        );
    }
    for pair in groups.windows(2) {
        let ((a, first), (b, second)) = (&pair[0], &pair[1]);
        ensure!(
            first.end() < second.start(),
            "groups {a} and {b} share contracts"
        );
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub struct GroupOptions {
    pub group_id: GroupId,
    pub role: NodeRole,
    pub contract_range: RangeInclusive<ContractId>,
    pub root_dir: PathBuf,
    pub s3_snapshots: Option<S3Snapshots>,
    pub install_snapshot_timeout_ms: u64,
    pub snapshot_schedule: Option<SnapshotSchedule>,
    pub max_in_snapshot_log_to_keep: u64,
    pub relay_config: RelayConfig,
    pub batcher_config: BatcherConfig,
    pub subscriber_backlog: usize,
}

impl GroupOptions {
    pub fn new(group_id: GroupId, role: NodeRole, root_dir: impl Into<PathBuf>) -> Self {
        Self {
            group_id,
            role,
            contract_range: 0..=ContractId::MAX,
            root_dir: root_dir.into(),
            s3_snapshots: None,
            install_snapshot_timeout_ms: 5_000,
            snapshot_schedule: Some(SnapshotSchedule::default()),
            max_in_snapshot_log_to_keep: 100,
            relay_config: RelayConfig::default(),
            batcher_config: BatcherConfig::default(),
            subscriber_backlog: 65_536,
        }
    }

    fn raft_config(&self) -> Result<Arc<Config>> {
        let config = Config {
            cluster_name: format!("group-{}", self.group_id),
            heartbeat_interval: 100,
            election_timeout_min: 300,
            election_timeout_max: 600,
            install_snapshot_timeout: self.install_snapshot_timeout_ms,
            snapshot_policy: SnapshotPolicy::Never,
            max_in_snapshot_log_to_keep: self.max_in_snapshot_log_to_keep,
            enable_elect: self.role == NodeRole::Voter,
            enable_pre_vote: Some(true),
            ..Default::default()
        };
        Ok(Arc::new(config.validate()?))
    }
}

pub struct ContractGroupHandle {
    pub node_id: NodeId,
    pub group_id: GroupId,
    pub role: NodeRole,
    pub raft: MatchRaft,
    pub state_machine: MatchStateMachine,
    pub batcher: CommandBatcher,
    pub metrics: Arc<GroupMetrics>,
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
    pub groups: BTreeMap<GroupId, ContractGroupHandle>,
    directory: Directory,
}

impl MultiRaftNode {
    pub fn new(node_id: NodeId, router: GrpcRouter) -> Self {
        Self {
            node_id,
            router,
            groups: BTreeMap::new(),
            directory: Default::default(),
        }
    }

    pub async fn serve(&self, bind_addr: SocketAddr) -> Result<(SocketAddr, JoinHandle<()>)> {
        let orders = self.order_entry(false);
        let services = raft_service(self.directory.clone()).add_service(orders);
        Ok(spawn_grpc_server(bind_addr, "Raft", services).await?)
    }

    pub async fn serve_orders(
        &self,
        bind_addr: SocketAddr,
    ) -> Result<(SocketAddr, JoinHandle<()>)> {
        let service = Routes::new(self.order_entry(true));
        Ok(spawn_grpc_server(bind_addr, "order entry", service).await?)
    }

    fn order_entry(&self, forwards: bool) -> OrderEntryServer<OrderEntryService> {
        OrderEntryServer::new(OrderEntryService {
            directory: self.directory.clone(),
            router: forwards.then(|| self.router.clone()),
        })
    }

    pub async fn serve_market_data(
        &self,
        bind_addr: SocketAddr,
    ) -> Result<(SocketAddr, JoinHandle<()>)> {
        let service = market_data_service(self.directory.contracts.clone());
        Ok(spawn_grpc_server(bind_addr, "market data", service).await?)
    }

    pub async fn add_contract_group(
        &mut self,
        opts: GroupOptions,
        downstream: Option<Arc<dyn DownstreamSink>>,
    ) -> Result<&ContractGroupHandle> {
        let (node_id, group_id, role) = (self.node_id, opts.group_id, opts.role);
        {
            let groups = self.directory.groups.read();
            let range = |(&id, group): (&GroupId, &ServedGroup)| (id, group.contract_range.clone());
            let added = (group_id, opts.contract_range.clone());
            check_groups(groups.iter().map(range).chain([added]))?;
        }
        let downstream = downstream.filter(|_| role == NodeRole::Voter);
        ensure!(
            role != NodeRole::Voter || downstream.is_some(),
            "voter requires an explicit downstream sink"
        );
        let raft_config = opts.raft_config()?;
        let observer = Arc::new(GroupObserver {
            node_id,
            group_id,
            metrics: Default::default(),
        });
        let metrics = observer.metrics.clone();
        let name = format!("node-{node_id}-market-{group_id}");
        let dir = opts.root_dir.join(name);
        let identity = (
            b"MATCH-WAL-4",
            node_id,
            group_id,
            role,
            &opts.contract_range,
        );
        let mut log = LogStore::open(&dir, &identity, metrics.clone())?;
        let (outbox, relay_rx) = Outbox::new(opts.relay_config, observer.clone());
        let sm = MatchStateMachine::new(
            observer.clone(),
            role,
            dir.join("snapshot.bin"),
            self.directory.contracts.clone(),
            downstream.is_some().then(|| outbox.clone()),
            opts.subscriber_backlog,
        );
        sm.load(&mut log, opts.s3_snapshots.as_ref()).await?;
        let network = GroupNetwork::new(self.router.clone(), observer);
        let raft = MatchRaft::build(node_id, raft_config, network, log.clone(), sm.clone()).await?;
        sm.attach_metrics(raft.metrics());

        let mut tasks = Vec::new();
        if let Some(sink) = downstream {
            let relay = relay(raft.clone(), relay_rx, sink, outbox.clone());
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
        let (batcher, writer) = CommandBatcher::spawn(
            raft.clone(),
            self.directory.contracts.clone(),
            opts.batcher_config,
            outbox,
        );
        tasks.push(writer);
        let served = ServedGroup {
            raft: raft.clone(),
            batcher: batcher.clone(),
            identity: (node_id, role),
            contract_range: opts.contract_range,
        };
        self.directory.groups.write().insert(group_id, served);
        let handle = ContractGroupHandle {
            node_id,
            group_id,
            role,
            raft,
            state_machine: sm,
            batcher,
            metrics,
            log,
            tasks,
        };
        Ok(self.groups.entry(group_id).or_insert(handle))
    }

    pub fn group(&self, group_id: GroupId) -> Option<&ContractGroupHandle> {
        self.groups.get(&group_id)
    }

    fn local_group(&self, group_id: GroupId) -> Result<&ContractGroupHandle> {
        let node_id = self.node_id;
        self.group(group_id)
            .with_context(|| format!("group {group_id} not found on node {node_id}"))
    }

    async fn check_peer(
        &self,
        g: &ContractGroupHandle,
        target: NodeId,
        voter: bool,
    ) -> Result<bool> {
        let ((id, role), initialized): PeerInfo = if target == self.node_id {
            ((g.node_id, g.role), g.raft.is_initialized().await?)
        } else {
            let (rpc, ttl) = (Rpc::PeerInfo, PEER_INFO_TIMEOUT);
            let peer = self
                .router
                .call(target, Lane::Replication, g.group_id, rpc, ttl);
            peer.await?
        };
        ensure!(id == target, "node {id} answers at the address of {target}");
        ensure!(
            !voter || role == NodeRole::Voter,
            "learner {target} cannot become a voter"
        );
        Ok(initialized)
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
            let initialized = self.check_peer(g, id, voters.contains(&id)).await?;
            ensure!(!initialized, "node {id} already belongs to a cluster");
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

    pub async fn add_learners(&self, group_id: GroupId, learners: BTreeSet<NodeId>) -> Result<()> {
        let g = self.local_group(group_id)?;
        let membership = g.raft.metrics().borrow_watched().membership_config.clone();
        let cluster = cluster_id(membership.membership()).context("group has no cluster yet")?;
        for id in learners {
            if membership.get_node(&id).is_none() {
                self.check_peer(g, id, false).await?;
                let node = BasicNode::new(&cluster);
                g.raft.add_learner(id, node, true).await?;
            }
        }
        Ok(())
    }

    pub async fn shutdown(self) {
        self.directory.groups.write().clear();
        for g in self.groups.into_values() {
            g.shutdown().await;
        }
        self.directory.contracts.write().clear();
    }
}

pub async fn wait_for_leader(raft: &MatchRaft, timeout: Duration) -> Result<NodeId> {
    let wait = raft.wait(Some(timeout));
    let ready = wait.metrics(
        |m| {
            let term = m.last_applied.map(|id| id.committed_leader_id().term);
            m.current_leader.is_some() && term == Some(m.current_term)
        },
        "leader ready",
    );
    ready.await?.current_leader.context("no leader")
}
