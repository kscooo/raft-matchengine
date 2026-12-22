use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::Duration;

use anyhow::{Result, ensure};
use match_core::MatchCommand::{self, CancelOrder, PlaceLimit, PlaceMarket};
use match_core::RejectReason::{self, *};
use match_core::Side::{self, *};
use match_core::TimeInForce::{self, *};
use match_core::{ContractRules, Depth, MatchEvent, OrderBook, RaftPayload, RaftResponse};
use match_raft::NodeRole::{self, *};
use match_raft::config::{SnapshotData, SnapshotMeta};
use match_raft::network::GroupRouter;
use match_raft::{
    BatcherError, ContractGroupHandle, DeliveryFuture, DownstreamRecord, DownstreamSession,
    DownstreamSink, GroupOptions, GrpcRouter, InMemoryRouter, MemoryDownstream, MultiRaftNode,
    SnapshotSchedule, StorageMode, spawn_grpc_server, wait_for_leader,
    wait_until_this_node_is_leader,
};
use match_telemetry::{Telemetry, WriteTrace};
use openraft::{BasicNode, async_runtime::WatchReceiver};
use parking_lot::Mutex;
use tempfile::{TempDir, tempdir};
use tokio::time::{sleep, timeout};

const WAIT: Duration = Duration::from_secs(8);
const VOTERS: [NodeRole; 3] = [Voter; 3];
const CLUSTER: [NodeRole; 4] = [Voter, Voter, Voter, SnapshotLearner];
const PAIR: [NodeRole; 2] = [Voter, SnapshotLearner];

macro_rules! wait_until {
    ($condition:expr) => {
        timeout(WAIT, async {
            while !($condition) {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect(stringify!($condition))
    };
}

mod election;
mod groups;
mod learners;
mod maker_limit;
mod matching;
mod open_orders;
mod partial_commit;
mod process;
mod relay;
mod retries;
mod s3;
mod snapshot;
mod stp;

type TestNode = MultiRaftNode<InMemoryRouter>;

fn place(order_id: u64, side: Side, price: i64, qty: u64, tif: TimeInForce) -> MatchCommand {
    PlaceLimit {
        order_id,
        user_id: order_id,
        side,
        price,
        qty,
        tif,
        timestamp_ns: order_id,
    }
}

fn gtc(id: u64, side: Side, price: i64, qty: u64) -> MatchCommand {
    place(id, side, price, qty, Gtc)
}

fn order(id: u64, side: Side) -> MatchCommand {
    gtc(id, side, 100, 1)
}

fn market(id: u64, side: Side, qty: u64, bps: u32, price_limit: Option<i64>) -> MatchCommand {
    PlaceMarket {
        order_id: id,
        user_id: id,
        side,
        qty,
        slippage_bps: bps,
        price_limit,
        timestamp_ns: id,
    }
}

fn cancel(order_id: u64, user_id: u64) -> MatchCommand {
    CancelOrder { order_id, user_id }
}

fn by_user(user: u64, mut cmd: MatchCommand) -> MatchCommand {
    match &mut cmd {
        PlaceLimit { user_id, .. } | PlaceMarket { user_id, .. } | CancelOrder { user_id, .. } => {
            *user_id = user
        }
    }
    cmd
}

fn at(time: u64, mut cmd: MatchCommand) -> MatchCommand {
    match &mut cmd {
        PlaceLimit { timestamp_ns, .. } | PlaceMarket { timestamp_ns, .. } => *timestamp_ns = time,
        CancelOrder { .. } => {}
    }
    cmd
}

fn unix_ns() -> u64 {
    std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos() as u64
}

fn expected(commands: &[MatchCommand]) -> Vec<MatchEvent> {
    let mut book = OrderBook::new(1, 64);
    let mut events = vec![];
    for &cmd in commands {
        book.execute(cmd, &mut events);
    }
    events
}

fn describe(event: MatchEvent) -> String {
    match event {
        MatchEvent::OrderAccepted {
            order_id,
            resting_qty,
            ..
        } => format!("accept {order_id} {resting_qty}"),
        MatchEvent::OrderRejected {
            order_id, reason, ..
        } => format!("reject {order_id} {reason:?}"),
        MatchEvent::TradeExecuted {
            maker_order_id,
            taker_order_id,
            price,
            qty,
            maker_remaining,
            ..
        } => {
            format!("trade {taker_order_id}x{maker_order_id} {qty}@{price} left {maker_remaining}")
        }
        MatchEvent::OrderCanceled {
            order_id,
            canceled_qty,
            reason,
            ..
        } => format!("cancel {order_id} {canceled_qty} {reason:?}"),
        MatchEvent::BookLevelDelta {
            side,
            price,
            total_qty,
            order_count,
            ..
        } => format!("{side:?} {price} {total_qty}/{order_count}"),
    }
}

fn trail(mq: &MemoryDownstream) -> Vec<String> {
    mq.snapshot_events().into_iter().map(describe).collect()
}

fn only(kind: &str, mq: &MemoryDownstream) -> Vec<String> {
    let mut events = trail(mq);
    events.retain(|event| event.starts_with(kind));
    events
}

struct Sink {
    downstream: Arc<MemoryDownstream>,
    blocked: AtomicBool,
    attempts: Mutex<Vec<u64>>,
}

impl Sink {
    fn new(downstream: Arc<MemoryDownstream>) -> Arc<Self> {
        Arc::new(Self {
            downstream,
            blocked: AtomicBool::new(false),
            attempts: Mutex::new(vec![]),
        })
    }

    fn block(&self, blocked: bool) {
        self.blocked.store(blocked, SeqCst);
    }

    async fn stuck_on(&self, index: u64) {
        wait_until!(self.attempts.lock().ends_with(&[index; 2]));
    }
}

impl DownstreamSink for Sink {
    fn open(self: Arc<Self>, _: u32) -> Result<Box<dyn DownstreamSession>> {
        Session::boxed(move |record| {
            self.attempts.lock().push(record.first_log_index);
            !self.blocked.load(SeqCst) && self.downstream.deliver(record).is_ok()
        })
    }
}

struct Session<F> {
    deliver: F,
    failed: bool,
}

impl<F: FnMut(&DownstreamRecord) -> bool + Send + 'static> Session<F> {
    fn boxed(deliver: F) -> Result<Box<dyn DownstreamSession>> {
        let failed = false;
        Ok(Box::new(Self { deliver, failed }))
    }
}

impl<F: FnMut(&DownstreamRecord) -> bool + Send> DownstreamSession for Session<F> {
    fn send(&mut self, record: DownstreamRecord) -> DeliveryFuture {
        self.failed = self.failed || !(self.deliver)(&record);
        let failed = self.failed;
        Box::pin(async move {
            ensure!(!failed, "delivery failed");
            Ok(())
        })
    }
}

#[derive(Clone, Copy)]
struct Group<'a>(&'a ContractGroupHandle);

impl Deref for Group<'_> {
    type Target = ContractGroupHandle;

    fn deref(&self) -> &Self::Target {
        self.0
    }
}

impl Group<'_> {
    async fn on(self, contract: u32, cmd: MatchCommand) -> RaftResponse {
        let reply = timeout(WAIT, self.submit_for(contract, cmd)).await;
        reply.unwrap().unwrap()
    }

    async fn check_on(
        self,
        contract: u32,
        cmd: MatchCommand,
        rejection: Option<RejectReason>,
        trades: u32,
    ) -> RaftResponse {
        let r = self.on(contract, cmd).await;
        let actual = (r.rejection, r.trades_executed);
        assert_eq!(actual, (rejection, trades), "{contract} {cmd:?}");
        r
    }

    async fn send(self, cmd: MatchCommand) -> u64 {
        self.on(1, cmd).await.applied_log_index
    }

    async fn check(self, cmd: MatchCommand, rejection: Option<RejectReason>, trades: u32) -> u64 {
        let r = self.check_on(1, cmd, rejection, trades).await;
        r.applied_log_index
    }

    async fn hash(self) -> [u8; 32] {
        self.state_machine.state_hash().await
    }

    async fn depth(self, contract: u32) -> Depth {
        self.state_machine.depth_for(contract, 5).await.unwrap()
    }

    async fn active(self) -> usize {
        self.state_machine.active_orders().await
    }

    async fn pending(self) -> usize {
        self.state_machine.pending_len().await
    }

    async fn applied(self) -> u64 {
        self.state_machine.last_applied_index().await
    }

    async fn booked(self) -> u64 {
        self.state_machine.book_applied_index().await
    }

    async fn watermark(self) -> u64 {
        self.state_machine.confirmed_watermark().await
    }

    async fn confirm(self, index: u64) {
        wait_until!(self.watermark().await == index);
    }

    async fn settle<R: GroupRouter>(self, nodes: &[MultiRaftNode<R>]) {
        let end = self.booked().await;
        for n in nodes {
            let g = Group(n.group(self.group_id).unwrap());
            g.confirm(end).await;
            assert_eq!((g.booked().await, g.pending().await), (end, 0));
            assert_eq!(g.hash().await, self.hash().await, "node {}", n.node_id);
        }
    }

    fn purged(self) -> Option<u64> {
        let metrics = self.raft.metrics();
        metrics.borrow_watched().purged.map(|id| id.index)
    }

    fn snapshot_index(self) -> Option<u64> {
        let metrics = self.raft.metrics();
        metrics.borrow_watched().snapshot.map(|id| id.index)
    }

    async fn trigger_snapshot(self) {
        self.raft.trigger().snapshot().await.unwrap();
    }

    async fn stored(self) -> Option<(SnapshotMeta, SnapshotData)> {
        let snapshot = self.raft.get_snapshot().await.unwrap();
        snapshot.map(|s| (s.meta, s.snapshot))
    }

    async fn publish_to(self, voter: Group<'_>, index: u64) {
        self.confirm(index).await;
        self.trigger_snapshot().await;
        wait_until!(voter.purged() >= Some(index));
    }

    async fn reconnect(self, target: u64) {
        let trigger = self.raft.trigger();
        trigger.reset_backoff([target]).await.unwrap();
    }

    async fn admit<R: GroupRouter>(self, learner: &MultiRaftNode<R>) {
        let (id, node) = (learner.node_id, BasicNode::new("learner"));
        self.raft.add_learner(id, node, true).await.unwrap();
    }

    fn elect(self, enabled: bool) {
        self.raft.runtime_config().elect(enabled);
    }

    async fn leads(self) {
        let ready = wait_until_this_node_is_leader(&self.raft, WAIT).await;
        ready.unwrap();
    }
}

fn group<R: GroupRouter>(n: &MultiRaftNode<R>) -> Group<'_> {
    Group(n.groups.values().next().unwrap())
}

fn groups<R: GroupRouter, const N: usize>(nodes: &[MultiRaftNode<R>; N]) -> [Group<'_>; N] {
    nodes.each_ref().map(group)
}

async fn ring(all: &[Group<'_>]) -> [usize; 3] {
    let leader = wait_for_leader(&all[0].raft, WAIT).await.unwrap() as usize - 1;
    [leader, (leader + 1) % 3, (leader + 2) % 3]
}

fn builds<R: GroupRouter>(n: &MultiRaftNode<R>) -> u64 {
    n.telemetry.snapshot_build_ns.snapshot().count
}

fn two_books() -> BTreeMap<u32, ContractRules> {
    let mut contracts = BTreeMap::from([(7, ContractRules::default()), (8, Default::default())]);
    contracts.get_mut(&8).unwrap().tick_size = 5;
    contracts
}

fn memory(role: NodeRole) -> GroupOptions {
    GroupOptions::default_for(1, role, StorageMode::Memory)
}

fn wal(dir: &TempDir, role: NodeRole) -> GroupOptions {
    let storage = StorageMode::Wal {
        root_dir: dir.path().to_owned(),
        flush_batch_wait: Duration::ZERO,
    };
    let mut opts = GroupOptions::default_for(1, role, storage);
    opts.max_in_snapshot_log_to_keep = 1;
    opts.relay_config.watermark_batch_interval = 1;
    opts
}

fn wal_s3(dir: &TempDir, role: NodeRole, endpoint: &s3::Endpoint) -> GroupOptions {
    let mut opts = wal(dir, role);
    opts.s3_snapshots = Some(endpoint.client());
    opts
}

fn node<R: GroupRouter>(id: u64, router: &R) -> MultiRaftNode<R> {
    MultiRaftNode::new(id, router.clone(), Telemetry::new(), WriteTrace::disabled())
}

async fn grpc_node(id: u64, router: &GrpcRouter) -> MultiRaftNode<GrpcRouter> {
    let n = node(id, router);
    let any = "127.0.0.1:0".parse().unwrap();
    let served = spawn_grpc_server(any, n.dispatch_table.clone()).await;
    router.add_peer(id, served.unwrap().0);
    n
}

async fn refused(n: &mut TestNode, opts: GroupOptions) -> String {
    let added = n.add_contract_group(opts, Some(MemoryDownstream::new()), None);
    format!("{:#}", added.await.err().expect("group accepted"))
}

async fn open(
    id: u64,
    router: &InMemoryRouter,
    opts: GroupOptions,
    sink: Arc<dyn DownstreamSink>,
) -> TestNode {
    let mut n = node(id, router);
    let sink = (opts.role == Voter).then_some(sink);
    n.add_contract_group(opts, sink, None).await.unwrap();
    n
}

fn register(n: &TestNode) {
    let g = group(n);
    n.router.register(n.node_id, g.group_id, g.raft.clone());
}

async fn join(
    id: u64,
    router: &InMemoryRouter,
    opts: GroupOptions,
    sink: Arc<dyn DownstreamSink>,
) -> TestNode {
    let n = open(id, router, opts, sink).await;
    register(&n);
    n
}

async fn leave(n: TestNode) {
    n.router.unregister_node(n.node_id);
    n.shutdown().await;
}

async fn bootstrap<R: GroupRouter>(nodes: &[MultiRaftNode<R>], group_id: u32) {
    let peers = |voter: bool| {
        let chosen = nodes.iter().filter(|n| (group(n).role == Voter) == voter);
        chosen
            .map(|n| (n.node_id, BasicNode::new("peer")))
            .collect()
    };
    let started = nodes[0].bootstrap_group(group_id, peers(true), peers(false));
    started.await.unwrap();
}

async fn start<const N: usize, S: DownstreamSink>(
    roles: [NodeRole; N],
    opts: impl Fn(NodeRole) -> GroupOptions,
    sink: impl Fn(usize) -> Arc<S>,
) -> (InMemoryRouter, [TestNode; N]) {
    let router = InMemoryRouter::default();
    let mut nodes = Vec::new();
    for (i, role) in roles.into_iter().enumerate() {
        nodes.push(join(i as u64 + 1, &router, opts(role), sink(i)).await);
    }
    bootstrap(&nodes, 1).await;
    (router, nodes.try_into().ok().unwrap())
}

async fn pair(rules: ContractRules) -> ([TestNode; 2], Arc<MemoryDownstream>) {
    let mq = MemoryDownstream::new();
    let opts = |role| GroupOptions {
        contracts: [(1, rules)].into(),
        ..memory(role)
    };
    let (_, nodes) = start(PAIR, opts, |_| mq.clone()).await;
    (nodes, mq)
}

async fn stop<R: GroupRouter>(nodes: impl IntoIterator<Item = MultiRaftNode<R>>) {
    for n in nodes {
        n.shutdown().await;
    }
}

async fn finish<R: GroupRouter>(
    nodes: impl IntoIterator<Item = MultiRaftNode<R>>,
    mq: &MemoryDownstream,
) {
    mq.assert_contiguous_no_gaps().unwrap();
    assert_eq!(mq.duplicate_event_count(), 0);
    stop(nodes).await;
}
