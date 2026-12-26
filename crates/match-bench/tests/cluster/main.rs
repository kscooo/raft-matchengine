use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::ops::Deref;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::Duration;

use anyhow::{Result, ensure};
use match_core::MatchCommand::{self, AmendOrder, CancelOrder, PlaceLimit, PlaceMarket};
use match_core::RejectReason::{self, *};
use match_core::Side::{self, *};
use match_core::TimeInForce::{self, *};
use match_core::{
    ContractRules, Depth, MatchEvent, OrderBook, PublicMarketEvent, RaftPayload, RaftResponse,
};
use match_raft::NodeRole::{self, *};
use match_raft::config::{SnapshotData, SnapshotMeta};
use match_raft::metrics::GroupSnapshot;
use match_raft::network::{Lane, PeerInfo, Rpc};
use match_raft::{
    BatcherError, ContractGroupHandle, DeliveryFuture, DownstreamRecord, DownstreamSession,
    DownstreamSink, GroupOptions, GrpcRouter, MemoryDownstream, MultiRaftNode, RelayConfig,
    SnapshotSchedule, wait_for_leader,
};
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
        wait_until!(WAIT, $condition)
    };
    ($limit:expr, $condition:expr $(,)?) => {
        timeout($limit, async {
            while !($condition) {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect(stringify!($condition))
    };
}

mod books;
mod chaos;
mod election;
mod event_time;
mod fills;
mod groups;
mod invariants;
mod kafka;
mod large_snapshot;
mod listing;
mod market_data;
mod orders;
mod partial_commit;
mod process;
mod relay;
mod retries;
mod s3;
mod server;
mod shards;
mod snapshot;
mod transport;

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

fn amend(order_id: u64, user_id: u64, price: i64, qty: u64) -> MatchCommand {
    AmendOrder {
        order_id,
        user_id,
        price,
        qty,
    }
}

fn by_user(user: u64, mut cmd: MatchCommand) -> MatchCommand {
    match &mut cmd {
        PlaceLimit { user_id, .. }
        | PlaceMarket { user_id, .. }
        | CancelOrder { user_id, .. }
        | AmendOrder { user_id, .. } => *user_id = user,
    }
    cmd
}

fn at(time: u64, mut cmd: MatchCommand) -> MatchCommand {
    match &mut cmd {
        PlaceLimit { timestamp_ns, .. } | PlaceMarket { timestamp_ns, .. } => *timestamp_ns = time,
        CancelOrder { .. } | AmendOrder { .. } => {}
    }
    cmd
}

fn unix_ns() -> u64 {
    std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos() as u64
}

fn expected(commands: &[MatchCommand]) -> Vec<MatchEvent> {
    replay(1, commands)
}

fn replay(contract: u32, commands: &[MatchCommand]) -> Vec<MatchEvent> {
    let rules = two_books().remove(&contract).unwrap_or_default();
    let mut book = OrderBook::with_rules(contract, 64, rules);
    let mut events = vec![];
    for &cmd in commands {
        book.execute(cmd, &mut events);
    }
    events
}

fn untimed(mut events: Vec<MatchEvent>) -> Vec<MatchEvent> {
    for event in &mut events {
        let (MatchEvent::OrderAccepted { timestamp_ns, .. }
        | MatchEvent::OrderRejected { timestamp_ns, .. }
        | MatchEvent::TradeExecuted { timestamp_ns, .. }
        | MatchEvent::OrderCanceled { timestamp_ns, .. }
        | MatchEvent::OrderAmended { timestamp_ns, .. }) = event;
        assert!(std::mem::take(timestamp_ns) > 0);
    }
    events
}

fn delivered(mq: &MemoryDownstream) -> Vec<MatchEvent> {
    untimed(mq.snapshot_events())
}

fn reported(mq: &MemoryDownstream, contract: u32) -> Vec<MatchEvent> {
    let mut events = mq.snapshot_events();
    events.retain(|event| {
        let (MatchEvent::OrderAccepted { contract_id, .. }
        | MatchEvent::OrderRejected { contract_id, .. }
        | MatchEvent::TradeExecuted { contract_id, .. }
        | MatchEvent::OrderCanceled { contract_id, .. }
        | MatchEvent::OrderAmended { contract_id, .. }) = event;
        *contract_id == contract
    });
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
        MatchEvent::OrderAmended {
            order_id,
            price,
            qty,
            remaining,
            ..
        } => format!("amend {order_id} {qty}@{price} left {remaining}"),
    }
}

#[derive(Default)]
struct Placed(BTreeMap<u64, (u64, Side, i64)>);

impl Placed {
    fn check(&mut self, cmd: MatchCommand, events: &[MatchEvent]) {
        let (sender, placed) = match cmd {
            PlaceLimit {
                order_id,
                user_id,
                side,
                price,
                ..
            } => (user_id, Some((order_id, side, price))),
            PlaceMarket {
                order_id,
                user_id,
                side,
                ..
            } => (user_id, Some((order_id, side, 0))),
            CancelOrder { user_id, .. } | AmendOrder { user_id, .. } => (user_id, None),
        };
        if let Some((id, side, price)) = placed
            && !matches!(events, [MatchEvent::OrderRejected { .. }])
        {
            self.0.insert(id, (sender, side, price));
        }
        for event in events {
            let matches = match *event {
                MatchEvent::OrderAccepted {
                    order_id,
                    user_id,
                    side,
                    price,
                    ..
                } => self.0[&order_id] == (user_id, side, price),
                MatchEvent::OrderRejected { user_id, .. } => user_id == sender,
                MatchEvent::OrderCanceled {
                    order_id, user_id, ..
                }
                | MatchEvent::OrderAmended {
                    order_id, user_id, ..
                } => self.0[&order_id].0 == user_id,
                MatchEvent::TradeExecuted {
                    maker_order_id,
                    maker_user_id,
                    taker_order_id,
                    taker_user_id,
                    taker_side,
                    ..
                } => {
                    let [maker, taker] = [maker_order_id, taker_order_id].map(|id| self.0[&id]);
                    (maker.0, maker.1) == (maker_user_id, taker_side.opposite())
                        && (taker.0, taker.1) == (taker_user_id, taker_side)
                }
            };
            assert!(matches, "{cmd:?} {event:?}");
        }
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

type Levels = Vec<(i64, u128)>;

#[derive(Clone, Copy)]
struct Group<'a>(&'a ContractGroupHandle);

impl Deref for Group<'_> {
    type Target = ContractGroupHandle;

    fn deref(&self) -> &Self::Target {
        self.0
    }
}

impl Group<'_> {
    async fn try_on(self, contract: u32, cmd: MatchCommand) -> Result<RaftResponse, BatcherError> {
        let reply = timeout(WAIT, self.batcher.submit(contract, cmd)).await;
        reply.expect("no reply")
    }

    async fn on(self, contract: u32, cmd: MatchCommand) -> RaftResponse {
        self.try_on(contract, cmd).await.unwrap()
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

    fn hash(self) -> [u8; 32] {
        self.state_machine.state_hash()
    }

    fn depth(self, contract: u32) -> (Levels, Levels) {
        let Depth { bids, asks, .. } = self.state_machine.depth(contract).unwrap();
        let total = |side: Vec<_>| side.into_iter().map(|(price, qty, _)| (price, qty));
        (total(bids).collect(), total(asks).collect())
    }

    fn active(self) -> usize {
        self.state_machine.active_orders()
    }

    fn pending(self) -> usize {
        self.state_machine.pending_len()
    }

    fn applied(self) -> u64 {
        self.state_machine.last_applied_index()
    }

    fn watermark(self) -> u64 {
        self.state_machine.confirmed_watermark()
    }

    async fn confirm(self, index: u64) {
        wait_until!(self.watermark() == index);
    }

    async fn settle(self, nodes: &[MultiRaftNode]) {
        wait_until!(self.pending() == 0);
        let end = self.watermark();
        for n in nodes {
            let g = Group(n.group(self.group_id).unwrap());
            g.confirm(end).await;
            assert_eq!((g.pending(), g.hash()), (0, self.hash()), "{}", n.node_id);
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

    fn elect(self, enabled: bool) {
        self.raft.runtime_config().elect(enabled);
    }

    async fn leads(self) {
        let metrics = self.raft.metrics();
        wait_until!({
            let m = metrics.borrow_watched();
            let term = m.last_applied.map(|id| id.committed_leader_id().term);
            m.state.is_leader() && term == Some(m.current_term)
        });
    }
}

fn group(n: &MultiRaftNode) -> Group<'_> {
    Group(n.groups.values().next().unwrap())
}

fn groups<const N: usize>(nodes: &[MultiRaftNode; N]) -> [Group<'_>; N] {
    nodes.each_ref().map(group)
}

async fn ring(all: &[Group<'_>]) -> [usize; 3] {
    let leader = wait_for_leader(&all[0].raft, WAIT).await.unwrap() as usize - 1;
    [leader, (leader + 1) % 3, (leader + 2) % 3]
}

fn stats(n: &MultiRaftNode) -> GroupSnapshot {
    group(n).metrics.snapshot()
}

fn builds(n: &MultiRaftNode) -> u64 {
    stats(n).snapshot_build_ns.count
}

fn two_books() -> BTreeMap<u32, ContractRules> {
    let mut contracts = BTreeMap::from([(7, ContractRules::default()), (8, Default::default())]);
    contracts.get_mut(&8).unwrap().tick_size = 5;
    contracts
}

async fn config_id(n: &MultiRaftNode) -> [u8; 32] {
    let (id, group_id) = (n.node_id, group(n).group_id);
    let info = (n.router).call(id, Lane::Replication, group_id, Rpc::PeerInfo, WAIT);
    let ((_, _, config_id), _): PeerInfo = info.await.unwrap();
    config_id
}

async fn write_batch(
    n: &MultiRaftNode,
    contract_id: u32,
    timestamp_ns: u64,
    commands: Vec<MatchCommand>,
) -> Vec<RaftResponse> {
    let batch = RaftPayload::Batch {
        contract_id,
        config_id: config_id(n).await,
        timestamp_ns,
        commands,
    };
    let committed = group(n).raft.client_write(batch).await.unwrap();
    committed.response().clone()
}

struct Peer {
    addr: SocketAddr,
    router: GrpcRouter,
    routes: BTreeMap<u64, SocketAddr>,
    cut: bool,
}

struct Net {
    dir: TempDir,
    s3: Option<match_raft::S3Snapshots>,
    peers: Mutex<BTreeMap<u64, Peer>>,
}

impl Net {
    fn new() -> Self {
        Self {
            dir: tempdir().unwrap(),
            s3: None,
            peers: Default::default(),
        }
    }

    fn with(endpoint: &s3::Endpoint) -> Self {
        Self {
            s3: Some(endpoint.client()),
            ..Self::new()
        }
    }

    fn opts(&self, role: NodeRole) -> GroupOptions {
        let contracts = [(1, ContractRules::default())].into();
        let mut opts = GroupOptions::new(1, contracts, role, self.dir.path());
        opts.s3_snapshots = self.s3.clone();
        opts.max_in_snapshot_log_to_keep = 1;
        opts.relay_config.watermark_batch_interval = 1;
        opts
    }

    fn file(&self, id: u64, name: &str) -> PathBuf {
        self.dir.path().join(format!("node-{id}-market-1/{name}"))
    }

    fn connect(&self, n: &MultiRaftNode, addr: SocketAddr) {
        let peer = Peer {
            addr,
            router: n.router.clone(),
            routes: BTreeMap::new(),
            cut: false,
        };
        self.peers.lock().insert(n.node_id, peer);
        self.reroute();
    }

    fn reroute(&self) {
        let dead = "127.0.0.1:1".parse().unwrap();
        let mut peers = self.peers.lock();
        let targets: Vec<_> = peers.iter().map(|(&id, p)| (id, p.addr, p.cut)).collect();
        for peer in peers.values_mut() {
            for &(id, addr, cut) in &targets {
                let addr = if cut || peer.cut { dead } else { addr };
                if peer.routes.insert(id, addr) != Some(addr) {
                    peer.router.add_peer(id, addr);
                }
            }
        }
    }

    fn isolate(&self, id: u64) {
        self.peers.lock().get_mut(&id).unwrap().cut = true;
        self.reroute();
    }

    fn heal(&self, id: u64) {
        self.peers.lock().get_mut(&id).unwrap().cut = false;
        self.reroute();
    }

    async fn serve(&self, n: &MultiRaftNode) {
        let (addr, _) = n.serve("127.0.0.1:0".parse().unwrap()).await.unwrap();
        self.connect(n, addr);
    }

    async fn join(
        &self,
        id: u64,
        opts: GroupOptions,
        sink: Arc<dyn DownstreamSink>,
    ) -> MultiRaftNode {
        let n = open(id, opts, sink).await;
        self.serve(&n).await;
        n
    }

    async fn start<const N: usize, S: DownstreamSink>(
        &self,
        roles: [NodeRole; N],
        configure: impl Fn(&mut GroupOptions),
        sink: impl Fn(usize) -> Arc<S>,
    ) -> [MultiRaftNode; N] {
        let mut nodes = Vec::new();
        for (i, role) in roles.into_iter().enumerate() {
            let mut opts = self.opts(role);
            configure(&mut opts);
            nodes.push(self.join(i as u64 + 1, opts, sink(i)).await);
        }
        bootstrap(&nodes, 1).await;
        nodes.try_into().ok().unwrap()
    }
}

fn plain(_: &mut GroupOptions) {}

fn node(id: u64) -> MultiRaftNode {
    MultiRaftNode::new(id, GrpcRouter::default())
}

async fn refused(n: &mut MultiRaftNode, opts: GroupOptions) -> String {
    let added = n.add_contract_group(opts, Some(MemoryDownstream::new()));
    format!("{:#}", added.await.err().expect("group accepted"))
}

async fn open(id: u64, opts: GroupOptions, sink: Arc<dyn DownstreamSink>) -> MultiRaftNode {
    let mut n = node(id);
    n.add_contract_group(opts, Some(sink)).await.unwrap();
    n
}

async fn bootstrap(nodes: &[MultiRaftNode], group_id: u32) {
    let peers = |voter: bool| {
        let chosen = nodes.iter().filter(|n| (group(n).role == Voter) == voter);
        chosen.map(|n| n.node_id).collect()
    };
    let started = nodes[0].bootstrap_group(group_id, peers(true), peers(false));
    started.await.unwrap();
}

async fn stop(nodes: impl IntoIterator<Item = MultiRaftNode>) {
    for n in nodes {
        n.shutdown().await;
    }
}

async fn finish(nodes: impl IntoIterator<Item = MultiRaftNode>, mq: &MemoryDownstream) {
    mq.assert_contiguous_no_gaps().unwrap();
    assert_eq!(mq.duplicate_event_count(), 0);
    stop(nodes).await;
}
