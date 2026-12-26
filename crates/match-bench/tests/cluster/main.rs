use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::ops::{Deref, RangeInclusive};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use anyhow::{Result, ensure};
use bytes::Bytes;
use futures::{FutureExt, future::join_all, future::ready};
use match_api::proto::Failure;
use match_api::{EventBatch, Executed};
use match_core::EventKind::{self, *};
use match_core::MatchCommand::{self, AmendOrder, CancelOrder, PlaceLimit, PlaceMarket};
use match_core::RejectReason::{self, *};
use match_core::Side::{self, *};
use match_core::TimeInForce::{self, *};
use match_core::{ContractRules, Depth, Level, MatchEvent, OrderBook};
use match_raft::NodeRole::{self, *};
use match_raft::metrics::GroupSnapshot;
use match_raft::{
    ContractGroupHandle, DownstreamSink, GroupOptions, GrpcRouter, MultiRaftNode, RaftPayload,
    Session, unix_ns, wait_for_leader,
};
use openraft::async_runtime::WatchReceiver;
use parking_lot::Mutex;
use tempfile::{TempDir, tempdir};
use tokio::time::{sleep, timeout};

const WAIT: Duration = Duration::from_secs(8);
const VOTERS: [NodeRole; 3] = [Voter; 3];
const CLUSTER: [NodeRole; 4] = [Voter, Voter, Voter, SnapshotLearner];
const PAIR: [NodeRole; 2] = [Voter, SnapshotLearner];

type Rules = BTreeMap<u32, ContractRules>;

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
mod groups;
mod kafka;
mod large_snapshot;
mod listing;
mod market_data;
mod orders;
mod partial_commit;
mod relay;
mod s3;
mod server;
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

fn ids(cmd: MatchCommand) -> (u64, u64) {
    let (PlaceLimit {
        order_id, user_id, ..
    }
    | PlaceMarket {
        order_id, user_id, ..
    }
    | AmendOrder {
        order_id, user_id, ..
    }
    | CancelOrder { order_id, user_id }) = cmd;
    (order_id, user_id)
}

fn at(time: u64, mut cmd: MatchCommand) -> MatchCommand {
    match &mut cmd {
        PlaceLimit { timestamp_ns, .. } | PlaceMarket { timestamp_ns, .. } => *timestamp_ns = time,
        CancelOrder { .. } | AmendOrder { .. } => {}
    }
    cmd
}

fn two_books() -> Rules {
    let coarse = ContractRules {
        tick_size: 5,
        ..Default::default()
    };
    [(7, ContractRules::default()), (8, coarse)].into()
}

fn replay(contract: u32, commands: &[MatchCommand]) -> Vec<MatchEvent> {
    let rules = two_books().remove(&contract).unwrap_or_default();
    let mut book = OrderBook::new(contract, rules);
    for &cmd in commands {
        let _ = book.execute(cmd);
    }
    book.state.events
}

fn expected(commands: &[MatchCommand]) -> Vec<MatchEvent> {
    replay(1, commands)
}

fn untimed(mut events: Vec<MatchEvent>) -> Vec<MatchEvent> {
    for event in &mut events {
        assert!(std::mem::take(&mut event.timestamp_ns) > 0);
    }
    events
}

fn describe(event: &MatchEvent) -> String {
    match event.kind {
        OrderAccepted {
            order_id,
            resting_qty,
            ..
        } => format!("accept {order_id} {resting_qty}"),
        OrderRejected {
            order_id, reason, ..
        } => format!("reject {order_id} {reason:?}"),
        TradeExecuted {
            maker_order_id,
            taker_order_id,
            price,
            qty,
            maker_remaining,
            ..
        } => {
            format!("trade {taker_order_id}x{maker_order_id} {qty}@{price} left {maker_remaining}")
        }
        OrderCanceled {
            order_id,
            canceled_qty,
            reason,
            ..
        } => format!("cancel {order_id} {canceled_qty} {reason:?}"),
        OrderAmended {
            order_id,
            price,
            qty,
            remaining,
            ..
        } => format!("amend {order_id} {qty}@{price} left {remaining}"),
    }
}

#[derive(Default)]
struct Store {
    events: BTreeMap<(u32, u64), MatchEvent>,
    duplicates: usize,
}

#[derive(Default)]
struct Mq {
    store: Arc<Mutex<Store>>,
    blocked: AtomicBool,
    attempts: Mutex<Vec<u64>>,
}

impl Mq {
    fn new() -> Arc<Self> {
        Arc::default()
    }

    fn split<const N: usize>(&self) -> [Arc<Self>; N] {
        [(); N].map(|_| {
            Arc::new(Self {
                store: self.store.clone(),
                ..Self::default()
            })
        })
    }

    fn block(&self, blocked: bool) {
        self.blocked.store(blocked, SeqCst);
    }

    async fn stuck_on(&self, index: u64) {
        wait_until!(self.attempts.lock().ends_with(&[index; 2]));
    }

    fn deliver(&self, payload: &[u8]) -> Result<()> {
        let batch = EventBatch::decode(payload)?;
        self.attempts.lock().push(batch.first_log_index);
        ensure!(!self.blocked.load(SeqCst), "delivery failed");
        let store = &mut *self.store.lock();
        for event in batch.events {
            let (contract, seq) = (event.contract_id, event.seq);
            let delivered = store.events.insert((contract, seq), event);
            store.duplicates += usize::from(delivered.is_some());
            assert!(delivered.is_none_or(|e| e == event), "resent event changed");
            let follows = seq == 1 || store.events.contains_key(&(contract, seq - 1));
            assert!(follows, "events of {contract} skipped before {seq}");
        }
        Ok(())
    }

    fn events(&self) -> Vec<MatchEvent> {
        self.store.lock().events.values().copied().collect()
    }

    fn of(&self, contract: u32) -> Vec<MatchEvent> {
        let mut events = self.events();
        events.retain(|event| event.contract_id == contract);
        events
    }

    fn untimed(&self) -> Vec<MatchEvent> {
        untimed(self.events())
    }

    fn trail(&self) -> Vec<String> {
        self.events().iter().map(describe).collect()
    }

    fn only(&self, kind: &str) -> Vec<String> {
        let mut events = self.trail();
        events.retain(|event| event.starts_with(kind));
        events
    }
}

impl DownstreamSink for Mq {
    fn open(self: Arc<Self>) -> Result<Session> {
        Ok(Box::new(move |payload| {
            Ok(ready(self.deliver(&payload)).boxed())
        }))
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
    async fn try_on(self, contract: u32, cmd: MatchCommand) -> Result<Executed, Failure> {
        let reply = timeout(WAIT, self.batcher.submit(contract, cmd)).await;
        reply.expect("no reply")
    }

    async fn on(self, contract: u32, cmd: MatchCommand) -> Executed {
        self.try_on(contract, cmd).await.unwrap()
    }

    async fn check_on(
        self,
        contract: u32,
        cmd: MatchCommand,
        rejection: Option<RejectReason>,
        trades: u32,
    ) -> Executed {
        let r = self.on(contract, cmd).await;
        let actual = (r.reject_reason, r.trades);
        assert_eq!(actual, (rejection, trades), "{contract} {cmd:?}");
        r
    }

    async fn send(self, cmd: MatchCommand) -> u64 {
        self.on(1, cmd).await.log_index
    }

    async fn check(self, cmd: MatchCommand, rejection: Option<RejectReason>, trades: u32) -> u64 {
        self.check_on(1, cmd, rejection, trades).await.log_index
    }

    async fn write(self, payload: RaftPayload) -> Vec<Executed> {
        let written = self.raft.client_write(payload).await.unwrap();
        written.response().clone()
    }

    async fn write_batch(
        self,
        contract_id: u32,
        timestamp_ns: u64,
        commands: Vec<MatchCommand>,
    ) -> Vec<Executed> {
        let batch = RaftPayload::Batch {
            contract_id,
            timestamp_ns,
            commands,
        };
        self.write(batch).await
    }

    fn hash(self) -> [u8; 32] {
        self.state_machine.state_hash()
    }

    fn depth(self, contract: u32) -> (Levels, Levels) {
        let Depth { bids, asks, .. } = self.state_machine.depth(contract).unwrap();
        let total = |side: Vec<Level>| side.iter().map(|l| (l.price, l.qty)).collect();
        (total(bids), total(asks))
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

    async fn stored(self) -> Option<Bytes> {
        let snapshot = self.raft.get_snapshot().await.unwrap();
        snapshot.map(|s| s.snapshot)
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

fn failed(n: &MultiRaftNode, failure: Failure) -> u64 {
    let failures = stats(n).failures;
    failures.get(failure.as_str_name()).copied().unwrap_or(0)
}

fn builds(n: &MultiRaftNode) -> u64 {
    stats(n).snapshot_build_ns.count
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
    contracts: Rules,
    peers: Mutex<BTreeMap<u64, Peer>>,
}

impl Net {
    fn new() -> Self {
        Self {
            dir: tempdir().unwrap(),
            s3: None,
            contracts: [(1, ContractRules::default())].into(),
            peers: Default::default(),
        }
    }

    fn with(endpoint: &s3::Endpoint) -> Self {
        Self {
            s3: Some(endpoint.client()),
            ..Self::new()
        }
    }

    fn listing(self, contracts: Rules) -> Self {
        Self { contracts, ..self }
    }

    fn opts(&self, role: NodeRole) -> GroupOptions {
        let mut opts = GroupOptions::new(1, role, self.dir.path());
        opts.s3_snapshots = self.s3.clone();
        opts.max_in_snapshot_log_to_keep = 1;
        opts.relay_config.watermark_batch_interval = 1;
        opts
    }

    fn file(&self, id: u64, name: &str) -> PathBuf {
        self.dir.path().join(format!("node-{id}-market-1/{name}"))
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

    fn cut(&self, id: u64, cut: bool) {
        self.peers.lock().get_mut(&id).unwrap().cut = cut;
        self.reroute();
    }

    fn isolate(&self, id: u64) {
        self.cut(id, true);
    }

    fn heal(&self, id: u64) {
        self.cut(id, false);
    }

    async fn serve(&self, n: &MultiRaftNode) {
        let peer = Peer {
            addr: n.serve("127.0.0.1:0".parse().unwrap()).await.unwrap().0,
            router: n.router.clone(),
            routes: BTreeMap::new(),
            cut: false,
        };
        self.peers.lock().insert(n.node_id, peer);
        self.reroute();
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
        bootstrap(&nodes, 1, &self.contracts).await;
        nodes.try_into().ok().unwrap()
    }
}

fn plain(_: &mut GroupOptions) {}

fn manual(opts: &mut GroupOptions) {
    opts.snapshot_schedule = None;
}

fn node(id: u64) -> MultiRaftNode {
    MultiRaftNode::new(id, GrpcRouter::default())
}

async fn refused(n: &mut MultiRaftNode, opts: GroupOptions) -> String {
    let added = n.add_contract_group(opts, Some(Mq::new())).await;
    format!("{:#}", added.err().expect("group accepted"))
}

async fn open(id: u64, opts: GroupOptions, sink: Arc<dyn DownstreamSink>) -> MultiRaftNode {
    let mut n = node(id);
    n.add_contract_group(opts, Some(sink)).await.unwrap();
    n
}

async fn bootstrap(nodes: &[MultiRaftNode], group_id: u32, contracts: &Rules) {
    let all: Vec<_> = nodes
        .iter()
        .map(|n| Group(n.group(group_id).unwrap()))
        .collect();
    let peers = |voter: bool| {
        let chosen = all.iter().filter(|g| (g.role == Voter) == voter);
        chosen.map(|g| g.node_id).collect()
    };
    let started = nodes[0].bootstrap_group(group_id, peers(true), peers(false));
    started.await.unwrap();
    let leader = wait_for_leader(&all[0].raft, WAIT).await.unwrap();
    let leader = all[leader as usize - 1];
    for (&contract_id, rules) in contracts {
        let rules = rules.clone();
        let listed = leader.write(RaftPayload::List { contract_id, rules });
        assert_eq!(listed.await.len(), 1);
    }
    for g in all {
        wait_until!(
            contracts
                .keys()
                .all(|&id| g.state_machine.rules(id).is_some())
        );
    }
}

async fn stop(nodes: impl IntoIterator<Item = MultiRaftNode>) {
    for n in nodes {
        n.shutdown().await;
    }
}

async fn finish(nodes: impl IntoIterator<Item = MultiRaftNode>, mq: &Mq) {
    assert_eq!(mq.store.lock().duplicates, 0);
    stop(nodes).await;
}
