use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use match_core::{MatchCommand, MatchEvent, OrderBook, Side, TimeInForce};
use match_raft::{
    ContractGroupHandle, DeliveryFuture, DownstreamRecord, DownstreamSession, DownstreamSink,
    GroupId, GroupOptions, InMemoryRouter, MemoryDownstream, MultiRaftNode, NodeRole, StorageMode,
    wait_for_leader, wait_until_this_node_is_leader,
};
use match_telemetry::{Telemetry, WriteTrace};
use openraft::{BasicNode, async_runtime::WatchReceiver};
use parking_lot::Mutex;
use tokio::time::{sleep, timeout};

const WAIT: Duration = Duration::from_secs(8);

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

fn by_user(user: u64, mut cmd: MatchCommand) -> MatchCommand {
    match &mut cmd {
        MatchCommand::PlaceLimit { user_id, .. }
        | MatchCommand::PlaceMarket { user_id, .. }
        | MatchCommand::CancelOrder { user_id, .. } => *user_id = user,
    }
    cmd
}

fn order(id: u64, side: Side) -> MatchCommand {
    limit(id, side, 100, 1, TimeInForce::Gtc)
}

fn limit(id: u64, side: Side, price: i64, qty: u64, tif: TimeInForce) -> MatchCommand {
    MatchCommand::PlaceLimit {
        order_id: id,
        user_id: id,
        side,
        price,
        qty,
        tif,
        timestamp_ns: id,
    }
}

fn expected(commands: &[MatchCommand]) -> Vec<MatchEvent> {
    let mut book = OrderBook::new(1, 64);
    let mut events = vec![];
    for &cmd in commands {
        book.execute(cmd, &mut events);
    }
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
}

impl DownstreamSink for Sink {
    fn open(self: Arc<Self>, _: GroupId) -> anyhow::Result<Box<dyn DownstreamSession>> {
        Ok(Session::boxed(move |record| {
            self.attempts.lock().push(record.first_log_index);
            !self.blocked.load(Ordering::SeqCst) && self.downstream.deliver(record).is_ok()
        }))
    }
}

struct Session<F> {
    deliver: F,
    failed: bool,
}

impl<F: FnMut(&DownstreamRecord) -> bool + Send + 'static> Session<F> {
    fn boxed(deliver: F) -> Box<dyn DownstreamSession> {
        Box::new(Self {
            deliver,
            failed: false,
        })
    }
}

impl<F: FnMut(&DownstreamRecord) -> bool + Send> DownstreamSession for Session<F> {
    fn send(&mut self, record: DownstreamRecord) -> DeliveryFuture {
        self.failed = self.failed || !(self.deliver)(&record);
        let failed = self.failed;
        Box::pin(async move {
            anyhow::ensure!(!failed, "delivery failed");
            Ok(())
        })
    }
}

fn node(id: u64, router: &InMemoryRouter) -> MultiRaftNode<InMemoryRouter> {
    MultiRaftNode::new(id, router.clone(), Telemetry::new(), WriteTrace::disabled())
}

async fn bootstrap(node: &MultiRaftNode<InMemoryRouter>) {
    node.bootstrap_group(
        1,
        BTreeMap::from([(1, BasicNode::new("n1"))]),
        BTreeMap::new(),
    )
    .await
    .unwrap();
}

async fn submit(g: &ContractGroupHandle, cmd: MatchCommand) -> u64 {
    timeout(WAIT, g.submit(cmd))
        .await
        .unwrap()
        .unwrap()
        .applied_log_index
}

fn wal(dir: &tempfile::TempDir, role: NodeRole) -> GroupOptions {
    let mut opts = GroupOptions::default_for(
        1,
        role,
        StorageMode::Wal {
            root_dir: dir.path().to_owned(),
            flush_batch_wait: Duration::ZERO,
        },
    );
    opts.max_in_snapshot_log_to_keep = 1;
    opts.relay_config.watermark_batch_interval = 1;
    opts
}

type TestNode = MultiRaftNode<InMemoryRouter>;

async fn start_pair(
    router: &InMemoryRouter,
    voter_opts: GroupOptions,
    learner_opts: GroupOptions,
    sink: Arc<dyn DownstreamSink>,
) -> (TestNode, TestNode) {
    let mut voter = node(1, router);
    let mut learner = node(2, router);
    let producer = learner
        .add_contract_group(learner_opts, None, None)
        .await
        .unwrap();
    router.register(2, 1, producer.raft.clone());
    voter
        .add_contract_group(voter_opts, Some(sink), None)
        .await
        .unwrap();
    bootstrap(&voter).await;
    voter
        .group(1)
        .unwrap()
        .raft
        .add_learner(2, BasicNode::new("n2"), true)
        .await
        .unwrap();
    (voter, learner)
}
