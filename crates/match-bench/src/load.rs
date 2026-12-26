use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

use anyhow::{Result, bail};
use futures::stream::poll_fn;
use match_api::proto::order_entry_client::OrderEntryClient;
use match_api::proto::order_reply::Result as Outcome;
use match_api::proto::{Failure, OrderReply, OrderRequest};
use match_api::{Executed, Wire};
use match_core::{ContractId, MatchCommand, OrderId, Side, TimeInForce, UserId};
use match_raft::metrics::LatencyHist;
use match_raft::{CommandBatcher, unix_ns};
use parking_lot::Mutex;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tokio::time::{Instant, interval_at, timeout_at};
use tonic::transport::Channel;

use crate::Args;

const MID_PRICE: i64 = 100_000;
const USERS: u64 = 10_000;

type Waiting = Arc<Mutex<HashMap<u64, oneshot::Sender<OrderReply>>>>;

pub struct Desk {
    requests: UnboundedSender<OrderRequest>,
    waiting: Waiting,
    sent: AtomicU64,
}

impl Desk {
    pub async fn open(client: &mut OrderEntryClient<Channel>) -> Result<Arc<Self>> {
        let (requests, mut queue) = unbounded_channel();
        let opened = client.submit(poll_fn(move |cx| queue.poll_recv(cx)));
        let mut replies = opened.await?.into_inner();
        let waiting = Waiting::default();
        let answered = waiting.clone();
        tokio::spawn(async move {
            while let Ok(Some(reply)) = replies.message().await {
                if let Some(caller) = answered.lock().remove(&reply.request_id) {
                    let _ = caller.send(reply);
                }
            }
            answered.lock().clear();
        });
        let sent = AtomicU64::new(0);
        Ok(Arc::new(Self {
            requests,
            waiting,
            sent,
        }))
    }

    async fn submit(&self, contract_id: ContractId, cmd: MatchCommand) -> Result<Executed> {
        let request_id = self.sent.fetch_add(1, Relaxed);
        let (caller, reply) = oneshot::channel();
        self.waiting.lock().insert(request_id, caller);
        self.requests.send(OrderRequest {
            request_id,
            contract_id,
            command: cmd.encode(),
        })?;
        match reply.await?.result {
            Some(Outcome::Executed(executed)) => {
                Ok(Wire::decode(executed).expect("known reject reason"))
            }
            failed => bail!("{failed:?}"),
        }
    }
}

#[derive(Clone)]
pub enum Target {
    Queue(CommandBatcher),
    Stream(Arc<Desk>),
}

impl Target {
    async fn submit(&self, contract: ContractId, cmd: MatchCommand) -> Result<Executed> {
        match self {
            Self::Queue(batcher) => {
                let executed = batcher.submit(contract, cmd).await;
                executed.map_err(|failure: Failure| anyhow::anyhow!("{failure:?}"))
            }
            Self::Stream(desk) => desk.submit(contract, cmd).await,
        }
    }
}

struct Worker {
    rng: StdRng,
    next_order_id: Arc<AtomicU64>,
    depth: usize,
    cross_pct: u32,
    resting: [VecDeque<(OrderId, UserId)>; 2],
}

impl Worker {
    fn next_command(&mut self) -> MatchCommand {
        let rng = &mut self.rng;
        let (side, sign) = match rng.gen_bool(0.5) {
            true => (Side::Bid, 1),
            false => (Side::Ask, -1),
        };
        let resting = &mut self.resting[side as usize];
        if resting.len() >= self.depth
            && rng.gen_bool(0.5)
            && let Some((order_id, user_id)) = resting.pop_front()
        {
            return MatchCommand::CancelOrder { order_id, user_id };
        }
        let order_id = self.next_order_id.fetch_add(1, Relaxed);
        let user_id = order_id % USERS + 1;
        let (tif, offset) = if rng.gen_range(0..100) < self.cross_pct {
            (TimeInForce::Ioc, rng.gen_range(5..=25))
        } else {
            resting.push_back((order_id, user_id));
            (TimeInForce::Gtc, -rng.gen_range(1..=200))
        };
        MatchCommand::PlaceLimit {
            order_id,
            user_id,
            side,
            price: MID_PRICE + sign * offset,
            qty: rng.gen_range(1..=20),
            tif,
            timestamp_ns: unix_ns(),
        }
    }
}

#[derive(Default)]
pub struct Counts {
    pub accepted: u64,
    pub trades: u64,
    pub rejected: BTreeMap<String, u64>,
    pub failed: u64,
    pub latency_ns: LatencyHist,
}

impl Counts {
    fn record(&mut self, result: Result<Executed>, latency: Duration) {
        match result {
            Err(_) => self.failed += 1,
            Ok(Executed {
                reject_reason: Some(reason),
                ..
            }) => *self.rejected.entry(format!("{reason:?}")).or_default() += 1,
            Ok(executed) => {
                self.accepted += 1;
                self.trades += u64::from(executed.trades);
                self.latency_ns.record(latency.as_nanos() as u64);
            }
        }
    }

    fn merge(&mut self, other: Self) {
        self.accepted += other.accepted;
        self.trades += other.trades;
        self.failed += other.failed;
        self.latency_ns.merge(other.latency_ns);
        for (reason, n) in other.rejected {
            *self.rejected.entry(reason).or_default() += n;
        }
    }
}

pub async fn run(targets: Vec<(ContractId, Target)>, args: &Args) -> (Counts, f64) {
    let ids: Vec<_> = targets
        .iter()
        .map(|_| Arc::new(AtomicU64::new(1)))
        .collect();
    let pace = args
        .rate
        .map(|rate| Duration::from_secs(1) * args.concurrency / rate);
    let start = Instant::now() + Duration::from_millis(100);
    let end = start + Duration::from_secs(args.duration_secs);
    let mut tasks = JoinSet::new();
    for i in 0..args.concurrency {
        let target = i as usize % targets.len();
        let mut worker = Worker {
            rng: StdRng::seed_from_u64(i.into()),
            next_order_id: ids[target].clone(),
            depth: args.depth,
            cross_pct: args.cross_pct,
            resting: Default::default(),
        };
        let (contract, target) = targets[target].clone();
        let first = start + pace.unwrap_or_default() * i / args.concurrency;
        let mut ticks = pace.map(|period| interval_at(first, period));
        tasks.spawn(async move {
            let mut counts = Counts::default();
            tokio::time::sleep_until(start).await;
            loop {
                if let Some(ticks) = &mut ticks {
                    let _ = timeout_at(end, ticks.tick()).await;
                }
                let submitted = Instant::now();
                if submitted >= end {
                    return counts;
                }
                let result = target.submit(contract, worker.next_command()).await;
                counts.record(result, submitted.elapsed());
            }
        });
    }
    let mut counts = Counts::default();
    while let Some(done) = tasks.join_next().await {
        counts.merge(done.expect("load worker"));
    }
    (counts, start.elapsed().as_secs_f64())
}
