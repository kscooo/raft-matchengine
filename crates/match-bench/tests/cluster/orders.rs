use std::collections::BTreeSet;
use std::time::Instant;

use match_core::CancelReason;
use match_events::Wire;
use match_raft::order_entry::proto::order_entry_client::OrderEntryClient;
use match_raft::order_entry::proto::order_reply::Result as Outcome;
use match_raft::order_entry::proto::order_request::Command;
use match_raft::order_entry::proto::{self, Failure, OrderReply, OrderRequest};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tonic::Streaming;
use tonic::transport::{Channel, Endpoint};

use super::transport::Link;
use super::*;

pub(super) type Client = OrderEntryClient<Channel>;
type Executed = (Option<RejectReason>, u32, u64);

pub(super) struct Desk {
    requests: UnboundedSender<OrderRequest>,
    replies: Streaming<OrderReply>,
    sent: u64,
}

pub(super) async fn dial(n: &MultiRaftNode) -> Client {
    let bind = "127.0.0.1:0".parse().unwrap();
    let (addr, _) = n.serve_orders(bind).await.unwrap();
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    let endpoint = endpoint.initial_stream_window_size(1 << 16);
    Client::new(endpoint.connect().await.unwrap())
}

impl Desk {
    pub async fn open(client: &Client) -> Self {
        let (requests, mut queue) = unbounded_channel();
        let stream = futures::stream::poll_fn(move |cx| queue.poll_recv(cx));
        let opened = client.clone().submit(stream).await;
        Self {
            requests,
            replies: opened.unwrap().into_inner(),
            sent: 0,
        }
    }

    fn push_raw(&mut self, contract_id: u32, command: Option<Command>) -> u64 {
        self.sent += 1;
        let request = OrderRequest {
            request_id: self.sent,
            contract_id,
            command,
        };
        self.requests.send(request).unwrap();
        self.sent
    }

    pub fn push(&mut self, contract: u32, cmd: MatchCommand) -> u64 {
        self.push_raw(contract, Some(cmd.into()))
    }

    pub async fn reply(&mut self) -> (u64, Result<Executed, Failure>) {
        let reply = timeout(WAIT, self.replies.message()).await;
        let reply = reply.expect("no reply").unwrap().expect("stream ended");
        let result = match reply.result.unwrap() {
            Outcome::Executed(r) => {
                assert!(r.log_index > 0);
                let reason = Some(r.reject_reason).filter(|&reason| reason != 0);
                let reason = reason.map(|reason| RejectReason::decode(reason).unwrap());
                Ok((reason, r.trades, r.last_seq))
            }
            Outcome::Failed(failure) => Err(failure.try_into().unwrap()),
        };
        (reply.request_id, result)
    }

    pub async fn replies(&mut self, count: usize) -> BTreeMap<u64, Result<Executed, Failure>> {
        let mut replies = BTreeMap::new();
        for _ in 0..count {
            let (id, result) = self.reply().await;
            assert!(replies.insert(id, result).is_none(), "two replies to {id}");
        }
        replies
    }

    pub async fn ask(&mut self, contract: u32, cmd: MatchCommand) -> Result<Executed, Failure> {
        let id = self.push(contract, cmd);
        let (replied, result) = self.reply().await;
        assert_eq!(replied, id);
        result
    }
}

fn session(base: u64) -> Vec<MatchCommand> {
    let id = |n| base + n;
    let mut cmds = vec![
        gtc(id(1), Ask, 100, 50),
        gtc(id(2), Ask, 110, u64::MAX),
        place(id(3), Bid, 100, 5, PostOnly),
        place(id(4), Bid, 95, 5, PostOnly),
        place(id(5), Bid, 100, 60, Fok),
        place(id(6), Bid, 100, 20, Fok),
        place(id(7), Bid, 105, 40, Ioc),
        market(id(8), Bid, 7, 9999, None),
        market(id(9), Bid, 7, 9999, Some(105)),
        market(id(10), Ask, 2, 9999, Some(90)),
        gtc(id(2), Ask, 110, 1),
        cancel(id(2), id(1)),
        amend(id(99), id(99), 100, 1),
        gtc(id(11), Bid, 50, 1_000),
    ];
    cmds.extend((1..=300).map(|i| amend(id(11), id(11), 50 + i % 7, 1_000 + i as u64)));
    cmds.extend([
        amend(id(11), id(11), 60, 9),
        cancel(id(4), id(4)),
        cancel(id(2), id(2)),
        cancel(id(11), id(11)),
    ]);
    cmds
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_node_takes_every_command_and_runs_them_in_the_order_sent() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let roles = [Voter, Voter, Voter, MarketDataLearner];
    let configure = |opts: &mut GroupOptions| opts.contracts = two_books();
    let nodes = net.start(roles, configure, |_| mq.clone()).await;
    let mut books = [7, 8].map(|id| {
        let rules = two_books().remove(&id).unwrap();
        (id, OrderBook::with_rules(id, 64, rules), vec![])
    });
    for (n, node) in (0..).zip(&nodes) {
        let mut desk = Desk::open(&dial(node).await).await;
        let mut wanted = BTreeMap::new();
        for cmd in session(n * 1_000) {
            for (contract, book, events) in &mut books {
                let first = events.len();
                let trades = book.execute(cmd, events);
                let reason = match events[first..] {
                    [MatchEvent::OrderRejected { reason, .. }] => Some(reason),
                    _ => None,
                };
                let id = desk.push(*contract, cmd);
                wanted.insert(id, Ok((reason, trades, book.next_seq - 1)));
            }
        }
        assert_eq!(desk.replies(wanted.len()).await, wanted);
    }
    group(&nodes[0]).settle(&nodes).await;
    for (contract, _, events) in &books {
        assert_eq!(&untimed(reported(&mq, *contract)), events);
    }
    let reasons = only("reject", &mq);
    for reason in [
        "PostOnlyWouldCross",
        "Fok",
        "Duplicate",
        "Unauthorized",
        "NotFound",
    ] {
        assert!(reasons.iter().any(|r| r.contains(reason)), "{reason}");
    }
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failures_name_the_cause_and_only_unknown_outcomes_may_have_run() {
    let net = Net::new();
    let sink = Sink::new(MemoryDownstream::new());
    let mut nodes = vec![];
    for (id, role) in (1..).zip(PAIR) {
        let mut opts = net.opts(role);
        opts.relay_config.order_reject_bytes = 1;
        opts.batcher_config.queue_capacity = 2;
        opts.batcher_config.max_batch_size = 2;
        nodes.push(net.join(id, opts, sink.clone()).await);
    }
    let clients = [dial(&nodes[0]).await, dial(&nodes[1]).await];
    let mut desks = vec![];
    for client in &clients {
        let mut desk = Desk::open(client).await;
        assert_eq!(desk.ask(1, order(1, Ask)).await, Err(Failure::NoLeader));
        desks.push(desk);
    }
    bootstrap(&nodes, 1).await;
    let g = group(&nodes[0]);
    let mut next = 10;
    for desk in &mut desks {
        wait_until!(desk.ask(1, cancel(9, 9)).await.is_ok());
        assert_eq!(
            desk.ask(2, order(1, Ask)).await,
            Err(Failure::ContractNotListed)
        );
        let late = at(unix_ns() + 60_000_000_000, order(1, Ask));
        assert_eq!(desk.ask(1, late).await, Err(Failure::FutureTimestamp));
        let sideless = proto::PlaceMarket::default();
        let unset = proto::PlaceLimit {
            side: Bid.encode(),
            ..Default::default()
        };
        for command in [
            None,
            Some(Command::PlaceMarket(sideless)),
            Some(Command::PlaceLimit(unset)),
        ] {
            desk.push_raw(1, command);
            assert_eq!(desk.reply().await.1, Err(Failure::InvalidRequest));
        }

        for _ in 0..200 {
            next += 1;
            desk.push(1, cancel(next, next));
        }
        let replies = desk.replies(200).await;
        let busy = replies
            .values()
            .filter(|&r| *r == Err(Failure::Busy))
            .count();
        let ran = replies.values().filter(|r| r.is_ok()).count();
        assert!(busy > 0 && ran > 0 && busy + ran == 200, "{busy} {ran}");
        wait_until!(g.pending() == 0);

        sink.block(true);
        next += 1;
        let resting = next;
        assert!(desk.ask(1, order(resting, Ask)).await.is_ok());
        let refused = desk.ask(1, order(resting + 1, Ask)).await;
        assert_eq!(refused, Err(Failure::DownstreamLagging));
        let canceled = desk.ask(1, cancel(resting, resting)).await;
        assert!(matches!(canceled, Ok((None, 0, _))));
        sink.block(false);
        wait_until!(g.pending() == 0);
    }
    assert_eq!(g.active(), 0);
    finish(nodes, &sink.downstream).await;

    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let impatient = |opts: &mut GroupOptions| {
        opts.batcher_config.max_queue_wait = Duration::from_nanos(1);
    };
    let nodes = net.start([Voter], impatient, |_| mq.clone()).await;
    let mut desk = Desk::open(&dial(&nodes[0]).await).await;
    let expired = desk.ask(1, order(1, Ask)).await;
    assert_eq!(expired, Err(Failure::QueueTimeout));
    let canceled = desk.ask(1, cancel(1, 1)).await;
    assert_eq!(canceled, Ok((Some(OrderNotFound), 0, 1)));
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_link_reports_unknown_outcomes_and_a_retry_finds_the_order() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let slow = |opts: &mut GroupOptions| {
        opts.batcher_config.max_batch_wait = Duration::from_millis(500);
    };
    let nodes = net.start(PAIR, slow, |_| mq.clone()).await;
    let [g, _] = groups(&nodes);
    let addr = net.peers.lock()[&1].addr;
    let (proxy, link) = Link::default().open(addr).await;
    nodes[1].router.add_peer(1, proxy);
    let mut desk = Desk::open(&dial(&nodes[1]).await).await;
    let cmds: Vec<_> = (1..=100).map(|id| order(id, Ask)).collect();
    for &cmd in &cmds {
        desk.push(1, cmd);
    }
    wait_until!(stats(&nodes[0]).commands_submitted == 100);
    link.cut.send_replace(usize::MAX - 1);
    let replies = desk.replies(100).await;
    assert!(replies.values().all(|r| *r == Err(Failure::OutcomeUnknown)));
    let refused = desk.ask(1, order(101, Ask)).await;
    assert!(refused.is_err(), "{refused:?}");

    link.cut.send_replace(0);
    wait_until!(g.active() == 100);
    let retried = desk.ask(1, cmds[0]).await;
    assert_eq!(retried, Ok((Some(DuplicateOrderId), 0, 101)));
    let accepted = only("accept", &mq);
    assert_eq!(accepted.len(), 100);
    finish(nodes, &mq).await;
}

pub(super) async fn keep_trading(
    client: &Client,
    contract: u32,
    user: u64,
    stop_at: Instant,
) -> BTreeSet<u64> {
    let mut desk = Desk::open(client).await;
    let (mut next, mut open) = (user << 32, BTreeMap::new());
    let (mut done, mut unknown) = (BTreeSet::new(), BTreeSet::new());
    let running = || Instant::now() < stop_at;
    while running() || !open.is_empty() {
        while running() && open.len() < 64 {
            next += 1;
            let side = if next.is_multiple_of(2) { Bid } else { Ask };
            open.insert(desk.push(contract, order(next, side)), (next, side));
        }
        let (request, result) = desk.reply().await;
        let (id, side) = (open.remove(&request)).expect("two replies to one request");
        match result {
            Ok((reason, ..)) => {
                let known = reason == Some(DuplicateOrderId) && unknown.contains(&id);
                assert!(reason.is_none() || known, "{id} {reason:?}");
                assert!(done.insert(id));
            }
            Err(failure) => {
                if failure == Failure::OutcomeUnknown {
                    unknown.insert(id);
                }
                sleep(Duration::from_millis(5)).await;
                open.insert(desk.push(contract, order(id, side)), (id, side));
            }
        }
    }
    done
}

pub(super) fn ran_once(events: Vec<MatchEvent>, done: &BTreeSet<u64>) {
    let mut ran = BTreeSet::new();
    for event in events {
        match event {
            MatchEvent::OrderAccepted { order_id: id, .. }
            | MatchEvent::TradeExecuted {
                taker_order_id: id, ..
            } => assert!(ran.insert(id), "{id} ran twice"),
            MatchEvent::OrderRejected { reason, .. } => assert_eq!(reason, DuplicateOrderId),
            MatchEvent::OrderCanceled { reason, .. } => {
                assert_eq!(reason, CancelReason::ContractDelisted);
            }
            MatchEvent::OrderAmended { .. } => unreachable!(),
        }
    }
    assert_eq!(&ran, done);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retried_orders_run_once_while_leaders_keep_failing() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let nodes = net.start(VOTERS, plain, |_| mq.clone()).await;
    let all = groups(&nodes);
    let mut clients = vec![];
    for n in &nodes {
        clients.push(dial(n).await);
    }
    let stop_at = Instant::now() + Duration::from_secs(6);
    let faults = async {
        let mut from = 0;
        for _ in 0..3 {
            sleep(Duration::from_millis(700)).await;
            let old = wait_for_leader(&all[from].raft, WAIT).await.unwrap();
            net.isolate(old);
            from = old as usize % 3;
            let raft = &all[from].raft;
            wait_until!(raft.current_leader().await.is_some_and(|id| id != old));
            sleep(Duration::from_millis(300)).await;
            net.heal(old);
        }
    };
    let users = futures::future::join_all(
        (1..)
            .zip(&clients)
            .map(|(u, c)| keep_trading(c, 1, u, stop_at)),
    );
    let (done, ()) = tokio::join!(users, faults);
    let done: BTreeSet<u64> = done.into_iter().flatten().collect();
    let leader = wait_for_leader(&all[0].raft, WAIT).await.unwrap() as usize - 1;
    all[leader].settle(&nodes).await;
    assert!(done.len() > 1_000, "{}", done.len());
    ran_once(mq.snapshot_events(), &done);
    mq.assert_contiguous_no_gaps().unwrap();
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_stops_reading_does_not_stall_the_others() {
    const SENT: usize = 150_000;
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let nodes = net.start(VOTERS, plain, |_| mq.clone()).await;
    let leader = wait_for_leader(&group(&nodes[0]).raft, WAIT).await.unwrap() as usize - 1;
    let follower = &nodes[(leader + 1) % 3];
    let mut stuck = vec![];
    for _ in 0..4 {
        let mut desk = Desk::open(&dial(follower).await).await;
        for _ in 0..SENT {
            desk.push(1, cancel(9, 9));
        }
        stuck.push(desk);
    }
    let submitted = || stats(&nodes[leader]).commands_submitted;
    let mut seen = 0;
    wait_until!({
        sleep(Duration::from_millis(300)).await;
        let before = std::mem::replace(&mut seen, submitted());
        seen > 0 && seen == before
    });
    let mut desk = Desk::open(&dial(follower).await).await;
    for id in 1..=20 {
        assert!(matches!(desk.ask(1, order(id, Ask)).await, Ok((None, ..))));
    }
    for desk in &mut stuck {
        desk.replies(SENT).await;
    }
    finish(nodes, &mq).await;
}
