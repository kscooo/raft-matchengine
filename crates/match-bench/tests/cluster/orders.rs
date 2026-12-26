use std::collections::BTreeSet;
use std::time::Instant;

use match_api::Wire;
use match_api::proto::order_entry_client::OrderEntryClient;
use match_api::proto::order_reply::Result as Outcome;
use match_api::proto::order_request::Command;
use match_api::proto::{self, OrderReply, OrderRequest};
use match_core::CancelReason;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tonic::Streaming;
use tonic::transport::{Channel, Endpoint};

use super::transport::Link;
use super::*;

const SECOND: u64 = 1_000_000_000;

pub(super) type Client = OrderEntryClient<Channel>;
type Outcomes = BTreeMap<u64, Result<Answer, Failure>>;
type Answer = (Option<RejectReason>, u32, u64);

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
        self.push_raw(contract, cmd.encode())
    }

    pub async fn reply(&mut self) -> (u64, Result<Answer, Failure>) {
        let reply = timeout(WAIT, self.replies.message()).await;
        let reply = reply.expect("no reply").unwrap().expect("stream ended");
        let result = match reply.result.unwrap() {
            Outcome::Executed(r) => {
                let r: Executed = Wire::decode(r).unwrap();
                assert!(r.log_index > 0);
                Ok((r.reject_reason, r.trades, r.last_seq))
            }
            Outcome::Failed(failure) => Err(failure.try_into().unwrap()),
        };
        (reply.request_id, result)
    }

    pub async fn replies(&mut self, count: usize) -> Outcomes {
        let mut replies = BTreeMap::new();
        for _ in 0..count {
            let (id, result) = self.reply().await;
            assert!(replies.insert(id, result).is_none(), "two replies to {id}");
        }
        replies
    }

    pub async fn ask(&mut self, contract: u32, cmd: MatchCommand) -> Result<Answer, Failure> {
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
        place(id(4), Bid, 100, 20, Fok),
        place(id(5), Bid, 105, 40, Ioc),
        market(id(6), Bid, 7, 9999, Some(105)),
        market(id(7), Bid, 2, 9999, None),
        gtc(id(8), Bid, 50, 1_000),
    ];
    cmds.extend((1..=300).map(|i| amend(id(8), id(8), 50 + i % 7, 1_000 + i as u64)));
    cmds.extend([
        cancel(id(2), id(1)),
        cancel(id(2), id(2)),
        cancel(id(8), id(8)),
    ]);
    cmds
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_node_takes_every_command_and_runs_them_in_the_order_sent() {
    let (net, mq) = (Net::new().listing(two_books()), Mq::new());
    let roles = [Voter, Voter, Voter, MarketDataLearner];
    let nodes = net.start(roles, plain, |_| mq.clone()).await;
    let mut books = two_books().into_iter();
    let mut books: Vec<_> = books
        .by_ref()
        .map(|(id, rules)| (id, OrderBook::new(id, rules)))
        .collect();
    for (n, node) in (0..).zip(&nodes) {
        let mut desk = Desk::open(&dial(node).await).await;
        let mut wanted = BTreeMap::new();
        for cmd in session(n * 1_000) {
            for (contract, book) in &mut books {
                let result = book.execute(cmd);
                let answer = (result.err(), result.unwrap_or(0), book.state.next_seq - 1);
                wanted.insert(desk.push(*contract, cmd), Ok(answer));
            }
        }
        assert_eq!(desk.replies(wanted.len()).await, wanted);
    }
    group(&nodes[0]).settle(&nodes).await;
    for (contract, book) in books {
        assert_eq!(untimed(mq.of(contract)), book.state.events);
    }
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failures_name_the_cause_and_only_unknown_outcomes_may_have_run() {
    let (net, mq) = (Net::new(), Mq::new());
    let mut nodes = vec![];
    for (id, role) in (1..).zip(PAIR) {
        let mut opts = net.opts(role);
        opts.relay_config.order_reject_bytes = 1;
        opts.batcher_config.queue_capacity = 2;
        opts.batcher_config.max_batch_size = 2;
        nodes.push(net.join(id, opts, mq.clone()).await);
    }
    let clients = [dial(&nodes[0]).await, dial(&nodes[1]).await];
    let mut desk = Desk::open(&clients[1]).await;
    let unlisted = desk.ask(1, order(1, Ask)).await;
    assert_eq!(unlisted, Err(Failure::ContractNotListed));
    bootstrap(&nodes, 1, &net.contracts).await;
    let g = group(&nodes[0]);
    let mut next = 10;
    for client in &clients {
        let mut desk = Desk::open(client).await;
        wait_until!(desk.ask(1, cancel(9, 9)).await.is_ok());
        let unlisted = desk.ask(2, order(1, Ask)).await;
        assert_eq!(unlisted, Err(Failure::ContractNotListed));
        let late = at(unix_ns() + 60 * SECOND, order(1, Ask));
        assert_eq!(desk.ask(1, late).await, Err(Failure::FutureTimestamp));
        let sideless = Command::PlaceMarket(Default::default());
        let unset = Command::PlaceLimit(proto::PlaceLimit {
            side: Bid.encode(),
            ..Default::default()
        });
        for command in [None, Some(sideless), Some(unset)] {
            desk.push_raw(1, command);
            assert_eq!(desk.reply().await.1, Err(Failure::InvalidRequest));
        }

        for id in next..next + 200 {
            desk.push(1, cancel(id, id));
        }
        let replies = desk.replies(200).await;
        let count =
            |wanted: fn(&Result<_, _>) -> bool| replies.values().filter(|r| wanted(r)).count();
        let (busy, ran) = (count(|r| *r == Err(Failure::Busy)), count(Result::is_ok));
        assert!(busy > 0 && ran > 0 && busy + ran == 200, "{busy} {ran}");
        wait_until!(g.pending() == 0);

        mq.block(true);
        next += 200;
        assert!(desk.ask(1, order(next, Ask)).await.is_ok());
        for refused in [order(next + 1, Ask), amend(next, next, 100, 2)] {
            let refused = desk.ask(1, refused).await;
            assert_eq!(refused, Err(Failure::DownstreamLagging));
        }
        assert!(matches!(
            desk.ask(1, cancel(next, next)).await,
            Ok((None, ..))
        ));
        mq.block(false);
        wait_until!(g.pending() == 0);
    }
    assert_eq!(g.active(), 0);
    net.isolate(1);
    let mut desk = Desk::open(&clients[1]).await;
    wait_until!(desk.ask(1, order(1, Ask)).await == Err(Failure::NoLeader));
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_link_reports_unknown_outcomes_and_a_retry_finds_the_order() {
    let (net, mq) = (Net::new(), Mq::new());
    let slow = |opts: &mut GroupOptions| {
        opts.batcher_config.max_batch_wait = Duration::from_millis(500);
    };
    let nodes = net.start(PAIR, slow, |_| mq.clone()).await;
    let g = group(&nodes[0]);
    let addr = net.peers.lock()[&1].addr;
    let (proxy, link) = Link::default().open(addr).await;
    nodes[1].router.add_peer(1, proxy);
    let mut desk = Desk::open(&dial(&nodes[1]).await).await;
    for id in 1..=100 {
        desk.push(1, order(id, Ask));
    }
    wait_until!(stats(&nodes[0]).commands_submitted == 100);
    link.cut.send_replace(usize::MAX - 1);
    let replies = desk.replies(100).await;
    assert!(replies.values().all(|r| *r == Err(Failure::OutcomeUnknown)));
    let refused = desk.ask(1, order(101, Ask)).await;
    assert!(refused.is_err(), "{refused:?}");

    link.cut.send_replace(0);
    wait_until!(g.active() == 100);
    let retried = desk.ask(1, order(1, Ask)).await;
    assert_eq!(retried, Ok((Some(DuplicateOrderId), 0, 101)));
    g.settle(&nodes).await;
    assert_eq!(mq.only("accept").len(), 100);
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
    let trade = |id| order(id, if id % 2 == 0 { Bid } else { Ask });
    while Instant::now() < stop_at || !open.is_empty() {
        while Instant::now() < stop_at && open.len() < 64 {
            next += 1;
            open.insert(desk.push(contract, trade(next)), next);
        }
        let (request, result) = desk.reply().await;
        let id = open.remove(&request).expect("two replies to one request");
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
                open.insert(desk.push(contract, trade(id)), id);
            }
        }
    }
    done
}

pub(super) fn ran_once(events: Vec<MatchEvent>, done: &BTreeSet<u64>) {
    let mut ran = BTreeSet::new();
    for event in events {
        match event.kind {
            OrderAccepted { order_id: id, .. }
            | TradeExecuted {
                taker_order_id: id, ..
            } => assert!(ran.insert(id), "{id} ran twice"),
            OrderRejected { reason, .. } => {
                assert!(matches!(reason, DuplicateOrderId | OrderNotFound));
            }
            OrderCanceled { reason, .. } => assert_eq!(reason, CancelReason::ContractDelisted),
            OrderAmended { .. } => unreachable!(),
        }
    }
    assert_eq!(&ran, done);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retried_orders_run_once_while_leaders_keep_failing() {
    let (net, mq) = (Net::new(), Mq::new());
    let nodes = net.start(VOTERS, plain, |_| mq.clone()).await;
    let all = groups(&nodes);
    let clients = join_all(nodes.iter().map(dial)).await;
    let stop_at = Instant::now() + Duration::from_secs(5);
    let faults = async {
        let mut from = 0;
        for _ in 0..3 {
            sleep(Duration::from_millis(500)).await;
            let old = wait_for_leader(&all[from].raft, WAIT).await.unwrap();
            net.isolate(old);
            from = old as usize % 3;
            let raft = &all[from].raft;
            wait_until!(raft.current_leader().await.is_some_and(|id| id != old));
            sleep(Duration::from_millis(300)).await;
            net.heal(old);
        }
    };
    let users = (1..).zip(&clients);
    let users = join_all(users.map(|(user, client)| keep_trading(client, 1, user, stop_at)));
    let (done, ()) = tokio::join!(users, faults);
    let done: BTreeSet<u64> = done.into_iter().flatten().collect();
    let [leader, ..] = ring(&all).await;
    all[leader].settle(&nodes).await;
    assert!(done.len() > 1_000, "{}", done.len());
    ran_once(mq.events(), &done);
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_stops_reading_does_not_stall_the_others() {
    const SENT: usize = 150_000;
    let (net, mq) = (Net::new(), Mq::new());
    let nodes = net.start(VOTERS, plain, |_| mq.clone()).await;
    let [leader, next, _] = ring(&groups(&nodes)).await;
    let client = dial(&nodes[next]).await;
    let mut stuck = vec![];
    for _ in 0..4 {
        let mut desk = Desk::open(&dial(&nodes[next]).await).await;
        for _ in 0..SENT {
            desk.push(1, cancel(9, 9));
        }
        stuck.push(desk);
    }
    let mut seen = 0;
    wait_until!({
        sleep(Duration::from_millis(300)).await;
        let submitted = stats(&nodes[leader]).commands_submitted;
        let before = std::mem::replace(&mut seen, submitted);
        seen > 0 && seen == before
    });
    let mut desk = Desk::open(&client).await;
    for id in 1..=20 {
        assert!(matches!(desk.ask(1, order(id, Ask)).await, Ok((None, ..))));
    }
    for desk in &mut stuck {
        desk.replies(SENT).await;
    }
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn event_time_never_goes_back_and_replayed_orders_skip_the_clock_check() {
    let (net, mq) = (Net::new(), Mq::new());
    let [n] = net.start([Voter], plain, |_| mq.clone()).await;
    let g = group(&n);
    let start = unix_ns();
    let early = at(start + 90 * SECOND, order(3, Ask));
    for cmd in [
        at(start + 9 * SECOND, order(1, Ask)),
        at(u64::MAX, market(2, Bid, 1, 0, None)),
        early,
    ] {
        assert_eq!(g.try_on(1, cmd).await, Err(Failure::FutureTimestamp));
    }
    assert_eq!(stats(&n).commands_submitted, 0);
    g.send(at(unix_ns() + 4 * SECOND, order(1, Ask))).await;
    let now = unix_ns();
    let ahead = now + 3_600 * SECOND;
    g.write_batch(1, ahead, vec![order(2, Ask), early]).await;
    g.send(order(4, Ask)).await;
    g.settle(&[]).await;
    let times = || {
        mq.events()
            .iter()
            .map(|e| e.timestamp_ns)
            .collect::<Vec<_>>()
    };
    assert!((start..=now).contains(&times()[0]));
    assert_eq!(times()[1..], [ahead; 3]);
    let hash = g.hash();
    n.shutdown().await;

    let n = open(1, net.opts(Voter), mq.clone()).await;
    let g = group(&n);
    g.leads().await;
    assert_eq!((g.hash(), g.active()), (hash, 2));
    assert_eq!(mq.only("accept"), ["accept 1 1", "accept 3 1"]);
    assert_eq!(g.try_on(1, early).await, Err(Failure::FutureTimestamp));
    g.send(order(5, Ask)).await;
    g.settle(&[]).await;
    assert_eq!(times()[4], ahead);
    finish([n], &mq).await;
}
