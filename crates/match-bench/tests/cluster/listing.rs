use match_core::CancelReason;
use match_raft::order_entry::proto::{
    ContractReply, DelistContractRequest, Failure, ListContractRequest,
};
use tonic::{Code, Response, Status};

use super::market_data::{Feed, dial as watch, follow, pull};
use super::orders::{Client, Desk, dial};
use super::*;

fn strict() -> ContractRules {
    ContractRules {
        tick_size: 5,
        min_notional: 1 << 70,
        max_open_orders_by_user: [(77, 3)].into(),
        ..Default::default()
    }
}

async fn answer(
    call: impl Future<Output = Result<Response<ContractReply>, Status>>,
) -> Result<ContractReply, Status> {
    let reply = timeout(Duration::from_secs(1), call).await;
    let late = |_| Status::deadline_exceeded("no reply");
    Ok(reply.map_err(late)??.into_inner())
}

pub(super) async fn list(
    client: &Client,
    contract_id: u32,
    group_id: Option<u32>,
    rules: ContractRules,
) -> Result<ContractReply, Status> {
    let request = ListContractRequest {
        contract_id,
        group_id,
        rules: Some(rules.into()),
    };
    let mut client = client.clone();
    answer(client.list_contract(request)).await
}

pub(super) async fn delist(client: &Client, contract_id: u32) -> Result<ContractReply, Status> {
    let request = DelistContractRequest { contract_id };
    let mut client = client.clone();
    answer(client.delist_contract(request)).await
}

async fn dial_all(nodes: &[MultiRaftNode]) -> Vec<Client> {
    futures::future::join_all(nodes.iter().map(dial)).await
}

async fn caught_up(nodes: &[MultiRaftNode], index: u64) {
    for n in nodes {
        wait_until!(group(n).applied() >= index);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_contract_is_listed_traded_delisted_and_relisted_without_a_restart() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let roles = [Voter, Voter, Voter, MarketDataLearner];
    let empty = |opts: &mut GroupOptions| opts.contracts.clear();
    let nodes = net.start(roles, empty, |_| mq.clone()).await;
    let g = group(&nodes[0]);
    let clients = dial_all(&nodes).await;
    let [_, _, _, learner] = &clients[..] else {
        unreachable!()
    };
    let mut desk = Desk::open(learner).await;
    let refused = desk.ask(9, order(1, Ask)).await;
    assert_eq!(refused, Err(Failure::ContractNotListed));
    let feeds = watch(&nodes[3]).await;
    assert_eq!(pull(&feeds, 9).await.unwrap_err().code(), Code::NotFound);

    let listed = list(learner, 9, None, Default::default()).await.unwrap();
    assert_eq!((listed.group_id, listed.last_seq), (1, 0));
    caught_up(&nodes, listed.log_index).await;
    let mut feed = Feed::open(&feeds, 9).await.unwrap();
    let mut book = OrderBook::new(9, 64);
    let mut events = vec![];
    let mut cmds: Vec<_> = (1..=60)
        .map(|id| match id % 2 {
            0 => gtc(id, Bid, 90 + (id % 7) as i64, id),
            _ => gtc(id, Ask, 100 + (id % 5) as i64, id),
        })
        .collect();
    cmds.push(gtc(61, Bid, 100, 7));
    for &cmd in &cmds {
        desk.push(9, cmd);
        book.execute(cmd, &mut events);
    }
    desk.replies(cmds.len()).await;

    let gone = delist(&clients[1], 9).await.unwrap();
    book.delist(&mut events);
    let ends = |events: &[MatchEvent]| events.last().unwrap().seq();
    assert_eq!((gone.group_id, gone.last_seq), (1, ends(&events)));
    let canceled = events.iter().filter(|e| {
        let reason = CancelReason::ContractDelisted;
        matches!(e, MatchEvent::OrderCanceled { reason: r, .. } if *r == reason)
    });
    assert!(canceled.count() > 50);
    g.settle(&nodes).await;
    assert_eq!(untimed(mq.snapshot_events()), events);
    let left = g.state_machine.depth(9).unwrap();
    assert!(left.bids.is_empty() && left.asks.is_empty());
    feed.until(left.seq).await;
    assert_eq!(follow(Depth::default(), &feed.events), left);
    for client in &clients {
        let mut desk = Desk::open(client).await;
        for cmd in [order(70, Ask), cancel(2, 2), amend(2, 2, 90, 1)] {
            let refused = desk.ask(9, cmd).await;
            assert_eq!(refused, Err(Failure::ContractNotListed));
        }
    }
    let late = vec![order(70, Ask), cancel(2, 2)];
    let leader = wait_for_leader(&g.raft, WAIT).await.unwrap() as usize - 1;
    let replies = write_batch(&nodes[leader], 9, unix_ns(), late.clone()).await;
    let reasons = replies.iter().map(|r| r.rejection);
    assert_eq!(reasons.collect::<Vec<_>>(), [Some(ContractDelisted); 2]);
    for cmd in late {
        book.execute(cmd, &mut events);
    }

    let back = list(&clients[2], 9, None, strict()).await.unwrap();
    assert_eq!(back.last_seq, ends(&events));
    caught_up(&nodes, back.log_index).await;
    book.relist(strict());
    let big = 1 << 63;
    for (cmd, reason) in [
        (gtc(5, Ask, 1_000, big), Some(DuplicateOrderId)),
        (gtc(81, Ask, 1_001, big), Some(InvalidPrice)),
        (gtc(82, Ask, 100, big), Some(NotionalTooSmall)),
        (by_user(77, gtc(83, Ask, 1_000, big)), None),
        (by_user(77, gtc(84, Ask, 1_005, big)), None),
        (by_user(77, gtc(85, Ask, 1_010, big)), None),
        (
            by_user(77, gtc(86, Ask, 1_015, big)),
            Some(OpenOrderLimitExceeded),
        ),
    ] {
        let reply = desk.ask(9, cmd).await.unwrap();
        book.execute(cmd, &mut events);
        assert_eq!(reply, (reason, 0, ends(&events)));
    }
    g.settle(&nodes).await;
    assert_eq!(untimed(mq.snapshot_events()), events);
    let now = g.state_machine.depth(9).unwrap();
    feed.until(now.seq).await;
    let followed = follow(Depth::default(), &feed.events);
    assert_eq!((followed.bids, followed.asks), (now.bids, now.asks));
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn listing_requests_can_be_repeated_and_conflicts_are_refused() {
    let net = Net::new();
    let sinks = [(); 2].map(|_| MemoryDownstream::new());
    let mut nodes = vec![];
    for id in 1..=3 {
        let mut n = node(id);
        for (group_id, sink) in (1..).zip(&sinks) {
            let mut opts = net.opts(Voter);
            opts.group_id = group_id;
            opts.contracts.retain(|_, _| group_id == 2);
            let added = n.add_contract_group(opts, Some(sink.clone()));
            added.await.unwrap();
        }
        net.serve(&n).await;
        nodes.push(n);
    }
    let clients = dial_all(&nodes).await;
    let early = list(&clients[0], 9, None, strict()).await;
    assert_eq!(early.unwrap_err().code(), Code::Unavailable);
    bootstrap(&nodes, 1).await;
    bootstrap(&nodes, 2).await;
    let applied = async |reply: &ContractReply| {
        for n in &nodes {
            let g = Group(n.group(reply.group_id).unwrap());
            wait_until!(g.applied() >= reply.log_index);
        }
    };
    let refused = |reply: Result<ContractReply, Status>| reply.unwrap_err().code();
    let invalid = ContractRules {
        qty_step: 0,
        ..strict()
    };
    for client in &clients {
        wait_until!(list(client, 9, None, strict()).await.is_ok());
        wait_until!(list(client, 10, Some(2), strict()).await.is_ok());
        let nine = list(client, 9, None, strict()).await.unwrap();
        let ten = list(client, 10, None, strict()).await.unwrap();
        assert_eq!((nine.group_id, ten.group_id), (1, 2));
        applied(&nine).await;
        applied(&ten).await;
        for (contract, group, rules, code) in [
            (9, None, ContractRules::default(), Code::AlreadyExists),
            (9, Some(1), ContractRules::default(), Code::AlreadyExists),
            (9, Some(2), strict(), Code::FailedPrecondition),
            (1, Some(1), strict(), Code::FailedPrecondition),
            (1, None, strict(), Code::AlreadyExists),
            (11, Some(3), strict(), Code::NotFound),
            (11, None, invalid.clone(), Code::InvalidArgument),
        ] {
            let reply = list(client, contract, group, rules).await;
            assert_eq!(refused(reply), code, "{contract} {group:?}");
        }
        assert_eq!(refused(delist(client, 11).await), Code::NotFound);

        let mut desk = Desk::open(client).await;
        for contract in [1, 9, 10] {
            let big = desk.ask(contract, gtc(1, Ask, 1_000, 1 << 63)).await;
            assert!(big.is_ok(), "{contract} {big:?}");
        }
        let first = delist(client, 10).await.unwrap();
        applied(&first).await;
        let second = delist(client, 10).await.unwrap();
        assert_eq!(first.last_seq, second.last_seq);
        assert!(first.log_index < second.log_index);
        let elsewhere = list(client, 10, Some(1), strict()).await;
        assert_eq!(refused(elsewhere), Code::FailedPrecondition);
        let back = list(client, 10, None, strict()).await.unwrap();
        assert_eq!((back.group_id, back.last_seq), (2, first.last_seq));
        applied(&back).await;
    }
    for (group_id, sink) in (1..).zip(&sinks) {
        let g = Group(nodes[0].group(group_id).unwrap());
        g.settle(&nodes).await;
        sink.assert_contiguous_no_gaps().unwrap();
    }
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn listings_survive_a_wal_replay_and_a_snapshot() {
    let (endpoint, _service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), MemoryDownstream::new());
    let mut nodes = Vec::from(net.start(CLUSTER, plain, |_| mq.clone()).await);
    let lagging = 3;
    net.isolate(lagging);
    let leader = |nodes: &[MultiRaftNode]| {
        let raft = group(&nodes[0]).raft.clone();
        async move { wait_for_leader(&raft, WAIT).await.unwrap() as usize - 1 }
    };
    wait_until!(leader(&nodes).await as u64 + 1 != lagging);
    let client = dial(&nodes[leader(&nodes).await]).await;
    for contract in [5, 6] {
        wait_until!(list(&client, contract, None, strict()).await.is_ok());
    }
    let mut desk = Desk::open(&client).await;
    for contract in [5, 6] {
        for id in 1..=5 {
            let resting = gtc(id, Ask, 1_000 + 5 * id as i64, 1 << 63);
            assert!(desk.ask(contract, resting).await.is_ok());
        }
    }
    let gone = delist(&client, 5).await.unwrap();
    let g = group(&nodes[leader(&nodes).await]);
    let builder = group(&nodes[3]);
    wait_until!(g.pending() == 0 && g.watermark() >= gone.log_index);
    builder.confirm(g.watermark()).await;
    builder.trigger_snapshot().await;
    wait_until!(g.purged() >= Some(gone.log_index));
    let relisted = list(&client, 5, None, Default::default()).await.unwrap();
    assert_eq!(relisted.last_seq, gone.last_seq);
    let gone = delist(&client, 6).await.unwrap();
    net.heal(lagging);
    caught_up(&nodes, gone.log_index).await;
    g.settle(&nodes).await;
    let hash = g.hash();

    let last = nodes.pop().unwrap();
    stop([last]).await;
    stop(nodes.drain(..)).await;
    let mut nodes = vec![];
    for (id, role) in (1..).zip(CLUSTER) {
        nodes.push(net.join(id, net.opts(role), mq.clone()).await);
    }
    for n in &nodes {
        wait_until!(group(n).hash() == hash);
    }
    for n in &nodes {
        let client = dial(n).await;
        let mut desk = Desk::open(&client).await;
        wait_until!(desk.ask(5, cancel(1, 1)).await.is_ok());
        let refused = desk.ask(6, cancel(1, 1)).await;
        assert_eq!(refused, Err(Failure::ContractNotListed));
    }
    let g = group(&nodes[leader(&nodes).await]);
    assert_eq!(g.state_machine.rules(5), Some(Default::default()));
    assert_eq!(g.active(), 0);
    g.settle(&nodes).await;
    mq.assert_contiguous_no_gaps().unwrap();
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delisting_under_load_answers_every_order_and_leaves_none_behind() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let nodes = net.start(VOTERS, plain, |_| mq.clone()).await;
    let g = group(&nodes[0]);
    let clients = dial_all(&nodes).await;
    let mut ends = vec![];
    for round in 1..=3u64 {
        let listed = list(&clients[0], 9, None, Default::default()).await;
        caught_up(&nodes, listed.unwrap().log_index).await;
        let load = async |user: u64, client: &Client| {
            let mut desk = Desk::open(client).await;
            let mut ran = 0;
            for n in 0..200 {
                for i in 0..32 {
                    let id = round << 40 | user << 32 | n << 8 | i;
                    let (side, price) = if i % 2 == 0 { (Bid, 99) } else { (Ask, 100) };
                    let price = price + (id % 3) as i64 - 1;
                    desk.push(9, gtc(id, side, price, 1 + i));
                }
                for result in desk.replies(32).await.into_values() {
                    match result {
                        Ok((None, ..)) => ran += 1,
                        Ok((reason, ..)) => assert_eq!(reason, Some(ContractDelisted)),
                        Err(failure) => assert_eq!(failure, Failure::ContractNotListed),
                    }
                }
            }
            ran
        };
        let users = futures::future::join_all((1..).zip(&clients).map(|(u, c)| load(u, c)));
        let stop = async {
            wait_until!(g.active() > 500);
            delist(&clients[round as usize - 1], 9).await.unwrap()
        };
        let (ran, gone) = tokio::join!(users, stop);
        assert!(ran.iter().sum::<usize>() < 200 * 32 * 3);
        caught_up(&nodes, gone.log_index).await;
        ends.push(gone.last_seq);
    }
    g.settle(&nodes).await;
    assert_eq!(g.active(), 0);
    let mut resting = BTreeMap::new();
    for event in mq.snapshot_events() {
        match event {
            MatchEvent::OrderAccepted {
                order_id,
                resting_qty,
                ..
            } => assert!(resting.insert(order_id, resting_qty).is_none()),
            MatchEvent::TradeExecuted {
                maker_order_id,
                maker_remaining,
                qty,
                ..
            } => {
                let left = resting.remove(&maker_order_id).unwrap() - qty;
                assert_eq!(left, maker_remaining);
                if left > 0 {
                    resting.insert(maker_order_id, left);
                }
            }
            MatchEvent::OrderCanceled {
                order_id,
                canceled_qty,
                ..
            } => assert_eq!(resting.remove(&order_id), Some(canceled_qty)),
            MatchEvent::OrderRejected { reason, .. } => assert_eq!(reason, ContractDelisted),
            MatchEvent::OrderAmended { .. } => unreachable!(),
        }
        if ends.contains(&event.seq()) {
            assert!(resting.is_empty(), "{} orders left", resting.len());
        }
    }
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn listing_continues_after_a_leader_is_lost() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let nodes = net.start(VOTERS, plain, |_| mq.clone()).await;
    let all = groups(&nodes);
    let clients = dial_all(&nodes).await;
    let mut from = 0;
    for round in 0..4u64 {
        let old = wait_for_leader(&all[from].raft, WAIT).await.unwrap();
        let (cut, alive) = (old as usize - 1, old as usize % 3);
        let client = &clients[alive];
        let rules = if round % 2 == 0 {
            strict()
        } else {
            Default::default()
        };
        let lose = async {
            sleep(Duration::from_millis(round * 3)).await;
            net.isolate(old);
        };
        let listed = async {
            wait_until!(list(client, 9, None, rules.clone()).await.is_ok());
        };
        tokio::join!(lose, listed);
        let mut desk = Desk::open(client).await;
        let resting = gtc(round + 1, Ask, 1_000, 1 << 63);
        wait_until!(desk.ask(9, resting).await.is_ok());
        assert!(all[cut].active() <= 1);
        wait_until!(delist(client, 9).await.is_ok());
        net.heal(old);
        from = alive;
        let leader = wait_for_leader(&all[from].raft, WAIT).await.unwrap() as usize - 1;
        all[leader].settle(&nodes).await;
        assert_eq!((all[leader].active(), all[cut].active()), (0, 0));
    }
    let accepted = only("accept", &mq).len();
    let canceled = only("cancel", &mq);
    assert_eq!((accepted, canceled.len()), (4, 4));
    assert!(canceled.iter().all(|c| c.ends_with("ContractDelisted")));
    mq.assert_contiguous_no_gaps().unwrap();
    stop(nodes).await;
}
