use match_api::Wire;
use match_api::proto::{ContractReply, ContractRequest, ListContractRequest};
use match_core::CancelReason;
use tonic::{Code, Response, Status};

use super::market_data::{dial as watch, follow, pull, updates};
use super::orders::{Client, Desk, dial};
use super::*;

const BIG: u64 = 1 << 63;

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
    rules: ContractRules,
) -> Result<ContractReply, Status> {
    let request = ListContractRequest {
        contract_id,
        rules: Some(rules.encode()),
    };
    answer(client.clone().list_contract(request)).await
}

pub(super) async fn delist(client: &Client, contract_id: u32) -> Result<ContractReply, Status> {
    let request = ContractRequest { contract_id };
    answer(client.clone().delist_contract(request)).await
}

fn code(reply: Result<ContractReply, Status>) -> Code {
    reply.unwrap_err().code()
}

async fn applied(nodes: &[MultiRaftNode], reply: &ContractReply) {
    for n in nodes {
        let g = Group(n.group(reply.group_id).unwrap());
        wait_until!(g.applied() >= reply.log_index);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_contract_is_listed_traded_delisted_and_replaced_without_a_restart() {
    let (net, mq) = (Net::new().listing(Rules::new()), Mq::new());
    let roles = [Voter, Voter, Voter, MarketDataLearner];
    let nodes = net.start(roles, plain, |_| mq.clone()).await;
    let g = group(&nodes[0]);
    let clients = join_all(nodes.iter().map(dial)).await;
    let mut desk = Desk::open(&clients[3]).await;
    let refused = desk.ask(9, order(1, Ask)).await;
    assert_eq!(refused, Err(Failure::ContractNotListed));
    let feeds = watch(&nodes[3]).await;
    assert_eq!(pull(&feeds, 9).await.unwrap_err().code(), Code::NotFound);

    let listed = list(&clients[3], 9, Default::default()).await.unwrap();
    assert_eq!((listed.group_id, listed.last_seq), (1, 0));
    applied(&nodes, &listed).await;
    let mut feed = updates(&feeds, 9).await.unwrap();
    let mut book = OrderBook::new(9, Default::default());
    for id in 1..=61 {
        let cmd = match id % 2 {
            0 => gtc(id, Bid, 90 + (id % 7) as i64, id),
            _ => gtc(id, Ask, 95 + (id % 5) as i64, id),
        };
        desk.push(9, cmd);
        let _ = book.execute(cmd);
    }
    desk.replies(61).await;

    let gone = delist(&clients[1], 9).await.unwrap();
    book.delist();
    assert_eq!(gone.last_seq, book.state.next_seq - 1);
    let mut unused = OrderBook::new(9, Default::default());
    unused.delist();
    let size = |book: &OrderBook| bincode::serialized_size(&book.snapshot()).unwrap();
    assert_eq!(size(&book), size(&unused));
    g.settle(&nodes).await;
    assert_eq!(mq.untimed(), book.state.events);
    assert!(
        mq.only("cancel")
            .iter()
            .filter(|c| c.ends_with("ContractDelisted"))
            .count()
            > 20
    );
    let left = g.state_machine.depth(9).unwrap();
    assert!(left.bids.is_empty() && left.asks.is_empty());
    feed.until(left.seq).await;
    assert_eq!(follow(Depth::default(), &feed.items), left);
    let late = [order(70, Ask), cancel(2, 2), amend(2, 2, 90, 1)];
    for client in &clients {
        let mut desk = Desk::open(client).await;
        for cmd in late {
            let refused = desk.ask(9, cmd).await;
            assert_eq!(refused, Err(Failure::ContractNotListed));
        }
    }
    let leader = group(&nodes[ring(&groups(&nodes)).await[0]]);
    let replies = leader.write_batch(9, unix_ns(), late.into()).await;
    assert!(
        replies
            .iter()
            .all(|r| r.reject_reason == Some(ContractDelisted))
    );
    for cmd in late {
        let _ = book.execute(cmd);
    }

    for rules in [ContractRules::default(), strict()] {
        let again = list(&clients[2], 9, rules).await;
        assert_eq!(code(again), Code::AlreadyExists);
    }
    let next = list(&clients[2], 10, strict()).await.unwrap();
    assert_eq!(next.last_seq, 0);
    applied(&nodes, &next).await;
    let mut feed = updates(&feeds, 10).await.unwrap();
    let mut next = OrderBook::new(10, strict());
    let full = Some(OpenOrderLimitExceeded);
    for (cmd, reason) in [
        (gtc(5, Ask, 1_000, BIG), None),
        (gtc(81, Ask, 1_001, BIG), Some(InvalidPrice)),
        (gtc(82, Ask, 100, BIG), Some(NotionalTooSmall)),
        (by_user(77, gtc(83, Ask, 1_000, BIG)), None),
        (by_user(77, gtc(84, Ask, 1_005, BIG)), None),
        (by_user(77, gtc(85, Ask, 1_010, BIG)), None),
        (by_user(77, gtc(86, Ask, 1_015, BIG)), full),
    ] {
        let reply = desk.ask(10, cmd).await.unwrap();
        let _ = next.execute(cmd);
        assert_eq!(reply, (reason, 0, next.state.next_seq - 1));
    }
    assert_eq!(desk.ask(9, late[0]).await, Err(Failure::ContractNotListed));
    g.settle(&nodes).await;
    assert_eq!(untimed(mq.of(9)), book.state.events);
    assert_eq!(untimed(mq.of(10)), next.state.events);
    let now = g.state_machine.depth(10).unwrap();
    feed.until(now.seq).await;
    assert_eq!(follow(Depth::default(), &feed.items).asks, now.asks);
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn listing_requests_can_be_repeated_and_conflicts_are_refused() {
    let (net, mq) = (Net::new(), Mq::new());
    let mut nodes = vec![];
    for id in 1..=3 {
        let mut n = node(id);
        for (group_id, contract_range) in [(1, 10..=19), (2, 1..=9)] {
            let opts = GroupOptions {
                group_id,
                contract_range,
                ..net.opts(Voter)
            };
            let added = n.add_contract_group(opts, Some(mq.clone()));
            added.await.unwrap();
        }
        net.serve(&n).await;
        nodes.push(n);
    }
    let clients = join_all(nodes.iter().map(dial)).await;
    let early = list(&clients[0], 9, strict()).await;
    assert_eq!(code(early), Code::Unavailable);
    bootstrap(&nodes, 1, &Rules::new()).await;
    bootstrap(&nodes, 2, &Rules::new()).await;
    let invalid = ContractRules {
        qty_step: 0,
        ..strict()
    };
    for (gone, client) in (5..).zip(&clients) {
        let mut desk = Desk::open(client).await;
        for (contract, group) in [(1, 2), (9, 2), (10, 1), (19, 1), (gone, 2)] {
            let mut listed = None;
            wait_until!({
                listed = list(client, contract, strict()).await.ok();
                listed.is_some()
            });
            let listed = listed.unwrap();
            assert_eq!(listed.group_id, group);
            applied(&nodes, &listed).await;
            assert!(desk.ask(contract, gtc(1, Ask, 1_000, BIG)).await.is_ok());
        }
        for (contract, rules, refusal) in [
            (9, ContractRules::default(), Code::AlreadyExists),
            (11, invalid.clone(), Code::InvalidArgument),
            (0, strict(), Code::NotFound),
            (20, strict(), Code::NotFound),
        ] {
            let reply = list(client, contract, rules).await;
            assert_eq!(code(reply), refusal, "{contract}");
        }
        assert_eq!(code(delist(client, 11).await), Code::NotFound);

        let first = delist(client, gone).await.unwrap();
        applied(&nodes, &first).await;
        let second = delist(client, gone).await.unwrap();
        assert_eq!(first.last_seq, second.last_seq);
        let back = list(client, gone, strict()).await;
        assert_eq!(code(back), Code::AlreadyExists);
    }

    let rivals = clients.iter().zip([1, 2, 5]).map(async |(client, tick)| {
        let rules = ContractRules {
            tick_size: tick,
            ..strict()
        };
        list(client, 12, rules).await.map(|_| tick)
    });
    let rivals = join_all(rivals).await;
    let won: Vec<_> = rivals.iter().flatten().copied().collect();
    assert_eq!(won.len(), 1, "{rivals:?}");
    for n in &nodes {
        let rules = |id| n.group(id).unwrap().state_machine.rules(12);
        wait_until!(rules(1).is_some_and(|r| r.tick_size == won[0]));
        assert_eq!(rules(2), None);
    }

    let raft = &nodes[0].groups[&1].raft;
    let leader = wait_for_leader(raft, WAIT).await.unwrap() as usize - 1;
    let unchecked = RaftPayload::List {
        contract_id: 11,
        rules: invalid,
    };
    let g = group(&nodes[leader]);
    assert!(g.write(unchecked).await.is_empty());
    assert!(g.state_machine.rules(11).is_none());
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicas_stay_equal_when_their_contract_ranges_differ() {
    let (net, mq) = (Net::new(), Mq::new());
    let mut nodes = vec![];
    for id in 1..=3 {
        let mut opts = net.opts(Voter);
        opts.contract_range = id * 10..=id * 10 + 9;
        nodes.push(net.join(id.into(), opts, mq.clone()).await);
    }
    bootstrap(&nodes, 1, &Rules::new()).await;
    let all: Vec<_> = nodes.iter().map(group).collect();
    let [leader, ..] = ring(&all).await;
    let contract = leader as u32 * 10 + 10;
    let client = dial(&nodes[leader]).await;
    list(&client, contract, strict()).await.unwrap();
    all[leader].on(contract, gtc(1, Ask, 1_000, BIG)).await;
    all[leader].settle(&nodes).await;
    assert!(all.iter().all(|g| g.active() == 1));
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn listings_survive_a_wal_replay_and_a_snapshot() {
    let (net, mq) = (Net::with(&s3::mock().await.0), Mq::new());
    let nodes = net.start(CLUSTER, plain, |_| mq.clone()).await;
    let all = groups(&nodes);
    let [leading, next, _] = ring(&all).await;
    let (g, lagging) = (all[leading], next as u64 + 1);
    net.isolate(lagging);
    let client = dial(&nodes[leading]).await;
    let mut desk = Desk::open(&client).await;
    for contract in [5, 6] {
        list(&client, contract, strict()).await.unwrap();
        let resting = gtc(1, Ask, 1_000, BIG);
        assert!(matches!(desk.ask(contract, resting).await, Ok((None, ..))));
    }
    delist(&client, 5).await.unwrap();
    wait_until!(g.pending() == 0);
    all[3].publish_to(g, g.watermark()).await;
    list(&client, 7, Default::default()).await.unwrap();
    delist(&client, 6).await.unwrap();
    net.heal(lagging);
    g.reconnect(lagging).await;
    g.settle(&nodes).await;
    let hash = g.hash();
    stop(nodes).await;

    let mut nodes = vec![];
    for (id, role) in (1..).zip(CLUSTER) {
        nodes.push(net.join(id, net.opts(role), mq.clone()).await);
    }
    for n in &nodes {
        wait_until!(group(n).hash() == hash);
    }
    for n in &nodes {
        let mut desk = Desk::open(&dial(n).await).await;
        wait_until!(desk.ask(7, cancel(1, 1)).await.is_ok());
        for gone in [5, 6] {
            let refused = desk.ask(gone, cancel(1, 1)).await;
            assert_eq!(refused, Err(Failure::ContractNotListed));
            let back = list(&dial(n).await, gone, strict()).await;
            assert_eq!(code(back), Code::AlreadyExists);
        }
    }
    let g = group(&nodes[0]);
    assert_eq!(g.state_machine.rules(7), Some(Default::default()));
    assert_eq!(g.active(), 0);
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delisting_under_load_answers_every_order_and_leaves_none_behind() {
    let (net, mq) = (Net::new(), Mq::new());
    let nodes = net.start(VOTERS, plain, |_| mq.clone()).await;
    let g = group(&nodes[0]);
    let clients = join_all(nodes.iter().map(dial)).await;
    let mut ends = vec![];
    for round in 1..=3u64 {
        let contract = 8 + round as u32;
        let listed = list(&clients[0], contract, Default::default()).await;
        applied(&nodes, &listed.unwrap()).await;
        let load = async |(user, client): (u64, &Client)| {
            let mut desk = Desk::open(client).await;
            let mut ran = 0;
            for n in 0..200 {
                for i in 0..32 {
                    let id = round << 40 | user << 32 | n << 8 | i;
                    let (side, price) = if i % 2 == 0 { (Bid, 99) } else { (Ask, 100) };
                    desk.push(contract, gtc(id, side, price + (id % 3) as i64 - 1, 1 + i));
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
        let stop = async {
            wait_until!(g.active() > 500);
            delist(&clients[round as usize - 1], contract)
                .await
                .unwrap()
        };
        let (ran, gone) = tokio::join!(join_all((1..).zip(&clients).map(load)), stop);
        assert!(ran.iter().sum::<usize>() < 200 * 32 * 3);
        applied(&nodes, &gone).await;
        ends.push((contract, gone.last_seq));
    }
    g.settle(&nodes).await;
    assert_eq!(g.active(), 0);
    let mut resting = BTreeMap::new();
    for event in mq.events() {
        match event.kind {
            OrderAccepted {
                order_id,
                resting_qty,
                ..
            } => assert!(resting.insert(order_id, resting_qty).is_none()),
            TradeExecuted {
                maker_order_id: id,
                maker_remaining: left,
                ..
            } => {
                assert!(resting.insert(id, left) > Some(left));
                if left == 0 {
                    resting.remove(&id);
                }
            }
            OrderCanceled {
                order_id,
                canceled_qty,
                reason,
                ..
            } => {
                assert_eq!(reason, CancelReason::ContractDelisted);
                assert_eq!(resting.remove(&order_id), Some(canceled_qty));
            }
            OrderRejected { reason, .. } => assert_eq!(reason, ContractDelisted),
            OrderAmended { .. } => unreachable!(),
        }
        if ends.contains(&(event.contract_id, event.seq)) {
            assert!(resting.is_empty(), "{} orders left", resting.len());
        }
    }
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn listing_continues_after_a_leader_is_lost() {
    let (net, mq) = (Net::new(), Mq::new());
    let nodes = net.start(VOTERS, plain, |_| mq.clone()).await;
    let all = groups(&nodes);
    let clients = join_all(nodes.iter().map(dial)).await;
    let mut from = 0;
    for round in 0..4u64 {
        let contract = 9 + round as u32;
        let old = wait_for_leader(&all[from].raft, WAIT).await.unwrap();
        from = old as usize % 3;
        let client = &clients[from];
        let rules = [strict(), Default::default()][round as usize % 2].clone();
        let lose = async {
            sleep(Duration::from_millis(round * 3)).await;
            net.isolate(old);
        };
        let listed = async {
            wait_until!(list(client, contract, rules.clone()).await.is_ok());
        };
        tokio::join!(lose, listed);
        let mut desk = Desk::open(client).await;
        let resting = gtc(round + 1, Ask, 1_000, BIG);
        wait_until!(desk.ask(contract, resting).await.is_ok());
        wait_until!(delist(client, contract).await.is_ok());
        net.heal(old);
        let leader = wait_for_leader(&all[from].raft, WAIT).await.unwrap() as usize - 1;
        all[leader].settle(&nodes).await;
        assert_eq!(all[leader].active(), 0);
    }
    let canceled = mq.only("cancel");
    assert_eq!((mq.only("accept").len(), canceled.len()), (4, 4));
    assert!(canceled.iter().all(|c| c.ends_with("ContractDelisted")));
    stop(nodes).await;
}
