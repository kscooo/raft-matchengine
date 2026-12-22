use super::*;

const FULL: Option<RejectReason> = Some(OpenOrderLimitExceeded);

fn rules(max_open_orders_per_user: u32) -> ContractRules {
    ContractRules {
        max_open_orders_per_user,
        ..Default::default()
    }
}

#[tokio::test]
async fn limit_spans_sides_and_prices_but_is_separate_for_each_user_and_contract() {
    let mq = MemoryDownstream::new();
    let opts = |role| GroupOptions {
        contracts: [(7, rules(2)), (8, rules(1))].into(),
        ..memory(role)
    };
    let (_, nodes) = start(PAIR, opts, |_| mq.clone()).await;
    let [g, f] = groups(&nodes);
    let bid = |id| by_user(1, gtc(id, Bid, 99, 2));
    let ask = |id| by_user(1, place(id, Ask, 101, 2, PostOnly));
    for (contract, cmd, rejection) in [
        (7, bid(1), None),
        (7, ask(2), None),
        (7, bid(3), FULL),
        (7, ask(4), FULL),
        (7, by_user(2, ask(5)), None),
        (8, bid(1), None),
        (8, ask(2), FULL),
        (7, cancel(2, 2), Some(UnauthorizedCancel)),
        (7, ask(6), FULL),
        (7, cancel(2, 1), None),
        (7, bid(3), Some(DuplicateOrderId)),
        (7, ask(7), None),
        (8, ask(3), FULL),
    ] {
        g.check_on(contract, cmd, rejection, 0).await;
    }
    g.settle(&nodes).await;
    assert_eq!(f.depth(7).await, (vec![(99, 2)], vec![(101, 4)]));
    assert_eq!(f.depth(8).await, (vec![(99, 2)], vec![]));
    finish(nodes, &mq).await;
}

#[tokio::test]
async fn at_limit_takers_can_fill_and_only_a_gtc_remainder_is_canceled() {
    let (nodes, mq) = pair(rules(1)).await;
    let [g, f] = groups(&nodes);
    g.send(gtc(1, Bid, 90, 1)).await;
    g.send(gtc(2, Ask, 100, 5)).await;
    let buy = |id, qty, tif| by_user(1, place(id, Bid, 100, qty, tif));
    for (cmd, rejection, trades) in [
        (buy(3, 1, PostOnly), Some(PostOnlyWouldCross), 0),
        (buy(4, 6, Fok), Some(FokInsufficientLiquidity), 0),
        (buy(5, 1, Fok), None, 1),
        (buy(6, 1, Ioc), None, 1),
        (by_user(1, market(7, Bid, 1, 0, Some(100))), None, 1),
        (buy(8, 1, Gtc), None, 1),
        (buy(9, 3, Gtc), None, 1),
        (buy(10, 1, Gtc), FULL, 0),
    ] {
        g.check(cmd, rejection, trades).await;
    }
    g.settle(&nodes).await;
    assert_eq!(f.depth(1).await, (vec![(90, 1)], vec![]));
    assert!(trail(&mq).ends_with(&[
        "trade 9x2 1@100 left 0".into(),
        "Ask 100 0/0".into(),
        "cancel 9 2 OpenOrderLimitExceeded".into(),
        "reject 10 OpenOrderLimitExceeded".into()
    ]));
    finish(nodes, &mq).await;
}

#[tokio::test]
async fn only_removal_releases_capacity_and_stp_can_reuse_it_immediately() {
    let (nodes, mq) = pair(rules(1)).await;
    let [g, f] = groups(&nodes);
    let own = |id, side| by_user(1, gtc(id, side, 100, 2));
    for (cmd, rejection, trades) in [
        (own(1, Ask), None, 0),
        (order(2, Bid), None, 1),
        (own(3, Ask), FULL, 0),
        (order(4, Bid), None, 1),
        (own(5, Ask), None, 0),
        (own(6, Bid), None, 0),
        (own(7, Bid), FULL, 0),
    ] {
        g.check(cmd, rejection, trades).await;
    }
    g.settle(&nodes).await;
    assert_eq!(f.depth(1).await, (vec![(100, 2)], vec![]));
    assert!(trail(&mq).ends_with(&[
        "cancel 5 2 SelfTradePrevention".into(),
        "Ask 100 0/0".into(),
        "accept 6 2".into(),
        "Bid 100 2/1".into(),
        "reject 7 OpenOrderLimitExceeded".into()
    ]));
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_user_limit_allows_multiple_users_to_supply_over_a_thousand_fills() {
    let (nodes, mq) = pair(Default::default()).await;
    let [g, f] = groups(&nodes);
    assert_eq!(g.contracts[&1].max_open_orders_per_user, 500);
    let ids: Vec<_> = (1..=1001).collect();
    for ids in ids.chunks(64) {
        let asks = ids
            .iter()
            .map(|id| by_user(1 + (id - 1) / 500, order(*id, Ask)));
        futures::future::join_all(asks.map(|ask| g.check(ask, None, 0))).await;
    }
    g.check(by_user(1, order(1002, Ask)), FULL, 0).await;
    let sweep = market(1003, Bid, 1001, 0, Some(100));
    g.check(sweep, None, 1001).await;
    g.settle(&nodes).await;
    assert_eq!(f.active().await, 0);
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_rebuilds_user_counts_from_snapshot_and_wal_tail() {
    let (endpoint, _service) = s3::mock().await;
    let dir = tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let opts = |role, limit| GroupOptions {
        contracts: [(1, rules(limit))].into(),
        ..wal_s3(&dir, role, &endpoint)
    };
    refused(&mut node(1, &InMemoryRouter::default()), opts(Voter, 0)).await;
    let (router, [voter, learner]) = start(PAIR, |role| opts(role, 2), |_| mq.clone()).await;
    let g = group(&voter);
    let ask = |id| by_user(1, order(id, Ask));
    let other = |id| by_user(u64::MAX, gtc(id, Ask, 99, 1));
    g.send(ask(1)).await;
    g.send(other(20)).await;
    let second = g.send(ask(2)).await;
    group(&learner).publish_to(g, second).await;
    leave(learner).await;
    g.send(cancel(1, 1)).await;
    let last = g.send(ask(3)).await;
    g.confirm(last).await;
    let hash = g.hash().await;
    g.raft.write_blank().await.unwrap();
    leave(voter).await;

    refused(&mut node(1, &router), opts(Voter, 3)).await;
    let n = open(1, &router, opts(Voter, 2), mq.clone()).await;
    let g = group(&n);
    g.leads().await;
    assert_eq!(g.hash().await, hash);
    let mut last = 0;
    for (cmd, rejection) in [
        (ask(4), FULL),
        (other(21), None),
        (other(22), FULL),
        (cancel(2, 1), None),
        (ask(5), None),
    ] {
        last = g.check(cmd, rejection, 0).await;
    }
    g.confirm(last).await;
    finish([n], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recycled_counters_isolate_returning_and_new_users_after_a_sweep() {
    let (nodes, mq) = pair(rules(2)).await;
    let [g, f] = groups(&nodes);
    let ask = |id, user| by_user(user, order(id, Ask));
    let owner = |i: u64| i.wrapping_mul(u64::MAX);
    for i in 0..80 {
        g.check(ask(i + 1, owner(i % 64)), None, 0).await;
    }
    let sweep = by_user(7, place(81, Bid, 100, 64, Fok));
    g.check(sweep, None, 64).await;
    for i in 0..16 {
        let (kept, returning, fresh) = (owner(i), owner(16 + i), owner(64 + i));
        let id = 100 + i * 10;
        for (cmd, rejection) in [
            (ask(id, returning), None),
            (ask(id + 1, fresh), None),
            (ask(id + 2, kept), None),
            (ask(id + 3, kept), FULL),
            (ask(id + 4, returning), None),
            (ask(id + 5, returning), FULL),
            (cancel(id + 1, fresh), None),
            (ask(id + 6, fresh), None),
            (ask(id + 7, fresh), None),
            (ask(id + 8, fresh), FULL),
        ] {
            g.check(cmd, rejection, 0).await;
        }
    }
    let sweep = by_user(7, place(300, Bid, 100, 96, Ioc));
    g.check(sweep, None, 96).await;
    g.settle(&nodes).await;
    assert_eq!(f.active().await, 0);
    finish(nodes, &mq).await;
}
