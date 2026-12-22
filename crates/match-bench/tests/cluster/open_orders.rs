use super::matching::{market, matching_pair};
use super::*;
use match_core::{CancelReason, ContractRules, RejectReason};

fn rules(max_open_orders_per_user: u32) -> ContractRules {
    ContractRules {
        max_open_orders_per_user,
        ..Default::default()
    }
}

fn cancel(order_id: u64, user_id: u64) -> MatchCommand {
    MatchCommand::CancelOrder { order_id, user_id }
}

#[tokio::test]
async fn limit_spans_sides_and_prices_but_is_separate_for_each_user_and_contract() {
    let router = InMemoryRouter::new(Telemetry::new());
    let mq = MemoryDownstream::new();
    let opts = |role| {
        GroupOptions::for_contracts(
            1,
            role,
            StorageMode::Memory,
            BTreeMap::from([(7, rules(2)), (8, rules(1))]),
        )
    };
    let (v, l) = start_pair(
        &router,
        opts(NodeRole::Voter),
        opts(NodeRole::SnapshotLearner),
        mq.clone(),
    )
    .await;
    let bid = |id| by_user(1, limit(id, Side::Bid, 99, 2, TimeInForce::Gtc));
    let ask = |id| by_user(1, limit(id, Side::Ask, 101, 2, TimeInForce::PostOnly));
    let full = Some(RejectReason::OpenOrderLimitExceeded);
    let mut last = 0;
    for (contract, cmd, expected) in [
        (7, bid(1), None),
        (7, ask(2), None),
        (7, bid(3), full),
        (7, ask(4), full),
        (7, by_user(2, ask(5)), None),
        (8, bid(1), None),
        (8, ask(2), full),
        (7, cancel(2, 2), Some(RejectReason::UnauthorizedCancel)),
        (7, ask(6), full),
        (7, cancel(2, 1), None),
        (7, bid(3), Some(RejectReason::DuplicateOrderId)),
        (7, ask(7), None),
        (8, ask(3), full),
    ] {
        let r = v.submit(contract, cmd).await.unwrap();
        assert_eq!(r.rejection, expected, "{contract} {cmd:?}");
        last = r.applied_log_index;
    }
    let f = &l.group(1).unwrap().state_machine;
    wait_until!(f.confirmed_watermark().await == last);
    assert_eq!(
        f.depth_for(7, 3).await.unwrap(),
        (vec![(99, 2)], vec![(101, 4)])
    );
    assert_eq!(f.depth_for(8, 3).await.unwrap(), (vec![(99, 2)], vec![]));
    assert_eq!(
        f.state_hash().await,
        v.group(1).unwrap().state_machine.state_hash().await
    );
    mq.assert_contiguous_no_gaps().unwrap();
    v.shutdown().await;
    l.shutdown().await;
}

#[tokio::test]
async fn at_limit_takers_can_fill_and_only_a_gtc_remainder_is_canceled() {
    let (v, l, mq) = matching_pair(rules(1)).await;
    let g = v.group(1).unwrap();
    submit(g, limit(1, Side::Bid, 90, 1, TimeInForce::Gtc)).await;
    submit(g, limit(2, Side::Ask, 100, 5, TimeInForce::Gtc)).await;
    let buy = |id, qty, tif| by_user(1, limit(id, Side::Bid, 100, qty, tif));
    for (cmd, reason) in [
        (
            buy(3, 1, TimeInForce::PostOnly),
            RejectReason::PostOnlyWouldCross,
        ),
        (
            buy(4, 6, TimeInForce::Fok),
            RejectReason::FokInsufficientLiquidity,
        ),
    ] {
        assert_eq!(g.submit(cmd).await.unwrap().rejection, Some(reason));
    }
    for cmd in [
        buy(5, 1, TimeInForce::Fok),
        buy(6, 1, TimeInForce::Ioc),
        by_user(1, market(7, Side::Bid, 1, 0, Some(100))),
        buy(8, 1, TimeInForce::Gtc),
        buy(9, 3, TimeInForce::Gtc),
    ] {
        let r = g.submit(cmd).await.unwrap();
        assert_eq!((r.rejection, r.trades_executed), (None, 1));
    }
    let r = g.submit(buy(10, 1, TimeInForce::Gtc)).await.unwrap();
    assert_eq!(r.rejection, Some(RejectReason::OpenOrderLimitExceeded));
    let f = &l.group(1).unwrap().state_machine;
    wait_until!(f.confirmed_watermark().await == r.applied_log_index);
    assert_eq!(f.depth_for(1, 2).await.unwrap(), (vec![(90, 1)], vec![]));
    assert_eq!(f.state_hash().await, g.state_machine.state_hash().await);
    assert_eq!(mq.assert_contiguous_no_gaps().unwrap(), r.last_seq);
    assert!(matches!(
        mq.snapshot_events().as_slice(),
        [
            ..,
            MatchEvent::TradeExecuted {
                taker_order_id: 9,
                qty: 1,
                ..
            },
            MatchEvent::BookLevelDelta { total_qty: 0, .. },
            MatchEvent::OrderCanceled {
                order_id: 9,
                canceled_qty: 2,
                reason: CancelReason::OpenOrderLimitExceeded,
                ..
            },
            MatchEvent::OrderRejected {
                order_id: 10,
                reason: RejectReason::OpenOrderLimitExceeded,
                ..
            }
        ]
    ));
    v.shutdown().await;
    l.shutdown().await;
}

#[tokio::test]
async fn only_removal_releases_capacity_and_stp_can_reuse_it_immediately() {
    let (v, l, mq) = matching_pair(rules(1)).await;
    let g = v.group(1).unwrap();
    let own = |id, side| by_user(1, limit(id, side, 100, 2, TimeInForce::Gtc));
    let full = Some(RejectReason::OpenOrderLimitExceeded);
    let mut last = 0;
    for (cmd, rejection, trades) in [
        (own(1, Side::Ask), None, 0),
        (order(2, Side::Bid), None, 1),
        (own(3, Side::Ask), full, 0),
        (order(4, Side::Bid), None, 1),
        (own(5, Side::Ask), None, 0),
        (own(6, Side::Bid), None, 0),
        (own(7, Side::Bid), full, 0),
    ] {
        let r = g.submit(cmd).await.unwrap();
        assert_eq!((r.rejection, r.trades_executed), (rejection, trades));
        last = r.applied_log_index;
    }
    let f = &l.group(1).unwrap().state_machine;
    wait_until!(f.confirmed_watermark().await == last);
    assert_eq!(f.state_hash().await, g.state_machine.state_hash().await);
    assert_eq!(f.depth_for(1, 1).await.unwrap(), (vec![(100, 2)], vec![]));
    assert!(matches!(
        mq.snapshot_events().as_slice(),
        [
            ..,
            MatchEvent::OrderCanceled {
                order_id: 5,
                reason: CancelReason::SelfTradePrevention,
                ..
            },
            MatchEvent::BookLevelDelta { total_qty: 0, .. },
            MatchEvent::OrderAccepted {
                order_id: 6,
                resting_qty: 2,
                ..
            },
            MatchEvent::BookLevelDelta { total_qty: 2, .. },
            MatchEvent::OrderRejected { order_id: 7, .. }
        ]
    ));
    v.shutdown().await;
    l.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_user_limit_allows_multiple_users_to_supply_over_a_thousand_fills() {
    let (v, l, mq) = matching_pair(Default::default()).await;
    let g = v.group(1).unwrap();
    assert_eq!(g.contracts[&1].max_open_orders_per_user, 500);
    for start in (1..=1001).step_by(64) {
        for r in futures::future::join_all(
            (start..(start + 64).min(1002))
                .map(|id| g.submit(by_user(1 + (id - 1) / 500, order(id, Side::Ask)))),
        )
        .await
        {
            assert_eq!(r.unwrap().rejection, None);
        }
    }
    let extra = by_user(1, order(1002, Side::Ask));
    assert_eq!(
        g.submit(extra).await.unwrap().rejection,
        Some(RejectReason::OpenOrderLimitExceeded)
    );
    let r = g
        .submit(market(1003, Side::Bid, 1001, 0, Some(100)))
        .await
        .unwrap();
    assert_eq!((r.trades_executed, r.rejection), (1001, None));
    let f = &l.group(1).unwrap().state_machine;
    wait_until!(f.confirmed_watermark().await == r.applied_log_index);
    assert_eq!(f.active_orders().await, 0);
    assert_eq!(f.state_hash().await, g.state_machine.state_hash().await);
    assert_eq!(mq.assert_contiguous_no_gaps().unwrap(), r.last_seq);
    v.shutdown().await;
    l.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_rebuilds_user_counts_from_snapshot_and_wal_tail() {
    let (endpoint, _service) = s3::mock().await;
    let router = InMemoryRouter::new(Telemetry::new());
    let dir = tempfile::tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let opts = |role| {
        let mut o = wal(&dir, role);
        o.s3_snapshots = Some(endpoint.client());
        o.contracts.insert(1, rules(2));
        o
    };
    let mut invalid = opts(NodeRole::Voter);
    invalid.contracts.insert(1, rules(0));
    assert!(
        node(1, &router)
            .add_contract_group(invalid, Some(mq.clone()), None)
            .await
            .is_err()
    );
    let (v, l) = start_pair(
        &router,
        opts(NodeRole::Voter),
        opts(NodeRole::SnapshotLearner),
        mq.clone(),
    )
    .await;
    let g = v.group(1).unwrap();
    let producer = l.group(1).unwrap();
    let ask = |id| by_user(1, order(id, Side::Ask));
    let first = submit(g, ask(1)).await;
    let other = |id| by_user(u64::MAX, limit(id, Side::Ask, 99, 1, TimeInForce::Gtc));
    submit(g, other(20)).await;
    let second = submit(g, ask(2)).await;
    wait_until!(producer.state_machine.confirmed_watermark().await == second);
    producer.raft.trigger().snapshot().await.unwrap();
    wait_until!(
        g.raft
            .metrics()
            .borrow_watched()
            .purged
            .is_some_and(|id| id.index >= first)
    );
    router.unregister_node(2);
    l.shutdown().await;
    submit(g, cancel(1, 1)).await;
    let last = submit(g, ask(3)).await;
    wait_until!(g.state_machine.confirmed_watermark().await == last);
    let hash = g.state_machine.state_hash().await;
    g.raft.write_blank().await.unwrap();
    v.shutdown().await;
    let mut n = node(1, &router);
    let mut wrong = opts(NodeRole::Voter);
    wrong.contracts.insert(1, rules(3));
    assert!(
        n.add_contract_group(wrong, Some(mq.clone()), None)
            .await
            .is_err()
    );
    let g = n
        .add_contract_group(opts(NodeRole::Voter), Some(mq.clone()), None)
        .await
        .unwrap();
    wait_until_this_node_is_leader(&g.raft, WAIT).await.unwrap();
    assert_eq!(g.state_machine.state_hash().await, hash);
    assert_eq!(
        g.submit(ask(4)).await.unwrap().rejection,
        Some(RejectReason::OpenOrderLimitExceeded)
    );
    assert_eq!(g.submit(other(21)).await.unwrap().rejection, None);
    assert_eq!(
        g.submit(other(22)).await.unwrap().rejection,
        Some(RejectReason::OpenOrderLimitExceeded)
    );
    assert_eq!(g.submit(cancel(2, 1)).await.unwrap().rejection, None);
    let r = g.submit(ask(5)).await.unwrap();
    assert_eq!(r.rejection, None);
    wait_until!(g.state_machine.confirmed_watermark().await == r.applied_log_index);
    assert_eq!(mq.assert_contiguous_no_gaps().unwrap(), r.last_seq);
    n.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recycled_counters_isolate_returning_and_new_users_after_a_sweep() {
    let (v, l, mq) = matching_pair(rules(2)).await;
    let g = v.group(1).unwrap();
    let ask = |id, user| by_user(user, order(id, Side::Ask));
    let full = Some(RejectReason::OpenOrderLimitExceeded);
    let owner = |i: u64| i.wrapping_mul(u64::MAX);
    for i in 0..64 {
        submit(g, ask(i + 1, owner(i))).await;
    }
    for i in 0..16 {
        submit(g, ask(65 + i, owner(i))).await;
    }
    let r = g
        .submit(by_user(7, limit(81, Side::Bid, 100, 64, TimeInForce::Fok)))
        .await
        .unwrap();
    assert_eq!((r.rejection, r.trades_executed), (None, 64));
    for i in 0..16 {
        let returning = owner(16 + i);
        let fresh = owner(64 + i);
        let kept = owner(i);
        let id = 100 + i * 10;
        for (cmd, reason) in [
            (ask(id, returning), None),
            (ask(id + 1, fresh), None),
            (ask(id + 2, kept), None),
            (ask(id + 3, kept), full),
            (ask(id + 4, returning), None),
            (ask(id + 5, returning), full),
            (cancel(id + 1, fresh), None),
            (ask(id + 6, fresh), None),
            (ask(id + 7, fresh), None),
            (ask(id + 8, fresh), full),
        ] {
            let r = g.submit(cmd).await.unwrap();
            assert_eq!(r.rejection, reason, "{cmd:?}");
        }
    }
    let r = g
        .submit(by_user(7, limit(300, Side::Bid, 100, 96, TimeInForce::Ioc)))
        .await
        .unwrap();
    assert_eq!((r.rejection, r.trades_executed), (None, 96));
    let f = &l.group(1).unwrap().state_machine;
    wait_until!(f.confirmed_watermark().await == r.applied_log_index);
    assert_eq!(f.active_orders().await, 0);
    assert_eq!(f.state_hash().await, g.state_machine.state_hash().await);
    assert_eq!(mq.assert_contiguous_no_gaps().unwrap(), r.last_seq);
    v.shutdown().await;
    l.shutdown().await;
}
