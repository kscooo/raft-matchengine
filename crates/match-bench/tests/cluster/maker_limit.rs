use super::matching::{market, matching_pair};
use super::*;
use match_core::{CancelReason, ContractRules, RejectReason};

fn rules(max_fok_makers: u32) -> ContractRules {
    ContractRules {
        max_fok_makers,
        ..Default::default()
    }
}

#[tokio::test]
async fn fok_counts_own_makers_and_can_fill_on_the_last_allowed_order() {
    for (maker, worse) in [(Side::Ask, 101), (Side::Bid, 99)] {
        let (v, l, mq) = matching_pair(rules(3)).await;
        let g = v.group(1).unwrap();
        for (id, price, qty) in [(1, 100, 8), (2, 100, 1), (3, worse, 3), (4, worse, 9)] {
            submit(g, limit(id, maker, price, qty, TimeInForce::Gtc)).await;
        }
        let fok =
            |id, price, qty| by_user(1, limit(id, maker.opposite(), price, qty, TimeInForce::Fok));
        let before = g.state_machine.depth_for(1, 2).await;
        for (cmd, reason) in [
            (fok(5, worse, 5), RejectReason::MakerLimitExceeded),
            (fok(5, worse, 5), RejectReason::DuplicateOrderId),
            (fok(6, 100, 2), RejectReason::FokInsufficientLiquidity),
        ] {
            let r = g.submit(cmd).await.unwrap();
            assert_eq!((r.trades_executed, r.rejection), (0, Some(reason)));
            assert_eq!(g.state_machine.depth_for(1, 2).await, before);
        }
        let r = g.submit(fok(7, worse, 3)).await.unwrap();
        assert_eq!((r.trades_executed, r.rejection), (2, None));
        let follower = &l.group(1).unwrap().state_machine;
        wait_until!(follower.confirmed_watermark().await == r.applied_log_index);
        assert_eq!(
            follower.state_hash().await,
            g.state_machine.state_hash().await
        );
        assert_eq!(mq.assert_contiguous_no_gaps().unwrap(), r.last_seq);
        assert!(matches!(
            &mq.snapshot_events()[8..],
            [
                MatchEvent::OrderRejected {
                    reason: RejectReason::MakerLimitExceeded,
                    ..
                },
                MatchEvent::OrderRejected {
                    reason: RejectReason::DuplicateOrderId,
                    ..
                },
                MatchEvent::OrderRejected {
                    reason: RejectReason::FokInsufficientLiquidity,
                    ..
                },
                MatchEvent::OrderCanceled {
                    order_id: 1,
                    reason: CancelReason::SelfTradePrevention,
                    ..
                },
                MatchEvent::TradeExecuted {
                    maker_order_id: 2,
                    qty: 1,
                    ..
                },
                MatchEvent::BookLevelDelta { total_qty: 0, .. },
                MatchEvent::TradeExecuted {
                    maker_order_id: 3,
                    qty: 2,
                    maker_remaining: 1,
                    ..
                },
                MatchEvent::BookLevelDelta {
                    total_qty: 10,
                    order_count: 2,
                    ..
                },
            ]
        ));
        v.shutdown().await;
        l.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_limit_bounds_sparse_fok_across_price_levels() {
    let (v, l, mq) = matching_pair(Default::default()).await;
    let g = v.group(1).unwrap();
    assert_eq!(g.contracts[&1].max_fok_makers, 1_000);
    for first in (1..=1001).step_by(64) {
        let results = futures::future::join_all(
            (first..(first + 64).min(1002))
                .map(|id| g.submit(limit(id, Side::Ask, id as i64, 1, TimeInForce::Gtc))),
        )
        .await;
        for r in results {
            assert_eq!(r.unwrap().rejection, None);
        }
    }
    let fok = |id, price, qty| limit(id, Side::Bid, price, qty, TimeInForce::Fok);
    for (cmd, reason) in [
        (
            fok(1002, 1000, 1001),
            RejectReason::FokInsufficientLiquidity,
        ),
        (fok(1003, 1001, 1001), RejectReason::MakerLimitExceeded),
    ] {
        let r = g.submit(cmd).await.unwrap();
        assert_eq!((r.trades_executed, r.rejection), (0, Some(reason)));
        assert_eq!(g.state_machine.active_orders().await, 1001);
    }
    let r = g.submit(fok(1004, 1001, 1000)).await.unwrap();
    assert_eq!((r.trades_executed, r.rejection), (1000, None));
    let follower = &l.group(1).unwrap().state_machine;
    wait_until!(follower.confirmed_watermark().await == r.applied_log_index);
    assert_eq!(
        follower.depth_for(1, 2).await.unwrap(),
        (vec![], vec![(1001, 1)])
    );
    assert_eq!(
        follower.state_hash().await,
        g.state_machine.state_hash().await
    );
    assert_eq!(mq.assert_contiguous_no_gaps().unwrap(), r.last_seq);
    v.shutdown().await;
    l.shutdown().await;
}

#[tokio::test]
async fn gtc_ioc_and_market_keep_matching_beyond_the_fok_limit() {
    for taker in [
        limit(4, Side::Bid, 101, 4, TimeInForce::Gtc),
        limit(4, Side::Bid, 101, 4, TimeInForce::Ioc),
        market(4, Side::Bid, 4, 200, Some(101)),
    ] {
        let (v, l, mq) = matching_pair(rules(2)).await;
        let g = v.group(1).unwrap();
        for (id, price) in [(1, 100), (2, 101), (3, 101)] {
            submit(g, limit(id, Side::Ask, price, 2, TimeInForce::Gtc)).await;
        }
        let r = g.submit(by_user(1, taker)).await.unwrap();
        assert_eq!((r.trades_executed, r.rejection), (2, None));
        let follower = &l.group(1).unwrap().state_machine;
        wait_until!(follower.confirmed_watermark().await == r.applied_log_index);
        assert_eq!(follower.active_orders().await, 0);
        assert_eq!(
            follower.state_hash().await,
            g.state_machine.state_hash().await
        );
        assert!(matches!(
            &mq.snapshot_events()[6..],
            [
                MatchEvent::OrderCanceled {
                    order_id: 1,
                    reason: CancelReason::SelfTradePrevention,
                    ..
                },
                MatchEvent::BookLevelDelta { total_qty: 0, .. },
                MatchEvent::TradeExecuted {
                    maker_order_id: 2,
                    qty: 2,
                    ..
                },
                MatchEvent::TradeExecuted {
                    maker_order_id: 3,
                    qty: 2,
                    ..
                },
                MatchEvent::BookLevelDelta {
                    total_qty: 0,
                    order_count: 0,
                    ..
                },
            ]
        ));
        v.shutdown().await;
        l.shutdown().await;
    }
}

#[tokio::test]
async fn gtc_rests_and_ioc_expires_after_sweeping_the_eligible_levels() {
    for tif in [TimeInForce::Gtc, TimeInForce::Ioc] {
        let (v, l, mq) = matching_pair(rules(2)).await;
        let g = v.group(1).unwrap();
        for (id, price) in [(1, 100), (2, 100), (3, 99)] {
            submit(g, limit(id, Side::Bid, price, 1, TimeInForce::Gtc)).await;
        }
        let r = g.submit(limit(4, Side::Ask, 100, 4, tif)).await.unwrap();
        assert_eq!((r.trades_executed, r.rejection), (2, None));
        let follower = &l.group(1).unwrap().state_machine;
        wait_until!(follower.confirmed_watermark().await == r.applied_log_index);
        assert_eq!(
            follower.state_hash().await,
            g.state_machine.state_hash().await
        );
        let events = mq.snapshot_events();
        if tif == TimeInForce::Gtc {
            assert!(matches!(
                events.last(),
                Some(MatchEvent::BookLevelDelta {
                    side: Side::Ask,
                    price: 100,
                    total_qty: 2,
                    ..
                })
            ));
        } else {
            assert!(matches!(
                events.last(),
                Some(MatchEvent::OrderCanceled {
                    order_id: 4,
                    canceled_qty: 2,
                    reason: CancelReason::IocRemainder,
                    ..
                })
            ));
        }
        v.shutdown().await;
        l.shutdown().await;
    }
}

#[tokio::test]
async fn stp_can_remove_more_than_the_fok_limit_and_wal_replay_preserves_the_remainder() {
    let dir = tempfile::tempdir().unwrap();
    let router = InMemoryRouter::new(Telemetry::new());
    let mq = MemoryDownstream::new();
    let mut opts = wal(&dir, NodeRole::Voter);
    let mut n = node(1, &router);
    opts.contracts.insert(1, rules(0));
    assert!(
        n.add_contract_group(opts.clone(), Some(mq.clone()), None)
            .await
            .is_err()
    );
    opts.contracts.insert(1, rules(2));
    n.add_contract_group(opts.clone(), Some(mq.clone()), None)
        .await
        .unwrap();
    bootstrap(&n).await;
    let g = n.group(1).unwrap();
    for id in 1..=3 {
        submit(g, by_user(1, order(id, Side::Bid))).await;
    }
    let r = g.submit(by_user(1, order(4, Side::Ask))).await.unwrap();
    assert_eq!((r.trades_executed, r.rejection), (0, None));
    wait_until!(g.state_machine.confirmed_watermark().await == r.applied_log_index);
    assert_eq!(
        g.state_machine.depth_for(1, 2).await.unwrap(),
        (vec![], vec![(100, 1)])
    );
    assert!(matches!(
        &mq.snapshot_events()[6..],
        [
            MatchEvent::OrderCanceled {
                order_id: 1,
                reason: CancelReason::SelfTradePrevention,
                ..
            },
            MatchEvent::OrderCanceled {
                order_id: 2,
                reason: CancelReason::SelfTradePrevention,
                ..
            },
            MatchEvent::OrderCanceled {
                order_id: 3,
                reason: CancelReason::SelfTradePrevention,
                ..
            },
            MatchEvent::BookLevelDelta { total_qty: 0, .. },
            MatchEvent::OrderAccepted {
                order_id: 4,
                resting_qty: 1,
                ..
            },
            MatchEvent::BookLevelDelta {
                total_qty: 1,
                side: Side::Ask,
                ..
            },
        ]
    ));
    let hash = g.state_machine.state_hash().await;
    g.raft.write_blank().await.unwrap();
    n.shutdown().await;
    let mut restarted = node(1, &router);
    let mut mismatch = opts.clone();
    mismatch.contracts.insert(1, rules(3));
    assert!(
        restarted
            .add_contract_group(mismatch, Some(mq.clone()), None)
            .await
            .is_err()
    );
    let g = restarted
        .add_contract_group(opts, Some(mq.clone()), None)
        .await
        .unwrap();
    wait_until_this_node_is_leader(&g.raft, WAIT).await.unwrap();
    assert_eq!(g.state_machine.state_hash().await, hash);
    let filled = g.submit(order(5, Side::Bid)).await.unwrap();
    assert_eq!(filled.trades_executed, 1);
    wait_until!(g.state_machine.confirmed_watermark().await == filled.applied_log_index);
    assert_eq!(mq.assert_contiguous_no_gaps().unwrap(), filled.last_seq);
    restarted.shutdown().await;
}
