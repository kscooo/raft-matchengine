use super::matching::{market, matching_pair};
use super::*;
use match_core::{CancelReason, RejectReason};

#[tokio::test]
async fn fok_counts_only_other_users_within_the_limit_on_both_sides() {
    for (maker, worse) in [(Side::Ask, 101), (Side::Bid, 99)] {
        let (v, l, mq) = matching_pair(Default::default()).await;
        let g = v.group(1).unwrap();
        for (id, price, qty) in [(1, 100, 2), (2, 100, 9), (3, 100, 3), (4, worse, 1)] {
            submit(g, limit(id, maker, price, qty, TimeInForce::Gtc)).await;
        }
        let fok = |id, price| by_user(2, limit(id, maker.opposite(), price, 6, TimeInForce::Fok));
        let before = g.state_machine.depth_for(1, 2).await;
        let rejected = g.submit(fok(5, 100)).await.unwrap();
        assert_eq!(
            rejected.rejection,
            Some(RejectReason::FokInsufficientLiquidity)
        );
        assert_eq!(rejected.trades_executed, 0);
        assert_eq!(g.state_machine.depth_for(1, 2).await, before);

        let filled = g.submit(fok(6, worse)).await.unwrap();
        assert_eq!((filled.rejection, filled.trades_executed), (None, 3));
        let follower = &l.group(1).unwrap().state_machine;
        wait_until!(follower.confirmed_watermark().await == filled.applied_log_index);
        assert_eq!(follower.active_orders().await, 0);
        assert_eq!(
            follower.state_hash().await,
            g.state_machine.state_hash().await
        );
        assert_eq!(mq.assert_contiguous_no_gaps().unwrap(), filled.last_seq);
        assert!(matches!(
            &mq.snapshot_events()[8..],
            [
                MatchEvent::OrderRejected { order_id: 5, .. },
                MatchEvent::TradeExecuted {
                    maker_order_id: 1,
                    qty: 2,
                    ..
                },
                MatchEvent::OrderCanceled {
                    order_id: 2,
                    canceled_qty: 9,
                    reason: CancelReason::SelfTradePrevention,
                    ..
                },
                MatchEvent::TradeExecuted {
                    maker_order_id: 3,
                    qty: 3,
                    ..
                },
                MatchEvent::BookLevelDelta {
                    price: 100,
                    total_qty: 0,
                    order_count: 0,
                    ..
                },
                MatchEvent::TradeExecuted {
                    maker_order_id: 4,
                    qty: 1,
                    ..
                },
                MatchEvent::BookLevelDelta {
                    total_qty: 0,
                    order_count: 0,
                    ..
                }
            ]
        ));
        v.shutdown().await;
        l.shutdown().await;
    }
}

#[tokio::test]
async fn post_only_leaves_own_maker_and_market_does_not_reprice_after_stp() {
    let (v, l, mq) = matching_pair(Default::default()).await;
    let g = v.group(1).unwrap();
    submit(g, limit(1, Side::Ask, 100, 5, TimeInForce::Gtc)).await;
    submit(g, limit(2, Side::Ask, 101, 4, TimeInForce::Gtc)).await;
    submit(g, limit(3, Side::Bid, 100, 2, TimeInForce::Ioc)).await;
    let post = by_user(1, limit(4, Side::Bid, 100, 1, TimeInForce::PostOnly));
    assert_eq!(
        g.submit(post).await.unwrap().rejection,
        Some(RejectReason::PostOnlyWouldCross)
    );
    assert_eq!(
        g.state_machine.depth_for(1, 2).await.unwrap().1,
        [(100, 3), (101, 4)]
    );

    let r = g
        .submit(by_user(1, market(5, Side::Bid, 1, 0, None)))
        .await
        .unwrap();
    assert_eq!((r.rejection, r.trades_executed), (None, 0));
    let follower = &l.group(1).unwrap().state_machine;
    wait_until!(follower.confirmed_watermark().await == r.applied_log_index);
    assert_eq!(follower.depth_for(1, 2).await.unwrap().1, [(101, 4)]);
    let events = mq.snapshot_events();
    let tail = &events[7..];
    assert!(matches!(
        tail,
        [
            MatchEvent::OrderCanceled {
                order_id: 1,
                user_id: 1,
                canceled_qty: 3,
                reason: CancelReason::SelfTradePrevention,
                ..
            },
            MatchEvent::BookLevelDelta {
                price: 100,
                total_qty: 0,
                order_count: 0,
                ..
            },
            MatchEvent::OrderCanceled {
                order_id: 5,
                canceled_qty: 1,
                reason: CancelReason::IocRemainder,
                ..
            }
        ]
    ));
    assert_eq!(tail.iter().filter_map(MatchEvent::to_public).count(), 1);
    assert_eq!(
        g.submit(market(6, Side::Bid, 1, 0, None))
            .await
            .unwrap()
            .trades_executed,
        1
    );
    v.shutdown().await;
    l.shutdown().await;
}

#[tokio::test]
async fn market_skips_own_quote_without_using_up_the_taker_quantity() {
    for (cap, expected) in [
        (None, vec![(101, 10), (102, 5)]),
        (Some(101), vec![(101, 10)]),
    ] {
        let (v, l, mq) = matching_pair(Default::default()).await;
        let g = v.group(1).unwrap();
        for (id, price) in [(1, 100), (2, 101), (3, 102)] {
            submit(g, limit(id, Side::Ask, price, 10, TimeInForce::Gtc)).await;
        }
        let bid = by_user(1, market(4, Side::Bid, 15, 200, cap));
        let r = g.submit(bid).await.unwrap();
        assert_eq!(r.trades_executed as usize, expected.len());
        wait_until!(g.state_machine.confirmed_watermark().await == r.applied_log_index);
        let fills: Vec<_> = mq
            .snapshot_events()
            .into_iter()
            .filter_map(|ev| match ev {
                MatchEvent::TradeExecuted {
                    maker_user_id,
                    taker_user_id,
                    price,
                    qty,
                    ..
                } => {
                    assert_ne!(maker_user_id, taker_user_id);
                    Some((price, qty))
                }
                _ => None,
            })
            .collect();
        assert_eq!(fills, expected);
        v.shutdown().await;
        l.shutdown().await;
    }
}

#[tokio::test]
async fn wal_replay_preserves_stp_fifo_and_deduplication() {
    let dir = tempfile::tempdir().unwrap();
    let router = InMemoryRouter::new(Telemetry::new());
    let mq = MemoryDownstream::new();
    let opts = wal(&dir, NodeRole::Voter);
    let mut n = node(1, &router);
    n.add_contract_group(opts.clone(), Some(mq.clone()), None)
        .await
        .unwrap();
    bootstrap(&n).await;
    let g = n.group(1).unwrap();
    for (id, user) in [(1, 1), (2, 1), (3, 3), (4, 1)] {
        submit(g, by_user(user, order(id, Side::Ask))).await;
    }
    let bid = by_user(1, order(5, Side::Bid));
    let r = g.submit(bid).await.unwrap();
    assert_eq!(r.trades_executed, 1);
    wait_until!(g.state_machine.confirmed_watermark().await == r.applied_log_index);
    assert!(matches!(
        &mq.snapshot_events()[8..],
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
            MatchEvent::TradeExecuted {
                maker_order_id: 3,
                taker_order_id: 5,
                ..
            },
            MatchEvent::BookLevelDelta {
                total_qty: 1,
                order_count: 1,
                ..
            }
        ]
    ));
    let hash = g.state_machine.state_hash().await;
    g.raft.write_blank().await.unwrap();
    n.shutdown().await;

    let mut restarted = node(1, &router);
    let g = restarted
        .add_contract_group(opts, Some(mq.clone()), None)
        .await
        .unwrap();
    wait_until_this_node_is_leader(&g.raft, WAIT).await.unwrap();
    assert_eq!(g.state_machine.state_hash().await, hash);
    for retry in [order(1, Side::Ask), bid] {
        assert_eq!(
            g.submit(retry).await.unwrap().rejection,
            Some(RejectReason::DuplicateOrderId)
        );
    }
    let next = g.submit(by_user(1, order(6, Side::Bid))).await.unwrap();
    assert_eq!(next.trades_executed, 0);
    assert_eq!(
        g.state_machine.depth_for(1, 1).await.unwrap(),
        (vec![(100, 1)], vec![])
    );
    let last = g
        .submit(MatchCommand::CancelOrder {
            order_id: 6,
            user_id: 1,
        })
        .await
        .unwrap();
    wait_until!(g.state_machine.confirmed_watermark().await == last.applied_log_index);
    assert_eq!(g.state_machine.active_orders().await, 0);
    assert_eq!(mq.duplicate_event_count(), 0);
    assert_eq!(mq.assert_contiguous_no_gaps().unwrap(), last.last_seq);
    assert!(matches!(
        &mq.snapshot_events()[14..],
        [
            MatchEvent::OrderCanceled {
                order_id: 4,
                reason: CancelReason::SelfTradePrevention,
                ..
            },
            MatchEvent::BookLevelDelta {
                side: Side::Ask,
                total_qty: 0,
                ..
            },
            MatchEvent::OrderAccepted { order_id: 6, .. },
            MatchEvent::BookLevelDelta {
                side: Side::Bid,
                total_qty: 1,
                ..
            },
            MatchEvent::OrderCanceled {
                order_id: 6,
                reason: CancelReason::UserRequest,
                ..
            },
            MatchEvent::BookLevelDelta {
                side: Side::Bid,
                total_qty: 0,
                ..
            }
        ]
    ));
    restarted.shutdown().await;
}
