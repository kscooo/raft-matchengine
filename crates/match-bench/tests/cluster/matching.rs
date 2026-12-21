use match_core::RejectReason;

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicated_orders_preserve_price_time_priority_and_execution_limits() {
    let router = InMemoryRouter::new(Telemetry::new());
    let sink = MemoryDownstream::new();
    let (voter, learner) = start_pair(
        &router,
        GroupOptions::default_for(1, NodeRole::Voter, StorageMode::Memory),
        GroupOptions::default_for(1, NodeRole::SnapshotLearner, StorageMode::Memory),
        sink.clone(),
    )
    .await;
    let g = voter.group(1).unwrap();
    let cmds = [
        limit(1, Side::Ask, 1100, 10, TimeInForce::Gtc),
        limit(2, Side::Ask, 1000, 5, TimeInForce::Gtc),
        limit(3, Side::Ask, 1000, 7, TimeInForce::Gtc),
        limit(4, Side::Bid, 1000, 5, TimeInForce::PostOnly),
        limit(5, Side::Bid, 1050, 15, TimeInForce::Fok),
        limit(6, Side::Bid, 1100, 8, TimeInForce::Gtc),
        MatchCommand::CancelOrder {
            order_id: 3,
            user_id: 3,
        },
        limit(7, Side::Bid, 1050, 1, TimeInForce::Ioc),
        limit(8, Side::Ask, 1000, 10, TimeInForce::Gtc),
        MatchCommand::PlaceMarket {
            order_id: 9,
            user_id: 9,
            side: Side::Bid,
            qty: 15,
            slippage_bps: 500,
            price_limit: None,
            timestamp_ns: 9,
        },
    ];
    let mut end = 0;
    for cmd in cmds {
        end = submit(g, cmd).await;
    }
    let follower = &learner.group(1).unwrap().state_machine;
    wait_until!(follower.confirmed_watermark().await == end);
    assert_eq!(
        follower.state_hash().await,
        g.state_machine.state_hash().await
    );
    assert_eq!(
        follower.depth_for(1, 2).await.unwrap(),
        (vec![], vec![(1100, 10)])
    );
    let mut trades = vec![];
    let mut rejects = vec![];
    let mut cancels = vec![];
    for event in sink.snapshot_events() {
        match event {
            MatchEvent::TradeExecuted {
                maker_order_id,
                taker_order_id,
                price,
                qty,
                maker_remaining,
                ..
            } => trades.push((maker_order_id, taker_order_id, price, qty, maker_remaining)),
            MatchEvent::OrderRejected {
                order_id, reason, ..
            } => rejects.push((order_id, reason)),
            MatchEvent::OrderCanceled {
                order_id,
                canceled_qty,
                ..
            } => cancels.push((order_id, canceled_qty)),
            _ => {}
        }
    }
    assert_eq!(
        trades,
        [(2, 6, 1000, 5, 0), (3, 6, 1000, 3, 4), (8, 9, 1000, 10, 0)]
    );
    assert_eq!(
        rejects,
        [
            (4, RejectReason::PostOnlyWouldCross),
            (5, RejectReason::FokInsufficientLiquidity)
        ]
    );
    assert_eq!(cancels, [(3, 4), (7, 1), (9, 5)]);
    assert_eq!(sink.snapshot_events(), expected(&cmds));
    assert_eq!(sink.duplicate_event_count(), 0);
    voter.shutdown().await;
    learner.shutdown().await;
}

pub(super) fn market(
    id: u64,
    side: Side,
    qty: u64,
    slippage_bps: u32,
    price_limit: Option<i64>,
) -> MatchCommand {
    MatchCommand::PlaceMarket {
        order_id: id,
        user_id: id,
        side,
        qty,
        slippage_bps,
        price_limit,
        timestamp_ns: id,
    }
}

pub(super) async fn matching_pair(
    rules: match_core::ContractRules,
) -> (TestNode, TestNode, Arc<MemoryDownstream>) {
    let router = InMemoryRouter::new(Telemetry::new());
    let downstream = MemoryDownstream::new();
    let opts = |role| {
        GroupOptions::for_contracts(1, role, StorageMode::Memory, BTreeMap::from([(1, rules)]))
    };
    let (v, l) = start_pair(
        &router,
        opts(NodeRole::Voter),
        opts(NodeRole::SnapshotLearner),
        downstream.clone(),
    )
    .await;
    (v, l, downstream)
}

#[tokio::test]
async fn market_sell_rounds_up_and_cancels_the_49_outside_protection() {
    let (v, l, mq) = matching_pair(Default::default()).await;
    let g = v.group(1).unwrap();
    submit(g, limit(1, Side::Bid, 3, 1, TimeInForce::Gtc)).await;
    submit(g, limit(2, Side::Bid, 2, 100, TimeInForce::Gtc)).await;
    let r = g.submit(market(3, Side::Ask, 50, 500, None)).await.unwrap();
    assert_eq!((r.rejection, r.trades_executed), (None, 1));
    let follower = &l.group(1).unwrap().state_machine;
    wait_until!(follower.confirmed_watermark().await == r.applied_log_index);
    assert_eq!(
        follower.depth_for(1, 4).await.unwrap(),
        (vec![(2, 100)], vec![])
    );
    assert!(matches!(
        &mq.snapshot_events()[4..],
        [
            MatchEvent::TradeExecuted {
                price: 3,
                qty: 1,
                maker_order_id: 1,
                taker_order_id: 3,
                ..
            },
            MatchEvent::BookLevelDelta {
                price: 3,
                total_qty: 0,
                ..
            },
            MatchEvent::OrderCanceled {
                order_id: 3,
                canceled_qty: 49,
                ..
            }
        ]
    ));
    assert_eq!(
        follower.state_hash().await,
        g.state_machine.state_hash().await
    );
    v.shutdown().await;
    l.shutdown().await;
}

#[tokio::test]
async fn market_ioc_respects_best_tick_and_tighter_absolute_bounds_on_both_sides() {
    let (v, l, mq) = matching_pair(match_core::ContractRules {
        tick_size: 5,
        ..Default::default()
    })
    .await;
    let g = v.group(1).unwrap();
    for (i, price) in [100, 105, 110, 90, 85, 80].into_iter().enumerate() {
        submit(
            g,
            limit(
                i as u64 + 1,
                if i < 3 { Side::Ask } else { Side::Bid },
                price,
                1,
                TimeInForce::Gtc,
            ),
        )
        .await;
    }
    for cmd in [
        market(10, Side::Bid, 4, 499, None),
        market(11, Side::Ask, 4, 0, None),
        market(12, Side::Bid, 4, 1000, Some(105)),
        market(13, Side::Ask, 4, 1000, Some(85)),
    ] {
        let r = g.submit(cmd).await.unwrap();
        assert_eq!((r.rejection, r.trades_executed), (None, 1));
    }
    let end = submit(g, market(14, Side::Bid, 4, 0, Some(105))).await;
    let learner = &l.group(1).unwrap().state_machine;
    wait_until!(learner.confirmed_watermark().await == end);
    assert_eq!(
        learner.depth_for(1, 4).await.unwrap(),
        (vec![(80, 1)], vec![(110, 1)])
    );
    let mut fills = vec![];
    let mut cancels = vec![];
    for e in mq.snapshot_events() {
        match e {
            MatchEvent::TradeExecuted {
                taker_order_id,
                price,
                qty,
                ..
            } => fills.push((taker_order_id, price, qty)),
            MatchEvent::OrderCanceled {
                order_id,
                canceled_qty,
                ..
            } => cancels.push((order_id, canceled_qty)),
            _ => {}
        }
    }
    assert_eq!(
        fills,
        [(10, 100, 1), (11, 90, 1), (12, 105, 1), (13, 85, 1)]
    );
    assert_eq!(cancels, [(10, 3), (11, 3), (12, 3), (13, 3), (14, 4)]);
    v.shutdown().await;
    l.shutdown().await;
}

#[tokio::test]
async fn contract_filters_reject_before_matching_and_report_the_exact_command_in_a_batch() {
    use RejectReason::*;
    let rules = match_core::ContractRules {
        tick_size: 5,
        qty_step: 2,
        min_qty: 4,
        max_limit_qty: 20,
        max_market_qty: 8,
        min_notional: 400,
        max_slippage_bps: 500,
        ..Default::default()
    };
    let (v, l, mq) = matching_pair(rules).await;
    let g = v.group(1).unwrap();
    let bid = |id, price, qty| limit(id, Side::Bid, price, qty, TimeInForce::Gtc);
    let cases = [
        (market(1, Side::Bid, 4, 500, None), NoCounterpartyLiquidity),
        (bid(2, 0, 4), InvalidPrice),
        (bid(3, -5, 4), InvalidPrice),
        (bid(4, 101, 4), InvalidPrice),
        (bid(5, 100, 0), InvalidQty),
        (bid(6, 100, 2), InvalidQty),
        (bid(7, 100, 5), InvalidQty),
        (bid(8, 100, 22), InvalidQty),
        (bid(9, 95, 4), NotionalTooSmall),
        (market(10, Side::Ask, 10, 500, None), InvalidQty),
        (market(11, Side::Ask, 4, 501, None), InvalidSlippage),
        (market(12, Side::Ask, 4, u32::MAX, None), InvalidSlippage),
        (market(13, Side::Ask, 4, 500, Some(99)), InvalidPrice),
        (market(14, Side::Bid, 4, 0, Some(-5)), InvalidPrice),
    ];
    let results = futures::future::join_all(cases.iter().map(|(cmd, _)| g.submit(*cmd))).await;
    let mut indexes = vec![];
    for (r, (_, reason)) in results.into_iter().zip(cases) {
        let r = r.unwrap();
        assert_eq!(
            (r.rejection, r.trades_executed, r.commands_processed),
            (Some(reason), 0, 1)
        );
        indexes.push(r.applied_log_index);
    }
    assert!(indexes.windows(2).any(|w| w[0] == w[1]));
    assert_eq!(g.state_machine.active_orders().await, 0);
    let good = g.submit(bid(15, 100, 20)).await.unwrap();
    assert_eq!(good.rejection, None);
    let r = g.submit(market(16, Side::Ask, 8, 500, None)).await.unwrap();
    assert_eq!(r.trades_executed, 1);
    let learner = &l.group(1).unwrap().state_machine;
    wait_until!(learner.confirmed_watermark().await == r.applied_log_index);
    assert_eq!(
        learner.depth_for(1, 1).await.unwrap(),
        (vec![(100, 12)], vec![])
    );
    assert_eq!(
        mq.snapshot_events()
            .iter()
            .filter(|e| matches!(e, MatchEvent::OrderRejected { .. }))
            .count(),
        cases.len()
    );
    v.shutdown().await;
    l.shutdown().await;
}

#[tokio::test]
async fn aggregate_above_u64_max_preserves_fok_depth_fills_and_cancels() {
    let (v, l, mq) = matching_pair(Default::default()).await;
    let g = v.group(1).unwrap();
    let big = u64::MAX;
    let total = u128::from(big) + 10;
    submit(g, limit(1, Side::Ask, i64::MAX, big, TimeInForce::Gtc)).await;
    submit(g, limit(2, Side::Ask, i64::MAX, 10, TimeInForce::Gtc)).await;
    assert_eq!(
        g.state_machine.depth_for(1, 1).await.unwrap().1,
        [(i64::MAX, total)]
    );
    let r = g
        .submit(limit(3, Side::Bid, i64::MAX, 50, TimeInForce::Fok))
        .await
        .unwrap();
    assert_eq!((r.rejection, r.trades_executed), (None, 1));
    assert_eq!(
        g.state_machine.depth_for(1, 1).await.unwrap().1,
        [(i64::MAX, total - 50)]
    );
    submit(
        g,
        MatchCommand::CancelOrder {
            order_id: 1,
            user_id: 1,
        },
    )
    .await;
    let r = g
        .submit(market(4, Side::Bid, 10, 9999, None))
        .await
        .unwrap();
    let learner = &l.group(1).unwrap().state_machine;
    wait_until!(learner.confirmed_watermark().await == r.applied_log_index);
    assert_eq!(learner.active_orders().await, 0);
    let deltas: Vec<_> = mq
        .snapshot_events()
        .into_iter()
        .filter_map(|e| match e {
            MatchEvent::BookLevelDelta { total_qty, .. } => Some(total_qty),
            _ => None,
        })
        .collect();
    assert_eq!(deltas, [u128::from(big), total, total - 50, 10, 0]);
    assert_eq!(
        learner.state_hash().await,
        g.state_machine.state_hash().await
    );
    v.shutdown().await;
    l.shutdown().await;
}

#[tokio::test]
async fn retries_after_fill_cancel_or_reject_are_exact_and_expire_by_replicated_time() {
    let (v, l, mq) = matching_pair(Default::default()).await;
    let g = v.group(1).unwrap();
    let buy = |id, minute| MatchCommand::PlaceLimit {
        order_id: id,
        user_id: 99,
        side: Side::Bid,
        price: 100,
        qty: 10,
        tif: TimeInForce::Ioc,
        timestamp_ns: minute * 60_000_000_000u64,
    };
    submit(g, limit(1, Side::Ask, 100, 40, TimeInForce::Gtc)).await;
    let filled = buy(777, 0u64);
    submit(g, filled).await;
    let resting = order(2, Side::Ask);
    submit(g, resting).await;
    let invalid = MatchCommand::CancelOrder {
        order_id: 2,
        user_id: 7,
    };
    assert_eq!(
        g.submit(invalid).await.unwrap().rejection,
        Some(RejectReason::UnauthorizedCancel)
    );
    submit(
        g,
        MatchCommand::CancelOrder {
            order_id: 2,
            user_id: 2,
        },
    )
    .await;
    let rejected = limit(3, Side::Bid, 0, 1, TimeInForce::Gtc);
    submit(g, rejected).await;
    for cmd in [
        filled,
        resting,
        order(3, Side::Bid),
        market(777, Side::Bid, 10, 0, None),
        buy(777, 10u64),
    ] {
        assert_eq!(
            g.submit(cmd).await.unwrap().rejection,
            Some(RejectReason::DuplicateOrderId)
        );
    }
    let boundary = g.submit(buy(1u64 << 40, 11u64)).await.unwrap();
    assert_eq!(boundary.trades_executed, 1);
    assert_eq!(
        g.submit(filled).await.unwrap().rejection,
        Some(RejectReason::StaleOrder)
    );
    assert_eq!(
        g.submit(buy(1, 11u64)).await.unwrap().rejection,
        Some(RejectReason::DuplicateOrderId)
    );
    let end = submit(g, buy(777, 11u64)).await;
    let learner = &l.group(1).unwrap().state_machine;
    wait_until!(learner.confirmed_watermark().await == end);
    assert_eq!(learner.depth_for(1, 1).await.unwrap().1, [(100, 10)]);
    let fills: Vec<_> = mq
        .snapshot_events()
        .into_iter()
        .filter_map(|e| match e {
            MatchEvent::TradeExecuted {
                taker_order_id,
                qty,
                ..
            } => Some((taker_order_id, qty)),
            _ => None,
        })
        .collect();
    assert_eq!(fills, [(777, 10), (1u64 << 40, 10), (777, 10)]);
    assert_eq!(
        learner.state_hash().await,
        g.state_machine.state_hash().await
    );
    v.shutdown().await;
    l.shutdown().await;
}

#[tokio::test]
async fn cancel_and_fill_race_conserves_quantity_in_both_orders_and_on_partial_fill() {
    let (voter, learner, sink) = matching_pair(Default::default()).await;
    let g = voter.group(1).unwrap();
    let route = g.batcher(1).unwrap();
    for (i, (cancel_first, qty, expected_filled)) in [(true, 10, 0), (false, 10, 10), (false, 4, 4)]
        .into_iter()
        .enumerate()
    {
        let order_id = 100 + i as u64;
        let maker = limit(order_id, Side::Ask, 100, 10, TimeInForce::Gtc);
        assert_eq!(route.submit(maker).await.unwrap().rejection, None);
        let cancel = MatchCommand::CancelOrder {
            order_id,
            user_id: order_id,
        };
        let take = limit(200 + i as u64, Side::Bid, 100, qty, TimeInForce::Ioc);
        let (cancel, trade) = if cancel_first {
            tokio::join!(biased; route.submit(cancel), route.submit(take))
        } else {
            let (trade, cancel) = tokio::join!(biased; route.submit(take), route.submit(cancel));
            (cancel, trade)
        };
        let (cancel, trade) = (cancel.unwrap(), trade.unwrap());
        assert_eq!(
            cancel.rejection,
            (expected_filled == 10).then_some(RejectReason::OrderNotFound)
        );
        assert_eq!(trade.trades_executed, u32::from(expected_filled > 0));
        let end = cancel.applied_log_index.max(trade.applied_log_index);
        wait_until!(g.state_machine.confirmed_watermark().await == end);
        let (mut filled, mut canceled) = (0, 0);
        for e in sink.snapshot_events() {
            match e {
                MatchEvent::TradeExecuted {
                    maker_order_id,
                    qty,
                    ..
                } if maker_order_id == order_id => filled += qty,
                MatchEvent::OrderCanceled {
                    order_id: id,
                    canceled_qty,
                    ..
                } if id == order_id => canceled += canceled_qty,
                _ => {}
            }
        }
        assert_eq!((filled, canceled), (expected_filled, 10 - expected_filled));
        assert_eq!(g.state_machine.active_orders().await, 0);
        let replica = &learner.group(1).unwrap().state_machine;
        wait_until!(replica.confirmed_watermark().await == end);
        assert_eq!(
            replica.state_hash().await,
            g.state_machine.state_hash().await
        );
    }
    voter.shutdown().await;
    learner.shutdown().await;
}
