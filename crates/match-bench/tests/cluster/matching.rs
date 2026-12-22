use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicated_orders_preserve_price_time_priority_and_execution_limits() {
    let (nodes, mq) = pair(Default::default()).await;
    let [g, f] = groups(&nodes);
    let cmds = [
        gtc(1, Ask, 1100, 10),
        gtc(2, Ask, 1000, 5),
        gtc(3, Ask, 1000, 7),
        place(4, Bid, 1000, 5, PostOnly),
        place(5, Bid, 1050, 15, Fok),
        gtc(6, Bid, 1100, 8),
        cancel(3, 3),
        place(7, Bid, 1050, 1, Ioc),
        gtc(8, Ask, 1000, 10),
        market(9, Bid, 15, 500, None),
    ];
    for cmd in cmds {
        g.send(cmd).await;
    }
    g.settle(&nodes).await;
    assert_eq!(f.depth(1).await, (vec![], vec![(1100, 10)]));
    assert_eq!(
        only("trade", &mq),
        [
            "trade 6x2 5@1000 left 0",
            "trade 6x3 3@1000 left 4",
            "trade 9x8 10@1000 left 0"
        ]
    );
    assert_eq!(
        only("reject", &mq),
        [
            "reject 4 PostOnlyWouldCross",
            "reject 5 FokInsufficientLiquidity"
        ]
    );
    assert_eq!(
        only("cancel", &mq),
        [
            "cancel 3 4 UserRequest",
            "cancel 7 1 IocRemainder",
            "cancel 9 5 IocRemainder"
        ]
    );
    assert_eq!(mq.snapshot_events(), expected(&cmds));
    finish(nodes, &mq).await;
}

#[tokio::test]
async fn market_sell_rounds_up_and_cancels_the_49_outside_protection() {
    let (nodes, mq) = pair(Default::default()).await;
    let [g, f] = groups(&nodes);
    g.send(gtc(1, Bid, 3, 1)).await;
    g.send(gtc(2, Bid, 2, 100)).await;
    g.check(market(3, Ask, 50, 500, None), None, 1).await;
    g.settle(&nodes).await;
    assert_eq!(f.depth(1).await, (vec![(2, 100)], vec![]));
    assert_eq!(
        trail(&mq)[4..],
        [
            "trade 3x1 1@3 left 0",
            "Bid 3 0/0",
            "cancel 3 49 IocRemainder"
        ]
    );
    finish(nodes, &mq).await;
}

#[tokio::test]
async fn market_ioc_respects_best_tick_and_tighter_absolute_bounds_on_both_sides() {
    let (nodes, mq) = pair(ContractRules {
        tick_size: 5,
        ..Default::default()
    })
    .await;
    let [g, f] = groups(&nodes);
    for (id, price) in (1..).zip([100, 105, 110, 90, 85, 80]) {
        let side = if id < 4 { Ask } else { Bid };
        g.send(gtc(id, side, price, 1)).await;
    }
    for (cmd, trades) in [
        (market(10, Bid, 4, 499, None), 1),
        (market(11, Ask, 4, 0, None), 1),
        (market(12, Bid, 4, 1000, Some(105)), 1),
        (market(13, Ask, 4, 1000, Some(85)), 1),
        (market(14, Bid, 4, 0, Some(105)), 0),
    ] {
        g.check(cmd, None, trades).await;
    }
    g.settle(&nodes).await;
    assert_eq!(f.depth(1).await, (vec![(80, 1)], vec![(110, 1)]));
    assert_eq!(
        only("trade", &mq),
        [
            "trade 10x1 1@100 left 0",
            "trade 11x4 1@90 left 0",
            "trade 12x2 1@105 left 0",
            "trade 13x5 1@85 left 0"
        ]
    );
    let left = [(10, 3), (11, 3), (12, 3), (13, 3), (14, 4)];
    let left = left.map(|(id, qty)| format!("cancel {id} {qty} IocRemainder"));
    assert_eq!(only("cancel", &mq), left);
    finish(nodes, &mq).await;
}

#[tokio::test]
async fn contract_filters_reject_before_matching_and_report_the_exact_command_in_a_batch() {
    let (nodes, mq) = pair(ContractRules {
        tick_size: 5,
        qty_step: 2,
        min_qty: 4,
        max_limit_qty: 20,
        max_market_qty: 8,
        min_notional: 400,
        max_slippage_bps: 500,
        ..Default::default()
    })
    .await;
    let [g, f] = groups(&nodes);
    let cases = [
        (market(1, Bid, 4, 500, None), NoCounterpartyLiquidity),
        (gtc(2, Bid, 0, 4), InvalidPrice),
        (gtc(3, Bid, -5, 4), InvalidPrice),
        (gtc(4, Bid, 101, 4), InvalidPrice),
        (gtc(5, Bid, 100, 0), InvalidQty),
        (gtc(6, Bid, 100, 2), InvalidQty),
        (gtc(7, Bid, 100, 5), InvalidQty),
        (gtc(8, Bid, 100, 22), InvalidQty),
        (gtc(9, Bid, 95, 4), NotionalTooSmall),
        (market(10, Ask, 10, 500, None), InvalidQty),
        (market(11, Ask, 4, 501, None), InvalidSlippage),
        (market(12, Ask, 4, u32::MAX, None), InvalidSlippage),
        (market(13, Ask, 4, 500, Some(99)), InvalidPrice),
        (market(14, Bid, 4, 0, Some(-5)), InvalidPrice),
    ];
    let sent = cases.map(|(cmd, reason)| g.check_on(1, cmd, Some(reason), 0));
    let replies = futures::future::join_all(sent).await;
    assert!(replies.iter().all(|r| r.commands_processed == 1));
    let shares_batch = |w: &[RaftResponse]| w[0].applied_log_index == w[1].applied_log_index;
    assert!(replies.windows(2).any(shares_batch));
    assert_eq!(g.active().await, 0);
    g.check(gtc(15, Bid, 100, 20), None, 0).await;
    g.check(market(16, Ask, 8, 500, None), None, 1).await;
    g.settle(&nodes).await;
    assert_eq!(f.depth(1).await, (vec![(100, 12)], vec![]));
    assert_eq!(only("reject", &mq).len(), cases.len());
    finish(nodes, &mq).await;
}

#[tokio::test]
async fn aggregate_above_u64_max_preserves_fok_depth_fills_and_cancels() {
    let (nodes, mq) = pair(Default::default()).await;
    let [g, f] = groups(&nodes);
    let (price, big) = (i64::MAX, u128::from(u64::MAX));
    g.send(gtc(1, Ask, price, u64::MAX)).await;
    g.send(gtc(2, Ask, price, 10)).await;
    assert_eq!(g.depth(1).await.1, [(price, big + 10)]);
    g.check(place(3, Bid, price, 50, Fok), None, 1).await;
    assert_eq!(g.depth(1).await.1, [(price, big - 40)]);
    g.send(cancel(1, 1)).await;
    g.check(market(4, Bid, 10, 9999, None), None, 1).await;
    g.settle(&nodes).await;
    assert_eq!(f.active().await, 0);
    let levels = [(big, 1), (big + 10, 2), (big - 40, 2), (10, 1), (0, 0)];
    let levels = levels.map(|(qty, orders)| format!("Ask {price} {qty}/{orders}"));
    assert_eq!(only("Ask", &mq), levels);
    finish(nodes, &mq).await;
}

#[tokio::test]
async fn retries_after_fill_cancel_or_reject_are_exact_and_expire_by_replicated_time() {
    let (nodes, mq) = pair(Default::default()).await;
    let [g, f] = groups(&nodes);
    let buy = |id, minute: u64| {
        let ioc = by_user(99, place(id, Bid, 100, 10, Ioc));
        at(minute * 60_000_000_000, ioc)
    };
    let (filled, resting) = (buy(777, 0), order(2, Ask));
    let duplicate = Some(DuplicateOrderId);
    for (cmd, rejection, trades) in [
        (gtc(1, Ask, 100, 40), None, 0),
        (filled, None, 1),
        (resting, None, 0),
        (cancel(2, 7), Some(UnauthorizedCancel), 0),
        (cancel(2, 2), None, 0),
        (gtc(3, Bid, 0, 1), Some(InvalidPrice), 0),
        (filled, duplicate, 0),
        (resting, duplicate, 0),
        (order(3, Bid), duplicate, 0),
        (market(777, Bid, 10, 0, None), duplicate, 0),
        (buy(777, 10), duplicate, 0),
        (buy(1 << 40, 11), None, 1),
        (filled, Some(StaleOrder), 0),
        (buy(1, 11), duplicate, 0),
        (buy(777, 11), None, 1),
    ] {
        g.check(cmd, rejection, trades).await;
    }
    g.settle(&nodes).await;
    assert_eq!(f.depth(1).await.1, [(100, 10)]);
    let fills = [(777, 30), (1u64 << 40, 20), (777, 10)];
    let fills = fills.map(|(id, left)| format!("trade {id}x1 10@100 left {left}"));
    assert_eq!(only("trade", &mq), fills);
    finish(nodes, &mq).await;
}

#[tokio::test]
async fn cancel_and_fill_race_conserves_quantity_in_both_orders_and_on_partial_fill() {
    let (nodes, mq) = pair(Default::default()).await;
    let [g, _] = groups(&nodes);
    for (id, cancel_first, qty, filled) in
        [(100, true, 10, 0), (101, false, 10, 10), (102, false, 4, 4)]
    {
        g.check(gtc(id, Ask, 100, 10), None, 0).await;
        let rejection = (filled == 10).then_some(OrderNotFound);
        let cancel = g.check(cancel(id, id), rejection, 0);
        let take = place(id + 100, Bid, 100, qty, Ioc);
        let take = g.check(take, None, u32::from(filled > 0));
        if cancel_first {
            tokio::join!(biased; cancel, take);
        } else {
            tokio::join!(biased; take, cancel);
        }
        g.settle(&nodes).await;
        assert_eq!(g.active().await, 0);
        let count = |event: String| trail(&mq).iter().filter(|e| **e == event).count();
        let left = 10 - filled;
        let trade = format!("trade {}x{id} {filled}@100 left {left}", id + 100);
        let canceled = format!("cancel {id} {left} UserRequest");
        assert_eq!(count(trade), usize::from(filled > 0));
        assert_eq!(count(canceled), usize::from(left > 0));
    }
    finish(nodes, &mq).await;
}
