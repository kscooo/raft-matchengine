use super::*;

#[tokio::test]
async fn fok_counts_only_other_users_within_the_limit_on_both_sides() {
    for (maker, worse) in [(Ask, 101), (Bid, 99)] {
        let (nodes, mq) = pair(Default::default()).await;
        let [g, f] = groups(&nodes);
        for (id, price, qty) in [(1, 100, 2), (2, 100, 9), (3, 100, 3), (4, worse, 1)] {
            g.send(gtc(id, maker, price, qty)).await;
        }
        let fok = |id, price| by_user(2, place(id, maker.opposite(), price, 6, Fok));
        let before = g.depth(1).await;
        g.check(fok(5, 100), Some(FokInsufficientLiquidity), 0)
            .await;
        assert_eq!(g.depth(1).await, before);
        g.check(fok(6, worse), None, 3).await;
        g.settle(&nodes).await;
        assert_eq!(f.active().await, 0);
        assert_eq!(
            trail(&mq)[8..],
            [
                "reject 5 FokInsufficientLiquidity".into(),
                "trade 6x1 2@100 left 0".into(),
                "cancel 2 9 SelfTradePrevention".into(),
                "trade 6x3 3@100 left 0".into(),
                format!("{maker:?} 100 0/0"),
                format!("trade 6x4 1@{worse} left 0"),
                format!("{maker:?} {worse} 0/0"),
            ]
        );
        finish(nodes, &mq).await;
    }
}

#[tokio::test]
async fn post_only_leaves_own_maker_and_market_does_not_reprice_after_stp() {
    let (nodes, mq) = pair(Default::default()).await;
    let [g, f] = groups(&nodes);
    g.send(gtc(1, Ask, 100, 5)).await;
    g.send(gtc(2, Ask, 101, 4)).await;
    g.send(gtc(3, Bid, 100, 2)).await;
    let post = by_user(1, place(4, Bid, 100, 1, PostOnly));
    g.check(post, Some(PostOnlyWouldCross), 0).await;
    assert_eq!(g.depth(1).await.1, [(100, 3), (101, 4)]);
    let own = by_user(1, market(5, Bid, 1, 0, None));
    g.check(own, None, 0).await;
    g.settle(&nodes).await;
    assert_eq!(f.depth(1).await.1, [(101, 4)]);
    assert_eq!(
        trail(&mq)[7..],
        [
            "cancel 1 3 SelfTradePrevention",
            "Ask 100 0/0",
            "cancel 5 1 IocRemainder"
        ]
    );
    let events = mq.snapshot_events();
    let public = events[7..].iter().filter_map(MatchEvent::to_public);
    assert_eq!(public.count(), 1);
    g.check(market(6, Bid, 1, 0, None), None, 1).await;
    stop(nodes).await;
}

#[tokio::test]
async fn market_skips_own_quote_without_using_up_the_taker_quantity() {
    let fills = ["trade 4x2 10@101 left 0", "trade 4x3 5@102 left 5"];
    for (cap, count) in [(None, 2), (Some(101), 1)] {
        let (nodes, mq) = pair(Default::default()).await;
        let [g, _] = groups(&nodes);
        for (id, price) in [(1, 100), (2, 101), (3, 102)] {
            g.send(gtc(id, Ask, price, 10)).await;
        }
        let bid = by_user(1, market(4, Bid, 15, 200, cap));
        g.check(bid, None, count).await;
        g.settle(&nodes).await;
        assert_eq!(only("trade", &mq), fills[..count as usize]);
        finish(nodes, &mq).await;
    }
}

#[tokio::test]
async fn wal_replay_preserves_stp_fifo_and_deduplication() {
    let dir = tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let (router, [n]) = start([Voter], |role| wal(&dir, role), |_| mq.clone()).await;
    let g = group(&n);
    for (id, user) in [(1, 1), (2, 1), (3, 3), (4, 1)] {
        g.send(by_user(user, order(id, Ask))).await;
    }
    let bid = by_user(1, order(5, Bid));
    let end = g.check(bid, None, 1).await;
    g.confirm(end).await;
    let hash = g.hash().await;
    g.raft.write_blank().await.unwrap();
    leave(n).await;

    let n = open(1, &router, wal(&dir, Voter), mq.clone()).await;
    let g = group(&n);
    g.leads().await;
    assert_eq!(g.hash().await, hash);
    for retry in [order(1, Ask), bid] {
        g.check(retry, Some(DuplicateOrderId), 0).await;
    }
    g.check(by_user(1, order(6, Bid)), None, 0).await;
    assert_eq!(g.depth(1).await, (vec![(100, 1)], vec![]));
    let last = g.on(1, cancel(6, 1)).await;
    g.confirm(last.applied_log_index).await;
    assert_eq!((g.active().await, mq.max_seq()), (0, last.last_seq));
    assert_eq!(
        trail(&mq)[8..],
        [
            "cancel 1 1 SelfTradePrevention",
            "cancel 2 1 SelfTradePrevention",
            "trade 5x3 1@100 left 0",
            "Ask 100 1/1",
            "reject 1 DuplicateOrderId",
            "reject 5 DuplicateOrderId",
            "cancel 4 1 SelfTradePrevention",
            "Ask 100 0/0",
            "accept 6 1",
            "Bid 100 1/1",
            "cancel 6 1 UserRequest",
            "Bid 100 0/0"
        ]
    );
    finish([n], &mq).await;
}
