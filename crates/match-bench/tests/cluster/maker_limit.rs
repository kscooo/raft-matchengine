use super::*;

fn rules(max_fok_makers: u32) -> ContractRules {
    ContractRules {
        max_fok_makers,
        ..Default::default()
    }
}

#[tokio::test]
async fn fok_counts_own_makers_and_can_fill_on_the_last_allowed_order() {
    for (maker, worse) in [(Ask, 101), (Bid, 99)] {
        let (nodes, mq) = pair(rules(3)).await;
        let [g, _] = groups(&nodes);
        for (id, price, qty) in [(1, 100, 8), (2, 100, 1), (3, worse, 3), (4, worse, 9)] {
            g.send(gtc(id, maker, price, qty)).await;
        }
        let fok = |id, price, qty| by_user(1, place(id, maker.opposite(), price, qty, Fok));
        let before = g.depth(1).await;
        for (cmd, reason) in [
            (fok(5, worse, 5), MakerLimitExceeded),
            (fok(5, worse, 5), DuplicateOrderId),
            (fok(6, 100, 2), FokInsufficientLiquidity),
        ] {
            g.check(cmd, Some(reason), 0).await;
            assert_eq!(g.depth(1).await, before);
        }
        g.check(fok(7, worse, 3), None, 2).await;
        g.settle(&nodes).await;
        assert_eq!(
            trail(&mq)[8..],
            [
                "reject 5 MakerLimitExceeded".into(),
                "reject 5 DuplicateOrderId".into(),
                "reject 6 FokInsufficientLiquidity".into(),
                "cancel 1 8 SelfTradePrevention".into(),
                "trade 7x2 1@100 left 0".into(),
                format!("{maker:?} 100 0/0"),
                format!("trade 7x3 2@{worse} left 1"),
                format!("{maker:?} {worse} 10/2"),
            ]
        );
        finish(nodes, &mq).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_limit_bounds_sparse_fok_across_price_levels() {
    let (nodes, mq) = pair(Default::default()).await;
    let [g, f] = groups(&nodes);
    assert_eq!(g.contracts[&1].max_fok_makers, 1_000);
    let ids: Vec<_> = (1..=1001).collect();
    for ids in ids.chunks(64) {
        let asks = ids.iter().map(|&id| gtc(id, Ask, id as i64, 1));
        futures::future::join_all(asks.map(|ask| g.check(ask, None, 0))).await;
    }
    let fok = |id, price, qty| place(id, Bid, price, qty, Fok);
    for (cmd, reason) in [
        (fok(1002, 1000, 1001), FokInsufficientLiquidity),
        (fok(1003, 1001, 1001), MakerLimitExceeded),
    ] {
        g.check(cmd, Some(reason), 0).await;
        assert_eq!(g.active().await, 1001);
    }
    g.check(fok(1004, 1001, 1000), None, 1000).await;
    g.settle(&nodes).await;
    assert_eq!(f.depth(1).await, (vec![], vec![(1001, 1)]));
    finish(nodes, &mq).await;
}

#[tokio::test]
async fn gtc_ioc_and_market_keep_matching_beyond_the_fok_limit() {
    for taker in [
        place(4, Bid, 101, 4, Gtc),
        place(4, Bid, 101, 4, Ioc),
        market(4, Bid, 4, 200, Some(101)),
    ] {
        let (nodes, mq) = pair(rules(2)).await;
        let [g, f] = groups(&nodes);
        for (id, price) in [(1, 100), (2, 101), (3, 101)] {
            g.send(gtc(id, Ask, price, 2)).await;
        }
        g.check(by_user(1, taker), None, 2).await;
        g.settle(&nodes).await;
        assert_eq!(f.active().await, 0);
        assert_eq!(
            trail(&mq)[6..],
            [
                "cancel 1 2 SelfTradePrevention",
                "Ask 100 0/0",
                "trade 4x2 2@101 left 0",
                "trade 4x3 2@101 left 0",
                "Ask 101 0/0"
            ]
        );
        finish(nodes, &mq).await;
    }
}

#[tokio::test]
async fn gtc_rests_and_ioc_expires_after_sweeping_the_eligible_levels() {
    for (tif, last) in [(Gtc, "Ask 100 2/1"), (Ioc, "cancel 4 2 IocRemainder")] {
        let (nodes, mq) = pair(rules(2)).await;
        let [g, _] = groups(&nodes);
        for (id, price) in [(1, 100), (2, 100), (3, 99)] {
            g.send(gtc(id, Bid, price, 1)).await;
        }
        g.check(place(4, Ask, 100, 4, tif), None, 2).await;
        g.settle(&nodes).await;
        assert_eq!(trail(&mq).last().unwrap(), last);
        finish(nodes, &mq).await;
    }
}

#[tokio::test]
async fn stp_can_remove_more_than_the_fok_limit_and_wal_replay_preserves_the_remainder() {
    let dir = tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let opts = |limit| GroupOptions {
        contracts: [(1, rules(limit))].into(),
        ..wal(&dir, Voter)
    };
    let router = InMemoryRouter::default();
    refused(&mut node(1, &router), opts(0)).await;
    let n = open(1, &router, opts(2), mq.clone()).await;
    bootstrap(std::slice::from_ref(&n), 1).await;
    let g = group(&n);
    for id in 1..=3 {
        g.send(by_user(1, order(id, Bid))).await;
    }
    let end = g.check(by_user(1, order(4, Ask)), None, 0).await;
    g.confirm(end).await;
    assert_eq!(g.depth(1).await, (vec![], vec![(100, 1)]));
    assert_eq!(
        trail(&mq)[6..],
        [
            "cancel 1 1 SelfTradePrevention",
            "cancel 2 1 SelfTradePrevention",
            "cancel 3 1 SelfTradePrevention",
            "Bid 100 0/0",
            "accept 4 1",
            "Ask 100 1/1"
        ]
    );
    let hash = g.hash().await;
    g.raft.write_blank().await.unwrap();
    n.shutdown().await;

    refused(&mut node(1, &router), opts(3)).await;
    let n = open(1, &router, opts(2), mq.clone()).await;
    let g = group(&n);
    g.leads().await;
    assert_eq!(g.hash().await, hash);
    let end = g.check(order(5, Bid), None, 1).await;
    g.confirm(end).await;
    finish([n], &mq).await;
}
