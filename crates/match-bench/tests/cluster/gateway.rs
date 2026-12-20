use super::*;
use match_core::RejectReason;
use match_gateway::{Gateway, GatewayError, MAX_COUNTER, NewOrder, OrderKind};

fn ask(client: &str) -> NewOrder {
    NewOrder {
        user_id: u64::MAX,
        client_order_id: Some(client.into()),
        side: Side::Ask,
        qty: 10,
        kind: OrderKind::Limit {
            price: 100,
            tif: TimeInForce::Gtc,
        },
    }
}

async fn start(dir: &tempfile::TempDir, sink: &Arc<MemoryDownstream>, fresh: bool) -> TestNode {
    let mut voter = node(1, &InMemoryRouter::new(Telemetry::new()));
    let mut opts = wal(dir, NodeRole::Voter);
    opts.contracts.insert(2, Default::default());
    voter
        .add_contract_group(opts, Some(sink.clone()), None)
        .await
        .unwrap();
    if fresh {
        bootstrap(&voter).await;
    }
    wait_until_this_node_is_leader(&voter.group(1).unwrap().raft, WAIT)
        .await
        .unwrap();
    voter
}

#[tokio::test]
async fn shard_counters_and_original_receipts_survive_gateway_and_raft_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("orders.db");
    let sink = MemoryDownstream::new();
    let voter = start(&dir, &sink, true).await;
    let g = voter.group(1).unwrap();
    let route = g.batcher(1).unwrap();
    let gateway = Gateway::open(&path).unwrap();
    let shards = [0, 1, 32768, u16::MAX];
    let mut saved = Vec::new();
    for id in shards {
        for i in 1..=2 {
            let request = ask(&format!("ask-{id}-{i}"));
            let receipt = gateway
                .shard(id)
                .place(route, request.clone())
                .await
                .unwrap();
            assert_eq!(receipt.order_id >> 48, u64::from(id));
            assert_eq!(receipt.order_id & MAX_COUNTER, i);
            assert_eq!(receipt.response.rejection, None);
            saved.push((request, receipt));
        }
    }
    let last = saved.last().unwrap().1.response.applied_log_index;
    wait_until!(g.state_machine.confirmed_watermark().await == last);
    let hash = g.state_machine.state_hash().await;
    let events = sink.snapshot_events();
    drop(gateway);
    voter.shutdown().await;
    let voter = start(&dir, &sink, false).await;
    let g = voter.group(1).unwrap();
    let route = g.batcher(1).unwrap();
    let gateway = Gateway::open(&path).unwrap();
    for (order, receipt) in saved {
        let retry = gateway.shard(7).place(route, order).await.unwrap();
        assert_eq!(retry, receipt);
    }
    assert_eq!(g.state_machine.state_hash().await, hash);
    assert_eq!(sink.snapshot_events(), events);
    for id in shards {
        let mut request = ask("unused");
        request.client_order_id = None;
        let shard = gateway.shard(id);
        let a = shard.place(route, request.clone()).await.unwrap();
        let b = shard.place(route, request).await.unwrap();
        assert_eq!(a.order_id >> 48, u64::from(id));
        assert!(a.order_id & MAX_COUNTER > 2);
        assert_eq!(b.order_id, a.order_id + 1);
        assert_eq!((a.response.rejection, b.response.rejection), (None, None));
    }
    assert_eq!(g.state_machine.active_orders().await, 16);
    voter.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_cross_shard_retries_fill_once_and_conflicting_payload_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("orders.db");
    let sink = MemoryDownstream::new();
    let voter = start(&dir, &sink, true).await;
    let g = voter.group(1).unwrap();
    let route = g.batcher(1).unwrap();
    let gateway = Gateway::open(&path).unwrap();
    let mut offer = ask("offer");
    offer.qty = 20;
    gateway.shard(1).place(route, offer).await.unwrap();
    let key = "019445ec-203b-7091-b74c-f76e19a306b4";
    let buy = NewOrder {
        user_id: 12,
        side: Side::Bid,
        kind: OrderKind::Market {
            slippage_bps: 500,
            price_limit: Some(100),
        },
        ..ask(key)
    };
    let results = futures::future::join_all((0..32).map(|i| {
        let shard = gateway.shard(i);
        let order = buy.clone();
        async move { shard.place(route, order).await.unwrap() }
    }))
    .await;
    let first = &results[0];
    assert!(results.iter().all(|r| r == first));
    assert_eq!(first.response.trades_executed, 1);
    let stored = gateway.lookup(1, 12, key).await.unwrap().unwrap();
    assert_eq!(
        (stored.order_id, stored.response),
        (first.order_id, Some(first.response))
    );
    let shard = gateway.shard(9);
    let mut conflict = buy.clone();
    conflict.qty += 1;
    assert!(matches!(
        shard.place(route, conflict).await,
        Err(GatewayError::Conflict)
    ));
    wait_until!(g.state_machine.confirmed_watermark().await == first.response.applied_log_index);
    assert_eq!(
        g.state_machine.depth_for(1, 1).await.unwrap().1,
        vec![(100, 10)]
    );
    assert_eq!(
        sink.snapshot_events()
            .iter()
            .filter(|e| matches!(e, MatchEvent::TradeExecuted { .. }))
            .count(),
        1
    );
    let second = shard
        .place(g.batcher(2).unwrap(), buy.clone())
        .await
        .unwrap();
    assert_ne!(first.order_id, second.order_id);
    assert_eq!(
        second.response.rejection,
        Some(RejectReason::NoCounterpartyLiquidity)
    );
    let account = shard.place(route, ask(key)).await.unwrap();
    assert_ne!(account.order_id, first.order_id);
    assert!(matches!(
        shard.place(route, ask("")).await,
        Err(GatewayError::InvalidClientOrderId)
    ));
    drop(shard);
    drop(gateway);
    let reopened = Gateway::open(path).unwrap().shard(10);
    assert_eq!(reopened.place(route, buy.clone()).await.unwrap(), *first);
    assert_eq!(
        reopened.place(g.batcher(2).unwrap(), buy).await.unwrap(),
        second
    );
    voter.shutdown().await;
}

#[tokio::test]
async fn pending_request_survives_process_exit_and_lost_matching_reply_never_refills() {
    const CHILD: &str = "MATCH_E2E_GATEWAY_DB";
    if let Some(root) = std::env::var_os(CHILD) {
        let dir = tempfile::tempdir_in(&root).unwrap();
        let voter = start(&dir, &MemoryDownstream::new(), true).await;
        let closed = voter.group(1).unwrap().batcher(1).unwrap().clone();
        voter.shutdown().await;
        let db = Gateway::open(std::path::Path::new(&root).join("orders.db")).unwrap();
        for key in ["unsubmitted", "lost-reply"] {
            let err = db.shard(3).place(&closed, ask(key)).await.unwrap_err();
            assert!(matches!(err, GatewayError::Submission { .. }));
        }
        std::process::exit(17);
    }
    let dir = tempfile::tempdir().unwrap();
    let result = timeout(WAIT, tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "gateway::pending_request_survives_process_exit_and_lost_matching_reply_never_refills"])
        .env(CHILD, dir.path())
        .kill_on_drop(true)
        .status()).await.unwrap().unwrap();
    assert_eq!(result.code(), Some(17));
    let db = Gateway::open(dir.path().join("orders.db")).unwrap();
    let sink = MemoryDownstream::new();
    let voter = start(&dir, &sink, true).await;
    let g = voter.group(1).unwrap();
    let route = g.batcher(1).unwrap();
    let before = db
        .lookup(1, u64::MAX, "unsubmitted")
        .await
        .unwrap()
        .unwrap();
    assert!(before.response.is_none());
    let receipt = db.shard(4).place(route, ask("unsubmitted")).await.unwrap();
    assert_eq!(receipt.order_id, before.order_id);
    assert_eq!(receipt.order_id >> 48, 3);
    assert_eq!(receipt.response.rejection, None);
    let pending = db.lookup(1, u64::MAX, "lost-reply").await.unwrap().unwrap();
    let committed = route
        .submit(MatchCommand::PlaceLimit {
            order_id: pending.order_id,
            timestamp_ns: pending.timestamp_ns,
            user_id: u64::MAX,
            side: Side::Ask,
            price: 100,
            qty: 10,
            tif: TimeInForce::Gtc,
        })
        .await
        .unwrap();
    assert_eq!(committed.rejection, None);
    let fill = NewOrder {
        user_id: 1,
        side: Side::Bid,
        qty: 20,
        ..ask("fill")
    };
    let reply = db.shard(3).place(route, fill).await.unwrap();
    assert_eq!(reply.response.trades_executed, 2);
    assert!(matches!(db.shard(4).place(route, ask("lost-reply")).await,
        Err(GatewayError::OutcomeUnknown(id)) if id == pending.order_id));
    assert_eq!(g.state_machine.active_orders().await, 0);
    assert_eq!(
        db.lookup(1, u64::MAX, "lost-reply").await.unwrap().unwrap(),
        pending
    );
    voter.shutdown().await;
}

#[tokio::test]
async fn cancel_and_fill_race_conserves_quantity_in_both_orders_and_on_partial_fill() {
    let dir = tempfile::tempdir().unwrap();
    let sink = MemoryDownstream::new();
    let voter = start(&dir, &sink, true).await;
    let g = voter.group(1).unwrap();
    let route = g.batcher(1).unwrap();
    let shard = Gateway::open(dir.path().join("orders.db"))
        .unwrap()
        .shard(7);
    for (i, (cancel_first, qty, expected_filled)) in [(true, 10, 0), (false, 10, 10), (false, 4, 4)]
        .into_iter()
        .enumerate()
    {
        let maker = shard
            .place(route, ask(&format!("maker-{i}")))
            .await
            .unwrap();
        let order_id = maker.order_id;
        let cancel = MatchCommand::CancelOrder {
            order_id,
            user_id: u64::MAX,
        };
        let take = MatchCommand::PlaceLimit {
            order_id: i as u64 + 1,
            user_id: 1,
            side: Side::Bid,
            price: 100,
            qty,
            tif: TimeInForce::Ioc,
            timestamp_ns: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64,
        };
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
    }
    voter.shutdown().await;
}
