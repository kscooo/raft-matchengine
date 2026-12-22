use super::*;
use match_core::{ContractRules, RejectReason};
use match_raft::{BatcherError, GrpcRouter, spawn_grpc_server};

pub(super) fn contracts() -> BTreeMap<u32, ContractRules> {
    BTreeMap::from([
        (7, ContractRules::default()),
        (
            8,
            ContractRules {
                tick_size: 5,
                ..Default::default()
            },
        ),
    ])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_group_two_books_preserves_ids_and_pending_batches_across_s3_install_and_election() {
    let (endpoint, service) = s3::mock().await;
    let router = InMemoryRouter::new(Telemetry::new());
    let dir = tempfile::tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let mut nodes = vec![];
    let mut sinks = vec![];
    for id in 1..=4 {
        let mut n = node(id, &router);
        let mut opts = wal(
            &dir,
            if id == 4 {
                NodeRole::SnapshotLearner
            } else {
                NodeRole::Voter
            },
        );
        opts.contracts = contracts();
        opts.batcher_config.max_batch_size = 2;
        opts.batcher_config.max_batch_wait = Duration::from_millis(25);
        opts.s3_snapshots = Some(endpoint.client());
        let sink = Sink::new(mq.clone());
        let g = n
            .add_contract_group(opts, Some(sink.clone()), None)
            .await
            .unwrap();
        router.register(id, 1, g.raft.clone());
        nodes.push(n);
        sinks.push(sink);
    }
    let voters = (1..=3)
        .map(|id| (id, BasicNode::new(format!("n{id}"))))
        .collect();
    nodes[0]
        .bootstrap_group(1, voters, BTreeMap::from([(4, BasicNode::new("n4"))]))
        .await
        .unwrap();
    let node_by_id = |id: u64| &nodes[id as usize - 1];
    let group = |id: u64| node_by_id(id).group(1).unwrap();
    let old = wait_for_leader(&group(1).raft, WAIT).await.unwrap();
    let target = old % 3 + 1;
    let other = target % 3 + 1;
    let leader = node_by_id(old);
    let learner = group(4);
    assert!(matches!(
        group(old).submit(order(1, Side::Ask)).await,
        Err(BatcherError::InvalidContract)
    ));
    assert!(matches!(
        leader.submit(1, order(1, Side::Ask)).await,
        Err(BatcherError::InvalidContract)
    ));
    assert_eq!(leader.group_for(8).unwrap().group_id, 1);
    assert_eq!(leader.group_for(7).unwrap().group_id, 1);
    router.isolate_node(target);
    let offer = limit(1, Side::Ask, 100, 30, TimeInForce::Gtc);
    let bid = limit(1, Side::Bid, 100, 30, TimeInForce::Gtc);
    let buy = limit(777, Side::Bid, 100, 10, TimeInForce::Ioc);
    let sell = limit(777, Side::Ask, 100, 10, TimeInForce::Ioc);
    for (left, right) in [(offer, bid), (buy, sell)] {
        let (a, b) = tokio::join!(biased;leader.submit(7,left),leader.submit(8,right));
        let (a, b) = (a.unwrap(), b.unwrap());
        assert_eq!((a.rejection, b.rejection), (None, None));
        assert_eq!(b.applied_log_index, a.applied_log_index + 1);
        wait_until!(learner.state_machine.confirmed_watermark().await == b.applied_log_index);
    }
    let before = learner.state_machine.state_hash().await;
    let watermark = learner.state_machine.confirmed_watermark().await;
    assert_eq!(
        learner.state_machine.depth_for(7, 1).await.unwrap(),
        (vec![], vec![(100, 20)])
    );
    assert_eq!(
        learner.state_machine.depth_for(8, 1).await.unwrap(),
        (vec![(100, 20)], vec![])
    );
    let old_sink = &sinks[old as usize - 1];
    old_sink.blocked.store(true, Ordering::SeqCst);
    let (l, r) = tokio::join!(biased;leader.submit(7,order(778,Side::Bid)),leader.submit(8,order(778,Side::Ask)));
    let a = l.unwrap().applied_log_index;
    let b = r.unwrap().applied_log_index;
    assert_eq!(b, a + 1);
    let stats = &leader.telemetry.snapshot().groups[&1];
    assert_eq!(stats.entries_per_batch.count, 3);
    assert_eq!(stats.entries_per_batch.min, 2);
    assert_eq!(stats.commit_to_apply_ns.count, 6);
    assert_eq!(leader.telemetry.commit_to_apply_ns.snapshot().count, 6);
    wait_until!(old_sink.attempts.lock().ends_with(&[a, a]));
    assert!(!old_sink.attempts.lock().contains(&b));
    wait_until!(learner.state_machine.pending_len().await == 2);
    assert_eq!(learner.state_machine.state_hash().await, before);
    let live_hash = group(old).state_machine.state_hash().await;
    learner.raft.trigger().snapshot().await.unwrap();
    wait_until!(
        group(old)
            .raft
            .metrics()
            .borrow_watched()
            .purged
            .is_some_and(|p| p.index >= a)
    );
    assert_eq!(service.lock().published, 1);
    service.lock().offline = true;
    router.isolate_node(4);
    router.heal_node(target);
    group(old)
        .raft
        .trigger()
        .reset_backoff([target])
        .await
        .unwrap();
    let next = group(target);
    wait_until!(
        next.raft
            .metrics()
            .borrow_watched()
            .snapshot
            .is_some_and(|p| p.index == b)
    );
    assert_eq!(next.state_machine.state_hash().await, before);
    assert_eq!(next.state_machine.pending_len().await, 2);
    assert_eq!(next.state_machine.confirmed_watermark().await, watermark);
    group(other).raft.runtime_config().elect(false);
    router.isolate_node(old);
    wait_until_this_node_is_leader(&next.raft, WAIT)
        .await
        .unwrap();
    wait_until!(next.state_machine.confirmed_watermark().await == b);
    assert_eq!(*sinks[target as usize - 1].attempts.lock(), [a, b]);
    assert_eq!(
        node_by_id(target)
            .telemetry
            .commit_to_apply_ns
            .snapshot()
            .count,
        0
    );
    assert_eq!(next.state_machine.state_hash().await, live_hash);
    assert_eq!(
        next.state_machine.depth_for(7, 1).await.unwrap().1,
        [(100, 19)]
    );
    assert_eq!(
        next.state_machine.depth_for(8, 1).await.unwrap().0,
        [(100, 19)]
    );
    for (contract, cmd) in [
        (7, buy),
        (8, sell),
        (7, order(778, Side::Bid)),
        (8, order(778, Side::Ask)),
    ] {
        let r = next.submit_for(contract, cmd).await.unwrap();
        assert_eq!(
            (r.rejection, r.trades_executed),
            (Some(RejectReason::DuplicateOrderId), 0)
        );
    }
    router.heal_node(old);
    router.heal_node(4);
    service.lock().offline = false;
    let bad = limit(779, Side::Bid, 101, 1, TimeInForce::Gtc);
    assert_eq!(
        next.submit_for(8, bad).await.unwrap().rejection,
        Some(RejectReason::InvalidPrice)
    );
    let last = next.submit_for(7, bad).await.unwrap();
    assert_eq!(last.trades_executed, 1);
    assert_eq!(
        node_by_id(target)
            .telemetry
            .commit_to_apply_ns
            .snapshot()
            .count,
        6
    );
    assert_eq!(
        node_by_id(4).telemetry.commit_to_apply_ns.snapshot().count,
        0
    );
    for n in &nodes {
        let sm = &n.group(1).unwrap().state_machine;
        wait_until!(sm.confirmed_watermark().await == last.applied_log_index);
        assert_eq!(sm.pending_len().await, 0);
        assert_eq!(sm.state_hash().await, next.state_machine.state_hash().await);
    }
    assert_eq!(mq.duplicate_event_count(), 0);
    let fills: Vec<_> = mq
        .snapshot_events()
        .into_iter()
        .filter_map(|e| match e {
            MatchEvent::TradeExecuted {
                contract_id,
                taker_order_id,
                qty,
                ..
            } => Some((contract_id, taker_order_id, qty)),
            _ => None,
        })
        .collect();
    assert_eq!(
        fills,
        [
            (7, 777, 10),
            (7, 778, 1),
            (7, 779, 1),
            (8, 777, 10),
            (8, 778, 1)
        ]
    );
    assert_eq!(
        mq.assert_contiguous_no_gaps(),
        Ok(mq.unique_event_count() as u64)
    );
    for n in nodes {
        n.shutdown().await;
    }
}

#[tokio::test]
async fn conflicting_routes_and_rules_fail_before_bootstrap() {
    let router = InMemoryRouter::new(Telemetry::new());
    let mut a = node(1, &router);
    let mut b = node(2, &router);
    let new =
        |group, map| GroupOptions::for_contracts(group, NodeRole::Voter, StorageMode::Memory, map);
    let err = a
        .add_contract_group(new(41, contracts()), None, None)
        .await
        .err()
        .unwrap();
    assert!(err.to_string().contains("explicit downstream"));
    a.add_contract_group(new(41, contracts()), Some(MemoryDownstream::new()), None)
        .await
        .unwrap();
    for opts in [
        new(41, BTreeMap::from([(9, ContractRules::default())])),
        new(42, contracts()),
        new(42, BTreeMap::new()),
        new(
            42,
            BTreeMap::from([(
                9,
                ContractRules {
                    qty_step: 0,
                    ..Default::default()
                },
            )]),
        ),
    ] {
        assert!(
            a.add_contract_group(opts, Some(MemoryDownstream::new()), None)
                .await
                .is_err()
        );
    }
    let mut mismatch = contracts();
    mismatch.get_mut(&8).unwrap().tick_size = 10;
    let g = b
        .add_contract_group(new(41, mismatch), Some(MemoryDownstream::new()), None)
        .await
        .unwrap();
    router.register(2, 41, g.raft.clone());
    let err = a
        .bootstrap_group(
            41,
            BTreeMap::from([(1, BasicNode::new("a")), (2, BasicNode::new("b"))]),
            BTreeMap::new(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("configuration mismatch"));
    assert_eq!(
        a.group(41)
            .unwrap()
            .state_machine
            .last_applied_index()
            .await,
        0
    );
    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn tcp_dedicated_learners_cannot_bootstrap_or_promote_and_voter_keeps_delivering() {
    let mut nodes = vec![];
    let mut servers = vec![];
    let mut peers = BTreeMap::new();
    let mq = MemoryDownstream::new();
    for (id, role) in [
        (1, NodeRole::Voter),
        (2, NodeRole::SnapshotLearner),
        (3, NodeRole::MarketDataLearner),
    ] {
        let mut n = MultiRaftNode::new(
            id,
            GrpcRouter::new(Default::default(), Telemetry::new()),
            Telemetry::new(),
            WriteTrace::disabled(),
        );
        let (addr, srv) =
            spawn_grpc_server("127.0.0.1:0".parse().unwrap(), n.dispatch_table.clone())
                .await
                .unwrap();
        servers.push(srv);
        peers.insert(id, addr);
        n.add_contract_group(
            GroupOptions::for_contracts(42, role, StorageMode::Memory, contracts()),
            Some(mq.clone()),
            None,
        )
        .await
        .unwrap();
        nodes.push(n);
    }
    for n in &nodes {
        for (&id, &addr) in &peers {
            n.router.add_peer(id, addr);
        }
    }
    let a = &nodes[0];
    for id in [2, 3] {
        let attempt = a
            .bootstrap_group(
                42,
                BTreeMap::from([(1, BasicNode::new("n1")), (id, BasicNode::new("learner"))]),
                BTreeMap::new(),
            )
            .await;
        assert!(
            attempt
                .unwrap_err()
                .to_string()
                .contains("cannot become a voter")
        );
    }
    a.bootstrap_group(
        42,
        BTreeMap::from([(1, BasicNode::new("n1"))]),
        BTreeMap::from([(2, BasicNode::new("n2")), (3, BasicNode::new("n3"))]),
    )
    .await
    .unwrap();
    for id in [2, 3] {
        assert!(
            a.change_membership(42, [1, id].into())
                .await
                .unwrap_err()
                .to_string()
                .contains("cannot become a voter")
        );
    }
    let first = a.submit(7, order(1, Side::Bid)).await.unwrap();
    let last = a.submit(8, order(1, Side::Ask)).await.unwrap();
    assert!(first.applied_log_index < last.applied_log_index);
    for n in &nodes {
        let g = n.group(42).unwrap();
        wait_until!(g.state_machine.book_applied_index().await == last.applied_log_index);
        assert_eq!(
            g.raft
                .metrics()
                .borrow_watched()
                .membership_config
                .voter_ids()
                .collect::<Vec<_>>(),
            [1]
        );
        assert_eq!(g.state_machine.active_orders().await, 2);
    }
    assert_eq!(mq.assert_contiguous_no_gaps(), Ok(4));
    for n in nodes {
        n.shutdown().await;
    }
    for s in servers {
        s.abort();
    }
}

#[tokio::test]
async fn restart_rejects_unmarked_wal_and_prevents_role_or_rule_drift_before_replay() {
    let router = InMemoryRouter::new(Telemetry::new());
    let dir = tempfile::tempdir().unwrap();
    let mut first = node(1, &router);
    let sink = MemoryDownstream::new();
    first
        .add_contract_group(wal(&dir, NodeRole::Voter), Some(sink.clone()), None)
        .await
        .unwrap();
    bootstrap(&first).await;
    let cmd = order(30, Side::Ask);
    let g = first.group(1).unwrap();
    let end = submit(g, cmd).await;
    wait_until!(g.state_machine.confirmed_watermark().await == end);
    first.shutdown().await;
    let mut recovered = node(1, &router);
    let mut changed = wal(&dir, NodeRole::Voter);
    changed.contracts.get_mut(&1).unwrap().tick_size = 5;
    for opts in [changed, wal(&dir, NodeRole::SnapshotLearner)] {
        let error = recovered
            .add_contract_group(opts, Some(MemoryDownstream::new()), None)
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("WAL group identity"));
    }
    let g = recovered
        .add_contract_group(wal(&dir, NodeRole::Voter), Some(sink.clone()), None)
        .await
        .unwrap();
    wait_until_this_node_is_leader(&g.raft, WAIT).await.unwrap();
    assert_eq!(g.state_machine.depth_for(1, 1).await.unwrap().1, [(100, 1)]);
    assert_eq!(
        g.submit(cmd).await.unwrap().rejection,
        Some(RejectReason::DuplicateOrderId)
    );
    recovered.shutdown().await;
    let path = dir.path().join("node-1-market-1");
    std::fs::rename(path.join("wal"), path.join("offline")).unwrap();
    let mut missing = node(1, &router);
    let err = missing
        .add_contract_group(
            wal(&dir, NodeRole::Voter),
            Some(MemoryDownstream::new()),
            None,
        )
        .await
        .err()
        .unwrap();
    assert!(err.to_string().contains("missing WAL segment directory"));
    assert!(!path.join("wal").exists());
    let legacy = tempfile::tempdir().unwrap();
    let path = legacy.path().join("node-1-market-1");
    std::fs::create_dir_all(&path).unwrap();
    std::fs::write(path.join("snapshot.bin"), b"old format").unwrap();
    let mut n = node(1, &router);
    let err = n
        .add_contract_group(
            wal(&legacy, NodeRole::Voter),
            Some(MemoryDownstream::new()),
            None,
        )
        .await
        .err()
        .unwrap();
    assert!(err.to_string().contains("missing group.meta"));
    assert!(!path.join("group.meta").exists());
    assert_eq!(
        std::fs::read(path.join("snapshot.bin")).unwrap(),
        b"old format"
    );
}

#[tokio::test]
async fn interleaved_contracts_keep_fifo_and_reply_to_each_caller_after_cancellation() {
    let router = InMemoryRouter::new(Telemetry::new());
    let dir = tempfile::tempdir().unwrap();
    let mut n = node(1, &router);
    let mut opts = wal(&dir, NodeRole::Voter);
    opts.contracts = contracts();
    opts.batcher_config.max_batch_size = 6;
    opts.batcher_config.max_batch_wait = Duration::from_millis(25);
    let mq = MemoryDownstream::new();
    n.add_contract_group(opts, Some(mq.clone()), None)
        .await
        .unwrap();
    bootstrap(&n).await;
    let g = n.group(1).unwrap();
    let sell = order(777, Side::Ask);
    let buy = order(778, Side::Bid);
    let mut abandoned = Box::pin(n.submit(8, sell));
    assert!(futures::poll!(abandoned.as_mut()).is_pending());
    drop(abandoned);
    let (b, c, d, e, f) = tokio::join!(biased;
        n.submit(7,buy),
        n.submit(8,buy),
        n.submit(7,sell),
        n.submit(8,buy),
        n.submit(7,limit(779,Side::Bid,0,1,TimeInForce::Gtc)),
    );
    let (b, c, d, e, f) = (b.unwrap(), c.unwrap(), d.unwrap(), e.unwrap(), f.unwrap());
    assert_eq!(c.applied_log_index + 1, b.applied_log_index);
    assert_eq!(c.applied_log_index, e.applied_log_index);
    assert_eq!(b.applied_log_index, d.applied_log_index);
    assert_eq!(d.applied_log_index, f.applied_log_index);
    assert_eq!(
        (b.trades_executed, c.trades_executed, d.trades_executed),
        (0, 1, 1)
    );
    assert_eq!(e.rejection, Some(RejectReason::DuplicateOrderId));
    assert_eq!(f.rejection, Some(RejectReason::InvalidPrice));
    let stats = &n.telemetry.snapshot().groups[&1];
    assert_eq!(stats.entries_per_batch.count, 1);
    assert_eq!(stats.entries_per_batch.max, 2);
    assert_eq!(stats.batch_size.max, 6);
    assert_eq!(stats.contract_submit_ns[&7].count, 3);
    assert_eq!(stats.contract_submit_ns[&8].count, 2);
    wait_until!(g.state_machine.confirmed_watermark().await == f.applied_log_index);
    assert_eq!(g.state_machine.active_orders().await, 0);
    for id in [7, 8] {
        let replay = n.submit(id, buy).await.unwrap();
        assert_eq!(
            (replay.rejection, replay.trades_executed),
            (Some(RejectReason::DuplicateOrderId), 0)
        );
    }
    n.shutdown().await;
}

#[tokio::test]
async fn future_timestamps_are_rejected_before_replication_and_cannot_poison_a_shared_group() {
    let router = InMemoryRouter::new(Telemetry::new());
    let dir = tempfile::tempdir().unwrap();
    let mut opts = wal(&dir, NodeRole::Voter);
    opts.contracts = contracts();
    let mut n = node(1, &router);
    let mq = MemoryDownstream::new();
    n.add_contract_group(opts.clone(), Some(mq.clone()), None)
        .await
        .unwrap();
    bootstrap(&n).await;
    let g = n.group(1).unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    let ask = |order_id, timestamp_ns| MatchCommand::PlaceLimit {
        order_id,
        user_id: 9,
        side: Side::Ask,
        price: 100,
        qty: 1,
        tif: TimeInForce::Gtc,
        timestamp_ns,
    };
    let hash = g.state_machine.state_hash().await;
    let invalid = MatchCommand::PlaceMarket {
        order_id: 2,
        user_id: 9,
        side: Side::Bid,
        qty: 1,
        slippage_bps: 0,
        price_limit: None,
        timestamp_ns: u64::MAX,
    };
    assert!(matches!(
        n.submit(7, ask(1, now + 86_400_000_000_000)).await,
        Err(BatcherError::FutureTimestamp)
    ));
    assert!(matches!(
        g.batcher(7).unwrap().submit(invalid).await,
        Err(BatcherError::FutureTimestamp)
    ));
    assert_eq!(g.state_machine.state_hash().await, hash);
    let stats = &n.telemetry.snapshot().groups[&1];
    assert_eq!(stats.future_timestamp_rejected, 2);
    assert_eq!(stats.batch_size.count, 0);
    let mut end = 0;
    for id in 1..=20 {
        let r = n.submit(7, ask(id, now)).await.unwrap();
        assert_eq!(r.rejection, None);
        end = r.applied_log_index;
    }
    wait_until!(g.state_machine.confirmed_watermark().await == end);
    n.shutdown().await;
    let mut recovered = node(1, &router);
    let group = recovered
        .add_contract_group(opts, Some(mq), None)
        .await
        .unwrap();
    wait_until_this_node_is_leader(&group.raft, WAIT)
        .await
        .unwrap();
    assert_eq!(
        group.submit_for(7, ask(2, now)).await.unwrap().rejection,
        Some(RejectReason::DuplicateOrderId)
    );
    assert_eq!(
        group.submit_for(7, ask(21, now)).await.unwrap().rejection,
        None
    );
    assert_eq!(
        group.submit_for(8, ask(2, now)).await.unwrap().rejection,
        None
    );
    recovered.shutdown().await;
}

#[tokio::test]
async fn shared_queue_backpressure_and_unsupported_order_fields_cannot_create_extra_fills() {
    let router = InMemoryRouter::new(Telemetry::new());
    let mut n = node(1, &router);
    let mut opts =
        GroupOptions::for_contracts(1, NodeRole::Voter, StorageMode::Memory, contracts());
    opts.batcher_config.queue_capacity = 2;
    opts.batcher_config.max_batch_size = 2;
    let mq = MemoryDownstream::new();
    n.add_contract_group(opts, Some(mq.clone()), None)
        .await
        .unwrap();
    bootstrap(&n).await;
    let ask = order(1, Side::Ask);
    let (a, b, c) =
        tokio::join!(biased;n.submit(7,ask),n.submit(8,ask),n.submit(7,order(2,Side::Bid)));
    assert!(a.unwrap().rejection.is_none());
    assert!(b.unwrap().rejection.is_none());
    assert!(matches!(c, Err(BatcherError::Busy)));
    let order = order(2, Side::Bid);
    for (key, value) in [
        ("reduce_only", serde_json::json!(true)),
        ("client_order_id", serde_json::json!("test-2")),
    ] {
        let mut raw = serde_json::to_value(order).unwrap();
        raw["PlaceLimit"][key] = value;
        assert!(serde_json::from_value::<MatchCommand>(raw).is_err());
    }
    let request = serde_json::from_value(serde_json::to_value(order).unwrap()).unwrap();
    let filled = n.submit(7, request).await.unwrap();
    assert_eq!(filled.trades_executed, 1);
    let sm = &n.group(1).unwrap().state_machine;
    wait_until!(sm.confirmed_watermark().await == filled.applied_log_index);
    assert!(sm.depth_for(7, 1).await.unwrap().1.is_empty());
    assert_eq!(sm.depth_for(8, 1).await.unwrap().1, [(100, 1)]);
    assert_eq!(
        mq.snapshot_events()
            .iter()
            .filter(|e| matches!(e, MatchEvent::TradeExecuted { .. }))
            .count(),
        1
    );
    n.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_market_retries_fill_once_per_contract_and_stay_deduplicated_after_wal_restart()
{
    let router = InMemoryRouter::new(Telemetry::new());
    let dir = tempfile::tempdir().unwrap();
    let mut opts = wal(&dir, NodeRole::Voter);
    opts.contracts = contracts();
    let mq = MemoryDownstream::new();
    let mut voter = node(1, &router);
    voter
        .add_contract_group(opts.clone(), Some(mq.clone()), None)
        .await
        .unwrap();
    bootstrap(&voter).await;

    let offer = limit(1, Side::Ask, 100, 20, TimeInForce::Gtc);
    for contract in [7, 8] {
        assert_eq!(voter.submit(contract, offer).await.unwrap().rejection, None);
    }
    let buy = MatchCommand::PlaceMarket {
        order_id: u64::MAX,
        user_id: 2,
        side: Side::Bid,
        qty: 10,
        slippage_bps: 0,
        price_limit: Some(100),
        timestamp_ns: 2,
    };
    let replies = futures::future::try_join_all((0..32).map(|_| voter.submit(7, buy)))
        .await
        .unwrap();
    assert_eq!(
        replies
            .iter()
            .filter(|r| r.rejection.is_none() && r.trades_executed == 1)
            .count(),
        1
    );
    assert_eq!(
        replies
            .iter()
            .filter(
                |r| r.rejection == Some(RejectReason::DuplicateOrderId) && r.trades_executed == 0
            )
            .count(),
        31
    );
    let other = voter.submit(8, buy).await.unwrap();
    assert_eq!((other.rejection, other.trades_executed), (None, 1));
    let sm = &voter.group(1).unwrap().state_machine;
    wait_until!(sm.confirmed_watermark().await == other.applied_log_index);
    let hash = sm.state_hash().await;
    voter.shutdown().await;

    let mut restarted = node(1, &router);
    let g = restarted
        .add_contract_group(opts, Some(mq.clone()), None)
        .await
        .unwrap();
    wait_until_this_node_is_leader(&g.raft, WAIT).await.unwrap();
    assert_eq!(g.state_machine.state_hash().await, hash);
    for contract in [7, 8] {
        let retry = g.submit_for(contract, buy).await.unwrap();
        assert_eq!(
            (retry.rejection, retry.trades_executed),
            (Some(RejectReason::DuplicateOrderId), 0)
        );
        wait_until!(g.state_machine.confirmed_watermark().await == retry.applied_log_index);
        assert_eq!(
            g.state_machine.depth_for(contract, 1).await.unwrap().1,
            [(100, 10)]
        );
        let trades: Vec<_> = mq
            .snapshot_events()
            .into_iter()
            .filter_map(|event| match event {
                MatchEvent::TradeExecuted {
                    contract_id,
                    taker_order_id,
                    qty,
                    ..
                } if contract_id == contract => Some((taker_order_id, qty)),
                _ => None,
            })
            .collect();
        assert_eq!(trades, [(u64::MAX, 10)]);
    }
    restarted.shutdown().await;
}
