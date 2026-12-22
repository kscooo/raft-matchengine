use super::*;

fn grouped(group_id: u32, role: NodeRole) -> GroupOptions {
    GroupOptions {
        group_id,
        contracts: two_books(),
        ..memory(role)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_group_two_books_preserves_ids_and_pending_batches_across_s3_install_and_election() {
    let (endpoint, service) = s3::mock().await;
    let dir = tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let sinks = [(); 4].map(|_| Sink::new(mq.clone()));
    let opts = |role| {
        let mut opts = wal_s3(&dir, role, &endpoint);
        opts.contracts = two_books();
        opts.batcher_config.max_batch_size = 2;
        opts.batcher_config.max_batch_wait = Duration::from_millis(25);
        opts
    };
    let (router, nodes) = start(CLUSTER, opts, |i| sinks[i].clone()).await;
    let all = groups(&nodes);
    let [old, target, other] = ring(&all).await;
    let (leader, next, learner) = (all[old], all[target], all[3]);
    let applies = |i: usize| nodes[i].telemetry.commit_to_apply_ns.snapshot().count;
    let invalid = leader.submit(order(1, Ask)).await;
    assert!(matches!(invalid, Err(BatcherError::InvalidContract)));
    let invalid = nodes[old].submit(1, order(1, Ask)).await;
    assert!(matches!(invalid, Err(BatcherError::InvalidContract)));
    for contract in [7, 8] {
        assert_eq!(nodes[old].group_for(contract).unwrap().group_id, 1);
    }
    let both = async |left, right| {
        let (a, b) = tokio::join!(biased; leader.on(7, left), leader.on(8, right));
        assert_eq!((a.rejection, b.rejection), (None, None));
        assert_eq!(b.applied_log_index, a.applied_log_index + 1);
        (a.applied_log_index, b.applied_log_index)
    };

    router.isolate_node(next.node_id);
    let (buy, sell) = (place(777, Bid, 100, 10, Ioc), place(777, Ask, 100, 10, Ioc));
    for (left, right) in [(gtc(1, Ask, 100, 30), gtc(1, Bid, 100, 30)), (buy, sell)] {
        let (_, end) = both(left, right).await;
        learner.confirm(end).await;
    }
    let (before, watermark) = (learner.hash().await, learner.watermark().await);
    assert_eq!(learner.depth(7).await, (vec![], vec![(100, 20)]));
    assert_eq!(learner.depth(8).await, (vec![(100, 20)], vec![]));

    sinks[old].block(true);
    let last = [order(778, Bid), order(778, Ask)];
    let (a, b) = both(last[0], last[1]).await;
    let stats = &nodes[old].telemetry.snapshot().groups[&1];
    assert_eq!(stats.entries_per_batch.count, 3);
    assert_eq!(stats.entries_per_batch.min, 2);
    assert_eq!((stats.commit_to_apply_ns.count, applies(old)), (6, 6));
    sinks[old].stuck_on(a).await;
    assert!(!sinks[old].attempts.lock().contains(&b));
    wait_until!(learner.pending().await == 2);
    assert_eq!(learner.hash().await, before);
    let live = leader.hash().await;
    learner.trigger_snapshot().await;
    wait_until!(leader.purged() >= Some(a));
    assert_eq!(service.lock().published, 1);
    service.lock().offline = true;

    router.isolate_node(learner.node_id);
    router.heal_node(next.node_id);
    leader.reconnect(next.node_id).await;
    wait_until!(next.snapshot_index() == Some(b));
    assert_eq!((next.hash().await, next.pending().await), (before, 2));
    assert_eq!(next.watermark().await, watermark);
    all[other].elect(false);
    router.isolate_node(leader.node_id);
    next.leads().await;
    next.confirm(b).await;
    assert_eq!(*sinks[target].attempts.lock(), [a, b]);
    assert_eq!((applies(target), next.hash().await), (0, live));
    assert_eq!(next.depth(7).await.1, [(100, 19)]);
    assert_eq!(next.depth(8).await.0, [(100, 19)]);
    for (contract, cmd) in [(7, buy), (8, sell), (7, last[0]), (8, last[1])] {
        let duplicate = Some(DuplicateOrderId);
        next.check_on(contract, cmd, duplicate, 0).await;
    }

    router.heal_node(leader.node_id);
    router.heal_node(learner.node_id);
    service.lock().offline = false;
    let bid = gtc(779, Bid, 101, 1);
    next.check_on(8, bid, Some(InvalidPrice), 0).await;
    next.check_on(7, bid, None, 1).await;
    assert_eq!((applies(target), applies(3)), (6, 0));
    next.settle(&nodes).await;
    assert_eq!(
        only("trade", &mq),
        [
            "trade 777x1 10@100 left 20",
            "trade 778x1 1@100 left 19",
            "trade 779x1 1@100 left 18",
            "trade 777x1 10@100 left 20",
            "trade 778x1 1@100 left 19"
        ]
    );
    finish(nodes, &mq).await;
}

#[tokio::test]
async fn conflicting_routes_and_rules_fail_before_bootstrap() {
    let router = InMemoryRouter::default();
    let (mut a, mut b) = (node(1, &router), node(2, &router));
    let missing = a.add_contract_group(grouped(41, Voter), None, None).await;
    let error = missing.err().unwrap().to_string();
    assert!(error.contains("explicit downstream"));
    let sink = || Some(MemoryDownstream::new() as Arc<dyn DownstreamSink>);
    let added = a.add_contract_group(grouped(41, Voter), sink(), None);
    added.await.unwrap();
    let invalid = ContractRules {
        qty_step: 0,
        ..Default::default()
    };
    for (group_id, contracts) in [
        (41, [(9, ContractRules::default())].into()),
        (42, two_books()),
        (42, BTreeMap::new()),
        (42, [(9, invalid)].into()),
    ] {
        let opts = GroupOptions {
            contracts,
            ..grouped(group_id, Voter)
        };
        refused(&mut a, opts).await;
    }
    let mut mismatch = grouped(41, Voter);
    mismatch.contracts.get_mut(&8).unwrap().tick_size = 10;
    b.add_contract_group(mismatch, sink(), None).await.unwrap();
    register(&b);
    let voters = [1, 2].map(|id| (id, BasicNode::new("voter")));
    let started = a.bootstrap_group(41, voters.into(), BTreeMap::new());
    let error = started.await.unwrap_err().to_string();
    assert!(error.contains("configuration mismatch"));
    assert_eq!(group(&a).applied().await, 0);
    stop([a, b]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn dedicated_learners_cannot_bootstrap_or_promote_and_voter_keeps_delivering() {
    let router = GrpcRouter::default();
    let mq = MemoryDownstream::new();
    let mut nodes = vec![];
    for (id, role) in (1..).zip([Voter, SnapshotLearner, MarketDataLearner]) {
        let mut n = grpc_node(id, &router).await;
        let added = n.add_contract_group(grouped(42, role), Some(mq.clone()), None);
        added.await.unwrap();
        nodes.push(n);
    }
    let a = &nodes[0];
    for id in [2, 3] {
        let voters = [1, id].map(|id| (id, BasicNode::new("voter")));
        let started = a.bootstrap_group(42, voters.into(), BTreeMap::new());
        let error = started.await.unwrap_err().to_string();
        assert!(error.contains("cannot become a voter"));
    }
    bootstrap(&nodes, 42).await;
    for id in [2, 3] {
        let changed = a.change_membership(42, [1, id].into()).await;
        let error = changed.unwrap_err().to_string();
        assert!(error.contains("cannot become a voter"));
    }
    let first = a.submit(7, order(1, Bid)).await.unwrap();
    let last = a.submit(8, order(1, Ask)).await.unwrap();
    assert!(first.applied_log_index < last.applied_log_index);
    group(a).settle(&nodes).await;
    for g in nodes.iter().map(group) {
        let metrics = g.raft.metrics().borrow_watched().clone();
        let voters: Vec<_> = metrics.membership_config.voter_ids().collect();
        assert_eq!((voters, g.active().await), (vec![1], 2));
    }
    assert_eq!(mq.assert_contiguous_no_gaps(), Ok(4));
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_groups_converge_over_shared_grpc_connections() {
    let dir = tempdir().unwrap();
    let router = GrpcRouter::default();
    let sinks = [(); 4].map(|_| MemoryDownstream::new());
    let mut nodes = vec![];
    for id in 1..=3 {
        let mut n = grpc_node(id, &router).await;
        for (contract, sink) in (1..).zip(&sinks) {
            let mut opts = GroupOptions {
                group_id: contract,
                contracts: [(contract, Default::default())].into(),
                ..wal(&dir, Voter)
            };
            opts.batcher_config.max_batch_size = 8;
            opts.relay_config.watermark_batch_interval = 2;
            let added = n.add_contract_group(opts, Some(sink.clone()), None);
            added.await.unwrap();
        }
        nodes.push(n);
    }
    for contract in 1..=4 {
        bootstrap(&nodes, contract).await;
    }
    let run = async |contract: u32| {
        let first = nodes[0].group(contract).unwrap();
        let leader = wait_for_leader(&first.raft, WAIT).await.unwrap();
        let g = Group(nodes[leader as usize - 1].group(contract).unwrap());
        for i in 1..=60 {
            let side = if i % 2 == 0 { Bid } else { Ask };
            let price = match (i % 6, side) {
                (0, _) => 10_000,
                (_, Bid) => 9_950 - i as i64,
                (_, Ask) => 10_050 + i as i64,
            };
            let id = u64::from(contract) * 1000 + i;
            let cmd = by_user(i % 10 + 1, gtc(id, side, price, 10));
            g.on(contract, cmd).await;
        }
        g.settle(&nodes).await;
        assert_eq!(g.state_machine.group_id(), contract);
    };
    futures::future::join_all((1..=4).map(run)).await;
    for (contract, sink) in (1..=4).zip(&sinks) {
        let check = |event: serde_json::Value| {
            let fields = event.as_object().unwrap().values().next().unwrap();
            assert_eq!(fields["contract_id"], contract);
            assert!(fields.get("market_id").is_none());
        };
        assert!(sink.assert_contiguous_no_gaps().unwrap() > 0);
        for event in sink.snapshot_events() {
            check(serde_json::to_value(event).unwrap());
            if let Some(public) = event.to_public() {
                check(serde_json::to_value(public).unwrap());
            }
        }
    }
    stop(nodes).await;
}

#[tokio::test]
async fn restart_rejects_unmarked_wal_and_prevents_role_or_rule_drift_before_replay() {
    let dir = tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let (router, [n]) = start([Voter], |role| wal(&dir, role), |_| mq.clone()).await;
    let cmd = order(30, Ask);
    let end = group(&n).send(cmd).await;
    group(&n).confirm(end).await;
    n.shutdown().await;

    let mut n = node(1, &router);
    let mut changed = wal(&dir, Voter);
    changed.contracts.get_mut(&1).unwrap().tick_size = 5;
    for opts in [changed, wal(&dir, SnapshotLearner)] {
        let error = refused(&mut n, opts).await;
        assert!(error.contains("WAL group identity"));
    }
    let added = n.add_contract_group(wal(&dir, Voter), Some(mq), None);
    added.await.unwrap();
    let g = group(&n);
    g.leads().await;
    assert_eq!(g.depth(1).await.1, [(100, 1)]);
    g.check(cmd, Some(DuplicateOrderId), 0).await;
    n.shutdown().await;

    let path = dir.path().join("node-1-market-1");
    std::fs::rename(path.join("wal"), path.join("offline")).unwrap();
    let error = refused(&mut node(1, &router), wal(&dir, Voter)).await;
    assert!(error.contains("missing WAL segment directory"));
    assert!(!path.join("wal").exists());

    let legacy = tempdir().unwrap();
    let path = legacy.path().join("node-1-market-1");
    let snapshot = path.join("snapshot.bin");
    std::fs::create_dir_all(&path).unwrap();
    std::fs::write(&snapshot, b"old format").unwrap();
    let error = refused(&mut node(1, &router), wal(&legacy, Voter)).await;
    assert!(error.contains("missing group.meta"));
    assert!(!path.join("group.meta").exists());
    assert_eq!(std::fs::read(snapshot).unwrap(), b"old format");
}

#[tokio::test]
async fn interleaved_contracts_keep_fifo_and_reply_to_each_caller_after_cancellation() {
    let mq = MemoryDownstream::new();
    let opts = |role| {
        let mut opts = grouped(1, role);
        opts.batcher_config.max_batch_size = 6;
        opts.batcher_config.max_batch_wait = Duration::from_millis(25);
        opts
    };
    let (_, nodes) = start([Voter], opts, |_| mq.clone()).await;
    let [g] = groups(&nodes);
    let (sell, buy) = (order(777, Ask), order(778, Bid));
    let mut abandoned = Box::pin(nodes[0].submit(8, sell));
    assert!(futures::poll!(abandoned.as_mut()).is_pending());
    drop(abandoned);
    let (b, c, d, e, f) = tokio::join!(biased;
        g.check_on(7, buy, None, 0),
        g.check_on(8, buy, None, 1),
        g.check_on(7, sell, None, 1),
        g.check_on(8, buy, Some(DuplicateOrderId), 0),
        g.check_on(7, gtc(779, Bid, 0, 1), Some(InvalidPrice), 0),
    );
    let [b, c, d, e, f] = [b, c, d, e, f].map(|r| r.applied_log_index);
    assert_eq!([b, c, d, e], [f, f - 1, f, f - 1]);
    let stats = &nodes[0].telemetry.snapshot().groups[&1];
    let entries = &stats.entries_per_batch;
    assert_eq!(
        (entries.count, entries.max, stats.batch_size.max),
        (1, 2, 6)
    );
    let replies = [7, 8].map(|contract| stats.contract_submit_ns[&contract].count);
    assert_eq!(replies, [3, 2]);
    g.confirm(f).await;
    assert_eq!(g.active().await, 0);
    for contract in [7, 8] {
        g.check_on(contract, buy, Some(DuplicateOrderId), 0).await;
    }
    stop(nodes).await;
}

#[tokio::test]
async fn shared_queue_backpressure_and_unsupported_order_fields_cannot_create_extra_fills() {
    let mq = MemoryDownstream::new();
    let opts = |role| {
        let mut opts = grouped(1, role);
        opts.batcher_config.queue_capacity = 2;
        opts.batcher_config.max_batch_size = 2;
        opts
    };
    let (_, nodes) = start([Voter], opts, |_| mq.clone()).await;
    let [g] = groups(&nodes);
    let (ask, bid) = (order(1, Ask), order(2, Bid));
    let (_, _, full) = tokio::join!(biased;
        g.check_on(7, ask, None, 0),
        g.check_on(8, ask, None, 0),
        g.submit_for(7, bid),
    );
    assert!(matches!(full, Err(BatcherError::Busy)));
    let json = serde_json::to_value(bid).unwrap();
    for (key, value) in [
        ("reduce_only", true.into()),
        ("client_order_id", "2".into()),
    ] {
        let mut extended = json.clone();
        extended["PlaceLimit"][key] = value;
        assert!(serde_json::from_value::<MatchCommand>(extended).is_err());
    }
    let request = serde_json::from_value(json).unwrap();
    let filled = g.check_on(7, request, None, 1).await;
    g.confirm(filled.applied_log_index).await;
    assert!(g.depth(7).await.1.is_empty());
    assert_eq!(g.depth(8).await.1, [(100, 1)]);
    assert_eq!(only("trade", &mq).len(), 1);
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_market_retries_fill_once_per_contract_and_stay_deduplicated_after_wal_restart()
{
    let dir = tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let opts = |role| GroupOptions {
        contracts: two_books(),
        ..wal(&dir, role)
    };
    let (router, [n]) = start([Voter], opts, |_| mq.clone()).await;
    let g = group(&n);
    for contract in [7, 8] {
        g.check_on(contract, gtc(1, Ask, 100, 20), None, 0).await;
    }
    let buy = at(2, market(u64::MAX, Bid, 10, 0, Some(100)));
    let replies = futures::future::join_all((0..32).map(|_| g.on(7, buy))).await;
    let count = |rejection, trades| {
        let expected = |r: &&RaftResponse| (r.rejection, r.trades_executed) == (rejection, trades);
        replies.iter().filter(expected).count()
    };
    assert_eq!(count(None, 1), 1);
    assert_eq!(count(Some(DuplicateOrderId), 0), 31);
    let end = g.check_on(8, buy, None, 1).await.applied_log_index;
    g.confirm(end).await;
    let hash = g.hash().await;
    n.shutdown().await;

    let n = open(1, &router, opts(Voter), mq.clone()).await;
    let g = group(&n);
    g.leads().await;
    assert_eq!(g.hash().await, hash);
    for contract in [7, 8] {
        let retry = g.check_on(contract, buy, Some(DuplicateOrderId), 0).await;
        g.confirm(retry.applied_log_index).await;
        assert_eq!(g.depth(contract).await.1, [(100, 10)]);
    }
    let trade = format!("trade {}x1 10@100 left 10", u64::MAX);
    assert_eq!(only("trade", &mq), [trade.clone(), trade]);
    n.shutdown().await;
}
