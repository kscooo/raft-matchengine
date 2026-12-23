use super::*;

fn grouped(net: &Net, group_id: u32, role: NodeRole) -> GroupOptions {
    GroupOptions {
        group_id,
        contracts: two_books(),
        ..net.opts(role)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_group_two_books_preserves_ids_and_pending_batches_across_s3_install_and_election() {
    let (endpoint, service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), MemoryDownstream::new());
    let sinks = [(); 4].map(|_| Sink::new(mq.clone()));
    let configure = |opts: &mut GroupOptions| {
        opts.contracts = two_books();
        opts.batcher_config.max_batch_size = 2;
        opts.batcher_config.max_batch_wait = Duration::from_millis(25);
    };
    let nodes = net.start(CLUSTER, configure, |i| sinks[i].clone()).await;
    let all = groups(&nodes);
    let [old, target, other] = ring(&all).await;
    let (leader, next, learner) = (all[old], all[target], all[3]);
    let executed = |i: usize| stats(&nodes[i]).commands_executed;
    let invalid = leader.try_on(1, order(1, Ask)).await;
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

    net.isolate(next.node_id);
    let (buy, sell) = (place(777, Bid, 100, 10, Ioc), place(777, Ask, 100, 10, Ioc));
    for (left, right) in [(gtc(1, Ask, 100, 30), gtc(1, Bid, 100, 30)), (buy, sell)] {
        let (_, end) = both(left, right).await;
        learner.confirm(end).await;
    }
    let watermark = learner.watermark();
    assert_eq!(learner.depth(7), (vec![], vec![(100, 20)]));
    assert_eq!(learner.depth(8), (vec![(100, 20)], vec![]));

    sinks[old].block(true);
    let last = [order(778, Bid), order(778, Ask)];
    let (a, b) = both(last[0], last[1]).await;
    let entries = stats(&nodes[old]).entries_per_batch;
    assert_eq!((entries.count, entries.min, executed(old)), (3, 2, 6));
    sinks[old].stuck_on(a).await;
    assert!(!sinks[old].attempts.lock().contains(&b));
    wait_until!(learner.pending() == 2);
    let live = leader.hash();
    assert_eq!((learner.hash(), learner.watermark()), (live, watermark));
    learner.trigger_snapshot().await;
    wait_until!(leader.purged() >= Some(a));
    assert_eq!(service.lock().published, 1);
    service.lock().offline = true;

    net.isolate(learner.node_id);
    net.heal(next.node_id);
    leader.reconnect(next.node_id).await;
    wait_until!(next.snapshot_index() == Some(b));
    assert_eq!((next.hash(), next.pending()), (live, 2));
    assert_eq!(next.watermark(), watermark);
    all[other].elect(false);
    net.isolate(leader.node_id);
    next.leads().await;
    next.confirm(b).await;
    assert_eq!(*sinks[target].attempts.lock(), [a, b]);
    assert_eq!((executed(target), next.hash()), (0, live));
    assert_eq!(next.depth(7).1, [(100, 19)]);
    assert_eq!(next.depth(8).0, [(100, 19)]);
    for (contract, cmd) in [(7, buy), (8, sell), (7, last[0]), (8, last[1])] {
        let duplicate = Some(DuplicateOrderId);
        next.check_on(contract, cmd, duplicate, 0).await;
    }

    net.heal(leader.node_id);
    net.heal(learner.node_id);
    service.lock().offline = false;
    let bid = gtc(779, Bid, 101, 1);
    next.check_on(8, bid, Some(InvalidPrice), 0).await;
    next.check_on(7, bid, None, 1).await;
    next.settle(&nodes).await;
    assert_eq!((executed(target), executed(3)), (6, 12));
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
    let net = Net::new();
    let (mut a, mut b) = (node(1), node(2));
    let missing = a
        .add_contract_group(grouped(&net, 41, Voter), None, None)
        .await;
    let error = missing.err().unwrap().to_string();
    assert!(error.contains("explicit downstream"));
    let sink = || Some(MemoryDownstream::new() as Arc<dyn DownstreamSink>);
    let added = a.add_contract_group(grouped(&net, 41, Voter), sink(), None);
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
            ..grouped(&net, group_id, Voter)
        };
        refused(&mut a, opts).await;
    }
    let mut mismatch = grouped(&net, 41, Voter);
    mismatch.contracts.get_mut(&8).unwrap().tick_size = 10;
    b.add_contract_group(mismatch, sink(), None).await.unwrap();
    net.serve(&a).await;
    net.serve(&b).await;
    let started = a.bootstrap_group(41, [1, 2].into(), [].into());
    let error = started.await.unwrap_err().to_string();
    assert!(error.contains("configuration mismatch"));
    assert_eq!(group(&a).applied(), 0);
    stop([a, b]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn dedicated_learners_cannot_bootstrap_or_promote_and_voter_keeps_delivering() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let mut nodes = vec![];
    for (id, role) in (1..).zip([Voter, SnapshotLearner, MarketDataLearner]) {
        nodes.push(net.join(id, grouped(&net, 42, role), mq.clone()).await);
    }
    let a = &nodes[0];
    for id in [2, 3] {
        let started = a.bootstrap_group(42, [1, id].into(), [].into());
        let error = started.await.unwrap_err().to_string();
        assert!(error.contains("cannot become a voter"));
    }
    bootstrap(&nodes, 42).await;
    for id in [2, 3] {
        let changed = a.change_membership(42, [1, id].into()).await;
        let error = changed.unwrap_err().to_string();
        assert!(error.contains("cannot become a voter"));
    }
    let first = group(a).on(7, order(1, Bid)).await;
    let last = group(a).on(8, order(1, Ask)).await;
    assert!(first.applied_log_index < last.applied_log_index);
    group(a).settle(&nodes).await;
    for g in nodes.iter().map(group) {
        let metrics = g.raft.metrics().borrow_watched().clone();
        let voters: Vec<_> = metrics.membership_config.voter_ids().collect();
        assert_eq!((voters, g.active()), (vec![1], 2));
    }
    assert_eq!(mq.assert_contiguous_no_gaps(), Ok(2));
    let raft = &a.group(42).unwrap().raft;
    let forced = raft.change_membership([1, 2], true);
    let _ = timeout(Duration::from_millis(200), forced).await;
    let learner = group(&nodes[1]).raft.metrics();
    wait_until!(learner.borrow_watched().running_state.is_err());
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_groups_converge_over_shared_grpc_connections() {
    let net = Net::new();
    let sinks = [(); 4].map(|_| MemoryDownstream::new());
    let mut nodes = vec![];
    for id in 1..=3 {
        let mut n = node(id);
        for (contract, sink) in (1..).zip(&sinks) {
            let mut opts = GroupOptions {
                group_id: contract,
                contracts: [(contract, Default::default())].into(),
                ..net.opts(Voter)
            };
            opts.batcher_config.max_batch_size = 8;
            opts.relay_config.watermark_batch_interval = 2;
            let added = n.add_contract_group(opts, Some(sink.clone()), None);
            added.await.unwrap();
        }
        net.serve(&n).await;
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
        assert!(sink.assert_contiguous_no_gaps().unwrap() > 0);
        for event in sink.snapshot_events() {
            let event = serde_json::to_value(event).unwrap();
            let fields = event.as_object().unwrap().values().next().unwrap();
            assert_eq!(fields["contract_id"], contract);
        }
    }
    stop(nodes).await;
}

#[tokio::test]
async fn restart_rejects_unmarked_wal_and_prevents_role_or_rule_drift_before_replay() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let [n] = net.start([Voter], plain, |_| mq.clone()).await;
    let cmd = order(30, Ask);
    let end = group(&n).send(cmd).await;
    group(&n).confirm(end).await;
    n.shutdown().await;

    let mut n = node(1);
    let mut changed = net.opts(Voter);
    changed.contracts.get_mut(&1).unwrap().tick_size = 5;
    for opts in [changed, net.opts(SnapshotLearner)] {
        let error = refused(&mut n, opts).await;
        assert!(error.contains("WAL group identity"));
    }
    let added = n.add_contract_group(net.opts(Voter), Some(mq), None);
    added.await.unwrap();
    let g = group(&n);
    g.leads().await;
    assert_eq!(g.depth(1).1, [(100, 1)]);
    g.check(cmd, Some(DuplicateOrderId), 0).await;
    n.shutdown().await;

    std::fs::rename(net.file(1, "wal"), net.file(1, "offline")).unwrap();
    let error = refused(&mut node(1), net.opts(Voter)).await;
    assert!(error.contains("missing WAL segment directory"));
    assert!(!net.file(1, "wal").exists());

    let legacy = Net::new();
    let snapshot = legacy.file(1, "snapshot.bin");
    std::fs::create_dir_all(snapshot.parent().unwrap()).unwrap();
    std::fs::write(&snapshot, b"old format").unwrap();
    let error = refused(&mut node(1), legacy.opts(Voter)).await;
    assert!(error.contains("missing group.meta"));
    assert!(!legacy.file(1, "group.meta").exists());
    assert_eq!(std::fs::read(snapshot).unwrap(), b"old format");
}

#[tokio::test]
async fn interleaved_contracts_keep_fifo_and_reply_to_each_caller_after_cancellation() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let configure = |opts: &mut GroupOptions| {
        opts.contracts = two_books();
        opts.batcher_config.max_batch_size = 6;
        opts.batcher_config.max_batch_wait = Duration::from_millis(25);
    };
    let nodes = net.start([Voter], configure, |_| mq.clone()).await;
    let [g] = groups(&nodes);
    let (sell, buy) = (order(777, Ask), order(778, Bid));
    let mut abandoned = Box::pin(g.batcher.submit(8, sell));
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
    assert_eq!([b, d, f], [c - 1; 3]);
    assert_eq!(e, c);
    let stats = stats(&nodes[0]);
    let entries = &stats.entries_per_batch;
    assert_eq!(
        (entries.count, entries.max, stats.batch_size.max),
        (1, 2, 6)
    );
    let replies = [7, 8].map(|contract| stats.contract_submit_ns[&contract].count);
    assert_eq!(replies, [3, 2]);
    g.confirm(c).await;
    assert_eq!(g.active(), 0);
    for contract in [7, 8] {
        g.check_on(contract, buy, Some(DuplicateOrderId), 0).await;
    }
    stop(nodes).await;
}

#[tokio::test]
async fn shared_queue_backpressure_and_unsupported_order_fields_cannot_create_extra_fills() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let configure = |opts: &mut GroupOptions| {
        opts.contracts = two_books();
        opts.batcher_config.queue_capacity = 2;
        opts.batcher_config.max_batch_size = 2;
    };
    let nodes = net.start([Voter], configure, |_| mq.clone()).await;
    let [g] = groups(&nodes);
    let (ask, bid) = (order(1, Ask), order(2, Bid));
    let (_, _, full) = tokio::join!(biased;
        g.check_on(7, ask, None, 0),
        g.check_on(8, ask, None, 0),
        g.try_on(7, bid),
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
    assert!(g.depth(7).1.is_empty());
    assert_eq!(g.depth(8).1, [(100, 1)]);
    assert_eq!(only("trade", &mq).len(), 1);
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_market_retries_fill_once_per_contract_and_stay_deduplicated_after_wal_restart()
{
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let configure = |opts: &mut GroupOptions| opts.contracts = two_books();
    let [n] = net.start([Voter], configure, |_| mq.clone()).await;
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
    let hash = g.hash();
    n.shutdown().await;

    let n = open(1, grouped(&net, 1, Voter), mq.clone()).await;
    let g = group(&n);
    g.leads().await;
    assert_eq!(g.hash(), hash);
    for contract in [7, 8] {
        let retry = g.check_on(contract, buy, Some(DuplicateOrderId), 0).await;
        g.confirm(retry.applied_log_index).await;
        assert_eq!(g.depth(contract).1, [(100, 10)]);
    }
    let trade = format!("trade {}x1 10@100 left 10", u64::MAX);
    assert_eq!(only("trade", &mq), [trade.clone(), trade]);
    n.shutdown().await;
}
