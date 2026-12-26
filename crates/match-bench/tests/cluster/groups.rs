use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn learners_never_vote_and_voters_need_a_downstream() {
    let (net, mq) = (Net::new().listing(two_books()), Mq::new());
    let mut n = node(9);
    let missing = n.add_contract_group(net.opts(Voter), None).await;
    let error = missing.err().unwrap().to_string();
    assert!(error.contains("explicit downstream"), "{error}");
    let mut nodes = vec![];
    for (id, role) in (1..).zip([Voter, SnapshotLearner, MarketDataLearner]) {
        nodes.push(net.join(id, net.opts(role), mq.clone()).await);
    }
    let again = refused(&mut nodes[0], net.opts(Voter)).await;
    assert!(again.contains("duplicate group"), "{again}");
    for (range, refusal) in [
        (5..=9, "groups 1 and 2 share contracts"),
        (
            RangeInclusive::new(9, 5),
            "the contract range of group 2 is empty",
        ),
    ] {
        let mut opts = net.opts(Voter);
        (opts.group_id, opts.contract_range) = (2, range);
        assert_eq!(refused(&mut nodes[0], opts).await, refusal);
    }
    for id in [2, 3] {
        let started = nodes[0].bootstrap_group(1, [1, id].into(), [].into());
        let error = started.await.unwrap_err().to_string();
        assert!(error.contains("cannot become a voter"), "{error}");
    }
    bootstrap(&nodes, 1, &net.contracts).await;
    let started = nodes[0].bootstrap_group(1, [1].into(), [].into());
    let error = started.await.unwrap_err().to_string();
    assert!(error.contains("already belongs to a cluster"), "{error}");
    let g = group(&nodes[0]);
    g.on(7, order(1, Bid)).await;
    g.on(8, order(1, Ask)).await;
    g.settle(&nodes).await;
    assert_eq!(mq.events().len(), 2);
    let forced = g.raft.change_membership([1, 2], true);
    let _ = timeout(Duration::from_millis(200), forced).await;
    let learner = group(&nodes[1]).raft.metrics();
    wait_until!(learner.borrow_watched().running_state.is_err());
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_groups_converge_over_shared_grpc_connections() {
    let net = Net::new();
    let sinks = [(); 4].map(|_| Mq::new());
    let mut nodes = vec![];
    for id in 1..=3 {
        let mut n = node(id);
        for (group_id, mq) in (1..).zip(&sinks) {
            let mut opts = net.opts(Voter);
            (opts.group_id, opts.contract_range) = (group_id, group_id..=group_id);
            let added = n.add_contract_group(opts, Some(mq.clone()));
            added.await.unwrap();
        }
        net.serve(&n).await;
        nodes.push(n);
    }
    let run = async |id: u32| {
        bootstrap(&nodes, id, &[(id, ContractRules::default())].into()).await;
        let all: Vec<_> = nodes.iter().map(|n| Group(n.group(id).unwrap())).collect();
        let g = all[ring(&all).await[0]];
        for i in 1..=60 {
            let side = if i % 2 == 0 { Bid } else { Ask };
            let cmd = gtc(i, side, 100 + (i % 6) as i64, 10 + u64::from(id));
            g.on(id, cmd).await;
        }
        g.settle(&nodes).await;
    };
    join_all((1..=4).map(run)).await;
    for (id, mq) in (1..=4).zip(&sinks) {
        assert!(mq.of(id).len() >= 60 && mq.of(id).len() == mq.events().len());
    }
    stop(nodes).await;
}

#[tokio::test]
async fn restart_rejects_a_foreign_or_incomplete_wal() {
    let (net, mq) = (Net::new(), Mq::new());
    let [n] = net.start([Voter], plain, |_| mq.clone()).await;
    let cmd = order(30, Ask);
    let end = group(&n).send(cmd).await;
    group(&n).confirm(end).await;
    n.shutdown().await;

    let mut n = node(1);
    let grown = GroupOptions {
        contract_range: 0..=9,
        ..net.opts(Voter)
    };
    for changed in [net.opts(SnapshotLearner), grown] {
        let error = refused(&mut n, changed).await;
        assert!(error.contains("WAL group identity"), "{error}");
    }
    let added = n.add_contract_group(net.opts(Voter), Some(mq));
    added.await.unwrap();
    let g = group(&n);
    g.leads().await;
    g.check(cmd, Some(DuplicateOrderId), 0).await;
    n.shutdown().await;

    std::fs::rename(net.file(1, "wal"), net.file(1, "offline")).unwrap();
    let error = refused(&mut node(1), net.opts(Voter)).await;
    assert!(error.contains("missing WAL segment directory"), "{error}");
    assert!(!net.file(1, "wal").exists());
    std::fs::remove_file(net.file(1, "group.meta")).unwrap();
    let error = refused(&mut node(1), net.opts(Voter)).await;
    assert!(error.contains("missing group.meta"), "{error}");
    assert!(!net.file(1, "group.meta").exists());
}

#[tokio::test]
async fn interleaved_contracts_keep_fifo_and_reply_to_each_caller_until_the_queue_is_full() {
    let (net, mq) = (Net::new().listing(two_books()), Mq::new());
    let configure = |opts: &mut GroupOptions| {
        opts.batcher_config.queue_capacity = 6;
        opts.batcher_config.max_batch_size = 6;
        opts.batcher_config.max_batch_wait = Duration::from_millis(25);
    };
    let nodes = net.start([Voter], configure, |_| mq.clone()).await;
    let [g] = groups(&nodes);
    let (sell, buy) = (order(777, Ask), order(778, Bid));
    assert_eq!(g.try_on(1, sell).await, Err(Failure::ContractNotListed));
    let mut abandoned = Box::pin(g.batcher.submit(8, sell));
    assert!(futures::poll!(abandoned.as_mut()).is_pending());
    drop(abandoned);
    let (b, c, d, e, f, full) = tokio::join!(biased;
        g.check_on(7, buy, None, 0),
        g.check_on(8, buy, None, 1),
        g.check_on(7, sell, None, 1),
        g.check_on(8, buy, Some(DuplicateOrderId), 0),
        g.check_on(7, gtc(779, Bid, 0, 1), Some(InvalidPrice), 0),
        g.try_on(7, order(780, Bid)),
    );
    assert_eq!(full, Err(Failure::Busy));
    let [b, c, d, e, f] = [b, c, d, e, f].map(|r| r.log_index);
    assert_eq!([b, c, d, e, f], [b, b + 1, b, b + 1, b]);
    g.confirm(c).await;
    assert_eq!((g.active(), mq.only("trade").len()), (0, 2));
    finish(nodes, &mq).await;
}
