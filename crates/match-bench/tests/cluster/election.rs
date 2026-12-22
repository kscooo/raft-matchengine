use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 5)]
async fn s3_snapshot_survives_two_elections_with_unconfirmed_trades() {
    run_elections(s3::Endpoint::compatible().await, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 5)]
async fn cached_snapshot_serves_lagging_voter_and_failover_during_s3_outage() {
    let (endpoint, service) = s3::mock().await;
    run_elections(endpoint, Some(service)).await;
}

async fn run_elections(endpoint: s3::Endpoint, service: Option<Arc<Mutex<s3::Service>>>) {
    let dir = tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let sinks = [(); 4].map(|_| Sink::new(mq.clone()));
    let opts = |role| wal_s3(&dir, role, &endpoint);
    let (router, nodes) = start(CLUSTER, opts, |i| sinks[i].clone()).await;
    let all = groups(&nodes);
    let [old, target, other] = ring(&all).await;
    let (leader, lagging, follower, learner) = (all[old], all[target], all[other], all[3]);
    router.isolate_node(lagging.node_id);

    let mut cmds: Vec<_> = (1..=5).map(|id| order(id, Ask)).collect();
    let mut confirmed = 0;
    for &cmd in &cmds {
        confirmed = leader.send(cmd).await;
        leader.confirm(confirmed).await;
    }
    let confirmed_hash = leader.hash().await;
    sinks[old].block(true);
    cmds.push(by_user(1, order(6, Bid)));
    let trade = leader.send(cmds[5]).await;
    sinks[old].stuck_on(trade).await;
    wait_until!(learner.applied().await == trade);
    let live = leader.hash().await;
    assert_ne!(live, confirmed_hash);

    learner.trigger_snapshot().await;
    for g in [leader, learner, follower] {
        wait_until!(g.snapshot_index() == Some(trade));
        assert_eq!(g.stored().await, learner.stored().await);
    }
    let seen = lagging.raft.metrics().borrow_watched().last_log_index;
    wait_until!(leader.purged() > seen);
    assert_eq!((builds(&nodes[old]), builds(&nodes[other])), (0, 0));
    assert_eq!(leader.hash().await, live);
    assert_eq!(leader.watermark().await, confirmed);
    assert!(lagging.stored().await.is_none());

    router.isolate_node(learner.node_id);
    if let Some(service) = &service {
        assert_eq!(service.lock().published, 1);
        service.lock().offline = true;
    }
    router.heal_node(lagging.node_id);
    leader.reconnect(lagging.node_id).await;
    wait_until!(lagging.snapshot_index() == Some(trade));
    for g in [lagging, follower, learner] {
        wait_until!(g.applied().await == trade);
        assert_eq!(
            (g.booked().await, g.watermark().await),
            (confirmed, confirmed)
        );
        assert_eq!((g.hash().await, g.pending().await), (confirmed_hash, 1));
    }
    assert_eq!(mq.snapshot_events(), expected(&cmds[..5]));

    follower.elect(false);
    router.isolate_node(leader.node_id);
    lagging.leads().await;
    lagging.confirm(trade).await;
    assert_eq!(*sinks[target].attempts.lock(), [trade]);
    assert_eq!(lagging.hash().await, live);
    assert_eq!(mq.snapshot_events(), expected(&cmds));
    assert!(trail(&mq).ends_with(&[
        "cancel 1 1 SelfTradePrevention".into(),
        "trade 6x2 1@100 left 0".into(),
        "Ask 100 3/3".into()
    ]));
    cmds.push(order(7, Bid));
    let last = lagging.send(cmds[6]).await;
    router.heal_node(leader.node_id);
    router.heal_node(learner.node_id);
    lagging.settle(&nodes).await;
    assert_eq!(mq.snapshot_events(), expected(&cmds));

    leader.elect(false);
    follower.elect(true);
    sinks[target].block(true);
    cmds.push(order(8, Bid));
    let pending = lagging.send(cmds[7]).await;
    sinks[target].stuck_on(pending).await;
    wait_until!(follower.applied().await == pending);
    assert_eq!(follower.booked().await, last);
    let expected_hash = lagging.hash().await;
    router.isolate_node(lagging.node_id);
    follower.leads().await;
    follower.confirm(pending).await;
    assert_eq!(*sinks[other].attempts.lock(), [pending]);
    router.heal_node(lagging.node_id);
    follower.reconnect(lagging.node_id).await;
    follower.settle(&nodes).await;
    assert_eq!(follower.hash().await, expected_hash);
    assert_eq!(mq.snapshot_events(), expected(&cmds));
    if let Some(service) = service {
        wait_until!(service.lock().failed_requests > 0);
    }
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn re_elected_leader_resends_retained_events_without_executing_twice() {
    let mq = MemoryDownstream::new();
    let sinks = [(); 3].map(|_| Sink::new(mq.clone()));
    let opts = |role| {
        let mut opts = memory(role);
        opts.relay_config.watermark_batch_interval = 1;
        opts.relay_config.max_record_bytes = 1;
        opts
    };
    let (_, nodes) = start(VOTERS, opts, |i| sinks[i].clone()).await;
    let [a, b, c] = groups(&nodes);
    c.elect(false);
    let block = |blocked| sinks.iter().for_each(|sink| sink.block(blocked));
    let transfer = async |from: Group<'_>, to: Group<'_>| {
        let trigger = from.raft.trigger();
        trigger.transfer_leader(to.node_id).await.unwrap();
        to.leads().await;
    };
    let sides = [Ask, Ask, Bid, Ask, Bid, Ask, Bid, Ask];
    let cmds: Vec<_> = (1..).zip(sides).map(|(id, side)| order(id, side)).collect();
    a.leads().await;
    let first = a.send(cmds[0]).await;
    a.settle(&nodes).await;

    block(true);
    let resting = a.send(cmds[1]).await;
    let trade = a.send(cmds[2]).await;
    sinks[0].stuck_on(resting).await;
    let live = a.hash().await;
    transfer(a, b).await;
    let third = b.send(cmds[3]).await;
    let fourth = b.send(cmds[4]).await;
    wait_until!(a.applied().await == fourth);
    assert_eq!((a.watermark().await, a.booked().await), (first, trade));
    assert_eq!((a.hash().await, a.pending().await), (live, 4));

    transfer(b, a).await;
    let fifth = a.send(cmds[5]).await;
    assert_eq!((a.booked().await, a.pending().await), (fifth, 5));
    assert_eq!(mq.snapshot_events(), expected(&cmds[..1]));
    block(false);
    a.settle(&nodes).await;
    let mut attempts = sinks[0].attempts.lock().clone();
    attempts.dedup();
    assert_eq!(attempts, [first, resting, trade, third, fourth, fifth]);

    block(true);
    let sixth = a.send(cmds[6]).await;
    assert_eq!(a.booked().await, sixth);
    transfer(a, b).await;
    assert_eq!(a.booked().await, sixth);
    block(false);
    b.send(cmds[7]).await;
    b.settle(&nodes).await;
    assert_eq!(mq.snapshot_events(), expected(&cmds));
    for n in &nodes {
        assert_eq!(n.telemetry.snapshot().commands_executed, 8);
    }
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failover_during_a_downstream_stall_delivers_every_buffered_event_once() {
    let dir = tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let opts = |role| GroupOptions {
        heartbeat_interval_ms: 50,
        election_timeout_min_ms: 150,
        election_timeout_max_ms: 300,
        ..wal(&dir, role)
    };
    let (router, nodes) = start(VOTERS, opts, |_| mq.clone()).await;
    let all = groups(&nodes);
    let [old, next, other] = ring(&all).await.map(|i| all[i]);
    for id in 1..=5 {
        old.send(gtc(id, Ask, 10_000 + id as i64 * 10, 10)).await;
    }
    old.settle(&nodes).await;
    let confirmed = old.booked().await;
    mq.set_paused(true);
    for id in 6..=10 {
        old.send(gtc(id, Bid, 10_050, 5)).await;
    }
    for g in [next, other] {
        wait_until!(g.pending().await == 5);
        assert_eq!(g.booked().await, confirmed);
    }
    router.isolate_node(old.node_id);
    mq.set_paused(false);
    let mut leader = 0;
    wait_until!({
        let found = wait_for_leader(&next.raft, Duration::from_millis(300)).await;
        leader = found.unwrap_or(old.node_id);
        leader != old.node_id
    });
    let leader = all[leader as usize - 1];
    for id in 11..=13 {
        leader.send(gtc(id, Bid, 9_900, 7)).await;
    }
    router.heal_node(old.node_id);
    leader.settle(&nodes).await;
    assert_eq!(only("trade", &mq).len(), 5);
    mq.assert_contiguous_no_gaps().unwrap();
    stop(nodes).await;
}
