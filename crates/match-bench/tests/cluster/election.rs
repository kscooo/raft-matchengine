use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 5)]
async fn s3_snapshot_survives_two_elections_with_unconfirmed_trades() {
    let endpoint = s3::Endpoint::compatible().await;
    run_elections(endpoint, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 5)]
async fn cached_snapshot_serves_lagging_voter_and_failover_during_s3_outage() {
    let (endpoint, service) = s3::mock().await;
    run_elections(endpoint, Some(service)).await;
}

async fn run_elections(endpoint: s3::Endpoint, service: Option<Arc<Mutex<s3::Service>>>) {
    let dir = tempfile::tempdir().unwrap();
    let router = InMemoryRouter::new(Telemetry::new());
    let downstream = MemoryDownstream::new();
    let mut nodes = vec![];
    let mut sinks = vec![];
    for id in 1..=4 {
        let mut n = node(id, &router);
        let role = if id == 4 {
            NodeRole::SnapshotLearner
        } else {
            NodeRole::Voter
        };
        let sink = Sink::new(downstream.clone());
        let mut opts = wal(&dir, role);
        opts.s3_snapshots = Some(endpoint.client());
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
    let group = |id: u64| nodes[id as usize - 1].group(1).unwrap();
    let old = wait_for_leader(&group(1).raft, WAIT).await.unwrap();
    let target = old % 3 + 1;
    let other = target % 3 + 1;
    let leader = group(old);
    let lagging = group(target);
    let learner = group(4);
    router.isolate_node(target);

    let mut cmds = vec![];
    let mut confirmed = 0;
    for id in 1..=5 {
        let cmd = order(id, Side::Ask);
        cmds.push(cmd);
        confirmed = submit(leader, cmd).await;
        wait_until!(leader.state_machine.confirmed_watermark().await == confirmed);
    }
    let confirmed_hash = leader.state_machine.state_hash().await;
    let old_sink = &sinks[old as usize - 1];
    old_sink.blocked.store(true, Ordering::SeqCst);
    let cross = by_user(1, order(6, Side::Bid));
    cmds.push(cross);
    let trade = submit(leader, cross).await;
    wait_until!(old_sink.attempts.lock().ends_with(&[trade, trade]));
    wait_until!(learner.state_machine.last_applied_index().await == trade);
    let live_hash = leader.state_machine.state_hash().await;
    assert_ne!(live_hash, confirmed_hash);

    learner.raft.trigger().snapshot().await.unwrap();
    for g in [leader, learner, group(other)] {
        wait_until!(
            g.raft
                .metrics()
                .borrow_watched()
                .snapshot
                .is_some_and(|id| id.index == trade)
        );
    }
    let prior = lagging
        .raft
        .metrics()
        .borrow_watched()
        .last_log_index
        .unwrap_or(0);
    wait_until!(
        leader
            .raft
            .metrics()
            .borrow_watched()
            .purged
            .is_some_and(|id| id.index > prior)
    );
    let leader_snap = leader.raft.get_snapshot().await.unwrap().unwrap();
    let learner_snap = learner.raft.get_snapshot().await.unwrap().unwrap();
    assert_eq!(leader_snap.meta, learner_snap.meta);
    assert_eq!(leader_snap.snapshot, learner_snap.snapshot);
    let follower_snap = group(other).raft.get_snapshot().await.unwrap().unwrap();
    assert_eq!(follower_snap.meta, learner_snap.meta);
    assert_eq!(follower_snap.snapshot, learner_snap.snapshot);
    assert_eq!(
        nodes[other as usize - 1]
            .telemetry
            .snapshot_build_ns
            .snapshot()
            .count,
        0
    );
    assert_eq!(
        nodes[old as usize - 1]
            .telemetry
            .snapshot_build_ns
            .snapshot()
            .count,
        0
    );
    assert_eq!(leader.state_machine.state_hash().await, live_hash);
    assert_eq!(leader.state_machine.confirmed_watermark().await, confirmed);
    assert!(lagging.raft.get_snapshot().await.unwrap().is_none());
    router.isolate_node(4);
    if let Some(service) = &service {
        assert_eq!(service.lock().published, 1);
        service.lock().offline = true;
    }
    router.heal_node(target);
    leader.raft.trigger().reset_backoff([target]).await.unwrap();
    wait_until!(
        lagging
            .raft
            .metrics()
            .borrow_watched()
            .snapshot
            .is_some_and(|id| id.index == trade)
    );
    for g in [lagging, group(other), learner] {
        wait_until!(g.state_machine.last_applied_index().await == trade);
        assert_eq!(g.state_machine.book_applied_index().await, confirmed);
        assert_eq!(g.state_machine.confirmed_watermark().await, confirmed);
        assert_eq!(g.state_machine.state_hash().await, confirmed_hash);
        assert_eq!(g.state_machine.pending_len().await, 1);
    }
    assert_eq!(downstream.snapshot_events(), expected(&cmds[..5]));

    group(other).raft.runtime_config().elect(false);
    router.isolate_node(old);
    wait_until_this_node_is_leader(&lagging.raft, WAIT)
        .await
        .unwrap();
    wait_until!(lagging.state_machine.confirmed_watermark().await == trade);
    assert_eq!(*sinks[target as usize - 1].attempts.lock(), [trade]);
    assert_eq!(lagging.state_machine.state_hash().await, live_hash);
    assert_eq!(downstream.snapshot_events(), expected(&cmds));
    assert!(matches!(
        downstream.snapshot_events().as_slice(),
        [
            ..,
            MatchEvent::OrderCanceled {
                order_id: 1,
                reason: match_core::CancelReason::SelfTradePrevention,
                ..
            },
            MatchEvent::TradeExecuted {
                maker_order_id: 2,
                taker_order_id: 6,
                ..
            },
            MatchEvent::BookLevelDelta { total_qty: 3, .. }
        ]
    ));
    let next = order(7, Side::Bid);
    cmds.push(next);
    let last = submit(lagging, next).await;
    router.heal_node(old);
    router.heal_node(4);
    for n in &nodes {
        let sm = &n.group(1).unwrap().state_machine;
        wait_until!(sm.confirmed_watermark().await == last);
        assert_eq!(sm.pending_len().await, 0);
        assert_eq!(
            sm.state_hash().await,
            lagging.state_machine.state_hash().await
        );
    }
    assert_eq!(downstream.snapshot_events(), expected(&cmds));
    leader.raft.runtime_config().elect(false);
    group(other).raft.runtime_config().elect(true);
    let second_sink = &sinks[target as usize - 1];
    second_sink.blocked.store(true, Ordering::SeqCst);
    let next_trade = order(8, Side::Bid);
    cmds.push(next_trade);
    let pending = submit(lagging, next_trade).await;
    wait_until!(second_sink.attempts.lock().ends_with(&[pending, pending]));
    wait_until!(group(other).state_machine.last_applied_index().await == pending);
    assert_eq!(group(other).state_machine.book_applied_index().await, last);
    let expected_hash = lagging.state_machine.state_hash().await;
    router.isolate_node(target);
    let final_leader = group(other);
    wait_until_this_node_is_leader(&final_leader.raft, WAIT)
        .await
        .unwrap();
    wait_until!(final_leader.state_machine.confirmed_watermark().await == pending);
    assert_eq!(*sinks[other as usize - 1].attempts.lock(), [pending]);
    router.heal_node(target);
    final_leader
        .raft
        .trigger()
        .reset_backoff([target])
        .await
        .unwrap();
    for n in &nodes {
        let sm = &n.group(1).unwrap().state_machine;
        wait_until!(sm.confirmed_watermark().await == pending);
        assert_eq!(sm.pending_len().await, 0);
        assert_eq!(sm.state_hash().await, expected_hash);
    }
    assert_eq!(downstream.snapshot_events(), expected(&cmds));
    assert_eq!(downstream.duplicate_event_count(), 0);
    if let Some(service) = service {
        wait_until!(service.lock().failed_requests > 0);
    }
    for n in nodes {
        n.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn re_elected_leader_resends_retained_events_without_executing_twice() {
    let router = InMemoryRouter::new(Telemetry::new());
    let downstream = MemoryDownstream::new();
    let mut nodes = vec![];
    let mut sinks = vec![];
    for id in 1..=3 {
        let mut n = node(id, &router);
        let sink = Sink::new(downstream.clone());
        let mut opts = GroupOptions::default_for(1, NodeRole::Voter, StorageMode::Memory);
        opts.relay_config.watermark_batch_interval = 1;
        opts.relay_config.max_record_bytes = 1;
        let g = n
            .add_contract_group(opts, Some(sink.clone()), None)
            .await
            .unwrap();
        g.raft.runtime_config().elect(id != 3);
        router.register(id, 1, g.raft.clone());
        nodes.push(n);
        sinks.push(sink);
    }
    let voters = (1..=3)
        .map(|id| (id, BasicNode::new(format!("n{id}"))))
        .collect();
    nodes[0]
        .bootstrap_group(1, voters, BTreeMap::new())
        .await
        .unwrap();
    let group = |id: usize| nodes[id - 1].group(1).unwrap();
    let block = |blocked| {
        for sink in &sinks {
            sink.blocked.store(blocked, Ordering::SeqCst);
        }
    };
    let transfer = async |from: usize, to: usize| {
        let target = &group(to).raft;
        group(from)
            .raft
            .trigger()
            .transfer_leader(to as u64)
            .await
            .unwrap();
        wait_until_this_node_is_leader(target, WAIT).await.unwrap();
    };
    let settled = async |last: u64| {
        for id in 1..=3 {
            let sm = &group(id).state_machine;
            wait_until!(sm.confirmed_watermark().await == last && sm.pending_len().await == 0);
            assert_eq!(sm.book_applied_index().await, last);
            assert_eq!(
                sm.state_hash().await,
                group(1).state_machine.state_hash().await
            );
        }
    };
    let old = &group(1).state_machine;
    let first = submit(group(1), order(1, Side::Ask)).await;
    settled(first).await;

    block(true);
    let resting = submit(group(1), order(2, Side::Ask)).await;
    let trade = submit(group(1), order(3, Side::Bid)).await;
    wait_until!(sinks[0].attempts.lock().ends_with(&[resting, resting]));
    let live = old.state_hash().await;
    transfer(1, 2).await;
    let third = submit(group(2), order(4, Side::Ask)).await;
    let fourth = submit(group(2), order(5, Side::Bid)).await;
    wait_until!(old.last_applied_index().await == fourth);
    assert_eq!(old.confirmed_watermark().await, first);
    assert_eq!(old.book_applied_index().await, trade);
    assert_eq!(old.pending_len().await, 4);
    assert_eq!(old.state_hash().await, live);

    transfer(2, 1).await;
    let fifth = submit(group(1), order(6, Side::Ask)).await;
    assert_eq!(old.book_applied_index().await, fifth);
    assert_eq!(old.pending_len().await, 5);
    assert_eq!(
        downstream.snapshot_events(),
        expected(&[order(1, Side::Ask)])
    );
    block(false);
    settled(fifth).await;
    let mut attempts = sinks[0].attempts.lock().clone();
    attempts.dedup();
    assert_eq!(attempts, [first, resting, trade, third, fourth, fifth]);

    block(true);
    let sixth = submit(group(1), order(7, Side::Bid)).await;
    assert_eq!(old.book_applied_index().await, sixth);
    transfer(1, 2).await;
    assert_eq!(old.book_applied_index().await, sixth);
    block(false);
    let last = submit(group(2), order(8, Side::Ask)).await;
    settled(last).await;

    let cmds: Vec<_> = (1..=8)
        .map(|id| {
            let side = if [3, 5, 7].contains(&id) {
                Side::Bid
            } else {
                Side::Ask
            };
            order(id, side)
        })
        .collect();
    assert_eq!(downstream.snapshot_events(), expected(&cmds));
    assert_eq!(downstream.duplicate_event_count(), 0);
    for n in nodes {
        assert_eq!(
            n.telemetry.commands_executed.load(Ordering::Relaxed),
            cmds.len() as u64
        );
        n.shutdown().await;
    }
}
