use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learner_outage_freezes_compaction_but_not_matching_or_delivery() {
    let router = InMemoryRouter::new(Telemetry::new());
    let downstream = MemoryDownstream::new();
    let mut voter = node(1, &router);
    let mut opts = GroupOptions::default_for(1, NodeRole::Voter, StorageMode::Memory);
    opts.snapshot_logs_since_last = 1;
    opts.max_in_snapshot_log_to_keep = 1;
    opts.relay_config.watermark_batch_interval = 1;
    voter
        .add_contract_group(opts, Some(downstream.clone()), None)
        .await
        .unwrap();
    bootstrap(&voter).await;
    let g = voter.group(1).unwrap();
    let metrics = g.raft.metrics();
    let mut cmds = vec![];
    for id in 1..=3 {
        let cmd = order(id, Side::Ask);
        cmds.push(cmd);
        let idx = submit(g, cmd).await;
        wait_until!(g.state_machine.confirmed_watermark().await == idx);
    }
    g.raft.trigger().snapshot().await.unwrap();
    assert!(g.raft.get_snapshot().await.unwrap().is_none());
    assert!(metrics.borrow_watched().purged.is_none());

    let mut learner = node(2, &router);
    let learner_disk = tempfile::tempdir().unwrap();
    let mut options = wal(&learner_disk, NodeRole::SnapshotLearner);
    options.snapshot_logs_since_last = 16;
    let producer = learner
        .add_contract_group(options.clone(), None, None)
        .await
        .unwrap();
    router.register(2, 1, producer.raft.clone());
    g.raft
        .add_learner(2, BasicNode::new("n2"), true)
        .await
        .unwrap();
    let base = g.state_machine.last_applied_index().await;
    wait_until!(producer.state_machine.last_applied_index().await == base);
    producer.raft.trigger().snapshot().await.unwrap();
    wait_until!(
        metrics
            .borrow_watched()
            .snapshot
            .is_some_and(|id| id.index == base)
    );
    wait_until!(
        metrics
            .borrow_watched()
            .purged
            .is_some_and(|id| id.index == base - 1)
    );
    let snapshot = g.raft.get_snapshot().await.unwrap().unwrap();
    let purged = metrics.borrow_watched().purged;
    assert!(learner.telemetry.snapshot_build_ns.snapshot().count > 0);
    router.unregister_node(2);
    learner.shutdown().await;

    for id in 4..=14 {
        let cmd = order(id, if id % 2 == 0 { Side::Bid } else { Side::Ask });
        cmds.push(cmd);
        let idx = submit(g, cmd).await;
        wait_until!(g.state_machine.confirmed_watermark().await == idx);
    }
    g.raft.trigger().snapshot().await.unwrap();
    g.raft.write_blank().await.unwrap();
    let still = g.raft.get_snapshot().await.unwrap().unwrap();
    assert_eq!(still.meta, snapshot.meta);
    assert_eq!(still.snapshot, snapshot.snapshot);
    assert_eq!(metrics.borrow_watched().purged, purged);
    assert_eq!(downstream.snapshot_events(), expected(&cmds));
    assert_eq!(voter.telemetry.snapshot_build_ns.snapshot().count, 0);

    let mut replacement = node(2, &router);
    let fresh = replacement
        .add_contract_group(options, None, None)
        .await
        .unwrap();
    router.register(2, 1, fresh.raft.clone());
    g.raft.trigger().reset_backoff([2]).await.unwrap();
    wait_until!(fresh.state_machine.state_hash().await == g.state_machine.state_hash().await);
    wait_until!(replacement.telemetry.snapshot_build_ns.snapshot().count > 0);
    wait_until!(
        metrics
            .borrow_watched()
            .purged
            .is_some_and(|id| id.index > base)
    );
    assert_eq!(voter.telemetry.snapshot_build_ns.snapshot().count, 0);
    assert_eq!(downstream.duplicate_event_count(), 0);
    assert_eq!(
        voter.telemetry.commands_executed.load(Ordering::Relaxed),
        cmds.len() as u64
    );
    voter.shutdown().await;
    replacement.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_after_purge_uses_local_copy_during_s3_outage() {
    let (endpoint, service) = s3::mock().await;
    restart_after_purge(endpoint, Some(service)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_from_s3_after_local_snapshot_loss_replays_pending_and_wal_tail() {
    restart_after_purge(s3::Endpoint::compatible().await, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_recovers_from_legacy_s3_manifest_after_local_snapshot_loss() {
    let (endpoint, service) = s3::mock().await;
    service.lock().legacy_manifest = true;
    restart_after_purge(endpoint, None).await;
}

async fn restart_after_purge(endpoint: s3::Endpoint, service: Option<Arc<Mutex<s3::Service>>>) {
    let dir = tempfile::tempdir().unwrap();
    let remote = tempfile::tempdir().unwrap();
    let sink = Sink::new(MemoryDownstream::new());
    let mut opts = wal(&dir, NodeRole::Voter);
    opts.s3_snapshots = Some(endpoint.client());
    let router = InMemoryRouter::new(Telemetry::new());
    let mut learner_opts = wal(&remote, NodeRole::SnapshotLearner);
    learner_opts.s3_snapshots = Some(endpoint.client());
    let (n, learner) = start_pair(&router, opts.clone(), learner_opts, sink.clone()).await;
    let g = n.group(1).unwrap();
    let producer = learner.group(1).unwrap();
    let cmds = [
        order(1, Side::Ask),
        order(2, Side::Bid),
        order(3, Side::Ask),
        order(4, Side::Bid),
        order(5, Side::Bid),
    ];
    let first = submit(g, cmds[0]).await;
    wait_until!(g.state_machine.confirmed_watermark().await == first);
    sink.blocked.store(true, Ordering::SeqCst);
    let trade = submit(g, cmds[1]).await;
    wait_until!(producer.state_machine.last_applied_index().await == trade);
    producer.raft.trigger().snapshot().await.unwrap();
    wait_until!(
        g.raft
            .metrics()
            .borrow_watched()
            .purged
            .is_some_and(|id| id.index >= first)
    );
    assert_eq!(
        g.raft.metrics().borrow_watched().snapshot.unwrap().index,
        trade
    );
    let published = producer.raft.get_snapshot().await.unwrap().unwrap();
    let adopted = g.raft.get_snapshot().await.unwrap().unwrap();
    assert_eq!(adopted.meta, published.meta);
    assert_eq!(adopted.snapshot, published.snapshot);
    router.unregister_node(2);
    learner.shutdown().await;
    if let Some(service) = &service {
        service.lock().offline = true;
    }
    let mut last = trade;
    for &cmd in &cmds[2..] {
        last = submit(g, cmd).await;
    }
    g.raft.write_blank().await.unwrap();
    let hash = g.state_machine.state_hash().await;
    assert_eq!(sink.downstream.snapshot_events(), expected(&cmds[..1]));
    n.shutdown().await;
    let file = dir.path().join("node-1-market-1/snapshot.bin");
    let original = std::fs::read(&file).unwrap();
    if service.is_none() {
        std::fs::remove_file(&file).unwrap();
    }

    opts.relay_channel_capacity = 1;
    let mut restarted = node(1, &router);
    let fresh = Sink::new(sink.downstream.clone());
    let g = timeout(
        WAIT,
        restarted.add_contract_group(opts, Some(fresh.clone()), None),
    )
    .await
    .unwrap()
    .unwrap();
    wait_until_this_node_is_leader(&g.raft, WAIT).await.unwrap();
    assert_eq!(std::fs::read(file).unwrap(), original);
    wait_until!(g.state_machine.confirmed_watermark().await == last);
    assert_eq!(fresh.attempts.lock()[0], trade);
    assert_eq!(fresh.downstream.snapshot_events(), expected(&cmds));
    assert_eq!(fresh.downstream.duplicate_event_count(), 0);
    assert_eq!(g.state_machine.state_hash().await, hash);
    assert_eq!(g.state_machine.pending_len().await, 0);
    restarted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restarted_learner_publishes_its_last_durable_snapshot_without_new_orders() {
    let router = InMemoryRouter::new(Telemetry::new());
    let dir = tempfile::tempdir().unwrap();
    let (endpoint, service) = s3::mock().await;
    service.lock().block_manifest = true;
    let mut opts = wal(&dir, NodeRole::Voter);
    let mut producer_opts = wal(&dir, NodeRole::SnapshotLearner);
    opts.s3_snapshots = Some(endpoint.client());
    producer_opts.s3_snapshots = Some(endpoint.client());
    let sink = MemoryDownstream::new();
    let (voter, learner) = start_pair(&router, opts, producer_opts.clone(), sink.clone()).await;
    let g = voter.group(1).unwrap();
    let producer = learner.group(1).unwrap();
    let cmd = order(1, Side::Ask);
    let end = submit(g, cmd).await;
    wait_until!(producer.state_machine.confirmed_watermark().await == end);
    producer.raft.trigger().snapshot().await.unwrap();
    wait_until!(producer.raft.metrics().borrow_watched().snapshot.is_some());
    let original = producer.raft.get_snapshot().await.unwrap().unwrap();
    wait_until!(service.lock().failed_manifests > 0);
    assert_eq!(service.lock().bodies, 1);
    assert_eq!(service.lock().published, 0);
    router.unregister_node(2);
    learner.shutdown().await;
    assert!(g.raft.get_snapshot().await.unwrap().is_none());
    assert!(g.raft.metrics().borrow_watched().purged.is_none());

    service.lock().block_manifest = false;
    let mut restarted = node(2, &router);
    let fresh = restarted
        .add_contract_group(producer_opts, None, None)
        .await
        .unwrap();
    router.register(2, 1, fresh.raft.clone());
    wait_until!(g.raft.metrics().borrow_watched().purged.is_some());
    assert_eq!(service.lock().bodies, 1);
    assert_eq!(service.lock().published, 1);
    let adopted = g.raft.get_snapshot().await.unwrap().unwrap();
    assert_eq!(adopted.meta, original.meta);
    assert_eq!(adopted.snapshot, original.snapshot);
    assert_eq!(restarted.telemetry.snapshot_build_ns.snapshot().count, 0);
    assert_eq!(voter.telemetry.snapshot_build_ns.snapshot().count, 0);
    assert_eq!(sink.snapshot_events(), expected(&[cmd]));
    assert_eq!(sink.duplicate_event_count(), 0);
    voter.shutdown().await;
    restarted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3_outage_and_corrupted_downloads_do_not_move_the_voter_purge_point() {
    let router = InMemoryRouter::new(Telemetry::new());
    let dir = tempfile::tempdir().unwrap();
    let (endpoint, service) = s3::mock().await;
    let mut voter_opts = wal(&dir, NodeRole::Voter);
    voter_opts.s3_snapshots = Some(endpoint.client());
    let mut producer_opts = wal(&dir, NodeRole::SnapshotLearner);
    producer_opts.s3_snapshots = Some(endpoint.client());
    let sink = MemoryDownstream::new();
    let (voter, learner) = start_pair(&router, voter_opts, producer_opts, sink.clone()).await;
    let g = voter.group(1).unwrap();
    let producer = learner.group(1).unwrap();
    let metrics = g.raft.metrics();
    let cmds = [
        order(1, Side::Ask),
        order(2, Side::Bid),
        order(3, Side::Ask),
    ];
    let start = submit(g, cmds[0]).await;
    wait_until!(producer.state_machine.confirmed_watermark().await == start);
    producer.raft.trigger().snapshot().await.unwrap();
    wait_until!(
        metrics
            .borrow_watched()
            .purged
            .is_some_and(|id| id.index >= start)
    );
    let base = metrics.borrow_watched().purged;
    let cached = g.raft.get_snapshot().await.unwrap().unwrap();
    service.lock().offline = true;
    let trade = submit(g, cmds[1]).await;
    wait_until!(producer.state_machine.confirmed_watermark().await == trade);
    producer.raft.trigger().snapshot().await.unwrap();
    wait_until!(
        producer
            .raft
            .metrics()
            .borrow_watched()
            .snapshot
            .is_some_and(|id| id.index > trade)
    );
    wait_until!(service.lock().failed_requests > 0);
    let end = submit(g, cmds[2]).await;
    wait_until!(producer.state_machine.confirmed_watermark().await == end);
    let through = producer.state_machine.last_applied_index().await;
    producer.raft.trigger().snapshot().await.unwrap();
    wait_until!(
        producer
            .raft
            .metrics()
            .borrow_watched()
            .snapshot
            .is_some_and(|id| id.index == through)
    );
    assert_eq!(sink.snapshot_events(), expected(&cmds));
    assert_eq!(metrics.borrow_watched().purged, base);
    assert_eq!(service.lock().published, 1);
    assert_eq!(
        g.raft.get_snapshot().await.unwrap().unwrap().meta,
        cached.meta
    );
    {
        let mut s = service.lock();
        s.corrupt_downloads = true;
        s.offline = false;
    }
    wait_until!(service.lock().corrupted_reads > 0);
    assert_eq!(metrics.borrow_watched().purged, base);
    assert_eq!(
        g.raft.get_snapshot().await.unwrap().unwrap().meta,
        cached.meta
    );
    service.lock().corrupt_downloads = false;
    wait_until!(
        metrics
            .borrow_watched()
            .purged
            .is_some_and(|id| id.index == through - 1)
    );
    let published = producer.raft.get_snapshot().await.unwrap().unwrap();
    let adopted = g.raft.get_snapshot().await.unwrap().unwrap();
    assert_eq!(published.meta, adopted.meta);
    assert_eq!(published.snapshot, adopted.snapshot);
    assert_eq!(service.lock().published, 2);
    assert_eq!(voter.telemetry.snapshot_build_ns.snapshot().count, 0);
    assert_eq!(sink.duplicate_event_count(), 0);
    voter.shutdown().await;
    learner.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_s3_manifest_from_a_second_learner_cannot_replace_a_newer_recovery_point() {
    let router = InMemoryRouter::new(Telemetry::new());
    let dir = tempfile::tempdir().unwrap();
    let (endpoint, service) = s3::mock().await;
    let mut opts = wal(&dir, NodeRole::Voter);
    opts.s3_snapshots = Some(endpoint.client());
    let mut learner_opts = wal(&dir, NodeRole::SnapshotLearner);
    learner_opts.s3_snapshots = Some(endpoint.client());
    let sink = MemoryDownstream::new();
    let (voter, slow) = start_pair(&router, opts, learner_opts.clone(), sink.clone()).await;
    let g = voter.group(1).unwrap();
    let a = slow.group(1).unwrap();
    let mut fast = node(3, &router);
    let b = fast
        .add_contract_group(learner_opts, None, None)
        .await
        .unwrap();
    router.register(3, 1, b.raft.clone());
    g.raft
        .add_learner(3, BasicNode::new("n3"), true)
        .await
        .unwrap();
    let cmds = [
        order(1, Side::Ask),
        order(2, Side::Bid),
        order(3, Side::Ask),
    ];
    let first = submit(g, cmds[0]).await;
    wait_until!(a.state_machine.confirmed_watermark().await == first);
    a.raft.trigger().snapshot().await.unwrap();
    wait_until!(
        g.raft
            .metrics()
            .borrow_watched()
            .purged
            .is_some_and(|id| id.index >= first)
    );

    let release = Arc::new(tokio::sync::Notify::new());
    service.lock().delay_next_manifest = Some(release.clone());
    let second = submit(g, cmds[1]).await;
    wait_until!(a.state_machine.confirmed_watermark().await == second);
    a.raft.trigger().snapshot().await.unwrap();
    wait_until!(service.lock().delay_next_manifest.is_none());
    let last = submit(g, cmds[2]).await;
    wait_until!(b.state_machine.confirmed_watermark().await == last);
    b.raft.trigger().snapshot().await.unwrap();
    wait_until!(
        g.raft
            .metrics()
            .borrow_watched()
            .purged
            .is_some_and(|id| id.index >= last)
    );
    release.notify_one();
    wait_until!(service.lock().stale_manifests == 1);
    assert_eq!(service.lock().published, 2);
    let latest = b.raft.get_snapshot().await.unwrap().unwrap();
    let adopted = g.raft.get_snapshot().await.unwrap().unwrap();
    assert_eq!(adopted.meta, latest.meta);
    assert_eq!(adopted.snapshot, latest.snapshot);
    assert_eq!(sink.snapshot_events(), expected(&cmds));
    voter.shutdown().await;
    slow.shutdown().await;
    fast.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inconsistent_learner_snapshot_keeps_the_last_recovery_point_and_wal() {
    let router = InMemoryRouter::new(Telemetry::new());
    let dir = tempfile::tempdir().unwrap();
    let (endpoint, service) = s3::mock().await;
    let mut opts = wal(&dir, NodeRole::Voter);
    let mut learner_opts = wal(&dir, NodeRole::SnapshotLearner);
    opts.s3_snapshots = Some(endpoint.client());
    learner_opts.s3_snapshots = Some(endpoint.client());
    let sink = MemoryDownstream::new();
    let (voter, learner) =
        start_pair(&router, opts.clone(), learner_opts.clone(), sink.clone()).await;
    let g = voter.group(1).unwrap();
    let producer = learner.group(1).unwrap();
    let metrics = g.raft.metrics();
    let producer_metrics = producer.raft.metrics();
    let first = submit(g, order(1, Side::Ask)).await;
    wait_until!(producer.state_machine.confirmed_watermark().await == first);
    producer.raft.trigger().snapshot().await.unwrap();
    wait_until!(
        metrics
            .borrow_watched()
            .purged
            .is_some_and(|id| id.index >= first)
    );
    wait_until!(
        producer_metrics
            .borrow_watched()
            .purged
            .is_some_and(|id| id.index >= first)
    );
    let previous = metrics.borrow_watched().purged;
    let learner_previous = producer_metrics.borrow_watched().purged;
    let good = g.raft.get_snapshot().await.unwrap().unwrap();
    let file = dir.path().join("node-2-market-1/snapshot.bin");
    let bytes = std::fs::read(&file).unwrap();
    let control = good.meta.last_log_id.unwrap().index;
    assert!(control > first);
    g.raft
        .client_write(match_core::RaftPayload::AdvanceWatermark {
            confirmed_log_index: control,
        })
        .await
        .unwrap();
    wait_until!(producer.state_machine.confirmed_watermark().await == control);
    assert_eq!(producer.state_machine.book_applied_index().await, first);
    producer.raft.trigger().snapshot().await.unwrap();
    wait_until!(producer_metrics.borrow_watched().running_state.is_err());
    let reason = producer_metrics
        .borrow_watched()
        .running_state
        .clone()
        .unwrap_err();
    assert!(
        reason.to_string().contains("invalid recovery snapshot"),
        "{reason}"
    );
    assert_eq!(std::fs::read(&file).unwrap(), bytes);
    assert_eq!(producer_metrics.borrow_watched().purged, learner_previous);
    router.unregister_node(2);
    learner.shutdown().await;

    let second = submit(g, order(2, Side::Bid)).await;
    wait_until!(g.state_machine.confirmed_watermark().await == second);
    g.raft.trigger().snapshot().await.unwrap();
    g.raft.write_blank().await.unwrap();
    assert_eq!(service.lock().published, 1);
    assert_eq!(service.lock().bodies, 1);
    assert_eq!(metrics.borrow_watched().purged, previous);
    assert_eq!(
        g.raft.get_snapshot().await.unwrap().unwrap().meta,
        good.meta
    );
    assert_eq!(voter.telemetry.snapshot_build_ns.snapshot().count, 0);
    let hash = g.state_machine.state_hash().await;
    voter.shutdown().await;

    let router = InMemoryRouter::new(Telemetry::new());
    let mut restored = node(1, &router);
    restored
        .add_contract_group(opts, Some(sink.clone()), None)
        .await
        .unwrap();
    let g = restored.group(1).unwrap();
    wait_until_this_node_is_leader(&g.raft, WAIT).await.unwrap();
    assert_eq!(g.state_machine.state_hash().await, hash);
    assert_eq!(g.state_machine.confirmed_watermark().await, second);
    assert_eq!(restored.telemetry.commit_to_apply_ns.snapshot().count, 0);
    let mut replacement = node(2, &router);
    let producer = replacement
        .add_contract_group(learner_opts, None, None)
        .await
        .unwrap();
    router.register(2, 1, producer.raft.clone());
    wait_until!(producer.state_machine.confirmed_watermark().await == second);
    producer.raft.trigger().snapshot().await.unwrap();
    wait_until!(
        g.raft
            .metrics()
            .borrow_watched()
            .purged
            .is_some_and(|id| id.index >= second)
    );
    assert_eq!(service.lock().published, 2);
    assert_eq!(
        g.state_machine.state_hash().await,
        producer.state_machine.state_hash().await
    );
    assert_eq!(sink.duplicate_event_count(), 0);
    replacement.shutdown().await;
    restored.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unverified_s3_manifest_cannot_authorize_wal_purge() {
    let router = InMemoryRouter::new(Telemetry::new());
    let dir = tempfile::tempdir().unwrap();
    let (endpoint, service) = s3::mock().await;
    service.lock().omit_verification = true;
    let mut opts = wal(&dir, NodeRole::Voter);
    let mut learner_opts = wal(&dir, NodeRole::SnapshotLearner);
    opts.s3_snapshots = Some(endpoint.client());
    learner_opts.s3_snapshots = Some(endpoint.client());
    let (voter, learner) = start_pair(&router, opts, learner_opts, MemoryDownstream::new()).await;
    let g = voter.group(1).unwrap();
    let producer = learner.group(1).unwrap();
    let first = submit(g, order(1, Side::Ask)).await;
    wait_until!(producer.state_machine.confirmed_watermark().await == first);
    producer.raft.trigger().snapshot().await.unwrap();
    wait_until!(service.lock().unverified_reads >= 2);
    let metrics = g.raft.metrics();
    assert!(g.raft.get_snapshot().await.unwrap().is_none());
    assert!(metrics.borrow_watched().purged.is_none());
    service.lock().omit_verification = false;
    wait_until!(
        metrics
            .borrow_watched()
            .purged
            .is_some_and(|id| id.index >= first)
    );
    assert_eq!(service.lock().published, 1);
    assert_eq!(voter.telemetry.snapshot_build_ns.snapshot().count, 0);
    learner.shutdown().await;
    voter.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupted_local_snapshot_blocks_restart_after_log_purge() {
    let router = InMemoryRouter::new(Telemetry::new());
    let dir = tempfile::tempdir().unwrap();
    let opts = wal(&dir, NodeRole::Voter);
    let sink = MemoryDownstream::new();
    let (voter, learner) = start_pair(
        &router,
        opts.clone(),
        wal(&dir, NodeRole::SnapshotLearner),
        sink.clone(),
    )
    .await;
    let g = voter.group(1).unwrap();
    let producer = learner.group(1).unwrap();
    let end = submit(g, order(1, Side::Ask)).await;
    wait_until!(producer.state_machine.confirmed_watermark().await == end);
    producer.raft.trigger().snapshot().await.unwrap();
    wait_until!(
        g.raft
            .metrics()
            .borrow_watched()
            .purged
            .is_some_and(|id| id.index >= end)
    );
    voter.shutdown().await;
    learner.shutdown().await;
    let local = dir.path().join("node-1-market-1/snapshot.bin");
    let mut bytes = std::fs::read(&local).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(local, bytes).unwrap();

    let mut restarted = node(1, &InMemoryRouter::new(Telemetry::new()));
    let error = restarted
        .add_contract_group(opts, Some(sink.clone()), None)
        .await
        .err()
        .expect("corrupt snapshot accepted");
    assert!(
        error.to_string().contains("snapshot checksum mismatch"),
        "{error}"
    );
    assert!(restarted.group(1).is_none());
    assert_eq!(sink.duplicate_event_count(), 0);
}
