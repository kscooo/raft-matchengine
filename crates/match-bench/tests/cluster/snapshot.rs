use super::*;
use match_core::RejectReason;
use match_raft::{BatcherError, SnapshotSchedule};
use sha2::{Digest, Sha256};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learner_outage_freezes_compaction_but_not_matching_or_delivery() {
    let router = InMemoryRouter::new(Telemetry::new());
    let downstream = MemoryDownstream::new();
    let mut voter = node(1, &router);
    let mut opts = GroupOptions::default_for(1, NodeRole::Voter, StorageMode::Memory);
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
    options.snapshot_schedule = None;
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
    options.snapshot_schedule = Some(SnapshotSchedule {
        min_interval: Duration::ZERO,
        wal_bytes: 1,
        ..Default::default()
    });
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

    opts.relay_config.order_reject_bytes = 1;
    opts.relay_config.apply_stall_bytes = 1;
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wal_growth_time_and_emergency_schedule_only_dirty_learner_groups() {
    let long = Duration::from_secs(300);
    let short = Duration::from_millis(300);
    for policy in [
        SnapshotSchedule {
            min_interval: short,
            max_interval: long,
            wal_bytes: 1,
            emergency_wal_bytes: u64::MAX,
        },
        SnapshotSchedule {
            min_interval: long,
            max_interval: long,
            wal_bytes: 1,
            emergency_wal_bytes: 1,
        },
        SnapshotSchedule {
            min_interval: short,
            max_interval: short,
            wal_bytes: u64::MAX,
            emergency_wal_bytes: u64::MAX,
        },
    ] {
        let disk = tempfile::tempdir().unwrap();
        let router = InMemoryRouter::new(Telemetry::new());
        let mut producer = wal(&disk, NodeRole::SnapshotLearner);
        assert!(producer.snapshot_schedule.is_some());
        producer.snapshot_schedule = Some(policy);
        let (voter, learner) = start_pair(
            &router,
            wal(&disk, NodeRole::Voter),
            producer,
            MemoryDownstream::new(),
        )
        .await;
        let g = voter.group(1).unwrap();
        let metrics = g.raft.metrics();
        let first = submit(g, order(1, Side::Ask)).await;
        wait_until!(g.state_machine.confirmed_watermark().await == first);
        let tip = g.state_machine.last_applied_index().await;
        wait_until!(
            metrics
                .borrow_watched()
                .snapshot
                .is_some_and(|id| id.index >= tip)
        );
        wait_until!(metrics.borrow_watched().purged.is_some());
        let builds = || learner.telemetry.snapshot_build_ns.snapshot().count;
        let count = builds();
        assert!(count >= 1);
        sleep(if policy.max_interval == short {
            short * 2
        } else {
            Duration::from_millis(100)
        })
        .await;
        assert_eq!(builds(), count, "idle group rebuilt a snapshot");
        let next = submit(g, order(2, Side::Ask)).await;
        wait_until!(
            metrics
                .borrow_watched()
                .snapshot
                .is_some_and(|id| id.index >= next)
        );
        assert!(builds() > count);
        assert_eq!(voter.telemetry.snapshot_build_ns.snapshot().count, 0);
        voter.shutdown().await;
        learner.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restarting_learner_snapshots_replayed_wal_even_without_new_writes() {
    let dir = tempfile::tempdir().unwrap();
    let router = InMemoryRouter::new(Telemetry::new());
    let opts = wal(&dir, NodeRole::SnapshotLearner);
    let (voter, mut learner) = start_pair(
        &router,
        wal(&dir, NodeRole::Voter),
        opts.clone(),
        MemoryDownstream::new(),
    )
    .await;
    let g = voter.group(1).unwrap();
    let metrics = g.raft.metrics();
    for id in 1..=2 {
        let end = submit(g, order(id, Side::Ask)).await;
        let producer = learner.group(1).unwrap();
        wait_until!(producer.state_machine.confirmed_watermark().await == end);
        let tip = producer.state_machine.last_applied_index().await;
        assert!(
            producer
                .raft
                .metrics()
                .borrow_watched()
                .snapshot
                .is_none_or(|s| s.index < end)
        );
        router.unregister_node(2);
        learner.shutdown().await;

        learner = node(2, &router);
        let fresh = learner
            .add_contract_group(opts.clone(), None, None)
            .await
            .unwrap();
        assert_eq!(fresh.state_machine.last_applied_index().await, tip);
        wait_until!(
            metrics
                .borrow_watched()
                .snapshot
                .is_some_and(|s| s.index >= tip)
        );
        assert_eq!(
            fresh.state_machine.state_hash().await,
            g.state_machine.state_hash().await
        );
        router.register(2, 1, fresh.raft.clone());
        assert_eq!(learner.telemetry.snapshot_build_ns.snapshot().count, 1);
        g.raft.trigger().reset_backoff([2]).await.unwrap();
    }
    router.unregister_node(2);
    learner.shutdown().await;
    let mut clean = node(2, &router);
    clean.add_contract_group(opts, None, None).await.unwrap();
    sleep(Duration::from_millis(1200)).await;
    assert_eq!(clean.telemetry.snapshot_build_ns.snapshot().count, 0);
    clean.shutdown().await;
    voter.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_v3_snapshot_preserves_readers_of_the_previous_generation() {
    let disk = tempfile::tempdir().unwrap();
    let router = InMemoryRouter::new(Telemetry::new());
    let (endpoint, service) = s3::mock().await;
    let mut voter_opts = wal(&disk, NodeRole::Voter);
    voter_opts.s3_snapshots = Some(endpoint.client());
    let mut producer_opts = wal(&disk, NodeRole::SnapshotLearner);
    producer_opts.s3_snapshots = Some(endpoint.client());
    let (voter, learner) = start_pair(
        &router,
        voter_opts,
        producer_opts.clone(),
        MemoryDownstream::new(),
    )
    .await;
    let g = voter.group(1).unwrap();
    let producer = learner.group(1).unwrap();
    let first = submit(g, order(1, Side::Ask)).await;
    wait_until!(producer.state_machine.confirmed_watermark().await == first);
    producer.raft.trigger().snapshot().await.unwrap();
    let metrics = g.raft.metrics();
    wait_until!(metrics.borrow_watched().purged.is_some());
    let old = g.raft.get_snapshot().await.unwrap().unwrap();
    let bytes = old.snapshot.get_ref().to_vec();
    assert!(bytes.starts_with(b"MATCH-SM\x03"));
    router.unregister_node(2);
    learner.shutdown().await;

    let mut restarted = node(2, &router);
    let fresh = restarted
        .add_contract_group(producer_opts, None, None)
        .await
        .unwrap();
    assert_eq!(
        fresh.state_machine.state_hash().await,
        g.state_machine.state_hash().await
    );
    router.register(2, 1, fresh.raft.clone());
    g.raft.trigger().reset_backoff([2]).await.unwrap();
    let second = submit(g, order(2, Side::Bid)).await;
    wait_until!(fresh.state_machine.confirmed_watermark().await == second);
    fresh.raft.trigger().snapshot().await.unwrap();
    wait_until!(
        metrics
            .borrow_watched()
            .snapshot
            .is_some_and(|id| id.index >= second)
    );
    let new = g.raft.get_snapshot().await.unwrap().unwrap();
    assert!(new.snapshot.get_ref().starts_with(b"MATCH-SM\x03"));
    assert_eq!(old.snapshot.get_ref(), &bytes);
    assert_eq!(service.lock().published, 2);
    assert_eq!(
        fresh.state_machine.state_hash().await,
        g.state_machine.state_hash().await
    );
    voter.shutdown().await;
    restarted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wal_tail_restores_the_same_confirmed_book_on_restart() {
    use futures::StreamExt;

    struct Ack(AtomicBool);
    impl DownstreamSink for Ack {
        fn open(self: Arc<Self>, _: GroupId) -> anyhow::Result<Box<dyn DownstreamSession>> {
            Ok(Session::boxed(move |_| self.0.load(Ordering::Acquire)))
        }
    }

    let count = |key, default| std::env::var(key).map_or(default, |s| s.parse::<u64>().unwrap());
    let base = count("MATCH_E2E_REPLAY_BASE", 128);
    let tail = count("MATCH_E2E_REPLAY_ORDERS", 1024);
    assert!(tail > 0);
    let dir = tempfile::tempdir().unwrap();
    let router = InMemoryRouter::new(Telemetry::new());
    let ack = Arc::new(Ack(AtomicBool::new(true)));
    let mut nodes = Vec::new();
    for id in 1..=4 {
        let mut n = node(id, &router);
        let role = if id == 4 {
            NodeRole::SnapshotLearner
        } else {
            NodeRole::Voter
        };
        let mut opts = wal(&dir, role);
        opts.snapshot_schedule = None;
        opts.relay_config.watermark_batch_interval = 16;
        let g = n
            .add_contract_group(opts, Some(ack.clone()), None)
            .await
            .unwrap();
        g.raft.runtime_config().elect(id == 1);
        router.register(id, 1, g.raft.clone());
        nodes.push(n);
    }
    let voters = (1..=3)
        .map(|id| (id, BasicNode::new(format!("n{id}"))))
        .collect();
    nodes[0]
        .bootstrap_group(1, voters, BTreeMap::from([(4, BasicNode::new("n4"))]))
        .await
        .unwrap();
    let leader = nodes[0].group(1).unwrap();
    let learner = nodes[3].group(1).unwrap();
    let submit_orders = async |start: u64, len: u64| {
        futures::stream::iter(start..start + len)
            .map(|i| {
                leader.submit(limit(
                    (1 << 56) + i,
                    Side::Ask,
                    100 + (i % 1000) as i64,
                    1,
                    TimeInForce::Gtc,
                ))
            })
            .buffer_unordered(4096)
            .for_each(|r| async move {
                assert!(r.unwrap().rejection.is_none());
            })
            .await;
        for n in &nodes {
            let sm = &n.group(1).unwrap().state_machine;
            wait_until!(
                sm.pending_len().await == 0 && sm.active_orders().await == (start + len) as usize
            );
        }
    };
    if base > 0 {
        submit_orders(0, base).await;
        let tip = learner.state_machine.last_applied_index().await;
        learner.raft.trigger().snapshot().await.unwrap();
        for n in &nodes {
            let metrics = n.group(1).unwrap().raft.metrics();
            wait_until!(
                metrics
                    .borrow_watched()
                    .snapshot
                    .is_some_and(|s| s.index >= tip)
            );
        }
    }
    let start = leader.state_machine.last_applied_index().await;
    let bytes = leader.wal_flush_summary().await.unwrap().write_bytes;
    submit_orders(base, tail).await;
    let logs = leader.state_machine.last_applied_index().await - start;
    let bytes = leader.wal_flush_summary().await.unwrap().write_bytes - bytes;
    let confirmed = leader.state_machine.confirmed_watermark().await;
    let hash = leader.state_machine.state_hash().await;

    ack.0.store(false, Ordering::Release);
    let speculative = submit(leader, order((1 << 56) + base + tail, Side::Ask)).await;
    assert_eq!(leader.state_machine.book_applied_index().await, speculative);
    let live = leader.state_machine.state_hash().await;
    let next = &nodes[1].group(1).unwrap().raft;
    next.runtime_config().elect(true);
    leader.raft.trigger().transfer_leader(2).await.unwrap();
    wait_until_this_node_is_leader(next, WAIT).await.unwrap();
    wait_until!(leader.state_machine.last_applied_index().await > speculative);
    assert_eq!(leader.state_machine.confirmed_watermark().await, confirmed);
    assert_eq!(leader.state_machine.book_applied_index().await, speculative);
    assert_eq!(leader.state_machine.pending_len().await, 1);
    assert_eq!(leader.state_machine.state_hash().await, live);

    let now = std::time::Instant::now();
    next.trigger().transfer_leader(1).await.unwrap();
    let resumed = timeout(WAIT, async {
        loop {
            match leader
                .submit(order((1 << 56) + base + tail + 1, Side::Ask))
                .await
            {
                Ok(r) => break r,
                Err(BatcherError::Raft(_)) => sleep(Duration::from_millis(1)).await,
                Err(e) => panic!("{e}"),
            }
        }
    })
    .await
    .unwrap();
    let resume = now.elapsed();
    assert_eq!(resumed.rejection, None);
    assert_eq!(leader.state_machine.confirmed_watermark().await, confirmed);
    assert_eq!(leader.state_machine.pending_len().await, 2);
    for n in nodes {
        n.shutdown().await;
    }
    let mut restarted = node(1, &InMemoryRouter::new(Telemetry::new()));
    let now = std::time::Instant::now();
    let restored = restarted
        .add_contract_group(wal(&dir, NodeRole::Voter), Some(ack), None)
        .await
        .unwrap();
    let elapsed = now.elapsed();
    assert_eq!(restored.state_machine.book_applied_index().await, confirmed);
    assert_eq!(restored.state_machine.pending_len().await, 2);
    assert_eq!(restored.state_machine.state_hash().await, hash);
    eprintln!(
        "base={base} tail={tail} logs={logs} wal_bytes={bytes} resume_ms={:.1} reopen_ms={:.1}",
        resume.as_secs_f64() * 1e3,
        elapsed.as_secs_f64() * 1e3
    );
    restarted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_drains_wal_readers_before_immediate_restart() {
    let dir = tempfile::tempdir().unwrap();
    let router = InMemoryRouter::new(Telemetry::new());
    let opts = wal(&dir, NodeRole::Voter);
    let mut voter = node(1, &router);
    let group = voter
        .add_contract_group(opts.clone(), Some(MemoryDownstream::new()), None)
        .await
        .unwrap();
    let view = group.state_machine.clone();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, proceed) = tokio::sync::oneshot::channel();
    group
        .raft
        .external_state_machine_request(move |_| {
            Box::pin(async move {
                let _ = entered.send(());
                let _ = proceed.await;
            })
        })
        .await
        .unwrap();
    timeout(WAIT, ready).await.unwrap().unwrap();

    let mut shutdown = tokio::spawn(voter.shutdown());
    let early = timeout(Duration::from_millis(100), &mut shutdown).await;
    let _ = release.send(());
    assert!(
        early.is_err(),
        "shutdown returned while a WAL reader was active"
    );
    timeout(WAIT, shutdown).await.unwrap().unwrap();
    let mut restarted = node(1, &router);
    restarted
        .add_contract_group(opts, Some(MemoryDownstream::new()), None)
        .await
        .unwrap();
    assert_eq!(
        view.state_hash().await,
        restarted.group(1).unwrap().state_machine.state_hash().await
    );
    restarted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_from_an_older_membership_is_downloaded_only_once() {
    let (endpoint, service) = s3::mock().await;
    let disk = tempfile::tempdir().unwrap();
    let router = InMemoryRouter::new(Telemetry::new());
    let options = |role| {
        let mut opts = wal(&disk, role);
        opts.s3_snapshots = Some(endpoint.client());
        opts.snapshot_schedule = None;
        opts
    };
    let (voter, learner) = start_pair(
        &router,
        options(NodeRole::Voter),
        options(NodeRole::SnapshotLearner),
        MemoryDownstream::new(),
    )
    .await;
    let g = voter.group(1).unwrap();
    let producer = learner.group(1).unwrap();
    let metrics = g.raft.metrics();
    let first = submit(g, order(1, Side::Ask)).await;
    wait_until!(producer.state_machine.confirmed_watermark().await == first);

    service.lock().corrupt_downloads = true;
    producer.raft.trigger().snapshot().await.unwrap();
    wait_until!(service.lock().corrupted_reads >= 1);
    g.raft
        .add_learner(3, BasicNode::new("n3"), false)
        .await
        .unwrap();
    {
        let mut s = service.lock();
        s.corrupt_downloads = false;
        s.body_reads = 0;
    }
    wait_until!(service.lock().body_reads == 1);
    let polls = service.lock().manifest_reads;
    wait_until!(service.lock().manifest_reads >= polls + 10);
    assert_eq!(service.lock().body_reads, 1);
    assert_eq!(service.lock().published, 1);
    assert!(metrics.borrow_watched().snapshot.is_none());

    let next = submit(g, order(2, Side::Ask)).await;
    wait_until!(producer.state_machine.confirmed_watermark().await == next);
    let tip = producer.state_machine.last_applied_index().await;
    producer.raft.trigger().snapshot().await.unwrap();
    wait_until!(
        metrics
            .borrow_watched()
            .snapshot
            .is_some_and(|id| id.index >= tip)
    );
    assert_eq!(service.lock().published, 2);
    assert_eq!(service.lock().body_reads, 2);
    voter.shutdown().await;
    learner.shutdown().await;
}

type Damage = fn(&mut Vec<u8>, usize);

fn republish_damaged(service: &mut s3::Service, damage: Damage) {
    let latest = "/matching-e2e/test-cluster/market-1/latest.json";
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&service.objects[latest].1).unwrap();
    let key = manifest["key"].as_str().unwrap().to_owned();
    let mut body = service.objects[&format!("/matching-e2e/{key}")].1.to_vec();
    let start = body.windows(9).position(|w| w == b"MATCH-SM\x03").unwrap();
    damage(&mut body, start);
    let hash = format!("{:x}", Sha256::digest(&body));
    let key = key.replace(manifest["sha256"].as_str().unwrap(), &hash);
    manifest["size"] = body.len().into();
    manifest["sha256"] = hash.into();
    manifest["key"] = key.as_str().into();
    service.objects.insert(
        format!("/matching-e2e/{key}"),
        ("\"damaged\"".into(), body.into()),
    );
    service.objects.get_mut(latest).unwrap().1 = serde_json::to_vec(&manifest).unwrap().into();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_refuses_malformed_bodies_even_when_the_published_checksum_matches() {
    use futures::StreamExt;
    use rand::{RngCore, SeedableRng, rngs::StdRng};

    const ORDERS: u64 = 20_000;
    const MINUTE: u64 = 60_000_000_000;
    let dir = tempfile::tempdir().unwrap();
    let remote = tempfile::tempdir().unwrap();
    let (endpoint, service) = s3::mock().await;
    let sink = MemoryDownstream::new();
    let router = InMemoryRouter::new(Telemetry::new());
    let mut opts = wal(&dir, NodeRole::Voter);
    opts.s3_snapshots = Some(endpoint.client());
    let mut producer_opts = wal(&remote, NodeRole::SnapshotLearner);
    producer_opts.s3_snapshots = Some(endpoint.client());
    producer_opts.snapshot_schedule = None;
    let (voter, learner) = start_pair(&router, opts.clone(), producer_opts, sink.clone()).await;
    let g = voter.group(1).unwrap();
    let producer = learner.group(1).unwrap();
    let mut ids = StdRng::seed_from_u64(7);
    let place = |order_id, i: u64, minute| MatchCommand::PlaceLimit {
        order_id,
        user_id: i + 1,
        side: Side::Ask,
        price: 100 + (i % 100) as i64,
        qty: 2,
        tif: if i.is_multiple_of(2) {
            TimeInForce::PostOnly
        } else {
            TimeInForce::Gtc
        },
        timestamp_ns: minute * MINUTE,
    };
    futures::stream::iter(0..ORDERS)
        .map(|i| g.submit(place(ids.next_u64(), i, 1 + i % 3)))
        .buffer_unordered(4096)
        .for_each(|r| async move { assert!(r.unwrap().rejection.is_none()) })
        .await;
    let taker = limit(1, Side::Bid, 100, 1, TimeInForce::Ioc);
    let end = submit(g, by_user(ORDERS + 1, taker)).await;
    wait_until!(producer.state_machine.confirmed_watermark().await == end);
    producer.raft.trigger().snapshot().await.unwrap();
    wait_until!(
        g.raft
            .metrics()
            .borrow_watched()
            .purged
            .is_some_and(|id| id.index >= end)
    );
    let size = g.raft.get_snapshot().await.unwrap().unwrap();
    assert!(size.snapshot.get_ref().len() > 256 * 1024);
    drop(size);
    router.unregister_node(2);
    learner.shutdown().await;

    let late = place(ids.next_u64(), ORDERS + 1, 1);
    let last = submit(g, late).await;
    wait_until!(g.state_machine.confirmed_watermark().await == last);
    g.raft.write_blank().await.unwrap();
    let hash = g.state_machine.state_hash().await;
    voter.shutdown().await;
    let events = sink.snapshot_events().len();
    let local = dir.path().join("node-1-market-1/snapshot.bin");
    let original = std::fs::read(&local).unwrap();
    std::fs::remove_file(&local).unwrap();

    let published = service.lock().objects.clone();
    let cases: [(&str, Damage); 7] = [
        ("unsupported snapshot format", |b, at| b[at + 8] += 1),
        ("unsupported snapshot format", |b, at| {
            b.drain(at..at + 9);
        }),
        ("wrong snapshot group", |b, at| b[at + 9] ^= 1),
        ("wrong snapshot group", |b, at| b[at + 13] ^= 1),
        ("incomplete frame", |b, _| {
            b.pop();
        }),
        ("checksum", |b, _| *b.last_mut().unwrap() ^= 1),
        ("trailing V3 snapshot bytes", |b, _| {
            b.extend([0x28, 0xb5, 0x2f, 0xfd, 0x20, 0, 1, 0, 0])
        }),
    ];
    for (reason, damage) in cases {
        {
            let mut s = service.lock();
            s.objects = published.clone();
            republish_damaged(&mut s, damage);
        }
        let mut restarted = node(1, &router);
        let error = restarted
            .add_contract_group(opts.clone(), Some(sink.clone()), None)
            .await
            .err()
            .expect(reason);
        assert!(format!("{error:#}").contains(reason), "{error:#}");
        assert!(restarted.group(1).is_none());
        assert!(!local.exists());
        restarted.shutdown().await;
    }
    assert_eq!(sink.snapshot_events().len(), events);

    service.lock().objects = published;
    let mut restarted = node(1, &router);
    let g = restarted
        .add_contract_group(opts, Some(sink.clone()), None)
        .await
        .unwrap();
    wait_until_this_node_is_leader(&g.raft, WAIT).await.unwrap();
    wait_until!(g.state_machine.confirmed_watermark().await == last);
    assert_eq!(std::fs::read(&local).unwrap(), original);
    assert_eq!(g.state_machine.state_hash().await, hash);
    let retry = timeout(WAIT, g.submit(late)).await.unwrap().unwrap();
    assert_eq!(retry.rejection, Some(RejectReason::DuplicateOrderId));
    assert_eq!(sink.duplicate_event_count(), 0);
    restarted.shutdown().await;
}

#[tokio::test]
async fn invalid_snapshot_schedules_stop_a_learner_before_it_touches_disk() {
    let dir = tempfile::tempdir().unwrap();
    let mut n = node(1, &InMemoryRouter::new(Telemetry::new()));
    let mut opts = wal(&dir, NodeRole::SnapshotLearner);
    let valid = SnapshotSchedule::default();
    for policy in [
        SnapshotSchedule {
            min_interval: Duration::ZERO,
            max_interval: Duration::ZERO,
            ..valid
        },
        SnapshotSchedule {
            min_interval: valid.max_interval * 2,
            ..valid
        },
        SnapshotSchedule {
            wal_bytes: 0,
            ..valid
        },
        SnapshotSchedule {
            emergency_wal_bytes: valid.wal_bytes - 1,
            ..valid
        },
    ] {
        opts.snapshot_schedule = Some(policy);
        let error = n
            .add_contract_group(opts.clone(), None, None)
            .await
            .err()
            .expect("invalid schedule accepted");
        assert!(error.to_string().contains("invalid snapshot schedule"));
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
    opts.snapshot_schedule = Some(valid);
    n.add_contract_group(opts, None, None).await.unwrap();
    n.shutdown().await;
}
