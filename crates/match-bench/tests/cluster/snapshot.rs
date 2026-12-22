use rand::{RngCore, SeedableRng, rngs::StdRng};
use sha2::{Digest, Sha256};

use super::*;

const PIECES: [Side; 5] = [Ask, Bid, Ask, Bid, Bid];

fn commands(count: usize) -> Vec<MatchCommand> {
    let numbered = (1..).zip(&PIECES[..count]);
    numbered.map(|(id, &side)| order(id, side)).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learner_outage_freezes_compaction_but_not_matching_or_delivery() {
    let mq = MemoryDownstream::new();
    let opts = |role| {
        let mut opts = memory(role);
        opts.max_in_snapshot_log_to_keep = 1;
        opts.relay_config.watermark_batch_interval = 1;
        opts
    };
    let (router, [voter]) = start([Voter], opts, |_| mq.clone()).await;
    let g = group(&voter);
    let side = |id| if id > 3 && id % 2 == 0 { Bid } else { Ask };
    let cmds: Vec<_> = (1..=14).map(|id| order(id, side(id))).collect();
    let deliver = async |cmds: &[MatchCommand]| {
        for &cmd in cmds {
            let index = g.send(cmd).await;
            g.confirm(index).await;
        }
        g.trigger_snapshot().await;
        g.raft.write_blank().await.unwrap();
    };
    deliver(&cmds[..3]).await;
    assert!(g.stored().await.is_none() && g.purged().is_none());

    let disk = tempdir().unwrap();
    let mut opts = wal(&disk, SnapshotLearner);
    opts.snapshot_schedule = None;
    let learner = join(2, &router, opts.clone(), mq.clone()).await;
    let producer = group(&learner);
    g.admit(&learner).await;
    let base = g.applied().await;
    wait_until!(producer.applied().await == base);
    producer.trigger_snapshot().await;
    wait_until!(g.snapshot_index() == Some(base) && g.purged() == Some(base - 1));
    let snapshot = g.stored().await;
    assert_eq!(snapshot, producer.stored().await);
    assert!(builds(&learner) > 0);
    leave(learner).await;

    deliver(&cmds[3..]).await;
    assert_eq!(g.stored().await, snapshot);
    assert_eq!(g.purged(), Some(base - 1));
    assert_eq!(mq.snapshot_events(), expected(&cmds));

    opts.snapshot_schedule = Some(SnapshotSchedule {
        min_interval: Duration::ZERO,
        wal_bytes: 1,
        ..Default::default()
    });
    let learner = join(2, &router, opts, mq.clone()).await;
    let fresh = group(&learner);
    g.reconnect(2).await;
    wait_until!(fresh.hash().await == g.hash().await);
    wait_until!(builds(&learner) > 0 && g.purged() > Some(base));
    assert_eq!(builds(&voter), 0);
    let executed = voter.telemetry.snapshot().commands_executed;
    assert_eq!(executed, cmds.len() as u64);
    finish([voter, learner], &mq).await;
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
    let dir = tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let sink = Sink::new(mq.clone());
    let opts = |role| wal_s3(&dir, role, &endpoint);
    let (router, [voter, learner]) = start(PAIR, opts, |_| sink.clone()).await;
    let (g, producer) = (group(&voter), group(&learner));
    let cmds = commands(5);
    let first = g.send(cmds[0]).await;
    g.confirm(first).await;
    sink.block(true);
    let trade = g.send(cmds[1]).await;
    wait_until!(producer.applied().await == trade);
    producer.trigger_snapshot().await;
    wait_until!(g.purged() >= Some(first));
    assert_eq!(g.snapshot_index(), Some(trade));
    assert_eq!(g.stored().await, producer.stored().await);
    leave(learner).await;
    if let Some(service) = &service {
        service.lock().offline = true;
    }
    let mut last = trade;
    for &cmd in &cmds[2..] {
        last = g.send(cmd).await;
    }
    g.raft.write_blank().await.unwrap();
    let hash = g.hash().await;
    assert_eq!(mq.snapshot_events(), expected(&cmds[..1]));
    voter.shutdown().await;
    let file = dir.path().join("node-1-market-1/snapshot.bin");
    let original = std::fs::read(&file).unwrap();
    if service.is_none() {
        std::fs::remove_file(&file).unwrap();
    }

    let mut opts = opts(Voter);
    opts.relay_config.order_reject_bytes = 1;
    opts.relay_config.apply_stall_bytes = 1;
    let sink = Sink::new(mq.clone());
    let reopened = timeout(WAIT, open(1, &router, opts, sink.clone())).await;
    let voter = reopened.unwrap();
    let g = group(&voter);
    g.leads().await;
    assert_eq!(std::fs::read(file).unwrap(), original);
    g.confirm(last).await;
    assert_eq!(sink.attempts.lock()[0], trade);
    assert_eq!(mq.snapshot_events(), expected(&cmds));
    assert_eq!((g.hash().await, g.pending().await), (hash, 0));
    finish([voter], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restarted_learner_publishes_its_last_durable_snapshot_without_new_orders() {
    let dir = tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let (endpoint, service) = s3::mock().await;
    service.lock().block_manifest = true;
    let opts = |role| wal_s3(&dir, role, &endpoint);
    let (router, [voter, learner]) = start(PAIR, opts, |_| mq.clone()).await;
    let (g, producer) = (group(&voter), group(&learner));
    let end = g.send(order(1, Ask)).await;
    producer.confirm(end).await;
    producer.trigger_snapshot().await;
    wait_until!(producer.snapshot_index().is_some());
    let original = producer.stored().await;
    wait_until!(service.lock().failed_manifests > 0);
    let uploads = || {
        let s = service.lock();
        (s.bodies, s.published)
    };
    assert_eq!(uploads(), (1, 0));
    leave(learner).await;
    assert!(g.stored().await.is_none() && g.purged().is_none());

    service.lock().block_manifest = false;
    let learner = join(2, &router, opts(SnapshotLearner), mq.clone()).await;
    wait_until!(g.purged().is_some());
    assert_eq!(uploads(), (1, 1));
    assert_eq!(g.stored().await, original);
    assert_eq!((builds(&learner), builds(&voter)), (0, 0));
    assert_eq!(mq.snapshot_events(), expected(&[order(1, Ask)]));
    finish([voter, learner], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3_outage_and_corrupted_downloads_do_not_move_the_voter_purge_point() {
    let dir = tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let (endpoint, service) = s3::mock().await;
    let opts = |role| wal_s3(&dir, role, &endpoint);
    let (_, nodes) = start(PAIR, opts, |_| mq.clone()).await;
    let [g, producer] = groups(&nodes);
    let cmds = commands(3);
    let first = g.send(cmds[0]).await;
    producer.publish_to(g, first).await;
    let (base, cached) = (g.purged(), g.stored().await);
    service.lock().offline = true;
    let mut through = 0;
    for &cmd in &cmds[1..] {
        let index = g.send(cmd).await;
        producer.confirm(index).await;
        through = producer.applied().await;
        producer.trigger_snapshot().await;
        wait_until!(producer.snapshot_index() >= Some(through));
        wait_until!(service.lock().failed_requests > 0);
    }
    assert_eq!(mq.snapshot_events(), expected(&cmds));
    assert_eq!(service.lock().published, 1);
    assert_eq!((g.purged(), g.stored().await), (base, cached.clone()));
    service.lock().corrupt_downloads = true;
    service.lock().offline = false;
    wait_until!(service.lock().corrupted_reads > 0);
    assert_eq!((g.purged(), g.stored().await), (base, cached));
    service.lock().corrupt_downloads = false;
    wait_until!(g.purged() == Some(through - 1));
    assert_eq!(g.stored().await, producer.stored().await);
    assert_eq!(service.lock().published, 2);
    assert_eq!(builds(&nodes[0]), 0);
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_s3_manifest_from_a_second_learner_cannot_replace_a_newer_recovery_point() {
    let dir = tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let (endpoint, service) = s3::mock().await;
    let opts = |role| wal_s3(&dir, role, &endpoint);
    let roles = [Voter, SnapshotLearner, SnapshotLearner];
    let (_, nodes) = start(roles, opts, |_| mq.clone()).await;
    let [g, slow, fast] = groups(&nodes);
    let cmds = commands(3);
    let first = g.send(cmds[0]).await;
    slow.publish_to(g, first).await;

    let release = Arc::new(tokio::sync::Notify::new());
    service.lock().delay_next_manifest = Some(release.clone());
    let second = g.send(cmds[1]).await;
    slow.confirm(second).await;
    slow.trigger_snapshot().await;
    wait_until!(service.lock().delay_next_manifest.is_none());
    let last = g.send(cmds[2]).await;
    fast.publish_to(g, last).await;
    release.notify_one();
    wait_until!(service.lock().stale_manifests == 1);
    assert_eq!(service.lock().published, 2);
    assert_eq!(g.stored().await, fast.stored().await);
    assert_eq!(mq.snapshot_events(), expected(&cmds));
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inconsistent_learner_snapshot_keeps_the_last_recovery_point_and_wal() {
    let dir = tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let (endpoint, service) = s3::mock().await;
    let opts = |role| wal_s3(&dir, role, &endpoint);
    let (_, [voter, learner]) = start(PAIR, opts, |_| mq.clone()).await;
    let (g, producer) = (group(&voter), group(&learner));
    let first = g.send(order(1, Ask)).await;
    producer.publish_to(g, first).await;
    wait_until!(producer.purged() >= Some(first));
    let (purged, learner_purged) = (g.purged(), producer.purged());
    let good = g.stored().await;
    let file = dir.path().join("node-2-market-1/snapshot.bin");
    let bytes = std::fs::read(&file).unwrap();
    let control = g.snapshot_index().unwrap();
    assert!(control > first);
    let ahead = RaftPayload::AdvanceWatermark {
        confirmed_log_index: control,
    };
    g.raft.client_write(ahead).await.unwrap();
    producer.confirm(control).await;
    assert_eq!(producer.booked().await, first);
    producer.trigger_snapshot().await;
    let metrics = producer.raft.metrics();
    wait_until!(metrics.borrow_watched().running_state.is_err());
    let state = metrics.borrow_watched().running_state.clone();
    let reason = state.unwrap_err().to_string();
    assert!(reason.contains("invalid recovery snapshot"), "{reason}");
    assert_eq!(std::fs::read(&file).unwrap(), bytes);
    assert_eq!(producer.purged(), learner_purged);
    leave(learner).await;

    let second = g.send(order(2, Bid)).await;
    g.confirm(second).await;
    g.trigger_snapshot().await;
    g.raft.write_blank().await.unwrap();
    assert_eq!(service.lock().published, 1);
    assert_eq!(service.lock().bodies, 1);
    assert_eq!((g.purged(), g.stored().await), (purged, good));
    assert_eq!(builds(&voter), 0);
    let hash = g.hash().await;
    voter.shutdown().await;

    let router = InMemoryRouter::default();
    let voter = join(1, &router, opts(Voter), mq.clone()).await;
    let g = group(&voter);
    g.leads().await;
    assert_eq!((g.hash().await, g.watermark().await), (hash, second));
    assert_eq!(voter.telemetry.commit_to_apply_ns.snapshot().count, 0);
    let learner = join(2, &router, opts(SnapshotLearner), mq.clone()).await;
    let producer = group(&learner);
    producer.publish_to(g, second).await;
    assert_eq!(service.lock().published, 2);
    assert_eq!(g.hash().await, producer.hash().await);
    finish([learner, voter], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unverified_s3_manifest_cannot_authorize_wal_purge() {
    let dir = tempdir().unwrap();
    let (endpoint, service) = s3::mock().await;
    service.lock().omit_verification = true;
    let opts = |role| wal_s3(&dir, role, &endpoint);
    let (_, nodes) = start(PAIR, opts, |_| MemoryDownstream::new()).await;
    let [g, producer] = groups(&nodes);
    let first = g.send(order(1, Ask)).await;
    producer.confirm(first).await;
    producer.trigger_snapshot().await;
    wait_until!(service.lock().unverified_reads >= 2);
    assert!(g.stored().await.is_none() && g.purged().is_none());
    service.lock().omit_verification = false;
    wait_until!(g.purged() >= Some(first));
    assert_eq!((service.lock().published, builds(&nodes[0])), (1, 0));
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupted_local_snapshot_blocks_restart_after_log_purge() {
    let dir = tempdir().unwrap();
    let opts = |role| wal(&dir, role);
    let (_, nodes) = start(PAIR, opts, |_| MemoryDownstream::new()).await;
    let [g, producer] = groups(&nodes);
    let end = g.send(order(1, Ask)).await;
    producer.publish_to(g, end).await;
    stop(nodes).await;
    let local = dir.path().join("node-1-market-1/snapshot.bin");
    let mut bytes = std::fs::read(&local).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(local, bytes).unwrap();
    let mut voter = node(1, &InMemoryRouter::default());
    let error = refused(&mut voter, opts(Voter)).await;
    assert!(error.contains("snapshot checksum mismatch"), "{error}");
    assert!(voter.group(1).is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wal_growth_time_and_emergency_schedule_only_dirty_learner_groups() {
    let (short, long) = (Duration::from_millis(300), Duration::from_secs(300));
    for (min_interval, max_interval, wal_bytes, emergency_wal_bytes) in [
        (short, long, 1, u64::MAX),
        (long, long, 1, 1),
        (short, short, u64::MAX, u64::MAX),
    ] {
        let disk = tempdir().unwrap();
        let opts = |role| {
            let mut opts = wal(&disk, role);
            opts.snapshot_schedule = Some(SnapshotSchedule {
                min_interval,
                max_interval,
                wal_bytes,
                emergency_wal_bytes,
            });
            opts
        };
        let (_, nodes) = start(PAIR, opts, |_| MemoryDownstream::new()).await;
        let [g, _] = groups(&nodes);
        let first = g.send(order(1, Ask)).await;
        g.confirm(first).await;
        let tip = g.applied().await;
        wait_until!(g.snapshot_index() >= Some(tip) && g.purged().is_some());
        let count = builds(&nodes[1]);
        assert!(count >= 1);
        let idle = if max_interval == short {
            short * 2
        } else {
            short / 3
        };
        sleep(idle).await;
        assert_eq!(builds(&nodes[1]), count, "idle group rebuilt a snapshot");
        let next = g.send(order(2, Ask)).await;
        wait_until!(g.snapshot_index() >= Some(next));
        assert!(builds(&nodes[1]) > count);
        assert_eq!(builds(&nodes[0]), 0);
        stop(nodes).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restarting_learner_snapshots_replayed_wal_even_without_new_writes() {
    let dir = tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let opts = |role| wal(&dir, role);
    let (router, [voter, mut learner]) = start(PAIR, opts, |_| mq.clone()).await;
    let g = group(&voter);
    for id in 1..=2 {
        let end = g.send(order(id, Ask)).await;
        let producer = group(&learner);
        producer.confirm(end).await;
        let tip = producer.applied().await;
        assert!(producer.snapshot_index() < Some(end));
        leave(learner).await;

        learner = open(2, &router, opts(SnapshotLearner), mq.clone()).await;
        let fresh = group(&learner);
        assert_eq!(fresh.applied().await, tip);
        wait_until!(g.snapshot_index() >= Some(tip));
        assert_eq!(fresh.hash().await, g.hash().await);
        assert_eq!(builds(&learner), 1);
        register(&learner);
        g.reconnect(2).await;
    }
    leave(learner).await;
    let learner = open(2, &router, opts(SnapshotLearner), mq.clone()).await;
    sleep(Duration::from_millis(1200)).await;
    assert_eq!(builds(&learner), 0);
    finish([learner, voter], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_v3_snapshot_preserves_readers_of_the_previous_generation() {
    let dir = tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let (endpoint, service) = s3::mock().await;
    let opts = |role| wal_s3(&dir, role, &endpoint);
    let (router, [voter, learner]) = start(PAIR, opts, |_| mq.clone()).await;
    let g = group(&voter);
    let first = g.send(order(1, Ask)).await;
    group(&learner).publish_to(g, first).await;
    let old = g.stored().await.unwrap().1;
    let bytes = old.get_ref().to_vec();
    assert!(bytes.starts_with(b"MATCH-SM\x03"));
    leave(learner).await;

    let learner = join(2, &router, opts(SnapshotLearner), mq.clone()).await;
    let fresh = group(&learner);
    assert_eq!(fresh.hash().await, g.hash().await);
    g.reconnect(2).await;
    let second = g.send(order(2, Bid)).await;
    fresh.confirm(second).await;
    fresh.trigger_snapshot().await;
    wait_until!(g.snapshot_index() >= Some(second));
    let new = g.stored().await.unwrap().1;
    assert!(new.get_ref().starts_with(b"MATCH-SM\x03"));
    assert_eq!(old.get_ref(), &bytes);
    assert_eq!(service.lock().published, 2);
    assert_eq!(fresh.hash().await, g.hash().await);
    finish([voter, learner], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wal_tail_restores_the_same_confirmed_book_on_restart() {
    use futures::StreamExt;

    struct Ack(AtomicBool);
    impl DownstreamSink for Ack {
        fn open(self: Arc<Self>, _: u32) -> Result<Box<dyn DownstreamSession>> {
            Session::boxed(move |_| self.0.load(SeqCst))
        }
    }

    let count = |key, default| std::env::var(key).map_or(default, |s| s.parse::<u64>().unwrap());
    let base = count("MATCH_E2E_REPLAY_BASE", 128);
    let tail = count("MATCH_E2E_REPLAY_ORDERS", 1024);
    assert!(tail > 0);
    let dir = tempdir().unwrap();
    let ack = Arc::new(Ack(AtomicBool::new(true)));
    let opts = |role| {
        let mut opts = wal(&dir, role);
        opts.snapshot_schedule = None;
        opts.relay_config.watermark_batch_interval = 16;
        opts
    };
    let (_, nodes) = start(CLUSTER, opts, |_| ack.clone()).await;
    let [leader, next, third, learner] = groups(&nodes);
    next.elect(false);
    third.elect(false);
    leader.leads().await;
    let ask = |i: u64| gtc((1 << 56) + i, Ask, 100 + (i % 1000) as i64, 1);
    let submit = async |orders: std::ops::Range<u64>| {
        let total = orders.end as usize;
        futures::stream::iter(orders)
            .map(|i| leader.submit(ask(i)))
            .buffer_unordered(4096)
            .for_each(|r| async move { assert!(r.unwrap().rejection.is_none()) })
            .await;
        for g in groups(&nodes) {
            wait_until!(g.pending().await == 0 && g.active().await == total);
        }
    };
    if base > 0 {
        submit(0..base).await;
        let tip = learner.applied().await;
        learner.trigger_snapshot().await;
        for g in groups(&nodes) {
            wait_until!(g.snapshot_index() >= Some(tip));
        }
    }
    let written = async || leader.wal_flush_summary().await.unwrap().write_bytes;
    let (start, bytes) = (leader.applied().await, written().await);
    submit(base..base + tail).await;
    let logs = leader.applied().await - start;
    let bytes = written().await - bytes;
    let confirmed = leader.watermark().await;
    let hash = leader.hash().await;

    ack.0.store(false, SeqCst);
    let speculative = leader.send(ask(base + tail)).await;
    let live = leader.hash().await;
    next.elect(true);
    leader.raft.trigger().transfer_leader(2).await.unwrap();
    next.leads().await;
    wait_until!(leader.applied().await > speculative);
    assert_eq!(leader.watermark().await, confirmed);
    assert_eq!(leader.booked().await, speculative);
    assert_eq!((leader.pending().await, leader.hash().await), (1, live));

    let now = std::time::Instant::now();
    next.raft.trigger().transfer_leader(1).await.unwrap();
    let mut resumed = None;
    wait_until!({
        resumed = match leader.submit(ask(base + tail + 1)).await {
            Ok(r) => Some(r),
            Err(BatcherError::Raft(_)) => None,
            Err(e) => panic!("{e}"),
        };
        resumed.is_some()
    });
    let resume = now.elapsed();
    assert_eq!(resumed.unwrap().rejection, None);
    assert_eq!(leader.watermark().await, confirmed);
    assert_eq!(leader.pending().await, 2);
    stop(nodes).await;
    let now = std::time::Instant::now();
    let n = open(1, &InMemoryRouter::default(), wal(&dir, Voter), ack).await;
    let reopen = now.elapsed();
    let g = group(&n);
    assert_eq!((g.booked().await, g.pending().await), (confirmed, 2));
    assert_eq!(g.hash().await, hash);
    eprintln!(
        "base={base} tail={tail} logs={logs} wal_bytes={bytes} resume_ms={:.1} reopen_ms={:.1}",
        resume.as_secs_f64() * 1e3,
        reopen.as_secs_f64() * 1e3
    );
    n.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_drains_wal_readers_before_immediate_restart() {
    let dir = tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let router = InMemoryRouter::default();
    let voter = open(1, &router, wal(&dir, Voter), mq.clone()).await;
    let g = group(&voter);
    let view = g.state_machine.clone();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, proceed) = tokio::sync::oneshot::channel();
    let blocked = g.raft.external_state_machine_request(move |_| {
        Box::pin(async move {
            let _ = entered.send(());
            let _ = proceed.await;
        })
    });
    blocked.await.unwrap();
    timeout(WAIT, ready).await.unwrap().unwrap();

    let mut shutdown = tokio::spawn(voter.shutdown());
    let early = timeout(Duration::from_millis(100), &mut shutdown).await;
    let _ = release.send(());
    assert!(
        early.is_err(),
        "shutdown returned with an active WAL reader"
    );
    timeout(WAIT, shutdown).await.unwrap().unwrap();
    let voter = open(1, &router, wal(&dir, Voter), mq).await;
    assert_eq!(view.state_hash().await, group(&voter).hash().await);
    voter.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_from_an_older_membership_is_downloaded_only_once() {
    let (endpoint, service) = s3::mock().await;
    let dir = tempdir().unwrap();
    let opts = |role| {
        let mut opts = wal_s3(&dir, role, &endpoint);
        opts.snapshot_schedule = None;
        opts
    };
    let (_, nodes) = start(PAIR, opts, |_| MemoryDownstream::new()).await;
    let [g, producer] = groups(&nodes);
    let first = g.send(order(1, Ask)).await;
    producer.confirm(first).await;
    service.lock().corrupt_downloads = true;
    producer.trigger_snapshot().await;
    wait_until!(service.lock().corrupted_reads >= 1);
    let added = g.raft.add_learner(3, BasicNode::new("n3"), false);
    added.await.unwrap();
    {
        let mut s = service.lock();
        (s.corrupt_downloads, s.body_reads) = (false, 0);
    }
    wait_until!(service.lock().body_reads == 1);
    let polls = service.lock().manifest_reads;
    wait_until!(service.lock().manifest_reads >= polls + 10);
    let counts = || {
        let s = service.lock();
        (s.body_reads, s.published)
    };
    assert_eq!(counts(), (1, 1));
    assert!(g.snapshot_index().is_none());

    let next = g.send(order(2, Ask)).await;
    producer.confirm(next).await;
    let tip = producer.applied().await;
    producer.trigger_snapshot().await;
    wait_until!(g.snapshot_index() >= Some(tip));
    assert_eq!(counts(), (2, 2));
    stop(nodes).await;
}

type Damage = fn(&mut Vec<u8>, usize);

fn republish_damaged(service: &mut s3::Service, damage: Damage) {
    let latest = "/matching-e2e/test-cluster/market-1/latest.json";
    let manifest = &service.objects[latest].1;
    let mut manifest: serde_json::Value = serde_json::from_slice(manifest).unwrap();
    let key = manifest["key"].as_str().unwrap().to_owned();
    let mut body = service.objects[&format!("/matching-e2e/{key}")].1.to_vec();
    let start = body.windows(9).position(|w| w == b"MATCH-SM\x03").unwrap();
    damage(&mut body, start);
    let hash = format!("{:x}", Sha256::digest(&body));
    let key = key.replace(manifest["sha256"].as_str().unwrap(), &hash);
    manifest["size"] = body.len().into();
    manifest["sha256"] = hash.into();
    manifest["key"] = key.as_str().into();
    let object = ("\"damaged\"".into(), body.into());
    service
        .objects
        .insert(format!("/matching-e2e/{key}"), object);
    let manifest = serde_json::to_vec(&manifest).unwrap();
    service.objects.get_mut(latest).unwrap().1 = manifest.into();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_refuses_malformed_bodies_even_when_the_published_checksum_matches() {
    const ORDERS: u64 = 20_000;
    let dir = tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let (endpoint, service) = s3::mock().await;
    let opts = |role| {
        let mut opts = wal_s3(&dir, role, &endpoint);
        opts.snapshot_schedule = None;
        opts.batcher_config.queue_capacity = ORDERS as usize;
        opts
    };
    let (router, [voter, learner]) = start(PAIR, opts, |_| mq.clone()).await;
    let (g, producer) = (group(&voter), group(&learner));
    let mut ids = StdRng::seed_from_u64(7);
    let mut resting = |i: u64, minute: u64| {
        let tif = if i.is_multiple_of(2) { PostOnly } else { Gtc };
        let cmd = place(ids.next_u64(), Ask, 100 + (i % 100) as i64, 2, tif);
        at(minute * 60_000_000_000, by_user(i + 1, cmd))
    };
    let offers = (0..ORDERS).map(|i| g.check(resting(i, 1 + i % 3), None, 0));
    futures::future::join_all(offers).await;
    let end = g.check(place(1, Bid, 100, 1, Ioc), None, 1).await;
    producer.publish_to(g, end).await;
    assert!(g.stored().await.unwrap().1.get_ref().len() > 256 * 1024);
    leave(learner).await;

    let late = resting(ORDERS + 1, 1);
    let last = g.send(late).await;
    g.confirm(last).await;
    g.raft.write_blank().await.unwrap();
    let hash = g.hash().await;
    voter.shutdown().await;
    let events = mq.snapshot_events().len();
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
        ("incomplete frame", |b, _| b.truncate(b.len() - 1)),
        ("checksum", |b, _| *b.last_mut().unwrap() ^= 1),
        ("trailing V3 snapshot bytes", |b, _| {
            b.extend([0x28, 0xb5, 0x2f, 0xfd, 0x20, 0, 1, 0, 0])
        }),
    ];
    for (reason, damage) in cases {
        service.lock().objects = published.clone();
        republish_damaged(&mut service.lock(), damage);
        let mut voter = node(1, &router);
        let error = refused(&mut voter, opts(Voter)).await;
        assert!(error.contains(reason), "{reason}: {error}");
        assert!(voter.group(1).is_none() && !local.exists());
    }
    assert_eq!(mq.snapshot_events().len(), events);

    service.lock().objects = published;
    let voter = open(1, &router, opts(Voter), mq.clone()).await;
    let g = group(&voter);
    g.leads().await;
    g.confirm(last).await;
    assert_eq!(std::fs::read(&local).unwrap(), original);
    assert_eq!(g.hash().await, hash);
    g.check(late, Some(DuplicateOrderId), 0).await;
    finish([voter], &mq).await;
}

#[tokio::test]
async fn invalid_snapshot_schedules_stop_a_learner_before_it_touches_disk() {
    let dir = tempdir().unwrap();
    let mut n = node(1, &InMemoryRouter::default());
    let valid = SnapshotSchedule::default();
    let damage: [fn(&mut SnapshotSchedule); 4] = [
        |s| (s.min_interval, s.max_interval) = Default::default(),
        |s| s.min_interval = s.max_interval * 2,
        |s| s.wal_bytes = 0,
        |s| s.emergency_wal_bytes = s.wal_bytes - 1,
    ];
    for damage in damage {
        let mut opts = wal(&dir, SnapshotLearner);
        let mut schedule = valid;
        damage(&mut schedule);
        opts.snapshot_schedule = Some(schedule);
        let error = refused(&mut n, opts).await;
        assert!(error.contains("invalid snapshot schedule"), "{error}");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
    let added = n.add_contract_group(wal(&dir, SnapshotLearner), None, None);
    added.await.unwrap();
    n.shutdown().await;
}
