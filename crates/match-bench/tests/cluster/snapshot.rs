use std::time::Instant;

use futures::StreamExt;
use rand::{RngCore, SeedableRng, rngs::StdRng};
use sha2::{Digest, Sha256};
use tokio::sync::{Notify, oneshot};

use super::*;

const PIECES: [Side; 5] = [Ask, Bid, Ask, Bid, Bid];

fn commands(count: usize) -> Vec<MatchCommand> {
    let numbered = (1..).zip(&PIECES[..count]);
    numbered.map(|(id, &side)| order(id, side)).collect()
}

fn manual(opts: &mut GroupOptions) {
    opts.snapshot_schedule = None;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learner_outage_freezes_compaction_but_not_matching_or_delivery() {
    let (endpoint, _service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), MemoryDownstream::new());
    let [voter] = net.start([Voter], plain, |_| mq.clone()).await;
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

    let mut opts = net.opts(SnapshotLearner);
    manual(&mut opts);
    let learner = net.join(2, opts.clone(), mq.clone()).await;
    let producer = group(&learner);
    let peer = BasicNode::default();
    g.raft.add_learner(2, peer, true).await.unwrap();
    let base = g.applied();
    wait_until!(producer.applied() == base);
    producer.trigger_snapshot().await;
    wait_until!(g.snapshot_index() == Some(base) && g.purged() == Some(base - 1));
    let snapshot = g.stored().await;
    assert_eq!(snapshot, producer.stored().await);
    learner.shutdown().await;

    deliver(&cmds[3..]).await;
    assert_eq!(g.stored().await, snapshot);
    assert_eq!(g.purged(), Some(base - 1));
    assert_eq!(mq.snapshot_events(), expected(&cmds));

    opts.snapshot_schedule = Some(SnapshotSchedule {
        wal_bytes: 1,
        ..Default::default()
    });
    let learner = net.join(2, opts, mq.clone()).await;
    let fresh = group(&learner);
    g.reconnect(2).await;
    wait_until!(fresh.hash() == g.hash());
    wait_until!(builds(&learner) > 0 && g.purged() > Some(base));
    assert_eq!(builds(&voter), 0);
    assert_eq!(stats(&voter).commands_executed, cmds.len() as u64);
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
    let (net, mq) = (Net::with(&endpoint), MemoryDownstream::new());
    let sink = Sink::new(mq.clone());
    let [voter, learner] = net.start(PAIR, manual, |_| sink.clone()).await;
    let (g, producer) = (group(&voter), group(&learner));
    let cmds = commands(5);
    let first = g.send(cmds[0]).await;
    producer.confirm(first).await;
    sink.block(true);
    let trade = g.send(cmds[1]).await;
    wait_until!(producer.applied() == trade);
    producer.trigger_snapshot().await;
    wait_until!(g.purged() >= Some(first));
    assert_eq!(g.snapshot_index(), Some(trade));
    assert_eq!(g.stored().await, producer.stored().await);
    learner.shutdown().await;
    if let Some(service) = &service {
        service.lock().offline = true;
    }
    let mut last = trade;
    for &cmd in &cmds[2..] {
        last = g.send(cmd).await;
    }
    g.raft.write_blank().await.unwrap();
    let hash = g.hash();
    assert_eq!(mq.snapshot_events(), expected(&cmds[..1]));
    voter.shutdown().await;
    let file = net.file(1, "snapshot.bin");
    let original = std::fs::read(&file).unwrap();
    if service.is_none() {
        std::fs::remove_file(&file).unwrap();
    }

    let mut opts = net.opts(Voter);
    opts.relay_config.order_reject_bytes = 1;
    opts.relay_config.apply_stall_bytes = 1;
    let sink = Sink::new(mq.clone());
    let reopened = timeout(WAIT, open(1, opts, sink.clone())).await;
    let voter = reopened.unwrap();
    let g = group(&voter);
    g.leads().await;
    assert_eq!(std::fs::read(file).unwrap(), original);
    g.confirm(last).await;
    assert_eq!(sink.attempts.lock()[0], trade);
    assert_eq!(mq.snapshot_events(), expected(&cmds));
    assert_eq!((g.hash(), g.pending()), (hash, 0));
    finish([voter], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restarted_learner_publishes_its_last_durable_snapshot_without_new_orders() {
    let (endpoint, service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), MemoryDownstream::new());
    service.lock().block_uploads = true;
    let [voter, learner] = net.start(PAIR, manual, |_| mq.clone()).await;
    let (g, producer) = (group(&voter), group(&learner));
    let end = g.send(order(1, Ask)).await;
    producer.confirm(end).await;
    producer.trigger_snapshot().await;
    wait_until!(producer.snapshot_index().is_some());
    let original = producer.stored().await;
    wait_until!(service.lock().failed_uploads > 0);
    learner.shutdown().await;
    assert!(g.stored().await.is_none() && g.purged().is_none());

    service.lock().block_uploads = false;
    let mut opts = net.opts(SnapshotLearner);
    manual(&mut opts);
    let learner = net.join(2, opts, mq.clone()).await;
    wait_until!(g.purged().is_some());
    assert_eq!(service.lock().published, 1);
    assert_eq!(g.stored().await, original);
    assert_eq!((builds(&learner), builds(&voter)), (0, 0));
    assert_eq!(mq.snapshot_events(), expected(&[order(1, Ask)]));
    finish([voter, learner], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3_outage_and_corrupted_downloads_do_not_move_the_voter_purge_point() {
    let (endpoint, service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), MemoryDownstream::new());
    let nodes = net.start(PAIR, manual, |_| mq.clone()).await;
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
        through = producer.applied();
        producer.trigger_snapshot().await;
        wait_until!(producer.snapshot_index() >= Some(through));
        wait_until!(service.lock().failed_requests > 0);
    }
    assert_eq!(mq.snapshot_events(), expected(&cmds));
    assert_eq!(service.lock().published, 1);
    assert_eq!((g.purged(), g.stored().await), (base, cached.clone()));
    service.lock().corrupt_downloads = true;
    service.lock().offline = false;
    wait_until!(service.lock().corrupted_reads > 1);
    assert_eq!((g.purged(), g.stored().await), (base, cached));
    service.lock().corrupt_downloads = false;
    wait_until!(g.purged() == Some(through - 1));
    assert_eq!(g.stored().await, producer.stored().await);
    assert_eq!(service.lock().published, 2);
    assert_eq!(builds(&nodes[0]), 0);
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_upload_from_a_second_learner_cannot_replace_a_newer_recovery_point() {
    let (endpoint, service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), MemoryDownstream::new());
    let roles = [Voter, SnapshotLearner, SnapshotLearner];
    let nodes = net.start(roles, manual, |_| mq.clone()).await;
    let [g, slow, fast] = groups(&nodes);
    let cmds = commands(3);
    let first = g.send(cmds[0]).await;
    slow.publish_to(g, first).await;

    let release = Arc::new(Notify::new());
    service.lock().delay_next_upload = Some(release.clone());
    let second = g.send(cmds[1]).await;
    slow.confirm(second).await;
    slow.trigger_snapshot().await;
    wait_until!(service.lock().delay_next_upload.is_none());
    let last = g.send(cmds[2]).await;
    fast.publish_to(g, last).await;
    release.notify_one();
    wait_until!(service.lock().stale_uploads == 1);
    assert_eq!(service.lock().published, 2);
    assert_eq!(g.stored().await, fast.stored().await);
    assert_eq!(mq.snapshot_events(), expected(&cmds));
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inconsistent_learner_snapshot_keeps_the_last_recovery_point_and_wal() {
    let (endpoint, service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), MemoryDownstream::new());
    let [voter, learner] = net.start(PAIR, manual, |_| mq.clone()).await;
    let (g, producer) = (group(&voter), group(&learner));
    let cmds = [order(1, Ask), order(2, Bid)];
    let first = g.send(cmds[0]).await;
    producer.publish_to(g, first).await;
    wait_until!(producer.purged() >= Some(first));
    let (purged, learner_purged) = (g.purged(), producer.purged());
    let good = g.stored().await;
    let file = net.file(2, "snapshot.bin");
    let bytes = std::fs::read(&file).unwrap();
    let ahead = g.applied() + 2;
    let watermark = RaftPayload::AdvanceWatermark {
        confirmed_log_index: ahead,
    };
    g.raft.client_write(watermark).await.unwrap();
    producer.confirm(ahead).await;
    assert_eq!(producer.applied(), ahead - 1);
    producer.trigger_snapshot().await;
    let metrics = producer.raft.metrics();
    wait_until!(metrics.borrow_watched().running_state.is_err());
    let state = metrics.borrow_watched().running_state.clone();
    let reason = state.unwrap_err().to_string();
    assert!(reason.contains("invalid recovery snapshot"), "{reason}");
    assert_eq!(std::fs::read(&file).unwrap(), bytes);
    assert_eq!(producer.purged(), learner_purged);
    learner.shutdown().await;

    assert_eq!(g.send(cmds[1]).await, ahead);
    wait_until!(mq.snapshot_events() == expected(&cmds));
    g.trigger_snapshot().await;
    g.raft.write_blank().await.unwrap();
    assert_eq!(service.lock().published, 1);
    assert_eq!((g.purged(), g.stored().await), (purged, good));
    assert_eq!(builds(&voter), 0);
    let hash = g.hash();
    voter.shutdown().await;

    let reopen = async |id, role| {
        let mut opts = net.opts(role);
        manual(&mut opts);
        net.join(id, opts, mq.clone()).await
    };
    let voter = reopen(1, Voter).await;
    let g = group(&voter);
    g.leads().await;
    assert_eq!((g.hash(), g.watermark()), (hash, ahead));
    let learner = reopen(2, SnapshotLearner).await;
    let producer = group(&learner);
    g.reconnect(2).await;
    wait_until!(producer.applied() == g.applied());
    producer.publish_to(g, ahead).await;
    assert_eq!(service.lock().published, 2);
    assert_eq!(g.hash(), producer.hash());
    finish([learner, voter], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rebuilt_cluster_refuses_the_snapshot_left_under_its_prefix() {
    let (endpoint, service) = s3::mock().await;
    let retired = Net::with(&endpoint);
    let nodes = retired.start(PAIR, manual, |_| MemoryDownstream::new());
    let nodes = nodes.await;
    let [g, producer] = groups(&nodes);
    let mut left = 0;
    for id in 1..=5 {
        left = g.send(gtc(id, Ask, 100, 7)).await;
    }
    producer.publish_to(g, left).await;
    left = g.snapshot_index().unwrap();
    stop(nodes).await;
    let foreign = service.lock().object.take();

    let (net, mq) = (Net::with(&endpoint), MemoryDownstream::new());
    let [voter, learner] = net.start(PAIR, manual, |_| mq.clone()).await;
    let (g, producer) = (group(&voter), group(&learner));
    let mut cmds = vec![gtc(1, Bid, 50, 1)];
    let first = g.send(cmds[0]).await;
    producer.publish_to(g, first).await;
    let own = g.snapshot_index().unwrap();
    assert!(own < left);
    learner.shutdown().await;
    while g.applied() < left + 5 {
        cmds.push(gtc(cmds.len() as u64 + 1, Bid, 50, 1));
        g.send(cmds[cmds.len() - 1]).await;
    }
    let downloads = service.lock().downloads;
    service.lock().object = foreign;
    wait_until!(service.lock().downloads > downloads);
    let polls = service.lock().polls;
    wait_until!(service.lock().polls > polls + 2);
    assert_eq!(g.snapshot_index(), Some(own));
    let hash = g.hash();
    voter.shutdown().await;

    let voter = net.join(1, net.opts(Voter), mq.clone()).await;
    let g = group(&voter);
    g.leads().await;
    assert_eq!(g.hash(), hash);
    voter.shutdown().await;
    std::fs::remove_file(net.file(1, "snapshot.bin")).unwrap();
    let error = refused(&mut node(1), net.opts(Voter)).await;
    assert!(error.contains("another cluster"), "{error}");
    assert_eq!(mq.snapshot_events(), expected(&cmds));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupted_local_snapshot_blocks_restart_after_log_purge() {
    let (endpoint, _service) = s3::mock().await;
    let net = Net::with(&endpoint);
    let nodes = net.start(PAIR, plain, |_| MemoryDownstream::new()).await;
    let [g, producer] = groups(&nodes);
    let end = g.send(order(1, Ask)).await;
    producer.publish_to(g, end).await;
    stop(nodes).await;
    let local = net.file(1, "snapshot.bin");
    let mut bytes = std::fs::read(&local).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(local, bytes).unwrap();
    let mut voter = node(1);
    let mut opts = net.opts(Voter);
    opts.s3_snapshots = None;
    let error = refused(&mut voter, opts).await;
    assert!(error.contains("snapshot checksum mismatch"), "{error}");
    assert!(voter.group(1).is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wal_growth_and_time_schedule_only_dirty_learner_groups() {
    let (short, long) = (Duration::from_millis(300), Duration::from_secs(300));
    for (wal_bytes, max_interval) in [(1, long), (u64::MAX, short)] {
        let (endpoint, _service) = s3::mock().await;
        let net = Net::with(&endpoint);
        let schedule = |opts: &mut GroupOptions| {
            opts.snapshot_schedule = Some(SnapshotSchedule {
                wal_bytes,
                max_interval,
            });
        };
        let nodes = net.start(PAIR, schedule, |_| MemoryDownstream::new()).await;
        let [g, _] = groups(&nodes);
        let first = g.send(order(1, Ask)).await;
        g.confirm(first).await;
        let tip = g.applied();
        wait_until!(g.snapshot_index() >= Some(tip) && g.purged().is_some());
        let count = builds(&nodes[1]);
        assert!(count >= 1);
        sleep(short * 4).await;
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
    let (endpoint, _service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), MemoryDownstream::new());
    let [voter, mut learner] = net.start(PAIR, plain, |_| mq.clone()).await;
    let g = group(&voter);
    let reopen = || open(2, net.opts(SnapshotLearner), mq.clone());
    for id in 1..=2 {
        let end = g.send(order(id, Ask)).await;
        let producer = group(&learner);
        producer.confirm(end).await;
        let tip = producer.applied();
        assert!(producer.snapshot_index() < Some(end));
        learner.shutdown().await;

        learner = reopen().await;
        let fresh = group(&learner);
        assert_eq!(fresh.applied(), tip);
        wait_until!(g.snapshot_index() >= Some(tip));
        assert_eq!(fresh.hash(), g.hash());
        assert_eq!(builds(&learner), 1);
        net.serve(&learner).await;
        g.reconnect(2).await;
    }
    learner.shutdown().await;
    let learner = reopen().await;
    sleep(Duration::from_millis(1200)).await;
    assert_eq!(builds(&learner), 0);
    finish([learner, voter], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wal_tail_restores_the_same_book_and_unconfirmed_events_on_restart() {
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
    let net = Net::with(&s3::mock().await.0);
    let ack = Arc::new(Ack(AtomicBool::new(true)));
    let configure = |opts: &mut GroupOptions| {
        opts.snapshot_schedule = None;
        opts.relay_config.watermark_batch_interval = 16;
    };
    let nodes = net.start(CLUSTER, configure, |_| ack.clone()).await;
    let [leader, next, third, learner] = groups(&nodes);
    next.elect(false);
    third.elect(false);
    leader.leads().await;
    let ask = |i: u64| gtc((1 << 56) + i, Ask, 100 + (i % 1000) as i64, 1);
    let submit = async |orders: std::ops::Range<u64>| {
        let total = orders.end as usize;
        futures::stream::iter(orders)
            .map(|i| leader.batcher.submit(1, ask(i)))
            .buffer_unordered(4096)
            .for_each(|r| async move { assert!(r.unwrap().rejection.is_none()) })
            .await;
        for g in groups(&nodes) {
            wait_until!(g.pending() == 0 && g.active() == total);
        }
    };
    if base > 0 {
        submit(0..base).await;
        let tip = learner.applied();
        learner.trigger_snapshot().await;
        for g in groups(&nodes) {
            wait_until!(g.snapshot_index() >= Some(tip));
        }
    }
    let written = async || leader.wal_metrics().await.write_bytes;
    let (start, bytes) = (leader.applied(), written().await);
    submit(base..base + tail).await;
    let logs = leader.applied() - start;
    let bytes = written().await - bytes;
    let confirmed = leader.watermark();

    ack.0.store(false, SeqCst);
    let unconfirmed = leader.send(ask(base + tail)).await;
    let live = leader.hash();
    next.elect(true);
    leader.raft.trigger().transfer_leader(2).await.unwrap();
    next.leads().await;
    wait_until!(leader.applied() > unconfirmed);
    assert_eq!((leader.watermark(), leader.pending()), (confirmed, 1));
    assert_eq!(leader.hash(), live);

    let now = Instant::now();
    next.raft.trigger().transfer_leader(1).await.unwrap();
    let mut resumed = None;
    wait_until!({
        resumed = match leader.try_on(1, ask(base + tail + 1)).await {
            Ok(r) => Some(r),
            Err(BatcherError::Raft(_)) => None,
            Err(e) => panic!("{e}"),
        };
        resumed.is_some()
    });
    let resume = now.elapsed();
    assert_eq!(resumed.unwrap().rejection, None);
    let state = |g: Group<'_>| (g.watermark(), g.pending(), g.active(), g.hash());
    let expected = state(leader);
    let total = (base + tail + 2) as usize;
    assert_eq!((expected.0, expected.1, expected.2), (confirmed, 2, total));
    stop(nodes).await;
    let now = Instant::now();
    let n = open(1, net.opts(Voter), ack).await;
    let reopen = now.elapsed();
    assert_eq!(state(group(&n)), expected);
    eprintln!(
        "base={base} tail={tail} logs={logs} wal_bytes={bytes} resume_ms={:.1} reopen_ms={:.1}",
        resume.as_secs_f64() * 1e3,
        reopen.as_secs_f64() * 1e3
    );
    n.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_drains_wal_readers_before_immediate_restart() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let voter = open(1, net.opts(Voter), mq.clone()).await;
    let g = group(&voter);
    let view = g.state_machine.clone();
    let (entered, ready) = oneshot::channel();
    let (release, proceed) = oneshot::channel();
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
    let voter = open(1, net.opts(Voter), mq).await;
    assert_eq!(view.state_hash(), group(&voter).hash());
    voter.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_from_an_older_membership_is_downloaded_only_once() {
    let (endpoint, service) = s3::mock().await;
    let net = Net::with(&endpoint);
    let nodes = net.start(PAIR, manual, |_| MemoryDownstream::new()).await;
    let [g, producer] = groups(&nodes);
    let first = g.send(order(1, Ask)).await;
    producer.confirm(first).await;
    service.lock().corrupt_downloads = true;
    producer.trigger_snapshot().await;
    wait_until!(service.lock().corrupted_reads >= 1);
    let peer = BasicNode::default();
    g.raft.add_learner(3, peer, false).await.unwrap();
    {
        let mut s = service.lock();
        (s.corrupt_downloads, s.downloads) = (false, 0);
    }
    wait_until!(service.lock().downloads == 1);
    let polls = service.lock().polls;
    wait_until!(service.lock().polls >= polls + 10);
    let counts = || {
        let s = service.lock();
        (s.downloads, s.published)
    };
    assert_eq!(counts(), (1, 1));
    assert!(g.snapshot_index().is_none());

    let next = g.send(order(2, Ask)).await;
    producer.confirm(next).await;
    let tip = producer.applied();
    producer.trigger_snapshot().await;
    wait_until!(g.snapshot_index() >= Some(tip));
    assert_eq!(counts(), (2, 2));
    stop(nodes).await;
}

fn reseal(content: &mut Vec<u8>) {
    let checksum = Sha256::digest(&content);
    content.extend(checksum);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_refuses_malformed_snapshots_even_when_their_checksum_matches() {
    const ORDERS: u64 = 20_000;
    let (endpoint, service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), MemoryDownstream::new());
    let sink = Sink::new(mq.clone());
    let configure = |opts: &mut GroupOptions| {
        opts.snapshot_schedule = None;
        opts.batcher_config.queue_capacity = ORDERS as usize;
    };
    let [voter, learner] = net.start(PAIR, configure, |_| sink.clone()).await;
    let (g, producer) = (group(&voter), group(&learner));
    let mut ids = StdRng::seed_from_u64(7);
    let mut resting = |i: u64, minute: u64| {
        let tif = if i.is_multiple_of(2) { PostOnly } else { Gtc };
        let cmd = place(ids.next_u64(), Ask, 100 + (i % 100) as i64, 2, tif);
        at(minute * 60_000_000_000, by_user(i + 1, cmd))
    };
    let offers = (0..ORDERS).map(|i| g.check(resting(i, 1 + i % 3), None, 0));
    futures::future::join_all(offers).await;
    g.settle(std::slice::from_ref(&learner)).await;
    sink.block(true);
    let take = place(1, Bid, 100, 1, Ioc);
    let trade = g.check_on(1, take, None, 1).await;
    let end = trade.applied_log_index;
    wait_until!(producer.applied() == end);
    producer.trigger_snapshot().await;
    wait_until!(g.purged().is_some() && g.snapshot_index() == Some(end));
    sink.block(false);
    assert!(g.stored().await.unwrap().1.len() > 256 * 1024);
    learner.shutdown().await;

    let late = resting(ORDERS + 1, 1);
    let last = g.send(late).await;
    g.confirm(last).await;
    g.raft.write_blank().await.unwrap();
    let hash = g.hash();
    voter.shutdown().await;
    let events = mq.snapshot_events().len();
    let local = net.file(1, "snapshot.bin");
    let original = std::fs::read(&local).unwrap();
    std::fs::remove_file(&local).unwrap();

    let sequence_gap = |b: &mut Vec<u8>| {
        let magic = [0x28, 0xb5, 0x2f, 0xfd];
        let at = b.windows(4).position(|w| w == magic).unwrap();
        let mut body = zstd::decode_all(&b[at..]).unwrap();
        let last = body.len() - 44;
        assert_eq!(body[last..last + 8], trade.last_seq.to_le_bytes());
        body[last] ^= 1;
        b.truncate(at);
        b.extend(zstd::encode_all(&body[..], 1).unwrap());
    };
    type Damage<'a> = &'a dyn Fn(&mut Vec<u8>);
    let cases: [(&str, Damage<'_>); 10] = [
        ("unsupported snapshot format", &|b| b[15] += 1),
        ("unsupported snapshot format", &|b| b.truncate(8)),
        ("wrong snapshot group", &|b| b[17] ^= 1),
        ("wrong snapshot group", &|b| b[21] ^= 1),
        ("invalid recovery snapshot", &|b| b[60] ^= 1),
        ("invalid recovery snapshot", &|b| {
            b[53..61].copy_from_slice(&end.to_le_bytes())
        }),
        ("invalid recovery snapshot", &sequence_gap),
        ("incomplete frame", &|b| b.truncate(b.len() - 1)),
        ("trailing snapshot bytes", &|b| {
            b.extend([0x28, 0xb5, 0x2f, 0xfd, 0x20, 1, 9, 0, 0, 0])
        }),
        ("snapshot checksum mismatch", &|b| b.extend([0; 32])),
    ];
    for (reason, damage) in cases {
        let mut content = original[..original.len() - 32].to_vec();
        damage(&mut content);
        if reason != "snapshot checksum mismatch" {
            reseal(&mut content);
        }
        service.lock().object.as_mut().unwrap().body = content.into();
        let mut voter = node(1);
        let error = refused(&mut voter, net.opts(Voter)).await;
        assert!(error.contains(reason), "{reason}: {error}");
        assert!(voter.group(1).is_none() && !local.exists());
    }
    assert_eq!(mq.snapshot_events().len(), events);

    service.lock().object.as_mut().unwrap().body = original.clone().into();
    let voter = open(1, net.opts(Voter), mq.clone()).await;
    let g = group(&voter);
    g.leads().await;
    g.confirm(last).await;
    assert_eq!(std::fs::read(&local).unwrap(), original);
    assert_eq!(g.hash(), hash);
    g.check(late, Some(DuplicateOrderId), 0).await;
    finish([voter], &mq).await;
}

#[tokio::test]
async fn invalid_snapshot_schedules_are_refused_before_touching_disk() {
    let net = Net::new();
    let mut n = node(1);
    let damage: [fn(&mut SnapshotSchedule); 2] =
        [|s| s.max_interval = Duration::ZERO, |s| s.wal_bytes = 0];
    for damage in damage {
        let mut opts = net.opts(SnapshotLearner);
        damage(opts.snapshot_schedule.as_mut().unwrap());
        let error = refused(&mut n, opts).await;
        assert!(error.contains("invalid snapshot schedule"), "{error}");
        assert_eq!(std::fs::read_dir(net.dir.path()).unwrap().count(), 0);
    }
    let added = n.add_contract_group(net.opts(SnapshotLearner), None, None);
    added.await.unwrap();
    n.shutdown().await;
}
