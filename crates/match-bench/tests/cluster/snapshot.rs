use std::time::Instant;

use futures::StreamExt;
use openraft::BasicNode;
use sha2::{Digest, Sha256};
use tokio::sync::{Notify, oneshot};

use super::*;

const MAGIC_BYTES: usize = 17;
const TICK_SIZE: usize = 12;

fn commands<const N: usize>() -> [MatchCommand; N] {
    std::array::from_fn(|i| order(i as u64 + 1, [Ask, Bid, Ask, Bid, Bid][i]))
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
    let (net, mq) = (Net::with(&endpoint), Mq::new());
    let [voter, learner] = net.start(PAIR, manual, |_| mq.clone()).await;
    let (g, producer) = (group(&voter), group(&learner));
    let cmds = commands::<5>();
    let first = g.send(cmds[0]).await;
    producer.confirm(first).await;
    mq.block(true);
    let trade = g.send(cmds[1]).await;
    wait_until!(producer.applied() == trade);
    producer.trigger_snapshot().await;
    wait_until!(g.purged() >= Some(first));
    assert_eq!(g.snapshot_index(), Some(trade));
    assert_eq!(g.stored().await, producer.stored().await);
    learner.shutdown().await;
    let mut last = trade;
    for &cmd in &cmds[2..] {
        last = g.send(cmd).await;
    }
    g.raft.write_blank().await.unwrap();
    let hash = g.hash();
    assert_eq!(mq.untimed(), expected(&cmds[..1]));
    voter.shutdown().await;
    let file = net.file(1, "snapshot.bin");
    let original = std::fs::read(&file).unwrap();
    match service {
        Some(service) => service.lock().offline = true,
        None => std::fs::remove_file(&file).unwrap(),
    }

    let mut opts = net.opts(Voter);
    opts.relay_config.order_reject_bytes = 1;
    opts.relay_config.apply_stall_bytes = 1;
    let [sink] = mq.split();
    let voter = timeout(WAIT, open(1, opts, sink.clone())).await.unwrap();
    let g = group(&voter);
    g.leads().await;
    assert_eq!(std::fs::read(file).unwrap(), original);
    g.confirm(last).await;
    assert_eq!(sink.attempts.lock()[0], trade);
    assert_eq!(mq.untimed(), expected(&cmds));
    assert_eq!((g.hash(), g.pending()), (hash, 0));
    finish([voter], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_intact_and_newer_snapshots_are_published_and_adopted() {
    let (endpoint, service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), Mq::new());
    service.lock().block_uploads = true;
    let roles = [Voter, SnapshotLearner, SnapshotLearner];
    let [voter, slow, fast] = net.start(roles, manual, |_| mq.clone()).await;
    let g = group(&voter);
    let cmds = commands::<4>();
    let first = g.send(cmds[0]).await;
    let producer = group(&slow);
    producer.confirm(first).await;
    producer.trigger_snapshot().await;
    wait_until!(service.lock().failed_uploads > 0);
    let original = producer.stored().await;
    slow.shutdown().await;
    assert!(original.is_some() && g.stored().await.is_none() && g.purged().is_none());

    service.lock().block_uploads = false;
    let mut opts = net.opts(SnapshotLearner);
    manual(&mut opts);
    let slow = net.join(2, opts, mq.clone()).await;
    wait_until!(g.purged().is_some());
    assert_eq!((service.lock().published, builds(&slow)), (1, 0));
    assert_eq!(g.stored().await, original);

    let purged = g.purged();
    service.lock().corrupt_downloads = true;
    let second = g.send(cmds[1]).await;
    let producer = group(&slow);
    g.reconnect(2).await;
    producer.confirm(second).await;
    producer.trigger_snapshot().await;
    wait_until!(service.lock().corrupted_reads > 1);
    assert_eq!((g.purged(), g.stored().await), (purged, original));
    service.lock().corrupt_downloads = false;
    wait_until!(g.purged() >= Some(second));

    let release = Arc::new(Notify::new());
    service.lock().delay_next_upload = Some(release.clone());
    let third = g.send(cmds[2]).await;
    producer.confirm(third).await;
    producer.trigger_snapshot().await;
    wait_until!(service.lock().delay_next_upload.is_none());
    let last = g.send(cmds[3]).await;
    group(&fast).publish_to(g, last).await;
    release.notify_one();
    wait_until!(service.lock().stale_uploads == 1);
    sleep(Duration::from_millis(500)).await;
    assert_eq!(service.lock().published, 3);
    assert_eq!(g.stored().await, group(&fast).stored().await);
    assert_eq!((builds(&voter), mq.untimed()), (0, expected(&cmds)));
    finish([voter, slow, fast], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inconsistent_learner_snapshot_keeps_the_last_recovery_point_and_wal() {
    let (endpoint, service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), Mq::new());
    let [voter, learner] = net.start(PAIR, manual, |_| mq.clone()).await;
    let (g, producer) = (group(&voter), group(&learner));
    let cmds = commands::<2>();
    let first = g.send(cmds[0]).await;
    producer.publish_to(g, first).await;
    wait_until!(producer.purged() >= Some(first));
    let recovery_point = async |g: Group<'_>| (g.purged(), g.stored().await);
    let (good, local) = (recovery_point(g).await, recovery_point(producer).await);
    let ahead = g.applied() + 2;
    g.write(RaftPayload::AdvanceWatermark {
        confirmed_log_index: ahead,
    })
    .await;
    producer.confirm(ahead).await;
    producer.trigger_snapshot().await;
    let metrics = producer.raft.metrics();
    wait_until!(metrics.borrow_watched().running_state.is_err());
    let state = metrics.borrow_watched().running_state.clone();
    let reason = state.unwrap_err().to_string();
    assert!(reason.contains("invalid recovery snapshot"), "{reason}");
    assert_eq!(producer.purged(), local.0);
    assert_eq!(
        std::fs::read(net.file(2, "snapshot.bin")).unwrap(),
        local.1.unwrap()
    );
    learner.shutdown().await;

    assert_eq!(g.send(cmds[1]).await, ahead);
    wait_until!(mq.untimed() == expected(&cmds));
    g.trigger_snapshot().await;
    g.raft.write_blank().await.unwrap();
    assert_eq!(recovery_point(g).await, good);
    let hash = g.hash();
    voter.shutdown().await;

    let voter = net.join(1, net.opts(Voter), mq.clone()).await;
    let g = group(&voter);
    g.leads().await;
    assert_eq!((g.hash(), g.watermark()), (hash, ahead));
    let learner = net.join(2, net.opts(SnapshotLearner), mq.clone()).await;
    g.reconnect(2).await;
    wait_until!(g.snapshot_index() >= Some(ahead));
    assert_eq!((service.lock().published, builds(&voter)), (2, 0));
    assert_eq!(group(&learner).hash(), hash);
    finish([learner, voter], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rebuilt_cluster_refuses_the_snapshot_left_under_its_prefix() {
    let (endpoint, service) = s3::mock().await;
    let retired = Net::with(&endpoint);
    let nodes = retired.start(PAIR, manual, |_| Mq::new()).await;
    let [g, producer] = groups(&nodes);
    let mut last = 0;
    for id in 1..=5 {
        last = g.send(order(id, Ask)).await;
    }
    producer.publish_to(g, last).await;
    let left = g.snapshot_index().unwrap();
    stop(nodes).await;
    let foreign = service.lock().object.take();

    let (net, mq) = (Net::with(&endpoint), Mq::new());
    let [voter, learner] = net.start(PAIR, manual, |_| mq.clone()).await;
    let (g, producer) = (group(&voter), group(&learner));
    let first = g.send(gtc(1, Bid, 50, 1)).await;
    producer.publish_to(g, first).await;
    let own = g.snapshot_index();
    assert!(own < Some(left));
    learner.shutdown().await;
    for id in 2.. {
        g.send(gtc(id, Bid, 50, 1)).await;
        if g.applied() > left + 5 {
            break;
        }
    }
    let downloads = service.lock().downloads;
    service.lock().object = foreign;
    wait_until!(service.lock().downloads > downloads);
    let polls = service.lock().polls;
    wait_until!(service.lock().polls > polls + 2);
    assert_eq!(g.snapshot_index(), own);
    let hash = g.hash();
    voter.shutdown().await;

    let voter = open(1, net.opts(Voter), mq).await;
    assert_eq!(group(&voter).hash(), hash);
    voter.shutdown().await;
    std::fs::remove_file(net.file(1, "snapshot.bin")).unwrap();
    let error = refused(&mut node(1), net.opts(Voter)).await;
    assert!(error.contains("another cluster"), "{error}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_new_or_replayed_wal_makes_a_learner_build_snapshots() {
    let (short, long) = (Duration::from_millis(300), Duration::from_secs(300));
    for (wal_bytes, max_interval) in [(1, long), (u64::MAX, short), (u64::MAX, long)] {
        let (net, mq) = (Net::with(&s3::mock().await.0), Mq::new());
        let schedule = |opts: &mut GroupOptions| {
            let schedule = opts.snapshot_schedule.as_mut().unwrap();
            (schedule.wal_bytes, schedule.max_interval) = (wal_bytes, max_interval);
        };
        let [voter, mut learner] = net.start(PAIR, schedule, |_| mq.clone()).await;
        let g = group(&voter);
        for id in 1..=2 {
            let last = g.send(order(id, Ask)).await;
            group(&learner).confirm(last).await;
            if (wal_bytes, max_interval) == (u64::MAX, long) {
                assert!(g.snapshot_index() < Some(last));
                learner.shutdown().await;
                let mut opts = net.opts(SnapshotLearner);
                schedule(&mut opts);
                learner = net.join(2, opts, mq.clone()).await;
                g.reconnect(2).await;
            }
            wait_until!(g.snapshot_index() >= Some(last) && g.purged().is_some());
            sleep(short * 2).await;
            let count = builds(&learner);
            sleep(short * 4).await;
            assert_eq!(builds(&learner), count, "idle group rebuilt a snapshot");
        }
        assert_eq!(builds(&voter), 0);
        finish([voter, learner], &mq).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wal_tail_restores_the_same_book_and_unconfirmed_events_on_restart() {
    let count = |key, default| std::env::var(key).map_or(default, |s| s.parse::<u64>().unwrap());
    let base = count("MATCH_E2E_REPLAY_BASE", 128);
    let tail = count("MATCH_E2E_REPLAY_ORDERS", 1024);
    let (net, mq) = (Net::with(&s3::mock().await.0), Mq::new());
    let nodes = net.start(CLUSTER, manual, |_| mq.clone()).await;
    let [leader, next, third, learner] = groups(&nodes);
    next.elect(false);
    third.elect(false);
    leader.leads().await;
    let ask = |i: u64| gtc((1 << 56) + i, Ask, 100 + (i % 1000) as i64, 1);
    let submit = async |orders: std::ops::Range<u64>| {
        futures::stream::iter(orders)
            .map(|i| leader.batcher.submit(1, ask(i)))
            .buffer_unordered(4096)
            .for_each(|r| async move { assert_eq!(r.unwrap().reject_reason, None) })
            .await;
        leader.settle(&nodes).await;
    };
    submit(0..base).await;
    learner.publish_to(leader, leader.watermark()).await;
    let start = leader.applied();
    submit(base..base + tail).await;
    let logs = leader.applied() - start;

    mq.block(true);
    let unconfirmed = leader.send(ask(base + tail)).await;
    next.elect(true);
    leader.raft.trigger().transfer_leader(2).await.unwrap();
    next.leads().await;
    wait_until!(leader.applied() > unconfirmed);
    let now = Instant::now();
    next.raft.trigger().transfer_leader(1).await.unwrap();
    let mut resumed = Err(Failure::NoLeader);
    wait_until!({
        resumed = leader.try_on(1, ask(base + tail + 1)).await;
        resumed != Err(Failure::NoLeader)
    });
    let resume = now.elapsed();
    assert_eq!(resumed.unwrap().reject_reason, None);
    let state = |g: Group<'_>| (g.watermark(), g.pending(), g.active(), g.hash());
    let expected = state(leader);
    assert_eq!((expected.1, expected.2), (2, (base + tail + 2) as usize));
    stop(nodes).await;
    let now = Instant::now();
    let n = open(1, net.opts(Voter), mq).await;
    let reopen = now.elapsed();
    assert_eq!(state(group(&n)), expected);
    eprintln!("base={base} tail={tail} logs={logs} resume={resume:.1?} reopen={reopen:.1?}");
    n.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_drains_wal_readers_before_immediate_restart() {
    let (net, mq) = (Net::new(), Mq::new());
    let voter = open(1, net.opts(Voter), mq.clone()).await;
    let (entered, ready) = oneshot::channel();
    let (release, proceed) = oneshot::channel::<()>();
    let raft = group(&voter).raft.clone();
    let blocked = raft.external_state_machine_request(move |_| {
        Box::pin(async move {
            let _ = entered.send(());
            let _ = proceed.await;
        })
    });
    blocked.await.unwrap();
    drop(raft);
    timeout(WAIT, ready).await.unwrap().unwrap();
    let mut shutdown = tokio::spawn(voter.shutdown());
    let early = timeout(Duration::from_millis(100), &mut shutdown).await;
    assert!(
        early.is_err(),
        "shutdown returned with an active WAL reader"
    );
    drop(release);
    timeout(WAIT, shutdown).await.unwrap().unwrap();
    open(1, net.opts(Voter), mq).await.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_from_an_older_membership_is_downloaded_only_once() {
    let (endpoint, service) = s3::mock().await;
    let net = Net::with(&endpoint);
    let nodes = net.start(PAIR, manual, |_| Mq::new()).await;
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
    assert_eq!(service.lock().downloads, 1);
    assert!(g.snapshot_index().is_none());
    let next = g.send(order(2, Ask)).await;
    producer.publish_to(g, next).await;
    assert_eq!(service.lock().downloads, 2);
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_refuses_malformed_snapshots_even_when_their_checksum_matches() {
    let (endpoint, service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), Mq::new());
    let [voter, learner] = net.start(PAIR, manual, |_| mq.clone()).await;
    let (g, producer) = (group(&voter), group(&learner));
    let first = g.send(gtc(1, Ask, 100, 2)).await;
    producer.confirm(first).await;
    mq.block(true);
    let trade = g.on(1, order(2, Bid)).await;
    let end = trade.log_index;
    wait_until!(producer.applied() == end);
    producer.trigger_snapshot().await;
    wait_until!(g.snapshot_index() == Some(end) && g.purged().is_some());
    learner.shutdown().await;
    let hash = g.hash();
    voter.shutdown().await;
    let local = net.file(1, "snapshot.bin");
    let original = std::fs::read(&local).unwrap();
    let mut torn = original.clone();
    *torn.last_mut().unwrap() ^= 1;
    std::fs::write(&local, torn).unwrap();
    let mut opts = net.opts(Voter);
    opts.s3_snapshots = None;
    let error = refused(&mut node(1), opts).await;
    assert!(error.contains("snapshot checksum mismatch"), "{error}");
    std::fs::remove_file(&local).unwrap();

    let flip = |b: &mut Vec<u8>, value: u64, find: fn(usize) -> usize| {
        let magic = [0x28, 0xb5, 0x2f, 0xfd];
        let at = b.windows(4).position(|w| w == magic).unwrap();
        let mut body = zstd::decode_all(&b[at..]).unwrap();
        let field = find(body.len());
        assert_eq!(body[field..field + 8], value.to_le_bytes());
        body[field] ^= 1;
        b.truncate(at);
        b.extend(zstd::encode_all(&body[..], 1).unwrap());
    };
    let watermark = MAGIC_BYTES + 4;
    type Damage<'a> = &'a dyn Fn(&mut Vec<u8>);
    let cases: [(&str, Damage<'_>); 10] = [
        ("unsupported snapshot format", &|b| b[MAGIC_BYTES - 2] += 1),
        ("unsupported snapshot format", &|b| b.truncate(8)),
        ("wrong snapshot group", &|b| b[MAGIC_BYTES] ^= 1),
        ("invalid recovery snapshot", &|b| b[watermark + 7] ^= 1),
        ("invalid recovery snapshot", &|b| {
            b[watermark..watermark + 8].copy_from_slice(&end.to_le_bytes())
        }),
        ("invalid recovery snapshot", &|b| {
            flip(b, trade.last_seq, |len| len - 80)
        }),
        ("invalid recovery snapshot", &|b| flip(b, 1, |_| TICK_SIZE)),
        ("incomplete frame", &|b| b.truncate(b.len() - 1)),
        ("trailing snapshot bytes", &|b| {
            b.extend(zstd::encode_all(&[0u8][..], 1).unwrap())
        }),
        ("snapshot checksum mismatch", &|b| b.extend([0; 32])),
    ];
    for (reason, damage) in cases {
        let mut content = original[..original.len() - 32].to_vec();
        damage(&mut content);
        if reason != "snapshot checksum mismatch" {
            let checksum = Sha256::digest(&content);
            content.extend(checksum);
        }
        service.lock().object.as_mut().unwrap().body = content.into();
        let error = refused(&mut node(1), net.opts(Voter)).await;
        assert!(error.contains(reason), "{reason}: {error}");
        assert!(!local.exists());
    }

    service.lock().object.as_mut().unwrap().body = original.clone().into();
    let voter = open(1, net.opts(Voter), mq.clone()).await;
    assert_eq!(std::fs::read(&local).unwrap(), original);
    assert_eq!(group(&voter).hash(), hash);
    finish([voter], &mq).await;
}
