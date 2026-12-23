use std::env::var;
use std::time::Instant;

use futures::StreamExt;
use match_raft::NoopDownstream;
use match_raft::config::TypeConfig;
use openraft::RaftMetrics;
use rand::{Rng, SeedableRng, rngs::StdRng};

use super::*;

const SETUP: Duration = Duration::from_secs(300);
const CATCH_UP: Duration = Duration::from_secs(20);
const OUTAGE: u64 = 64;

fn resting(seq: u64, base_ns: u64, rng: &mut StdRng) -> MatchCommand {
    let side = if rng.gen_bool(0.5) { Bid } else { Ask };
    let distance = rng.gen_range(1..=500i64);
    PlaceLimit {
        order_id: ((200_000_000_000 + seq / 200) << 22) | ((seq % 32) << 12) | (seq % 200),
        user_id: rng.gen_range(1..=1_000_000u64),
        side,
        price: 100_000 + if side == Bid { -distance } else { distance },
        qty: rng.gen_range(1..=10_000u64),
        tif: if rng.gen_bool(0.15) { PostOnly } else { Gtc },
        timestamp_ns: base_ns + seq * 1000,
    }
}

fn metrics(g: Group<'_>) -> RaftMetrics<TypeConfig> {
    g.raft.metrics().borrow_watched().clone()
}

fn matched(leader: Group<'_>, id: u64) -> u64 {
    let progress = metrics(leader).replication.unwrap_or_default();
    let matched = progress.get(&id).copied().flatten();
    matched.map_or(0, |id| id.index)
}

fn confirmed(g: Group<'_>, index: u64) -> bool {
    g.watermark() == index && g.pending() == 0
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn lagging_node_installs_large_snapshot_over_grpc() {
    let orders: u64 = var("MATCH_E2E_SNAPSHOT_ORDERS").map_or(1_000_000, |v| v.parse().unwrap());
    assert!(orders > 0);
    let net = Net::with(&s3::Endpoint::compatible().await);
    let sink = Arc::new(NoopDownstream);
    let configure = |opts: &mut GroupOptions| {
        assert_eq!(opts.install_snapshot_timeout_ms, 5000);
        if let Ok(ms) = var("MATCH_E2E_INSTALL_TIMEOUT_MS") {
            opts.install_snapshot_timeout_ms = ms.parse().unwrap();
        }
        opts.snapshot_schedule = None;
        opts.relay_config = Default::default();
        opts.batcher_config.queue_capacity = 16_384;
        opts.batcher_config.max_batch_size = 1024;
        opts.batcher_config.max_batch_wait = Duration::from_micros(200);
    };
    let nodes = net.start(CLUSTER, configure, |_| sink.clone()).await;
    let all = groups(&nodes);
    let [leading, next, other] = ring(&all).await;
    let (leader, voter, learner) = (all[leading], all[next], all[3]);
    all[other].elect(false);
    voter.elect(false);

    let base_ns = unix_ns() - 10_000_000_000;
    let mut rng = StdRng::seed_from_u64(0xba700);
    let commands = (0..orders).map(|seq| resting(seq, base_ns, &mut rng));
    futures::stream::iter(commands)
        .map(|cmd| leader.batcher.submit(1, cmd))
        .buffer_unordered(4096)
        .for_each(|reply| async move { assert!(reply.unwrap().rejection.is_none()) })
        .await;
    for g in all {
        wait_until!(SETUP, g.active() == orders as usize && g.pending() == 0);
    }
    let tip = leader.applied();
    wait_until!(SETUP, learner.applied() >= tip);
    learner.trigger_snapshot().await;
    wait_until!(SETUP, learner.snapshot_index() >= Some(tip));
    let first = learner.snapshot_index();
    let bytes = stats(&nodes[3]).snapshot_bytes_last;
    for g in all {
        wait_until!(SETUP, g.snapshot_index() == first);
        let (_, body) = g.stored().await.unwrap();
        assert_eq!(body.len() as u64, bytes);
    }
    wait_until!(SETUP, leader.purged().is_some());
    assert!(orders < 100_000 || bytes < 28 * orders, "{bytes} bytes");

    let mut next_seq = orders;
    let mut submit = async || {
        let index = leader
            .check(resting(next_seq, base_ns, &mut rng), None, 0)
            .await;
        next_seq += 1;
        index
    };
    let tail = submit().await;
    wait_until!(SETUP, confirmed(leader, tail));

    let mut opts = net.opts(Voter);
    configure(&mut opts);
    opts.s3_snapshots = None;
    let joiner = net.join(5, opts.clone(), sink.clone()).await;
    let lagging = group(&joiner);
    let now = Instant::now();
    let peer = BasicNode::default();
    leader.raft.add_learner(5, peer, false).await.unwrap();
    let goal = metrics(leader).last_log_index.unwrap();
    wait_until!(
        CATCH_UP,
        matched(leader, 5) >= goal && lagging.applied() >= goal && confirmed(lagging, tail)
    );
    let (sent, built) = (stats(&nodes[leading]), stats(&nodes[3]));
    eprintln!(
        "orders={orders} bytes={bytes} freeze_ms={:.1} build_ms={:.1} rpc_ms={:.1} catch_up={:?}",
        built.snapshot_freeze_ns.mean / 1e6,
        built.snapshot_build_ns.mean / 1e6,
        sent.snapshot_rpc_ns.mean / 1e6,
        now.elapsed()
    );
    let calls = (sent.snapshot_rpc_ns.count, sent.snapshot_rpc_errors);
    assert_eq!(calls, (1, 0), "snapshot RPC retried");
    assert_eq!(lagging.snapshot_index(), first);
    assert_eq!(lagging.active(), orders as usize + 1);

    net.isolate(voter.node_id);
    let mut last = 0;
    for _ in 0..OUTAGE {
        last = submit().await;
    }
    wait_until!(SETUP, confirmed(leader, last) && confirmed(learner, last));
    learner.trigger_snapshot().await;
    wait_until!(SETUP, learner.snapshot_index() >= Some(last));
    let second = learner.snapshot_index();
    let stranded = voter.applied();
    assert!(stranded < last);
    wait_until!(SETUP, leader.purged() > Some(stranded));

    let now = Instant::now();
    net.heal(voter.node_id);
    leader.reconnect(voter.node_id).await;
    let goal = metrics(leader).last_log_index.unwrap();
    wait_until!(
        CATCH_UP,
        matched(leader, voter.node_id) >= goal && confirmed(voter, last)
    );
    eprintln!("stranded voter recovered in {:?}", now.elapsed());
    assert_eq!(voter.snapshot_index(), second);
    wait_until!(CATCH_UP, confirmed(lagging, last));
    let total = (orders + 1 + OUTAGE) as usize;
    let hash = leader.hash();
    for g in [voter, lagging] {
        assert_eq!((g.active(), g.hash()), (total, hash));
    }
    stop(nodes.into_iter().chain([joiner])).await;

    let restarted = open(5, opts, sink).await;
    let g = group(&restarted);
    assert_eq!((g.active(), g.pending(), g.hash()), (total, 0, hash));
    restarted.shutdown().await;
}
