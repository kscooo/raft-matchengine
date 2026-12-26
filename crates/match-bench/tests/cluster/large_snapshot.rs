use std::env::var;
use std::time::Instant;

use futures::StreamExt;
use openraft::BasicNode;
use rand::{Rng, SeedableRng, rngs::StdRng};

use super::*;

const SETUP: Duration = Duration::from_secs(300);
const CATCH_UP: Duration = Duration::from_secs(20);

struct Discard;

impl DownstreamSink for Discard {
    fn open(self: Arc<Self>) -> Result<Session> {
        Ok(Box::new(|_| Ok(ready(Ok(())).boxed())))
    }
}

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

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn lagging_node_installs_large_snapshot_over_grpc() {
    let orders: u64 = var("MATCH_E2E_SNAPSHOT_ORDERS").map_or(1_000_000, |v| v.parse().unwrap());
    let net = Net::with(&s3::Endpoint::compatible().await);
    let configure = |opts: &mut GroupOptions| {
        manual(opts);
        opts.relay_config = Default::default();
        opts.batcher_config.max_batch_size = 1024;
        opts.batcher_config.max_batch_wait = Duration::from_micros(200);
    };
    let nodes = net.start(CLUSTER, configure, |_| Arc::new(Discard)).await;
    let all = groups(&nodes);
    let [leading, next, other] = ring(&all).await;
    let (leader, voter, learner) = (all[leading], all[next], all[3]);
    all[other].elect(false);
    voter.elect(false);
    let snapshot = async || {
        let tip = leader.applied();
        wait_until!(SETUP, learner.applied() >= tip);
        learner.trigger_snapshot().await;
        wait_until!(SETUP, leader.purged() >= tip.checked_sub(1));
        learner.snapshot_index()
    };

    let base_ns = unix_ns() - 10_000_000_000;
    let mut rng = StdRng::seed_from_u64(0xba700);
    let mut commands = (0..).map(|seq| resting(seq, base_ns, &mut rng));
    futures::stream::iter(commands.by_ref().take(orders as usize))
        .map(|cmd| leader.batcher.submit(1, cmd))
        .buffer_unordered(4096)
        .for_each(|reply| async move { assert_eq!(reply.unwrap().reject_reason, None) })
        .await;
    wait_until!(
        SETUP,
        learner.active() == orders as usize && learner.pending() == 0
    );
    let first = snapshot().await;
    let bytes = stats(&nodes[3]).snapshot_bytes_last;
    assert!(orders < 100_000 || bytes < 28 * orders, "{bytes} bytes");

    let mut opts = net.opts(Voter);
    opts.s3_snapshots = None;
    let joiner = net.join(5, opts.clone(), Arc::new(Discard)).await;
    let lagging = group(&joiner);
    let now = Instant::now();
    let peer = BasicNode::default();
    leader.raft.add_learner(5, peer, false).await.unwrap();
    let goal = leader.applied();
    wait_until!(CATCH_UP, lagging.applied() >= goal);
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

    net.isolate(voter.node_id);
    let stranded = voter.applied();
    for cmd in commands.take(64) {
        leader.check(cmd, None, 0).await;
    }
    let second = snapshot().await;
    assert!(second > Some(stranded + 1));
    let now = Instant::now();
    net.heal(voter.node_id);
    leader.reconnect(voter.node_id).await;
    wait_until!(CATCH_UP, voter.snapshot_index() == second);
    eprintln!("stranded voter recovered in {:?}", now.elapsed());
    leader.settle(&nodes).await;
    leader.settle(std::slice::from_ref(&joiner)).await;
    assert_eq!(leader.active(), orders as usize + 64);
    let hash = leader.hash();
    stop(nodes.into_iter().chain([joiner])).await;

    let restarted = open(5, opts, Arc::new(Discard)).await;
    assert_eq!(group(&restarted).hash(), hash);
    restarted.shutdown().await;
}
