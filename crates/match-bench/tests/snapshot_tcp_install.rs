use std::env::var;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant, UNIX_EPOCH};

use futures::StreamExt;
use match_core::MatchCommand;
use match_core::Side::{Ask, Bid};
use match_core::TimeInForce::{Gtc, PostOnly};
use match_raft::config::TypeConfig;
use match_raft::{
    ContractGroupHandle, GroupOptions, GrpcRouter, MultiRaftNode, NodeRole, NoopDownstream,
    StorageMode, spawn_grpc_server, wait_for_leader,
};
use match_telemetry::{Telemetry, WriteTrace};
use openraft::{BasicNode, RaftMetrics, async_runtime::WatchReceiver};
use rand::{Rng, SeedableRng, rngs::StdRng};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

#[path = "cluster/s3.rs"]
mod s3;

const SETUP: Duration = Duration::from_secs(300);
const CATCH_UP: Duration = Duration::from_secs(20);
const OUTAGE: u64 = 64;

type Node = MultiRaftNode<GrpcRouter>;

macro_rules! reached {
    ($limit:expr, $condition:expr) => {
        timeout($limit, async {
            while !($condition) {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .is_ok()
    };
}

fn resting(seq: u64, base_ns: u64, rng: &mut StdRng) -> MatchCommand {
    let side = if rng.gen_bool(0.5) { Bid } else { Ask };
    let distance = rng.gen_range(1..=500i64);
    MatchCommand::PlaceLimit {
        order_id: ((200_000_000_000 + seq / 200) << 22) | ((seq % 32) << 12) | (seq % 200),
        user_id: rng.gen_range(1..=1_000_000u64),
        side,
        price: 100_000 + if side == Bid { -distance } else { distance },
        qty: rng.gen_range(1..=10_000u64),
        tif: if rng.gen_bool(0.15) { PostOnly } else { Gtc },
        timestamp_ns: base_ns + seq * 1000,
    }
}

fn options(role: NodeRole, storage: &StorageMode) -> GroupOptions {
    let mut opts = GroupOptions::default_for(1, role, storage.clone());
    assert_eq!(opts.install_snapshot_timeout_ms, 5000);
    if let Ok(ms) = var("MATCH_E2E_INSTALL_TIMEOUT_MS") {
        opts.install_snapshot_timeout_ms = ms.parse().unwrap();
    }
    opts.snapshot_schedule = None;
    opts.max_in_snapshot_log_to_keep = 1;
    opts.batcher_config.queue_capacity = 16_384;
    opts.batcher_config.max_batch_size = 1024;
    opts.batcher_config.max_batch_wait = Duration::from_micros(200);
    opts
}

async fn serve(n: &Node, router: &GrpcRouter) -> JoinHandle<()> {
    let any = "127.0.0.1:0".parse().unwrap();
    let served = spawn_grpc_server(any, n.dispatch_table.clone()).await;
    let (addr, server) = served.unwrap();
    router.add_peer(n.node_id, addr);
    server
}

async fn open(id: u64, router: &GrpcRouter, opts: GroupOptions) -> Node {
    let mut n = MultiRaftNode::new(id, router.clone(), Telemetry::new(), WriteTrace::disabled());
    let added = n.add_contract_group(opts, Some(Arc::new(NoopDownstream)), None);
    added.await.unwrap();
    n
}

fn group(n: &Node) -> &ContractGroupHandle {
    n.group(1).unwrap()
}

fn metrics(g: &ContractGroupHandle) -> RaftMetrics<TypeConfig> {
    g.raft.metrics().borrow_watched().clone()
}

fn snapshot_index(g: &ContractGroupHandle) -> u64 {
    metrics(g).snapshot.map_or(0, |id| id.index)
}

fn matched(leader: &ContractGroupHandle, id: u64) -> u64 {
    let progress = metrics(leader).replication.unwrap_or_default();
    progress
        .get(&id)
        .copied()
        .flatten()
        .map_or(0, |id| id.index)
}

async fn confirmed(g: &ContractGroupHandle, index: u64) -> bool {
    let sm = &g.state_machine;
    sm.confirmed_watermark().await == index && sm.pending_len().await == 0
}

async fn publish(learner: &ContractGroupHandle, tip: u64) -> u64 {
    learner.raft.trigger().snapshot().await.unwrap();
    assert!(reached!(SETUP, snapshot_index(learner) >= tip));
    snapshot_index(learner)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn lagging_node_installs_large_snapshot_over_grpc() {
    let orders: u64 = var("MATCH_E2E_SNAPSHOT_ORDERS").map_or(1_000_000, |v| v.parse().unwrap());
    assert!(orders > 0);
    let remote = match var("MATCH_E2E_SNAPSHOT_S3").as_deref() {
        Ok("1") => Some(s3::Endpoint::compatible().await.client()),
        _ => None,
    };
    let dir = tempfile::tempdir().unwrap();
    let storage = StorageMode::Wal {
        root_dir: dir.path().to_path_buf(),
        flush_batch_wait: Duration::ZERO,
    };
    let router = GrpcRouter::default();
    let (mut nodes, mut servers) = (vec![], vec![]);
    for id in 1..=4 {
        let role = [NodeRole::Voter, NodeRole::SnapshotLearner][usize::from(id == 4)];
        let mut opts = options(role, &storage);
        opts.s3_snapshots = remote.clone();
        let n = open(id, &router, opts).await;
        servers.push(serve(&n, &router).await);
        if id != 1 {
            group(&n).raft.runtime_config().elect(false);
        }
        nodes.push(n);
    }
    let peers = |ids: &[u64]| ids.iter().map(|&id| (id, BasicNode::new("peer"))).collect();
    let started = nodes[0].bootstrap_group(1, peers(&[1, 2, 3]), peers(&[4]));
    started.await.unwrap();
    let id = wait_for_leader(&group(&nodes[0]).raft, SETUP)
        .await
        .unwrap();
    let leader = group(&nodes[id as usize - 1]);
    let learner = group(&nodes[3]);

    let base_ns = UNIX_EPOCH.elapsed().unwrap().as_nanos() as u64 - 10_000_000_000;
    let mut rng = StdRng::seed_from_u64(0xba700);
    let commands = (0..orders).map(|seq| resting(seq, base_ns, &mut rng));
    futures::stream::iter(commands)
        .map(|cmd| leader.submit(cmd))
        .buffer_unordered(4096)
        .for_each(|reply| async move { assert!(reply.unwrap().rejection.is_none()) })
        .await;
    for n in &nodes {
        let sm = &group(n).state_machine;
        assert!(reached!(
            SETUP,
            sm.active_orders().await == orders as usize && sm.pending_len().await == 0
        ));
    }
    let tip = leader.state_machine.last_applied_index().await;
    let applied = &learner.state_machine;
    assert!(reached!(SETUP, applied.last_applied_index().await >= tip));

    let first = publish(learner, tip).await;
    assert!(reached!(
        SETUP,
        snapshot_index(leader) == first && metrics(leader).purged.is_some()
    ));
    let bytes = nodes[3].telemetry.snapshot().snapshot_bytes_last;
    let snapshot = leader.raft.get_snapshot().await.unwrap().unwrap();
    if remote.is_some() {
        for g in nodes[..3].iter().map(group) {
            assert!(reached!(SETUP, snapshot_index(g) == first));
            let adopted = g.raft.get_snapshot().await.unwrap().unwrap();
            assert_eq!(adopted.snapshot, snapshot.snapshot);
        }
    }
    let body = snapshot.snapshot.get_ref();
    assert_eq!(body.len() as u64, bytes);
    assert!(body.starts_with(b"MATCH-SM\x03"));
    assert!(orders < 100_000 || bytes < 28 * orders, "{bytes} bytes");
    drop(snapshot);

    let mut next = orders;
    let mut submit = async || {
        let reply = leader.submit(resting(next, base_ns, &mut rng)).await;
        let reply = reply.unwrap();
        assert!(reply.rejection.is_none());
        next += 1;
        reply.applied_log_index
    };
    let tail = submit().await;
    assert!(tail > first);
    assert!(reached!(SETUP, confirmed(leader, tail).await));

    let isolated = GrpcRouter::default();
    let joiner = open(5, &isolated, options(NodeRole::Voter, &storage)).await;
    servers.push(serve(&joiner, &router).await);
    let lagging = group(&joiner);
    let now = Instant::now();
    let added = leader.raft.add_learner(5, BasicNode::new("joiner"), false);
    added.await.unwrap();
    let goal = metrics(leader).last_log_index.unwrap();
    let caught_up = reached!(
        CATCH_UP,
        matched(leader, 5) >= goal
            && lagging.state_machine.last_applied_index().await >= goal
            && confirmed(lagging, tail).await
    );
    let sent = nodes[id as usize - 1].telemetry.group(1);
    let rpc = sent.snapshot_rpc_ns.snapshot();
    let errors = sent.snapshot_rpc_errors.load(Relaxed);
    let built = nodes[3].telemetry.group(1);
    let progress = format!(
        "V3 orders={orders} bytes={bytes} freeze_ms={:.1} build_ms={:.1} rpc_ms={:.1} \
         attempts={} errors={errors} matched={} goal={goal} installed={} catch_up={:?}",
        built.snapshot_freeze_ns.snapshot().mean / 1e6,
        built.snapshot_build_ns.snapshot().mean / 1e6,
        rpc.mean / 1e6,
        rpc.count,
        matched(leader, 5),
        snapshot_index(lagging),
        now.elapsed()
    );
    eprintln!("{progress}");
    assert!(caught_up, "node 5 did not catch up: {progress}");
    assert_eq!(snapshot_index(lagging), first);
    assert_eq!((rpc.count, errors), (1, 0), "snapshot RPC retried");
    assert_eq!(
        lagging.state_machine.active_orders().await,
        orders as usize + 1
    );
    let voter = group(&nodes[2]);
    let post = submit().await;
    assert!(reached!(
        CATCH_UP,
        confirmed(lagging, post).await && matched(leader, 5) >= post
    ));
    assert!(reached!(CATCH_UP, confirmed(voter, post).await));

    servers[2].abort();
    let _ = (&mut servers[2]).await;
    let mut last = post;
    for _ in 0..OUTAGE {
        last = submit().await;
    }
    assert!(reached!(
        SETUP,
        confirmed(leader, last).await && applied.last_applied_index().await >= last
    ));
    let second = publish(learner, last).await;
    let stranded = voter.state_machine.last_applied_index().await;
    assert!(stranded < last);
    assert!(reached!(
        SETUP,
        snapshot_index(leader) == second
            && metrics(leader).purged.is_some_and(|id| id.index > stranded)
    ));
    assert_eq!(voter.state_machine.last_applied_index().await, stranded);

    let now = Instant::now();
    servers.push(serve(&nodes[2], &router).await);
    let goal = metrics(leader).last_log_index.unwrap();
    let recovered = reached!(
        CATCH_UP,
        matched(leader, 3) >= goal && confirmed(voter, last).await
    );
    let progress = format!(
        "voter 3 stranded={stranded} snapshot={second} adopted={} matched={} goal={goal} \
         recovery={:?}",
        snapshot_index(voter),
        matched(leader, 3),
        now.elapsed()
    );
    eprintln!("{progress}");
    assert!(recovered, "voter 3 did not recover: {progress}");
    assert_eq!(snapshot_index(voter), second);
    assert!(reached!(
        CATCH_UP,
        confirmed(lagging, last).await && matched(leader, 5) >= goal
    ));
    let total = (orders + 2 + OUTAGE) as usize;
    let hash = leader.state_machine.state_hash().await;
    for g in [voter, lagging] {
        assert_eq!(g.state_machine.active_orders().await, total);
        assert_eq!(g.state_machine.state_hash().await, hash);
    }
    assert!(dir.path().join("node-5-market-1/snapshot.bin").is_file());
    for n in nodes.into_iter().chain([joiner]) {
        n.shutdown().await;
    }
    let restarted = open(5, &isolated, options(NodeRole::Voter, &storage)).await;
    let sm = &group(&restarted).state_machine;
    assert_eq!(sm.state_hash().await, hash);
    assert_eq!(
        (sm.active_orders().await, sm.pending_len().await),
        (total, 0)
    );
    restarted.shutdown().await;
}
