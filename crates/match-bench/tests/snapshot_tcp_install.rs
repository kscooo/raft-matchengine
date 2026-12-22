use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use match_core::{MatchCommand, Side, TimeInForce};
use match_raft::{
    BatcherConfig, GroupOptions, GrpcRouter, MultiRaftNode, NodeId, NodeRole, NoopDownstream,
    StorageMode, spawn_grpc_server, wait_for_leader,
};
use match_telemetry::{Telemetry, WriteTrace};
use openraft::{BasicNode, async_runtime::WatchReceiver};
use rand::{Rng, SeedableRng, rngs::StdRng};
use tokio::time::{sleep, timeout};

#[path = "cluster/s3.rs"]
mod s3;

const SETUP: Duration = Duration::from_secs(300);
const CATCH_UP: Duration = Duration::from_secs(20);
const OUTAGE: u64 = 64;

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
    let side = if rng.gen_bool(0.5) {
        Side::Bid
    } else {
        Side::Ask
    };
    let distance = rng.gen_range(1..=500i64);
    MatchCommand::PlaceLimit {
        order_id: ((200_000_000_000 + seq / 200) << 22) | ((seq % 32) << 12) | (seq % 200),
        user_id: rng.gen_range(1..=1_000_000u64),
        side,
        price: if side == Side::Bid {
            100_000 - distance
        } else {
            100_000 + distance
        },
        qty: rng.gen_range(1..=10_000u64),
        tif: if rng.gen_bool(0.15) {
            TimeInForce::PostOnly
        } else {
            TimeInForce::Gtc
        },
        timestamp_ns: base_ns + seq * 1000,
    }
}

fn options(role: NodeRole, storage: &StorageMode) -> GroupOptions {
    let mut opts = GroupOptions::default_for(1, role, storage.clone());
    assert_eq!(opts.install_snapshot_timeout_ms, 5000);
    if let Ok(ms) = std::env::var("MATCH_E2E_INSTALL_TIMEOUT_MS") {
        opts.install_snapshot_timeout_ms = ms.parse().unwrap();
    }
    opts.snapshot_schedule = None;
    opts.max_in_snapshot_log_to_keep = 1;
    opts.batcher_config = BatcherConfig {
        queue_capacity: 16_384,
        max_batch_size: 1024,
        max_batch_wait: Duration::from_micros(200),
        ..Default::default()
    };
    opts
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn lagging_node_installs_large_snapshot_over_tcp() {
    let orders: u64 =
        std::env::var("MATCH_E2E_SNAPSHOT_ORDERS").map_or(1_000_000, |v| v.parse().unwrap());

    assert!(orders > 0);
    let remote = if std::env::var("MATCH_E2E_SNAPSHOT_S3").as_deref() == Ok("1") {
        Some(s3::Endpoint::compatible().await.client())
    } else {
        None
    };
    let dir = tempfile::tempdir().unwrap();
    let storage = StorageMode::Wal {
        root_dir: dir.path().to_path_buf(),
        flush_batch_wait: Duration::ZERO,
    };
    let router = GrpcRouter::new(HashMap::new(), Telemetry::new());
    let mut peers: BTreeMap<NodeId, BasicNode> = BTreeMap::new();
    let mut nodes = Vec::new();
    let mut servers = Vec::new();
    for id in 1..=4u64 {
        let role = if id == 4 {
            NodeRole::SnapshotLearner
        } else {
            NodeRole::Voter
        };
        let mut node =
            MultiRaftNode::new(id, router.clone(), Telemetry::new(), WriteTrace::disabled());
        let (addr, server) =
            spawn_grpc_server("127.0.0.1:0".parse().unwrap(), node.dispatch_table.clone())
                .await
                .unwrap();
        router.add_peer(id, addr);
        peers.insert(id, BasicNode::new(addr.to_string()));
        let mut opts = options(role, &storage);
        opts.s3_snapshots = remote.clone();
        node.add_contract_group(opts, Some(Arc::new(NoopDownstream)), None)
            .await
            .unwrap();
        if id != 1 {
            node.group(1).unwrap().raft.runtime_config().elect(false);
        }
        nodes.push(node);
        servers.push(server);
    }
    let learners = peers.split_off(&4);
    nodes[0].bootstrap_group(1, peers, learners).await.unwrap();
    let leader_id = wait_for_leader(&nodes[0].group(1).unwrap().raft, Duration::from_secs(5))
        .await
        .unwrap();
    let leader = nodes[leader_id as usize - 1].group(1).unwrap();
    let learner = nodes[3].group(1).unwrap();

    let base_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
        - 10_000_000_000;
    let mut rng = StdRng::seed_from_u64(0xba700);
    let commands = (0..orders).map(|seq| resting(seq, base_ns, &mut rng));
    let batcher = leader.batcher(1).unwrap().clone();
    futures::stream::iter(commands)
        .map(|cmd| {
            let batcher = batcher.clone();
            async move { batcher.submit(cmd).await }
        })
        .buffer_unordered(4096)
        .for_each(|reply| async move {
            assert!(reply.unwrap().rejection.is_none());
        })
        .await;

    for n in &nodes {
        let sm = &n.group(1).unwrap().state_machine;
        assert!(reached!(
            SETUP,
            sm.active_orders().await == orders as usize && sm.pending_len().await == 0
        ));
    }
    let tip = leader.state_machine.last_applied_index().await;
    assert!(reached!(
        SETUP,
        learner.state_machine.last_applied_index().await >= tip
    ));

    learner.raft.trigger().snapshot().await.unwrap();
    assert!(reached!(
        SETUP,
        learner
            .raft
            .metrics()
            .borrow_watched()
            .snapshot
            .is_some_and(|id| id.index >= tip)
    ));
    let snapshot_index = learner
        .raft
        .metrics()
        .borrow_watched()
        .snapshot
        .unwrap()
        .index;
    assert!(reached!(
        SETUP,
        leader
            .raft
            .metrics()
            .borrow_watched()
            .snapshot
            .is_some_and(|id| id.index == snapshot_index)
            && leader.raft.metrics().borrow_watched().purged.is_some()
    ));
    let snapshot_bytes = nodes[3]
        .telemetry
        .snapshot_bytes_last
        .load(Ordering::Relaxed);

    let snapshot = leader.raft.get_snapshot().await.unwrap().unwrap();
    if remote.is_some() {
        for n in &nodes[..3] {
            let raft = &n.group(1).unwrap().raft;
            assert!(reached!(
                SETUP,
                raft.metrics()
                    .borrow_watched()
                    .snapshot
                    .is_some_and(|id| id.index == snapshot_index)
            ));
            assert_eq!(
                raft.get_snapshot().await.unwrap().unwrap().snapshot,
                snapshot.snapshot
            );
        }
    }
    let body = snapshot.snapshot.get_ref();
    assert_eq!(body.len() as u64, snapshot_bytes);
    assert!(body.starts_with(b"MATCH-SM\x03"));
    if orders >= 100_000 {
        assert!(
            snapshot_bytes < 28 * orders,
            "V3 exceeded half the raw order size"
        );
    }
    drop(snapshot);

    let tail = leader
        .submit(resting(orders, base_ns, &mut rng))
        .await
        .unwrap();
    assert!(tail.rejection.is_none() && tail.applied_log_index > snapshot_index);
    assert!(reached!(
        SETUP,
        leader.state_machine.confirmed_watermark().await == tail.applied_log_index
    ));

    let isolated = GrpcRouter::new(HashMap::new(), Telemetry::new());
    let mut joiner = MultiRaftNode::new(
        5,
        isolated.clone(),
        Telemetry::new(),
        WriteTrace::disabled(),
    );
    let (addr, server) = spawn_grpc_server(
        "127.0.0.1:0".parse().unwrap(),
        joiner.dispatch_table.clone(),
    )
    .await
    .unwrap();
    router.add_peer(5, addr);
    servers.push(server);
    joiner
        .add_contract_group(
            options(NodeRole::Voter, &storage),
            Some(Arc::new(NoopDownstream)),
            None,
        )
        .await
        .unwrap();
    let lagging = joiner.group(1).unwrap();

    let started = Instant::now();
    leader
        .raft
        .add_learner(5, BasicNode::new(addr.to_string()), false)
        .await
        .unwrap();
    let goal = leader
        .raft
        .metrics()
        .borrow_watched()
        .last_log_index
        .unwrap();
    let matched = |node: NodeId| {
        leader
            .raft
            .metrics()
            .borrow_watched()
            .replication
            .as_ref()
            .and_then(|r| r.get(&node))
            .and_then(|v| *v)
            .map_or(0, |id| id.index)
    };
    let caught_up = reached!(
        CATCH_UP,
        matched(5) >= goal
            && lagging.state_machine.last_applied_index().await >= goal
            && lagging.state_machine.confirmed_watermark().await == tail.applied_log_index
            && lagging.state_machine.pending_len().await == 0
    );
    let applied = lagging.state_machine.last_applied_index().await;
    let installed = lagging
        .raft
        .metrics()
        .borrow_watched()
        .snapshot
        .map_or(0, |id| id.index);

    let metrics = nodes[leader_id as usize - 1].telemetry.group(1);
    let rpc = metrics.snapshot_rpc_ns.snapshot();
    let errors = metrics.snapshot_rpc_errors.load(Ordering::Relaxed);
    let builds = nodes[3].telemetry.group(1);
    eprintln!(
        "V3 orders={orders} bytes={snapshot_bytes} freeze_ms={:.1} build_ms={:.1} rpc_ms={:.1} attempts={} errors={errors} matched={} catch_up={:?}",
        builds.snapshot_freeze_ns.snapshot().mean / 1e6,
        builds.snapshot_build_ns.snapshot().mean / 1e6,
        rpc.mean / 1e6,
        rpc.count,
        matched(5),
        started.elapsed()
    );
    assert!(
        caught_up,
        "node 5 applied {applied} of {goal} within {CATCH_UP:?}; {orders} orders, \
         {snapshot_bytes} snapshot bytes, snapshot index {snapshot_index}, installed {installed}"
    );
    assert_eq!(installed, snapshot_index);
    assert_eq!((rpc.count, errors), (1, 0), "snapshot RPC retried");
    assert_eq!(
        lagging.state_machine.active_orders().await,
        orders as usize + 1
    );
    let post = leader
        .submit(resting(orders + 1, base_ns, &mut rng))
        .await
        .unwrap();
    assert!(post.rejection.is_none());
    assert!(reached!(
        CATCH_UP,
        lagging.state_machine.confirmed_watermark().await == post.applied_log_index
            && matched(5) >= post.applied_log_index
    ));

    let voter = nodes[2].group(1).unwrap();
    assert!(reached!(
        CATCH_UP,
        voter.state_machine.confirmed_watermark().await == post.applied_log_index
    ));
    servers[2].abort();
    let _ = (&mut servers[2]).await;
    let mut last = post.applied_log_index;
    for seq in 0..OUTAGE {
        let reply = leader
            .submit(resting(orders + 2 + seq, base_ns, &mut rng))
            .await
            .unwrap();
        assert!(reply.rejection.is_none());
        last = reply.applied_log_index;
    }
    assert!(reached!(
        SETUP,
        leader.state_machine.confirmed_watermark().await == last
            && learner.state_machine.last_applied_index().await >= last
    ));
    learner.raft.trigger().snapshot().await.unwrap();
    assert!(reached!(
        SETUP,
        learner
            .raft
            .metrics()
            .borrow_watched()
            .snapshot
            .is_some_and(|id| id.index >= last)
    ));
    let second = learner
        .raft
        .metrics()
        .borrow_watched()
        .snapshot
        .unwrap()
        .index;
    let stranded = voter.state_machine.last_applied_index().await;
    assert!(stranded < last);
    assert!(reached!(SETUP, {
        let m = leader.raft.metrics().borrow_watched().clone();
        m.snapshot.is_some_and(|id| id.index == second)
            && m.purged.is_some_and(|id| id.index > stranded)
    }));
    assert_eq!(voter.state_machine.last_applied_index().await, stranded);

    let reconnected = Instant::now();
    let (addr, server) = spawn_grpc_server(
        "127.0.0.1:0".parse().unwrap(),
        nodes[2].dispatch_table.clone(),
    )
    .await
    .unwrap();
    router.add_peer(3, addr);
    servers.push(server);
    let goal = leader
        .raft
        .metrics()
        .borrow_watched()
        .last_log_index
        .unwrap();
    let recovered = reached!(
        CATCH_UP,
        matched(3) >= goal
            && voter.state_machine.confirmed_watermark().await == last
            && voter.state_machine.pending_len().await == 0
    );
    let adopted = voter
        .raft
        .metrics()
        .borrow_watched()
        .snapshot
        .map_or(0, |id| id.index);
    eprintln!(
        "voter 3 stranded={stranded} snapshot={second} adopted={adopted} matched={} recovery={:?}",
        matched(3),
        reconnected.elapsed()
    );
    assert!(
        recovered,
        "voter 3 stayed at {} of {goal} within {CATCH_UP:?} after reconnecting",
        voter.state_machine.last_applied_index().await
    );
    assert_eq!(adopted, second);
    assert_eq!(
        voter.state_machine.active_orders().await,
        (orders + 2 + OUTAGE) as usize
    );
    assert!(reached!(
        CATCH_UP,
        lagging.state_machine.confirmed_watermark().await == last && matched(5) >= goal
    ));
    let hash = leader.state_machine.state_hash().await;
    assert_eq!(voter.state_machine.state_hash().await, hash);
    assert_eq!(lagging.state_machine.state_hash().await, hash);
    assert!(dir.path().join("node-5-market-1/snapshot.bin").is_file());
    joiner.shutdown().await;
    for n in nodes {
        n.shutdown().await;
    }
    let mut restarted = MultiRaftNode::new(5, isolated, Telemetry::new(), WriteTrace::disabled());
    let restored = restarted
        .add_contract_group(
            options(NodeRole::Voter, &storage),
            Some(Arc::new(NoopDownstream)),
            None,
        )
        .await
        .unwrap();
    assert_eq!(restored.state_machine.state_hash().await, hash);
    assert_eq!(
        restored.state_machine.active_orders().await,
        (orders + 2 + OUTAGE) as usize
    );
    assert_eq!(restored.state_machine.pending_len().await, 0);
    restarted.shutdown().await;
    for s in servers {
        s.abort();
    }
}
