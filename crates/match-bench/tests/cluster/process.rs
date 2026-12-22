use std::path::Path;
use std::process::Stdio;

use match_raft::{GrpcRouter, spawn_grpc_server};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

use super::*;

fn options(root: &Path, role: NodeRole, endpoint: &s3::Endpoint) -> GroupOptions {
    let mut opts = GroupOptions::default_for(
        1,
        role,
        StorageMode::Wal {
            root_dir: root.join("logs"),
            flush_batch_wait: Duration::ZERO,
        },
    );
    opts.s3_snapshots = Some(endpoint.client());
    opts.relay_config.watermark_batch_interval = 1;
    opts.max_in_snapshot_log_to_keep = 1;
    opts
}

async fn serve_learner(root: &Path) {
    let endpoint = s3::Endpoint {
        port: std::env::var("MATCH_E2E_PORT").unwrap().parse().unwrap(),
        prefix: std::env::var("MATCH_E2E_PREFIX").unwrap(),
    };
    let previous: u64 = std::env::var("MATCH_E2E_PREVIOUS")
        .unwrap()
        .parse()
        .unwrap();
    let through: u64 = std::env::var("MATCH_E2E_TARGET").unwrap().parse().unwrap();
    let telemetry = Telemetry::new();
    let router = GrpcRouter::new(Default::default(), telemetry.clone());
    let mut learner = MultiRaftNode::new(2, router, telemetry, WriteTrace::disabled());
    learner
        .add_contract_group(
            options(root, NodeRole::SnapshotLearner, &endpoint),
            None,
            None,
        )
        .await
        .unwrap();
    let g = learner.group(1).unwrap();
    assert_eq!(g.state_machine.confirmed_watermark().await, previous);
    let (addr, _server) = spawn_grpc_server(
        "127.0.0.1:0".parse().unwrap(),
        learner.dispatch_table.clone(),
    )
    .await
    .unwrap();
    println!("learner={addr}");
    wait_until!(g.state_machine.confirmed_watermark().await >= through);
    g.raft.trigger().snapshot().await.unwrap();
    sleep(Duration::from_secs(60)).await;
}

async fn launch(
    root: &Path,
    router: &GrpcRouter,
    endpoint: &s3::Endpoint,
    previous: u64,
    through: u64,
) -> Child {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "process::learner_crash_over_tcp", "--nocapture"])
        .env("MATCH_E2E_DIR", root)
        .env("MATCH_E2E_PORT", endpoint.port.to_string())
        .env("MATCH_E2E_PREFIX", &endpoint.prefix)
        .env("MATCH_E2E_PREVIOUS", previous.to_string())
        .env("MATCH_E2E_TARGET", through.to_string())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let addr = timeout(WAIT, async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if let Some((_, addr)) = line.split_once("learner=") {
                return addr.parse().unwrap();
            }
        }
        panic!("Learner exited before opening the TCP port");
    })
    .await
    .unwrap();
    router.add_peer(2, addr);
    child
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learner_crash_over_tcp() {
    if let Some(root) = std::env::var_os("MATCH_E2E_DIR") {
        return serve_learner(Path::new(&root)).await;
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let endpoint = s3::Endpoint::compatible().await;
    let sink = MemoryDownstream::new();
    let telemetry = Telemetry::new();
    let router = GrpcRouter::new(Default::default(), telemetry.clone());
    let mut voter = MultiRaftNode::new(1, router.clone(), telemetry, WriteTrace::disabled());
    voter
        .add_contract_group(
            options(root, NodeRole::Voter, &endpoint),
            Some(sink.clone()),
            None,
        )
        .await
        .unwrap();
    let mut child = launch(root, &router, &endpoint, 0, 1).await;
    voter
        .bootstrap_group(
            1,
            BTreeMap::from([(1, BasicNode::new("voter"))]),
            BTreeMap::from([(2, BasicNode::new("learner"))]),
        )
        .await
        .unwrap();
    let g = voter.group(1).unwrap();
    let metrics = g.raft.metrics();
    let cmds = [
        order(1, Side::Ask),
        order(2, Side::Bid),
        order(3, Side::Bid),
    ];
    let first = submit(g, cmds[0]).await;
    wait_until!(
        metrics
            .borrow_watched()
            .purged
            .is_some_and(|id| id.index >= first)
    );
    child.kill().await.unwrap();
    let purged = metrics.borrow_watched().purged;
    submit(g, cmds[1]).await;
    let last = submit(g, cmds[2]).await;
    wait_until!(g.state_machine.confirmed_watermark().await == last);
    assert_eq!(metrics.borrow_watched().purged, purged);
    assert_eq!(sink.snapshot_events(), expected(&cmds));

    let mut replacement = launch(root, &router, &endpoint, first, last).await;
    g.raft.trigger().reset_backoff([2]).await.unwrap();
    wait_until!(
        metrics
            .borrow_watched()
            .purged
            .is_some_and(|id| id.index >= last)
    );
    assert_eq!(voter.telemetry.snapshot_build_ns.snapshot().count, 0);
    assert_eq!(sink.duplicate_event_count(), 0);
    replacement.kill().await.unwrap();
    voter.shutdown().await;
}
