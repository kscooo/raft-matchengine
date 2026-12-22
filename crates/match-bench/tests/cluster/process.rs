use std::env::var;
use std::path::Path;
use std::process::Stdio;

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

use super::*;

fn number(key: &str) -> u64 {
    var(key).unwrap().parse().unwrap()
}

fn options(root: &Path, role: NodeRole, endpoint: &s3::Endpoint) -> GroupOptions {
    let mut opts = GroupOptions {
        storage: StorageMode::Wal {
            root_dir: root.into(),
            flush_batch_wait: Duration::ZERO,
        },
        s3_snapshots: Some(endpoint.client()),
        max_in_snapshot_log_to_keep: 1,
        ..memory(role)
    };
    opts.relay_config.watermark_batch_interval = 1;
    opts
}

async fn serve_learner(root: &Path) {
    let endpoint = s3::Endpoint {
        port: number("MATCH_E2E_PORT") as u16,
        prefix: var("MATCH_E2E_PREFIX").unwrap(),
    };
    let mut learner = node(2, &GrpcRouter::default());
    let opts = options(root, SnapshotLearner, &endpoint);
    learner.add_contract_group(opts, None, None).await.unwrap();
    let g = group(&learner);
    assert_eq!(g.watermark().await, number("MATCH_E2E_PREVIOUS"));
    let any = "127.0.0.1:0".parse().unwrap();
    let served = spawn_grpc_server(any, learner.dispatch_table.clone()).await;
    println!("learner={}", served.unwrap().0);
    wait_until!(g.watermark().await >= number("MATCH_E2E_TARGET"));
    g.trigger_snapshot().await;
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
        .args(["--exact", "process::learner_crash_over_grpc", "--nocapture"])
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
        panic!("Learner exited before opening its port");
    });
    router.add_peer(2, addr.await.unwrap());
    child
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learner_crash_over_grpc() {
    if let Some(root) = std::env::var_os("MATCH_E2E_DIR") {
        return serve_learner(Path::new(&root)).await;
    }
    let dir = tempdir().unwrap();
    let root = dir.path();
    let endpoint = s3::Endpoint::compatible().await;
    let mq = MemoryDownstream::new();
    let router = GrpcRouter::default();
    let mut voter = node(1, &router);
    let opts = options(root, Voter, &endpoint);
    let added = voter.add_contract_group(opts, Some(mq.clone()), None);
    added.await.unwrap();
    let mut child = launch(root, &router, &endpoint, 0, 1).await;
    let peer = |id| BTreeMap::from([(id, BasicNode::new("peer"))]);
    voter.bootstrap_group(1, peer(1), peer(2)).await.unwrap();
    let g = group(&voter);
    let cmds = [order(1, Ask), order(2, Bid), order(3, Bid)];
    let first = g.send(cmds[0]).await;
    wait_until!(g.purged() >= Some(first));
    child.kill().await.unwrap();
    let purged = g.purged();
    g.send(cmds[1]).await;
    let last = g.send(cmds[2]).await;
    g.confirm(last).await;
    assert_eq!(g.purged(), purged);
    assert_eq!(mq.snapshot_events(), expected(&cmds));

    let mut child = launch(root, &router, &endpoint, first, last).await;
    g.reconnect(2).await;
    wait_until!(g.purged() >= Some(last));
    assert_eq!(builds(&voter), 0);
    child.kill().await.unwrap();
    finish([voter], &mq).await;
}
