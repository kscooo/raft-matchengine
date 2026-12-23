use std::time::Duration;

use serde_json::Value;
use tokio::process::Command;

async fn run(args: &str) -> String {
    let run = Command::new(env!("CARGO_BIN_EXE_match-bench"))
        .kill_on_drop(true)
        .args(args.split_whitespace())
        .output();
    let output = tokio::time::timeout(Duration::from_secs(30), run).await;
    let output = output.unwrap().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    String::from_utf8(output.stdout).unwrap()
}

async fn bench(args: &str) -> (Value, String) {
    let dir = tempfile::tempdir().unwrap();
    let report = dir.path().join("summary.json");
    let common = "bench --contracts 4 --contracts-per-group 2 --duration-secs 1";
    let stdout = run(&format!("{common} --out {} {args}", report.display())).await;
    let json = std::fs::read(report).unwrap();
    (serde_json::from_slice(&json).unwrap(), stdout)
}

fn count(hist: &Value) -> u64 {
    hist["count"].as_u64().unwrap()
}

#[tokio::test]
async fn cli_measures_each_accepted_command_and_separates_placements() {
    let (r, stdout) = bench("--concurrency 16 --depth 1 --cross-pct 0").await;
    #[cfg(all(feature = "alloc-platform", target_os = "linux"))]
    assert!(stdout.contains("alloc jemalloc"), "{stdout}");
    assert!(
        stdout.contains("contracts 4 | groups 2 | workers 16"),
        "{stdout}"
    );
    assert_eq!(r["submission_errors"], 0);
    assert_eq!(r["rejections"], serde_json::json!({}));
    let total = count(&r["submit_ok_ns"]);
    let placed = count(&r["place_ok_ns"]);
    assert!(placed > 0 && placed < total);
    assert_eq!(r["groups"].as_object().unwrap().len(), 2);
    let (mut replies, mut submitted) = (0, 0);
    for id in [1, 3] {
        let g = &r["groups"][id.to_string()];
        let batches = count(&g["batch_size"]);
        assert_eq!(g["entries_per_batch"]["max"], 2);
        assert_eq!(count(&g["entries_per_batch"]), batches);
        assert_eq!(count(&g["raft_write_ns"]), batches);
        assert!((batches..=batches * 2).contains(&count(&g["commit_to_apply_ns"])));
        assert_eq!(g["write_errors"], 0);
        assert!(g["wal_syncs"].as_u64() > Some(0) && g["wal_bytes"].as_u64() > Some(0));
        submitted += g["commands_submitted"].as_u64().unwrap();
        for hist in [
            "submit_to_first_rpc_ns",
            "replication_rpc_ns",
            "wal_flush_ns",
            "commit_to_apply_ns",
        ] {
            let at = |p| g[hist][p].as_u64().unwrap();
            let ordered = at("p50") > 0 && at("p50") <= at("p99") && at("p99") <= at("max");
            assert!(ordered, "{hist}");
        }
        for contract in [id, id + 1] {
            replies += count(&g["contract_submit_ns"][contract.to_string()]);
        }
    }
    assert_eq!((replies, submitted), (total, total));
}

#[tokio::test]
async fn dedicated_and_shared_groups_receive_the_requested_command_rates() {
    let (r, _) = bench("--dedicated-contracts 2 --rates 100,100,10,10").await;
    assert_eq!(r["groups"].as_object().unwrap().len(), 3);
    assert_eq!(
        (&r["load_shed"], &r["submission_errors"]),
        (&0.into(), &0.into())
    );
    assert_eq!(count(&r["submit_ok_ns"]), 220);
    for (id, group, expected) in [
        ("1", "1", 100),
        ("2", "2", 100),
        ("3", "3", 10),
        ("4", "3", 10),
    ] {
        let submitted = &r["groups"][group]["contract_submit_ns"][id];
        assert_eq!(count(submitted), expected);
        assert_eq!(count(&r["scheduled_reply_ns"][id]), expected);
    }
}

#[tokio::test]
async fn five_node_demo_rejects_replayed_market_order_and_converges() {
    let stdout = run("demo").await;
    assert!(stdout.contains("DuplicateOrderId"));
    assert_eq!(stdout.matches("pending=0 active_orders=2").count(), 5);
    assert!(stdout.contains("Downstream contiguous seqs=1..=11"));
}
