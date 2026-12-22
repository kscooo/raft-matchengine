use match_telemetry::BenchSummary;
use std::time::Duration;
use tempfile::{TempDir, tempdir};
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

async fn bench(dir: &TempDir, args: &str) -> (BenchSummary, String) {
    let report = dir.path().join("summary.json");
    let common = "bench --storage wal --transport grpc --contracts 4 --contracts-per-group 2";
    let args = format!(
        "{common} --duration-secs 1 --out {} {args}",
        report.display()
    );
    let stdout = run(&args).await;
    (BenchSummary::load_json(report).unwrap(), stdout)
}

#[tokio::test]
async fn grpc_wal_cli_measures_each_accepted_command_and_separates_placements() {
    let dir = tempdir().unwrap();
    let trace = dir.path().join("trace.jsonl");
    let tracing = format!("--trace --trace-out {}", trace.display());
    let args = format!("--concurrency 16 --depth 1 --cross-pct 0 {tracing}");
    let (r, stdout) = bench(&dir, &args).await;
    let spans = std::fs::read_to_string(trace).unwrap();
    for line in [
        "Submit -> reply (ok)",
        "Place -> reply (ok)",
        "T4->T5 commit_to_apply",
        "commit-to-apply p99",
        &format!("Alloc: {}", r.allocator),
    ] {
        assert!(stdout.contains(line), "{line}");
    }
    #[cfg(all(feature = "alloc-platform", target_os = "linux"))]
    assert_eq!(r.allocator, "jemalloc");
    #[cfg(all(feature = "alloc-platform", target_os = "macos"))]
    assert_eq!(r.allocator, "mimalloc");
    assert_eq!((r.contracts, r.groups, r.concurrency), (4, 2, 16));
    assert_eq!((r.submission_errors, r.business_rejections), (0, 0));
    assert_eq!(r.submit_ok_ns.count, r.total_commands);
    assert_eq!(r.submit_ok_ns.count, r.telemetry.commands_submitted);
    assert!(r.place_ok_ns.count > 0 && r.place_ok_ns.count < r.total_commands);
    assert_eq!((r.telemetry.groups.len(), r.wal_by_group.len()), (2, 2));
    let (mut replies, mut syncs, mut applied) = (0, 0, 0);
    for id in [1, 3] {
        let g = &r.telemetry.groups[&id];
        let batches = g.batch_size.count;
        assert_eq!(g.entries_per_batch.max, 2);
        assert_eq!(g.entries_per_batch.count, batches);
        assert_eq!((g.raft_write_ns.count, g.write_errors), (batches, 0));
        assert!(g.submit_to_first_rpc_ns.count > 0);
        for hist in [
            &g.replication_rpc_ns,
            &g.wal_flush_ns,
            &g.commit_to_apply_ns,
        ] {
            assert!(hist.p99 > 0);
        }
        assert!((batches..=batches * 2).contains(&g.commit_to_apply_ns.count));
        applied += g.commit_to_apply_ns.count;
        assert!(r.wal_by_group[&id].sync_count > 0);
        syncs += r.wal_by_group[&id].sync_count;
        for contract in [id, id + 1] {
            let hist = &g.contract_submit_ns[&contract];
            assert!(hist.p99 > 0);
            replies += hist.count;
        }
    }
    assert_eq!(syncs, r.wal_flush.as_ref().unwrap().sync_count);
    assert_eq!(replies, r.total_commands);
    assert_eq!(applied, r.telemetry.commit_to_apply_ns.count);
    assert_eq!(applied, r.telemetry.e2e_commit_apply_ns.count);
    for phase in ["replication_rpc", "client_write", "commit_to_apply"] {
        assert!(spans.contains(&format!(r#""phase":"{phase}""#)));
    }
    assert!(spans.contains(r#""peer_id":"#));
    for hist in [
        &r.submit_ok_ns,
        &r.place_ok_ns,
        &r.telemetry.wal_flush_ns,
        &r.telemetry.commit_to_apply_ns,
    ] {
        assert!(hist.p50 > 0 && hist.p50 <= hist.p99 && hist.p99 <= hist.max);
    }
}

#[tokio::test]
async fn dedicated_and_shared_groups_receive_the_requested_command_rates() {
    let args = "--dedicated-contracts 2 --rates 100,100,10,10";
    let (r, _) = bench(&tempdir().unwrap(), args).await;
    let t = &r.telemetry;
    assert_eq!((r.groups, t.e2e_commit_apply_ns.count), (3, 0));
    assert!(t.commit_to_apply_ns.p99 > 0);
    let applied = t.groups.values().map(|g| g.commit_to_apply_ns.count);
    assert_eq!(t.commit_to_apply_ns.count, applied.sum::<u64>());
    for g in [&t.groups[&1], &t.groups[&2]] {
        assert_eq!(g.commit_to_apply_ns.count, g.batch_size.count);
    }
    let totals = (r.load_shed, r.submission_errors, r.total_commands);
    assert_eq!(totals, (0, 0, 220));
    for (id, group, count) in [(1, 1, 100), (2, 2, 100), (3, 3, 10), (4, 3, 10)] {
        assert_eq!(t.groups[&group].contract_submit_ns[&id].count, count);
        assert_eq!(r.scheduled_reply_ns[&id].count, count);
    }
}

#[tokio::test]
async fn five_node_demo_rejects_replayed_market_order_and_converges() {
    let stdout = run("demo").await;
    assert!(stdout.contains("DuplicateOrderId"));
    assert_eq!(stdout.matches("pending=0 active_orders=2").count(), 5);
    assert!(stdout.contains("Downstream contiguous seqs=1..=11"));
}
