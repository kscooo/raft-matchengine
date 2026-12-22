use match_telemetry::BenchSummary;
use std::time::Duration;
use tokio::process::Command;

#[tokio::test]
async fn tcp_wal_cli_measures_each_accepted_command_and_separates_placements() {
    let dir = tempfile::tempdir().unwrap();
    let report = dir.path().join("summary.json");
    let trace = dir.path().join("trace.jsonl");
    let output = tokio::time::timeout(
        Duration::from_secs(30),
        Command::new(env!("CARGO_BIN_EXE_match-bench"))
            .kill_on_drop(true)
            .args([
                "bench",
                "--storage",
                "wal",
                "--transport",
                "grpc",
                "--contracts",
                "4",
                "--contracts-per-group",
                "2",
                "--concurrency",
                "16",
                "--duration-secs",
                "1",
                "--depth",
                "1",
                "--cross-pct",
                "0",
                "--out",
            ])
            .arg(&report)
            .args(["--trace", "--trace-out"])
            .arg(&trace)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("Submit -> reply (ok)"));
    assert!(stdout.contains("Place -> reply (ok)"));
    assert!(stdout.contains("T4->T5 commit_to_apply"));
    assert!(stdout.contains("commit-to-apply p99"));
    let r = BenchSummary::load_json(report).unwrap();
    #[cfg(all(feature = "alloc-platform", target_os = "linux"))]
    assert_eq!(r.allocator, "jemalloc");
    #[cfg(all(feature = "alloc-platform", target_os = "macos"))]
    assert_eq!(r.allocator, "mimalloc");
    assert!(stdout.contains(&format!("Alloc: {}", r.allocator)));
    assert_eq!((r.contracts, r.groups, r.concurrency), (4, 2, 16));
    assert_eq!(r.submission_errors, 0);
    assert_eq!(r.business_rejections, 0);
    assert_eq!(r.submit_ok_ns.count, r.total_commands);
    assert_eq!(r.submit_ok_ns.count, r.telemetry.commands_submitted);
    assert!(r.place_ok_ns.count > 0 && r.place_ok_ns.count < r.total_commands);
    assert!(r.wal_flush.as_ref().unwrap().sync_count > 0);
    assert_eq!(r.telemetry.groups.len(), 2);
    assert_eq!(r.wal_by_group.len(), 2);
    let mut replies = 0;
    let mut syncs = 0;
    let mut applied = 0;
    for id in [1, 3] {
        let g = &r.telemetry.groups[&id];
        assert_eq!(g.entries_per_batch.max, 2);
        assert_eq!(g.entries_per_batch.count, g.batch_size.count);
        assert_eq!(g.raft_write_ns.count, g.batch_size.count);
        assert!(g.submit_to_first_rpc_ns.count > 0);
        assert!(g.replication_rpc_ns.p99 > 0);
        assert!(g.wal_flush_ns.p99 > 0);
        assert!(g.commit_to_apply_ns.p99 > 0);
        assert!(g.commit_to_apply_ns.count >= g.batch_size.count);
        assert!(g.commit_to_apply_ns.count <= g.batch_size.count * 2);
        applied += g.commit_to_apply_ns.count;
        assert_eq!(g.write_errors, 0);
        assert!(r.wal_by_group[&id].sync_count > 0);
        syncs += r.wal_by_group[&id].sync_count;
        for cid in [id, id + 1] {
            let h = &g.contract_submit_ns[&cid];
            assert!(h.p99 > 0);
            replies += h.count;
        }
    }
    assert_eq!(syncs, r.wal_flush.as_ref().unwrap().sync_count);
    assert_eq!(replies, r.total_commands);
    assert_eq!(applied, r.telemetry.commit_to_apply_ns.count);
    assert_eq!(applied, r.telemetry.e2e_commit_apply_ns.count);
    let spans = std::fs::read_to_string(trace).unwrap();
    assert!(spans.contains(r#""phase":"replication_rpc""#));
    assert!(spans.contains(r#""phase":"client_write""#));
    assert!(spans.contains(r#""phase":"commit_to_apply""#));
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
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rates.json");
    let output = tokio::time::timeout(
        Duration::from_secs(30),
        Command::new(env!("CARGO_BIN_EXE_match-bench"))
            .kill_on_drop(true)
            .args([
                "bench",
                "--storage",
                "wal",
                "--transport",
                "grpc",
                "--contracts",
                "4",
                "--dedicated-contracts",
                "2",
                "--contracts-per-group",
                "2",
                "--rates",
                "100,100,10,10",
                "--duration-secs",
                "1",
                "--out",
            ])
            .arg(&path)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let r = BenchSummary::load_json(path).unwrap();
    assert_eq!(r.groups, 3);
    assert_eq!(r.telemetry.e2e_commit_apply_ns.count, 0);
    assert!(r.telemetry.commit_to_apply_ns.p99 > 0);
    assert_eq!(
        r.telemetry.commit_to_apply_ns.count,
        r.telemetry
            .groups
            .values()
            .map(|g| g.commit_to_apply_ns.count)
            .sum::<u64>()
    );
    for id in [1, 2] {
        let g = &r.telemetry.groups[&id];
        assert_eq!(g.commit_to_apply_ns.count, g.batch_size.count);
    }
    assert_eq!(
        (r.load_shed, r.submission_errors, r.total_commands),
        (0, 0, 220)
    );
    for (id, group, count) in [(1, 1, 100), (2, 2, 100), (3, 3, 10), (4, 3, 10)] {
        let actual = &r.telemetry.groups[&group].contract_submit_ns[&id];
        assert_eq!(actual.count, count);
        assert_eq!(r.scheduled_reply_ns[&id].count, count);
    }
}

#[tokio::test]
async fn five_node_demo_rejects_replayed_market_order_and_converges() {
    let output = tokio::time::timeout(
        Duration::from_secs(30),
        Command::new(env!("CARGO_BIN_EXE_match-bench"))
            .kill_on_drop(true)
            .arg("demo")
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("DuplicateOrderId"));
    assert_eq!(stdout.matches("pending=0 active_orders=2").count(), 5);
    assert!(stdout.contains("Downstream contiguous seqs=1..=11"));
}
