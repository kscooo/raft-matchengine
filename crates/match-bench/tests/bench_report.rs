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
                "tcp",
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
    let r = BenchSummary::load_json(report).unwrap();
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
    for id in [1, 3] {
        let g = &r.telemetry.groups[&id];
        assert_eq!(g.entries_per_batch.max, 2);
        assert_eq!(g.entries_per_batch.count, g.batch_size.count);
        assert_eq!(g.raft_write_ns.count, g.batch_size.count);
        assert!(g.submit_to_first_rpc_ns.count > 0);
        assert!(g.replication_rpc_ns.p99 > 0);
        assert!(g.wal_flush_ns.p99 > 0);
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
    let spans = std::fs::read_to_string(trace).unwrap();
    assert!(spans.contains(r#""phase":"replication_rpc""#));
    assert!(spans.contains(r#""phase":"client_write""#));
    assert!(spans.contains(r#""peer_id":"#));
    for hist in [&r.submit_ok_ns, &r.place_ok_ns, &r.telemetry.wal_flush_ns] {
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
                "tcp",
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
async fn gateway_benchmark_cancels_real_sharded_ids_and_counts_durable_replies() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("gateway.json");
    let output = tokio::time::timeout(
        Duration::from_secs(30),
        Command::new(env!("CARGO_BIN_EXE_match-bench"))
            .kill_on_drop(true)
            .args([
                "bench",
                "--storage",
                "wal",
                "--transport",
                "tcp",
                "--contracts",
                "4",
                "--contracts-per-group",
                "4",
                "--concurrency",
                "16",
                "--gateway-shards",
                "4",
                "--duration-secs",
                "1",
                "--depth",
                "1",
                "--cross-pct",
                "0",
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
    assert_eq!((r.gateway_shards, r.groups, r.contracts), (4, 1, 4));
    assert_eq!((r.business_rejections, r.submission_errors), (0, 0));
    assert!(r.place_ok_ns.count > 0 && r.total_commands > r.place_ok_ns.count);
    assert_eq!(r.submit_ok_ns.count, r.total_commands);
    assert!(r.wal_flush.unwrap().sync_count > 0);
}
