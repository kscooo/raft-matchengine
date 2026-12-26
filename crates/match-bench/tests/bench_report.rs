use std::process::Command;

use serde_json::{Value, json};

fn bench(args: &str) -> Value {
    let run = Command::new(env!("CARGO_BIN_EXE_match-bench"))
        .args(args.split(' '))
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&run.stderr);
    assert!(run.status.success(), "{stderr}");
    serde_json::from_slice(&run.stdout).unwrap()
}

#[test]
fn every_command_is_counted_once_in_every_mode() {
    for entry in ["queue", "leader", "follower"] {
        let args = "--contracts 4 --groups 2 --concurrency 16 --duration-secs 1 --cross-pct 0";
        let report = bench(&format!("{args} --entry {entry}"));
        assert_eq!(
            (&report["failed"], &report["rejected"]),
            (&json!(0), &json!({}))
        );
        let groups = report["groups"].as_object().unwrap().values();
        let submitted = groups.map(|g| {
            assert!(g["entries_per_batch"]["max"].as_u64() > Some(0));
            assert_eq!(g["batch_size"]["count"], g["raft_write_ns"]["count"]);
            assert!(g["wal_syncs"].as_u64() > Some(0) && g["wal_bytes"].as_u64() > Some(0));
            g["commands_submitted"].as_u64().unwrap()
        });
        let total = submitted.sum::<u64>();
        assert!(total > 100);
        assert_eq!(
            (&report["accepted"], &report["latency_ns"]["count"]),
            (&json!(total), &json!(total))
        );
    }
}

#[test]
fn a_fixed_rate_is_kept() {
    for (concurrency, rate) in [(40, 200.0), (8, 4.0)] {
        let args = "--contracts 4 --groups 4 --duration-secs 1";
        let report = bench(&format!("{args} --concurrency {concurrency} --rate {rate}"));
        let measured = report["tps"].as_f64().unwrap() / rate;
        assert!((0.97..1.03).contains(&measured), "{report}");
    }
}
