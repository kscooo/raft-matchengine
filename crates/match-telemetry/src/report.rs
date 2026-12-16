//! Benchmark summary formatting, JSON persistence, and A/B comparison.

use std::fs;
use std::io;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::hist::{HistStats, TelemetrySnapshot};
use crate::resource::ResourceDelta;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WalFlushSummary {
    pub append_count: u64,
    pub write_count: u64,
    pub sync_count: u64,
    pub write_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchSummary {
    pub tag: String,
    pub allocator: String,
    pub storage_mode: String,
    pub transport_mode: String,
    pub markets: usize,
    pub duration_secs: f64,
    pub total_commands: u64,
    pub throughput_ops_sec: f64,
    pub telemetry: TelemetrySnapshot,
    pub wal_flush: Option<WalFlushSummary>,
    pub resources: ResourceDelta,
}

impl BenchSummary {
    pub fn save_json(&self, path: impl AsRef<Path>) -> io::Result<()> {
        if let Some(parent) = path.as_ref().parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let body = serde_json::to_string_pretty(self).map_err(io::Error::other)?;
        fs::write(path, body)
    }

    pub fn load_json(path: impl AsRef<Path>) -> io::Result<Self> {
        let body = fs::read_to_string(path)?;
        serde_json::from_str(&body).map_err(io::Error::other)
    }

    pub fn format_waterfall(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!(
            "\n==================== Raft MatchEngine Benchmark Report ====================\n"
        ));
        out.push_str(&format!(
            "Tag: {} | Alloc: {} | Storage: {} | Transport: {} | Markets: {}\n",
            self.tag, self.allocator, self.storage_mode, self.transport_mode, self.markets
        ));
        out.push_str(&format!(
            "Duration: {:.2}s | Commands: {} | Throughput: {:.0} ops/s | Trades: {} | Busy: {}\n",
            self.duration_secs,
            self.total_commands,
            self.throughput_ops_sec,
            self.telemetry.trades_executed,
            self.telemetry.busy_rejected,
        ));
        out.push_str(&format!(
            "CPU: user={:.1}ms sys={:.1}ms total={:.1}ms | Peak RSS: {:.1} MB | Pool peak={} grow={}\n",
            self.resources.cpu_user_ms,
            self.resources.cpu_sys_ms,
            self.resources.cpu_total_ms,
            self.resources.max_rss_mb,
            self.telemetry.pool_peak_orders,
            self.telemetry.pool_grow_count,
        ));
        if let Some(w) = &self.wal_flush {
            let syncs_per_append = if w.append_count > 0 {
                w.sync_count as f64 / w.append_count as f64
            } else {
                0.0
            };
            out.push_str(&format!(
                "WAL Flush: appends={} writes={} syncs={} ({:.2} syncs/append) bytes={:.2} MB\n",
                w.append_count,
                w.write_count,
                w.sync_count,
                syncs_per_append,
                w.write_bytes as f64 / (1024.0 * 1024.0),
            ));
        }

        out.push_str(
            "---------------------------------------------------------------------------\n",
        );
        out.push_str(&format!(
            "{:<26} {:>9} {:>10} {:>10} {:>10} {:>10}\n",
            "Phase", "Count", "p50", "p90", "p99", "p99.9"
        ));
        out.push_str(
            "---------------------------------------------------------------------------\n",
        );

        let rows: [(&str, &HistStats, bool); 13] = [
            (
                "T0->T1 batch_wait",
                &self.telemetry.ingest_batch_wait_ns,
                true,
            ),
            ("batch_size (cmds)", &self.telemetry.batch_size, false),
            ("T1->T2 raft_intake", &self.telemetry.raft_intake_ns, true),
            ("T2->T3a wal_append", &self.telemetry.wal_append_ns, true),
            ("T2->T3b wal_flush", &self.telemetry.wal_flush_ns, true),
            ("T2->T4 repl_rpc_rtt", &self.telemetry.repl_rpc_rtt_ns, true),
            (
                "T4->T5 commit_to_apply",
                &self.telemetry.commit_to_apply_ns,
                true,
            ),
            ("T5->T6 match_batch", &self.telemetry.match_batch_ns, true),
            ("T5->T6 match_cmd", &self.telemetry.match_cmd_ns, true),
            (
                "T0->T6 e2e_apply",
                &self.telemetry.e2e_commit_apply_ns,
                true,
            ),
            ("T6->T7 relay_deliver", &self.telemetry.relay_deliver_ns, true),
            ("T7->T8 watermark_rt", &self.telemetry.watermark_rt_ns, true),
            ("md_learner_e2e", &self.telemetry.md_learner_e2e_ns, true),
        ];

        for (label, s, is_time) in rows {
            if s.count == 0 {
                continue;
            }
            if is_time {
                out.push_str(&format!(
                    "{:<26} {:>9} {:>10} {:>10} {:>10} {:>10}\n",
                    label,
                    s.count,
                    fmt_ns(s.p50),
                    fmt_ns(s.p90),
                    fmt_ns(s.p99),
                    fmt_ns(s.p999),
                ));
            } else {
                out.push_str(&format!(
                    "{:<26} {:>9} {:>10} {:>10} {:>10} {:>10}\n",
                    label, s.count, s.p50, s.p90, s.p99, s.p999,
                ));
            }
        }
        out.push_str(
            "===========================================================================\n",
        );
        out
    }
}

pub fn compare_summaries(base: &BenchSummary, cand: &BenchSummary) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "\n==================== A/B Benchmark Diff ====================\n"
    ));
    out.push_str(&format!(
        "Baseline : {} ({}, {}, {} markets)\n",
        base.tag, base.allocator, base.storage_mode, base.markets
    ));
    out.push_str(&format!(
        "Candidate: {} ({}, {}, {} markets)\n",
        cand.tag, cand.allocator, cand.storage_mode, cand.markets
    ));
    out.push_str("------------------------------------------------------------\n");
    out.push_str(&format!(
        "{:<26} {:>12} {:>12} {:>10}\n",
        "Metric", "Baseline", "Candidate", "Delta"
    ));
    out.push_str("------------------------------------------------------------\n");

    let ops_delta = pct_delta(base.throughput_ops_sec, cand.throughput_ops_sec);
    out.push_str(&format!(
        "{:<26} {:>10.0}/s {:>10.0}/s {:>+9.1}%\n",
        "Throughput", base.throughput_ops_sec, cand.throughput_ops_sec, ops_delta
    ));

    let pairs: [(&str, u64, u64); 7] = [
        (
            "E2E apply p50",
            base.telemetry.e2e_commit_apply_ns.p50,
            cand.telemetry.e2e_commit_apply_ns.p50,
        ),
        (
            "E2E apply p99",
            base.telemetry.e2e_commit_apply_ns.p99,
            cand.telemetry.e2e_commit_apply_ns.p99,
        ),
        (
            "WAL flush p99",
            base.telemetry.wal_flush_ns.p99,
            cand.telemetry.wal_flush_ns.p99,
        ),
        (
            "Repl RPC RTT p99",
            base.telemetry.repl_rpc_rtt_ns.p99,
            cand.telemetry.repl_rpc_rtt_ns.p99,
        ),
        (
            "Match batch p99",
            base.telemetry.match_batch_ns.p99,
            cand.telemetry.match_batch_ns.p99,
        ),
        (
            "Match cmd p99",
            base.telemetry.match_cmd_ns.p99,
            cand.telemetry.match_cmd_ns.p99,
        ),
        (
            "Relay deliver p99",
            base.telemetry.relay_deliver_ns.p99,
            cand.telemetry.relay_deliver_ns.p99,
        ),
    ];

    for (label, b, c) in pairs {
        if b == 0 && c == 0 {
            continue;
        }
        let d = pct_delta(b as f64, c as f64);
        out.push_str(&format!(
            "{:<26} {:>12} {:>12} {:>+9.1}%\n",
            label,
            fmt_ns(b),
            fmt_ns(c),
            d
        ));
    }

    let cpu_d = pct_delta(base.resources.cpu_total_ms, cand.resources.cpu_total_ms);
    out.push_str(&format!(
        "{:<26} {:>10.1}ms {:>10.1}ms {:>+9.1}%\n",
        "Total CPU", base.resources.cpu_total_ms, cand.resources.cpu_total_ms, cpu_d
    ));
    out.push_str("============================================================\n");
    out
}

fn pct_delta(base: f64, cand: f64) -> f64 {
    if base.abs() < f64::EPSILON {
        0.0
    } else {
        (cand - base) / base * 100.0
    }
}

pub fn fmt_ns(ns: u64) -> String {
    if ns >= 1_000_000 {
        format!("{:.2}ms", ns as f64 / 1_000_000.0)
    } else if ns >= 1_000 {
        format!("{:.1}us", ns as f64 / 1_000.0)
    } else {
        format!("{ns}ns")
    }
}
