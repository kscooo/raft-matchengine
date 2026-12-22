use std::collections::BTreeMap;
use std::path::Path;
use std::{fmt, fs, io};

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

impl WalFlushSummary {
    pub fn merge(&mut self, other: &Self) {
        self.append_count += other.append_count;
        self.write_count += other.write_count;
        self.sync_count += other.sync_count;
        self.write_bytes += other.write_bytes;
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchSummary {
    pub tag: String,
    pub allocator: String,
    pub storage_mode: String,
    pub transport_mode: String,
    #[serde(alias = "markets")]
    pub contracts: usize,
    #[serde(default)]
    pub concurrency: usize,
    #[serde(default)]
    pub submit_ok_ns: HistStats,
    #[serde(default)]
    pub place_ok_ns: HistStats,
    pub duration_secs: f64,
    pub total_commands: u64,
    #[serde(default)]
    pub groups: usize,
    #[serde(default)]
    pub business_rejections: u64,
    #[serde(default)]
    pub rejection_reasons: BTreeMap<String, u64>,
    #[serde(default)]
    pub submission_errors: u64,
    #[serde(default)]
    pub executed_trades: u64,
    pub throughput_ops_sec: f64,
    pub telemetry: TelemetrySnapshot,
    pub wal_flush: Option<WalFlushSummary>,
    #[serde(default)]
    pub wal_by_group: BTreeMap<u32, WalFlushSummary>,
    #[serde(default)]
    pub rates: Vec<u32>,
    #[serde(default)]
    pub load_shed: u64,
    #[serde(default)]
    pub scheduled_reply_ns: BTreeMap<u32, HistStats>,
    pub resources: ResourceDelta,
}

impl BenchSummary {
    pub fn save_json(&self, path: impl AsRef<Path>) -> io::Result<()> {
        if let Some(parent) = path.as_ref().parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(path, serde_json::to_string_pretty(self)?)
    }

    pub fn load_json(path: impl AsRef<Path>) -> io::Result<Self> {
        Ok(serde_json::from_str(&fs::read_to_string(path)?)?)
    }
}

impl fmt::Display for BenchSummary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (t, usage) = (&self.telemetry, &self.resources);
        let title = " Raft MatchEngine Benchmark Report ";
        writeln!(f, "\n{title:=^75}")?;
        writeln!(
            f,
            "Tag: {} | Alloc: {} | Storage: {} | Transport: {} | Contracts: {} | Groups: {} | Workers: {}",
            self.tag,
            self.allocator,
            self.storage_mode,
            self.transport_mode,
            self.contracts,
            self.groups,
            self.concurrency
        )?;
        writeln!(
            f,
            "Duration: {:.2}s | Accepted: {} | Rejected: {} | Errors: {} | Throughput: {:.0} ops/s | Trades: {} | Busy: {}",
            self.duration_secs,
            self.total_commands,
            self.business_rejections,
            self.submission_errors,
            self.throughput_ops_sec,
            self.executed_trades,
            t.busy_rejected
        )?;
        if !self.rejection_reasons.is_empty() {
            writeln!(f, "Rejections by reason: {:?}", self.rejection_reasons)?;
        }
        writeln!(
            f,
            "CPU: user={:.1}ms sys={:.1}ms total={:.1}ms | Peak RSS: {:.1} MB | Pool peak={} grow={}",
            usage.cpu_user_ms,
            usage.cpu_sys_ms,
            usage.cpu_total_ms,
            usage.max_rss_mb,
            t.pool_peak_orders,
            t.pool_grow_count
        )?;
        if let Some(w) = &self.wal_flush {
            writeln!(
                f,
                "WAL Flush: appends={} writes={} syncs={} ({:.2} syncs/append) bytes={:.2} MB",
                w.append_count,
                w.write_count,
                w.sync_count,
                w.sync_count as f64 / w.append_count.max(1) as f64,
                w.write_bytes as f64 / (1024.0 * 1024.0)
            )?;
        }
        if !self.rates.is_empty() {
            let (rates, skipped) = (&self.rates, self.load_shed);
            writeln!(
                f,
                "Target commands/s {rates:?} | Skipped at concurrency limit {skipped}"
            )?;
        }
        for (id, g) in &t.groups {
            let wal = self.wal_by_group.get(id);
            writeln!(
                f,
                "Group {id} | batches {} | mean cmds {:.2} | mean entries {:.2} | write p99 {} | first RPC p99 {} | RPC p99 {} | WAL syncs {} | WAL flush p99 {} | commit-to-apply p99 {} | write errors {} | future timestamps {} | queue timeouts {} | downstream lagging {} | downstream backlog peak {:.1} MB | downstream session failures {}",
                g.batch_size.count,
                g.batch_size.mean,
                g.entries_per_batch.mean,
                fmt_ns(g.raft_write_ns.p99),
                fmt_ns(g.submit_to_first_rpc_ns.p99),
                fmt_ns(g.replication_rpc_ns.p99),
                wal.map_or("n/a".to_owned(), |w| w.sync_count.to_string()),
                fmt_ns(g.wal_flush_ns.p99),
                fmt_ns(g.commit_to_apply_ns.p99),
                g.write_errors,
                g.future_timestamp_rejected,
                g.queue_timeout_rejected,
                g.downstream_lagging_rejected,
                g.downstream_backlog_peak_bytes as f64 / (1024.0 * 1024.0),
                g.downstream_session_failures
            )?;
            for (contract, h) in &g.contract_submit_ns {
                let (count, p99) = (h.count, fmt_ns(h.p99));
                write!(
                    f,
                    "  Contract {contract} | replies {count} | submit p99 {p99}"
                )?;
                if let Some(elapsed) = self.scheduled_reply_ns.get(contract) {
                    write!(f, " | scheduled p99 {}", fmt_ns(elapsed.p99))?;
                }
                writeln!(f)?;
            }
        }

        let rule = "-".repeat(75);
        writeln!(
            f,
            "{rule}\n{:<26} {:>9} {:>10} {:>10} {:>10} {:>10}\n{rule}",
            "Phase", "Count", "p50", "p90", "p99", "p99.9"
        )?;
        for (label, h) in [
            ("Submit -> reply (ok)", &self.submit_ok_ns),
            ("Place -> reply (ok)", &self.place_ok_ns),
            ("T0->T1 batch_wait", &t.ingest_batch_wait_ns),
            ("batch_size (cmds)", &t.batch_size),
            ("T1->T2 raft_intake", &t.raft_intake_ns),
            ("T2->T3a wal_append", &t.wal_append_ns),
            ("T2->T3b wal_flush", &t.wal_flush_ns),
            ("T2->T4 repl_rpc_rtt", &t.repl_rpc_rtt_ns),
            ("T4->T5 commit_to_apply", &t.commit_to_apply_ns),
            ("T5->T6 match_batch", &t.match_batch_ns),
            ("T5->T6 match_cmd", &t.match_cmd_ns),
            ("T0->T6 e2e_apply", &t.e2e_commit_apply_ns),
            ("T6->T7 relay_deliver", &t.relay_deliver_ns),
            ("T7->T8 watermark_rt", &t.watermark_rt_ns),
            ("md_learner_e2e", &t.md_learner_e2e_ns),
        ] {
            if h.count > 0 {
                let is_size = label.starts_with("batch_size");
                let [p50, p90, p99, p999] = [h.p50, h.p90, h.p99, h.p999]
                    .map(|v| if is_size { v.to_string() } else { fmt_ns(v) });
                let count = h.count;
                writeln!(
                    f,
                    "{label:<26} {count:>9} {p50:>10} {p90:>10} {p99:>10} {p999:>10}"
                )?;
            }
        }
        writeln!(f, "{:=<75}", "")
    }
}

type Metric = fn(&BenchSummary) -> u64;

pub fn compare_summaries(base: &BenchSummary, cand: &BenchSummary) -> String {
    let delta = |a: f64, b: f64| if a == 0.0 { 0.0 } else { (b - a) / a * 100.0 };
    let rule = "-".repeat(60);
    let mut out = format!("\n{:=^60}\n", " A/B Benchmark Diff ");
    for (name, s) in [("Baseline ", base), ("Candidate", cand)] {
        out += &format!(
            "{name}: {} ({}, {}, {} contracts)\n",
            s.tag, s.allocator, s.storage_mode, s.contracts
        );
    }
    out += &format!(
        "{rule}\n{:<26} {:>12} {:>12} {:>10}\n{rule}\n",
        "Metric", "Baseline", "Candidate", "Delta"
    );
    if (base.groups == 0) != (cand.groups == 0) {
        out += "Throughput omitted because legacy reports included business rejections.\n";
    } else {
        let (a, b) = (base.throughput_ops_sec, cand.throughput_ops_sec);
        let d = delta(a, b);
        out += &format!("{:<26} {a:>10.0}/s {b:>10.0}/s {d:>+9.1}%\n", "Throughput");
    }
    let metrics: [(&str, Metric); 9] = [
        ("Submit -> reply p99", |s| s.submit_ok_ns.p99),
        ("Place -> reply p99", |s| s.place_ok_ns.p99),
        ("E2E apply p50", |s| s.telemetry.e2e_commit_apply_ns.p50),
        ("E2E apply p99", |s| s.telemetry.e2e_commit_apply_ns.p99),
        ("WAL flush p99", |s| s.telemetry.wal_flush_ns.p99),
        ("Repl RPC RTT p99", |s| s.telemetry.repl_rpc_rtt_ns.p99),
        ("Match batch p99", |s| s.telemetry.match_batch_ns.p99),
        ("Match cmd p99", |s| s.telemetry.match_cmd_ns.p99),
        ("Relay deliver p99", |s| s.telemetry.relay_deliver_ns.p99),
    ];
    for (label, metric) in metrics {
        let (a, b) = (metric(base), metric(cand));
        if a > 0 && b > 0 {
            let d = delta(a as f64, b as f64);
            let (a, b) = (fmt_ns(a), fmt_ns(b));
            out += &format!("{label:<26} {a:>12} {b:>12} {d:>+9.1}%\n");
        }
    }
    let (a, b) = (base.resources.cpu_total_ms, cand.resources.cpu_total_ms);
    let d = delta(a, b);
    out += &format!("{:<26} {a:>10.1}ms {b:>10.1}ms {d:>+9.1}%\n", "Total CPU");
    out + &"=".repeat(60) + "\n"
}

fn fmt_ns(ns: u64) -> String {
    match ns {
        1_000_000.. => format!("{:.2}ms", ns as f64 / 1_000_000.0),
        1_000.. => format!("{:.1}us", ns as f64 / 1_000.0),
        _ => format!("{ns}ns"),
    }
}
