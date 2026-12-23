use std::collections::BTreeMap;
use std::fmt;

use match_raft::metrics::{GroupSnapshot, HistStats};
use serde::Serialize;

#[derive(Serialize)]
pub struct GroupReport {
    #[serde(flatten)]
    pub metrics: GroupSnapshot,
    pub wal_syncs: u64,
    pub wal_bytes: u64,
}

#[derive(Serialize)]
pub struct Report {
    pub tag: String,
    pub allocator: &'static str,
    pub contracts: usize,
    pub concurrency: usize,
    pub duration_secs: f64,
    pub total_commands: u64,
    pub throughput_ops_sec: f64,
    pub executed_trades: u64,
    pub rejections: BTreeMap<String, u64>,
    pub submission_errors: u64,
    pub load_shed: u64,
    pub submit_ok_ns: HistStats,
    pub place_ok_ns: HistStats,
    pub scheduled_reply_ns: BTreeMap<u32, HistStats>,
    pub cpu_ms: f64,
    pub max_rss_mb: f64,
    pub groups: BTreeMap<u32, GroupReport>,
}

pub fn cpu_and_rss() -> (f64, f64) {
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    let millis = |t: libc::timeval| t.tv_sec as f64 * 1e3 + t.tv_usec as f64 / 1e3;
    let rss_unit = if cfg!(target_os = "macos") {
        1.0
    } else {
        1024.0
    };
    let rss = usage.ru_maxrss as f64 * rss_unit / f64::from(1 << 20);
    (millis(usage.ru_utime) + millis(usage.ru_stime), rss)
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "{} | alloc {} | contracts {} | groups {} | workers {} | {:.1}s",
            self.tag,
            self.allocator,
            self.contracts,
            self.groups.len(),
            self.concurrency,
            self.duration_secs
        )?;
        writeln!(
            f,
            "accepted {} ({:.0}/s) | trades {} | rejected {:?} | errors {} | skipped {} | CPU {:.0} ms | RSS {:.0} MB",
            self.total_commands,
            self.throughput_ops_sec,
            self.executed_trades,
            self.rejections,
            self.submission_errors,
            self.load_shed,
            self.cpu_ms,
            self.max_rss_mb
        )?;
        let us = |ns: u64| ns as f64 / 1e3;
        let mut row = |name: String, h: &HistStats| {
            let [p50, p99, p999] = [h.p50, h.p99, h.p999].map(us);
            let count = h.count;
            writeln!(
                f,
                "{name:<32} {count:>10} {p50:>10.1} {p99:>10.1} {p999:>10.1}"
            )
        };
        row("all commands (us)".into(), &self.submit_ok_ns)?;
        row("orders only (us)".into(), &self.place_ok_ns)?;
        for (id, h) in &self.scheduled_reply_ns {
            row(format!("contract {id} from schedule (us)"), h)?;
        }
        for (id, GroupReport { metrics: m, .. }) in &self.groups {
            for (name, h) in [
                ("raft write", &m.raft_write_ns),
                ("WAL flush", &m.wal_flush_ns),
                ("replication RPC", &m.replication_rpc_ns),
                ("commit to apply", &m.commit_to_apply_ns),
                ("match batch", &m.match_batch_ns),
            ] {
                row(format!("group {id} {name} (us)"), h)?;
            }
        }
        Ok(())
    }
}
