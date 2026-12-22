use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crossbeam_utils::CachePadded;
use hdrhistogram::Histogram;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HistStats {
    pub count: u64,
    pub min: u64,
    pub p50: u64,
    pub p90: u64,
    pub p99: u64,
    pub p999: u64,
    pub max: u64,
    pub mean: f64,
}

impl HistStats {
    pub fn from_hist(h: &Histogram<u64>) -> Self {
        if h.is_empty() {
            return Self::default();
        }
        Self {
            count: h.len(),
            min: h.min(),
            p50: h.value_at_quantile(0.50),
            p90: h.value_at_quantile(0.90),
            p99: h.value_at_quantile(0.99),
            p999: h.value_at_quantile(0.999),
            max: h.max(),
            mean: h.mean(),
        }
    }
}

pub struct LatencyHist {
    inner: Mutex<Histogram<u64>>,
}

impl LatencyHist {
    pub fn new() -> Self {
        let h = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)
            .expect("valid hdrhistogram bounds");
        Self {
            inner: Mutex::new(h),
        }
    }

    fn compact() -> Self {
        Self {
            inner: Mutex::new(Histogram::new(2).expect("valid grouped histogram")),
        }
    }

    #[inline]
    pub fn record(&self, value: u64) {
        let clamped = value.clamp(1, 60_000_000_000);
        let mut guard = self.inner.lock();
        let _ = guard.record(clamped);
    }

    pub fn snapshot(&self) -> HistStats {
        let guard = self.inner.lock();
        HistStats::from_hist(&guard)
    }

    pub fn merge(&mut self, other: Self) {
        self.inner
            .get_mut()
            .add(other.inner.into_inner())
            .expect("matching latency histogram bounds");
    }

    pub fn reset(&self) {
        self.inner.lock().reset();
    }
}

impl Default for LatencyHist {
    fn default() -> Self {
        Self::new()
    }
}

pub struct GroupMetrics {
    pub batch_size: LatencyHist,
    pub entries_per_batch: LatencyHist,
    pub raft_write_ns: LatencyHist,
    pub submit_to_first_rpc_ns: LatencyHist,
    pub replication_rpc_ns: LatencyHist,
    pub wal_flush_ns: LatencyHist,
    pub commit_to_apply_ns: LatencyHist,
    pub snapshot_build_ns: LatencyHist,
    pub snapshot_freeze_ns: LatencyHist,
    pub snapshot_rpc_ns: LatencyHist,
    pub snapshot_bytes_last: AtomicU64,
    pub snapshot_rpc_errors: AtomicU64,
    pub write_errors: AtomicU64,
    pub future_timestamp_rejected: AtomicU64,
    pub queue_timeout_rejected: AtomicU64,
    pub downstream_lagging_rejected: AtomicU64,
    pub downstream_backlog_bytes: AtomicU64,
    pub downstream_backlog_peak_bytes: AtomicU64,
    pub downstream_session_failures: AtomicU64,
    contracts: Mutex<BTreeMap<u32, Arc<LatencyHist>>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GroupSnapshot {
    pub batch_size: HistStats,
    pub entries_per_batch: HistStats,
    pub raft_write_ns: HistStats,
    pub submit_to_first_rpc_ns: HistStats,
    pub replication_rpc_ns: HistStats,
    pub wal_flush_ns: HistStats,
    #[serde(default)]
    pub commit_to_apply_ns: HistStats,
    #[serde(default)]
    pub snapshot_build_ns: HistStats,
    #[serde(default)]
    pub snapshot_freeze_ns: HistStats,
    #[serde(default)]
    pub snapshot_rpc_ns: HistStats,
    #[serde(default)]
    pub snapshot_bytes_last: u64,
    #[serde(default)]
    pub snapshot_rpc_errors: u64,
    pub write_errors: u64,
    pub future_timestamp_rejected: u64,
    #[serde(default)]
    pub queue_timeout_rejected: u64,
    #[serde(default)]
    pub downstream_lagging_rejected: u64,
    #[serde(default)]
    pub downstream_backlog_bytes: u64,
    #[serde(default)]
    pub downstream_backlog_peak_bytes: u64,
    #[serde(default)]
    pub downstream_session_failures: u64,
    pub contract_submit_ns: BTreeMap<u32, HistStats>,
}

impl Default for GroupMetrics {
    fn default() -> Self {
        Self {
            batch_size: LatencyHist::compact(),
            entries_per_batch: LatencyHist::compact(),
            raft_write_ns: LatencyHist::compact(),
            submit_to_first_rpc_ns: LatencyHist::compact(),
            replication_rpc_ns: LatencyHist::compact(),
            wal_flush_ns: LatencyHist::compact(),
            commit_to_apply_ns: LatencyHist::compact(),
            snapshot_build_ns: LatencyHist::compact(),
            snapshot_freeze_ns: LatencyHist::compact(),
            snapshot_rpc_ns: LatencyHist::compact(),
            snapshot_bytes_last: AtomicU64::new(0),
            snapshot_rpc_errors: AtomicU64::new(0),
            write_errors: AtomicU64::new(0),
            future_timestamp_rejected: AtomicU64::new(0),
            queue_timeout_rejected: AtomicU64::new(0),
            downstream_lagging_rejected: AtomicU64::new(0),
            downstream_backlog_bytes: AtomicU64::new(0),
            downstream_backlog_peak_bytes: AtomicU64::new(0),
            downstream_session_failures: AtomicU64::new(0),
            contracts: Mutex::default(),
        }
    }
}

impl GroupMetrics {
    pub fn contract(&self, id: u32) -> Arc<LatencyHist> {
        self.contracts
            .lock()
            .entry(id)
            .or_insert_with(|| Arc::new(LatencyHist::compact()))
            .clone()
    }

    fn snapshot(&self) -> GroupSnapshot {
        GroupSnapshot {
            batch_size: self.batch_size.snapshot(),
            entries_per_batch: self.entries_per_batch.snapshot(),
            raft_write_ns: self.raft_write_ns.snapshot(),
            submit_to_first_rpc_ns: self.submit_to_first_rpc_ns.snapshot(),
            replication_rpc_ns: self.replication_rpc_ns.snapshot(),
            wal_flush_ns: self.wal_flush_ns.snapshot(),
            commit_to_apply_ns: self.commit_to_apply_ns.snapshot(),
            snapshot_build_ns: self.snapshot_build_ns.snapshot(),
            snapshot_freeze_ns: self.snapshot_freeze_ns.snapshot(),
            snapshot_rpc_ns: self.snapshot_rpc_ns.snapshot(),
            snapshot_bytes_last: self.snapshot_bytes_last.load(Ordering::Relaxed),
            snapshot_rpc_errors: self.snapshot_rpc_errors.load(Ordering::Relaxed),
            write_errors: self.write_errors.load(Ordering::Relaxed),
            future_timestamp_rejected: self.future_timestamp_rejected.load(Ordering::Relaxed),
            queue_timeout_rejected: self.queue_timeout_rejected.load(Ordering::Relaxed),
            downstream_lagging_rejected: self.downstream_lagging_rejected.load(Ordering::Relaxed),
            downstream_backlog_bytes: self.downstream_backlog_bytes.load(Ordering::Relaxed),
            downstream_backlog_peak_bytes: self
                .downstream_backlog_peak_bytes
                .load(Ordering::Relaxed),
            downstream_session_failures: self.downstream_session_failures.load(Ordering::Relaxed),
            contract_submit_ns: self
                .contracts
                .lock()
                .iter()
                .map(|(&id, h)| (id, h.snapshot()))
                .collect(),
        }
    }
}

#[derive(Default)]
pub struct Telemetry {
    groups: Mutex<BTreeMap<u32, Arc<GroupMetrics>>>,
    pub ingest_batch_wait_ns: LatencyHist,
    pub batch_size: LatencyHist,
    pub raft_intake_ns: LatencyHist,
    pub wal_append_ns: LatencyHist,
    pub wal_flush_ns: LatencyHist,
    pub repl_rpc_rtt_ns: LatencyHist,
    pub commit_to_apply_ns: LatencyHist,
    pub match_batch_ns: LatencyHist,
    pub match_cmd_ns: LatencyHist,
    pub e2e_commit_apply_ns: LatencyHist,

    pub relay_deliver_ns: LatencyHist,
    pub watermark_rt_ns: LatencyHist,

    pub failover_drain_ns: LatencyHist,
    pub snapshot_build_ns: LatencyHist,
    pub md_learner_e2e_ns: LatencyHist,

    pub commands_submitted: CachePadded<AtomicU64>,
    pub commands_executed: CachePadded<AtomicU64>,
    pub trades_executed: CachePadded<AtomicU64>,
    pub events_emitted: CachePadded<AtomicU64>,
    pub busy_rejected: CachePadded<AtomicU64>,
    pub wal_append_ops: CachePadded<AtomicU64>,
    pub wal_flush_callbacks: CachePadded<AtomicU64>,
    pub watermark_updates: CachePadded<AtomicU64>,
    pub failover_drained_cmds: CachePadded<AtomicU64>,
    pub snapshot_bytes_last: CachePadded<AtomicU64>,
    pub follower_pending_peak: CachePadded<AtomicU64>,
    pub pool_active_orders: CachePadded<AtomicU64>,
    pub pool_peak_orders: CachePadded<AtomicU64>,
    pub pool_grow_count: CachePadded<AtomicU64>,
}

impl Telemetry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    #[inline]
    pub fn update_peak(target: &CachePadded<AtomicU64>, val: u64) {
        target.fetch_max(val, Ordering::Relaxed);
    }

    pub fn group(&self, id: u32) -> Arc<GroupMetrics> {
        self.groups.lock().entry(id).or_default().clone()
    }

    pub fn snapshot(&self) -> TelemetrySnapshot {
        TelemetrySnapshot {
            groups: self
                .groups
                .lock()
                .iter()
                .map(|(&id, g)| (id, g.snapshot()))
                .collect(),
            ingest_batch_wait_ns: self.ingest_batch_wait_ns.snapshot(),
            batch_size: self.batch_size.snapshot(),
            raft_intake_ns: self.raft_intake_ns.snapshot(),
            wal_append_ns: self.wal_append_ns.snapshot(),
            wal_flush_ns: self.wal_flush_ns.snapshot(),
            repl_rpc_rtt_ns: self.repl_rpc_rtt_ns.snapshot(),
            commit_to_apply_ns: self.commit_to_apply_ns.snapshot(),
            match_batch_ns: self.match_batch_ns.snapshot(),
            match_cmd_ns: self.match_cmd_ns.snapshot(),
            e2e_commit_apply_ns: self.e2e_commit_apply_ns.snapshot(),
            relay_deliver_ns: self.relay_deliver_ns.snapshot(),
            watermark_rt_ns: self.watermark_rt_ns.snapshot(),
            failover_drain_ns: self.failover_drain_ns.snapshot(),
            snapshot_build_ns: self.snapshot_build_ns.snapshot(),
            md_learner_e2e_ns: self.md_learner_e2e_ns.snapshot(),
            commands_submitted: self.commands_submitted.load(Ordering::Relaxed),
            commands_executed: self.commands_executed.load(Ordering::Relaxed),
            trades_executed: self.trades_executed.load(Ordering::Relaxed),
            events_emitted: self.events_emitted.load(Ordering::Relaxed),
            busy_rejected: self.busy_rejected.load(Ordering::Relaxed),
            wal_append_ops: self.wal_append_ops.load(Ordering::Relaxed),
            wal_flush_callbacks: self.wal_flush_callbacks.load(Ordering::Relaxed),
            watermark_updates: self.watermark_updates.load(Ordering::Relaxed),
            failover_drained_cmds: self.failover_drained_cmds.load(Ordering::Relaxed),
            snapshot_bytes_last: self.snapshot_bytes_last.load(Ordering::Relaxed),
            follower_pending_peak: self.follower_pending_peak.load(Ordering::Relaxed),
            pool_active_orders: self.pool_active_orders.load(Ordering::Relaxed),
            pool_peak_orders: self.pool_peak_orders.load(Ordering::Relaxed),
            pool_grow_count: self.pool_grow_count.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TelemetrySnapshot {
    #[serde(default)]
    pub groups: BTreeMap<u32, GroupSnapshot>,
    pub ingest_batch_wait_ns: HistStats,
    pub batch_size: HistStats,
    pub raft_intake_ns: HistStats,
    pub wal_append_ns: HistStats,
    pub wal_flush_ns: HistStats,
    pub repl_rpc_rtt_ns: HistStats,
    pub commit_to_apply_ns: HistStats,
    pub match_batch_ns: HistStats,
    pub match_cmd_ns: HistStats,
    pub e2e_commit_apply_ns: HistStats,
    pub relay_deliver_ns: HistStats,
    pub watermark_rt_ns: HistStats,
    pub failover_drain_ns: HistStats,
    pub snapshot_build_ns: HistStats,
    pub md_learner_e2e_ns: HistStats,
    pub commands_submitted: u64,
    pub commands_executed: u64,
    pub trades_executed: u64,
    pub events_emitted: u64,
    pub busy_rejected: u64,
    pub wal_append_ops: u64,
    pub wal_flush_callbacks: u64,
    pub watermark_updates: u64,
    pub failover_drained_cmds: u64,
    pub snapshot_bytes_last: u64,
    pub follower_pending_peak: u64,
    pub pool_active_orders: u64,
    pub pool_peak_orders: u64,
    pub pool_grow_count: u64,
}
