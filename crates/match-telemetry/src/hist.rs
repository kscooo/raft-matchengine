//! Low-overhead latency histograms and cache-padded counters for every pipeline phase.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crossbeam_utils::CachePadded;
use hdrhistogram::Histogram;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

/// Percentile summary in nanoseconds (or raw units for non-latency histograms).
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

/// Thread-safe wrapper over `HdrHistogram<u64>` with 3 significant digits.
pub struct LatencyHist {
    inner: Mutex<Histogram<u64>>,
}

impl LatencyHist {
    pub fn new() -> Self {
        // 1 ns .. 60 seconds, 3 significant figures
        let h = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)
            .expect("valid hdrhistogram bounds");
        Self {
            inner: Mutex::new(h),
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

    pub fn reset(&self) {
        self.inner.lock().reset();
    }
}

impl Default for LatencyHist {
    fn default() -> Self {
        Self::new()
    }
}

/// All instrumented pipeline phases and system counters for a node or benchmark run.
#[derive(Default)]
pub struct Telemetry {
    // --- Sync critical path (T0 -> T6), recorded in nanoseconds ---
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

    // --- Async side path (T6 -> T8), recorded in nanoseconds ---
    pub relay_deliver_ns: LatencyHist,
    pub watermark_rt_ns: LatencyHist,

    // --- Follower / Learner metrics ---
    pub failover_drain_ns: LatencyHist,
    pub snapshot_build_ns: LatencyHist,
    pub md_learner_e2e_ns: LatencyHist,

    // --- Cache-padded atomic counters (zero false sharing) ---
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

    pub fn snapshot(&self) -> TelemetrySnapshot {
        TelemetrySnapshot {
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
