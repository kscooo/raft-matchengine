use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crossbeam_utils::CachePadded;
use hdrhistogram::Histogram;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::monotonic_ns;

const MAX_VALUE: u64 = 60_000_000_000;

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

pub struct LatencyHist(Mutex<Histogram<u64>>);

impl LatencyHist {
    fn compact() -> Self {
        Self(Mutex::new(Histogram::new(2).expect("valid histogram")))
    }

    #[inline]
    pub fn record(&self, value: u64) {
        let _ = self.0.lock().record(value.clamp(1, MAX_VALUE));
    }

    #[inline]
    pub fn record_since(&self, start_ns: u64) {
        self.record(monotonic_ns().saturating_sub(start_ns));
    }

    pub fn snapshot(&self) -> HistStats {
        let h = self.0.lock();
        if h.is_empty() {
            return HistStats::default();
        }
        HistStats {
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

    pub fn merge(&mut self, other: Self) {
        let merged = self.0.get_mut().add(other.0.into_inner());
        merged.expect("matching histogram bounds");
    }
}

impl Default for LatencyHist {
    fn default() -> Self {
        let hist = Histogram::new_with_bounds(1, MAX_VALUE, 3);
        Self(Mutex::new(hist.expect("valid histogram")))
    }
}

#[derive(Default)]
pub struct Counter(CachePadded<AtomicU64>);

impl Counter {
    #[inline]
    pub fn add(&self, n: u64) {
        self.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn set(&self, n: u64) {
        self.store(n, Ordering::Relaxed);
    }
}

impl Deref for Counter {
    type Target = AtomicU64;

    fn deref(&self) -> &AtomicU64 {
        &self.0
    }
}

macro_rules! metrics {
    (
        $metrics:ident => $snapshot:ident using $hist:expr;
        $children:ident: $child:ty, $get:ident() = $new:expr => $stats_by_id:ident: $stats:ty;
        hists: $($h:ident),*;
        counters: $($c:ident),*;
    ) => {
        pub struct $metrics {
            $children: Mutex<BTreeMap<u32, Arc<$child>>>,
            $(pub $h: LatencyHist,)*
            $(pub $c: Counter,)*
        }

        #[derive(Debug, Clone, Default, Serialize, Deserialize)]
        #[serde(default)]
        pub struct $snapshot {
            pub $stats_by_id: BTreeMap<u32, $stats>,
            $(pub $h: HistStats,)*
            $(pub $c: u64,)*
        }

        impl Default for $metrics {
            fn default() -> Self {
                Self {
                    $children: Mutex::default(),
                    $($h: $hist,)*
                    $($c: Counter::default(),)*
                }
            }
        }

        impl $metrics {
            pub fn $get(&self, id: u32) -> Arc<$child> {
                let mut children = self.$children.lock();
                children.entry(id).or_insert_with(|| Arc::new($new)).clone()
            }

            pub fn snapshot(&self) -> $snapshot {
                let children = self.$children.lock();
                $snapshot {
                    $stats_by_id: children.iter().map(|(&id, c)| (id, c.snapshot())).collect(),
                    $($h: self.$h.snapshot(),)*
                    $($c: self.$c.load(Ordering::Relaxed),)*
                }
            }
        }
    };
}

metrics! {
    GroupMetrics => GroupSnapshot using LatencyHist::compact();
    contracts: LatencyHist, contract() = LatencyHist::compact() => contract_submit_ns: HistStats;
    hists: batch_size, entries_per_batch, raft_write_ns, submit_to_first_rpc_ns,
        replication_rpc_ns, wal_flush_ns, commit_to_apply_ns, snapshot_build_ns,
        snapshot_freeze_ns, snapshot_rpc_ns;
    counters: snapshot_bytes_last, snapshot_rpc_errors, write_errors, future_timestamp_rejected,
        queue_timeout_rejected, downstream_lagging_rejected, downstream_backlog_bytes,
        downstream_backlog_peak_bytes, downstream_session_failures;
}

metrics! {
    Telemetry => TelemetrySnapshot using LatencyHist::default();
    groups: GroupMetrics, group() = GroupMetrics::default() => groups: GroupSnapshot;
    hists: ingest_batch_wait_ns, batch_size, raft_intake_ns, wal_append_ns, wal_flush_ns,
        repl_rpc_rtt_ns, commit_to_apply_ns, match_batch_ns, match_cmd_ns, e2e_commit_apply_ns,
        relay_deliver_ns, watermark_rt_ns, failover_drain_ns, snapshot_build_ns, md_learner_e2e_ns;
    counters: commands_submitted, commands_executed, trades_executed, events_emitted,
        busy_rejected, wal_append_ops, wal_flush_callbacks, watermark_updates,
        failover_drained_cmds, snapshot_bytes_last, follower_pending_peak, pool_active_orders,
        pool_peak_orders, pool_grow_count;
}

impl Telemetry {
    pub fn new() -> Arc<Self> {
        Arc::default()
    }
}
