use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, LazyLock};
use std::time::Instant;

use crossbeam_utils::CachePadded;
use hdrhistogram::Histogram;
use match_api::proto::Failure;
use parking_lot::Mutex;
use serde::Serialize;

use crate::config::{GroupId, NodeId};

const MAX_VALUE: u64 = 60_000_000_000;

pub(crate) fn monotonic_ns() -> u64 {
    static START: LazyLock<Instant> = LazyLock::new(Instant::now);
    START.elapsed().as_nanos() as u64
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct HistStats {
    pub count: u64,
    pub p50: u64,
    pub p99: u64,
    pub p999: u64,
    pub max: u64,
    pub mean: f64,
}

pub struct LatencyHist(Mutex<Histogram<u64>>);

impl Default for LatencyHist {
    fn default() -> Self {
        let hist = Histogram::new_with_bounds(1, MAX_VALUE, 2);
        Self(Mutex::new(hist.expect("valid histogram")))
    }
}

impl LatencyHist {
    pub fn record(&self, value: u64) {
        let _ = self.0.lock().record(value.clamp(1, MAX_VALUE));
    }

    pub(crate) fn record_since(&self, start_ns: u64) {
        self.record(monotonic_ns().saturating_sub(start_ns));
    }

    pub fn snapshot(&self) -> HistStats {
        let h = self.0.lock();
        HistStats {
            count: h.len(),
            p50: h.value_at_quantile(0.50),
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

#[derive(Default)]
pub struct Counter(CachePadded<AtomicU64>);

impl Counter {
    pub fn add(&self, n: u64) {
        self.fetch_add(n, Relaxed);
    }
}

impl Deref for Counter {
    type Target = AtomicU64;

    fn deref(&self) -> &AtomicU64 {
        &self.0
    }
}

macro_rules! metrics {
    (hists: $($h:ident),*; counters: $($c:ident),*;) => {
        #[derive(Default)]
        pub struct GroupMetrics {
            failures: Mutex<BTreeMap<&'static str, u64>>,
            $(pub $h: LatencyHist,)*
            $(pub $c: Counter,)*
        }

        #[derive(Debug, Clone, Default, Serialize)]
        pub struct GroupSnapshot {
            pub failures: BTreeMap<&'static str, u64>,
            $(pub $h: HistStats,)*
            $(pub $c: u64,)*
        }

        impl GroupMetrics {
            pub fn snapshot(&self) -> GroupSnapshot {
                GroupSnapshot {
                    failures: self.failures.lock().clone(),
                    $($h: self.$h.snapshot(),)*
                    $($c: self.$c.load(Relaxed),)*
                }
            }
        }
    };
}

metrics! {
    hists: batch_size, entries_per_batch, raft_write_ns, replication_rpc_ns, wal_flush_ns,
        match_batch_ns, snapshot_freeze_ns, snapshot_build_ns, snapshot_rpc_ns;
    counters: commands_submitted, commands_executed, downstream_backlog_bytes,
        downstream_session_failures, snapshot_bytes_last, snapshot_rpc_errors;
}

impl GroupMetrics {
    pub(crate) fn failed(&self, failure: Failure) -> Failure {
        *self
            .failures
            .lock()
            .entry(failure.as_str_name())
            .or_default() += 1;
        failure
    }
}

pub(crate) struct GroupObserver {
    pub node_id: NodeId,
    pub group_id: GroupId,
    pub metrics: Arc<GroupMetrics>,
}
