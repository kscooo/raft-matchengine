use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, LazyLock};
use std::time::Instant;

use crossbeam_utils::CachePadded;
use hdrhistogram::Histogram;
use match_core::ContractId;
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
    pub min: u64,
    pub p50: u64,
    pub p90: u64,
    pub p99: u64,
    pub p999: u64,
    pub max: u64,
    pub mean: f64,
}

pub struct LatencyHist(Mutex<Histogram<u64>>);

impl Default for LatencyHist {
    fn default() -> Self {
        Self(Mutex::new(
            Histogram::new_with_bounds(1, MAX_VALUE, 2).expect("valid histogram"),
        ))
    }
}

impl LatencyHist {
    #[inline]
    pub fn record(&self, value: u64) {
        let _ = self.0.lock().record(value.clamp(1, MAX_VALUE));
    }

    #[inline]
    pub(crate) fn record_since(&self, start_ns: u64) {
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

#[derive(Default)]
pub struct Counter(CachePadded<AtomicU64>);

impl Counter {
    #[inline]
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
            contracts: Mutex<BTreeMap<ContractId, Arc<LatencyHist>>>,
            $(pub $h: LatencyHist,)*
            $(pub $c: Counter,)*
        }

        #[derive(Debug, Clone, Default, Serialize)]
        pub struct GroupSnapshot {
            pub contract_submit_ns: BTreeMap<ContractId, HistStats>,
            $(pub $h: HistStats,)*
            $(pub $c: u64,)*
        }

        impl GroupMetrics {
            pub fn snapshot(&self) -> GroupSnapshot {
                let contracts = self.contracts.lock();
                GroupSnapshot {
                    contract_submit_ns: contracts.iter().map(|(&id, h)| (id, h.snapshot())).collect(),
                    $($h: self.$h.snapshot(),)*
                    $($c: self.$c.load(Relaxed),)*
                }
            }
        }
    };
}

metrics! {
    hists: queue_wait_ns, batch_size, entries_per_batch, raft_write_ns, submit_to_first_rpc_ns,
        replication_rpc_ns, wal_append_ns, wal_flush_ns, commit_to_apply_ns, match_batch_ns,
        match_cmd_ns, relay_deliver_ns, watermark_rt_ns, snapshot_freeze_ns, snapshot_build_ns,
        snapshot_rpc_ns;
    counters: commands_submitted, commands_executed, trades_executed, events_emitted,
        busy_rejected, future_timestamp_rejected, queue_timeout_rejected,
        downstream_lagging_rejected, write_errors, downstream_backlog_bytes,
        downstream_backlog_peak_bytes, downstream_session_failures, snapshot_bytes_last,
        snapshot_rpc_errors, pool_peak_orders, pool_grow_count;
}

impl GroupMetrics {
    pub(crate) fn contract(&self, id: ContractId) -> Arc<LatencyHist> {
        self.contracts.lock().entry(id).or_default().clone()
    }
}

#[derive(Default)]
pub struct Telemetry(Mutex<BTreeMap<GroupId, Arc<GroupMetrics>>>);

impl Telemetry {
    pub fn group(&self, id: GroupId) -> Arc<GroupMetrics> {
        self.0.lock().entry(id).or_default().clone()
    }

    pub fn snapshot(&self) -> BTreeMap<GroupId, GroupSnapshot> {
        let groups = self.0.lock();
        groups.iter().map(|(&id, g)| (id, g.snapshot())).collect()
    }
}

pub(crate) struct GroupObserver {
    pub node_id: NodeId,
    pub group_id: GroupId,
    pub metrics: Arc<GroupMetrics>,
    pub unsent_batch: AtomicU64,
}
