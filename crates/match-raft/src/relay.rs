//! Independent asynchronous Relay that delivers committed matching events to downstream
//! consumers and periodically writes `AdvanceWatermark` back to Raft.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use match_core::{MatchEvent, RaftPayload, SeqId};
use match_telemetry::{Telemetry, monotonic_ns};
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::config::MatchRaft;
use crate::state_machine::DownstreamBatch;

/// Downstream MQ/consumer abstraction.
pub trait DownstreamSink: Send + Sync + 'static {
    /// Synchronously (or with simulated ack) deliver one batch.
    /// Returning `false` simulates a delivery failure/drop so tests can verify failover recovery.
    fn deliver(&self, batch: &DownstreamBatch) -> bool;
}

/// Zero-overhead no-op downstream sink for pure throughput benchmarking.
#[derive(Default)]
pub struct NoopDownstream;

impl DownstreamSink for NoopDownstream {
    #[inline]
    fn deliver(&self, _batch: &DownstreamBatch) -> bool {
        true
    }
}

/// In-memory deduplicating downstream sink (dedups by monotonic `seq`, matching production MQ
/// consumer semantics) with a toggleable `paused` switch for chaos/failover testing.
#[derive(Default)]
pub struct MemoryDownstream {
    paused: AtomicBool,
    events_by_seq: Mutex<BTreeMap<SeqId, MatchEvent>>,
    total_deliveries: AtomicU64,
    duplicate_events: AtomicU64,
}

impl MemoryDownstream {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Pause delivery (simulating downstream outage or old Leader relay stall before crash).
    pub fn set_paused(&self, paused: bool) {
        self.paused.store(paused, Ordering::Release);
    }

    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Acquire)
    }

    pub fn unique_event_count(&self) -> usize {
        self.events_by_seq.lock().len()
    }

    pub fn duplicate_event_count(&self) -> u64 {
        self.duplicate_events.load(Ordering::Relaxed)
    }

    pub fn total_deliveries(&self) -> u64 {
        self.total_deliveries.load(Ordering::Relaxed)
    }

    pub fn max_seq(&self) -> SeqId {
        self.events_by_seq
            .lock()
            .keys()
            .next_back()
            .copied()
            .unwrap_or(0)
    }

    /// Verify that all delivered sequences form a contiguous `1..=max_seq` range with zero gaps.
    pub fn assert_contiguous_no_gaps(&self) -> Result<SeqId, String> {
        let guard = self.events_by_seq.lock();
        let mut expected: SeqId = 1;
        for &seq in guard.keys() {
            if seq != expected {
                return Err(format!(
                    "Gap detected in downstream sequence: expected {expected}, got {seq}"
                ));
            }
            expected += 1;
        }
        Ok(expected.saturating_sub(1))
    }

    pub fn snapshot_events(&self) -> Vec<MatchEvent> {
        self.events_by_seq.lock().values().copied().collect()
    }
}

impl DownstreamSink for MemoryDownstream {
    fn deliver(&self, batch: &DownstreamBatch) -> bool {
        if self.paused.load(Ordering::Acquire) {
            return false;
        }
        self.total_deliveries.fetch_add(1, Ordering::Relaxed);
        let mut guard = self.events_by_seq.lock();
        for &ev in &batch.events {
            if guard.insert(ev.seq(), ev).is_some() {
                self.duplicate_events.fetch_add(1, Ordering::Relaxed);
            }
        }
        true
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RelayConfig {
    /// Flush `AdvanceWatermark` back to Raft every `watermark_batch_interval` delivered batches.
    pub watermark_batch_interval: usize,
    /// Or flush `AdvanceWatermark` after at most this time interval.
    pub watermark_time_interval: Duration,
    /// Whether to write `AdvanceWatermark` entries back to Raft (disable only for isolated microbenchmarks).
    pub enable_watermark_writeback: bool,
}

impl Default for RelayConfig {
    fn default() -> Self {
        Self {
            watermark_batch_interval: 16,
            watermark_time_interval: Duration::from_millis(10),
            enable_watermark_writeback: true,
        }
    }
}

/// Spawn a node's asynchronous Relay worker.
pub fn spawn_relay(
    raft: MatchRaft,
    mut rx: mpsc::Receiver<DownstreamBatch>,
    sink: Arc<dyn DownstreamSink>,
    config: RelayConfig,
    telemetry: Arc<Telemetry>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut last_confirmed_index: u64 = 0;
        let mut last_written_watermark: u64 = 0;
        let mut batches_since_write: usize = 0;
        let mut tick = tokio::time::interval(config.watermark_time_interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                maybe_batch = rx.recv() => {
                    let Some(batch) = maybe_batch else {
                        break;
                    };
                    let deliver_start = monotonic_ns();
                    let ok = sink.deliver(&batch);
                    let deliver_dur = monotonic_ns().saturating_sub(deliver_start);
                    if ok {
                        telemetry.relay_deliver_ns.record(deliver_dur);
                        if batch.log_index > last_confirmed_index {
                            last_confirmed_index = batch.log_index;
                        }
                        batches_since_write += 1;

                        if config.enable_watermark_writeback
                            && batches_since_write >= config.watermark_batch_interval
                            && last_confirmed_index > last_written_watermark
                        {
                            let wm_start = monotonic_ns();
                            if raft
                                .client_write(RaftPayload::AdvanceWatermark {
                                    confirmed_log_index: last_confirmed_index,
                                })
                                .await
                                .is_ok()
                            {
                                telemetry
                                    .watermark_rt_ns
                                    .record(monotonic_ns().saturating_sub(wm_start));
                                last_written_watermark = last_confirmed_index;
                                batches_since_write = 0;
                            }
                        }
                    }
                }
                _ = tick.tick() => {
                    if config.enable_watermark_writeback
                        && last_confirmed_index > last_written_watermark
                    {
                        let wm_start = monotonic_ns();
                        if raft
                            .client_write(RaftPayload::AdvanceWatermark {
                                confirmed_log_index: last_confirmed_index,
                            })
                            .await
                            .is_ok()
                        {
                            telemetry
                                .watermark_rt_ns
                                .record(monotonic_ns().saturating_sub(wm_start));
                            last_written_watermark = last_confirmed_index;
                            batches_since_write = 0;
                        }
                    }
                }
            }
        }
    })
}
