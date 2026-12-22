use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use match_core::{ContractId, MatchEvent, RaftPayload, SeqId};
use match_telemetry::{Telemetry, monotonic_ns};
use openraft::async_runtime::WatchReceiver;
use openraft::impls::ProgressResponder;
use parking_lot::Mutex;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::config::MatchRaft;
use crate::state_machine::DownstreamBatch;

pub trait DownstreamSink: Send + Sync + 'static {
    fn deliver(&self, batch: &DownstreamBatch) -> bool;
}

#[derive(Default)]
pub struct NoopDownstream;

impl DownstreamSink for NoopDownstream {
    #[inline]
    fn deliver(&self, _batch: &DownstreamBatch) -> bool {
        true
    }
}

#[derive(Default)]
pub struct MemoryDownstream {
    paused: AtomicBool,
    events_by_seq: Mutex<BTreeMap<(ContractId, SeqId), MatchEvent>>,
    total_deliveries: AtomicU64,
    duplicate_events: AtomicU64,
}

impl MemoryDownstream {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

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
            .map(|(_, seq)| *seq)
            .max()
            .unwrap_or(0)
    }

    pub fn assert_contiguous_no_gaps(&self) -> Result<SeqId, String> {
        let guard = self.events_by_seq.lock();
        let mut expected: SeqId = 1;
        let mut previous = None;
        for &(contract, seq) in guard.keys() {
            if previous != Some(contract) {
                previous = Some(contract);
                expected = 1;
            }
            if seq != expected {
                return Err(format!(
                    "Gap in contract {contract} sequence: expected {expected}, got {seq}"
                ));
            }
            expected += 1;
        }
        Ok(guard.len() as u64)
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
        for &ev in batch.events.iter() {
            if guard.insert((batch.contract_id, ev.seq()), ev).is_some() {
                self.duplicate_events.fetch_add(1, Ordering::Relaxed);
            }
        }
        true
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RelayConfig {
    pub watermark_batch_interval: usize,
    pub watermark_time_interval: Duration,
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

#[derive(Clone, Copy, Default)]
struct Acknowledged {
    term: u64,
    log_index: u64,
    batches: usize,
}

async fn deliver_in_order(
    raft: &MatchRaft,
    mut rx: mpsc::Receiver<DownstreamBatch>,
    sink: Arc<dyn DownstreamSink>,
    ack: watch::Sender<Acknowledged>,
    telemetry: &Telemetry,
) {
    let metrics = raft.metrics();
    let mut batches = 0;
    while let Some(batch) = rx.recv().await {
        let batch = Arc::new(batch);
        let mut delay = Duration::from_millis(1);
        loop {
            let (term, active) = {
                let m = metrics.borrow_watched();
                (
                    m.current_term,
                    m.running_state.is_ok() && m.state.is_leader(),
                )
            };
            if term > batch.leader_term {
                break;
            }
            if term == batch.leader_term && active {
                let start = monotonic_ns();
                let attempt = batch.clone();
                let destination = sink.clone();
                if tokio::task::spawn_blocking(move || destination.deliver(&attempt))
                    .await
                    .unwrap_or(false)
                {
                    telemetry
                        .relay_deliver_ns
                        .record(monotonic_ns().saturating_sub(start));
                    batches += 1;
                    ack.send_replace(Acknowledged {
                        term,
                        log_index: batch.log_index,
                        batches,
                    });
                    break;
                }
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_millis(100));
        }
    }
}

async fn write_watermarks(
    raft: &MatchRaft,
    mut ack: watch::Receiver<Acknowledged>,
    config: RelayConfig,
    telemetry: &Telemetry,
) {
    if !config.enable_watermark_writeback {
        return;
    }
    let mut written = 0;
    let mut tick = tokio::time::interval(config.watermark_time_interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let timed = tokio::select! {
            changed = ack.changed() => {
                if changed.is_err() { return; }
                false
            }
            _ = tick.tick() => true,
        };
        let latest = *ack.borrow_and_update();
        if latest.batches == written
            || (!timed && latest.batches - written < config.watermark_batch_interval)
        {
            continue;
        }

        let Ok(leader) = raft.as_leader() else {
            continue;
        };
        let id = leader.to_committed_leader_id();
        if id.term != latest.term {
            continue;
        }
        let start = monotonic_ns();
        let (responder, done) = ProgressResponder::complete_only();
        let payload = RaftPayload::AdvanceWatermark {
            confirmed_log_index: latest.log_index,
        };
        if raft
            .write(payload)
            .with_leader(id)
            .responder(responder)
            .await
            .is_ok()
            && matches!(done.await, Ok(Ok(_)))
        {
            telemetry
                .watermark_rt_ns
                .record(monotonic_ns().saturating_sub(start));
            written = latest.batches;
        }
    }
}

pub fn spawn_relay(
    raft: MatchRaft,
    rx: mpsc::Receiver<DownstreamBatch>,
    sink: Arc<dyn DownstreamSink>,
    config: RelayConfig,
    telemetry: Arc<Telemetry>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let (tx, ack) = watch::channel(Acknowledged::default());
        tokio::join!(
            deliver_in_order(&raft, rx, sink, tx, &telemetry),
            write_watermarks(&raft, ack, config, &telemetry),
        );
    })
}
