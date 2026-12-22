use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt};
use futures::stream::{FuturesUnordered, StreamExt};
use match_core::{ContractId, MatchEvent, RaftPayload, SeqId};
use match_telemetry::{GroupMetrics, Telemetry, monotonic_ns};
use match_wire::{BatchEncoder, EventBatch};
use openraft::async_runtime::WatchReceiver;
use openraft::impls::ProgressResponder;
use openraft::vote::RaftLeaderId;
use parking_lot::Mutex;
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::config::{GroupId, MatchRaft};
use crate::state_machine::DownstreamBatch;

const MAX_IN_FLIGHT: usize = 5;
const MIN_RETRY_DELAY: Duration = Duration::from_millis(1);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(1);

#[derive(Debug, Clone)]
pub struct DownstreamRecord {
    pub contract_id: ContractId,
    pub leader_term: u64,
    pub first_log_index: u64,
    pub last_log_index: u64,
    pub first_seq: SeqId,
    pub last_seq: SeqId,
    pub payload: Bytes,
}

pub type DeliveryFuture = BoxFuture<'static, anyhow::Result<()>>;

pub trait DownstreamSink: Send + Sync + 'static {
    fn supports(&self, _contract_id: ContractId) -> bool {
        true
    }

    fn open(self: Arc<Self>, group_id: GroupId) -> anyhow::Result<Box<dyn DownstreamSession>>;
}

pub trait DownstreamSession: Send {
    fn send(&mut self, record: DownstreamRecord) -> DeliveryFuture;
}

#[derive(Default)]
pub struct NoopDownstream;

impl DownstreamSink for NoopDownstream {
    fn open(self: Arc<Self>, _: GroupId) -> anyhow::Result<Box<dyn DownstreamSession>> {
        Ok(Box::new(Self))
    }
}

impl DownstreamSession for NoopDownstream {
    fn send(&mut self, _: DownstreamRecord) -> DeliveryFuture {
        std::future::ready(Ok(())).boxed()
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

    pub fn deliver(&self, record: &DownstreamRecord) -> anyhow::Result<()> {
        anyhow::ensure!(!self.is_paused(), "downstream paused");
        let batch = EventBatch::decode(&record.payload)?;
        self.total_deliveries.fetch_add(1, Ordering::Relaxed);
        let mut stored = self.events_by_seq.lock();
        for event in batch.events {
            if stored
                .insert((batch.contract_id, event.seq()), event)
                .is_some()
            {
                self.duplicate_events.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(())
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

struct MemorySession {
    downstream: Arc<MemoryDownstream>,
    failed: bool,
}

impl DownstreamSink for MemoryDownstream {
    fn open(self: Arc<Self>, _: GroupId) -> anyhow::Result<Box<dyn DownstreamSession>> {
        Ok(Box::new(MemorySession {
            downstream: self,
            failed: false,
        }))
    }
}

impl DownstreamSession for MemorySession {
    fn send(&mut self, record: DownstreamRecord) -> DeliveryFuture {
        let result = if self.failed {
            Err(anyhow::anyhow!("an earlier record of this session failed"))
        } else {
            self.downstream.deliver(&record)
        };
        self.failed = result.is_err();
        std::future::ready(result).boxed()
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RelayConfig {
    pub watermark_batch_interval: usize,
    pub watermark_time_interval: Duration,
    pub enable_watermark_writeback: bool,
    pub max_record_bytes: usize,
    pub order_reject_bytes: u64,
    pub apply_stall_bytes: u64,
}

impl Default for RelayConfig {
    fn default() -> Self {
        Self {
            watermark_batch_interval: 16,
            watermark_time_interval: Duration::from_millis(10),
            enable_watermark_writeback: true,
            max_record_bytes: 900_000,
            order_reject_bytes: 1 << 30,
            apply_stall_bytes: 2 << 30,
        }
    }
}

pub(crate) struct Backlog {
    bytes: AtomicU64,
    drained: Notify,
    order_reject_bytes: u64,
    apply_stall_bytes: u64,
    metrics: Arc<GroupMetrics>,
}

impl Backlog {
    pub(crate) fn new(config: &RelayConfig, metrics: Arc<GroupMetrics>) -> Arc<Self> {
        Arc::new(Self {
            bytes: AtomicU64::new(0),
            drained: Notify::new(),
            order_reject_bytes: config.order_reject_bytes,
            apply_stall_bytes: config.apply_stall_bytes,
            metrics,
        })
    }

    pub(crate) fn rejects_orders(&self) -> bool {
        self.bytes.load(Ordering::Acquire) >= self.order_reject_bytes
    }

    fn add(&self, bytes: u64) {
        let total = self.bytes.fetch_add(bytes, Ordering::AcqRel) + bytes;
        self.metrics
            .downstream_backlog_bytes
            .fetch_add(bytes, Ordering::Relaxed);
        self.metrics
            .downstream_backlog_peak_bytes
            .fetch_max(total, Ordering::Relaxed);
    }

    fn release(&self, bytes: u64) {
        self.bytes.fetch_sub(bytes, Ordering::AcqRel);
        self.metrics
            .downstream_backlog_bytes
            .fetch_sub(bytes, Ordering::Relaxed);
        self.drained.notify_one();
    }
}

#[derive(Clone)]
pub(crate) struct RelaySender {
    tx: mpsc::UnboundedSender<DownstreamBatch>,
    backlog: Arc<Backlog>,
}

impl RelaySender {
    pub(crate) fn channel(
        backlog: Arc<Backlog>,
    ) -> (Self, mpsc::UnboundedReceiver<DownstreamBatch>) {
        let (tx, rx) = mpsc::unbounded_channel();
        (Self { tx, backlog }, rx)
    }

    pub(crate) async fn send(&self, batch: DownstreamBatch) -> io::Result<()> {
        let stopped = || io::Error::new(io::ErrorKind::BrokenPipe, "Relay stopped");
        while self.backlog.bytes.load(Ordering::Acquire) >= self.backlog.apply_stall_bytes {
            tokio::select! {
                _ = self.tx.closed() => return Err(stopped()),
                _ = self.backlog.drained.notified() => {}
            }
        }
        self.backlog.add(batch.bytes);
        self.tx.send(batch).map_err(|_| stopped())
    }
}

#[derive(Clone, Copy, Default)]
struct Acknowledged {
    term: u64,
    log_index: u64,
    batches: usize,
}

struct InFlight {
    record: DownstreamRecord,
    acked: bool,
}

#[derive(Default)]
struct Lane {
    queue: VecDeque<DownstreamBatch>,
    offset: usize,
    records: VecDeque<InFlight>,
    sent: usize,
    acked_seq: SeqId,
}

impl Lane {
    fn seal(&mut self, limit: usize) -> Option<DownstreamRecord> {
        let first = self.queue.front()?;
        let (contract_id, leader_term, first_log_index) =
            (first.contract_id, first.leader_term, first.log_index);
        let first_seq = first.events[self.offset].seq();
        let mut last_log_index = first_log_index;
        let mut last_seq = first_seq;
        let mut encoder = BatchEncoder::new(limit);
        'fill: while let Some(batch) = self.queue.front() {
            for event in &batch.events[self.offset..] {
                if !encoder.push(event) {
                    break 'fill;
                }
                self.offset += 1;
                last_log_index = batch.log_index;
                last_seq = event.seq();
            }
            self.queue.pop_front();
            self.offset = 0;
        }
        Some(DownstreamRecord {
            contract_id,
            leader_term,
            first_log_index,
            last_log_index,
            first_seq,
            last_seq,
            payload: encoder.finish(
                contract_id,
                first_seq,
                leader_term,
                first_log_index,
                last_log_index,
            ),
        })
    }
}

struct Unconfirmed {
    log_index: u64,
    contract_id: ContractId,
    last_seq: SeqId,
    bytes: u64,
}

struct Delivery {
    contract_id: ContractId,
    last_seq: SeqId,
    sent_ns: u64,
    result: anyhow::Result<()>,
}

struct Relay {
    group_id: GroupId,
    sink: Arc<dyn DownstreamSink>,
    config: RelayConfig,
    telemetry: Arc<Telemetry>,
    backlog: Arc<Backlog>,
    ack: watch::Sender<Acknowledged>,
    confirmed: Acknowledged,
    session: Option<Box<dyn DownstreamSession>>,
    deliveries: FuturesUnordered<BoxFuture<'static, Delivery>>,
    lanes: BTreeMap<ContractId, Lane>,
    unconfirmed: VecDeque<Unconfirmed>,
    retry_at: Option<Instant>,
    retry_delay: Duration,
}

impl Relay {
    async fn run(mut self, raft: &MatchRaft, mut rx: mpsc::UnboundedReceiver<DownstreamBatch>) {
        let mut server = raft.server_metrics();
        let mut received = Vec::new();
        loop {
            let (term, leads) = {
                let m = server.borrow_watched();
                (m.vote.leader_id().term(), m.state.is_leader())
            };
            if term > self.confirmed.term {
                self.discard();
            }
            if self.session.is_none() && self.retry_at.is_none() {
                match self.sink.clone().open(self.group_id) {
                    Ok(session) => self.session = Some(session),
                    Err(error) => self.fail(error),
                }
            }
            if leads && term == self.confirmed.term {
                while self.send_next() {
                    tokio::task::yield_now().await;
                }
            }
            let retry_at = self.retry_at.unwrap_or_else(Instant::now);
            tokio::select! {
                count = rx.recv_many(&mut received, 1024) => {
                    if count == 0 {
                        return;
                    }
                    for batch in received.drain(..) {
                        self.accept(batch);
                    }
                }
                Some(delivery) = self.deliveries.next() => self.complete(delivery),
                changed = server.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
                _ = tokio::time::sleep_until(retry_at), if self.retry_at.is_some() => {
                    self.retry_at = None;
                }
            }
        }
    }

    fn accept(&mut self, batch: DownstreamBatch) {
        if batch.leader_term != self.confirmed.term {
            self.discard();
            self.confirmed.term = batch.leader_term;
        }
        self.unconfirmed.push_back(Unconfirmed {
            log_index: batch.log_index,
            contract_id: batch.contract_id,
            last_seq: batch.events[batch.events.len() - 1].seq(),
            bytes: batch.bytes,
        });
        self.lanes
            .entry(batch.contract_id)
            .or_default()
            .queue
            .push_back(batch);
    }

    fn send_next(&mut self) -> bool {
        let Some(session) = &mut self.session else {
            return false;
        };
        let mut sent = false;
        for (&contract_id, lane) in &mut self.lanes {
            if lane.sent == lane.records.len() {
                if lane.sent == MAX_IN_FLIGHT {
                    continue;
                }
                let Some(record) = lane.seal(self.config.max_record_bytes) else {
                    continue;
                };
                lane.records.push_back(InFlight {
                    record,
                    acked: false,
                });
            }
            let record = lane.records[lane.sent].record.clone();
            lane.sent += 1;
            sent = true;
            let last_seq = record.last_seq;
            let sent_ns = monotonic_ns();
            let delivery = session.send(record);
            self.deliveries.push(
                async move {
                    Delivery {
                        contract_id,
                        last_seq,
                        sent_ns,
                        result: delivery.await,
                    }
                }
                .boxed(),
            );
        }
        sent
    }

    fn complete(&mut self, delivery: Delivery) {
        if let Err(error) = delivery.result {
            return self.fail(error);
        }
        self.telemetry
            .relay_deliver_ns
            .record(monotonic_ns().saturating_sub(delivery.sent_ns));
        self.retry_delay = MIN_RETRY_DELAY;
        let lane = self
            .lanes
            .get_mut(&delivery.contract_id)
            .expect("lane with a record in flight");
        for in_flight in &mut lane.records {
            in_flight.acked |= in_flight.record.last_seq == delivery.last_seq;
        }
        while let Some(first) = lane.records.front()
            && first.acked
        {
            lane.acked_seq = first.record.last_seq;
            lane.records.pop_front();
            lane.sent -= 1;
        }
        let mut released = 0;
        while let Some(batch) = self.unconfirmed.front()
            && batch.last_seq <= self.lanes[&batch.contract_id].acked_seq
        {
            self.confirmed.log_index = batch.log_index;
            self.confirmed.batches += 1;
            released += batch.bytes;
            self.unconfirmed.pop_front();
        }
        if released > 0 {
            self.backlog.release(released);
            self.ack.send_replace(self.confirmed);
        }
    }

    fn fail(&mut self, error: anyhow::Error) {
        tracing::warn!(
            group_id = self.group_id,
            term = self.confirmed.term,
            confirmed_log_index = self.confirmed.log_index,
            error = format!("{error:#}"),
            "downstream session failed, resending from the first unconfirmed record"
        );
        self.backlog
            .metrics
            .downstream_session_failures
            .fetch_add(1, Ordering::Relaxed);
        self.session = None;
        self.deliveries.clear();
        for lane in self.lanes.values_mut() {
            lane.sent = 0;
            for in_flight in &mut lane.records {
                in_flight.acked = false;
            }
        }
        self.retry_at = Some(Instant::now() + self.retry_delay);
        self.retry_delay = (self.retry_delay * 2).min(MAX_RETRY_DELAY);
    }

    fn discard(&mut self) {
        if !self.deliveries.is_empty() {
            self.session = None;
            self.deliveries.clear();
        }
        self.lanes.clear();
        let released: u64 = self.unconfirmed.drain(..).map(|b| b.bytes).sum();
        if released > 0 {
            self.backlog.release(released);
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

pub(crate) fn spawn_relay(
    raft: MatchRaft,
    group_id: GroupId,
    rx: mpsc::UnboundedReceiver<DownstreamBatch>,
    sink: Arc<dyn DownstreamSink>,
    backlog: Arc<Backlog>,
    config: RelayConfig,
    telemetry: Arc<Telemetry>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let (tx, ack) = watch::channel(Acknowledged::default());
        let relay = Relay {
            group_id,
            sink,
            config,
            telemetry: telemetry.clone(),
            backlog,
            ack: tx,
            confirmed: Acknowledged::default(),
            session: None,
            deliveries: FuturesUnordered::new(),
            lanes: BTreeMap::new(),
            unconfirmed: VecDeque::new(),
            retry_at: None,
            retry_delay: MIN_RETRY_DELAY,
        };
        tokio::join!(
            relay.run(&raft, rx),
            write_watermarks(&raft, ack, config, &telemetry),
        );
    })
}
