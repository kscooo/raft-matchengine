use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Result, ensure};
use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt, ready};
use futures::stream::{FuturesUnordered, StreamExt};
use match_core::{ContractId, MatchEvent, RaftPayload, SeqId};
use match_events::{BatchEncoder, EventBatch};
use openraft::async_runtime::WatchReceiver;
use openraft::impls::ProgressResponder;
use openraft::vote::RaftLeaderId;
use parking_lot::Mutex;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::sync::{Notify, watch};
use tokio::time::{Instant, MissedTickBehavior, interval, sleep_until};

use crate::config::{GroupId, MatchRaft};
use crate::metrics::{GroupObserver, monotonic_ns};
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

pub type DeliveryFuture = BoxFuture<'static, Result<()>>;

pub trait DownstreamSink: Send + Sync + 'static {
    fn supports(&self, _contract_id: ContractId) -> bool {
        true
    }

    fn open(self: Arc<Self>, group_id: GroupId) -> Result<Box<dyn DownstreamSession>>;
}

pub trait DownstreamSession: Send {
    fn send(&mut self, record: DownstreamRecord) -> DeliveryFuture;
}

#[derive(Default)]
pub struct NoopDownstream;

impl DownstreamSink for NoopDownstream {
    fn open(self: Arc<Self>, _: GroupId) -> Result<Box<dyn DownstreamSession>> {
        Ok(Box::new(Self))
    }
}

impl DownstreamSession for NoopDownstream {
    fn send(&mut self, _: DownstreamRecord) -> DeliveryFuture {
        ready(Ok(())).boxed()
    }
}

#[derive(Default)]
pub struct MemoryDownstream {
    paused: AtomicBool,
    events: Mutex<BTreeMap<(ContractId, SeqId), MatchEvent>>,
    duplicates: AtomicU64,
}

impl MemoryDownstream {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn deliver(&self, record: &DownstreamRecord) -> Result<()> {
        ensure!(!self.paused.load(Ordering::Acquire), "downstream paused");
        let batch = EventBatch::decode(&record.payload)?;
        let mut stored = self.events.lock();
        let next = stored.range(..=(batch.contract_id, SeqId::MAX)).next_back();
        let next = next.map_or(1, |(id, _)| id.1 * u64::from(id.0 == batch.contract_id) + 1);
        assert!(record.first_seq <= next, "events skipped before delivery");
        for event in batch.events {
            let previous = stored.insert((batch.contract_id, event.seq()), event);
            assert!(
                previous.is_none_or(|old| old == event),
                "resent event changed"
            );
            self.duplicates
                .fetch_add(previous.is_some().into(), Ordering::Relaxed);
        }
        Ok(())
    }

    pub fn set_paused(&self, paused: bool) {
        self.paused.store(paused, Ordering::Release);
    }

    pub fn unique_event_count(&self) -> usize {
        self.events.lock().len()
    }

    pub fn duplicate_event_count(&self) -> u64 {
        self.duplicates.load(Ordering::Relaxed)
    }

    pub fn max_seq(&self) -> SeqId {
        let events = self.events.lock();
        events.keys().map(|&(_, seq)| seq).max().unwrap_or(0)
    }

    pub fn assert_contiguous_no_gaps(&self) -> Result<SeqId, String> {
        let events = self.events.lock();
        let mut previous = (0, 0);
        for &(contract, seq) in events.keys() {
            let expected = if contract == previous.0 {
                previous.1 + 1
            } else {
                1
            };
            if seq != expected {
                return Err(format!(
                    "Gap in contract {contract} sequence: expected {expected}, got {seq}"
                ));
            }
            previous = (contract, seq);
        }
        Ok(events.len() as u64)
    }

    pub fn snapshot_events(&self) -> Vec<MatchEvent> {
        self.events.lock().values().copied().collect()
    }
}

struct MemorySession {
    downstream: Arc<MemoryDownstream>,
    failed: bool,
}

impl DownstreamSink for MemoryDownstream {
    fn open(self: Arc<Self>, _: GroupId) -> Result<Box<dyn DownstreamSession>> {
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
        ready(result).boxed()
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RelayConfig {
    pub watermark_batch_interval: usize,
    pub watermark_time_interval: Duration,
    pub max_record_bytes: usize,
    pub order_reject_bytes: u64,
    pub apply_stall_bytes: u64,
}

impl Default for RelayConfig {
    fn default() -> Self {
        Self {
            watermark_batch_interval: 16,
            watermark_time_interval: Duration::from_millis(10),
            max_record_bytes: 900_000,
            order_reject_bytes: 1 << 30,
            apply_stall_bytes: 2 << 30,
        }
    }
}

impl RelayConfig {
    pub(crate) fn valid(&self) -> bool {
        !self.watermark_time_interval.is_zero()
            && self.max_record_bytes > 0
            && (1..=self.apply_stall_bytes).contains(&self.order_reject_bytes)
    }
}

pub(crate) struct Backlog {
    bytes: AtomicU64,
    drained: Notify,
    config: RelayConfig,
    observer: Arc<GroupObserver>,
}

impl Backlog {
    pub(crate) fn new(config: RelayConfig, observer: Arc<GroupObserver>) -> Arc<Self> {
        Arc::new(Self {
            bytes: AtomicU64::new(0),
            drained: Notify::new(),
            config,
            observer,
        })
    }

    pub(crate) fn rejects_orders(&self) -> bool {
        self.bytes.load(Ordering::Acquire) >= self.config.order_reject_bytes
    }

    fn add(&self, bytes: u64) {
        let total = self.bytes.fetch_add(bytes, Ordering::AcqRel) + bytes;
        let metrics = &self.observer.metrics;
        metrics.downstream_backlog_bytes.add(bytes);
        let peak = &metrics.downstream_backlog_peak_bytes;
        peak.fetch_max(total, Ordering::Relaxed);
    }

    fn release(&self, bytes: u64) {
        self.bytes.fetch_sub(bytes, Ordering::AcqRel);
        let gauge = &self.observer.metrics.downstream_backlog_bytes;
        gauge.fetch_sub(bytes, Ordering::Relaxed);
        self.drained.notify_one();
    }
}

#[derive(Clone)]
pub(crate) struct RelaySender {
    pub tx: UnboundedSender<DownstreamBatch>,
    pub backlog: Arc<Backlog>,
}

impl RelaySender {
    pub async fn send(&self, batch: DownstreamBatch) -> io::Result<()> {
        let stopped = || io::Error::new(io::ErrorKind::BrokenPipe, "Relay stopped");
        let backlog = &self.backlog;
        while backlog.bytes.load(Ordering::Acquire) >= backlog.config.apply_stall_bytes {
            tokio::select! {
                _ = self.tx.closed() => return Err(stopped()),
                _ = backlog.drained.notified() => {}
            }
        }
        backlog.add(batch.bytes());
        self.tx.send(batch).map_err(|_| stopped())
    }
}

#[derive(Clone, Copy, Default)]
struct Acknowledged {
    term: u64,
    log_index: u64,
    batches: usize,
}

#[derive(Default)]
struct Lane {
    queue: VecDeque<DownstreamBatch>,
    offset: usize,
    records: VecDeque<(DownstreamRecord, bool)>,
    sent: usize,
    acked_seq: SeqId,
    established: bool,
}

impl Lane {
    fn window(&self) -> usize {
        if self.established { MAX_IN_FLIGHT } else { 1 }
    }

    fn seal(&mut self, limit: usize) -> Option<DownstreamRecord> {
        let first = self.queue.front()?;
        let seq = first.events[self.offset].seq();
        let mut record = DownstreamRecord {
            contract_id: first.contract_id,
            leader_term: first.leader_term,
            first_log_index: first.log_index,
            last_log_index: first.log_index,
            first_seq: seq,
            last_seq: seq,
            payload: Bytes::new(),
        };
        let mut encoder = BatchEncoder::new(limit);
        'fill: while let Some(batch) = self.queue.front() {
            for event in &batch.events[self.offset..] {
                if !encoder.push(event) {
                    break 'fill;
                }
                self.offset += 1;
                record.last_log_index = batch.log_index;
                record.last_seq = event.seq();
            }
            self.queue.pop_front();
            self.offset = 0;
        }
        record.payload = encoder.finish(
            record.contract_id,
            record.first_seq,
            record.leader_term,
            record.first_log_index,
            record.last_log_index,
        );
        Some(record)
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
    result: Result<()>,
}

struct Relay {
    sink: Arc<dyn DownstreamSink>,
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
    async fn run(mut self, raft: &MatchRaft, mut rx: UnboundedReceiver<DownstreamBatch>) {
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
                match self.sink.clone().open(self.backlog.observer.group_id) {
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
                    received.drain(..).for_each(|batch| self.accept(batch));
                }
                Some(delivery) = self.deliveries.next() => self.complete(delivery),
                changed = server.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
                _ = sleep_until(retry_at), if self.retry_at.is_some() => self.retry_at = None,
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
            bytes: batch.bytes(),
        });
        let lane = self.lanes.entry(batch.contract_id).or_default();
        lane.queue.push_back(batch);
    }

    fn send_next(&mut self) -> bool {
        let Some(session) = &mut self.session else {
            return false;
        };
        let mut sent = false;
        for (&contract_id, lane) in &mut self.lanes {
            if lane.sent == lane.window() {
                continue;
            }
            if lane.sent == lane.records.len() {
                let Some(record) = lane.seal(self.backlog.config.max_record_bytes) else {
                    continue;
                };
                lane.records.push_back((record, false));
            }
            let record = lane.records[lane.sent].0.clone();
            lane.sent += 1;
            sent = true;
            let (last_seq, sent_ns) = (record.last_seq, monotonic_ns());
            let delivery = session.send(record).map(move |result| Delivery {
                contract_id,
                last_seq,
                sent_ns,
                result,
            });
            self.deliveries.push(delivery.boxed());
        }
        sent
    }

    fn complete(&mut self, delivery: Delivery) {
        if let Err(error) = delivery.result {
            return self.fail(error);
        }
        let metrics = &self.backlog.observer.metrics;
        metrics.relay_deliver_ns.record_since(delivery.sent_ns);
        self.retry_delay = MIN_RETRY_DELAY;
        let lane = self.lanes.get_mut(&delivery.contract_id);
        let lane = lane.expect("lane with a record in flight");
        lane.established = true;
        for (record, acked) in &mut lane.records {
            *acked |= record.last_seq == delivery.last_seq;
        }
        while let Some((record, true)) = lane.records.front() {
            lane.acked_seq = record.last_seq;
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
        let observer = &self.backlog.observer;
        tracing::warn!(
            group_id = observer.group_id,
            term = self.confirmed.term,
            confirmed_log_index = self.confirmed.log_index,
            error = format!("{error:#}"),
            "downstream session failed, resending from the first unconfirmed record"
        );
        observer.metrics.downstream_session_failures.add(1);
        self.session = None;
        self.deliveries.clear();
        for lane in self.lanes.values_mut() {
            lane.sent = 0;
            lane.established = false;
            lane.records
                .iter_mut()
                .for_each(|(_, acked)| *acked = false);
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
    backlog: &Backlog,
) {
    let config = &backlog.config;
    let mut written = 0;
    let mut tick = interval(config.watermark_time_interval);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        let threshold = tokio::select! {
            changed = ack.changed() => match changed {
                Ok(()) => config.watermark_batch_interval.max(1),
                Err(_) => return,
            },
            _ = tick.tick() => 1,
        };
        let latest = *ack.borrow_and_update();
        if latest.batches - written < threshold {
            continue;
        }
        let Ok(leader) = raft.as_leader() else {
            continue;
        };
        let id = leader.to_committed_leader_id();
        if id.term != latest.term {
            continue;
        }
        let start_ns = monotonic_ns();
        let (responder, done) = ProgressResponder::complete_only();
        let write = raft.write(RaftPayload::AdvanceWatermark {
            confirmed_log_index: latest.log_index,
        });
        let sent = write.with_leader(id).responder(responder).await;
        if sent.is_ok() && matches!(done.await, Ok(Ok(_))) {
            let metrics = &backlog.observer.metrics;
            metrics.watermark_rt_ns.record_since(start_ns);
            written = latest.batches;
        }
    }
}

pub(crate) async fn relay(
    raft: MatchRaft,
    rx: UnboundedReceiver<DownstreamBatch>,
    sink: Arc<dyn DownstreamSink>,
    backlog: Arc<Backlog>,
) {
    let (tx, ack) = watch::channel(Acknowledged::default());
    let relay = Relay {
        sink,
        backlog: backlog.clone(),
        ack: tx,
        confirmed: Acknowledged::default(),
        session: None,
        deliveries: FuturesUnordered::new(),
        lanes: BTreeMap::new(),
        unconfirmed: VecDeque::new(),
        retry_at: None,
        retry_delay: MIN_RETRY_DELAY,
    };
    tokio::join!(relay.run(&raft, rx), write_watermarks(&raft, ack, &backlog));
}
