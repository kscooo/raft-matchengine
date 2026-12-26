use std::collections::VecDeque;
use std::io;
use std::sync::Arc;
use std::sync::atomic::Ordering::{AcqRel, Acquire};
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::{FuturesOrdered, StreamExt};
use match_api::{BatchEncoder, EventBatch};
use match_core::MatchEvent;
use openraft::async_runtime::WatchReceiver;
use openraft::impls::ProgressResponder;
use openraft::vote::RaftLeaderId;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::{Notify, watch};
use tokio::time::{Instant, MissedTickBehavior, interval, sleep_until};

use crate::config::{MatchRaft, RaftPayload};
use crate::metrics::GroupObserver;

const MAX_IN_FLIGHT: usize = 5;
const MIN_RETRY_DELAY: Duration = Duration::from_millis(1);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(1);

pub type DeliveryFuture = BoxFuture<'static, Result<()>>;
pub type Session = Box<dyn FnMut(Bytes) -> Result<DeliveryFuture> + Send>;

pub trait DownstreamSink: Send + Sync + 'static {
    fn open(self: Arc<Self>) -> Result<Session>;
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DownstreamBatch {
    pub log_index: u64,
    pub events: Arc<[MatchEvent]>,
}

impl DownstreamBatch {
    fn bytes(&self) -> u64 {
        size_of_val(&*self.events) as u64
    }
}

type Termed = (u64, DownstreamBatch);

pub(crate) struct Outbox {
    tx: UnboundedSender<Termed>,
    drained: Notify,
    config: RelayConfig,
    pub observer: Arc<GroupObserver>,
}

impl Outbox {
    pub fn new(
        config: RelayConfig,
        observer: Arc<GroupObserver>,
    ) -> (Arc<Self>, UnboundedReceiver<Termed>) {
        let (tx, rx) = unbounded_channel();
        let outbox = Self {
            tx,
            drained: Notify::new(),
            config,
            observer,
        };
        (Arc::new(outbox), rx)
    }

    fn backlog(&self) -> u64 {
        let gauge = &self.observer.metrics.downstream_backlog_bytes;
        gauge.load(Acquire)
    }

    pub fn rejects_orders(&self) -> bool {
        self.backlog() >= self.config.order_reject_bytes
    }

    pub async fn send(&self, term: u64, batch: DownstreamBatch) -> io::Result<()> {
        let stopped = || io::Error::new(io::ErrorKind::BrokenPipe, "Relay stopped");
        while self.backlog() >= self.config.apply_stall_bytes {
            tokio::select! {
                _ = self.tx.closed() => return Err(stopped()),
                _ = self.drained.notified() => {}
            }
        }
        let gauge = &self.observer.metrics.downstream_backlog_bytes;
        gauge.fetch_add(batch.bytes(), AcqRel);
        self.tx.send((term, batch)).map_err(|_| stopped())
    }

    fn release(&self, bytes: u64) {
        let gauge = &self.observer.metrics.downstream_backlog_bytes;
        gauge.fetch_sub(bytes, AcqRel);
        self.drained.notify_one();
    }
}

#[derive(Clone, Copy, Default)]
struct Confirmed {
    term: u64,
    log_index: u64,
    batches: usize,
}

#[derive(Default)]
struct Record {
    payload: Bytes,
    log_index: u64,
    batches: usize,
    bytes: u64,
}

struct Relay {
    sink: Arc<dyn DownstreamSink>,
    outbox: Arc<Outbox>,
    ack: watch::Sender<Confirmed>,
    confirmed: Confirmed,
    queue: VecDeque<DownstreamBatch>,
    offset: usize,
    records: VecDeque<Record>,
    session: Option<Session>,
    deliveries: FuturesOrdered<DeliveryFuture>,
    window: usize,
    retry_at: Option<Instant>,
    retry_delay: Duration,
}

impl Relay {
    async fn run(mut self, raft: &MatchRaft, mut rx: UnboundedReceiver<Termed>) {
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
                match self.sink.clone().open() {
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
                    for (term, batch) in received.drain(..) {
                        if term != self.confirmed.term {
                            self.discard();
                            self.confirmed.term = term;
                        }
                        self.queue.push_back(batch);
                    }
                }
                Some(result) = self.deliveries.next() => match result {
                    Ok(()) => self.confirm(),
                    Err(error) => self.fail(error),
                },
                changed = server.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
                _ = sleep_until(retry_at), if self.retry_at.is_some() => self.retry_at = None,
            }
        }
    }

    fn seal(&mut self) -> Option<Record> {
        let first_log_index = self.queue.front()?.log_index;
        let mut header = EventBatch {
            leader_term: self.confirmed.term,
            first_log_index,
            last_log_index: first_log_index,
            events: vec![],
        };
        let mut record = Record::default();
        let mut encoder = BatchEncoder::new(self.outbox.config.max_record_bytes);
        while let Some(batch) = self.queue.front() {
            let rest = &batch.events[self.offset..];
            let sealed = rest.iter().take_while(|&&event| encoder.push(event));
            let sealed = sealed.count();
            if sealed > 0 {
                header.last_log_index = batch.log_index;
            }
            if sealed < rest.len() {
                self.offset += sealed;
                break;
            }
            record.log_index = batch.log_index;
            record.batches += 1;
            record.bytes += batch.bytes();
            self.queue.pop_front();
            self.offset = 0;
        }
        record.payload = encoder.finish(header);
        Some(record)
    }

    fn send_next(&mut self) -> bool {
        let sent = self.deliveries.len();
        if sent == self.window || self.session.is_none() {
            return false;
        }
        if sent == self.records.len() {
            let Some(record) = self.seal() else {
                return false;
            };
            self.records.push_back(record);
        }
        let session = self.session.as_mut().expect("checked");
        match session(self.records[sent].payload.clone()) {
            Ok(delivery) => self.deliveries.push_back(delivery),
            Err(error) => self.fail(error),
        }
        true
    }

    fn confirm(&mut self) {
        self.retry_delay = MIN_RETRY_DELAY;
        self.window = MAX_IN_FLIGHT;
        let record = self.records.pop_front().expect("record in flight");
        if record.batches > 0 {
            self.confirmed.log_index = record.log_index;
            self.confirmed.batches += record.batches;
            self.outbox.release(record.bytes);
            self.ack.send_replace(self.confirmed);
        }
    }

    fn reset(&mut self) {
        self.session = None;
        self.deliveries = FuturesOrdered::new();
        self.window = 1;
    }

    fn fail(&mut self, error: anyhow::Error) {
        let observer = &self.outbox.observer;
        let (group_id, term) = (observer.group_id, self.confirmed.term);
        let error = format!("{error:#}");
        tracing::warn!(group_id, term, error, "downstream failed, resending");
        observer.metrics.downstream_session_failures.add(1);
        self.reset();
        self.retry_at = Some(Instant::now() + self.retry_delay);
        self.retry_delay = (self.retry_delay * 2).min(MAX_RETRY_DELAY);
    }

    fn discard(&mut self) {
        if !self.deliveries.is_empty() {
            self.reset();
        }
        let sealed = self.records.drain(..).map(|r| r.bytes);
        let queued = self.queue.drain(..).map(|batch| batch.bytes());
        let released = sealed.chain(queued).sum();
        self.offset = 0;
        self.window = 1;
        self.outbox.release(released);
    }
}

async fn write_watermarks(
    raft: &MatchRaft,
    mut ack: watch::Receiver<Confirmed>,
    config: &RelayConfig,
) {
    let mut written = 0;
    let mut tick = interval(config.watermark_time_interval);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        let threshold = tokio::select! {
            changed = ack.changed() => match changed {
                Ok(()) => config.watermark_batch_interval,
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
        let (responder, done) = ProgressResponder::complete_only();
        let write = raft.write(RaftPayload::AdvanceWatermark {
            confirmed_log_index: latest.log_index,
        });
        let sent = write.with_leader(id).responder(responder).await;
        if sent.is_ok() && matches!(done.await, Ok(Ok(_))) {
            written = latest.batches;
        }
    }
}

pub(crate) async fn relay(
    raft: MatchRaft,
    rx: UnboundedReceiver<Termed>,
    sink: Arc<dyn DownstreamSink>,
    outbox: Arc<Outbox>,
) {
    let (tx, ack) = watch::channel(Confirmed::default());
    let config = outbox.config;
    let relay = Relay {
        sink,
        outbox,
        ack: tx,
        confirmed: Confirmed::default(),
        queue: VecDeque::new(),
        offset: 0,
        records: VecDeque::new(),
        session: None,
        deliveries: FuturesOrdered::new(),
        window: 1,
        retry_at: None,
        retry_delay: MIN_RETRY_DELAY,
    };
    tokio::join!(relay.run(&raft, rx), write_watermarks(&raft, ack, &config));
}
