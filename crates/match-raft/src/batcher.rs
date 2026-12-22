use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use match_core::{ContractId, MatchCommand, RaftPayload, RaftResponse};
use match_telemetry::{LatencyHist, TraceRecord, monotonic_ns};
use thiserror::Error;
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout_at};

use crate::config::MatchRaft;
use crate::observer::GroupObserver;
use crate::relay::Backlog;

const MAX_CLOCK_SKEW: Duration = Duration::from_secs(5);

#[derive(Debug, Error)]
pub enum BatcherError {
    #[error("missing or ambiguous contract route")]
    InvalidContract,
    #[error("order timestamp exceeds server time by more than 5 seconds")]
    FutureTimestamp,
    #[error("server clock is before the Unix epoch")]
    ClockUnavailable,
    #[error("ingress queue full (backpressure)")]
    Busy,
    #[error("order waited in the ingress queue past the limit and was not executed")]
    QueueTimeout,
    #[error("unconfirmed downstream events exceed the limit, new orders are paused")]
    DownstreamLagging,
    #[error("batcher channel closed")]
    Closed,
    #[error("raft write failed: {0}")]
    Raft(String),
}

#[derive(Debug, Clone, Copy)]
pub struct BatcherConfig {
    pub queue_capacity: usize,
    pub max_batch_size: usize,
    pub max_batch_wait: Duration,
    pub max_queue_wait: Duration,
}

impl Default for BatcherConfig {
    fn default() -> Self {
        Self {
            queue_capacity: 8192,
            max_batch_size: 4096,
            max_batch_wait: Duration::ZERO,
            max_queue_wait: Duration::from_secs(5),
        }
    }
}

type Reply = oneshot::Sender<Result<RaftResponse, BatcherError>>;

struct PendingCmd {
    contract_id: ContractId,
    cmd: MatchCommand,
    enqueued_ns: u64,
    reply: Reply,
}

impl PendingCmd {
    fn expired(&self, now_ns: u64, limit: Duration) -> bool {
        !matches!(self.cmd, MatchCommand::CancelOrder { .. })
            && Duration::from_nanos(now_ns.saturating_sub(self.enqueued_ns)) > limit
    }
}

struct ContractBatch {
    contract_id: ContractId,
    trace_batch_id: u64,
    commands: Vec<MatchCommand>,
    replies: Vec<Reply>,
}

struct GroupWriter {
    raft: MatchRaft,
    config_id: [u8; 32],
    config: BatcherConfig,
    observer: Arc<GroupObserver>,
}

impl GroupWriter {
    async fn run(self, mut rx: mpsc::Receiver<PendingCmd>) {
        let limit = self.config.max_batch_size;
        let mut pending = Vec::new();
        while rx.recv_many(&mut pending, limit).await > 0 {
            if !self.config.max_batch_wait.is_zero() {
                let deadline = Instant::now() + self.config.max_batch_wait;
                while pending.len() < limit {
                    let rest = limit - pending.len();
                    match timeout_at(deadline, rx.recv_many(&mut pending, rest)).await {
                        Ok(n) if n > 0 => {}
                        _ => break,
                    }
                }
            }
            self.write_batch(&mut pending).await;
        }
    }

    async fn write_batch(&self, pending: &mut Vec<PendingCmd>) {
        let (telemetry, metrics) = (&self.observer.telemetry, &self.observer.metrics);
        let now = monotonic_ns();
        let first = pending[0].enqueued_ns;
        let mut count = 0;
        let mut slots = BTreeMap::new();
        let mut batches: Vec<ContractBatch> = Vec::new();
        for item in pending.drain(..) {
            if item.expired(now, self.config.max_queue_wait) {
                metrics.queue_timeout_rejected.add(1);
                let _ = item.reply.send(Err(BatcherError::QueueTimeout));
                continue;
            }
            count += 1;
            let slot = *slots.entry(item.contract_id).or_insert_with(|| {
                batches.push(ContractBatch {
                    contract_id: item.contract_id,
                    trace_batch_id: self.observer.trace.start_batch(),
                    commands: Vec::new(),
                    replies: Vec::new(),
                });
                batches.len() - 1
            });
            batches[slot].commands.push(item.cmd);
            batches[slot].replies.push(item.reply);
        }
        let Some(trace_batch_id) = batches.first().map(|b| b.trace_batch_id) else {
            return;
        };
        let waited = now.saturating_sub(first);
        telemetry.ingest_batch_wait_ns.record(waited);
        telemetry.batch_size.record(count);
        metrics.batch_size.record(count);
        metrics.entries_per_batch.record(batches.len() as u64);
        let payloads = batches.iter_mut().map(|b| RaftPayload::Batch {
            contract_id: b.contract_id,
            config_id: self.config_id,
            trace_batch_id: b.trace_batch_id,
            commands: std::mem::take(&mut b.commands),
        });
        let payloads: Vec<_> = payloads.collect();
        let start_ns = monotonic_ns();
        *self.observer.unsent_batch.lock() = Some((trace_batch_id, start_ns));
        self.write(payloads, batches, start_ns).await;
        *self.observer.unsent_batch.lock() = None;
        telemetry.raft_intake_ns.record_since(start_ns);
        metrics.raft_write_ns.record_since(start_ns);
    }

    async fn write(&self, payloads: Vec<RaftPayload>, batches: Vec<ContractBatch>, start_ns: u64) {
        let write = self.raft.client_write_many(payloads, Default::default());
        let (mut stream, mut fatal) = match write.await {
            Ok(stream) => (Some(stream), String::new()),
            Err(e) => (None, e.to_string()),
        };
        for batch in batches {
            let result = match &mut stream {
                Some(results) => results.next().await,
                None => None,
            };
            let result = match result {
                Some(Ok(Ok(r))) => {
                    let index = r.log_id.index;
                    let consistent = r.response.len() == batch.replies.len()
                        && r.response.iter().all(|r| r.applied_log_index == index);
                    let error = "incomplete or inconsistent command results";
                    let results = consistent.then_some((index, r.response));
                    results.ok_or_else(|| error.to_owned())
                }
                Some(Ok(Err(e))) => Err(e.to_string()),
                terminal => {
                    if stream.take().is_some() {
                        fatal = match terminal {
                            Some(Err(e)) => e.to_string(),
                            _ => "write result stream ended early".to_owned(),
                        };
                    }
                    Err(fatal.clone())
                }
            };
            self.reply(batch, result, start_ns);
        }
    }

    fn reply(
        &self,
        batch: ContractBatch,
        result: Result<(u64, Vec<RaftResponse>), String>,
        start_ns: u64,
    ) {
        match result {
            Ok((index, results)) => {
                self.observer.trace.record_span(TraceRecord {
                    contract_id: Some(batch.contract_id),
                    trace_batch_id: batch.trace_batch_id,
                    ..(self.observer).span("client_write", index, index, start_ns)
                });
                for (reply, result) in batch.replies.into_iter().zip(results) {
                    let _ = reply.send(Ok(result));
                }
            }
            Err(reason) => {
                self.observer.metrics.write_errors.add(1);
                for reply in batch.replies {
                    let _ = reply.send(Err(BatcherError::Raft(reason.clone())));
                }
            }
        }
    }
}

#[derive(Clone)]
pub struct CommandBatcher {
    contract_id: ContractId,
    tx: mpsc::Sender<PendingCmd>,
    observer: Arc<GroupObserver>,
    latency: Arc<LatencyHist>,
    backlog: Arc<Backlog>,
}

impl CommandBatcher {
    pub(crate) fn spawn_group(
        raft: MatchRaft,
        contracts: impl Iterator<Item = ContractId>,
        config_id: [u8; 32],
        config: BatcherConfig,
        observer: Arc<GroupObserver>,
        backlog: Arc<Backlog>,
    ) -> (BTreeMap<ContractId, Self>, JoinHandle<()>) {
        let (tx, rx) = mpsc::channel(config.queue_capacity);
        let handles = contracts.map(|contract_id| {
            let handle = Self {
                contract_id,
                tx: tx.clone(),
                observer: observer.clone(),
                latency: observer.metrics.contract(contract_id),
                backlog: backlog.clone(),
            };
            (contract_id, handle)
        });
        let handles = handles.collect();
        let writer = GroupWriter {
            raft,
            config_id,
            config,
            observer,
        };
        (handles, tokio::spawn(writer.run(rx)))
    }

    pub async fn submit(&self, cmd: MatchCommand) -> Result<RaftResponse, BatcherError> {
        let enqueued_ns = monotonic_ns();
        if let MatchCommand::PlaceLimit { timestamp_ns, .. }
        | MatchCommand::PlaceMarket { timestamp_ns, .. } = cmd
        {
            let now = SystemTime::now().duration_since(UNIX_EPOCH);
            let now = now.map_err(|_| BatcherError::ClockUnavailable)?;
            if Duration::from_nanos(timestamp_ns) > now.saturating_add(MAX_CLOCK_SKEW) {
                self.observer.metrics.future_timestamp_rejected.add(1);
                return Err(BatcherError::FutureTimestamp);
            }
            if self.backlog.rejects_orders() {
                self.observer.metrics.downstream_lagging_rejected.add(1);
                return Err(BatcherError::DownstreamLagging);
            }
        }
        let (reply, rx) = oneshot::channel();
        let item = PendingCmd {
            contract_id: self.contract_id,
            cmd,
            enqueued_ns,
            reply,
        };
        let telemetry = &self.observer.telemetry;
        telemetry.commands_submitted.add(1);
        self.tx.try_send(item).map_err(|e| match e {
            TrySendError::Full(_) => {
                telemetry.busy_rejected.add(1);
                BatcherError::Busy
            }
            TrySendError::Closed(_) => BatcherError::Closed,
        })?;
        let result = rx.await.map_err(|_| BatcherError::Closed)??;
        self.latency.record_since(enqueued_ns);
        Ok(result)
    }
}
