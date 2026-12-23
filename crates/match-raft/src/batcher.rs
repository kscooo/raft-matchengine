use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use match_core::{ContractId, MatchCommand, RaftPayload, RaftResponse};
use thiserror::Error;
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout_at};

use crate::config::MatchRaft;
use crate::metrics::{GroupObserver, LatencyHist, monotonic_ns};
use crate::relay::Backlog;

const MAX_CLOCK_SKEW: Duration = Duration::from_secs(5);

#[derive(Debug, Error)]
pub enum BatcherError {
    #[error("unknown contract")]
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
        let metrics = &self.observer.metrics;
        let start_ns = monotonic_ns();
        metrics
            .queue_wait_ns
            .record(start_ns.saturating_sub(pending[0].enqueued_ns));
        let mut count = 0;
        let mut batches = BTreeMap::<ContractId, (Vec<MatchCommand>, Vec<Reply>)>::new();
        for item in pending.drain(..) {
            if item.expired(start_ns, self.config.max_queue_wait) {
                metrics.queue_timeout_rejected.add(1);
                let _ = item.reply.send(Err(BatcherError::QueueTimeout));
                continue;
            }
            count += 1;
            let (commands, replies) = batches.entry(item.contract_id).or_default();
            commands.push(item.cmd);
            replies.push(item.reply);
        }
        if batches.is_empty() {
            return;
        }
        metrics.batch_size.record(count);
        metrics.entries_per_batch.record(batches.len() as u64);
        let batches = batches
            .into_iter()
            .map(|(contract_id, (commands, replies))| {
                let batch = RaftPayload::Batch {
                    contract_id,
                    config_id: self.config_id,
                    batch_id: start_ns,
                    commands,
                };
                (batch, replies)
            });
        let (payloads, replies): (Vec<_>, Vec<_>) = batches.unzip();
        self.observer.unsent_batch.store(start_ns, Relaxed);
        let written = self
            .raft
            .client_write_many(payloads, Default::default())
            .await;
        let mut results = written.map(StreamExt::fuse);
        for replies in replies {
            let result = match &mut results {
                Ok(results) => match results.next().await {
                    Some(Ok(Ok(r))) if r.response.len() == replies.len() => Ok(r.response),
                    Some(Ok(Ok(_))) => Err("incomplete command results".to_owned()),
                    Some(Ok(Err(e))) => Err(e.to_string()),
                    Some(Err(e)) => Err(e.to_string()),
                    None => Err("write result stream ended early".to_owned()),
                },
                Err(e) => Err(e.to_string()),
            };
            match result {
                Ok(results) => replies
                    .into_iter()
                    .zip(results)
                    .for_each(|(reply, result)| {
                        let _ = reply.send(Ok(result));
                    }),
                Err(reason) => {
                    metrics.write_errors.add(1);
                    for reply in replies {
                        let _ = reply.send(Err(BatcherError::Raft(reason.clone())));
                    }
                }
            }
        }
        self.observer.unsent_batch.store(0, Relaxed);
        metrics.raft_write_ns.record_since(start_ns);
    }
}

#[derive(Clone)]
pub struct CommandBatcher {
    tx: mpsc::Sender<PendingCmd>,
    observer: Arc<GroupObserver>,
    latency: Arc<BTreeMap<ContractId, Arc<LatencyHist>>>,
    backlog: Arc<Backlog>,
}

impl CommandBatcher {
    pub(crate) fn spawn(
        raft: MatchRaft,
        contracts: impl Iterator<Item = ContractId>,
        config_id: [u8; 32],
        config: BatcherConfig,
        observer: Arc<GroupObserver>,
        backlog: Arc<Backlog>,
    ) -> (Self, JoinHandle<()>) {
        let (tx, rx) = mpsc::channel(config.queue_capacity);
        let latency = contracts.map(|id| (id, observer.metrics.contract(id)));
        let batcher = Self {
            tx,
            latency: Arc::new(latency.collect()),
            observer: observer.clone(),
            backlog,
        };
        let writer = GroupWriter {
            raft,
            config_id,
            config,
            observer,
        };
        (batcher, tokio::spawn(writer.run(rx)))
    }

    pub async fn submit(
        &self,
        contract_id: ContractId,
        cmd: MatchCommand,
    ) -> Result<RaftResponse, BatcherError> {
        let enqueued_ns = monotonic_ns();
        let latency = self.latency.get(&contract_id);
        let latency = latency.ok_or(BatcherError::InvalidContract)?;
        let metrics = &self.observer.metrics;
        if let MatchCommand::PlaceLimit { timestamp_ns, .. }
        | MatchCommand::PlaceMarket { timestamp_ns, .. } = cmd
        {
            let now = SystemTime::now().duration_since(UNIX_EPOCH);
            let now = now.map_err(|_| BatcherError::ClockUnavailable)?;
            if Duration::from_nanos(timestamp_ns) > now.saturating_add(MAX_CLOCK_SKEW) {
                metrics.future_timestamp_rejected.add(1);
                return Err(BatcherError::FutureTimestamp);
            }
            if self.backlog.rejects_orders() {
                metrics.downstream_lagging_rejected.add(1);
                return Err(BatcherError::DownstreamLagging);
            }
        }
        let (reply, rx) = oneshot::channel();
        let item = PendingCmd {
            contract_id,
            cmd,
            enqueued_ns,
            reply,
        };
        metrics.commands_submitted.add(1);
        self.tx.try_send(item).map_err(|e| match e {
            TrySendError::Full(_) => {
                metrics.busy_rejected.add(1);
                BatcherError::Busy
            }
            TrySendError::Closed(_) => BatcherError::Closed,
        })?;
        let result = rx.await.map_err(|_| BatcherError::Closed)??;
        latency.record_since(enqueued_ns);
        Ok(result)
    }
}
