use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use futures::future::FutureExt;
use match_core::{ContractId, MatchCommand, RaftPayload, RaftResponse};
use openraft::errors::ClientWriteError;
use thiserror::Error;
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout_at};

use crate::config::MatchRaft;
use crate::directory::Contracts;
use crate::metrics::{GroupObserver, monotonic_ns};
use crate::relay::Backlog;

const MAX_CLOCK_SKEW: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Error)]
pub enum BatcherError {
    #[error("unknown contract")]
    InvalidContract,
    #[error("order timestamp exceeds server time by more than 5 seconds")]
    FutureTimestamp,
    #[error("ingress queue full (backpressure)")]
    Busy,
    #[error("order waited in the ingress queue past the limit and was not executed")]
    QueueTimeout,
    #[error("unconfirmed downstream events exceed the limit, new orders and amends are paused")]
    DownstreamLagging,
    #[error("batcher channel closed")]
    Closed,
    #[error("this node is not the leader, nothing was written")]
    NotLeader,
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

fn unix_time() -> Duration {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.unwrap_or_default()
}

struct Reply {
    enqueued_ns: u64,
    tx: oneshot::Sender<Result<RaftResponse, BatcherError>>,
}

impl Reply {
    fn send(self, result: Result<RaftResponse, BatcherError>) {
        let _ = self.tx.send(result);
    }
}

struct PendingCmd {
    contract_id: ContractId,
    cmd: MatchCommand,
    reply: Reply,
}

impl PendingCmd {
    fn expired(&self, now_ns: u64, limit: Duration) -> bool {
        !matches!(self.cmd, MatchCommand::CancelOrder { .. })
            && Duration::from_nanos(now_ns.saturating_sub(self.reply.enqueued_ns)) > limit
    }
}

struct GroupWriter {
    raft: MatchRaft,
    contracts: Contracts,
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

    fn listed(&self, contract_id: ContractId) -> bool {
        let contracts = self.contracts.read();
        let served = contracts.get(&contract_id);
        served.is_some_and(|c| c.listed && c.group_id == self.observer.group_id)
    }

    async fn write_batch(&self, pending: &mut Vec<PendingCmd>) {
        let metrics = &self.observer.metrics;
        let start_ns = monotonic_ns();
        metrics
            .queue_wait_ns
            .record(start_ns.saturating_sub(pending[0].reply.enqueued_ns));
        let mut batches = BTreeMap::<ContractId, (Vec<MatchCommand>, Vec<Reply>)>::new();
        for item in pending.drain(..) {
            if item.expired(start_ns, self.config.max_queue_wait) {
                metrics.queue_timeout_rejected.add(1);
                item.reply.send(Err(BatcherError::QueueTimeout));
                continue;
            }
            let (commands, replies) = batches.entry(item.contract_id).or_default();
            commands.push(item.cmd);
            replies.push(item.reply);
        }
        batches.retain(|&contract_id, (_, replies)| {
            let listed = self.listed(contract_id);
            if !listed {
                for reply in replies.drain(..) {
                    reply.send(Err(BatcherError::InvalidContract));
                }
            }
            listed
        });
        if batches.is_empty() {
            return;
        }
        let count: usize = batches.values().map(|(commands, _)| commands.len()).sum();
        metrics.batch_size.record(count as u64);
        metrics.entries_per_batch.record(batches.len() as u64);
        let timestamp_ns = unix_time().as_nanos() as u64;
        let batches = batches
            .into_iter()
            .map(|(contract_id, (commands, replies))| {
                let batch = RaftPayload::Batch {
                    contract_id,
                    config_id: self.config_id,
                    timestamp_ns,
                    commands,
                };
                (batch, (metrics.contract(contract_id), replies))
            });
        let (payloads, replies): (Vec<_>, Vec<_>) = batches.unzip();
        let written = self
            .raft
            .client_write_many(payloads, Default::default())
            .await;
        let mut results = written.map(StreamExt::fuse);
        let failed = |reason: &dyn ToString| Err(BatcherError::Raft(reason.to_string()));
        for (latency, replies) in replies {
            let result = match &mut results {
                Ok(results) => match results.next().await {
                    Some(Ok(Ok(r))) if r.response.len() == replies.len() => Ok(r.response),
                    Some(Ok(Ok(_))) => failed(&"incomplete command results"),
                    Some(Ok(Err(ClientWriteError::ForwardToLeader(_)))) => {
                        Err(BatcherError::NotLeader)
                    }
                    Some(Ok(Err(e))) => failed(&e),
                    Some(Err(e)) => failed(&e),
                    None => failed(&"write result stream ended early"),
                },
                Err(e) => failed(e),
            };
            match result {
                Ok(results) => replies
                    .into_iter()
                    .zip(results)
                    .for_each(|(reply, result)| {
                        if !reply.tx.is_closed() {
                            latency.record_since(reply.enqueued_ns);
                        }
                        reply.send(Ok(result));
                    }),
                Err(error) => {
                    metrics.write_errors.add(1);
                    for reply in replies {
                        reply.send(Err(error.clone()));
                    }
                }
            }
        }
        metrics.raft_write_ns.record_since(start_ns);
    }
}

#[derive(Clone)]
pub struct CommandBatcher {
    tx: mpsc::Sender<PendingCmd>,
    observer: Arc<GroupObserver>,
    backlog: Arc<Backlog>,
}

impl CommandBatcher {
    pub(crate) fn spawn(
        raft: MatchRaft,
        contracts: Contracts,
        config_id: [u8; 32],
        config: BatcherConfig,
        observer: Arc<GroupObserver>,
        backlog: Arc<Backlog>,
    ) -> (Self, JoinHandle<()>) {
        let (tx, rx) = mpsc::channel(config.queue_capacity);
        let batcher = Self {
            tx,
            observer: observer.clone(),
            backlog,
        };
        let writer = GroupWriter {
            raft,
            contracts,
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
        self.enqueue(contract_id, cmd)?.await
    }

    pub fn enqueue(
        &self,
        contract_id: ContractId,
        cmd: MatchCommand,
    ) -> Result<impl Future<Output = Result<RaftResponse, BatcherError>> + use<>, BatcherError>
    {
        let enqueued_ns = monotonic_ns();
        let metrics = &self.observer.metrics;
        if let MatchCommand::PlaceLimit { timestamp_ns, .. }
        | MatchCommand::PlaceMarket { timestamp_ns, .. } = cmd
            && Duration::from_nanos(timestamp_ns) > unix_time() + MAX_CLOCK_SKEW
        {
            metrics.future_timestamp_rejected.add(1);
            return Err(BatcherError::FutureTimestamp);
        }
        if !matches!(cmd, MatchCommand::CancelOrder { .. }) && self.backlog.rejects_orders() {
            metrics.downstream_lagging_rejected.add(1);
            return Err(BatcherError::DownstreamLagging);
        }
        let (tx, rx) = oneshot::channel();
        let item = PendingCmd {
            contract_id,
            cmd,
            reply: Reply { enqueued_ns, tx },
        };
        metrics.commands_submitted.add(1);
        self.tx.try_send(item).map_err(|e| match e {
            TrySendError::Full(_) => {
                metrics.busy_rejected.add(1);
                BatcherError::Busy
            }
            TrySendError::Closed(_) => BatcherError::Closed,
        })?;
        Ok(rx.map(|reply| {
            let dropped = |_| BatcherError::Raft("the writer stopped before replying".to_owned());
            reply.map_err(dropped)?
        }))
    }
}
