use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures::{FutureExt, StreamExt};
use match_api::{Executed, proto::Failure};
use match_core::{ContractId, MatchCommand};
use openraft::errors::ClientWriteError;
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout_at};

use crate::config::{Contracts, MatchRaft, RaftPayload};
use crate::metrics::monotonic_ns;
use crate::relay::Outbox;
use crate::unix_ns;

const MAX_CLOCK_SKEW_NS: u64 = 5_000_000_000;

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

type Reply = oneshot::Sender<Result<Executed, Failure>>;

struct Pending {
    contract_id: ContractId,
    cmd: MatchCommand,
    enqueued_ns: u64,
    reply: Reply,
}

struct Writer {
    raft: MatchRaft,
    contracts: Contracts,
    config: BatcherConfig,
    outbox: Arc<Outbox>,
}

impl Writer {
    async fn run(self, mut rx: mpsc::Receiver<Pending>) {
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
            self.write(&mut pending).await;
        }
    }

    fn expired(&self, item: &Pending, now_ns: u64) -> bool {
        let waited = Duration::from_nanos(now_ns.saturating_sub(item.enqueued_ns));
        let cancel = matches!(item.cmd, MatchCommand::CancelOrder { .. });
        waited > self.config.max_queue_wait && !cancel
    }

    fn listed(&self, contract_id: ContractId) -> bool {
        let contracts = self.contracts.read();
        let served = contracts.get(&contract_id);
        served.is_some_and(|c| c.listed && c.sm.group_id() == self.outbox.observer.group_id)
    }

    async fn write(&self, pending: &mut Vec<Pending>) {
        let metrics = &self.outbox.observer.metrics;
        let start_ns = monotonic_ns();
        let mut batches = BTreeMap::<ContractId, (Vec<MatchCommand>, Vec<Reply>)>::new();
        for item in pending.drain(..) {
            if self.expired(&item, start_ns) {
                let _ = (item.reply).send(Err(metrics.failed(Failure::QueueTimeout)));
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
                    let _ = reply.send(Err(metrics.failed(Failure::ContractNotListed)));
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
        let timestamp_ns = unix_ns();
        let batches = batches
            .into_iter()
            .map(|(contract_id, (commands, replies))| {
                let batch = RaftPayload::Batch {
                    contract_id,
                    timestamp_ns,
                    commands,
                };
                (batch, replies)
            });
        let (payloads, replies): (Vec<_>, Vec<_>) = batches.unzip();
        let written = self.raft.client_write_many(payloads, Default::default());
        let mut results = written.await.map(StreamExt::fuse);
        for replies in replies {
            let result = match &mut results {
                Ok(results) => results.next().await,
                Err(error) => Some(Err(error.clone())),
            };
            let failure = match result {
                Some(Ok(Ok(written))) => {
                    for (reply, executed) in replies.into_iter().zip(written.response) {
                        let _ = reply.send(Ok(executed));
                    }
                    continue;
                }
                Some(Ok(Err(ClientWriteError::ForwardToLeader(_)))) => Failure::NoLeader,
                other => {
                    let error = other.map(|result| result.map(Result::err));
                    tracing::warn!(?error, "Raft write failed");
                    Failure::OutcomeUnknown
                }
            };
            for reply in replies {
                let _ = reply.send(Err(metrics.failed(failure)));
            }
        }
        metrics.raft_write_ns.record_since(start_ns);
    }
}

#[derive(Clone)]
pub struct CommandBatcher {
    tx: mpsc::Sender<Pending>,
    outbox: Arc<Outbox>,
}

impl CommandBatcher {
    pub(crate) fn spawn(
        raft: MatchRaft,
        contracts: Contracts,
        config: BatcherConfig,
        outbox: Arc<Outbox>,
    ) -> (Self, JoinHandle<()>) {
        let (tx, rx) = mpsc::channel(config.queue_capacity);
        let writer = Writer {
            raft,
            contracts,
            config,
            outbox: outbox.clone(),
        };
        (Self { tx, outbox }, tokio::spawn(writer.run(rx)))
    }

    pub async fn submit(
        &self,
        contract_id: ContractId,
        cmd: MatchCommand,
    ) -> Result<Executed, Failure> {
        self.enqueue(contract_id, cmd)?.await
    }

    pub(crate) fn enqueue(
        &self,
        contract_id: ContractId,
        cmd: MatchCommand,
    ) -> Result<impl Future<Output = Result<Executed, Failure>> + use<>, Failure> {
        let metrics = &self.outbox.observer.metrics;
        let failed = |failure| Err(metrics.failed(failure));
        if let MatchCommand::PlaceLimit { timestamp_ns, .. }
        | MatchCommand::PlaceMarket { timestamp_ns, .. } = cmd
            && timestamp_ns > unix_ns() + MAX_CLOCK_SKEW_NS
        {
            return failed(Failure::FutureTimestamp);
        }
        if !matches!(cmd, MatchCommand::CancelOrder { .. }) && self.outbox.rejects_orders() {
            return failed(Failure::DownstreamLagging);
        }
        let (reply, result) = oneshot::channel();
        let item = Pending {
            contract_id,
            cmd,
            enqueued_ns: monotonic_ns(),
            reply,
        };
        metrics.commands_submitted.add(1);
        match self.tx.try_send(item) {
            Ok(()) => Ok(result.map(|r| r.unwrap_or(Err(Failure::OutcomeUnknown)))),
            Err(TrySendError::Full(_)) => failed(Failure::Busy),
            Err(TrySendError::Closed(_)) => failed(Failure::NoLeader),
        }
    }
}
