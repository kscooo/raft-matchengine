use futures::StreamExt;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use match_core::{ContractId, MatchCommand, RaftPayload, RaftResponse};
use match_telemetry::{GroupMetrics, LatencyHist, Telemetry, TraceRecord, monotonic_ns};
use thiserror::Error;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::config::MatchRaft;
use crate::network::ReplicationObserver;
use crate::relay::Backlog;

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

#[derive(Clone)]
pub struct CommandBatcher {
    contract_id: ContractId,
    tx: mpsc::Sender<PendingCmd>,
    telemetry: Arc<Telemetry>,
    group: Arc<GroupMetrics>,
    latency: Arc<LatencyHist>,
    backlog: Arc<Backlog>,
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

impl ContractBatch {
    fn fail(self, reason: &str, metrics: &GroupMetrics) {
        metrics.write_errors.fetch_add(1, Ordering::Relaxed);
        for reply in self.replies {
            let _ = reply.send(Err(BatcherError::Raft(reason.to_owned())));
        }
    }

    fn complete(
        self,
        observer: &ReplicationObserver,
        start_ns: u64,
        index: u64,
        results: Vec<RaftResponse>,
    ) {
        if results.len() != self.replies.len()
            || results.iter().any(|r| r.applied_log_index != index)
        {
            self.fail(
                "incomplete or inconsistent command results",
                &observer.metrics,
            );
            return;
        }
        observer.trace.record_span(TraceRecord {
            node_id: observer.node_id,
            peer_id: None,
            group_id: observer.group_id,
            contract_id: Some(self.contract_id),
            phase: "client_write",
            first_index: index,
            last_index: index,
            trace_batch_id: self.trace_batch_id,
            start_ns,
            end_ns: monotonic_ns(),
        });
        for (reply, result) in self.replies.into_iter().zip(results) {
            let _ = reply.send(Ok(result));
        }
    }
}

struct GroupWriter {
    raft: MatchRaft,
    config_id: [u8; 32],
    config: BatcherConfig,
    telemetry: Arc<Telemetry>,
    observer: Arc<ReplicationObserver>,
}

impl GroupWriter {
    async fn run(self, mut rx: mpsc::Receiver<PendingCmd>) {
        let mut pending = Vec::new();
        while rx.recv_many(&mut pending, self.config.max_batch_size).await > 0 {
            let first = pending[0].enqueued_ns;
            if !self.config.max_batch_wait.is_zero() {
                let deadline = tokio::time::Instant::now() + self.config.max_batch_wait;
                while pending.len() < self.config.max_batch_size {
                    let remaining = self.config.max_batch_size - pending.len();
                    match tokio::time::timeout_at(deadline, rx.recv_many(&mut pending, remaining))
                        .await
                    {
                        Ok(n) if n > 0 => {}
                        _ => break,
                    }
                }
            }
            let now = monotonic_ns();
            let mut count = 0;
            let mut slots = BTreeMap::new();
            let mut entries = Vec::new();
            for item in pending.drain(..) {
                if item.expired(now, self.config.max_queue_wait) {
                    self.observer
                        .metrics
                        .queue_timeout_rejected
                        .fetch_add(1, Ordering::Relaxed);
                    let _ = item.reply.send(Err(BatcherError::QueueTimeout));
                    continue;
                }
                count += 1;
                let slot = *slots.entry(item.contract_id).or_insert_with(|| {
                    let slot = entries.len();
                    entries.push(ContractBatch {
                        contract_id: item.contract_id,
                        trace_batch_id: 0,
                        commands: Vec::new(),
                        replies: Vec::new(),
                    });
                    slot
                });
                let batch = &mut entries[slot];
                batch.commands.push(item.cmd);
                batch.replies.push(item.reply);
            }
            if entries.is_empty() {
                continue;
            }
            self.telemetry
                .ingest_batch_wait_ns
                .record(now.saturating_sub(first));
            self.telemetry.batch_size.record(count);
            self.observer.metrics.batch_size.record(count);
            self.observer
                .metrics
                .entries_per_batch
                .record(entries.len() as u64);
            let payloads = entries
                .iter_mut()
                .map(|e| {
                    e.trace_batch_id = self.observer.trace.start_batch().0;
                    RaftPayload::Batch {
                        contract_id: e.contract_id,
                        config_id: self.config_id,
                        trace_batch_id: e.trace_batch_id,
                        commands: std::mem::take(&mut e.commands),
                    }
                })
                .collect::<Vec<_>>();
            let start = monotonic_ns();
            *self.observer.pending.lock() = Some((entries[0].trace_batch_id, start));
            self.write(payloads, entries, start).await;
            *self.observer.pending.lock() = None;
            let elapsed = monotonic_ns().saturating_sub(start);
            self.telemetry.raft_intake_ns.record(elapsed);
            self.observer.metrics.raft_write_ns.record(elapsed);
        }
    }

    async fn write(&self, payloads: Vec<RaftPayload>, entries: Vec<ContractBatch>, start: u64) {
        let metrics = &self.observer.metrics;
        let mut stream = match self
            .raft
            .client_write_many(payloads, Default::default())
            .await
        {
            Ok(stream) => stream,
            Err(e) => {
                let message = e.to_string();
                for entry in entries {
                    entry.fail(&message, metrics);
                }
                return;
            }
        };
        let mut remaining = entries.into_iter();
        while let Some(entry) = remaining.next() {
            match stream.next().await {
                Some(Ok(Ok(r))) => {
                    entry.complete(&self.observer, start, r.log_id.index, r.response)
                }
                Some(Ok(Err(e))) => entry.fail(&e.to_string(), metrics),
                terminal => {
                    let message = match terminal {
                        Some(Err(e)) => e.to_string(),
                        _ => "write result stream ended early".to_owned(),
                    };
                    entry.fail(&message, metrics);
                    for rest in remaining {
                        rest.fail(&message, metrics);
                    }
                    break;
                }
            }
        }
    }
}

impl CommandBatcher {
    pub(crate) fn spawn_group(
        raft: MatchRaft,
        contracts: impl Iterator<Item = ContractId>,
        config_id: [u8; 32],
        config: BatcherConfig,
        telemetry: Arc<Telemetry>,
        observer: Arc<ReplicationObserver>,
        backlog: Arc<Backlog>,
    ) -> (BTreeMap<ContractId, Self>, JoinHandle<()>) {
        let (tx, rx) = mpsc::channel(config.queue_capacity);
        let handles = contracts
            .map(|contract_id| {
                (
                    contract_id,
                    Self {
                        contract_id,
                        tx: tx.clone(),
                        telemetry: telemetry.clone(),
                        group: observer.metrics.clone(),
                        latency: observer.metrics.contract(contract_id),
                        backlog: backlog.clone(),
                    },
                )
            })
            .collect();
        let writer = GroupWriter {
            raft,
            config_id,
            config,
            telemetry,
            observer,
        };
        (handles, tokio::spawn(writer.run(rx)))
    }

    pub async fn submit(&self, cmd: MatchCommand) -> Result<RaftResponse, BatcherError> {
        let enqueued_ns = monotonic_ns();
        if let MatchCommand::PlaceLimit { timestamp_ns, .. }
        | MatchCommand::PlaceMarket { timestamp_ns, .. } = cmd
        {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| BatcherError::ClockUnavailable)?;
            if Duration::from_nanos(timestamp_ns) > now.saturating_add(Duration::from_secs(5)) {
                self.group
                    .future_timestamp_rejected
                    .fetch_add(1, Ordering::Relaxed);
                return Err(BatcherError::FutureTimestamp);
            }
            if self.backlog.rejects_orders() {
                self.group
                    .downstream_lagging_rejected
                    .fetch_add(1, Ordering::Relaxed);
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
        self.telemetry
            .commands_submitted
            .fetch_add(1, Ordering::Relaxed);
        match self.tx.try_send(item) {
            Ok(()) => {
                let result = rx.await.map_err(|_| BatcherError::Closed)??;
                self.latency
                    .record(monotonic_ns().saturating_sub(enqueued_ns));
                Ok(result)
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.telemetry.busy_rejected.fetch_add(1, Ordering::Relaxed);
                Err(BatcherError::Busy)
            }
            Err(mpsc::error::TrySendError::Closed(_)) => Err(BatcherError::Closed),
        }
    }
}
