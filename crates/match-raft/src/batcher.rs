//! Bounded ingress micro-batcher with explicit `Busy` backpressure.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use match_core::{MatchCommand, RaftPayload, RaftResponse};
use match_telemetry::{Telemetry, WriteTrace, monotonic_ns};
use thiserror::Error;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::config::MatchRaft;

#[derive(Debug, Error)]
pub enum BatcherError {
    #[error("ingress queue full (backpressure)")]
    Busy,
    #[error("batcher channel closed")]
    Closed,
    #[error("raft write failed: {0}")]
    Raft(String),
}

#[derive(Debug, Clone, Copy)]
pub struct BatcherConfig {
    /// Fixed bounded queue capacity; excess requests fail fast with `BatcherError::Busy`.
    pub queue_capacity: usize,
    /// Maximum commands packed into a single Raft log entry.
    pub max_batch_size: usize,
    /// Maximum micro-batch linger window (0 = drain already-queued commands immediately).
    pub max_batch_wait: Duration,
}

impl Default for BatcherConfig {
    fn default() -> Self {
        Self {
            queue_capacity: 8192,
            max_batch_size: 128,
            max_batch_wait: Duration::ZERO,
        }
    }
}

struct PendingCmd {
    cmd: MatchCommand,
    enqueued_ns: u64,
    reply: oneshot::Sender<Result<RaftResponse, BatcherError>>,
}

#[derive(Clone)]
pub struct CommandBatcher {
    tx: mpsc::Sender<PendingCmd>,
    telemetry: Arc<Telemetry>,
}

impl CommandBatcher {
    pub fn spawn(
        raft: MatchRaft,
        config: BatcherConfig,
        telemetry: Arc<Telemetry>,
        trace: Arc<WriteTrace>,
    ) -> (Self, JoinHandle<()>) {
        let (tx, mut rx) = mpsc::channel::<PendingCmd>(config.queue_capacity);
        let tel_bg = telemetry.clone();

        let handle = tokio::spawn(async move {
            let mut cmds = Vec::with_capacity(config.max_batch_size);
            let mut replies = Vec::with_capacity(config.max_batch_size);

            while let Some(first) = rx.recv().await {
                let batch_first_ns = first.enqueued_ns;
                cmds.clear();
                replies.clear();
                cmds.push(first.cmd);
                replies.push(first.reply);

                // Drain immediately available items up to max_batch_size.
                while cmds.len() < config.max_batch_size {
                    match rx.try_recv() {
                        Ok(item) => {
                            cmds.push(item.cmd);
                            replies.push(item.reply);
                        }
                        Err(_) => break,
                    }
                }

                // Optional micro-wait to accumulate more commands when traffic is bursty.
                if cmds.len() < config.max_batch_size && !config.max_batch_wait.is_zero() {
                    let deadline = tokio::time::Instant::now() + config.max_batch_wait;
                    while cmds.len() < config.max_batch_size {
                        match tokio::time::timeout_at(deadline, rx.recv()).await {
                            Ok(Some(item)) => {
                                cmds.push(item.cmd);
                                replies.push(item.reply);
                            }
                            _ => break,
                        }
                    }
                }

                let pack_ns = monotonic_ns();
                tel_bg
                    .ingest_batch_wait_ns
                    .record(pack_ns.saturating_sub(batch_first_ns));
                tel_bg.batch_size.record(cmds.len() as u64);

                let (trace_batch_id, _) = trace.start_batch();
                let payload = RaftPayload::Batch {
                    trace_batch_id,
                    commands: std::mem::take(&mut cmds),
                };

                let intake_start = monotonic_ns();
                let res = raft.client_write(payload).await;
                let intake_dur = monotonic_ns().saturating_sub(intake_start);
                tel_bg.raft_intake_ns.record(intake_dur);

                match res {
                    Ok(write_resp) => {
                        let r = write_resp.data;
                        for ch in replies.drain(..) {
                            let _ = ch.send(Ok(r));
                        }
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        for ch in replies.drain(..) {
                            let _ = ch.send(Err(BatcherError::Raft(msg.clone())));
                        }
                    }
                }
            }
        });

        (Self { tx, telemetry }, handle)
    }

    /// Submit a single command non-blockingly into the bounded queue; fails fast with `Busy`
    /// if the queue is full.
    pub async fn submit(&self, cmd: MatchCommand) -> Result<RaftResponse, BatcherError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        let item = PendingCmd {
            cmd,
            enqueued_ns: monotonic_ns(),
            reply: reply_tx,
        };
        self.telemetry
            .commands_submitted
            .fetch_add(1, Ordering::Relaxed);

        match self.tx.try_send(item) {
            Ok(()) => reply_rx.await.map_err(|_| BatcherError::Closed)?,
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.telemetry.busy_rejected.fetch_add(1, Ordering::Relaxed);
                Err(BatcherError::Busy)
            }
            Err(mpsc::error::TrySendError::Closed(_)) => Err(BatcherError::Closed),
        }
    }
}
