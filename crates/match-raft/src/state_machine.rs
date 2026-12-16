//! Raft state machine implementing:
//! - Leader: immediate deterministic execution + bounded handoff to async Relay
//! - Voting Follower: delayed execution gated by `confirmed_watermark` (`pending` queue)
//!   with automatic drain-and-redeliver upon leader promotion (zero downstream event loss)
//! - SnapshotLearner: immediate execution (no watermark gating) for offloading snapshots
//! - MarketDataLearner: immediate execution + public event projection to `MarketDataSink`

use std::collections::VecDeque;
use std::io::{self, Cursor};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use futures::{Stream, TryStreamExt};
use match_core::{
    MarketId, MatchCommand, MatchEvent, OrderBook, OrderBookSnapshot, PublicMarketEvent,
    RaftPayload, RaftResponse,
};
use match_telemetry::{Telemetry, WriteTrace, monotonic_ns};
use openraft::async_runtime::WatchReceiver;
use openraft::entry::RaftEntry;
use openraft::storage::{EntryResponder, RaftStateMachine};
use openraft::type_config::alias::WatchReceiverOf;
use openraft::{EntryPayload, OptionalSend, RaftMetrics, RaftSnapshotBuilder, ServerState};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::config::{
    LogId, NodeId, Snapshot, SnapshotData, SnapshotMeta, StoredMembership, TypeConfig,
};

/// Operational role of a node within a market Raft group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeRole {
    /// Voting member: executes immediately when Leader; buffers in `pending` up to
    /// `confirmed_watermark` when Follower.
    Voter,
    /// Non-voting Learner dedicated to offloading periodic snapshots and cold-start sync.
    SnapshotLearner,
    /// Non-voting Learner dedicated to emitting low-latency public market data.
    MarketDataLearner,
}

/// Batch of matching events handed off from Leader's state machine to its async Relay.
#[derive(Debug, Clone)]
pub struct DownstreamBatch {
    pub log_index: u64,
    pub market_id: MarketId,
    pub trace_batch_id: u64,
    pub events: Vec<MatchEvent>,
}

/// Callback invoked by `MarketDataLearner` for public trade & book-level delta events.
pub type MarketDataSink = Arc<dyn Fn(u64, &[PublicMarketEvent]) + Send + Sync>;

/// Complete deterministic snapshot format (carries `pending` so Voting Follower compaction
/// never loses unconfirmed commands).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StateMachineSnapshot {
    pub book: OrderBookSnapshot,
    pub book_applied_index: u64,
    pub confirmed_watermark: u64,
    pub pending: Vec<(u64, Vec<MatchCommand>)>,
}

#[derive(Debug)]
struct StoredSnapshot {
    meta: SnapshotMeta,
    data: Vec<u8>,
}

struct StateMachineInner {
    last_applied_log: Option<LogId>,
    last_membership: StoredMembership,
    book: OrderBook,
    /// Highest Raft log index already executed into `book`.
    book_applied_index: u64,
    /// Highest Raft log index confirmed delivered to downstream MQ via `AdvanceWatermark`.
    confirmed_watermark: u64,
    /// Delayed commands buffered on a Voting Follower waiting for `confirmed_watermark`
    /// (or leader promotion drain).
    pending: VecDeque<(u64, Vec<MatchCommand>)>,
    /// Reusable event buffer to avoid per-batch heap allocation on the hot path.
    event_buf: Vec<MatchEvent>,
    /// Reusable public market-data projection buffer for `MarketDataLearner`.
    public_buf: Vec<PublicMarketEvent>,
    current_snapshot: Option<StoredSnapshot>,
    /// Attached live OpenRaft metrics watcher for race-free Leader/Follower role checks.
    metrics_rx: Option<WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>>,
}

#[derive(Clone)]
pub struct MatchStateMachine {
    node_id: NodeId,
    market_id: MarketId,
    role: NodeRole,
    min_pool_capacity: usize,
    inner: Arc<Mutex<StateMachineInner>>,
    relay_tx: Option<mpsc::Sender<DownstreamBatch>>,
    md_sink: Option<MarketDataSink>,
    telemetry: Arc<Telemetry>,
    trace: Arc<WriteTrace>,
}

impl MatchStateMachine {
    pub fn new(
        node_id: NodeId,
        market_id: MarketId,
        role: NodeRole,
        initial_pool_capacity: usize,
        relay_tx: Option<mpsc::Sender<DownstreamBatch>>,
        md_sink: Option<MarketDataSink>,
        telemetry: Arc<Telemetry>,
        trace: Arc<WriteTrace>,
    ) -> Self {
        Self {
            node_id,
            market_id,
            role,
            min_pool_capacity: initial_pool_capacity,
            inner: Arc::new(Mutex::new(StateMachineInner {
                last_applied_log: None,
                last_membership: StoredMembership::default(),
                book: OrderBook::new(market_id, initial_pool_capacity),
                book_applied_index: 0,
                confirmed_watermark: 0,
                pending: VecDeque::with_capacity(256),
                event_buf: Vec::with_capacity(512),
                public_buf: Vec::with_capacity(256),
                current_snapshot: None,
                metrics_rx: None,
            })),
            relay_tx,
            md_sink,
            telemetry,
            trace,
        }
    }

    /// Attach the Raft instance's live metrics watch receiver so `apply()` can check
    /// leadership synchronously with zero background-task lag.
    pub async fn attach_metrics(
        &self,
        rx: WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>,
    ) {
        self.inner.lock().metrics_rx = Some(rx);
    }

    pub fn role(&self) -> NodeRole {
        self.role
    }

    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    pub fn market_id(&self) -> MarketId {
        self.market_id
    }

    pub async fn state_hash(&self) -> [u8; 32] {
        self.inner.lock().book.state_hash()
    }

    pub async fn book_applied_index(&self) -> u64 {
        self.inner.lock().book_applied_index
    }

    pub async fn confirmed_watermark(&self) -> u64 {
        self.inner.lock().confirmed_watermark
    }

    pub async fn pending_len(&self) -> usize {
        self.inner.lock().pending.len()
    }

    pub async fn last_applied_index(&self) -> u64 {
        self.inner
            .lock()
            .last_applied_log
            .as_ref()
            .map_or(0, |id| id.index)
    }

    pub async fn active_orders(&self) -> usize {
        self.inner.lock().book.active_orders()
    }

    pub async fn depth(&self, levels: usize) -> (Vec<(i64, u64)>, Vec<(i64, u64)>) {
        self.inner.lock().book.depth(levels)
    }

    fn is_active_leader(inner: &StateMachineInner, node_id: NodeId, log_id: &LogId) -> bool {
        if let Some(rx) = &inner.metrics_rx {
            let m = rx.borrow_watched();
            if m.state == ServerState::Leader {
                return true;
            }
            // During the immediate election commit of a new leader's own Blank entry,
            // verify both leader node_id and current_term match.
            let lid = log_id.committed_leader_id();
            return lid.node_id == node_id && lid.term == m.current_term && m.current_term > 0;
        }
        log_id.committed_leader_id().node_id == node_id
    }

    /// Execute a command batch into `inner.book`, returning `(trades, produced_events_if_needed)`.
    fn execute_batch(
        &self,
        inner: &mut StateMachineInner,
        log_index: u64,
        trace_batch_id: u64,
        commands: &[MatchCommand],
        emit_downstream: bool,
        emit_market_data: bool,
    ) -> (u32, Option<DownstreamBatch>) {
        if log_index <= inner.book_applied_index {
            return (0, None);
        }

        let start_ns = monotonic_ns();
        inner.event_buf.clear();
        let mut trades = 0u32;

        for &cmd in commands {
            trades += inner.book.execute(cmd, &mut inner.event_buf);
        }

        inner.book_applied_index = log_index;
        let end_ns = monotonic_ns();
        let batch_dur = end_ns.saturating_sub(start_ns);

        self.telemetry.match_batch_ns.record(batch_dur);
        if !commands.is_empty() {
            self.telemetry
                .match_cmd_ns
                .record(batch_dur / (commands.len() as u64));
        }
        self.telemetry
            .commands_executed
            .fetch_add(commands.len() as u64, Ordering::Relaxed);
        self.telemetry
            .trades_executed
            .fetch_add(trades as u64, Ordering::Relaxed);
        self.telemetry
            .events_emitted
            .fetch_add(inner.event_buf.len() as u64, Ordering::Relaxed);
        self.telemetry
            .pool_active_orders
            .store(inner.book.pool.active_count() as u64, Ordering::Relaxed);
        Telemetry::update_peak(
            &self.telemetry.pool_peak_orders,
            inner.book.pool.peak_count() as u64,
        );
        self.telemetry
            .pool_grow_count
            .store(inner.book.pool.grow_count(), Ordering::Relaxed);

        self.trace.record_span(
            self.node_id,
            self.market_id,
            "match_exec",
            log_index,
            log_index,
            trace_batch_id,
            start_ns,
            end_ns,
        );

        if let Some(t0_ns) = self.trace.lookup_batch_t0(trace_batch_id) {
            let e2e = end_ns.saturating_sub(t0_ns);
            if emit_market_data {
                self.telemetry.md_learner_e2e_ns.record(e2e);
            } else if emit_downstream {
                self.telemetry.e2e_commit_apply_ns.record(e2e);
            }
        }

        if emit_market_data
            && let Some(sink) = &self.md_sink
        {
            inner.public_buf.clear();
            for ev in &inner.event_buf {
                if let Some(pub_ev) = ev.to_public() {
                    inner.public_buf.push(pub_ev);
                }
            }
            if !inner.public_buf.is_empty() {
                sink(log_index, &inner.public_buf);
            }
        }

        let downstream = if emit_downstream && !inner.event_buf.is_empty() {
            Some(DownstreamBatch {
                log_index,
                market_id: self.market_id,
                trace_batch_id,
                events: inner.event_buf.clone(),
            })
        } else {
            None
        };

        (trades, downstream)
    }

    /// Drain all buffered `pending` entries when a Voting Follower is promoted to Leader,
    /// returning the downstream batches to be redelivered via the new Leader's Relay.
    fn drain_pending_on_promotion(&self, inner: &mut StateMachineInner) -> Vec<DownstreamBatch> {
        if inner.pending.is_empty() {
            return Vec::new();
        }
        let start_ns = monotonic_ns();
        let mut drained_cmds = 0u64;
        let mut batches = Vec::with_capacity(inner.pending.len());

        while let Some((idx, cmds)) = inner.pending.pop_front() {
            if idx <= inner.book_applied_index {
                continue;
            }
            drained_cmds += cmds.len() as u64;
            let (_, batch) = self.execute_batch(inner, idx, 0, &cmds, true, false);
            if let Some(b) = batch {
                batches.push(b);
            }
        }

        let dur = monotonic_ns().saturating_sub(start_ns);
        self.telemetry.failover_drain_ns.record(dur);
        self.telemetry
            .failover_drained_cmds
            .fetch_add(drained_cmds, Ordering::Relaxed);
        batches
    }

    /// Advance a Voting Follower's delayed `pending` queue up to `confirmed_watermark`
    /// without emitting downstream events (already delivered by Leader's Relay).
    fn advance_follower_pending(&self, inner: &mut StateMachineInner) {
        let watermark = inner.confirmed_watermark;
        while let Some((idx, _)) = inner.pending.front() {
            if *idx > watermark {
                break;
            }
            let (idx, cmds) = inner.pending.pop_front().expect("front exists");
            if idx > inner.book_applied_index {
                let _ = self.execute_batch(inner, idx, 0, &cmds, false, false);
            }
        }
    }
}

impl RaftSnapshotBuilder<TypeConfig> for MatchStateMachine {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(&mut self) -> Result<Snapshot, io::Error> {
        let start_ns = monotonic_ns();
        let mut inner = self.inner.lock();

        let sm_snap = StateMachineSnapshot {
            book: inner.book.to_snapshot(),
            book_applied_index: inner.book_applied_index,
            confirmed_watermark: inner.confirmed_watermark,
            pending: inner.pending.iter().cloned().collect(),
        };
        let data = bincode::serialize(&sm_snap)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

        let meta = SnapshotMeta {
            last_log_id: inner.last_applied_log,
            last_membership: inner.last_membership.clone(),
        };
        inner.current_snapshot = Some(StoredSnapshot {
            meta: meta.clone(),
            data: data.clone(),
        });

        let dur = monotonic_ns().saturating_sub(start_ns);
        self.telemetry.snapshot_build_ns.record(dur);
        self.telemetry
            .snapshot_bytes_last
            .store(data.len() as u64, Ordering::Relaxed);

        Ok(Snapshot {
            meta,
            snapshot: Cursor::new(data),
        })
    }
}

impl RaftStateMachine<TypeConfig> for MatchStateMachine {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> Result<(Option<LogId>, StoredMembership), io::Error> {
        let inner = self.inner.lock();
        Ok((inner.last_applied_log, inner.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>> + Unpin + OptionalSend,
    {
        while let Some((entry, responder)) = entries.try_next().await? {
            let log_id = entry.log_id();
            let index = log_id.index;

            let (response, to_relay) = {
                let mut inner = self.inner.lock();
                inner.last_applied_log = Some(log_id);

                let mut relay_batches: Vec<DownstreamBatch> = Vec::new();
                let mut resp = RaftResponse {
                    applied_log_index: index,
                    last_seq: inner.book.next_seq.saturating_sub(1),
                    commands_processed: 0,
                    trades_executed: 0,
                };

                let is_leader = self.role == NodeRole::Voter
                    && (responder.is_some() || Self::is_active_leader(&inner, self.node_id, &log_id));

                // When promoted to Leader, immediately drain all unconfirmed pending commands first.
                if is_leader && !inner.pending.is_empty() {
                    relay_batches.extend(self.drain_pending_on_promotion(&mut inner));
                }

                match &entry.payload {
                    EntryPayload::Blank => {
                        // Promotion drain above already ran if this node just won leadership.
                    }
                    EntryPayload::Membership(mem) => {
                        inner.last_membership = StoredMembership::new(Some(log_id), mem.clone());
                    }
                    EntryPayload::Normal(RaftPayload::AdvanceWatermark {
                        confirmed_log_index,
                    }) => {
                        // Control entry: NEVER emit downstream events, NEVER loop.
                        if *confirmed_log_index > inner.confirmed_watermark {
                            inner.confirmed_watermark = *confirmed_log_index;
                            self.telemetry
                                .watermark_updates
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        if self.role == NodeRole::Voter && !is_leader {
                            self.advance_follower_pending(&mut inner);
                        }
                    }
                    EntryPayload::Normal(RaftPayload::Batch {
                        trace_batch_id,
                        commands,
                    }) => match self.role {
                        NodeRole::Voter if !is_leader => {
                            if index <= inner.confirmed_watermark {
                                let _ = self.execute_batch(
                                    &mut inner,
                                    index,
                                    *trace_batch_id,
                                    commands,
                                    false,
                                    false,
                                );
                            } else if index > inner.book_applied_index {
                                inner.pending.push_back((index, commands.clone()));
                                Telemetry::update_peak(
                                    &self.telemetry.follower_pending_peak,
                                    inner.pending.len() as u64,
                                );
                            }
                        }
                        NodeRole::Voter => {
                            let (trades, maybe_batch) = self.execute_batch(
                                &mut inner,
                                index,
                                *trace_batch_id,
                                commands,
                                true,
                                false,
                            );
                            if let Some(b) = maybe_batch {
                                relay_batches.push(b);
                            }
                            resp.last_seq = inner.book.next_seq.saturating_sub(1);
                            resp.commands_processed = commands.len() as u32;
                            resp.trades_executed = trades;
                        }
                        NodeRole::SnapshotLearner => {
                            let (trades, _) = self.execute_batch(
                                &mut inner,
                                index,
                                *trace_batch_id,
                                commands,
                                false,
                                false,
                            );
                            resp.last_seq = inner.book.next_seq.saturating_sub(1);
                            resp.commands_processed = commands.len() as u32;
                            resp.trades_executed = trades;
                        }
                        NodeRole::MarketDataLearner => {
                            let (trades, _) = self.execute_batch(
                                &mut inner,
                                index,
                                *trace_batch_id,
                                commands,
                                false,
                                true,
                            );
                            resp.last_seq = inner.book.next_seq.saturating_sub(1);
                            resp.commands_processed = commands.len() as u32;
                            resp.trades_executed = trades;
                        }
                    },
                }

                (resp, relay_batches)
            };

            // Handoff to async Relay outside the state-machine lock (try_send fast path).
            if let Some(tx) = &self.relay_tx {
                for batch in to_relay {
                    if let Err(mpsc::error::TrySendError::Full(b)) = tx.try_send(batch) {
                        let _ = tx.send(b).await;
                    }
                }
            }

            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        snapshot: Self::SnapshotData,
    ) -> Result<(), io::Error> {
        let data = snapshot.into_inner();
        let sm_snap: StateMachineSnapshot = bincode::deserialize(&data)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

        let mut book = OrderBook::from_snapshot(&sm_snap.book, self.min_pool_capacity);
        let mut book_applied_index = sm_snap.book_applied_index;
        let confirmed_watermark = sm_snap.confirmed_watermark;
        let mut pending: VecDeque<(u64, Vec<MatchCommand>)> = sm_snap.pending.into();

        // Learners never delay execution; apply any pending commands carried in a Voter snapshot.
        if self.role != NodeRole::Voter {
            let mut scratch = Vec::new();
            while let Some((idx, cmds)) = pending.pop_front() {
                if idx > book_applied_index {
                    for cmd in cmds {
                        book.execute(cmd, &mut scratch);
                    }
                    scratch.clear();
                    book_applied_index = idx;
                }
            }
        }

        let mut inner = self.inner.lock();
        inner.last_applied_log = meta.last_log_id;
        inner.last_membership = meta.last_membership.clone();
        inner.book = book;
        inner.book_applied_index = book_applied_index;
        inner.confirmed_watermark = confirmed_watermark;
        inner.pending = pending;
        inner.current_snapshot = Some(StoredSnapshot {
            meta: meta.clone(),
            data,
        });
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot>, io::Error> {
        let inner = self.inner.lock();
        Ok(inner.current_snapshot.as_ref().map(|s| Snapshot {
            meta: s.meta.clone(),
            snapshot: Cursor::new(s.data.clone()),
        }))
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }
}
