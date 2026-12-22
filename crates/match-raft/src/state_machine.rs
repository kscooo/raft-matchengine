use std::collections::{BTreeMap, VecDeque};
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use futures::{Stream, TryStreamExt};
use match_core::{
    ContractId, ContractRules, Depth, MatchCommand, MatchEvent, OrderBook, OrderBookSnapshot,
    PublicMarketEvent, RaftPayload, RaftResponse,
};
use match_telemetry::{TraceRecord, monotonic_ns};
use openraft::async_runtime::WatchReceiver;
use openraft::entry::RaftEntry;
use openraft::storage::{EntryResponder, RaftLogStorage, RaftStateMachine};
use openraft::type_config::alias::WatchReceiverOf;
use openraft::{EntryPayload, OptionalSend, RaftMetrics, RaftSnapshotBuilder};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::task::spawn_blocking;

use crate::GroupOptions;
use crate::config::{
    Entry, GroupId, LogId, Snapshot, SnapshotData, SnapshotMeta, StoredMembership, TypeConfig,
};
use crate::invalid;
use crate::network::PeerInfo;
use crate::observer::GroupObserver;
use crate::relay::RelaySender;
use crate::storage::S3Snapshots;
use crate::storage::log::{CommitTimes, LogStore};
use crate::storage::snapshot::{self, SnapshotChannel, index_of};

mod codec;
mod exchange;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeRole {
    Voter,
    SnapshotLearner,
    MarketDataLearner,
}

pub(crate) struct DownstreamBatch {
    pub leader_term: u64,
    pub log_index: u64,
    pub contract_id: ContractId,
    pub bytes: u64,
    pub events: Arc<[MatchEvent]>,
}

pub type MarketDataSink = Arc<dyn Fn(u64, &[PublicMarketEvent]) + Send + Sync>;

type Metrics = WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Batch {
    index: u64,
    contract_id: ContractId,
    commands: Vec<MatchCommand>,
}

impl Batch {
    fn downstream(&self, leader_term: u64, events: Arc<[MatchEvent]>) -> DownstreamBatch {
        DownstreamBatch {
            leader_term,
            log_index: self.index,
            contract_id: self.contract_id,
            bytes: (size_of_val(&*self.commands) + size_of_val(&*events)) as u64,
            events,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct StateMachineSnapshot {
    group_id: GroupId,
    config_id: [u8; 32],
    books: BTreeMap<ContractId, OrderBookSnapshot>,
    book_applied_index: u64,
    confirmed_watermark: u64,
    pending: Vec<Batch>,
}

#[derive(Default)]
struct StateMachineInner {
    last_applied_log: Option<LogId>,
    last_membership: StoredMembership,
    leader_term: Option<u64>,
    books: BTreeMap<ContractId, OrderBook>,
    book_applied_index: u64,
    confirmed_watermark: u64,
    pending: VecDeque<(Batch, Option<Arc<[MatchEvent]>>)>,
    event_buf: Vec<MatchEvent>,
    public_buf: Vec<PublicMarketEvent>,
    current_snapshot: Option<Snapshot>,
    replaying_wal: bool,
    metrics_rx: Option<Metrics>,
}

#[derive(Clone)]
pub struct MatchStateMachine {
    observer: Arc<GroupObserver>,
    rules: Arc<BTreeMap<ContractId, ContractRules>>,
    config_id: [u8; 32],
    role: NodeRole,
    min_pool_capacity: usize,
    snapshot_file: Option<Arc<PathBuf>>,
    snapshot_lock: Arc<tokio::sync::Mutex<()>>,
    pub(crate) recovery_log: Option<LogStore>,
    commits: Arc<Mutex<CommitTimes>>,
    publications: SnapshotChannel,
    inner: Arc<Mutex<StateMachineInner>>,
    relay_tx: Option<RelaySender>,
    md_sink: Option<MarketDataSink>,
}

impl MatchStateMachine {
    pub(crate) fn new(
        options: &GroupOptions,
        observer: Arc<GroupObserver>,
        log: LogStore,
        publications: SnapshotChannel,
        relay_tx: Option<RelaySender>,
        md_sink: Option<MarketDataSink>,
    ) -> Self {
        let capacity = options.initial_pool_capacity;
        let books = options.contracts.iter();
        let books = books.map(|(&id, &rules)| (id, OrderBook::with_rules(id, capacity, rules)));
        let inner = StateMachineInner {
            books: books.collect(),
            ..Default::default()
        };
        Self {
            observer,
            rules: Arc::new(options.contracts.clone()),
            config_id: options.config_id(),
            role: options.role,
            min_pool_capacity: capacity,
            snapshot_file: None,
            snapshot_lock: Default::default(),
            commits: log.commits.clone(),
            recovery_log: Some(log),
            publications,
            inner: Arc::new(Mutex::new(inner)),
            relay_tx,
            md_sink,
        }
    }

    pub(crate) async fn open_snapshot_file(
        &mut self,
        path: PathBuf,
        log: &mut LogStore,
        s3: Option<&S3Snapshots>,
    ) -> anyhow::Result<()> {
        self.snapshot_file = Some(Arc::new(path.clone()));
        let local = spawn_blocking(move || snapshot::load(&path)).await?;
        let purged = log.get_log_state().await?.last_purged_log_id;
        let current = match (local, purged, s3) {
            (Ok(Some(local)), Some(id), _) if index_of(&local) >= id.index => Some(local),
            (Err(e), _, _) if e.kind() != io::ErrorKind::InvalidData => return Err(e.into()),
            (_, Some(id), Some(remote)) => {
                let committed = log.read_committed().await?.map_or(0, |c| c.index);
                let committed = committed.max(id.index);
                let recovered = self.recover_from_s3(remote, id, committed).await?;
                Some(self.persist_snapshot(recovered).await?)
            }
            (local, _, _) => local?,
        };
        let mut inner = self.inner.lock();
        inner.current_snapshot = current;
        inner.replaying_wal = true;
        Ok(())
    }

    pub(crate) fn attach_metrics(&self, rx: Metrics) {
        let mut inner = self.inner.lock();
        inner.metrics_rx = Some(rx);
        inner.replaying_wal = false;
    }

    async fn persist_snapshot(&self, snapshot: Snapshot) -> io::Result<Snapshot> {
        let sm = self.clone();
        spawn_blocking(move || {
            let Some(path) = &sm.snapshot_file else {
                return Ok(snapshot);
            };
            let data = snapshot.snapshot.into_inner();
            let encode = |w: &mut dyn Write| w.write_all(&data);
            snapshot::build(snapshot.meta, Some(path), encode, |_| Ok(()))
        })
        .await?
    }

    pub(crate) fn snapshot_dir(&self) -> Option<PathBuf> {
        self.snapshot_file.as_ref()?.parent().map(PathBuf::from)
    }

    pub(crate) fn snapshot_progress(&self) -> (Option<LogId>, Option<LogId>) {
        let inner = self.inner.lock();
        let snapshot = inner.current_snapshot.as_ref();
        let snapshot = snapshot.and_then(|s| s.meta.last_log_id);
        (inner.last_applied_log, snapshot)
    }

    pub fn group_id(&self) -> GroupId {
        self.observer.group_id
    }

    pub(crate) fn peer_info(&self) -> PeerInfo {
        (self.observer.node_id, self.role, self.config_id)
    }

    pub async fn state_hash(&self) -> [u8; 32] {
        let mut digest = Sha256::new_with_prefix(self.config_id);
        for book in self.inner.lock().books.values() {
            digest.update(book.state_hash());
        }
        digest.finalize().into()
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
        self.inner.lock().last_applied_log.map_or(0, |id| id.index)
    }

    pub async fn active_orders(&self) -> usize {
        let inner = self.inner.lock();
        inner.books.values().map(OrderBook::active_orders).sum()
    }

    pub async fn depth_for(&self, contract_id: ContractId, levels: usize) -> Option<Depth> {
        let inner = self.inner.lock();
        Some(inner.books.get(&contract_id)?.depth(levels))
    }

    fn leader_term(&self, inner: &StateMachineInner, log_id: &LogId) -> Option<u64> {
        let leader = log_id.committed_leader_id();
        let superseded = |rx: &Metrics| leader.term < rx.borrow_watched().current_term;
        let leading = self.role == NodeRole::Voter
            && !inner.replaying_wal
            && leader.node_id == self.observer.node_id
            && !inner.metrics_rx.as_ref().is_some_and(superseded);
        leading.then_some(leader.term)
    }

    fn batch_span(
        &self,
        phase: &'static str,
        batch: &Batch,
        trace_batch_id: u64,
        start_ns: u64,
    ) -> TraceRecord {
        TraceRecord {
            contract_id: Some(batch.contract_id),
            trace_batch_id,
            ..(self.observer).span(phase, batch.index, batch.index, start_ns)
        }
    }

    fn execute_batch(
        &self,
        inner: &mut StateMachineInner,
        batch: &Batch,
        trace_batch_id: u64,
    ) -> (Vec<RaftResponse>, Option<DownstreamBatch>) {
        let mut responses = Vec::new();
        if batch.index <= inner.book_applied_index {
            return (responses, None);
        }
        let start_ns = monotonic_ns();
        let book = inner.books.get_mut(&batch.contract_id);
        let book = book.expect("validated contract");
        let events = &mut inner.event_buf;
        events.clear();
        let mut trades = 0;
        for &cmd in &batch.commands {
            let first = events.len();
            let filled = book.execute(cmd, events);
            trades += u64::from(filled);
            if inner.leader_term.is_some() {
                let rejection = match events.get(first) {
                    Some(MatchEvent::OrderRejected { reason, .. }) => Some(*reason),
                    _ => None,
                };
                responses.push(RaftResponse {
                    applied_log_index: batch.index,
                    last_seq: book.next_seq - 1,
                    commands_processed: 1,
                    trades_executed: filled,
                    rejection,
                });
            }
        }
        inner.book_applied_index = batch.index;

        let span = self.batch_span("match_exec", batch, trace_batch_id, start_ns);
        let (telemetry, trace) = (&self.observer.telemetry, &self.observer.trace);
        let commands = batch.commands.len() as u64;
        telemetry.match_batch_ns.record(span.elapsed_ns());
        if let Some(per_command) = span.elapsed_ns().checked_div(commands) {
            telemetry.match_cmd_ns.record(per_command);
        }
        telemetry.commands_executed.add(commands);
        telemetry.trades_executed.add(trades);
        telemetry.events_emitted.add(events.len() as u64);
        let pool = &book.pool;
        telemetry.pool_active_orders.set(pool.active_count() as u64);
        let peak = pool.peak_count() as u64;
        telemetry.pool_peak_orders.fetch_max(peak, Relaxed);
        telemetry.pool_grow_count.set(pool.grow_count());

        let market_data = self.role == NodeRole::MarketDataLearner && !inner.replaying_wal;
        if let Some(t0_ns) = trace.lookup_batch_t0(trace_batch_id) {
            let elapsed = span.end_ns.saturating_sub(t0_ns);
            if market_data {
                telemetry.md_learner_e2e_ns.record(elapsed);
            } else if inner.leader_term.is_some() {
                telemetry.e2e_commit_apply_ns.record(elapsed);
            }
        }
        trace.record_span(span);

        if market_data && let Some(sink) = &self.md_sink {
            inner.public_buf.clear();
            let public = events.iter().filter_map(MatchEvent::to_public);
            inner.public_buf.extend(public);
            if !inner.public_buf.is_empty() {
                sink(batch.index, &inner.public_buf);
            }
        }
        let leader_term = inner.leader_term.filter(|_| !events.is_empty());
        let downstream = leader_term.map(|term| batch.downstream(term, events.as_slice().into()));
        (responses, downstream)
    }

    fn transition(&self, inner: &mut StateMachineInner, term: Option<u64>) -> Vec<DownstreamBatch> {
        let changed = std::mem::replace(&mut inner.leader_term, term) != term;
        let Some(leader_term) = term.filter(|_| changed && !inner.pending.is_empty()) else {
            return Vec::new();
        };
        let start_ns = monotonic_ns();
        let mut pending = std::mem::take(&mut inner.pending);
        let mut batches = Vec::with_capacity(pending.len());
        let mut commands = 0;
        for (batch, events) in &mut pending {
            commands += batch.commands.len() as u64;
            if batch.index > inner.book_applied_index {
                *events = self.execute_batch(inner, batch, 0).1.map(|b| b.events);
            }
            if let Some(events) = events {
                batches.push(batch.downstream(leader_term, events.clone()));
            }
        }
        inner.pending = pending;
        let telemetry = &self.observer.telemetry;
        telemetry.failover_drain_ns.record_since(start_ns);
        telemetry.failover_drained_cmds.add(commands);
        batches
    }

    fn confirm(&self, inner: &mut StateMachineInner, watermark: u64) {
        if watermark > inner.confirmed_watermark {
            inner.confirmed_watermark = watermark;
            self.observer.telemetry.watermark_updates.add(1);
        }
        let confirmed = inner.confirmed_watermark;
        while (inner.pending.front()).is_some_and(|(b, _)| b.index <= confirmed) {
            let (batch, _) = inner.pending.pop_front().expect("front exists");
            if inner.leader_term.is_none() {
                self.execute_batch(inner, &batch, 0);
            }
        }
    }

    fn apply_entry(&self, entry: Entry) -> io::Result<(Vec<RaftResponse>, Vec<DownstreamBatch>)> {
        let log_id = entry.log_id();
        let index = log_id.index;
        let committed_ns = self.commits.lock().applied(index);
        let mut guard = self.inner.lock();
        let inner = &mut *guard;
        let leader_term = self.leader_term(inner, &log_id);
        inner.last_applied_log = Some(log_id);
        let mut downstream = self.transition(inner, leader_term);
        let mut responses = Vec::new();
        match entry.payload {
            EntryPayload::Blank => {}
            EntryPayload::Membership(membership) => {
                let node_id = self.observer.node_id;
                if self.role != NodeRole::Voter && membership.voter_ids().any(|id| id == node_id) {
                    return Err(invalid("learner cannot become a voter"));
                }
                inner.last_membership = StoredMembership::new(Some(log_id), membership);
            }
            EntryPayload::Normal(RaftPayload::AdvanceWatermark {
                confirmed_log_index,
            }) => self.confirm(inner, confirmed_log_index),
            EntryPayload::Normal(RaftPayload::Batch {
                contract_id,
                config_id,
                trace_batch_id,
                commands,
            }) => {
                if config_id != self.config_id || !self.rules.contains_key(&contract_id) {
                    return Err(invalid("contract or group config mismatch"));
                }
                let batch = Batch {
                    index,
                    contract_id,
                    commands,
                };
                let telemetry = &self.observer.telemetry;
                let market_data = self.role == NodeRole::MarketDataLearner;
                let unconfirmed = index > inner.confirmed_watermark;
                let mut events = None;
                if leader_term.is_some() || market_data || !unconfirmed {
                    if let Some(start_ns) = committed_ns.filter(|_| leader_term.is_some()) {
                        let span =
                            self.batch_span("commit_to_apply", &batch, trace_batch_id, start_ns);
                        telemetry.commit_to_apply_ns.record(span.elapsed_ns());
                        let group = &self.observer.metrics;
                        group.commit_to_apply_ns.record(span.elapsed_ns());
                        self.observer.trace.record_span(span);
                    }
                    let (results, executed) = self.execute_batch(inner, &batch, trace_batch_id);
                    responses = results;
                    events = executed.as_ref().map(|b| b.events.clone());
                    downstream.extend(executed);
                }
                if unconfirmed && !market_data {
                    inner.pending.push_back((batch, events));
                    if leader_term.is_none() {
                        let pending = inner.pending.len() as u64;
                        telemetry.follower_pending_peak.fetch_max(pending, Relaxed);
                    }
                }
            }
        }
        Ok((responses, downstream))
    }

    fn freeze_snapshot(&self) -> (SnapshotMeta, StateMachineSnapshot) {
        let inner = self.inner.lock();
        let start_ns = monotonic_ns();
        let meta = SnapshotMeta {
            last_log_id: inner.last_applied_log,
            last_membership: inner.last_membership.clone(),
        };
        let books = inner.books.iter().map(|(&id, b)| (id, b.to_snapshot()));
        let pending = inner.pending.iter().map(|(batch, _)| batch.clone());
        let snapshot = StateMachineSnapshot {
            group_id: self.group_id(),
            config_id: self.config_id,
            books: books.collect(),
            book_applied_index: inner.book_applied_index,
            confirmed_watermark: inner.confirmed_watermark,
            pending: pending.collect(),
        };
        drop(inner);
        let metrics = &self.observer.metrics;
        metrics.snapshot_freeze_ns.record_since(start_ns);
        (meta, snapshot)
    }

    fn check_header(&self, data: &[u8]) -> io::Result<()> {
        codec::check_header(data, self.group_id(), self.config_id).map(drop)
    }

    fn decode_snapshot(&self, source: &Snapshot) -> io::Result<StateMachineSnapshot> {
        let data = source.snapshot.get_ref();
        let snap = codec::decode(data, self.group_id(), self.config_id)?;
        let last = index_of(source);
        let mut voters = source.meta.last_membership.voter_ids();
        let mut previous = snap.confirmed_watermark;
        let valid = snap.books.len() == self.rules.len()
            && (snap.books.iter())
                .all(|(id, b)| *id == b.contract_id && self.rules.get(id) == Some(&b.rules))
            && (self.role == NodeRole::Voter || voters.all(|id| id != self.observer.node_id))
            && snap.confirmed_watermark <= last
            && snap.book_applied_index == snap.confirmed_watermark
            && (self.role != NodeRole::SnapshotLearner
                || snap.books.values().all(OrderBookSnapshot::is_valid))
            && snap.pending.iter().all(|batch| {
                let ordered = batch.index > previous && batch.index <= last;
                previous = batch.index;
                ordered && self.rules.contains_key(&batch.contract_id)
            });
        if !valid {
            return Err(invalid("invalid recovery snapshot"));
        }
        Ok(snap)
    }
}

impl RaftSnapshotBuilder<TypeConfig> for MatchStateMachine {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(&mut self) -> io::Result<Snapshot> {
        if self.role != NodeRole::SnapshotLearner {
            let current = self.get_current_snapshot().await?;
            return current
                .ok_or_else(|| io::Error::other("no SnapshotLearner snapshot available"));
        }
        let start_ns = monotonic_ns();
        let _publish = self.snapshot_lock.lock().await;
        let sm = self.clone();
        let (stored, watermark) = spawn_blocking(move || {
            let (meta, state) = sm.freeze_snapshot();
            let path = sm.snapshot_file.as_ref().map(|path| path.as_path());
            let encode = |w: &mut dyn Write| codec::encode(w, &state);
            let stored = snapshot::build(meta, path, encode, |stored| {
                if sm.decode_snapshot(stored)? != state {
                    return Err(invalid("snapshot round-trip mismatch"));
                }
                Ok(())
            })?;
            Ok::<_, io::Error>((stored, state.confirmed_watermark))
        })
        .await??;
        self.inner.lock().current_snapshot = Some(stored.clone());
        self.announce(stored.clone(), watermark);

        let elapsed = monotonic_ns().saturating_sub(start_ns);
        let bytes = stored.snapshot.get_ref().len() as u64;
        let (telemetry, metrics) = (&self.observer.telemetry, &self.observer.metrics);
        telemetry.snapshot_build_ns.record(elapsed);
        telemetry.snapshot_bytes_last.set(bytes);
        metrics.snapshot_build_ns.record(elapsed);
        metrics.snapshot_bytes_last.set(bytes);
        Ok(stored)
    }
}

impl RaftStateMachine<TypeConfig> for MatchStateMachine {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> io::Result<(Option<LogId>, StoredMembership)> {
        let inner = self.inner.lock();
        Ok((inner.last_applied_log, inner.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> io::Result<()>
    where
        Strm: Stream<Item = io::Result<EntryResponder<TypeConfig>>> + Unpin + OptionalSend,
    {
        while let Some((entry, responder)) = entries.try_next().await? {
            let (responses, downstream) = self.apply_entry(entry)?;
            if let Some(tx) = &self.relay_tx {
                for batch in downstream {
                    tx.send(batch).await?;
                }
            }
            if let Some(responder) = responder {
                responder.send(responses);
            }
        }
        Ok(())
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        data: SnapshotData,
    ) -> io::Result<()> {
        let _publish = self.snapshot_lock.lock().await;
        let mut stored = Snapshot {
            meta: meta.clone(),
            snapshot: data,
        };
        let (sm, source) = (self.clone(), stored.clone());
        let (books, snap, replaying_wal) = spawn_blocking(move || {
            let mut snap = sm.decode_snapshot(&source)?;
            let replaying_wal = {
                let inner = sm.inner.lock();
                if snap.confirmed_watermark < inner.confirmed_watermark
                    || source.meta.last_log_id < inner.last_applied_log
                {
                    return Err(invalid("stale recovery snapshot"));
                }
                inner.replaying_wal
            };
            let mut books = BTreeMap::new();
            for (id, book) in std::mem::take(&mut snap.books) {
                let book = OrderBook::try_from_snapshot(&book, sm.min_pool_capacity);
                let book = book.ok_or_else(|| invalid("snapshot violates contract order limits"));
                books.insert(id, book?);
            }
            if sm.role == NodeRole::MarketDataLearner {
                let mut scratch = Vec::new();
                for batch in snap.pending.drain(..) {
                    let book = books.get_mut(&batch.contract_id);
                    let book = book.expect("validated contract");
                    for cmd in batch.commands {
                        scratch.clear();
                        book.execute(cmd, &mut scratch);
                    }
                    snap.book_applied_index = batch.index;
                }
            }
            Ok((books, snap, replaying_wal))
        })
        .await??;
        if !replaying_wal {
            stored = self.persist_snapshot(stored).await?;
        }
        let mut inner = self.inner.lock();
        inner.last_applied_log = meta.last_log_id;
        inner.last_membership = meta.last_membership.clone();
        inner.leader_term = None;
        inner.books = books;
        inner.book_applied_index = snap.book_applied_index;
        inner.confirmed_watermark = snap.confirmed_watermark;
        inner.pending = snap.pending.into_iter().map(|b| (b, None)).collect();
        inner.current_snapshot = Some(stored.clone());
        if replaying_wal && self.role == NodeRole::SnapshotLearner {
            self.announce(stored, snap.confirmed_watermark);
        }
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<Snapshot>> {
        Ok(self.inner.lock().current_snapshot.clone())
    }

    async fn try_create_snapshot_builder(&mut self, force: bool) -> Option<Self> {
        if self.role == NodeRole::SnapshotLearner || force {
            return Some(self.clone());
        }
        let inner = self.inner.lock();
        let current = inner.current_snapshot.as_ref()?.meta.last_log_id;
        let metrics = inner.metrics_rx.as_ref();
        let published = metrics.and_then(|rx| rx.borrow_watched().snapshot);
        (current > published).then(|| self.clone())
    }

    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }
}
