use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, VecDeque};
use std::io::{self, Cursor};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bincode::Options;
use futures::{Stream, TryStreamExt};
use match_core::{
    ContractId, ContractRules, Depth, MatchCommand, MatchEvent, OrderBook, OrderBookSnapshot,
    PublicMarketEvent, RaftPayload, RaftResponse,
};
use match_telemetry::{GroupMetrics, Telemetry, WriteTrace, monotonic_ns};
use openraft::async_runtime::WatchReceiver;
use openraft::entry::RaftEntry;
use openraft::storage::{EntryResponder, RaftLogStorage, RaftStateMachine};
use openraft::type_config::alias::WatchReceiverOf;
use openraft::{EntryPayload, OptionalSend, RaftMetrics, RaftSnapshotBuilder};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch};

use crate::config::{
    GroupId, LogId, NodeId, Snapshot, SnapshotData, SnapshotMeta, StoredMembership, TypeConfig,
};
use crate::storage::recovery::RecoveryLog;
use crate::storage::snapshot::{SnapshotChannel, StoredSnapshot};
use crate::storage::traced_log::CommitTimes;
use crate::storage::{S3Snapshots, WalLogStore};

mod exchange;

const GROUP_CONFIG_VERSION: u32 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeRole {
    Voter,
    SnapshotLearner,
    MarketDataLearner,
}

#[derive(Debug, Clone)]
pub struct DownstreamBatch {
    pub leader_term: u64,
    pub log_index: u64,
    pub contract_id: ContractId,
    pub trace_batch_id: u64,
    pub events: Vec<MatchEvent>,
}

pub type MarketDataSink = Arc<dyn Fn(u64, &[PublicMarketEvent]) + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateMachineSnapshot {
    pub group_id: GroupId,
    pub config_id: [u8; 32],
    pub books: BTreeMap<ContractId, OrderBookSnapshot>,
    pub book_applied_index: u64,
    pub confirmed_watermark: u64,
    pub pending: Vec<(u64, ContractId, Vec<MatchCommand>)>,
}

struct StateMachineInner {
    last_applied_log: Option<LogId>,
    last_membership: StoredMembership,
    leader_term: Option<u64>,
    books: BTreeMap<ContractId, OrderBook>,
    book_applied_index: u64,
    confirmed_watermark: u64,
    pending: VecDeque<(u64, ContractId, Vec<MatchCommand>)>,
    event_buf: Vec<MatchEvent>,
    public_buf: Vec<PublicMarketEvent>,
    current_snapshot: Option<Arc<StoredSnapshot>>,
    replaying_wal: bool,
    metrics_rx: Option<WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>>,
}

#[derive(Clone)]
pub struct MatchStateMachine {
    node_id: NodeId,
    group_id: GroupId,
    rules: Arc<BTreeMap<ContractId, ContractRules>>,
    config_id: [u8; 32],
    role: NodeRole,
    min_pool_capacity: usize,
    snapshot_file: Option<Arc<PathBuf>>,
    snapshot_lock: Arc<tokio::sync::Mutex<()>>,
    pub(crate) recovery_log: Option<RecoveryLog>,
    pub(crate) publications: SnapshotChannel,
    pub(crate) commits: Option<Arc<Mutex<CommitTimes>>>,
    group_metrics: Arc<GroupMetrics>,
    inner: Arc<Mutex<StateMachineInner>>,
    relay_tx: Option<mpsc::Sender<DownstreamBatch>>,
    md_sink: Option<MarketDataSink>,
    telemetry: Arc<Telemetry>,
    trace: Arc<WriteTrace>,
}

impl MatchStateMachine {
    pub(crate) fn new(
        node_id: NodeId,
        options: &crate::GroupOptions,
        relay_tx: Option<mpsc::Sender<DownstreamBatch>>,
        md_sink: Option<MarketDataSink>,
        telemetry: Arc<Telemetry>,
        trace: Arc<WriteTrace>,
    ) -> Self {
        let group_id = options.group_id;
        let role = options.role;
        let rules = options.contracts.clone();
        let initial_pool_capacity = options.initial_pool_capacity;
        let config_id = Sha256::digest(
            bincode::serialize(&(GROUP_CONFIG_VERSION, group_id, &rules)).expect("group config"),
        )
        .into();
        let books = Self::empty_books(&rules, initial_pool_capacity);
        Self {
            node_id,
            group_id,
            config_id,
            rules: Arc::new(rules),
            role,
            min_pool_capacity: initial_pool_capacity,
            snapshot_file: None,
            snapshot_lock: Default::default(),
            recovery_log: None,
            publications: watch::channel(None).0,
            commits: (role == NodeRole::Voter).then(Default::default),
            group_metrics: telemetry.group(group_id),
            inner: Arc::new(Mutex::new(StateMachineInner {
                last_applied_log: None,
                last_membership: StoredMembership::default(),
                leader_term: None,
                books,
                book_applied_index: 0,
                confirmed_watermark: 0,
                pending: VecDeque::with_capacity(256),
                event_buf: Vec::with_capacity(512),
                public_buf: Vec::with_capacity(256),
                current_snapshot: None,
                replaying_wal: false,
                metrics_rx: None,
            })),
            relay_tx,
            md_sink,
            telemetry,
            trace,
        }
    }

    pub(crate) async fn open_snapshot_file(
        &mut self,
        path: PathBuf,
        wal: &mut WalLogStore<TypeConfig>,
        s3: Option<&S3Snapshots>,
    ) -> anyhow::Result<()> {
        let path = Arc::new(path);
        let local = StoredSnapshot::load(path.clone()).await;
        let purged = wal.get_log_state().await?.last_purged_log_id;
        let current = match (local, purged, s3) {
            (Ok(Some(snapshot)), Some(id), _) if snapshot.index() >= id.index => Some(snapshot),
            (Err(e), _, _) if e.kind() != io::ErrorKind::InvalidData => return Err(e.into()),
            (_, Some(id), Some(remote)) => {
                let committed = wal
                    .read_committed()
                    .await?
                    .map_or(id.index, |c| c.index.max(id.index));
                let recovered = self.recover_from_s3(remote, id, committed).await?;
                recovered.persist(Some(path.clone())).await?;
                Some(recovered)
            }
            (local, _, _) => local?,
        };
        let mut inner = self.inner.lock();
        inner.current_snapshot = current;
        inner.replaying_wal = true;
        self.snapshot_file = Some(path);
        Ok(())
    }

    pub async fn attach_metrics(&self, rx: WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>) {
        let mut inner = self.inner.lock();
        inner.metrics_rx = Some(rx);
        inner.replaying_wal = false;
    }

    pub fn role(&self) -> NodeRole {
        self.role
    }

    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    pub fn group_id(&self) -> GroupId {
        self.group_id
    }

    pub(crate) fn config_id(&self) -> [u8; 32] {
        self.config_id
    }

    pub(crate) fn peer_info(&self) -> (NodeId, NodeRole, [u8; 32]) {
        (self.node_id, self.role, self.config_id)
    }

    fn empty_books(
        rules: &BTreeMap<ContractId, ContractRules>,
        capacity: usize,
    ) -> BTreeMap<ContractId, OrderBook> {
        rules
            .iter()
            .map(|(&id, &rules)| (id, OrderBook::with_rules(id, capacity, rules)))
            .collect()
    }

    fn load_books(
        &self,
        snap: &StateMachineSnapshot,
    ) -> io::Result<BTreeMap<ContractId, OrderBook>> {
        snap.books
            .iter()
            .map(|(&id, b)| {
                OrderBook::try_from_snapshot(b, self.min_pool_capacity)
                    .map(|book| (id, book))
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            "snapshot violates contract order limits",
                        )
                    })
            })
            .collect()
    }

    fn check_batch(&self, id: ContractId, config_id: [u8; 32]) -> io::Result<()> {
        if config_id != self.config_id || !self.rules.contains_key(&id) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "contract or group config mismatch",
            ));
        }
        Ok(())
    }

    pub async fn state_hash(&self) -> [u8; 32] {
        let inner = self.inner.lock();
        let mut digest = Sha256::new();
        digest.update(self.config_id);
        for book in inner.books.values() {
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
        self.inner
            .lock()
            .last_applied_log
            .as_ref()
            .map_or(0, |id| id.index)
    }

    pub async fn active_orders(&self) -> usize {
        self.inner
            .lock()
            .books
            .values()
            .map(OrderBook::active_orders)
            .sum()
    }

    pub async fn depth_for(&self, contract_id: ContractId, levels: usize) -> Option<Depth> {
        self.inner
            .lock()
            .books
            .get(&contract_id)
            .map(|book| book.depth(levels))
    }

    fn leader_term(&self, inner: &StateMachineInner, log_id: &LogId) -> Option<u64> {
        let lid = log_id.committed_leader_id();
        if self.role != NodeRole::Voter || inner.replaying_wal || lid.node_id != self.node_id {
            return None;
        }
        if let Some(rx) = &inner.metrics_rx
            && lid.term < rx.borrow_watched().current_term
        {
            return None;
        }
        Some(lid.term)
    }

    fn record_commit_to_apply(
        &self,
        start_ns: u64,
        index: u64,
        contract_id: ContractId,
        trace_batch_id: u64,
    ) {
        let end_ns = monotonic_ns();
        let elapsed = end_ns.saturating_sub(start_ns);
        self.telemetry.commit_to_apply_ns.record(elapsed);
        self.group_metrics.commit_to_apply_ns.record(elapsed);
        self.trace.record_span(match_telemetry::TraceRecord {
            peer_id: None,
            node_id: self.node_id,
            group_id: self.group_id,
            contract_id: Some(contract_id),
            phase: "commit_to_apply",
            first_index: index,
            last_index: index,
            trace_batch_id,
            start_ns,
            end_ns,
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_batch(
        &self,
        inner: &mut StateMachineInner,
        log_index: u64,
        contract_id: ContractId,
        trace_batch_id: u64,
        commands: &[MatchCommand],
        leader_term: Option<u64>,
        emit_market_data: bool,
    ) -> (Vec<RaftResponse>, Option<DownstreamBatch>) {
        if log_index <= inner.book_applied_index {
            return (Vec::new(), None);
        }

        let start_ns = monotonic_ns();
        inner.event_buf.clear();
        let mut trades = 0u64;

        let book = inner
            .books
            .get_mut(&contract_id)
            .expect("validated contract");
        let mut responses = Vec::new();
        for &cmd in commands {
            let start = inner.event_buf.len();
            let filled = book.execute(cmd, &mut inner.event_buf);
            trades += u64::from(filled);
            if leader_term.is_some() {
                let rejection = match inner.event_buf.get(start) {
                    Some(MatchEvent::OrderRejected { reason, .. }) => Some(*reason),
                    _ => None,
                };
                responses.push(RaftResponse {
                    applied_log_index: log_index,
                    last_seq: book.next_seq - 1,
                    commands_processed: 1,
                    trades_executed: filled,
                    rejection,
                });
            }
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
            .fetch_add(trades, Ordering::Relaxed);
        self.telemetry
            .events_emitted
            .fetch_add(inner.event_buf.len() as u64, Ordering::Relaxed);
        self.telemetry
            .pool_active_orders
            .store(book.pool.active_count() as u64, Ordering::Relaxed);
        Telemetry::update_peak(
            &self.telemetry.pool_peak_orders,
            book.pool.peak_count() as u64,
        );
        self.telemetry
            .pool_grow_count
            .store(book.pool.grow_count(), Ordering::Relaxed);

        self.trace.record_span(match_telemetry::TraceRecord {
            peer_id: None,
            node_id: self.node_id,
            group_id: self.group_id,
            contract_id: Some(contract_id),
            phase: "match_exec",
            first_index: log_index,
            last_index: log_index,
            trace_batch_id,
            start_ns,
            end_ns,
        });

        if let Some(t0_ns) = self.trace.lookup_batch_t0(trace_batch_id) {
            let e2e = end_ns.saturating_sub(t0_ns);
            if emit_market_data {
                self.telemetry.md_learner_e2e_ns.record(e2e);
            } else if leader_term.is_some() {
                self.telemetry.e2e_commit_apply_ns.record(e2e);
            }
        }

        if emit_market_data && let Some(sink) = &self.md_sink {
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

        let downstream = if let Some(leader_term) = leader_term
            && !inner.event_buf.is_empty()
        {
            Some(DownstreamBatch {
                leader_term,
                log_index,
                contract_id,
                trace_batch_id,
                events: inner.event_buf.clone(),
            })
        } else {
            None
        };

        (responses, downstream)
    }

    async fn restore_confirmed_book(&self) -> io::Result<()> {
        let _stable_prefix = self.snapshot_lock.lock().await;
        let (snapshot, watermark) = {
            let inner = self.inner.lock();
            (inner.current_snapshot.clone(), inner.confirmed_watermark)
        };
        let mut scratch = Vec::new();
        let (mut books, mut applied, mut first) = if let Some(snapshot) = snapshot {
            let snap = self.decode_snapshot(&snapshot.meta, &snapshot.data)?;
            if snap.confirmed_watermark > watermark {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "snapshot ahead of local ACK",
                ));
            }
            let mut books = self.load_books(&snap)?;
            let mut applied = snap.book_applied_index;
            for (index, contract, commands) in snap.pending {
                if index > watermark {
                    break;
                }
                scratch.clear();
                for cmd in commands {
                    books
                        .get_mut(&contract)
                        .expect("validated contract")
                        .execute(cmd, &mut scratch);
                }
                applied = index;
            }
            (books, applied, snapshot.index() + 1)
        } else {
            (Self::empty_books(&self.rules, self.min_pool_capacity), 0, 1)
        };

        while first <= watermark {
            let log = self
                .recovery_log
                .as_ref()
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing recovery log"))?;
            let last = first.saturating_add(255).min(watermark);
            for entry in log.entries(first, last).await? {
                let index = entry.index();
                if let EntryPayload::Normal(RaftPayload::Batch {
                    contract_id: contract,
                    config_id,
                    commands,
                    ..
                }) = entry.payload
                {
                    self.check_batch(contract, config_id)?;
                    scratch.clear();
                    for cmd in commands {
                        books
                            .get_mut(&contract)
                            .expect("validated contract")
                            .execute(cmd, &mut scratch);
                    }
                    applied = index;
                }
            }
            first = last + 1;
        }
        if applied != watermark {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "incomplete confirmed prefix",
            ));
        }
        let mut inner = self.inner.lock();
        inner.books = books;
        inner.book_applied_index = applied;
        Ok(())
    }

    fn transition(&self, inner: &mut StateMachineInner, term: Option<u64>) -> Vec<DownstreamBatch> {
        if inner.leader_term == term {
            return Vec::new();
        }
        inner.leader_term = term;
        let Some(term) = term else {
            return Vec::new();
        };
        if inner.pending.is_empty() {
            return Vec::new();
        }

        let start_ns = monotonic_ns();
        let pending = std::mem::take(&mut inner.pending);
        let mut batches = Vec::with_capacity(pending.len());
        let mut drained_cmds = 0;
        for (idx, contract, cmds) in &pending {
            drained_cmds += cmds.len() as u64;
            let (_, batch) = self.execute_batch(inner, *idx, *contract, 0, cmds, Some(term), false);
            if let Some(batch) = batch {
                batches.push(batch);
            }
        }
        inner.pending = pending;
        self.telemetry
            .failover_drain_ns
            .record(monotonic_ns().saturating_sub(start_ns));
        self.telemetry
            .failover_drained_cmds
            .fetch_add(drained_cmds, Ordering::Relaxed);
        batches
    }

    fn advance_confirmed(&self, inner: &mut StateMachineInner) {
        while inner
            .pending
            .front()
            .is_some_and(|(idx, _, _)| *idx <= inner.confirmed_watermark)
        {
            let (idx, contract, cmds) = inner.pending.pop_front().expect("front exists");
            if inner.leader_term.is_none() {
                self.execute_batch(inner, idx, contract, 0, &cmds, None, false);
            }
        }
    }

    fn check_header(&self, data: &[u8]) -> io::Result<()> {
        let (group, config): (GroupId, [u8; 32]) = bincode::deserialize_from(data)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        if group != self.group_id || config != self.config_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "wrong snapshot group or configuration",
            ));
        }
        Ok(())
    }

    fn decode_snapshot(
        &self,
        meta: &SnapshotMeta,
        data: &[u8],
    ) -> io::Result<StateMachineSnapshot> {
        self.check_header(data)?;
        let snap: StateMachineSnapshot = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .reject_trailing_bytes()
            .deserialize(data)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let last = meta.last_log_id.map_or(0, |id| id.index);
        let mut previous = snap.confirmed_watermark;
        if snap.books.len() != self.rules.len()
            || snap
                .books
                .iter()
                .any(|(id, b)| *id != b.contract_id || self.rules.get(id) != Some(&b.rules))
            || (self.role != NodeRole::Voter
                && meta
                    .last_membership
                    .voter_ids()
                    .any(|id| id == self.node_id))
            || snap.confirmed_watermark > last
            || snap.book_applied_index != snap.confirmed_watermark
            || (self.role == NodeRole::SnapshotLearner
                && snap.books.values().any(|book| !book.is_valid()))
            || snap.pending.iter().any(|(index, contract, _)| {
                let invalid =
                    !self.rules.contains_key(contract) || *index <= previous || *index > last;
                previous = *index;
                invalid
            })
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid recovery snapshot",
            ));
        }
        Ok(snap)
    }
}

impl RaftSnapshotBuilder<TypeConfig> for MatchStateMachine {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(&mut self) -> Result<Snapshot, io::Error> {
        if self.role != NodeRole::SnapshotLearner {
            return self.get_current_snapshot().await?.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "no SnapshotLearner snapshot available",
                )
            });
        }
        let start_ns = monotonic_ns();
        let _publish = self.snapshot_lock.lock().await;
        let (meta, sm_snap) = {
            let inner = self.inner.lock();
            let meta = SnapshotMeta {
                last_log_id: inner.last_applied_log,
                last_membership: inner.last_membership.clone(),
            };
            let snapshot = StateMachineSnapshot {
                group_id: self.group_id,
                config_id: self.config_id,
                books: inner
                    .books
                    .iter()
                    .map(|(&id, b)| (id, b.to_snapshot()))
                    .collect(),
                book_applied_index: inner.book_applied_index,
                confirmed_watermark: inner.confirmed_watermark,
                pending: inner.pending.iter().cloned().collect(),
            };
            (meta, snapshot)
        };
        let sm = self.clone();
        let (stored, watermark) = tokio::task::spawn_blocking(move || {
            let data = bytes::Bytes::from(bincode::serialize(&sm_snap).map_err(io::Error::other)?);
            let decoded = sm.decode_snapshot(&meta, &data)?;
            if decoded != sm_snap {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "snapshot round-trip mismatch",
                ));
            }
            Ok((
                Arc::new(StoredSnapshot { meta, data }),
                decoded.confirmed_watermark,
            ))
        })
        .await??;
        stored.persist(self.snapshot_file.clone()).await?;
        self.inner.lock().current_snapshot = Some(stored.clone());
        self.announce(stored.clone(), watermark);

        let dur = monotonic_ns().saturating_sub(start_ns);
        self.telemetry.snapshot_build_ns.record(dur);
        self.telemetry
            .snapshot_bytes_last
            .store(stored.data.len() as u64, Ordering::Relaxed);

        Ok(Snapshot {
            meta: stored.meta.clone(),
            snapshot: Cursor::new(stored.data.clone()),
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
            let committed = self
                .commits
                .as_ref()
                .and_then(|times| times.lock().applied(index));

            let (leader_term, rollback) = {
                let inner = self.inner.lock();
                let term = self.leader_term(&inner, &log_id);
                let rollback = inner.leader_term.is_some()
                    && inner.leader_term != term
                    && inner.book_applied_index > inner.confirmed_watermark;
                (term, rollback)
            };
            if rollback {
                self.restore_confirmed_book().await?;
            }
            let (response, to_relay) = {
                let mut inner = self.inner.lock();
                inner.last_applied_log = Some(log_id);

                let mut relay_batches = self.transition(&mut inner, leader_term);
                let mut resp = Vec::new();

                match entry.payload {
                    EntryPayload::Blank => {}
                    EntryPayload::Membership(mem) => {
                        if self.role != NodeRole::Voter
                            && mem.voter_ids().any(|id| id == self.node_id)
                        {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "learner cannot become a voter",
                            ));
                        }
                        inner.last_membership = StoredMembership::new(Some(log_id), mem);
                    }
                    EntryPayload::Normal(RaftPayload::AdvanceWatermark {
                        confirmed_log_index,
                    }) => {
                        if confirmed_log_index > inner.confirmed_watermark {
                            inner.confirmed_watermark = confirmed_log_index;
                            self.telemetry
                                .watermark_updates
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        self.advance_confirmed(&mut inner);
                    }
                    EntryPayload::Normal(RaftPayload::Batch {
                        contract_id,
                        config_id,
                        trace_batch_id,
                        commands,
                    }) => {
                        self.check_batch(contract_id, config_id)?;
                        let market_data = self.role == NodeRole::MarketDataLearner;
                        let unconfirmed = index > inner.confirmed_watermark;
                        if leader_term.is_some() || market_data || !unconfirmed {
                            let emit_market_data = market_data && !inner.replaying_wal;
                            if leader_term.is_some()
                                && let Some(start_ns) = committed
                            {
                                self.record_commit_to_apply(
                                    start_ns,
                                    index,
                                    contract_id,
                                    trace_batch_id,
                                );
                            }
                            let (results, batch) = self.execute_batch(
                                &mut inner,
                                index,
                                contract_id,
                                trace_batch_id,
                                &commands,
                                leader_term,
                                emit_market_data,
                            );
                            if let Some(batch) = batch {
                                relay_batches.push(batch);
                            }
                            resp = results;
                        }
                        if !market_data && unconfirmed {
                            inner.pending.push_back((index, contract_id, commands));
                            if leader_term.is_none() {
                                Telemetry::update_peak(
                                    &self.telemetry.follower_pending_peak,
                                    inner.pending.len() as u64,
                                );
                            }
                        }
                    }
                }

                (resp, relay_batches)
            };

            if let Some(tx) = &self.relay_tx {
                for batch in to_relay {
                    tx.send(batch).await.map_err(|_| {
                        io::Error::new(io::ErrorKind::BrokenPipe, "Relay channel closed")
                    })?;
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
        let _publish = self.snapshot_lock.lock().await;
        let data = snapshot.into_inner();
        let sm_snap = self.decode_snapshot(meta, &data)?;
        let market_data = self.role == NodeRole::MarketDataLearner;
        let replaying_wal = {
            let inner = self.inner.lock();
            if sm_snap.confirmed_watermark < inner.confirmed_watermark
                || meta.last_log_id < inner.last_applied_log
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "stale recovery snapshot",
                ));
            }
            inner.replaying_wal
        };

        let mut books = self.load_books(&sm_snap)?;
        let mut book_applied_index = sm_snap.book_applied_index;
        let mut pending: VecDeque<_> = sm_snap.pending.into();
        if market_data {
            let mut scratch = Vec::new();
            for (idx, contract, cmds) in pending.drain(..) {
                scratch.clear();
                for cmd in cmds {
                    books
                        .get_mut(&contract)
                        .expect("validated contract")
                        .execute(cmd, &mut scratch);
                }
                book_applied_index = idx;
            }
        }

        let stored = Arc::new(StoredSnapshot {
            meta: meta.clone(),
            data,
        });
        if !replaying_wal {
            stored.persist(self.snapshot_file.clone()).await?;
        }
        let mut inner = self.inner.lock();
        inner.last_applied_log = meta.last_log_id;
        inner.last_membership = meta.last_membership.clone();
        inner.leader_term = None;
        inner.books = books;
        inner.book_applied_index = book_applied_index;
        inner.confirmed_watermark = sm_snap.confirmed_watermark;
        inner.pending = pending;
        inner.current_snapshot = Some(stored.clone());
        if replaying_wal && self.role == NodeRole::SnapshotLearner {
            self.announce(stored, sm_snap.confirmed_watermark);
        }
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot>, io::Error> {
        let current = self.inner.lock().current_snapshot.clone();
        Ok(current.map(|s| Snapshot {
            meta: s.meta.clone(),
            snapshot: Cursor::new(s.data.clone()),
        }))
    }

    async fn try_create_snapshot_builder(&mut self, force: bool) -> Option<Self> {
        if self.role == NodeRole::SnapshotLearner || force {
            return Some(self.clone());
        }
        let inner = self.inner.lock();
        let snapshot = inner.current_snapshot.as_ref()?;
        let published = inner
            .metrics_rx
            .as_ref()
            .and_then(|rx| rx.borrow_watched().snapshot);
        (snapshot.meta.last_log_id > published).then(|| self.clone())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }
}
