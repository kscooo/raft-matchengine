use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use anyhow::{Context, ensure};
use futures::{Stream, TryStreamExt};
use match_core::{
    ContractId, ContractRules, Depth, MatchEvent, OrderBook, OrderBookSnapshot, RaftPayload,
    RaftResponse, RejectReason,
};
use openraft::async_runtime::WatchReceiver;
use openraft::entry::RaftEntry;
use openraft::storage::{EntryResponder, RaftLogStorage, RaftStateMachine};
use openraft::type_config::alias::WatchReceiverOf;
use openraft::{EntryPayload, OptionalSend, RaftMetrics, RaftSnapshotBuilder};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::watch;
use tokio::task::spawn_blocking;
use tokio::time::{Duration, sleep};

use crate::GroupOptions;
use crate::config::{
    Entry, GroupId, LogId, MatchRaft, Snapshot, SnapshotData, SnapshotMeta, StoredMembership,
    TypeConfig, cluster_id,
};
use crate::directory::{Contracts, ServedContract};
use crate::invalid;
use crate::market_data::Feeds;
use crate::metrics::{GroupObserver, monotonic_ns};
use crate::network::PeerIdentity;
use crate::relay::RelaySender;
use crate::storage::log::{CommitTimes, LogStore};
use crate::storage::s3::S3Snapshots;
use crate::storage::snapshot::{self, Header, index_of};

mod codec;

const SNAPSHOT_FILE: &str = "snapshot.bin";
const RETRY: Duration = Duration::from_millis(100);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeRole {
    Voter,
    SnapshotLearner,
    MarketDataLearner,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DownstreamBatch {
    #[serde(skip)]
    pub leader_term: u64,
    pub log_index: u64,
    pub contract_id: ContractId,
    pub events: Arc<[MatchEvent]>,
}

impl DownstreamBatch {
    pub fn bytes(&self) -> u64 {
        size_of_val(&*self.events) as u64
    }
}

type Metrics = WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>;

#[derive(Debug, PartialEq, Eq)]
struct State {
    books: BTreeMap<ContractId, OrderBookSnapshot>,
    pending: Vec<DownstreamBatch>,
}

struct Inner {
    last_applied: Option<LogId>,
    membership: StoredMembership,
    leader_term: Option<u64>,
    books: BTreeMap<ContractId, OrderBook>,
    confirmed_watermark: u64,
    pending: VecDeque<DownstreamBatch>,
    event_buf: Vec<MatchEvent>,
    feeds: BTreeMap<ContractId, Feeds>,
    served: Option<Contracts>,
    metrics_rx: Option<Metrics>,
}

fn respond(
    book: &OrderBook,
    index: u64,
    trades_executed: u32,
    rejection: Option<RejectReason>,
) -> RaftResponse {
    RaftResponse {
        applied_log_index: index,
        last_seq: book.next_seq - 1,
        trades_executed,
        rejection,
    }
}

#[derive(Clone)]
pub struct MatchStateMachine {
    observer: Arc<GroupObserver>,
    config_id: [u8; 32],
    role: NodeRole,
    pool_capacity: usize,
    snapshot_path: Arc<PathBuf>,
    snapshot_lock: Arc<tokio::sync::Mutex<()>>,
    current: watch::Sender<Option<Snapshot>>,
    commits: CommitTimes,
    inner: Arc<Mutex<Inner>>,
    relay_tx: Option<RelaySender>,
    subscriber_backlog: usize,
}

impl MatchStateMachine {
    pub(crate) async fn open(
        options: &GroupOptions,
        dir: &Path,
        observer: Arc<GroupObserver>,
        log: &mut LogStore,
        relay_tx: Option<RelaySender>,
    ) -> anyhow::Result<Self> {
        let capacity = options.initial_pool_capacity;
        let books = options.contracts.iter();
        let books =
            books.map(|(&id, rules)| (id, OrderBook::with_rules(id, capacity, rules.clone())));
        let sm = Self {
            observer,
            config_id: options.config_id(),
            role: options.role,
            pool_capacity: capacity,
            snapshot_path: Arc::new(dir.join(SNAPSHOT_FILE)),
            snapshot_lock: Default::default(),
            current: watch::channel(None).0,
            commits: log.commits.clone(),
            inner: Arc::new(Mutex::new(Inner {
                last_applied: None,
                membership: Default::default(),
                leader_term: None,
                books: books.collect(),
                confirmed_watermark: 0,
                pending: VecDeque::new(),
                event_buf: Vec::new(),
                feeds: BTreeMap::new(),
                served: None,
                metrics_rx: None,
            })),
            relay_tx,
            subscriber_backlog: options.subscriber_backlog,
        };
        let path = sm.snapshot_path.clone();
        let local = spawn_blocking(move || snapshot::load(&path)).await?;
        let purged = log.get_log_state().await?.last_purged_log_id;
        let current = match (local, purged, &options.s3_snapshots) {
            (Ok(Some(local)), Some(id), _) if index_of(&local) >= id.index => Some(local),
            (Err(e), ..) if e.kind() != io::ErrorKind::InvalidData => return Err(e.into()),
            (_, Some(id), Some(s3)) => Some(sm.recover(log, s3, id).await?),
            (local, ..) => local?,
        };
        sm.current.send_replace(current);
        Ok(sm)
    }

    pub(crate) fn attach_metrics(&self, rx: Metrics) {
        self.inner.lock().metrics_rx = Some(rx);
    }

    pub(crate) fn serve(&self, contracts: Contracts) {
        let mut inner = self.inner.lock();
        inner.served = Some(contracts);
        self.publish_contracts(&inner);
    }

    fn publish_contracts(&self, inner: &Inner) {
        let Some(contracts) = &inner.served else {
            return;
        };
        let group_id = self.group_id();
        let mut contracts = contracts.write();
        for (&id, book) in &inner.books {
            if (contracts.get(&id)).is_some_and(|served| served.group_id != group_id) {
                tracing::error!(group_id, id, "contract is already served by another group");
                continue;
            }
            let served = ServedContract {
                group_id,
                listed: !book.delisted(),
                sm: self.clone(),
            };
            contracts.insert(id, served);
        }
    }

    pub fn group_id(&self) -> GroupId {
        self.observer.group_id
    }

    pub(crate) fn identity(&self) -> PeerIdentity {
        (self.observer.node_id, self.role, self.config_id)
    }

    pub fn state_hash(&self) -> [u8; 32] {
        let mut digest = Sha256::new_with_prefix(self.config_id);
        for book in self.inner.lock().books.values() {
            digest.update(book.state_hash());
        }
        digest.finalize().into()
    }

    pub fn confirmed_watermark(&self) -> u64 {
        self.inner.lock().confirmed_watermark
    }

    pub fn pending_len(&self) -> usize {
        self.inner.lock().pending.len()
    }

    pub(crate) fn last_applied(&self) -> Option<LogId> {
        self.inner.lock().last_applied
    }

    pub fn last_applied_index(&self) -> u64 {
        self.last_applied().map_or(0, |id| id.index)
    }

    pub fn active_orders(&self) -> usize {
        let inner = self.inner.lock();
        inner.books.values().map(OrderBook::active_orders).sum()
    }

    pub fn depth(&self, contract_id: ContractId) -> Option<Depth> {
        let inner = self.inner.lock();
        Some(inner.books.get(&contract_id)?.depth())
    }

    pub fn rules(&self, contract_id: ContractId) -> Option<ContractRules> {
        let inner = self.inner.lock();
        Some(inner.books.get(&contract_id)?.rules().clone())
    }

    pub(crate) fn leads(&self) -> bool {
        self.inner.lock().leader_term.is_some()
    }

    pub(crate) fn subscribe<S>(
        &self,
        contract_id: ContractId,
        open: impl FnOnce(&mut Feeds, &OrderBook) -> S,
    ) -> Option<S> {
        let mut guard = self.inner.lock();
        let inner = &mut *guard;
        if inner.leader_term.is_some() {
            return None;
        }
        let book = inner.books.get(&contract_id)?;
        let feeds = inner.feeds.entry(contract_id).or_default();
        Some(open(feeds, book))
    }

    fn snapshot_index(&self) -> u64 {
        self.current.borrow().as_ref().map_or(0, index_of)
    }

    fn leader_term(&self, inner: &Inner, log_id: &LogId) -> Option<u64> {
        let leader = log_id.committed_leader_id();
        let current_term = inner.metrics_rx.as_ref()?.borrow_watched().current_term;
        let leads = leader.node_id == self.observer.node_id && leader.term >= current_term;
        leads.then_some(leader.term)
    }

    fn execute(
        &self,
        inner: &mut Inner,
        index: u64,
        contract_id: ContractId,
        timestamp_ns: u64,
        run: impl FnOnce(&mut OrderBook, &mut Vec<MatchEvent>) -> Vec<RaftResponse>,
    ) -> io::Result<(Vec<RaftResponse>, Option<DownstreamBatch>)> {
        let start_ns = monotonic_ns();
        let book = inner.books.get_mut(&contract_id);
        let book = book.ok_or_else(|| invalid("unknown contract in the log"))?;
        book.timestamp_ns = book.timestamp_ns.max(timestamp_ns);
        let events = &mut inner.event_buf;
        events.clear();
        let feeds = inner.feeds.entry(contract_id).or_default();
        book.public.events = (!feeds.updates.is_empty()).then(Vec::new);
        let responses = run(book, events);

        let metrics = &self.observer.metrics;
        metrics.match_batch_ns.record_since(start_ns);
        let updates = book.public.events.take().unwrap_or_default();
        feeds.updates.publish(updates, self.subscriber_backlog);
        if !feeds.fills.is_empty() {
            let fills = events.iter().copied();
            let fills = fills.filter(|e| matches!(e, MatchEvent::TradeExecuted { .. }));
            (feeds.fills).publish(fills.collect(), self.subscriber_backlog);
        }
        let batch = (!events.is_empty() && self.role != NodeRole::MarketDataLearner).then(|| {
            DownstreamBatch {
                leader_term: inner.leader_term.unwrap_or(0),
                log_index: index,
                contract_id,
                events: events.as_slice().into(),
            }
        });
        Ok((responses, batch))
    }

    fn list(
        &self,
        inner: &mut Inner,
        index: u64,
        contract_id: ContractId,
        rules: ContractRules,
    ) -> Vec<RaftResponse> {
        let capacity = self.pool_capacity;
        let created = || OrderBook::with_rules(contract_id, capacity, rules.clone());
        let book = inner.books.entry(contract_id).or_insert_with(created);
        if book.delisted() {
            book.relist(rules);
        } else if *book.rules() != rules {
            return vec![];
        }
        let response = respond(book, index, 0, None);
        self.publish_contracts(inner);
        vec![response]
    }

    fn apply_entry(&self, entry: Entry) -> io::Result<(Vec<RaftResponse>, Vec<DownstreamBatch>)> {
        let log_id = entry.log_id();
        let index = log_id.index;
        let committed_ns = {
            let mut commits = self.commits.lock();
            while commits.front().is_some_and(|&(last, _)| last < index) {
                commits.pop_front();
            }
            commits.front().map(|&(_, time)| time)
        };
        let mut guard = self.inner.lock();
        let inner = &mut *guard;
        inner.last_applied = Some(log_id);
        let term = self.leader_term(inner, &log_id);
        let mut downstream = Vec::new();
        if std::mem::replace(&mut inner.leader_term, term) != term
            && let Some(term) = term
        {
            inner.feeds.clear();
            inner.pending.iter_mut().for_each(|b| b.leader_term = term);
            downstream.extend(inner.pending.iter().cloned());
        }
        let (mut responses, mut batch) = (Vec::new(), None);
        match entry.payload {
            EntryPayload::Blank => {}
            EntryPayload::Membership(membership) => {
                let node_id = self.observer.node_id;
                if self.role != NodeRole::Voter && membership.voter_ids().any(|id| id == node_id) {
                    return Err(invalid("learner cannot become a voter"));
                }
                inner.membership = StoredMembership::new(Some(log_id), membership);
            }
            EntryPayload::Normal(RaftPayload::AdvanceWatermark {
                confirmed_log_index,
            }) => {
                let confirmed = inner.confirmed_watermark.max(confirmed_log_index);
                inner.confirmed_watermark = confirmed;
                while (inner.pending.front()).is_some_and(|b| b.log_index <= confirmed) {
                    inner.pending.pop_front();
                }
            }
            EntryPayload::Normal(RaftPayload::Batch {
                contract_id,
                config_id,
                timestamp_ns,
                commands,
            }) => {
                self.check_config(config_id)?;
                if let Some(start_ns) = committed_ns.filter(|_| term.is_some()) {
                    let metrics = &self.observer.metrics;
                    metrics.commit_to_apply_ns.record_since(start_ns);
                }
                self.observer
                    .metrics
                    .commands_executed
                    .add(commands.len() as u64);
                (responses, batch) =
                    self.execute(inner, index, contract_id, timestamp_ns, |book, events| {
                        let mut responses = Vec::new();
                        for cmd in commands {
                            let first = events.len();
                            let filled = book.execute(cmd, events);
                            if term.is_some() {
                                let rejection = match events.get(first) {
                                    Some(MatchEvent::OrderRejected { reason, .. }) => Some(*reason),
                                    _ => None,
                                };
                                responses.push(respond(book, index, filled, rejection));
                            }
                        }
                        responses
                    })?;
            }
            EntryPayload::Normal(RaftPayload::List {
                contract_id,
                config_id,
                rules,
            }) => {
                self.check_config(config_id)?;
                if !rules.valid() {
                    return Err(invalid("invalid contract rules in the log"));
                }
                responses = self.list(inner, index, contract_id, rules);
            }
            EntryPayload::Normal(RaftPayload::Delist {
                contract_id,
                config_id,
                timestamp_ns,
            }) => {
                self.check_config(config_id)?;
                (responses, batch) =
                    self.execute(inner, index, contract_id, timestamp_ns, |book, events| {
                        book.delist(events);
                        vec![respond(book, index, 0, None)]
                    })?;
                self.publish_contracts(inner);
            }
        }
        inner.pending.extend(batch.clone());
        downstream.extend(batch.filter(|_| term.is_some()));
        Ok((responses, downstream))
    }

    fn check_config(&self, config_id: [u8; 32]) -> io::Result<()> {
        if config_id != self.config_id {
            return Err(invalid("group config mismatch"));
        }
        Ok(())
    }

    fn freeze(&self) -> (Header, State) {
        let start_ns = monotonic_ns();
        let inner = self.inner.lock();
        let header = Header {
            group_id: self.group_id(),
            config_id: self.config_id,
            confirmed_watermark: inner.confirmed_watermark,
            meta: SnapshotMeta {
                last_log_id: inner.last_applied,
                last_membership: inner.membership.clone(),
            },
        };
        let books = inner.books.iter().map(|(&id, b)| (id, b.to_snapshot()));
        let state = State {
            books: books.collect(),
            pending: inner.pending.iter().cloned().collect(),
        };
        drop(inner);
        let metrics = &self.observer.metrics;
        metrics.snapshot_freeze_ns.record_since(start_ns);
        (header, state)
    }

    fn decode(&self, data: &[u8]) -> io::Result<(Header, State)> {
        let (header, body) = snapshot::open(data)?;
        if (header.group_id, header.config_id) != (self.group_id(), self.config_id) {
            return Err(invalid("wrong snapshot group or configuration"));
        }
        let state = codec::decode(body)?;
        let voter = (header.meta.last_membership.voter_ids()).any(|id| id == self.observer.node_id);
        let last = header.meta.last_log_id.map_or(0, |id| id.index);
        let books = state.books.iter();
        let mut next: BTreeMap<_, _> = books.map(|(&id, b)| (id, b.next_seq)).collect();
        let mut end = last + 1;
        let valid = (self.role == NodeRole::Voter || !voter)
            && header.confirmed_watermark <= last
            && state.pending.iter().rev().all(|batch| {
                let ordered = batch.log_index > header.confirmed_watermark && batch.log_index < end;
                end = batch.log_index;
                let contiguous = next.get_mut(&batch.contract_id).is_some_and(|next| {
                    let mut events = batch.events.iter().rev();
                    events.all(|event| {
                        *next = next.saturating_sub(1);
                        event.seq() == *next
                    })
                });
                ordered && contiguous && !batch.events.is_empty()
            });
        if !valid {
            return Err(invalid("invalid recovery snapshot"));
        }
        Ok((header, state))
    }

    fn build(&self) -> io::Result<Snapshot> {
        let (header, state) = self.freeze();
        let data = snapshot::seal(&header, |out| codec::encode(out, &state))?;
        let restored = self.decode(&data)?;
        if !restored.1.books.values().all(OrderBookSnapshot::is_valid) {
            return Err(invalid("invalid recovery snapshot"));
        }
        if restored != (header, state) {
            return Err(invalid("snapshot round-trip mismatch"));
        }
        snapshot::persist(&self.snapshot_path, &data)?;
        let (meta, snapshot) = (restored.0.meta, data);
        Ok(Snapshot { meta, snapshot })
    }

    async fn persist(&self, data: SnapshotData) -> io::Result<()> {
        let path = self.snapshot_path.clone();
        spawn_blocking(move || snapshot::persist(&path, &data)).await?
    }

    async fn recover(
        &self,
        log: &mut LogStore,
        s3: &S3Snapshots,
        purged: LogId,
    ) -> anyhow::Result<Snapshot> {
        let committed = log.read_committed().await?.map_or(0, |id| id.index);
        let range = purged.index..=committed.max(purged.index);
        let found = s3.latest(self.group_id()).await?;
        let found = found.filter(|found| range.contains(&found.index));
        let found =
            found.context("no S3 snapshot matches the local log, resync from a healthy replica")?;
        let data = s3.download(self.group_id(), &found).await?;
        let sm = self.clone();
        let decoded = spawn_blocking(move || {
            sm.decode(&data)?;
            snapshot::parse(data)
        });
        let (_, snapshot) = decoded.await??;
        let id = snapshot.meta.last_log_id;
        let id = id.context("missing snapshot log id")?;
        let known = id == purged || range.contains(&id.index) && log.contains(id).await?;
        ensure!(known, "S3 snapshot conflicts with local WAL");
        let cluster = cluster_id(snapshot.meta.last_membership.membership());
        ensure!(
            log.cluster().await == cluster,
            "S3 snapshot belongs to another cluster"
        );
        self.persist(snapshot.snapshot.clone()).await?;
        Ok(snapshot)
    }

    pub(crate) async fn upload_snapshots(self, s3: S3Snapshots) {
        let mut current = self.current.subscribe();
        current.mark_changed();
        while current.changed().await.is_ok() {
            loop {
                let Some(latest) = current.borrow_and_update().clone() else {
                    break;
                };
                let (group_id, index) = (self.group_id(), index_of(&latest));
                let Err(e) = s3.publish(group_id, index, latest.snapshot).await else {
                    break;
                };
                tracing::warn!(group_id, %e, "snapshot publication failed");
                sleep(s3.poll_interval).await;
            }
        }
    }

    pub(crate) async fn adopt_snapshots(self, raft: MatchRaft, log: LogStore, s3: S3Snapshots) {
        let metrics = raft.metrics();
        let mut rejected = None;
        loop {
            let known = metrics.borrow_watched().snapshot.map_or(0, |id| id.index);
            if self.snapshot_index() > known {
                if raft.trigger().snapshot().await.is_err() {
                    return;
                }
                sleep(RETRY).await;
                continue;
            }
            sleep(s3.poll_interval).await;
            if let Err(e) = self.adopt_latest(&log, &s3, &mut rejected).await {
                tracing::warn!(group_id = self.group_id(), %e, "cannot adopt learner snapshot");
            }
        }
    }

    async fn adopt_latest(
        &self,
        log: &LogStore,
        s3: &S3Snapshots,
        rejected: &mut Option<String>,
    ) -> anyhow::Result<()> {
        let wanted = self.snapshot_index() + 1..=self.last_applied_index();
        if wanted.is_empty() {
            return Ok(());
        }
        let found = s3.latest(self.group_id()).await?;
        let usable = |e_tag: &String| rejected.as_ref() != Some(e_tag);
        let found = found.filter(|f| wanted.contains(&f.index) && usable(&f.e_tag));
        let Some(found) = found else {
            return Ok(());
        };
        let data = s3.download(self.group_id(), &found).await?;
        let (header, snapshot) = spawn_blocking(move || snapshot::parse(data)).await??;
        let _guard = self.snapshot_lock.lock().await;
        let consistent = {
            let inner = self.inner.lock();
            (header.group_id, header.config_id) == (self.group_id(), self.config_id)
                && header.meta.last_membership == inner.membership
                && header.confirmed_watermark <= inner.confirmed_watermark
        };
        let id = header.meta.last_log_id;
        let id = id.filter(|id| consistent && wanted.contains(&id.index));
        if id.is_none_or(|id| id.index <= self.snapshot_index())
            || !log.contains(id.expect("checked")).await?
        {
            *rejected = Some(found.e_tag);
            anyhow::bail!("snapshot {} does not match the local log", found.index);
        }
        self.persist(snapshot.snapshot.clone()).await?;
        self.current.send_replace(Some(snapshot));
        Ok(())
    }
}

impl RaftSnapshotBuilder<TypeConfig> for MatchStateMachine {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(&mut self) -> io::Result<Snapshot> {
        if self.role != NodeRole::SnapshotLearner {
            let current = self.current.borrow().clone();
            return current
                .ok_or_else(|| io::Error::other("no SnapshotLearner snapshot available"));
        }
        let start_ns = monotonic_ns();
        let _guard = self.snapshot_lock.lock().await;
        let sm = self.clone();
        let built = spawn_blocking(move || sm.build()).await??;
        self.current.send_replace(Some(built.clone()));
        let metrics = &self.observer.metrics;
        metrics.snapshot_build_ns.record_since(start_ns);
        let bytes = built.snapshot.len() as u64;
        metrics.snapshot_bytes_last.store(bytes, Relaxed);
        Ok(built)
    }
}

impl RaftStateMachine<TypeConfig> for MatchStateMachine {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> io::Result<(Option<LogId>, StoredMembership)> {
        let inner = self.inner.lock();
        Ok((inner.last_applied, inner.membership.clone()))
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
        let _guard = self.snapshot_lock.lock().await;
        let (sm, source) = (self.clone(), data.clone());
        let (header, books, pending) = spawn_blocking(move || {
            let (header, state) = sm.decode(&source)?;
            let mut books = BTreeMap::new();
            for (id, book) in state.books {
                let book = OrderBook::try_from_snapshot(&book, sm.pool_capacity);
                let book = book.ok_or_else(|| invalid("snapshot violates contract order limits"));
                books.insert(id, book?);
            }
            Ok::<_, io::Error>((header, books, state.pending))
        })
        .await??;
        {
            let inner = self.inner.lock();
            if header.meta != *meta
                || header.confirmed_watermark < inner.confirmed_watermark
                || meta.last_log_id < inner.last_applied
            {
                return Err(invalid("stale recovery snapshot"));
            }
        }
        let known = |s: &Snapshot| s.meta.last_log_id == meta.last_log_id;
        if !self.current.borrow().as_ref().is_some_and(known) {
            self.persist(data.clone()).await?;
            let meta = meta.clone();
            let snapshot = data;
            self.current.send_replace(Some(Snapshot { meta, snapshot }));
        }
        let mut inner = self.inner.lock();
        inner.last_applied = meta.last_log_id;
        inner.membership = header.meta.last_membership;
        inner.leader_term = None;
        inner.books = books;
        self.publish_contracts(&inner);
        inner.feeds.clear();
        inner.confirmed_watermark = header.confirmed_watermark;
        inner.pending = match self.role {
            NodeRole::MarketDataLearner => VecDeque::new(),
            _ => pending.into(),
        };
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<Snapshot>> {
        Ok(self.current.borrow().clone())
    }

    async fn try_create_snapshot_builder(&mut self, force: bool) -> Option<Self> {
        if self.role == NodeRole::SnapshotLearner || force {
            return Some(self.clone());
        }
        let current = self.current.borrow().as_ref()?.meta.last_log_id;
        let inner = self.inner.lock();
        let published = inner.metrics_rx.as_ref()?.borrow_watched().snapshot;
        (current > published).then(|| self.clone())
    }

    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }
}
