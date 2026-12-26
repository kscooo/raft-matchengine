use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use anyhow::{Context, ensure};
use futures::{Stream, TryStreamExt};
use match_api::Executed;
use match_core::{
    BookSnapshot, ContractId, ContractRules, Depth, EventKind, OrderBook, RejectReason,
};
use openraft::async_runtime::WatchReceiver;
use openraft::entry::RaftEntry;
use openraft::storage::{EntryResponder, RaftLogStorage, RaftStateMachine};
use openraft::type_config::alias::WatchReceiverOf;
use openraft::{EntryPayload, OptionalSend, RaftMetrics, RaftSnapshotBuilder};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use tokio::sync::watch;
use tokio::task::spawn_blocking;
use tokio::time::sleep;

use crate::config::{
    Contracts, Entry, GroupId, LogId, MatchRaft, NodeRole, RaftPayload, ServedContract, Snapshot,
    SnapshotData, SnapshotMeta, StoredMembership, TypeConfig, cluster_id,
};
use crate::invalid;
use crate::market_data::Feeds;
use crate::metrics::{GroupObserver, monotonic_ns};
use crate::relay::{DownstreamBatch, Outbox};
use crate::storage::log::LogStore;
use crate::storage::s3::S3Snapshots;
use crate::storage::snapshot::{self, Header, State, index_of};

const RETRY: Duration = Duration::from_millis(100);

type Metrics = WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>;

#[derive(Default)]
struct Inner {
    last_applied: Option<LogId>,
    membership: StoredMembership,
    leader_term: Option<u64>,
    books: BTreeMap<ContractId, OrderBook>,
    confirmed_watermark: u64,
    pending: VecDeque<DownstreamBatch>,
    feeds: BTreeMap<ContractId, Feeds>,
    metrics_rx: Option<Metrics>,
}

fn respond(book: &OrderBook, index: u64, result: Result<u32, RejectReason>) -> Executed {
    Executed {
        log_index: index,
        last_seq: book.state.next_seq - 1,
        trades: result.unwrap_or(0),
        reject_reason: result.err(),
    }
}

#[derive(Clone)]
pub struct MatchStateMachine {
    observer: Arc<GroupObserver>,
    role: NodeRole,
    snapshot_path: Arc<PathBuf>,
    contracts: Contracts,
    outbox: Option<Arc<Outbox>>,
    subscriber_backlog: usize,
    snapshot_lock: Arc<tokio::sync::Mutex<()>>,
    current: watch::Sender<Option<Snapshot>>,
    inner: Arc<Mutex<Inner>>,
}

impl MatchStateMachine {
    pub(crate) fn new(
        observer: Arc<GroupObserver>,
        role: NodeRole,
        snapshot_path: PathBuf,
        contracts: Contracts,
        outbox: Option<Arc<Outbox>>,
        subscriber_backlog: usize,
    ) -> Self {
        Self {
            observer,
            role,
            snapshot_path: Arc::new(snapshot_path),
            contracts,
            outbox,
            subscriber_backlog,
            snapshot_lock: Default::default(),
            current: watch::channel(None).0,
            inner: Default::default(),
        }
    }

    pub(crate) async fn load(
        &self,
        log: &mut LogStore,
        s3: Option<&S3Snapshots>,
    ) -> anyhow::Result<()> {
        let path = self.snapshot_path.clone();
        let local = spawn_blocking(move || snapshot::load(&path)).await?;
        let purged = log.get_log_state().await?.last_purged_log_id;
        let current = match (local, purged, s3) {
            (Ok(Some(local)), Some(id), _) if index_of(&local) >= id.index => Some(local),
            (Err(e), ..) if e.kind() != io::ErrorKind::InvalidData => return Err(e.into()),
            (_, Some(id), Some(s3)) => Some(self.recover(log, s3, id).await?),
            (local, ..) => local?,
        };
        self.current.send_replace(current);
        Ok(())
    }

    pub(crate) fn attach_metrics(&self, rx: Metrics) {
        self.inner.lock().metrics_rx = Some(rx);
    }

    fn publish_contracts(&self, inner: &Inner) {
        let group_id = self.group_id();
        let mut contracts = self.contracts.write();
        for (&id, book) in &inner.books {
            if (contracts.get(&id)).is_some_and(|served| served.sm.group_id() != group_id) {
                tracing::error!(group_id, id, "contract is already served by another group");
                continue;
            }
            let served = ServedContract {
                listed: !book.state.delisted,
                sm: self.clone(),
            };
            contracts.insert(id, served);
        }
    }

    pub fn group_id(&self) -> GroupId {
        self.observer.group_id
    }

    pub fn state_hash(&self) -> [u8; 32] {
        let mut digest = Sha256::new();
        for book in self.inner.lock().books.values() {
            let state = bincode::serialize(&(book.snapshot(), book.depth()));
            digest.update(state.expect("serializable book"));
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
        Some(inner.books.get(&contract_id)?.state.rules.clone())
    }

    pub(crate) fn follow<S>(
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
        log_index: u64,
        contract_id: ContractId,
        timestamp_ns: u64,
        run: impl FnOnce(&mut OrderBook) -> Vec<Executed>,
    ) -> io::Result<(Vec<Executed>, Option<DownstreamBatch>)> {
        let start_ns = monotonic_ns();
        let book = inner.books.get_mut(&contract_id);
        let book = book.ok_or_else(|| invalid("unknown contract in the log"))?;
        let feeds = inner.feeds.entry(contract_id).or_default();
        book.state.timestamp_ns = book.state.timestamp_ns.max(timestamp_ns);
        book.state.updates = (!feeds.updates.is_empty()).then(Vec::new);
        let responses = run(book);
        let metrics = &self.observer.metrics;
        metrics.match_batch_ns.record_since(start_ns);

        let limit = self.subscriber_backlog;
        let updates = book.state.updates.take().unwrap_or_default();
        feeds.updates.publish(updates, limit);
        let events = &mut book.state.events;
        if !feeds.fills.is_empty() {
            let fills = events.iter();
            let fills = fills.filter(|e| matches!(e.kind, EventKind::TradeExecuted { .. }));
            feeds.fills.publish(fills.copied().collect(), limit);
        }
        let reports = !events.is_empty() && self.role != NodeRole::MarketDataLearner;
        let batch = reports.then(|| DownstreamBatch {
            log_index,
            events: events.as_slice().into(),
        });
        events.clear();
        Ok((responses, batch))
    }

    fn apply_entry(&self, entry: Entry) -> io::Result<(Vec<Executed>, Vec<DownstreamBatch>, u64)> {
        let log_id = entry.log_id();
        let index = log_id.index;
        let mut guard = self.inner.lock();
        let inner = &mut *guard;
        inner.last_applied = Some(log_id);
        let term = self.leader_term(inner, &log_id);
        let mut downstream = Vec::new();
        if std::mem::replace(&mut inner.leader_term, term) != term && term.is_some() {
            inner.feeds.clear();
            downstream.extend(inner.pending.iter().cloned());
        }
        let (mut responses, mut batch) = (Vec::new(), None);
        match entry.payload {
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
                timestamp_ns,
                commands,
            }) => {
                let count = commands.len() as u64;
                self.observer.metrics.commands_executed.add(count);
                let run = |book: &mut OrderBook| {
                    let run = |cmd| {
                        let result = book.execute(cmd);
                        respond(book, index, result)
                    };
                    commands.into_iter().map(run).collect()
                };
                (responses, batch) = self.execute(inner, index, contract_id, timestamp_ns, run)?;
            }
            EntryPayload::Normal(RaftPayload::List { contract_id, rules }) if rules.valid() => {
                let book = inner.books.entry(contract_id);
                let book = book.or_insert_with(|| OrderBook::new(contract_id, rules.clone()));
                if book.state.delisted {
                    (book.state.rules, book.state.delisted) = (rules.clone(), false);
                }
                if book.state.rules == rules {
                    responses.push(respond(book, index, Ok(0)));
                }
                self.publish_contracts(inner);
            }
            EntryPayload::Normal(RaftPayload::Delist {
                contract_id,
                timestamp_ns,
            }) => {
                let run = |book: &mut OrderBook| {
                    book.delist();
                    vec![respond(book, index, Ok(0))]
                };
                (responses, batch) = self.execute(inner, index, contract_id, timestamp_ns, run)?;
                self.publish_contracts(inner);
            }
            EntryPayload::Blank | EntryPayload::Normal(RaftPayload::List { .. }) => {}
        }
        inner.pending.extend(batch.clone());
        downstream.extend(batch.filter(|_| term.is_some()));
        Ok((responses, downstream, term.unwrap_or(0)))
    }

    fn freeze(&self) -> (Header, State) {
        let start_ns = monotonic_ns();
        let inner = self.inner.lock();
        let header = Header {
            group_id: self.group_id(),
            confirmed_watermark: inner.confirmed_watermark,
            meta: SnapshotMeta {
                last_log_id: inner.last_applied,
                last_membership: inner.membership.clone(),
            },
        };
        let state = State {
            books: inner.books.values().map(OrderBook::snapshot).collect(),
            pending: inner.pending.iter().cloned().collect(),
        };
        drop(inner);
        let metrics = &self.observer.metrics;
        metrics.snapshot_freeze_ns.record_since(start_ns);
        (header, state)
    }

    fn decode(&self, data: &[u8]) -> io::Result<(Header, State)> {
        let (header, state) = snapshot::open(data)?;
        if header.group_id != self.group_id() {
            return Err(invalid("wrong snapshot group"));
        }
        let state = snapshot::decode(state)?;
        let voter = (header.meta.last_membership.voter_ids()).any(|id| id == self.observer.node_id);
        let last = header.meta.last_log_id.map_or(0, |id| id.index);
        let next = |b: &BookSnapshot| (b.state.contract_id, b.state.next_seq);
        let mut next: BTreeMap<_, _> = state.books.iter().map(next).collect();
        let mut end = last + 1;
        let valid = (self.role == NodeRole::Voter || !voter)
            && next.len() == state.books.len()
            && state.books.iter().all(|b| b.state.valid())
            && header.confirmed_watermark <= last
            && state.pending.iter().rev().all(|batch| {
                let ordered = batch.log_index > header.confirmed_watermark && batch.log_index < end;
                end = batch.log_index;
                let contiguous = batch.events.iter().rev().all(|event| {
                    let next = next.get_mut(&event.contract_id);
                    next.is_some_and(|next| {
                        *next = next.saturating_sub(1);
                        event.seq == *next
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
        let frozen = self.freeze();
        let snapshot = snapshot::seal(&frozen.0, &frozen.1)?;
        if self.decode(&snapshot)? != frozen {
            return Err(invalid("snapshot round-trip mismatch"));
        }
        snapshot::persist(&self.snapshot_path, &snapshot)?;
        let meta = frozen.0.meta;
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
        let snapshot = s3.download(self.group_id(), &found).await?;
        let (sm, data) = (self.clone(), snapshot.clone());
        let (header, _) = spawn_blocking(move || sm.decode(&data)).await??;
        let meta = header.meta;
        let id = meta.last_log_id.context("missing snapshot log id")?;
        let known = id == purged || range.contains(&id.index) && log.contains(id).await?;
        ensure!(known, "S3 snapshot conflicts with local WAL");
        ensure!(
            log.cluster().await == cluster_id(meta.last_membership.membership()),
            "S3 snapshot belongs to another cluster"
        );
        self.persist(snapshot.clone()).await?;
        Ok(Snapshot { meta, snapshot })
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
            header.group_id == self.group_id()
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
            let (responses, downstream, term) = self.apply_entry(entry)?;
            if let Some(outbox) = &self.outbox {
                for batch in downstream {
                    outbox.send(term, batch).await?;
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
        snapshot: SnapshotData,
    ) -> io::Result<()> {
        let _guard = self.snapshot_lock.lock().await;
        let (sm, data) = (self.clone(), snapshot.clone());
        let (header, books, pending) = spawn_blocking(move || {
            let (header, state) = sm.decode(&data)?;
            let restored = state.books.into_iter().map(|book| {
                let id = book.state.contract_id;
                let book = OrderBook::restore(book);
                let book = book.ok_or_else(|| invalid("snapshot violates contract order limits"));
                Ok::<_, io::Error>((id, book?))
            });
            let books: BTreeMap<_, _> = restored.collect::<Result<_, _>>()?;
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
            self.persist(snapshot.clone()).await?;
            let meta = meta.clone();
            self.current.send_replace(Some(Snapshot { meta, snapshot }));
        }
        let mut inner = self.inner.lock();
        inner.last_applied = meta.last_log_id;
        inner.membership = header.meta.last_membership;
        inner.leader_term = None;
        inner.books = books;
        inner.feeds.clear();
        inner.confirmed_watermark = header.confirmed_watermark;
        inner.pending = match self.role {
            NodeRole::MarketDataLearner => VecDeque::new(),
            _ => pending.into(),
        };
        self.publish_contracts(&inner);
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
