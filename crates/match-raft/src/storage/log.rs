use std::collections::{BTreeMap, VecDeque};
use std::fmt::Debug;
use std::fs;
use std::io::{self, Write};
use std::ops::{Bound, RangeBounds};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use match_telemetry::monotonic_ns;
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, RaftLogStorage};
use openraft::{LogState, OptionalSend, RaftLogReader};
use parking_lot::Mutex;
use raft_log::api::raft_log_writer::RaftLogWriter;
use raft_log::codeq::{Decode, Encode, OffsetWriter};
use raft_log::{Config, FlushMetrics, RaftLog};
use rmp_serde::decode::Error as DecodeError;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::{RwLock, oneshot, watch};

use crate::config::{Entry, LogId, TypeConfig, Vote};
use crate::invalid;
use crate::observer::GroupObserver;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct MsgPack<T>(T);

impl<T: Serialize> Encode for MsgPack<T> {
    fn encode<W: io::Write>(&self, mut w: W) -> io::Result<usize> {
        let mut writer = OffsetWriter::new(&mut w);
        rmp_serde::encode::write(&mut writer, &self.0).map_err(io::Error::other)?;
        Ok(writer.offset())
    }
}

impl<T: DeserializeOwned> Decode for MsgPack<T> {
    fn decode<R: io::Read>(r: R) -> io::Result<Self> {
        rmp_serde::from_read(r).map(Self).map_err(|e| match e {
            DecodeError::InvalidMarkerRead(io) | DecodeError::InvalidDataRead(io) => io,
            e => invalid(e),
        })
    }
}

struct Flushed(Box<dyn FnOnce(io::Result<()>) + Send>);

impl raft_log::Callback for Flushed {
    fn send(self, result: io::Result<()>) {
        (self.0)(result);
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct WalTypes;

impl raft_log::Types for WalTypes {
    type LogId = MsgPack<LogId>;
    type LogPayload = MsgPack<Entry>;
    type Vote = MsgPack<Vote>;
    type Callback = Flushed;
    type UserData = MsgPack<()>;

    fn log_index(log_id: &Self::LogId) -> u64 {
        log_id.0.index
    }

    fn payload_size(payload: &Self::LogPayload) -> u64 {
        payload.encode(io::sink()).unwrap_or(0) as u64
    }
}

#[derive(Default)]
struct MemoryLog {
    entries: BTreeMap<u64, Entry>,
    vote: Option<Vote>,
    committed: Option<LogId>,
    purged: Option<LogId>,
}

#[derive(Clone)]
enum Backend {
    Memory(Arc<Mutex<MemoryLog>>),
    Wal(Arc<RwLock<RaftLog<WalTypes>>>),
}

#[derive(Default)]
pub(crate) struct CommitTimes {
    ranges: VecDeque<(u64, u64)>,
    discarded_through: Option<u64>,
}

impl CommitTimes {
    const MAX_RANGES: usize = 4096;

    fn push(&mut self, through: u64, start_ns: u64) {
        if self.ranges.len() == Self::MAX_RANGES {
            self.discarded_through = self.ranges.pop_front().map(|(last, _)| last);
        }
        self.ranges.push_back((through, start_ns));
    }

    pub fn applied(&mut self, index: u64) -> Option<u64> {
        if self.discarded_through.is_some_and(|last| index <= last) {
            return None;
        }
        while self.ranges.front().is_some_and(|&(last, _)| last < index) {
            self.ranges.pop_front();
        }
        let &(last, start_ns) = self.ranges.front()?;
        if last == index {
            self.ranges.pop_front();
        }
        Some(start_ns)
    }
}

#[derive(Clone)]
pub(crate) struct LogStore {
    backend: Backend,
    observer: Arc<GroupObserver>,
    pub commits: Arc<Mutex<CommitTimes>>,
    lifetime: watch::Sender<()>,
}

impl LogStore {
    fn new(backend: Backend, observer: Arc<GroupObserver>) -> Self {
        Self {
            backend,
            observer,
            commits: Default::default(),
            lifetime: watch::channel(()).0,
        }
    }

    pub fn memory(observer: Arc<GroupObserver>) -> Self {
        Self::new(Backend::Memory(Default::default()), observer)
    }

    pub fn open(
        dir: &Path,
        identity: &impl Serialize,
        flush_batch_wait: Duration,
        observer: Arc<GroupObserver>,
    ) -> io::Result<Self> {
        check_identity(
            dir,
            &bincode::serialize(identity).map_err(io::Error::other)?,
        )?;
        let mut config = Config::new(dir.join("wal").to_string_lossy());
        config.wal.flush_batch_wait = Some(flush_batch_wait);
        let log = RaftLog::open(Arc::new(config))?;
        Ok(Self::new(
            Backend::Wal(Arc::new(RwLock::new(log))),
            observer,
        ))
    }

    pub async fn flush_metrics(&self) -> Option<FlushMetrics> {
        match &self.backend {
            Backend::Memory(_) => None,
            Backend::Wal(log) => Some(log.read().await.stat().flush_metrics),
        }
    }

    pub async fn contains(&self, id: LogId) -> io::Result<bool> {
        let range = id.index..=id.index;
        let entries = self.clone().try_get_log_entries(range).await?;
        let entry = entries.first();
        Ok(entry
            .ok_or_else(|| invalid("incomplete recovery log"))?
            .log_id()
            == id)
    }

    pub async fn wait_for_close(self) {
        let mut closed = self.lifetime.subscribe();
        drop(self);
        let _ = closed.changed().await;
    }
}

fn check_identity(dir: &Path, identity: &[u8]) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    let (marker, wal) = (dir.join("group.meta"), dir.join("wal"));
    match fs::read(&marker) {
        Ok(stored) if stored != identity => {
            return Err(invalid("WAL group identity or contract rules mismatch"));
        }
        Ok(_) if !wal.is_dir() => return Err(invalid("missing WAL segment directory")),
        Ok(_) => return Ok(()),
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        Err(_) => {}
    }
    if fs::read_dir(dir)?.next().is_some() {
        return Err(invalid("missing group.meta in non-empty WAL directory"));
    }
    fs::create_dir(wal)?;
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    file.write_all(identity)?;
    file.as_file().sync_all()?;
    file.persist_noclobber(marker)?;
    fs::File::open(dir)?.sync_all()
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<Entry>> {
        let log = match &self.backend {
            Backend::Memory(log) => {
                let log = log.lock();
                return Ok(log.entries.range(range).map(|(_, e)| e.clone()).collect());
            }
            Backend::Wal(log) => log.read().await,
        };
        let start = match range.start_bound() {
            Bound::Included(&n) => n,
            Bound::Excluded(&n) => n.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(&n) => n.saturating_add(1),
            Bound::Excluded(&n) => n,
            Bound::Unbounded => u64::MAX,
        };
        let end = end.min(log.log_state().last().map_or(0, |id| id.0.index + 1));
        if start >= end {
            return Ok(Vec::new());
        }
        log.read(start, end)
            .map(|entry| entry.map(|(_, payload)| payload.0))
            .collect()
    }

    async fn read_vote(&mut self) -> io::Result<Option<Vote>> {
        Ok(match &self.backend {
            Backend::Memory(log) => log.lock().vote,
            Backend::Wal(log) => log.read().await.log_state().vote().map(|v| v.0),
        })
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<TypeConfig>> {
        let (purged, last) = match &self.backend {
            Backend::Memory(log) => {
                let log = log.lock();
                (
                    log.purged,
                    log.entries.values().next_back().map(|e| e.log_id()),
                )
            }
            Backend::Wal(log) => {
                let log = log.read().await;
                let state = log.log_state();
                (state.purged().map(|id| id.0), state.last().map(|id| id.0))
            }
        };
        Ok(LogState {
            last_purged_log_id: purged,
            last_log_id: last.or(purged),
        })
    }

    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> io::Result<()> {
        let log = match &self.backend {
            Backend::Memory(log) => {
                log.lock().vote = Some(*vote);
                return Ok(());
            }
            Backend::Wal(log) => log,
        };
        let (tx, rx) = oneshot::channel();
        {
            let mut log = log.write().await;
            log.save_vote(MsgPack(*vote))?;
            let done = Flushed(Box::new(|result| drop(tx.send(result))));
            log.flush(true, Some(done))?;
        }
        rx.await.map_err(io::Error::other)?
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> io::Result<()> {
        let Some(id) = committed else {
            return Ok(());
        };
        let start_ns = monotonic_ns();
        match &self.backend {
            Backend::Memory(log) => log.lock().committed = committed,
            Backend::Wal(log) => drop(log.write().await.commit(MsgPack(id))?),
        }
        self.commits.lock().push(id.index, start_ns);
        Ok(())
    }

    async fn read_committed(&mut self) -> io::Result<Option<LogId>> {
        Ok(match &self.backend {
            Backend::Memory(log) => log.lock().committed,
            Backend::Wal(log) => log.read().await.log_state().committed().map(|id| id.0),
        })
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> io::Result<()>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
    {
        let start_ns = monotonic_ns();
        let entries: Vec<_> = entries.into_iter().collect();
        let bounds = entries.first().zip(entries.last());
        let bounds = bounds.map(|(first, last)| (first.index(), last.index()));
        let observer = self.observer.clone();
        let flushed = move |result| {
            if let Some((first, last)) = bounds {
                let span = observer.span("wal_flush", first, last, start_ns);
                observer.telemetry.wal_flush_callbacks.add(1);
                observer.telemetry.wal_flush_ns.record(span.elapsed_ns());
                observer.metrics.wal_flush_ns.record(span.elapsed_ns());
                observer.trace.record_span(span);
            }
            callback.io_completed(result);
        };
        match &self.backend {
            Backend::Memory(log) => {
                let entries = entries.into_iter().map(|e| (e.index(), e));
                log.lock().entries.extend(entries);
                flushed(Ok(()));
            }
            Backend::Wal(log) => {
                let mut log = log.write().await;
                log.append(
                    entries
                        .into_iter()
                        .map(|e| (MsgPack(e.log_id()), MsgPack(e))),
                )?;
                log.flush(true, Some(Flushed(Box::new(flushed))))?;
            }
        }
        let telemetry = &self.observer.telemetry;
        telemetry.wal_append_ops.add(1);
        telemetry.wal_append_ns.record_since(start_ns);
        if let Some((first, last)) = bounds {
            let span = self.observer.span("wal_append", first, last, start_ns);
            self.observer.trace.record_span(span);
        }
        Ok(())
    }

    async fn truncate_after(&mut self, last: Option<LogId>) -> io::Result<()> {
        let from = last.map_or(0, |id| id.index + 1);
        match &self.backend {
            Backend::Memory(log) => drop(log.lock().entries.split_off(&from)),
            Backend::Wal(log) => {
                let mut log = log.write().await;
                if (log.log_state().last()).is_some_and(|id| id.0.index >= from) {
                    log.truncate(from)?;
                }
            }
        }
        Ok(())
    }

    async fn purge(&mut self, id: LogId) -> io::Result<()> {
        match &self.backend {
            Backend::Memory(log) => {
                let mut log = log.lock();
                log.purged = Some(id);
                log.entries = log.entries.split_off(&(id.index + 1));
            }
            Backend::Wal(log) => {
                let mut log = log.write().await;
                if (log.log_state().purged()).is_none_or(|purged| purged.0.index < id.index) {
                    log.purge(MsgPack(id))?;
                    log.flush(true, None)?;
                }
            }
        }
        Ok(())
    }
}
