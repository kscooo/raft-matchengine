use std::collections::VecDeque;
use std::fmt::Debug;
use std::fs;
use std::io;
use std::ops::{Bound, RangeBounds};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use match_core::RaftPayload;
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, RaftLogStorage};
use openraft::{EntryPayload, LogState, OptionalSend, RaftLogReader};
use parking_lot::Mutex;
use raft_log::api::raft_log_writer::RaftLogWriter;
use raft_log::codeq::{Decode, Encode, OffsetWriter};
use raft_log::{Config, FlushMetrics, RaftLog};
use rmp_serde::decode::Error as DecodeError;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::{RwLock, oneshot, watch};

use crate::config::{Entry, LogId, TypeConfig, Vote, cluster_id};
use crate::invalid;
use crate::metrics::{GroupMetrics, monotonic_ns};
use crate::storage::snapshot::persist;

const MAX_SENT_COMMANDS: usize = 1 << 16;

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
    type UserData = MsgPack<String>;

    fn log_index(log_id: &Self::LogId) -> u64 {
        log_id.0.index
    }

    fn payload_size(payload: &Self::LogPayload) -> u64 {
        payload.encode(io::sink()).unwrap_or(0) as u64
    }
}

pub(crate) type CommitTimes = Arc<Mutex<VecDeque<(u64, u64)>>>;

#[derive(Clone)]
pub(crate) struct LogStore {
    log: Arc<RwLock<RaftLog<WalTypes>>>,
    metrics: Arc<GroupMetrics>,
    pub commits: CommitTimes,
    lifetime: watch::Sender<()>,
}

impl LogStore {
    pub fn open(
        dir: &Path,
        identity: &impl Serialize,
        flush_batch_wait: Duration,
        metrics: Arc<GroupMetrics>,
    ) -> io::Result<Self> {
        let identity = bincode::serialize(identity).map_err(io::Error::other)?;
        check_identity(dir, &identity)?;
        let mut config = Config::new(dir.join("wal").to_string_lossy());
        config.wal.flush_batch_wait = Some(flush_batch_wait);
        Ok(Self {
            log: Arc::new(RwLock::new(RaftLog::open(Arc::new(config))?)),
            metrics,
            commits: Default::default(),
            lifetime: watch::channel(()).0,
        })
    }

    pub async fn flush_metrics(&self) -> FlushMetrics {
        self.log.read().await.stat().flush_metrics
    }

    async fn read(&self, start: u64, end: u64, max_commands: usize) -> io::Result<Vec<Entry>> {
        let log = self.log.read().await;
        let end = end.min(log.log_state().last().map_or(0, |id| id.0.index + 1));
        let (mut entries, mut commands) = (Vec::new(), 0);
        if start >= end {
            return Ok(entries);
        }
        for entry in log.read(start, end) {
            let entry = entry?.1.0;
            if let EntryPayload::Normal(RaftPayload::Batch { commands: sent, .. }) = &entry.payload
            {
                commands += sent.len();
            }
            entries.push(entry);
            if commands >= max_commands {
                break;
            }
        }
        Ok(entries)
    }

    pub async fn contains(&self, id: LogId) -> io::Result<bool> {
        let entries = self.read(id.index, id.index + 1, usize::MAX).await?;
        let entry = entries.first();
        let entry = entry.ok_or_else(|| invalid("incomplete recovery log"))?;
        Ok(entry.log_id() == id)
    }

    pub async fn cluster(&self) -> Option<String> {
        let log = self.log.read().await;
        log.log_state().user_data.as_ref().map(|id| id.0.clone())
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
    persist(&marker, identity)
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<Entry>> {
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
        self.read(start, end, usize::MAX).await
    }

    async fn limited_get_log_entries(&mut self, start: u64, end: u64) -> io::Result<Vec<Entry>> {
        self.read(start, end, MAX_SENT_COMMANDS).await
    }

    async fn read_vote(&mut self) -> io::Result<Option<Vote>> {
        Ok(self.log.read().await.log_state().vote().map(|v| v.0))
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<TypeConfig>> {
        let log = self.log.read().await;
        let purged = log.log_state().purged().map(|id| id.0);
        Ok(LogState {
            last_purged_log_id: purged,
            last_log_id: log.log_state().last().map(|id| id.0).or(purged),
        })
    }

    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> io::Result<()> {
        let (tx, rx) = oneshot::channel();
        {
            let mut log = self.log.write().await;
            log.save_vote(MsgPack(*vote))?;
            let done = Flushed(Box::new(|result| drop(tx.send(result))));
            log.flush(true, Some(done))?;
        }
        rx.await.map_err(io::Error::other)?
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> io::Result<()> {
        if let Some(id) = committed {
            let start_ns = monotonic_ns();
            self.log.write().await.commit(MsgPack(id))?;
            self.commits.lock().push_back((id.index, start_ns));
        }
        Ok(())
    }

    async fn read_committed(&mut self) -> io::Result<Option<LogId>> {
        Ok(self.log.read().await.log_state().committed().map(|id| id.0))
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> io::Result<()>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
    {
        let start_ns = monotonic_ns();
        let metrics = self.metrics.clone();
        let flushed = move |result| {
            metrics.wal_flush_ns.record_since(start_ns);
            callback.io_completed(result);
        };
        let mut log = self.log.write().await;
        let mut cluster = None;
        let entries = entries.into_iter().inspect(|e| {
            if let EntryPayload::Membership(members) = &e.payload {
                cluster = cluster_id(members);
            }
        });
        log.append(entries.map(|e| (MsgPack(e.log_id()), MsgPack(e))))?;
        if let Some(id) = cluster {
            log.save_user_data(Some(MsgPack(id)))?;
        }
        log.flush(true, Some(Flushed(Box::new(flushed))))?;
        self.metrics.wal_append_ns.record_since(start_ns);
        Ok(())
    }

    async fn truncate_after(&mut self, last: Option<LogId>) -> io::Result<()> {
        let from = last.map_or(0, |id| id.index + 1);
        let mut log = self.log.write().await;
        if (log.log_state().last()).is_some_and(|id| id.0.index >= from) {
            log.truncate(from)?;
        }
        Ok(())
    }

    async fn purge(&mut self, id: LogId) -> io::Result<()> {
        let mut log = self.log.write().await;
        if (log.log_state().purged()).is_none_or(|purged| purged.0.index < id.index) {
            log.purge(MsgPack(id))?;
            log.flush(true, None)?;
        }
        Ok(())
    }
}
