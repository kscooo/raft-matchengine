//! Append-only segmented WAL `RaftLogStorage` powered by `raft-log` (0.4.8).
//!
//! Adapted from OpenRaft's official `log-wal` adapter pattern:
//! - Sequential chunk files with prefix purge unlinking whole chunks (no LSM compaction).
//! - Background flush worker with configurable `flush_batch_wait` group commit.
//! - Non-blocking `IOFlushed` completion callback and `FlushObserver` telemetry hook.

use std::any::type_name;
use std::cmp::Ordering;
use std::fmt::{self, Debug};
use std::fs;
use std::io;
use std::marker::PhantomData;
use std::ops::{Bound, RangeBounds};
use std::sync::Arc;
use std::time::Duration;

use openraft::alias::{EntryOf, LogIdOf, VoteOf};
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, RaftLogStorage};
use openraft::vote::RaftVote;
use openraft::{LogIdOptionExt, LogState, OptionalSend, RaftLogReader, RaftTypeConfig};
use raft_log::api::raft_log_writer::RaftLogWriter;
use raft_log::codeq::{Decode, Encode, OffsetWriter};
use raft_log::{Config, FlushMetrics, RaftLog};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::{RwLock, oneshot};

/// Hook invoked on the WAL flush worker thread right when an append finishes flushing.
#[derive(Clone)]
pub struct FlushObserver {
    observe: Arc<dyn Fn(u64, u64) + Send + Sync>,
}

impl FlushObserver {
    pub fn new<F>(observe: F) -> Self
    where
        F: Fn(u64, u64) + Send + Sync + 'static,
    {
        Self {
            observe: Arc::new(observe),
        }
    }

    #[inline]
    pub fn observe(&self, first: u64, last: u64) {
        (self.observe)(first, last);
    }
}

impl Debug for FlushObserver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FlushObserver")
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct MsgPack<T>(pub T);

impl<T: Serialize> MsgPack<T> {
    fn encoded_len(&self) -> u64 {
        encode_msgpack(&self.0, io::sink()).unwrap_or(0) as u64
    }
}

impl<T: Serialize> Encode for MsgPack<T> {
    fn encode<W: io::Write>(&self, w: W) -> Result<usize, io::Error> {
        encode_msgpack(&self.0, w)
    }
}

impl<T: DeserializeOwned> Decode for MsgPack<T> {
    fn decode<R: io::Read>(r: R) -> Result<Self, io::Error> {
        Ok(Self(decode_msgpack(r)?))
    }
}

#[derive(Debug, Clone)]
pub struct MsgPackVote<C: RaftTypeConfig>(pub VoteOf<C>);

impl<C: RaftTypeConfig> PartialEq for MsgPackVote<C> {
    fn eq(&self, other: &Self) -> bool {
        RaftVote::partial_cmp(&self.0, &other.0) == Some(Ordering::Equal)
    }
}

impl<C: RaftTypeConfig> Eq for MsgPackVote<C> {}

impl<C: RaftTypeConfig> PartialOrd for MsgPackVote<C> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        RaftVote::partial_cmp(&self.0, &other.0)
    }
}

impl<C: RaftTypeConfig> Encode for MsgPackVote<C> {
    fn encode<W: io::Write>(&self, w: W) -> Result<usize, io::Error> {
        encode_msgpack(&self.0, w)
    }
}

impl<C: RaftTypeConfig> Decode for MsgPackVote<C> {
    fn decode<R: io::Read>(r: R) -> Result<Self, io::Error> {
        Ok(Self(decode_msgpack(r)?))
    }
}

fn encode_msgpack<T: Serialize, W: io::Write>(value: &T, mut w: W) -> Result<usize, io::Error> {
    let mut offset_writer = OffsetWriter::new(&mut w);
    // Compact positional MessagePack (no field-name strings) for smaller WAL frames and faster encode.
    rmp_serde::encode::write(&mut offset_writer, value).map_err(|e| {
        let (kind, reason) = match e {
            rmp_serde::encode::Error::InvalidValueWrite(write_err) => {
                let io_err = io::Error::from(write_err);
                (io_err.kind(), format!("invalid value write: {io_err}"))
            }
            other => (io::ErrorKind::InvalidData, other.to_string()),
        };
        io::Error::new(kind, format!("{reason}; encode {}", type_name::<T>()))
    })?;
    Ok(offset_writer.offset())
}

fn decode_msgpack<T: DeserializeOwned, R: io::Read>(r: R) -> Result<T, io::Error> {
    rmp_serde::decode::from_read(r).map_err(|e| {
        let kind = match &e {
            rmp_serde::decode::Error::InvalidMarkerRead(io_err) => io_err.kind(),
            rmp_serde::decode::Error::InvalidDataRead(io_err) => io_err.kind(),
            _ => io::ErrorKind::InvalidData,
        };
        io::Error::new(kind, format!("{e}; decode {}", type_name::<T>()))
    })
}

pub enum WalCallback<C: RaftTypeConfig> {
    IOFlushed(IOFlushed<C>),
    Oneshot(oneshot::Sender<Result<(), io::Error>>),
    Observed {
        callback: IOFlushed<C>,
        first: u64,
        last: u64,
        observer: FlushObserver,
    },
}

impl<C: RaftTypeConfig> raft_log::Callback for WalCallback<C> {
    fn send(self, res: Result<(), io::Error>) {
        match self {
            Self::IOFlushed(cb) => cb.io_completed(res),
            Self::Observed {
                callback,
                first,
                last,
                observer,
            } => {
                observer.observe(first, last);
                callback.io_completed(res);
            }
            Self::Oneshot(tx) => {
                let _ = tx.send(res);
            }
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct WalTypes<C>(PhantomData<C>);

impl<C> raft_log::Types for WalTypes<C>
where
    C: RaftTypeConfig,
    EntryOf<C>: Clone,
{
    type LogId = MsgPack<LogIdOf<C>>;
    type LogPayload = MsgPack<EntryOf<C>>;
    type Vote = MsgPackVote<C>;
    type Callback = WalCallback<C>;
    type UserData = MsgPack<()>;

    fn log_index(log_id: &Self::LogId) -> u64 {
        log_id.0.index
    }

    fn payload_size(payload: &Self::LogPayload) -> u64 {
        payload.encoded_len()
    }
}

#[derive(Debug, Clone)]
pub struct WalLogStore<C>
where
    C: RaftTypeConfig,
    EntryOf<C>: Clone,
{
    inner: Arc<RwLock<RaftLog<WalTypes<C>>>>,
    flush_observer: Option<FlushObserver>,
}

impl<C> WalLogStore<C>
where
    C: RaftTypeConfig,
    EntryOf<C>: Clone,
{
    pub fn open(dir: impl ToString, flush_batch_wait: Duration) -> Result<Self, io::Error> {
        let mut config = Config::new(dir);
        config.wal.flush_batch_wait = Some(flush_batch_wait);
        Self::open_with_config(config)
    }

    pub fn open_with_config(config: Config) -> Result<Self, io::Error> {
        fs::create_dir_all(&config.wal.dir)?;
        let raft_log = RaftLog::open(Arc::new(config))?;
        Ok(Self {
            inner: Arc::new(RwLock::new(raft_log)),
            flush_observer: None,
        })
    }

    pub fn with_flush_observer(mut self, observer: FlushObserver) -> Self {
        self.flush_observer = Some(observer);
        self
    }

    pub async fn flush_metrics(&self) -> FlushMetrics {
        self.inner.read().await.stat().flush_metrics
    }
}

impl<C> RaftLogReader<C> for WalLogStore<C>
where
    C: RaftTypeConfig,
    EntryOf<C>: Clone,
{
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<EntryOf<C>>, io::Error> {
        let log = self.inner.read().await;
        let last_index = log.log_state().last().map(|id| id.0.index);
        let Some((start, end)) = range_boundary(range, last_index)? else {
            return Ok(vec![]);
        };
        log.read(start, end)
            .map(|res| res.map(|(_id, payload)| payload.0))
            .collect()
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<C>>, io::Error> {
        let log = self.inner.read().await;
        Ok(log.log_state().vote().map(|v| v.0.clone()))
    }
}

impl<C> RaftLogStorage<C> for WalLogStore<C>
where
    C: RaftTypeConfig,
    EntryOf<C>: Clone,
{
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<C>, io::Error> {
        let log = self.inner.read().await;
        let state = log.log_state();
        Ok(LogState {
            last_purged_log_id: state.purged().map(|id| id.0.clone()),
            last_log_id: state.last().map(|id| id.0.clone()),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<C>) -> Result<(), io::Error> {
        let (tx, rx) = oneshot::channel();
        {
            let mut log = self.inner.write().await;
            log.save_vote(MsgPackVote(vote.clone()))?;
            log.flush(true, Some(WalCallback::Oneshot(tx)))?;
        }
        rx.await.map_err(io::Error::other)??;
        Ok(())
    }

    async fn save_committed(&mut self, committed: Option<LogIdOf<C>>) -> Result<(), io::Error> {
        let Some(committed) = committed else {
            return Ok(());
        };
        let mut log = self.inner.write().await;
        log.commit(MsgPack(committed))?;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogIdOf<C>>, io::Error> {
        let log = self.inner.read().await;
        Ok(log.log_state().committed().map(|id| id.0.clone()))
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<C>> + OptionalSend,
    {
        let mut indexes: Option<(u64, u64)> = None;
        let mapped = entries.into_iter().map(|entry| {
            let log_id = entry.log_id();
            let idx = log_id.index;
            indexes = Some((indexes.map_or(idx, |(f, _)| f), idx));
            (MsgPack(log_id), MsgPack(entry))
        });

        let mut log = self.inner.write().await;
        log.append(mapped)?;
        let cb = match (&self.flush_observer, indexes) {
            (Some(observer), Some((first, last))) => WalCallback::Observed {
                callback,
                first,
                last,
                observer: observer.clone(),
            },
            _ => WalCallback::IOFlushed(callback),
        };
        log.flush(true, Some(cb))?;
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogIdOf<C>>) -> Result<(), io::Error> {
        let mut log = self.inner.write().await;
        let curr_last = log.log_state().last().map(|id| id.0.index);
        let truncate_at = match (last_log_id.index(), curr_last) {
            (_, None) => None,
            (None, Some(_)) => Some(0),
            (Some(keep), Some(last)) if keep < last => Some(keep + 1),
            (Some(_), Some(_)) => None,
        };
        if let Some(at) = truncate_at {
            log.truncate(at)?;
        }
        Ok(())
    }

    async fn purge(&mut self, log_id: LogIdOf<C>) -> Result<(), io::Error> {
        let mut log = self.inner.write().await;
        let curr_purged = log.log_state().purged().map(|id| id.0.clone());
        if let Some(purged) = curr_purged.index()
            && log_id.index <= purged
        {
            return Ok(());
        }
        if log_id.index == u64::MAX {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "raft_log cannot purge index u64::MAX",
            ));
        }
        log.purge(MsgPack(log_id))?;
        log.flush(true, None)?;
        Ok(())
    }
}

fn range_boundary<RB: RangeBounds<u64>>(
    range: RB,
    last_index: Option<u64>,
) -> Result<Option<(u64, u64)>, io::Error> {
    let start = match range.start_bound() {
        Bound::Included(&n) => Some(n),
        Bound::Excluded(&n) => n.checked_add(1),
        Bound::Unbounded => Some(0),
    };
    let last = match range.end_bound() {
        Bound::Included(&n) => Some(n),
        Bound::Excluded(&n) => n.checked_sub(1),
        Bound::Unbounded => Some(u64::MAX),
    };
    let (Some(start), Some(last), Some(last_index)) = (start, last, last_index) else {
        return Ok(None);
    };
    let last = last.min(last_index);
    if start > last {
        return Ok(None);
    }
    let end = last
        .checked_add(1)
        .ok_or_else(|| io::Error::new(io::ErrorKind::Unsupported, "index u64::MAX"))?;
    Ok(Some((start, end)))
}
