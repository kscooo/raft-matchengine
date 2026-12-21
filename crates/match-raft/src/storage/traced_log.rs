use std::collections::{HashMap, VecDeque};
use std::fmt::Debug;
use std::io;
use std::ops::RangeBounds;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use match_telemetry::{Telemetry, WriteTrace, monotonic_ns};
use openraft::alias::{EntryOf, LogIdOf, VoteOf};
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, RaftLogStorage};
use openraft::{LogState, OptionalSend, RaftLogReader, RaftTypeConfig};
use parking_lot::Mutex;

use crate::storage::wal_log::FlushObserver;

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

    pub(crate) fn applied(&mut self, index: u64) -> Option<u64> {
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

#[derive(Clone, Default)]
pub struct AppendStartMap {
    inner: Arc<Mutex<HashMap<(u64, u64), u64>>>,
}

impl AppendStartMap {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&self, first: u64, last: u64, start_ns: u64) {
        self.inner.lock().insert((first, last), start_ns);
    }

    pub fn take(&self, first: u64, last: u64) -> Option<u64> {
        self.inner.lock().remove(&(first, last))
    }

    pub fn make_flush_observer(
        &self,
        node_id: u64,
        group_id: u32,
        telemetry: Arc<Telemetry>,
        trace: Arc<WriteTrace>,
    ) -> FlushObserver {
        let starts = self.clone();
        let group = telemetry.group(group_id);
        FlushObserver::new(move |first, last| {
            let end_ns = monotonic_ns();
            telemetry
                .wal_flush_callbacks
                .fetch_add(1, Ordering::Relaxed);
            if let Some(start_ns) = starts.take(first, last) {
                let dur = end_ns.saturating_sub(start_ns);
                telemetry.wal_flush_ns.record(dur);
                group.wal_flush_ns.record(dur);
                trace.record_span(match_telemetry::TraceRecord {
                    peer_id: None,
                    node_id,
                    group_id,
                    contract_id: None,
                    phase: "wal_flush",
                    first_index: first,
                    last_index: last,
                    trace_batch_id: 0,
                    start_ns,
                    end_ns,
                });
            }
        })
    }
}

#[derive(Clone)]
pub struct TracedLogStore<S> {
    inner: S,
    node_id: u64,
    group_id: u32,
    telemetry: Arc<Telemetry>,
    trace: Arc<WriteTrace>,
    append_starts: AppendStartMap,
    commits: Option<Arc<Mutex<CommitTimes>>>,
    sync_flush_in_append: bool,
}

impl<S> TracedLogStore<S> {
    pub fn new(
        inner: S,
        node_id: u64,
        group_id: u32,
        telemetry: Arc<Telemetry>,
        trace: Arc<WriteTrace>,
        append_starts: AppendStartMap,
        sync_flush_in_append: bool,
    ) -> Self {
        Self {
            inner,
            node_id,
            group_id,
            telemetry,
            trace,
            append_starts,
            commits: None,
            sync_flush_in_append,
        }
    }

    pub(crate) fn with_commits(mut self, commits: Option<Arc<Mutex<CommitTimes>>>) -> Self {
        self.commits = commits;
        self
    }

    pub fn inner(&self) -> &S {
        &self.inner
    }
}

impl<C, S> RaftLogReader<C> for TracedLogStore<S>
where
    C: RaftTypeConfig,
    S: RaftLogReader<C>,
{
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<EntryOf<C>>, io::Error> {
        self.inner.try_get_log_entries(range).await
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<C>>, io::Error> {
        self.inner.read_vote().await
    }
}

impl<C, S> RaftLogStorage<C> for TracedLogStore<S>
where
    C: RaftTypeConfig,
    S: RaftLogStorage<C>,
{
    type LogReader = S::LogReader;

    async fn get_log_state(&mut self) -> Result<LogState<C>, io::Error> {
        self.inner.get_log_state().await
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.inner.get_log_reader().await
    }

    async fn save_vote(&mut self, vote: &VoteOf<C>) -> Result<(), io::Error> {
        self.inner.save_vote(vote).await
    }

    async fn save_committed(&mut self, committed: Option<LogIdOf<C>>) -> Result<(), io::Error> {
        let mark = self
            .commits
            .as_ref()
            .zip(committed.as_ref())
            .map(|(times, id)| (times, id.index(), monotonic_ns()));
        self.inner.save_committed(committed).await?;
        if let Some((times, through, start_ns)) = mark {
            times.lock().push(through, start_ns);
        }
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogIdOf<C>>, io::Error> {
        self.inner.read_committed().await
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<C>> + OptionalSend,
    {
        let start_ns = monotonic_ns();
        let collected: Vec<EntryOf<C>> = entries.into_iter().collect();
        let bounds = collected
            .first()
            .zip(collected.last())
            .map(|(f, l)| (f.index(), l.index()));

        if let Some((first, last)) = bounds
            && !self.sync_flush_in_append
        {
            self.append_starts.insert(first, last, start_ns);
        }

        let res = self.inner.append(collected, callback).await;
        let end_ns = monotonic_ns();
        let dur = end_ns.saturating_sub(start_ns);
        self.telemetry
            .wal_append_ops
            .fetch_add(1, Ordering::Relaxed);
        self.telemetry.wal_append_ns.record(dur);
        if let Some((first, last)) = bounds {
            self.trace.record_span(match_telemetry::TraceRecord {
                peer_id: None,
                node_id: self.node_id,
                group_id: self.group_id,
                contract_id: None,
                phase: "wal_append",
                first_index: first,
                last_index: last,
                trace_batch_id: 0,
                start_ns,
                end_ns,
            });
            if self.sync_flush_in_append {
                self.telemetry
                    .wal_flush_callbacks
                    .fetch_add(1, Ordering::Relaxed);
                self.telemetry.wal_flush_ns.record(dur);
            }
        }
        res
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogIdOf<C>>) -> Result<(), io::Error> {
        self.inner.truncate_after(last_log_id).await
    }

    async fn purge(&mut self, log_id: LogIdOf<C>) -> Result<(), io::Error> {
        self.inner.purge(log_id).await
    }
}
