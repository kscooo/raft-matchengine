//! Zero-intrusion telemetry decorator wrapping any `RaftLogStorage` (`WalLogStore` or `MemLogStore`).

use std::collections::HashMap;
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

/// Shared map recording append-start timestamps by `(first_idx, last_idx)` so a
/// `FlushObserver` callback running on the background WAL thread can measure `wal_flush_ns`.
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

    /// Build a `FlushObserver` wired into `Telemetry` and `WriteTrace`.
    pub fn make_flush_observer(
        &self,
        node_id: u64,
        market_id: u32,
        telemetry: Arc<Telemetry>,
        trace: Arc<WriteTrace>,
    ) -> FlushObserver {
        let starts = self.clone();
        FlushObserver::new(move |first, last| {
            let end_ns = monotonic_ns();
            telemetry.wal_flush_callbacks.fetch_add(1, Ordering::Relaxed);
            if let Some(start_ns) = starts.take(first, last) {
                let dur = end_ns.saturating_sub(start_ns);
                telemetry.wal_flush_ns.record(dur);
                trace.record_span(node_id, market_id, "wal_flush", first, last, 0, start_ns, end_ns);
            }
        })
    }
}

/// Telemetry-instrumented wrapper around any `RaftLogStorage`.
#[derive(Clone)]
pub struct TracedLogStore<S> {
    inner: S,
    node_id: u64,
    market_id: u32,
    telemetry: Arc<Telemetry>,
    trace: Arc<WriteTrace>,
    append_starts: AppendStartMap,
    sync_flush_in_append: bool,
}

impl<S> TracedLogStore<S> {
    pub fn new(
        inner: S,
        node_id: u64,
        market_id: u32,
        telemetry: Arc<Telemetry>,
        trace: Arc<WriteTrace>,
        append_starts: AppendStartMap,
        sync_flush_in_append: bool,
    ) -> Self {
        Self {
            inner,
            node_id,
            market_id,
            telemetry,
            trace,
            append_starts,
            sync_flush_in_append,
        }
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
        self.inner.save_committed(committed).await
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
        self.telemetry.wal_append_ops.fetch_add(1, Ordering::Relaxed);
        self.telemetry.wal_append_ns.record(dur);
        if let Some((first, last)) = bounds {
            self.trace.record_span(
                self.node_id,
                self.market_id,
                "wal_append",
                first,
                last,
                0,
                start_ns,
                end_ns,
            );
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
