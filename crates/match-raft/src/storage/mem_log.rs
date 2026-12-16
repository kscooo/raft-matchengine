//! In-memory `RaftLogStorage` baseline for isolating consensus/matching throughput from disk I/O.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::io;
use std::ops::RangeBounds;
use std::sync::Arc;

use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, RaftLogStorage};
use openraft::{LogState, OptionalSend, RaftLogReader, RaftTypeConfig};
use openraft::alias::{EntryOf, LogIdOf, VoteOf};
use parking_lot::RwLock;

#[derive(Debug, Clone)]
pub struct MemLogStore<C: RaftTypeConfig> {
    inner: Arc<RwLock<MemLogInner<C>>>,
}

#[derive(Debug)]
struct MemLogInner<C: RaftTypeConfig> {
    last_purged_log_id: Option<LogIdOf<C>>,
    log: BTreeMap<u64, EntryOf<C>>,
    committed: Option<LogIdOf<C>>,
    vote: Option<VoteOf<C>>,
}

impl<C: RaftTypeConfig> Default for MemLogStore<C> {
    fn default() -> Self {
        Self {
            inner: Arc::new(RwLock::new(MemLogInner {
                last_purged_log_id: None,
                log: BTreeMap::new(),
                committed: None,
                vote: None,
            })),
        }
    }
}

impl<C> RaftLogReader<C> for MemLogStore<C>
where
    C: RaftTypeConfig,
    EntryOf<C>: Clone,
{
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<EntryOf<C>>, io::Error> {
        let guard = self.inner.read();
        Ok(guard.log.range(range).map(|(_, v)| v.clone()).collect())
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<C>>, io::Error> {
        Ok(self.inner.read().vote.clone())
    }
}

impl<C> RaftLogStorage<C> for MemLogStore<C>
where
    C: RaftTypeConfig,
    EntryOf<C>: Clone,
{
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<C>, io::Error> {
        let guard = self.inner.read();
        let last = guard
            .log
            .iter()
            .next_back()
            .map(|(_, e)| e.log_id())
            .or_else(|| guard.last_purged_log_id.clone());
        Ok(LogState {
            last_purged_log_id: guard.last_purged_log_id.clone(),
            last_log_id: last,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<C>) -> Result<(), io::Error> {
        self.inner.write().vote = Some(vote.clone());
        Ok(())
    }

    async fn save_committed(&mut self, committed: Option<LogIdOf<C>>) -> Result<(), io::Error> {
        self.inner.write().committed = committed;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogIdOf<C>>, io::Error> {
        Ok(self.inner.read().committed.clone())
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<C>> + OptionalSend,
    {
        {
            let mut guard = self.inner.write();
            for entry in entries {
                guard.log.insert(entry.index(), entry);
            }
        }
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogIdOf<C>>) -> Result<(), io::Error> {
        let mut guard = self.inner.write();
        let Some(last) = last_log_id else {
            guard.log.clear();
            return Ok(());
        };
        if let Some(start) = last.index().checked_add(1) {
            guard.log.split_off(&start);
        }
        Ok(())
    }

    async fn purge(&mut self, log_id: LogIdOf<C>) -> Result<(), io::Error> {
        let mut guard = self.inner.write();
        guard.last_purged_log_id = Some(log_id.clone());
        if let Some(keep_from) = log_id.index().checked_add(1) {
            let kept = guard.log.split_off(&keep_from);
            guard.log = kept;
        } else {
            guard.log.clear();
        }
        Ok(())
    }
}
