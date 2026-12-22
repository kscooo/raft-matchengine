use std::time::Duration;

use openraft::async_runtime::WatchReceiver;
use tokio::time::{Instant, sleep};

use super::MatchRaft;
use crate::config::LogId;
use crate::storage::log::LogStore;

const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy)]
pub struct SnapshotSchedule {
    pub min_interval: Duration,
    pub max_interval: Duration,
    pub wal_bytes: u64,
    pub emergency_wal_bytes: u64,
}

impl Default for SnapshotSchedule {
    fn default() -> Self {
        Self {
            min_interval: Duration::from_secs(30),
            max_interval: Duration::from_secs(300),
            wal_bytes: 32 << 20,
            emergency_wal_bytes: 128 << 20,
        }
    }
}

impl SnapshotSchedule {
    pub(super) fn valid(&self) -> bool {
        !self.max_interval.is_zero()
            && self.min_interval <= self.max_interval
            && self.wal_bytes > 0
            && self.wal_bytes <= self.emergency_wal_bytes
    }

    fn due(&self, elapsed: Duration, written: u64, since_request: Option<Duration>) -> bool {
        let retry_delay = self.min_interval.min(MAX_RETRY_DELAY);
        written >= self.emergency_wal_bytes
            || since_request.is_none_or(|age| age >= retry_delay)
                && (elapsed >= self.max_interval
                    || elapsed >= self.min_interval && written >= self.wal_bytes)
    }

    pub(super) async fn run(
        self,
        raft: MatchRaft,
        log: LogStore,
        (replayed, mut previous): (Option<LogId>, Option<LogId>),
    ) {
        let metrics = raft.metrics();
        let poll = self.max_interval / 10;
        let poll = poll.clamp(Duration::from_millis(10), Duration::from_secs(1));
        let mut completed = Instant::now();
        let mut baseline = 0;
        let mut requested: Option<(Instant, u64)> = None;
        loop {
            sleep(poll).await;
            let (applied, snapshot) = {
                let m = metrics.borrow_watched();
                (m.last_applied, m.snapshot)
            };
            if snapshot < previous || snapshot == previous && applied <= snapshot {
                continue;
            }
            let bytes = log.flush_metrics().await.map_or(0, |m| m.write_bytes);
            if snapshot != previous {
                baseline = requested.take().map_or(bytes, |(_, start)| start);
                completed = Instant::now();
                previous = snapshot;
            }
            let written = bytes.saturating_sub(baseline);
            let since_request = requested.map(|(time, _)| time.elapsed());
            if applied > snapshot
                && (snapshot < replayed || self.due(completed.elapsed(), written, since_request))
            {
                if raft.trigger().snapshot().await.is_err() {
                    return;
                }
                let start = requested.map_or(bytes, |(_, start)| start);
                requested = Some((Instant::now(), start));
            }
        }
    }
}
