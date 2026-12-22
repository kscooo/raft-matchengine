use std::time::Duration;

use openraft::async_runtime::WatchReceiver;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};

use super::{MatchRaft, MatchStateMachine, TypeConfig, WalLogStore};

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
    pub(super) fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.max_interval.is_zero()
                && self.min_interval <= self.max_interval
                && self.wal_bytes > 0
                && self.wal_bytes <= self.emergency_wal_bytes,
            "invalid snapshot schedule"
        );
        Ok(())
    }

    fn due(&self, elapsed: Duration, written: u64, since_request: Option<Duration>) -> bool {
        if written >= self.emergency_wal_bytes {
            return true;
        }
        let retry_delay = self.min_interval.min(Duration::from_secs(30));
        since_request.is_none_or(|age| age >= retry_delay)
            && (elapsed >= self.max_interval
                || (elapsed >= self.min_interval && written >= self.wal_bytes))
    }

    pub(super) fn spawn(
        self,
        raft: MatchRaft,
        wal: Option<WalLogStore<TypeConfig>>,
        sm: &MatchStateMachine,
    ) -> JoinHandle<()> {
        let (replayed, mut previous) = sm.snapshot_progress();
        tokio::spawn(async move {
            let metrics = raft.metrics();
            let poll =
                (self.max_interval / 10).clamp(Duration::from_millis(10), Duration::from_secs(1));
            let mut completed = Instant::now();
            let mut baseline = 0;
            let mut requested_at: Option<(Instant, u64)> = None;
            loop {
                sleep(poll).await;
                let (applied, snapshot) = {
                    let m = metrics.borrow_watched();
                    (m.last_applied, m.snapshot)
                };
                if snapshot < previous || (snapshot == previous && applied <= snapshot) {
                    continue;
                }
                let bytes = match &wal {
                    Some(wal) => wal.flush_metrics().await.write_bytes,
                    None => 0,
                };
                if snapshot != previous {
                    baseline = requested_at.take().map_or(bytes, |(_, start)| start);
                    completed = Instant::now();
                    previous = snapshot;
                }
                let uncovered = snapshot < replayed;
                if applied > snapshot
                    && (uncovered
                        || self.due(
                            completed.elapsed(),
                            bytes.saturating_sub(baseline),
                            requested_at.map(|(time, _)| time.elapsed()),
                        ))
                {
                    if raft.trigger().snapshot().await.is_err() {
                        return;
                    }
                    let start = requested_at.map_or(bytes, |(_, start)| start);
                    requested_at = Some((Instant::now(), start));
                }
            }
        })
    }
}
