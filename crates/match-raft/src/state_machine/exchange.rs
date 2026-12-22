use std::io;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, ensure};

use openraft::async_runtime::WatchReceiver;
use tokio::task::JoinHandle;
use tokio::time::sleep;

use super::{MatchStateMachine, NodeRole};
use crate::config::{LogId, MatchRaft};
use crate::storage::S3Snapshots;
use crate::storage::snapshot::{Publication, StoredSnapshot};

const POLL: Duration = Duration::from_millis(100);

impl MatchStateMachine {
    pub(super) async fn recover_from_s3(
        &self,
        remote: &S3Snapshots,
        purged: LogId,
        committed: u64,
    ) -> anyhow::Result<Arc<StoredSnapshot>> {
        let (_, p) = remote
            .latest(
                self.group_id,
                purged.index..=committed,
                None,
                None,
                self.snapshot_dir(),
            )
            .await?
            .context("S3 snapshot does not cover the locally committed WAL prefix")?;
        let snapshot = p.snapshot;
        let id = snapshot
            .meta
            .last_log_id
            .context("missing snapshot log id")?;
        let matches = if id.index == purged.index {
            id == purged
        } else {
            self.recovery_log
                .as_ref()
                .context("missing recovery log")?
                .contains(id)
                .await?
        };
        ensure!(matches, "S3 snapshot conflicts with local WAL");
        let sm = self.clone();
        let source = snapshot.clone();
        let watermark = tokio::task::spawn_blocking(move || {
            sm.decode_snapshot(&source.meta, &source.data)
                .map(|s| s.confirmed_watermark)
        })
        .await??;
        ensure!(
            watermark == p.confirmed_watermark,
            "wrong S3 snapshot watermark"
        );
        Ok(snapshot)
    }

    pub(super) fn announce(&self, snapshot: Arc<StoredSnapshot>, confirmed_watermark: u64) {
        if !snapshot
            .meta
            .last_membership
            .membership()
            .non_write_voter_ids()
            .any(|id| id == self.node_id)
        {
            return;
        }
        self.publications.send_if_modified(|latest| {
            if latest
                .as_ref()
                .is_some_and(|p| p.snapshot.index() >= snapshot.index())
            {
                return false;
            }
            *latest = Some(Publication {
                source: self.node_id,
                confirmed_watermark,
                snapshot,
            });
            true
        });
    }

    pub(crate) fn start_exchange(
        &self,
        raft: MatchRaft,
        s3: Option<S3Snapshots>,
    ) -> Option<JoinHandle<()>> {
        let sm = self.clone();
        let mut feed = sm.publications.subscribe();
        if sm.role == NodeRole::SnapshotLearner {
            let remote = s3?;
            feed.mark_changed();
            let group_id = sm.group_id;
            let dir = sm.snapshot_dir();
            return Some(tokio::spawn(async move {
                while feed.changed().await.is_ok() {
                    loop {
                        let latest = feed.borrow_and_update().clone();
                        let Some(p) = latest else { break };
                        match remote.publish(group_id, &p, dir.clone()).await {
                            Ok(()) => break,
                            Err(e) => {
                                tracing::warn!(group_id, %e, "snapshot publication failed")
                            }
                        }
                        sleep(Duration::from_secs(1)).await;
                    }
                }
            }));
        }
        Some(tokio::spawn(async move {
            let metrics = raft.metrics();
            let mut rejected: Option<String> = None;
            loop {
                let current = sm
                    .inner
                    .lock()
                    .current_snapshot
                    .as_ref()
                    .map_or(0, |s| s.index());
                let observed = metrics.borrow_watched().snapshot.map_or(0, |id| id.index);
                if current > observed {
                    if raft.trigger().snapshot().await.is_err() {
                        break;
                    }
                    sleep(POLL).await;
                    continue;
                }

                let candidate = if let Some(remote) = &s3 {
                    sleep(remote.poll_interval).await;
                    let (applied, learners) = {
                        let inner = sm.inner.lock();
                        let applied = inner.last_applied_log.map_or(0, |id| id.index);
                        let learners: Vec<_> = inner
                            .last_membership
                            .membership()
                            .non_write_voter_ids()
                            .collect();
                        (applied, learners)
                    };
                    if applied <= current || learners.is_empty() {
                        continue;
                    }
                    match remote
                        .latest(
                            sm.group_id,
                            current + 1..=applied,
                            Some(&learners),
                            rejected.as_deref(),
                            sm.snapshot_dir(),
                        )
                        .await
                    {
                        Ok(v) => v.map(|(key, p)| (Some(key), p)),
                        Err(e) => {
                            tracing::warn!(group_id = sm.group_id, %e, "cannot read learner snapshot");
                            sleep(Duration::from_secs(1)).await;
                            continue;
                        }
                    }
                } else {
                    let latest = feed.borrow_and_update().clone();
                    if latest
                        .as_ref()
                        .is_none_or(|p| p.snapshot.index() <= current)
                    {
                        if feed.changed().await.is_err() {
                            break;
                        }
                        continue;
                    }
                    latest.map(|p| (None, p))
                };
                if let Some((key, p)) = candidate {
                    match sm.adopt(&p).await {
                        Ok(true) => (),
                        Ok(false) => {
                            rejected = key;
                            sleep(POLL).await;
                        }
                        Err(e) => {
                            if e.kind() == io::ErrorKind::InvalidData {
                                rejected = key;
                            }
                            tracing::warn!(group_id = sm.group_id, %e, "snapshot admission failed");
                            sleep(Duration::from_secs(1)).await;
                        }
                    }
                }
            }
        }))
    }

    async fn adopt(&self, p: &Publication) -> io::Result<bool> {
        let _publish = self.snapshot_lock.lock().await;
        let candidate = &p.snapshot;
        let Some(id) = candidate.meta.last_log_id else {
            return Ok(false);
        };
        {
            let inner = self.inner.lock();
            if inner
                .current_snapshot
                .as_ref()
                .is_some_and(|s| s.index() >= id.index)
                || inner
                    .last_applied_log
                    .is_none_or(|last| last.index < id.index)
                || inner.last_membership != candidate.meta.last_membership
                || p.confirmed_watermark > inner.confirmed_watermark
                || !inner
                    .last_membership
                    .membership()
                    .non_write_voter_ids()
                    .any(|n| n == p.source)
            {
                return Ok(false);
            }
        }
        self.check_header(&candidate.data)?;
        let Some(log) = &self.recovery_log else {
            return Ok(false);
        };
        if !log.contains(id).await? {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot log identity mismatch",
            ));
        }
        let stored = self.persist_snapshot(candidate.clone()).await?;
        self.inner.lock().current_snapshot = Some(stored);
        Ok(true)
    }
}
