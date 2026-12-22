use std::io;
use std::time::Duration;

use anyhow::{Context, ensure};
use openraft::async_runtime::WatchReceiver;
use tokio::sync::watch;
use tokio::task::{JoinHandle, spawn_blocking};
use tokio::time::sleep;

use super::{MatchStateMachine, NodeRole};
use crate::config::{LogId, MatchRaft, Snapshot, learners};
use crate::invalid;
use crate::storage::S3Snapshots;
use crate::storage::snapshot::{Publication, index_of};

const POLL: Duration = Duration::from_millis(100);
const RETRY: Duration = Duration::from_secs(1);

type Feed = watch::Receiver<Option<Publication>>;

impl MatchStateMachine {
    pub(super) async fn recover_from_s3(
        &self,
        remote: &S3Snapshots,
        purged: LogId,
        committed: u64,
    ) -> anyhow::Result<Snapshot> {
        let range = purged.index..=committed;
        let found = remote
            .latest(self.group_id(), range, None, None, self.snapshot_dir())
            .await?;
        let (_, publication) =
            found.context("S3 snapshot does not cover the locally committed WAL prefix")?;
        let snapshot = publication.snapshot;
        let id = snapshot
            .meta
            .last_log_id
            .context("missing snapshot log id")?;
        let matches = if id.index == purged.index {
            id == purged
        } else {
            let log = self.recovery_log.as_ref().context("missing recovery log")?;
            log.contains(id).await?
        };
        ensure!(matches, "S3 snapshot conflicts with local WAL");
        let (sm, source) = (self.clone(), snapshot.clone());
        let decoded = spawn_blocking(move || sm.decode_snapshot(&source)).await??;
        ensure!(
            decoded.confirmed_watermark == publication.confirmed_watermark,
            "wrong S3 snapshot watermark"
        );
        Ok(snapshot)
    }

    pub(super) fn announce(&self, snapshot: Snapshot, confirmed_watermark: u64) {
        let source = self.observer.node_id;
        if !learners(&snapshot.meta.last_membership).any(|id| id == source) {
            return;
        }
        self.publications.send_if_modified(|latest| {
            let newer =
                (latest.as_ref()).is_none_or(|p| index_of(&p.snapshot) < index_of(&snapshot));
            if newer {
                *latest = Some(Publication {
                    source,
                    confirmed_watermark,
                    snapshot,
                });
            }
            newer
        });
    }

    pub(crate) fn start_exchange(
        &self,
        raft: MatchRaft,
        s3: Option<S3Snapshots>,
    ) -> Option<JoinHandle<()>> {
        let sm = self.clone();
        let feed = sm.publications.subscribe();
        if sm.role == NodeRole::SnapshotLearner {
            return Some(tokio::spawn(sm.upload_snapshots(feed, s3?)));
        }
        Some(tokio::spawn(sm.adopt_snapshots(raft, feed, s3)))
    }

    async fn upload_snapshots(self, mut feed: Feed, remote: S3Snapshots) {
        let group_id = self.group_id();
        feed.mark_changed();
        while feed.changed().await.is_ok() {
            loop {
                let Some(latest) = feed.borrow_and_update().clone() else {
                    break;
                };
                let dir = self.snapshot_dir();
                let Err(e) = remote.publish(group_id, &latest, dir).await else {
                    break;
                };
                tracing::warn!(group_id, %e, "snapshot publication failed");
                sleep(RETRY).await;
            }
        }
    }

    async fn adopt_snapshots(self, raft: MatchRaft, mut feed: Feed, s3: Option<S3Snapshots>) {
        let group_id = self.group_id();
        let metrics = raft.metrics();
        let mut rejected: Option<String> = None;
        loop {
            let current = self.snapshot_progress().1.map_or(0, |id| id.index);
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
                self.download(remote, current, rejected.as_deref()).await
            } else {
                let latest = feed.borrow_and_update().clone();
                let latest = latest.filter(|p| index_of(&p.snapshot) > current);
                if latest.is_none() && feed.changed().await.is_err() {
                    break;
                }
                Ok(latest.map(|p| (None, p)))
            };
            let (key, publication) = match candidate {
                Ok(Some(found)) => found,
                Ok(None) => continue,
                Err(e) => {
                    tracing::warn!(group_id, %e, "cannot read learner snapshot");
                    sleep(RETRY).await;
                    continue;
                }
            };
            match self.adopt(&publication).await {
                Ok(true) => {}
                Ok(false) => {
                    rejected = key;
                    sleep(POLL).await;
                }
                Err(e) => {
                    if e.kind() == io::ErrorKind::InvalidData {
                        rejected = key;
                    }
                    tracing::warn!(group_id, %e, "snapshot admission failed");
                    sleep(RETRY).await;
                }
            }
        }
    }

    async fn download(
        &self,
        remote: &S3Snapshots,
        current: u64,
        rejected: Option<&str>,
    ) -> anyhow::Result<Option<(Option<String>, Publication)>> {
        let (applied, sources) = {
            let inner = self.inner.lock();
            let applied = inner.last_applied_log.map_or(0, |id| id.index);
            let sources: Vec<_> = learners(&inner.last_membership).collect();
            (applied, sources)
        };
        if applied <= current || sources.is_empty() {
            return Ok(None);
        }
        let (range, dir) = (current + 1..=applied, self.snapshot_dir());
        let found = remote
            .latest(self.group_id(), range, Some(&sources), rejected, dir)
            .await?;
        Ok(found.map(|(key, publication)| (Some(key), publication)))
    }

    async fn adopt(&self, p: &Publication) -> io::Result<bool> {
        let _publish = self.snapshot_lock.lock().await;
        let (Some(id), Some(log)) = (p.snapshot.meta.last_log_id, &self.recovery_log) else {
            return Ok(false);
        };
        {
            let inner = self.inner.lock();
            let current = inner.current_snapshot.as_ref();
            if current.is_some_and(|s| index_of(s) >= id.index)
                || (inner.last_applied_log).is_none_or(|last| last.index < id.index)
                || inner.last_membership != p.snapshot.meta.last_membership
                || p.confirmed_watermark > inner.confirmed_watermark
                || !learners(&inner.last_membership).any(|n| n == p.source)
            {
                return Ok(false);
            }
        }
        self.check_header(p.snapshot.snapshot.get_ref())?;
        if !log.contains(id).await? {
            return Err(invalid("snapshot log identity mismatch"));
        }
        let stored = self.persist_snapshot(p.snapshot.clone()).await?;
        self.inner.lock().current_snapshot = Some(stored);
        Ok(true)
    }
}
