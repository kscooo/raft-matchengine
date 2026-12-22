use std::ops::RangeInclusive;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use crate::config::GroupId;
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut};
use object_store::path::Path;
use object_store::{Error, ObjectStore, PutMode, PutPayload, UpdateVersion};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::snapshot::{CHUNK, Publication, SnapshotSpool, StoredSnapshot};
use crate::config::{LogId, NodeId, SnapshotMeta};

#[derive(Clone, Debug)]
pub struct S3Snapshots {
    client: Arc<AmazonS3>,
    prefix: Path,
    pub(crate) poll_interval: Duration,
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    version: u32,
    learner_verified: bool,
    group_id: GroupId,
    source: NodeId,
    last_log_id: LogId,
    confirmed_watermark: u64,
    key: String,
    size: u64,
    sha256: String,
}

impl S3Snapshots {
    pub fn from_env(bucket: &str, prefix: &str) -> Result<Self> {
        Self::new(AmazonS3Builder::from_env().with_bucket_name(bucket), prefix)
    }

    pub fn new(builder: AmazonS3Builder, prefix: &str) -> Result<Self> {
        let prefix = Path::parse(prefix)?;
        ensure!(
            !prefix.as_ref().is_empty(),
            "a dedicated S3 cluster prefix is required"
        );
        let client = builder
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .build()?;
        Ok(Self {
            client: Arc::new(client),
            prefix,
            poll_interval: Duration::from_secs(5),
        })
    }

    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval.max(Duration::from_millis(50));
        self
    }

    fn group_path(&self, group_id: GroupId) -> Path {
        self.prefix.child(format!("market-{group_id}"))
    }

    fn object_path(&self, group_id: GroupId, index: u64, hash: &str) -> Path {
        self.group_path(group_id)
            .child(format!("{index}-{hash}.bin"))
    }

    async fn manifest(&self, group_id: GroupId) -> Result<Option<(Manifest, UpdateVersion)>> {
        let path = self.group_path(group_id).child("latest.json");
        let result = match self.client.get(&path).await {
            Ok(result) => result,
            Err(Error::NotFound { .. }) => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        ensure!(result.meta.size <= 16384, "oversized snapshot manifest");
        let version = UpdateVersion {
            e_tag: result.meta.e_tag.clone(),
            version: result.meta.version.clone(),
        };
        let m: Manifest = serde_json::from_slice(&result.bytes().await?)?;
        ensure!(
            m.version == 3 && m.group_id == group_id && m.learner_verified,
            "unexpected snapshot group, version or verification status"
        );
        ensure!(
            m.confirmed_watermark <= m.last_log_id.index,
            "invalid snapshot watermark"
        );
        ensure!(
            m.sha256.len() == 64
                && m.sha256.bytes().all(|b| b.is_ascii_hexdigit())
                && m.key
                    == self
                        .object_path(group_id, m.last_log_id.index, &m.sha256)
                        .as_ref(),
            "invalid snapshot key"
        );
        Ok(Some((m, version)))
    }

    pub(crate) async fn publish(
        &self,
        group_id: GroupId,
        p: &Publication,
        dir: Option<PathBuf>,
    ) -> Result<()> {
        let id = p
            .snapshot
            .meta
            .last_log_id
            .context("missing snapshot log id")?;
        ensure!(p.confirmed_watermark <= id.index, "snapshot ahead of log");
        let mode = match self.manifest(group_id).await? {
            None => PutMode::Create,
            Some((old, version)) => {
                if old.last_log_id.index >= id.index {
                    ensure!(
                        old.last_log_id.index != id.index || old.last_log_id == id,
                        "conflicting snapshot log id"
                    );
                    return Ok(());
                }
                ensure!(
                    old.confirmed_watermark <= p.confirmed_watermark,
                    "snapshot watermark regressed"
                );
                ensure!(version.e_tag.is_some(), "missing manifest ETag");
                PutMode::Update(version)
            }
        };
        let header = Bytes::from(bincode::serialize(&(
            group_id,
            p.source,
            p.confirmed_watermark,
            &p.snapshot.meta,
        ))?);
        let data = p.snapshot.data.clone();
        let size = (header.len() + data.len()) as u64;
        let (sha256, payload) = tokio::task::spawn_blocking(move || {
            let digest = Sha256::new()
                .chain_update(&header)
                .chain_update(&data)
                .finalize();
            let chunks = (0..data.len())
                .step_by(CHUNK)
                .map(|i| data.slice(i..(i + CHUNK).min(data.len())));
            let payload = PutPayload::from_iter(std::iter::once(header).chain(chunks));
            (format!("{digest:x}"), payload)
        })
        .await?;
        let path = self.object_path(group_id, id.index, &sha256);
        let manifest = Manifest {
            version: 3,
            learner_verified: true,
            group_id,
            source: p.source,
            last_log_id: id,
            confirmed_watermark: p.confirmed_watermark,
            key: path.to_string(),
            size,
            sha256,
        };
        match self
            .client
            .put_opts(&path, payload, PutMode::Create.into())
            .await
        {
            Ok(_) => {}
            Err(Error::AlreadyExists { .. } | Error::Precondition { .. }) => {
                self.download(&manifest, dir).await?;
            }
            Err(err) => return Err(err.into()),
        }
        let latest = self.group_path(group_id).child("latest.json");
        self.client
            .put_opts(&latest, serde_json::to_vec(&manifest)?.into(), mode.into())
            .await?;
        Ok(())
    }

    pub(crate) async fn latest(
        &self,
        group_id: GroupId,
        range: RangeInclusive<u64>,
        learners: Option<&[NodeId]>,
        rejected: Option<&str>,
        dir: Option<PathBuf>,
    ) -> Result<Option<(String, Publication)>> {
        let Some((manifest, _)) = self.manifest(group_id).await? else {
            return Ok(None);
        };
        if !range.contains(&manifest.last_log_id.index)
            || learners.is_some_and(|ids| !ids.contains(&manifest.source))
            || rejected == Some(manifest.key.as_str())
        {
            return Ok(None);
        }
        let publication = self.download(&manifest, dir).await?;
        Ok(Some((manifest.key, publication)))
    }

    async fn download(&self, manifest: &Manifest, dir: Option<PathBuf>) -> Result<Publication> {
        let object = self.client.get(&Path::parse(&manifest.key)?).await?;
        ensure!(object.meta.size == manifest.size, "wrong snapshot size");
        let mut stream = object.into_stream();
        let mut spool = SnapshotSpool::new(dir).await?;
        let mut digest = Sha256::new();
        let mut left = manifest.size;
        while let Some(chunk) = stream.try_next().await? {
            left = left
                .checked_sub(chunk.len() as u64)
                .context("oversized S3 snapshot")?;
            digest.update(&chunk);
            spool.append(&chunk).await?;
        }
        ensure!(
            left == 0 && format!("{:x}", digest.finalize()) == manifest.sha256,
            "S3 snapshot checksum mismatch"
        );
        let bytes = spool.finish().await?;
        let mut data = bytes.as_ref();
        let (group_id, source, watermark, meta): (GroupId, NodeId, u64, SnapshotMeta) =
            bincode::deserialize_from(&mut data)?;
        ensure!(
            group_id == manifest.group_id
                && source == manifest.source
                && meta.last_log_id == Some(manifest.last_log_id)
                && watermark == manifest.confirmed_watermark
                && meta
                    .last_membership
                    .membership()
                    .non_write_voter_ids()
                    .any(|n| n == source),
            "snapshot metadata and publication disagree"
        );
        let data = bytes.slice(bytes.len() - data.len()..);
        Ok(Publication {
            source,
            confirmed_watermark: watermark,
            snapshot: Arc::new(StoredSnapshot { meta, data }),
        })
    }
}
