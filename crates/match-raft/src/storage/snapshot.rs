use std::collections::HashMap;
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::sync::Arc;

use crate::config::GroupId;
use bytes::Bytes;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;
use tokio::sync::watch;

use crate::config::{NodeId, SnapshotMeta};

const MAGIC: &[u8] = b"MATCH-SNAPSHOT-2\n";

#[derive(Clone)]
pub(crate) struct Publication {
    pub source: NodeId,
    pub confirmed_watermark: u64,
    pub snapshot: Arc<StoredSnapshot>,
}

pub(crate) type SnapshotChannel = watch::Sender<Option<Publication>>;

#[derive(Clone, Default)]
pub struct SnapshotHub(Arc<Mutex<HashMap<GroupId, SnapshotChannel>>>);

impl SnapshotHub {
    pub(crate) fn channel(&self, group_id: GroupId) -> SnapshotChannel {
        self.0
            .lock()
            .entry(group_id)
            .or_insert_with(|| watch::channel(None).0)
            .clone()
    }
}

pub(crate) struct StoredSnapshot {
    pub meta: SnapshotMeta,
    pub data: Bytes,
}

impl StoredSnapshot {
    pub fn index(&self) -> u64 {
        self.meta.last_log_id.map_or(0, |id| id.index)
    }

    pub async fn load(path: Arc<PathBuf>) -> io::Result<Option<Arc<Self>>> {
        tokio::task::spawn_blocking(move || match File::open(&*path) {
            Ok(file) => Self::read(file).map(|s| Some(Arc::new(s))),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        })
        .await?
    }

    fn read(mut file: File) -> io::Result<Self> {
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        let (checksum, body) = bytes
            .strip_prefix(MAGIC)
            .and_then(|tail| tail.split_at_checked(32))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid snapshot header"))?;
        if checksum != &Sha256::digest(body)[..] {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot checksum mismatch",
            ));
        }
        let mut payload = body;
        let (meta, len): (SnapshotMeta, u64) = bincode::deserialize_from(&mut payload)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        if payload.len() as u64 != len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot length mismatch",
            ));
        }
        let start = bytes.len() - payload.len();
        Ok(Self {
            meta,
            data: Bytes::from(bytes).slice(start..),
        })
    }

    pub async fn persist(self: &Arc<Self>, path: Option<Arc<PathBuf>>) -> io::Result<()> {
        let Some(path) = path else { return Ok(()) };
        let snapshot = self.clone();
        tokio::task::spawn_blocking(move || snapshot.write(&path)).await?
    }

    fn write(&self, path: &std::path::Path) -> io::Result<()> {
        let parent = path.parent().expect("snapshot in node directory");
        let mut file = NamedTempFile::new_in(parent)?;
        let header =
            bincode::serialize(&(&self.meta, self.data.len() as u64)).map_err(io::Error::other)?;
        let checksum = Sha256::new()
            .chain_update(&header)
            .chain_update(&self.data)
            .finalize();
        file.write_all(MAGIC)?;
        file.write_all(&checksum)?;
        file.write_all(&header)?;
        file.write_all(&self.data)?;
        file.as_file().sync_all()?;
        file.persist(path).map_err(|e| e.error)?;
        File::open(parent)?.sync_all()?;
        Ok(())
    }
}
