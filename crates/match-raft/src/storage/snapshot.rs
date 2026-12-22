use std::collections::HashMap;
use std::fs::File;
use std::io::{self, BufWriter, Cursor, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use memmap2::MmapOptions;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;
use tokio::io::AsyncWriteExt;
use tokio::sync::watch;
use tokio::task::spawn_blocking;

use crate::config::{GroupId, NodeId, Snapshot, SnapshotMeta};
use crate::invalid;

pub(crate) const CHUNK: usize = 1024 * 1024;
const MAGIC: &[u8] = b"MATCH-SNAPSHOT-3\n";

#[derive(Clone)]
pub(crate) struct Publication {
    pub source: NodeId,
    pub confirmed_watermark: u64,
    pub snapshot: Snapshot,
}

pub(crate) type SnapshotChannel = watch::Sender<Option<Publication>>;

#[derive(Clone, Default)]
pub struct SnapshotHub(Arc<Mutex<HashMap<GroupId, SnapshotChannel>>>);

impl SnapshotHub {
    pub(crate) fn channel(&self, group_id: GroupId) -> SnapshotChannel {
        self.0.lock().entry(group_id).or_default().clone()
    }
}

fn mapped(file: &File) -> io::Result<Bytes> {
    if file.metadata()?.len() == 0 {
        return Err(invalid("empty snapshot"));
    }
    let map = unsafe { MmapOptions::new().map(file)? };
    Ok(Bytes::from_owner(map))
}

pub(crate) enum SnapshotSpool {
    Memory(Vec<u8>),
    Disk(tokio::io::BufWriter<tokio::fs::File>),
}

impl SnapshotSpool {
    pub async fn new(dir: Option<PathBuf>) -> io::Result<Self> {
        let Some(dir) = dir else {
            return Ok(Self::Memory(Vec::new()));
        };
        let file = spawn_blocking(move || tempfile::tempfile_in(dir)).await??;
        let file = tokio::io::BufWriter::with_capacity(256 * 1024, file.into());
        Ok(Self::Disk(file))
    }

    pub async fn append(&mut self, chunk: &[u8]) -> io::Result<()> {
        match self {
            Self::Memory(bytes) => bytes.extend_from_slice(chunk),
            Self::Disk(file) => file.write_all(chunk).await?,
        }
        Ok(())
    }

    pub async fn finish(self) -> io::Result<Bytes> {
        match self {
            Self::Memory(bytes) => Ok(bytes.into()),
            Self::Disk(mut file) => {
                file.flush().await?;
                let file = file.into_inner().into_std().await;
                spawn_blocking(move || mapped(&file)).await?
            }
        }
    }
}

struct DigestWriter<'a>(&'a mut File, Sha256);

impl Write for DigestWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.0.write(buf)?;
        self.1.update(&buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

pub(crate) fn index_of(snapshot: &Snapshot) -> u64 {
    snapshot.meta.last_log_id.map_or(0, |id| id.index)
}

pub(crate) fn from_parts(meta: SnapshotMeta, data: Bytes) -> Snapshot {
    let snapshot = Cursor::new(data);
    Snapshot { meta, snapshot }
}

pub(crate) fn load(path: &Path) -> io::Result<Option<Snapshot>> {
    let bytes = match File::open(path) {
        Ok(file) => mapped(&file)?,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let (mut body, checksum) = bytes
        .strip_prefix(MAGIC)
        .and_then(|tail| tail.split_last_chunk::<32>())
        .ok_or_else(|| invalid("invalid snapshot header"))?;
    if checksum[..] != Sha256::digest(body)[..] {
        return Err(invalid("snapshot checksum mismatch"));
    }
    let meta = bincode::deserialize_from(&mut body).map_err(invalid)?;
    if body.is_empty() {
        return Err(invalid("empty snapshot body"));
    }
    Ok(Some(from_parts(meta, bytes.slice_ref(body))))
}

pub(crate) fn build(
    meta: SnapshotMeta,
    path: Option<&Path>,
    encode: impl FnOnce(&mut dyn Write) -> io::Result<()>,
    verify: impl FnOnce(&Snapshot) -> io::Result<()>,
) -> io::Result<Snapshot> {
    let Some(path) = path else {
        let mut bytes = Vec::new();
        encode(&mut bytes)?;
        let snapshot = from_parts(meta, bytes.into());
        verify(&snapshot)?;
        return Ok(snapshot);
    };
    let parent = path.parent().expect("snapshot in node directory");
    let mut file = NamedTempFile::new_in(parent)?;
    file.write_all(MAGIC)?;
    let header = bincode::serialize(&meta).map_err(io::Error::other)?;
    let writer = DigestWriter(file.as_file_mut(), Sha256::new());
    let mut out = BufWriter::with_capacity(128 * 1024, writer);
    out.write_all(&header)?;
    encode(&mut out)?;
    let DigestWriter(raw, digest) = out.into_inner().map_err(|e| e.into_error())?;
    raw.write_all(&digest.finalize())?;
    let bytes = mapped(file.as_file())?;
    let data = bytes.slice(MAGIC.len() + header.len()..bytes.len() - 32);
    let snapshot = from_parts(meta, data);
    verify(&snapshot)?;
    file.as_file().sync_all()?;
    file.persist(path)?;
    File::open(parent)?.sync_all()?;
    Ok(snapshot)
}
