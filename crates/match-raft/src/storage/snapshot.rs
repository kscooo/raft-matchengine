use std::collections::HashMap;
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::config::GroupId;
use bytes::Bytes;
use memmap2::MmapOptions;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;
use tokio::sync::watch;

use crate::config::{NodeId, SnapshotMeta};

pub(crate) const CHUNK: usize = 1024 * 1024;
const SPOOL_BUFFER: usize = 256 * 1024;
const MAGIC: &[u8] = b"MATCH-SNAPSHOT-3\n";

struct DigestWriter<'a> {
    file: &'a mut File,
    digest: Sha256,
}

impl Write for DigestWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.file.write(buf)?;
        self.digest.update(&buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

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

fn mapped(file: &File) -> io::Result<Bytes> {
    if file.metadata()?.len() == 0 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "empty snapshot"));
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
        let file = tokio::task::spawn_blocking(move || tempfile::tempfile_in(dir)).await??;
        Ok(Self::Disk(tokio::io::BufWriter::with_capacity(
            SPOOL_BUFFER,
            tokio::fs::File::from_std(file),
        )))
    }

    pub async fn append(&mut self, chunk: &[u8]) -> io::Result<()> {
        match self {
            Self::Memory(bytes) => bytes.write_all(chunk),
            Self::Disk(file) => tokio::io::AsyncWriteExt::write_all(file, chunk).await,
        }
    }

    pub async fn finish(self) -> io::Result<Bytes> {
        match self {
            Self::Memory(bytes) => Ok(bytes.into()),
            Self::Disk(mut file) => {
                tokio::io::AsyncWriteExt::flush(&mut file).await?;
                let file = file.into_inner().into_std().await;
                tokio::task::spawn_blocking(move || mapped(&file)).await?
            }
        }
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

    fn read(file: File) -> io::Result<Self> {
        let bytes = mapped(&file)?;
        let (body, checksum) = bytes
            .strip_prefix(MAGIC)
            .and_then(|tail| tail.split_last_chunk::<32>())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid snapshot header"))?;
        if checksum[..] != Sha256::digest(body)[..] {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "snapshot checksum mismatch",
            ));
        }
        let mut payload = body;
        let meta: SnapshotMeta = bincode::deserialize_from(&mut payload)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        if payload.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "empty snapshot body",
            ));
        }
        Ok(Self {
            meta,
            data: bytes.slice_ref(payload),
        })
    }

    pub fn build(
        meta: SnapshotMeta,
        path: Option<&Path>,
        encode: impl FnOnce(&mut dyn Write) -> io::Result<()>,
        verify: impl FnOnce(&SnapshotMeta, &[u8]) -> io::Result<()>,
    ) -> io::Result<Arc<Self>> {
        let Some(path) = path else {
            let mut bytes = Vec::new();
            encode(&mut bytes)?;
            verify(&meta, &bytes)?;
            return Ok(Arc::new(Self {
                meta,
                data: bytes.into(),
            }));
        };
        let parent = path.parent().expect("snapshot in node directory");
        let mut file = NamedTempFile::new_in(parent)?;
        file.write_all(MAGIC)?;
        let header = bincode::serialize(&meta).map_err(io::Error::other)?;
        let start = MAGIC.len() + header.len();
        let writer = DigestWriter {
            file: file.as_file_mut(),
            digest: Sha256::new(),
        };
        let mut out = BufWriter::with_capacity(128 * 1024, writer);
        out.write_all(&header)?;
        encode(&mut out)?;
        let writer = out.into_inner().map_err(|e| e.into_error())?;
        let checksum = writer.digest.finalize();
        writer.file.write_all(&checksum)?;
        let bytes = mapped(file.as_file())?;
        let data = bytes.slice(start..bytes.len() - checksum.len());
        verify(&meta, &data)?;
        file.as_file().sync_all()?;
        file.persist(path).map_err(|e| e.error)?;
        File::open(parent)?.sync_all()?;
        Ok(Arc::new(Self { meta, data }))
    }

    pub fn persist(&self, path: &Path) -> io::Result<Arc<Self>> {
        Self::build(
            self.meta.clone(),
            Some(path),
            |w| w.write_all(&self.data),
            |_, _| Ok(()),
        )
    }
}
