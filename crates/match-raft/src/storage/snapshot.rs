use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

use crate::config::{GroupId, Snapshot, SnapshotMeta};
use crate::invalid;

const MAGIC: &[u8] = b"MATCH-SNAPSHOT-5\n";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Header {
    pub group_id: GroupId,
    pub config_id: [u8; 32],
    pub confirmed_watermark: u64,
    pub meta: SnapshotMeta,
}

pub(crate) fn index_of(snapshot: &Snapshot) -> u64 {
    snapshot.meta.last_log_id.map_or(0, |id| id.index)
}

pub(crate) fn seal(
    header: &Header,
    encode: impl FnOnce(&mut Vec<u8>) -> io::Result<()>,
) -> io::Result<Bytes> {
    let mut data = MAGIC.to_vec();
    bincode::serialize_into(&mut data, header).map_err(io::Error::other)?;
    encode(&mut data)?;
    let checksum = Sha256::digest(&data);
    data.extend_from_slice(&checksum);
    Ok(data.into())
}

pub(crate) fn open(data: &[u8]) -> io::Result<(Header, &[u8])> {
    let (content, checksum) = data
        .split_last_chunk::<32>()
        .filter(|(content, _)| content.starts_with(MAGIC))
        .ok_or_else(|| invalid("unsupported snapshot format"))?;
    if Sha256::digest(content)[..] != checksum[..] {
        return Err(invalid("snapshot checksum mismatch"));
    }
    let mut body = &content[MAGIC.len()..];
    let header = bincode::deserialize_from(&mut body).map_err(invalid)?;
    Ok((header, body))
}

pub(crate) fn parse(data: Bytes) -> io::Result<(Header, Snapshot)> {
    let (header, _) = open(&data)?;
    let meta = header.meta.clone();
    let snapshot = data;
    Ok((header, Snapshot { meta, snapshot }))
}

pub(crate) fn load(path: &Path) -> io::Result<Option<Snapshot>> {
    match fs::read(path) {
        Ok(data) => Ok(Some(parse(data.into())?.1)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

pub(crate) fn persist(path: &Path, data: &[u8]) -> io::Result<()> {
    let dir = path.parent().expect("file in node directory");
    let mut file = NamedTempFile::new_in(dir)?;
    file.write_all(data)?;
    file.as_file().sync_all()?;
    file.persist(path)?;
    File::open(dir)?.sync_all()
}
