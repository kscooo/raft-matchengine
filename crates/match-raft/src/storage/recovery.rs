use std::fs;
use std::io::{self, Write};
use std::path::Path;
use tempfile::NamedTempFile;

use openraft::RaftLogReader;
use openraft::entry::RaftEntry;

use super::{MemLogStore, WalLogStore};
use crate::config::{LogId, TypeConfig};

#[derive(Clone)]
pub(crate) enum RecoveryLog {
    Memory(MemLogStore<TypeConfig>),
    Wal(WalLogStore<TypeConfig>),
}

impl RecoveryLog {
    pub async fn contains(&self, id: LogId) -> io::Result<bool> {
        let range = id.index..=id.index;
        let entries = match self {
            Self::Memory(store) => store.clone().try_get_log_entries(range).await?,
            Self::Wal(store) => store.clone().try_get_log_entries(range).await?,
        };
        let entry = entries
            .first()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "incomplete recovery log"))?;
        Ok(entry.log_id() == id)
    }
}

pub(crate) fn check_wal_identity(
    dir: &Path,
    node: crate::NodeId,
    group: crate::GroupId,
    role: crate::NodeRole,
    config_id: [u8; 32],
) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    let marker = dir.join("group.meta");
    let identity = bincode::serialize(&(b"MATCH-WAL-2", node, group, role, config_id))
        .map_err(io::Error::other)?;
    match fs::read(&marker) {
        Ok(stored) if stored == identity => {
            if !dir.join("wal").is_dir() {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "missing WAL segment directory",
                ));
            }
            return Ok(());
        }
        Ok(_) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "WAL group identity or contract rules mismatch",
            ));
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }
    if fs::read_dir(dir)?.next().transpose()?.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "missing group.meta in non-empty WAL directory",
        ));
    }
    fs::create_dir(dir.join("wal"))?;
    let mut tmp = NamedTempFile::new_in(dir)?;
    tmp.write_all(&identity)?;
    tmp.as_file().sync_all()?;
    tmp.persist_noclobber(marker).map_err(|e| e.error)?;
    fs::File::open(dir)?.sync_all()
}
