use std::collections::HashMap;
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;
use serde::Serialize;

use crate::monotonic_ns;

#[derive(Debug, Clone, Default, Serialize)]
pub struct TraceRecord {
    pub node_id: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peer_id: Option<u64>,
    pub group_id: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contract_id: Option<u32>,
    pub phase: &'static str,
    pub first_index: u64,
    pub last_index: u64,
    pub trace_batch_id: u64,
    pub start_ns: u64,
    pub end_ns: u64,
}

impl TraceRecord {
    pub fn elapsed_ns(&self) -> u64 {
        self.end_ns.saturating_sub(self.start_ns)
    }
}

pub struct WriteTrace {
    capacity: usize,
    next_batch_id: AtomicU64,
    records: Mutex<Vec<TraceRecord>>,
    dropped: AtomicU64,
    batch_t0: Mutex<HashMap<u64, u64>>,
}

impl WriteTrace {
    pub fn disabled() -> Arc<Self> {
        Self::enabled(0)
    }

    pub fn enabled(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            capacity,
            next_batch_id: AtomicU64::new(monotonic_ns().max(1)),
            records: Mutex::new(Vec::with_capacity(capacity)),
            dropped: AtomicU64::new(0),
            batch_t0: Mutex::new(HashMap::with_capacity(capacity / 4)),
        })
    }

    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.capacity > 0
    }

    #[inline]
    pub fn start_batch(&self) -> u64 {
        if !self.is_enabled() {
            return self.next_batch_id.fetch_add(1, Ordering::Relaxed);
        }
        let mut times = self.batch_t0.lock();
        let id = self.next_batch_id.fetch_add(1, Ordering::Relaxed);
        let limit = (self.capacity / 4).max(1);
        if times.len() >= limit {
            times.remove(&(id - limit as u64));
        }
        times.insert(id, monotonic_ns());
        id
    }

    #[inline]
    pub fn lookup_batch_t0(&self, trace_batch_id: u64) -> Option<u64> {
        if trace_batch_id == 0 || !self.is_enabled() {
            return None;
        }
        self.batch_t0.lock().get(&trace_batch_id).copied()
    }

    #[inline]
    pub fn record_span(&self, record: TraceRecord) {
        if !self.is_enabled() {
            return;
        }
        let mut records = self.records.lock();
        if records.len() < self.capacity {
            records.push(record);
        } else {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    pub fn export_jsonl(&self, path: impl AsRef<Path>) -> io::Result<usize> {
        let records = self.records.lock();
        let mut writer = BufWriter::new(File::create(path)?);
        for record in records.iter() {
            serde_json::to_writer(&mut writer, record)?;
            writer.write_all(b"\n")?;
        }
        writer.flush()?;
        Ok(records.len())
    }
}
