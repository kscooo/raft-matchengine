use std::collections::HashMap;
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::clock::monotonic_ns;

#[derive(Debug, Clone, Serialize, Deserialize)]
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

pub struct WriteTrace {
    enabled: AtomicBool,
    next_batch_id: AtomicU64,
    records: Mutex<TraceInner>,
    batch_t0: Mutex<HashMap<u64, u64>>,
    max_batches: u64,
}

struct TraceInner {
    buf: Vec<TraceRecord>,
    capacity: usize,
    dropped: u64,
}

impl WriteTrace {
    pub fn disabled() -> Arc<Self> {
        Arc::new(Self {
            enabled: AtomicBool::new(false),
            next_batch_id: AtomicU64::new(monotonic_ns().max(1)),
            records: Mutex::new(TraceInner {
                buf: Vec::new(),
                capacity: 0,
                dropped: 0,
            }),
            batch_t0: Mutex::new(HashMap::new()),
            max_batches: 0,
        })
    }

    pub fn enabled(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            enabled: AtomicBool::new(true),
            next_batch_id: AtomicU64::new(monotonic_ns().max(1)),
            records: Mutex::new(TraceInner {
                buf: Vec::with_capacity(capacity),
                capacity,
                dropped: 0,
            }),
            batch_t0: Mutex::new(HashMap::with_capacity(capacity / 4)),
            max_batches: (capacity / 4).max(1) as u64,
        })
    }

    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn start_batch(&self) -> (u64, u64) {
        let now = monotonic_ns();
        if !self.is_enabled() {
            return (self.next_batch_id.fetch_add(1, Ordering::Relaxed), now);
        }
        let mut times = self.batch_t0.lock();
        let id = self.next_batch_id.fetch_add(1, Ordering::Relaxed);
        if times.len() as u64 >= self.max_batches {
            times.remove(&(id - self.max_batches));
        }
        times.insert(id, now);
        (id, now)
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
        let mut inner = self.records.lock();
        if inner.buf.len() < inner.capacity {
            inner.buf.push(record);
        } else {
            inner.dropped += 1;
        }
    }

    pub fn dropped(&self) -> u64 {
        self.records.lock().dropped
    }

    pub fn len(&self) -> usize {
        self.records.lock().buf.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn export_jsonl(&self, path: impl AsRef<Path>) -> io::Result<usize> {
        let inner = self.records.lock();
        let file = File::create(path)?;
        let mut writer = BufWriter::new(file);
        for rec in &inner.buf {
            serde_json::to_writer(&mut writer, rec).map_err(io::Error::other)?;
            writer.write_all(b"\n")?;
        }
        writer.flush()?;
        Ok(inner.buf.len())
    }
}
