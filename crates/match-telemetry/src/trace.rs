//! Pre-allocated write-trace recorder and process-local batch timestamp table.
//!
//! Host monotonic timestamps are kept strictly process-local (mapped by logical
//! `trace_batch_id`) and never serialized into Raft log payloads.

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
    pub market_id: u32,
    pub phase: &'static str,
    pub first_index: u64,
    pub last_index: u64,
    pub trace_batch_id: u64,
    pub start_ns: u64,
    pub end_ns: u64,
}

/// Process-local pre-allocated trace buffer.
pub struct WriteTrace {
    enabled: AtomicBool,
    next_batch_id: AtomicU64,
    records: Mutex<TraceInner>,
    /// Process-local mapping from `trace_batch_id` -> `t0_ns` (ingestion time on this host).
    batch_t0: Mutex<HashMap<u64, u64>>,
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
            next_batch_id: AtomicU64::new(1),
            records: Mutex::new(TraceInner {
                buf: Vec::new(),
                capacity: 0,
                dropped: 0,
            }),
            batch_t0: Mutex::new(HashMap::new()),
        })
    }

    pub fn enabled(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            enabled: AtomicBool::new(true),
            next_batch_id: AtomicU64::new(1),
            records: Mutex::new(TraceInner {
                buf: Vec::with_capacity(capacity),
                capacity,
                dropped: 0,
            }),
            batch_t0: Mutex::new(HashMap::with_capacity(capacity / 4)),
        })
    }

    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    /// Allocate a logical `trace_batch_id` and record its process-local `t0_ns`.
    /// Returns `0` when tracing is disabled.
    #[inline]
    pub fn start_batch(&self) -> (u64, u64) {
        let now = monotonic_ns();
        if !self.is_enabled() {
            return (0, now);
        }
        let id = self.next_batch_id.fetch_add(1, Ordering::Relaxed);
        self.batch_t0.lock().insert(id, now);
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
    pub fn record_span(
        &self,
        node_id: u64,
        market_id: u32,
        phase: &'static str,
        first_index: u64,
        last_index: u64,
        trace_batch_id: u64,
        start_ns: u64,
        end_ns: u64,
    ) {
        if !self.is_enabled() {
            return;
        }
        let mut inner = self.records.lock();
        if inner.buf.len() < inner.capacity {
            inner.buf.push(TraceRecord {
                node_id,
                market_id,
                phase,
                first_index,
                last_index,
                trace_batch_id,
                start_ns,
                end_ns,
            });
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
