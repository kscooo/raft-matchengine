//! Raft log storage backends: in-memory baseline, `raft-log` segmented WAL, and telemetry wrapper.

pub mod mem_log;
pub mod traced_log;
pub mod wal_log;

pub use mem_log::MemLogStore;
pub use traced_log::TracedLogStore;
pub use wal_log::{FlushObserver, WalLogStore};
