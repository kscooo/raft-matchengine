//! Low-overhead pipeline telemetry, write-trace capture, and A/B benchmark reporting.

pub mod clock;
pub mod hist;
pub mod report;
pub mod resource;
pub mod trace;

pub use clock::monotonic_ns;
pub use hist::{HistStats, LatencyHist, Telemetry, TelemetrySnapshot};
pub use report::{BenchSummary, WalFlushSummary, compare_summaries, fmt_ns};
pub use resource::{ResourceDelta, ResourceSnapshot};
pub use trace::{TraceRecord, WriteTrace};
