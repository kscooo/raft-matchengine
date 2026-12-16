//! High-resolution host monotonic clock in nanoseconds.
//!
//! Uses `CLOCK_MONOTONIC_RAW` on Unix so multiple processes on the same host
//! share a single drift-free monotonic timeline without NTP step adjustments.

#[cfg(unix)]
pub fn monotonic_ns() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid mutable pointer to a `libc::timespec`.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC_RAW, &mut ts) };
    if rc == 0 {
        (ts.tv_sec as u64)
            .saturating_mul(1_000_000_000)
            .saturating_add(ts.tv_nsec as u64)
    } else {
        fallback_monotonic_ns()
    }
}

#[cfg(not(unix))]
pub fn monotonic_ns() -> u64 {
    fallback_monotonic_ns()
}

fn fallback_monotonic_ns() -> u64 {
    use std::sync::OnceLock;
    use std::time::Instant;
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    let start = EPOCH.get_or_init(Instant::now);
    start.elapsed().as_nanos() as u64
}
