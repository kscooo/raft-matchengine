use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy)]
pub struct ResourceSnapshot {
    cpu_user_us: u64,
    cpu_sys_us: u64,
    max_rss_bytes: u64,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct ResourceDelta {
    pub cpu_user_ms: f64,
    pub cpu_sys_ms: f64,
    pub cpu_total_ms: f64,
    pub max_rss_mb: f64,
}

impl ResourceSnapshot {
    pub fn capture() -> Self {
        let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
        unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
        let micros = |t: libc::timeval| t.tv_sec as u64 * 1_000_000 + t.tv_usec as u64;
        let rss_unit = if cfg!(target_os = "macos") { 1 } else { 1024 };
        Self {
            cpu_user_us: micros(usage.ru_utime),
            cpu_sys_us: micros(usage.ru_stime),
            max_rss_bytes: usage.ru_maxrss as u64 * rss_unit,
        }
    }

    pub fn delta_since(self, earlier: Self) -> ResourceDelta {
        let user_ms = (self.cpu_user_us - earlier.cpu_user_us) as f64 / 1000.0;
        let sys_ms = (self.cpu_sys_us - earlier.cpu_sys_us) as f64 / 1000.0;
        ResourceDelta {
            cpu_user_ms: user_ms,
            cpu_sys_ms: sys_ms,
            cpu_total_ms: user_ms + sys_ms,
            max_rss_mb: self.max_rss_bytes as f64 / (1024.0 * 1024.0),
        }
    }
}
