//! Process CPU time and RSS memory sampling via `getrusage`.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct ResourceSnapshot {
    pub cpu_user_us: u64,
    pub cpu_sys_us: u64,
    pub max_rss_bytes: u64,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct ResourceDelta {
    pub cpu_user_ms: f64,
    pub cpu_sys_ms: f64,
    pub cpu_total_ms: f64,
    pub max_rss_mb: f64,
}

impl ResourceSnapshot {
    #[cfg(unix)]
    pub fn capture() -> Self {
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
        // SAFETY: `usage` points to valid memory for `libc::rusage`.
        let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
        if rc != 0 {
            return Self::default();
        }
        // SAFETY: initialized by `getrusage`.
        let usage = unsafe { usage.assume_init() };
        let user_us = (usage.ru_utime.tv_sec as u64) * 1_000_000 + (usage.ru_utime.tv_usec as u64);
        let sys_us = (usage.ru_stime.tv_sec as u64) * 1_000_000 + (usage.ru_stime.tv_usec as u64);

        // macOS reports `ru_maxrss` in bytes; Linux reports it in kilobytes.
        #[cfg(target_os = "macos")]
        let rss_bytes = usage.ru_maxrss as u64;
        #[cfg(not(target_os = "macos"))]
        let rss_bytes = (usage.ru_maxrss as u64).saturating_mul(1024);

        Self {
            cpu_user_us: user_us,
            cpu_sys_us: sys_us,
            max_rss_bytes: rss_bytes,
        }
    }

    #[cfg(not(unix))]
    pub fn capture() -> Self {
        Self::default()
    }

    pub fn delta_since(self, earlier: Self) -> ResourceDelta {
        let user_us = self.cpu_user_us.saturating_sub(earlier.cpu_user_us);
        let sys_us = self.cpu_sys_us.saturating_sub(earlier.cpu_sys_us);
        ResourceDelta {
            cpu_user_ms: user_us as f64 / 1000.0,
            cpu_sys_ms: sys_us as f64 / 1000.0,
            cpu_total_ms: (user_us + sys_us) as f64 / 1000.0,
            max_rss_mb: self.max_rss_bytes as f64 / (1024.0 * 1024.0),
        }
    }
}
