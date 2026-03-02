//! Resource monitoring — reads process memory usage from /proc on Linux.
//! Returns 0 on non-Linux platforms (macOS dev machines).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Sample peak RSS memory for a process, updating the atomic peak value.
/// Samples every 100ms until the task is cancelled.
pub async fn sample_peak_memory(pid: u32, peak: Arc<AtomicU64>) {
    if pid == 0 {
        return;
    }

    loop {
        let rss = read_rss_bytes(pid);
        if rss > 0 {
            peak.fetch_max(rss, Ordering::Relaxed);
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
    }
}

/// Read VmRSS from /proc/<pid>/status (Linux only).
/// Returns 0 on non-Linux or if the process has exited.
#[cfg(target_os = "linux")]
fn read_rss_bytes(pid: u32) -> u64 {
    let path = format!("/proc/{pid}/status");
    let content = match std::fs::read_to_string(&path) {
        Ok(c) => c,
        Err(_) => return 0,
    };

    for line in content.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let trimmed = rest.trim();
            // Format: "12345 kB"
            if let Some(kb_str) = trimmed.strip_suffix(" kB") {
                if let Ok(kb) = kb_str.trim().parse::<u64>() {
                    return kb * 1024;
                }
            }
        }
    }
    0
}

#[cfg(not(target_os = "linux"))]
fn read_rss_bytes(_pid: u32) -> u64 {
    0 // Not supported on macOS dev machines; real monitoring happens inside Linux containers
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_read_rss_nonexistent_pid() {
        // Should return 0 for a non-existent PID
        let rss = read_rss_bytes(999_999_999);
        assert_eq!(rss, 0);
    }

    #[test]
    fn test_read_rss_self() {
        let rss = read_rss_bytes(std::process::id());
        // On Linux, should be > 0. On macOS, always 0.
        #[cfg(target_os = "linux")]
        assert!(rss > 0, "Self RSS should be > 0 on Linux");
        #[cfg(not(target_os = "linux"))]
        assert_eq!(rss, 0);
    }
}
