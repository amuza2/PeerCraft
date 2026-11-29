//! Pure-data rolling sliding-window transfer speed meter.

use std::collections::VecDeque;

/// Computes real-time bytes-per-second over a sliding time window (e.g. 3 seconds).
#[derive(Debug, Clone)]
pub struct SpeedWindow {
    window_ms: u64,
    samples: VecDeque<(u64, u64)>,
    total_bytes: u64,
}

impl SpeedWindow {
    /// Creates a new rolling window of `window_ms` milliseconds (clamped to >= 1000 ms).
    pub fn new(window_ms: u64) -> Self {
        Self {
            window_ms: window_ms.max(1_000),
            samples: VecDeque::new(),
            total_bytes: 0,
        }
    }

    /// Records `bytes` transferred at timestamp `now_ms`.
    pub fn record(&mut self, now_ms: u64, bytes: u64) {
        self.evict_old(now_ms);
        if bytes > 0 {
            self.samples.push_back((now_ms, bytes));
            self.total_bytes = self.total_bytes.saturating_add(bytes);
        }
    }

    /// Returns the live transfer rate in bytes/sec over the trailing window.
    pub fn rate_bps(&mut self, now_ms: u64) -> u64 {
        self.evict_old(now_ms);
        if self.total_bytes == 0 {
            return 0;
        }
        // bytes / (window_ms / 1000) == (bytes * 1000) / window_ms
        self.total_bytes.saturating_mul(1_000) / self.window_ms
    }

    /// Immediately clears all recorded samples (e.g. when entering Seeding or Paused).
    pub fn reset(&mut self) {
        self.samples.clear();
        self.total_bytes = 0;
    }

    fn evict_old(&mut self, now_ms: u64) {
        let Some(cutoff) = now_ms.checked_sub(self.window_ms) else {
            return;
        };
        while let Some(&(ts, bytes)) = self.samples.front() {
            if ts <= cutoff {
                self.samples.pop_front();
                self.total_bytes = self.total_bytes.saturating_sub(bytes);
            } else {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sliding_window_computes_live_rate_and_decays_to_zero() {
        let mut w = SpeedWindow::new(3_000);
        w.record(1_000, 3_000);
        assert_eq!(w.rate_bps(1_000), 1_000);

        w.record(2_000, 6_000);
        assert_eq!(w.rate_bps(2_500), 3_000);

        // After 1_000 expires (now_ms = 4_001 -> cutoff 1_001), only 6_000 remains.
        assert_eq!(w.rate_bps(4_001), 2_000);

        // After everything expires, rate drops cleanly to 0.
        assert_eq!(w.rate_bps(6_000), 0);

        w.record(6_500, 9_000);
        assert_eq!(w.rate_bps(6_500), 3_000);
        w.reset();
        assert_eq!(w.rate_bps(6_500), 0);
    }
}
