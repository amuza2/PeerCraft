//! Smooth async token-bucket rate limiter for global and per-torrent bandwidth caps.

use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::watch;

/// Minimum burst capacity (32 KiB) so standard 16 KiB BitTorrent blocks never deadlock
/// even when the configured rate cap is below 16 KiB/s (e.g., 8 KiB/s).
const MIN_BURST_BYTES: f64 = 32.0 * 1024.0;

/// Short async sleep bounds (`10–50 ms`) when tokens are exhausted so bandwidth pacing
/// stays smooth across concurrent TCP and uTP peers without coarse stalls.
const MIN_SLEEP_SECS: f64 = 0.010;
const MAX_SLEEP_SECS: f64 = 0.050;

/// Returns `true` when `ip` belongs to a local network range:
/// loopback (`127.0.0.0/8`, `::1`), RFC 1918 private (`10.0.0.0/8`, `172.16.0.0/12`,
/// `192.168.0.0/16`), or link-local (`169.254.0.0/16`, `fe80::/10`), including
/// IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`).
pub fn is_local_peer_addr(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback() || v4.is_private() || v4.is_link_local(),
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return v4.is_loopback() || v4.is_private() || v4.is_link_local();
            }
            v6.is_loopback() || (v6.segments()[0] & 0xffc0) == 0xfe80
        }
    }
}

#[derive(Debug)]
struct BucketState {
    rate_bps: u64,
    tokens: f64,
    last_refill: Instant,
}

impl BucketState {
    fn capacity(rate_bps: u64) -> f64 {
        ((rate_bps as f64) / 4.0).max(MIN_BURST_BYTES)
    }

    fn refill(&mut self, now: Instant) {
        let elapsed = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        self.last_refill = now;
        if self.rate_bps == 0 {
            self.tokens = MIN_BURST_BYTES;
            return;
        }
        let cap = Self::capacity(self.rate_bps);
        self.tokens = (self.tokens + (self.rate_bps as f64) * elapsed).min(cap);
    }
}

/// Shared, dynamically-reconfigurable async token-bucket limiter (`0` = unlimited).
#[derive(Clone, Debug)]
pub struct TokenBucketLimiter {
    inner: Arc<Mutex<BucketState>>,
    notify_tx: Arc<watch::Sender<u64>>,
}

impl TokenBucketLimiter {
    /// Creates a new limiter initialized with `rate_bps` bytes/sec (`0` = unlimited).
    pub fn new(rate_bps: u64) -> Self {
        let (notify_tx, _) = watch::channel(rate_bps);
        Self {
            inner: Arc::new(Mutex::new(BucketState {
                rate_bps,
                tokens: BucketState::capacity(rate_bps),
                last_refill: Instant::now(),
            })),
            notify_tx: Arc::new(notify_tx),
        }
    }

    /// Maximum accumulated burst capacity in bytes: `max(32 KiB, rate_bps / 4)`.
    pub fn burst_capacity_bytes(rate_bps: u64) -> usize {
        BucketState::capacity(rate_bps) as usize
    }

    /// Updates the rate cap in bytes/sec (`0` = unlimited), waking any waiting tasks immediately.
    pub fn set_rate_bps(&self, rate_bps: u64) {
        {
            let mut st = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let now = Instant::now();
            st.refill(now);
            st.rate_bps = rate_bps;
            let cap = BucketState::capacity(rate_bps);
            if st.tokens > cap {
                st.tokens = cap;
            }
        }
        let _ = self.notify_tx.send(rate_bps);
    }

    /// Current configured rate in bytes/sec (`0` = unlimited).
    pub fn rate_bps(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .rate_bps
    }

    /// Acquires `bytes` tokens, refilling continuously from monotonic time and sleeping in short
    /// `10–50 ms` cancellation-aware intervals when exhausted. Returns `false` if `cancel_rx`
    /// fires before tokens are acquired.
    pub async fn acquire(&self, bytes: usize, cancel_rx: &mut watch::Receiver<bool>) -> bool {
        self.acquire_inner(bytes, cancel_rx, None).await
    }

    /// Like [`Self::acquire`], but returns `true` immediately (bypassing any remaining wait)
    /// if `enforce_rx` is or becomes `false`. Returns `false` if `cancel_rx` fires.
    pub async fn acquire_while(
        &self,
        bytes: usize,
        cancel_rx: &mut watch::Receiver<bool>,
        enforce_rx: &mut watch::Receiver<bool>,
    ) -> bool {
        self.acquire_inner(bytes, cancel_rx, Some(enforce_rx)).await
    }

    async fn acquire_inner(
        &self,
        bytes: usize,
        cancel_rx: &mut watch::Receiver<bool>,
        mut enforce_rx: Option<&mut watch::Receiver<bool>>,
    ) -> bool {
        if bytes == 0 {
            return true;
        }
        if enforce_rx.as_ref().is_some_and(|rx| !*rx.borrow()) {
            return true;
        }
        let mut remaining = bytes as f64;
        let mut rate_rx = self.notify_tx.subscribe();

        while remaining > 0.0 {
            if *cancel_rx.borrow() {
                return false;
            }
            if enforce_rx.as_ref().is_some_and(|rx| !*rx.borrow()) {
                return true;
            }

            let wait_dur = {
                let mut st = self
                    .inner
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if st.rate_bps == 0 {
                    return true;
                }
                let now = Instant::now();
                st.refill(now);
                let cap = BucketState::capacity(st.rate_bps);
                let chunk = remaining.min(cap);
                if st.tokens >= chunk {
                    st.tokens -= chunk;
                    remaining -= chunk;
                    if remaining <= 0.0 {
                        return true;
                    }
                    continue;
                }
                let deficit = chunk - st.tokens;
                let secs = (deficit / (st.rate_bps as f64)).clamp(MIN_SLEEP_SECS, MAX_SLEEP_SECS);
                Duration::from_secs_f64(secs)
            };

            if let Some(ref mut enf) = enforce_rx {
                tokio::select! {
                    _ = cancel_rx.changed() => {
                        if *cancel_rx.borrow() {
                            return false;
                        }
                    }
                    _ = enf.changed() => {
                        if !*enf.borrow() {
                            return true;
                        }
                    }
                    _ = rate_rx.changed() => {
                        // Rate cap updated dynamically; re-evaluate immediately.
                    }
                    _ = tokio::time::sleep(wait_dur) => {}
                }
            } else {
                tokio::select! {
                    _ = cancel_rx.changed() => {
                        if *cancel_rx.borrow() {
                            return false;
                        }
                    }
                    _ = rate_rx.changed() => {
                        // Rate cap updated dynamically; re-evaluate immediately.
                    }
                    _ = tokio::time::sleep(wait_dur) => {}
                }
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_peer_addr_classification() {
        // Loopback
        assert!(is_local_peer_addr("127.0.0.1".parse().unwrap()));
        assert!(is_local_peer_addr("127.255.255.254".parse().unwrap()));
        assert!(is_local_peer_addr("::1".parse().unwrap()));
        assert!(is_local_peer_addr("::ffff:127.0.0.1".parse().unwrap()));

        // RFC 1918 private
        assert!(is_local_peer_addr("10.0.0.1".parse().unwrap()));
        assert!(is_local_peer_addr("10.255.255.254".parse().unwrap()));
        assert!(is_local_peer_addr("172.16.0.1".parse().unwrap()));
        assert!(is_local_peer_addr("172.31.255.254".parse().unwrap()));
        assert!(is_local_peer_addr("192.168.0.1".parse().unwrap()));
        assert!(is_local_peer_addr("192.168.255.254".parse().unwrap()));
        assert!(is_local_peer_addr("::ffff:192.168.1.42".parse().unwrap()));

        // Link-local
        assert!(is_local_peer_addr("169.254.0.1".parse().unwrap()));
        assert!(is_local_peer_addr("169.254.255.254".parse().unwrap()));
        assert!(is_local_peer_addr("fe80::1".parse().unwrap()));
        assert!(is_local_peer_addr("febf::abcd".parse().unwrap()));

        // Public / non-local
        assert!(!is_local_peer_addr("8.8.8.8".parse().unwrap()));
        assert!(!is_local_peer_addr("172.15.255.254".parse().unwrap()));
        assert!(!is_local_peer_addr("172.32.0.1".parse().unwrap()));
        assert!(!is_local_peer_addr("198.51.100.7".parse().unwrap()));
        assert!(!is_local_peer_addr("2001:db8::1".parse().unwrap()));
        assert!(!is_local_peer_addr("fe7f::1".parse().unwrap()));
        assert!(!is_local_peer_addr("fec0::1".parse().unwrap()));
        assert!(!is_local_peer_addr("::ffff:8.8.8.8".parse().unwrap()));
    }

    #[tokio::test]
    async fn unlimited_rate_returns_immediately() {
        let limiter = TokenBucketLimiter::new(0);
        let (_tx, mut cancel_rx) = watch::channel(false);
        let started = Instant::now();
        assert!(limiter.acquire(64 * 1024, &mut cancel_rx).await);
        assert!(started.elapsed() < Duration::from_millis(50));
    }

    #[tokio::test]
    async fn low_rate_cap_never_deadlocks_on_16kib_block_and_paces_chunks() {
        // 8 KiB/s (< 16 KiB block size!) with 32 KiB burst floor.
        let limiter = TokenBucketLimiter::new(8 * 1024);
        let (_tx, mut cancel_rx) = watch::channel(false);

        // Drain initial 32 KiB burst (two 16 KiB blocks).
        assert!(limiter.acquire(16 * 1024, &mut cancel_rx).await);
        assert!(limiter.acquire(16 * 1024, &mut cancel_rx).await);

        // Next 2 KiB at 8 KiB/s should take ~250ms (well above 150ms, well below 1s).
        let started = Instant::now();
        assert!(limiter.acquire(2 * 1024, &mut cancel_rx).await);
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(150) && elapsed < Duration::from_secs(1),
            "expected ~250ms pacing, got {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn burst_cap_clamps_idle_accumulation_and_paces_oversized_acquire() {
        // 200 KiB/s => burst cap is max(32 KiB, 200 KiB / 4) = 50 KiB.
        let rate_bps = 200 * 1024;
        assert_eq!(
            TokenBucketLimiter::burst_capacity_bytes(rate_bps),
            50 * 1024
        );
        assert_eq!(
            TokenBucketLimiter::burst_capacity_bytes(64 * 1024),
            32 * 1024
        );

        let limiter = TokenBucketLimiter::new(rate_bps);
        // Simulate a long idle period (10 seconds); tokens must remain capped at 50 KiB.
        {
            let mut st = limiter.inner.lock().unwrap();
            st.last_refill = Instant::now() - Duration::from_secs(10);
            st.refill(Instant::now());
            assert!((st.tokens - (50.0 * 1024.0)).abs() < 1.0);
        }

        // Acquiring 100 KiB (> 50 KiB burst cap) must consume 50 KiB burst + pace remaining 50 KiB (~250 ms).
        let (_tx, mut cancel_rx) = watch::channel(false);
        let started = Instant::now();
        assert!(limiter.acquire(100 * 1024, &mut cancel_rx).await);
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(180) && elapsed < Duration::from_secs(1),
            "expected ~250ms pacing for 100 KiB at 200 KiB/s with 50 KiB burst cap, got {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn dynamic_rate_update_wakes_blocked_acquire_immediately() {
        // Start with a very slow 1 KiB/s cap and drain the burst.
        let limiter = TokenBucketLimiter::new(1024);
        let (_tx, mut cancel_rx) = watch::channel(false);
        assert!(limiter.acquire(32 * 1024, &mut cancel_rx).await);

        let limiter_bg = limiter.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(60)).await;
            limiter_bg.set_rate_bps(0); // switch to unlimited mid-wait
        });

        let started = Instant::now();
        assert!(limiter.acquire(16 * 1024, &mut cancel_rx).await);
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "dynamic limit update should wake acquire immediately, took {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn acquire_while_bypasses_immediately_when_enforcement_disabled_mid_wait() {
        let limiter = TokenBucketLimiter::new(1024);
        let (_cancel_tx, mut cancel_rx) = watch::channel(false);
        let (enforce_tx, mut enforce_rx) = watch::channel(true);
        assert!(
            limiter
                .acquire_while(32 * 1024, &mut cancel_rx, &mut enforce_rx)
                .await
        );

        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let _ = enforce_tx.send(false);
        });

        let started = Instant::now();
        assert!(
            limiter
                .acquire_while(16 * 1024, &mut cancel_rx, &mut enforce_rx)
                .await
        );
        assert!(
            started.elapsed() < Duration::from_millis(400),
            "disabling enforcement mid-wait should return immediately, took {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn cancellation_aborts_acquire_immediately() {
        let limiter = TokenBucketLimiter::new(1024);
        let (tx, mut cancel_rx) = watch::channel(false);
        assert!(limiter.acquire(32 * 1024, &mut cancel_rx).await);

        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(40)).await;
            let _ = tx.send(true);
        });

        let started = Instant::now();
        assert!(!limiter.acquire(16 * 1024, &mut cancel_rx).await);
        assert!(started.elapsed() < Duration::from_millis(300));
    }
}
