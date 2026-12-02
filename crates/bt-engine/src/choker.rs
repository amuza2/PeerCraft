//! BEP 3 tit-for-tat (10s rechoke) and optimistic unchoke (30s rotation) peer choker.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bt_core::SpeedWindow;
use tokio::sync::watch;

/// Standard BEP 3 rechoke interval (10 seconds).
pub const RECHOKE_INTERVAL: Duration = Duration::from_secs(10);
/// Rolling rate measurement window for tit-for-tat ranking (15 seconds).
const CHOKER_RATE_WINDOW_MS: u64 = 15_000;

struct ChokerPeer {
    connected_seq: u64,
    interested: bool,
    am_choking: bool,
    down_window: SpeedWindow,
    up_window: SpeedWindow,
    choke_tx: watch::Sender<bool>,
}

/// Per-torrent BEP 3 upload-slot scheduler with tit-for-tat and optimistic unchoking.
pub struct Choker {
    peers: HashMap<SocketAddr, ChokerPeer>,
    next_seq: u64,
    optimistic_peer: Option<SocketAddr>,
    optimistic_cursor: usize,
    tick_count: u64,
    started_at: Instant,
}

impl Default for Choker {
    fn default() -> Self {
        Self::new()
    }
}

impl Choker {
    pub fn new() -> Self {
        Self {
            peers: HashMap::new(),
            next_seq: 0,
            optimistic_peer: None,
            optimistic_cursor: 0,
            tick_count: 0,
            started_at: Instant::now(),
        }
    }

    fn now_ms(&self) -> u64 {
        self.started_at.elapsed().as_millis() as u64
    }

    /// Registers a newly connected peer (initially choked) and returns a `watch::Receiver<bool>`
    /// whose value is `true` when choked and `false` when unchoked.
    pub fn register_peer(&mut self, addr: SocketAddr) -> watch::Receiver<bool> {
        if let Some(existing) = self.peers.get(&addr) {
            return existing.choke_tx.subscribe();
        }
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        let (tx, rx) = watch::channel(true);
        self.peers.insert(
            addr,
            ChokerPeer {
                connected_seq: seq,
                interested: false,
                am_choking: true,
                down_window: SpeedWindow::new(CHOKER_RATE_WINDOW_MS),
                up_window: SpeedWindow::new(CHOKER_RATE_WINDOW_MS),
                choke_tx: tx,
            },
        );
        rx
    }

    /// Removes a disconnected peer and immediately re-allocates slots if it held one.
    pub fn unregister_peer(&mut self, addr: SocketAddr, is_seeding: bool, max_slots: usize) {
        let removed = self.peers.remove(&addr);
        let was_optimistic = self.optimistic_peer == Some(addr);
        if was_optimistic {
            self.optimistic_peer = None;
        }
        if was_optimistic || removed.is_some_and(|p| !p.am_choking) {
            self.rechoke(is_seeding, max_slots, false);
        }
    }

    /// Clears all peer entries (e.g., on Stop/Pause).
    pub fn clear(&mut self) {
        for peer in self.peers.values_mut() {
            if !peer.am_choking {
                peer.am_choking = true;
                let _ = peer.choke_tx.send(true);
            }
        }
        self.peers.clear();
        self.optimistic_peer = None;
    }

    /// Records bytes received from `addr` (used for leeching tit-for-tat reciprocation).
    pub fn record_downloaded(&mut self, addr: SocketAddr, bytes: u64) {
        let now_ms = self.now_ms();
        if let Some(p) = self.peers.get_mut(&addr) {
            p.down_window.record(now_ms, bytes);
        }
    }

    /// Records bytes uploaded to `addr` (used for seeding slot ranking).
    pub fn record_uploaded(&mut self, addr: SocketAddr, bytes: u64) {
        let now_ms = self.now_ms();
        if let Some(p) = self.peers.get_mut(&addr) {
            p.up_window.record(now_ms, bytes);
        }
    }

    /// Updates a peer's `peer_interested` state and immediately re-evaluates slots
    /// so newly interested peers can be unchoked without waiting for the next 10s tick.
    pub fn set_interested(
        &mut self,
        addr: SocketAddr,
        interested: bool,
        is_seeding: bool,
        max_slots: usize,
    ) {
        let changed = if let Some(p) = self.peers.get_mut(&addr) {
            let prev = p.interested;
            p.interested = interested;
            prev != interested
        } else {
            false
        };
        if !changed {
            return;
        }
        if !interested && self.optimistic_peer == Some(addr) {
            self.optimistic_peer = None;
        }
        self.rechoke(is_seeding, max_slots, false);
    }

    /// Periodic 10-second rechoke tick; rotates the optimistic unchoke peer every 3rd tick (30s).
    pub fn on_timer_tick(&mut self, is_seeding: bool, max_slots: usize) {
        self.tick_count = self.tick_count.wrapping_add(1);
        let rotate_optimistic = self.tick_count.is_multiple_of(3);
        self.rechoke(is_seeding, max_slots, rotate_optimistic);
    }

    /// Recomputes regular + optimistic unchoke slots and signals any peer whose choke state flipped.
    pub fn rechoke(&mut self, is_seeding: bool, max_slots: usize, rotate_optimistic: bool) {
        if max_slots == 0 {
            self.optimistic_peer = None;
            for peer in self.peers.values_mut() {
                if !peer.am_choking {
                    peer.am_choking = true;
                    let _ = peer.choke_tx.send(true);
                }
            }
            return;
        }

        let now_ms = self.now_ms();
        let mut interested: Vec<(SocketAddr, u64, u64, u64)> = self
            .peers
            .iter_mut()
            .filter(|(_, p)| p.interested)
            .map(|(&addr, p)| {
                (
                    addr,
                    p.down_window.rate_bps(now_ms),
                    p.up_window.rate_bps(now_ms),
                    p.connected_seq,
                )
            })
            .collect();

        if is_seeding {
            // Seeding: prioritize highest upload rate, tie-breaking by connection order.
            interested.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.3.cmp(&b.3)));
        } else {
            // Leeching (BEP 3 tit-for-tat): prioritize highest download rate from peer.
            interested.sort_by(|a, b| {
                b.1.cmp(&a.1)
                    .then_with(|| b.2.cmp(&a.2))
                    .then_with(|| a.3.cmp(&b.3))
            });
        }

        let regular_slots = max_slots.saturating_sub(1);
        let mut desired_unchoked: HashSet<SocketAddr> = interested
            .iter()
            .take(regular_slots)
            .map(|(addr, _, _, _)| *addr)
            .collect();

        // Remaining interested peers eligible for the 1 optimistic unchoke slot.
        // Give newly connected peers (higher connected_seq) priority to bootstrap reciprocity.
        let mut remaining: Vec<(SocketAddr, u64)> = interested
            .iter()
            .filter(|(addr, _, _, _)| !desired_unchoked.contains(addr))
            .map(|(addr, _, _, seq)| (*addr, *seq))
            .collect();
        remaining.sort_by_key(|a| std::cmp::Reverse(a.1));

        let current_opt_valid = self
            .optimistic_peer
            .is_some_and(|opt| remaining.iter().any(|(a, _)| *a == opt));

        if remaining.is_empty() {
            self.optimistic_peer = None;
        } else if rotate_optimistic || !current_opt_valid {
            if rotate_optimistic && current_opt_valid {
                // Advance past the current optimistic peer so rotation picks a different peer.
                let cur = self.optimistic_peer;
                let mut picked = None;
                for step in 0..remaining.len() {
                    let idx = (self.optimistic_cursor + step) % remaining.len();
                    let cand = remaining[idx].0;
                    if Some(cand) != cur {
                        picked = Some(cand);
                        self.optimistic_cursor = (idx + 1) % remaining.len();
                        break;
                    }
                }
                self.optimistic_peer = picked.or(cur);
            } else {
                let idx = self.optimistic_cursor % remaining.len();
                self.optimistic_peer = Some(remaining[idx].0);
                self.optimistic_cursor = (idx + 1) % remaining.len();
            }
        }

        if let Some(opt) = self.optimistic_peer {
            if remaining.iter().any(|(a, _)| *a == opt) {
                desired_unchoked.insert(opt);
            }
        }

        for (&addr, peer) in &mut self.peers {
            let should_choke = !desired_unchoked.contains(&addr);
            if peer.am_choking != should_choke {
                peer.am_choking = should_choke;
                let _ = peer.choke_tx.send(should_choke);
            }
        }
    }

    #[cfg(test)]
    pub fn is_choked(&self, addr: &SocketAddr) -> Option<bool> {
        self.peers.get(addr).map(|p| p.am_choking)
    }

    #[cfg(test)]
    pub fn optimistic_peer(&self) -> Option<SocketAddr> {
        self.optimistic_peer
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, SocketAddrV4};

    fn peer_addr(port: u16) -> SocketAddr {
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port))
    }

    #[test]
    fn tit_for_tat_keeps_top_reciprocators_and_rotates_optimistic_slot() {
        let mut choker = Choker::new();
        let p1 = peer_addr(5001);
        let p2 = peer_addr(5002);
        let p3 = peer_addr(5003);
        let p4 = peer_addr(5004);

        let rx1 = choker.register_peer(p1);
        let rx2 = choker.register_peer(p2);
        let rx3 = choker.register_peer(p3);
        let rx4 = choker.register_peer(p4);

        // Give p1 and p2 high download rates to us; p3 and p4 send nothing yet.
        choker.record_downloaded(p1, 512 * 1024);
        choker.record_downloaded(p2, 256 * 1024);

        // 3 upload slots = 2 regular (p1, p2) + 1 optimistic (from {p3, p4}).
        for p in [p1, p2, p3, p4] {
            choker.set_interested(p, true, false, 3);
        }

        assert!(!*rx1.borrow(), "top reciprocator p1 must be unchoked");
        assert!(!*rx2.borrow(), "2nd reciprocator p2 must be unchoked");
        let first_opt = choker.optimistic_peer().expect("must pick optimistic peer");
        assert!(first_opt == p3 || first_opt == p4);
        let other = if first_opt == p3 { p4 } else { p3 };
        assert_eq!(choker.is_choked(&first_opt), Some(false));
        assert_eq!(choker.is_choked(&other), Some(true));

        // Tick 1 and 2 (10s, 20s) keep the same optimistic peer; tick 3 (30s) rotates it.
        choker.on_timer_tick(false, 3);
        choker.on_timer_tick(false, 3);
        assert_eq!(choker.optimistic_peer(), Some(first_opt));

        choker.on_timer_tick(false, 3);
        assert_eq!(
            choker.optimistic_peer(),
            Some(other),
            "3rd tick (30s) must rotate optimistic unchoke to previously choked peer"
        );
        assert_eq!(choker.is_choked(&other), Some(false));
        assert_eq!(choker.is_choked(&first_opt), Some(true));
        assert!(*rx3.borrow() ^ *rx4.borrow());

        // Setting max_slots = 0 chokes everyone immediately.
        choker.rechoke(false, 0, false);
        assert!(*rx1.borrow());
        assert!(*rx2.borrow());
        assert!(*rx3.borrow());
        assert!(*rx4.borrow());
    }

    #[test]
    fn optimistic_peer_disconnect_immediately_reassigns_slot() {
        let mut choker = Choker::new();
        let p1 = peer_addr(6001);
        let p2 = peer_addr(6002);
        let _rx1 = choker.register_peer(p1);
        let rx2 = choker.register_peer(p2);

        choker.set_interested(p1, true, true, 1);
        choker.set_interested(p2, true, true, 1);
        let initial_opt = choker.optimistic_peer().unwrap();
        let waiting = if initial_opt == p1 { p2 } else { p1 };
        assert_eq!(choker.is_choked(&waiting), Some(true));

        choker.unregister_peer(initial_opt, true, 1);
        assert_eq!(choker.optimistic_peer(), Some(waiting));
        assert_eq!(choker.is_choked(&waiting), Some(false));
        if waiting == p2 {
            assert!(!*rx2.borrow());
        }
    }
}
