//! `bt-engine`: Async BitTorrent coordinator orchestrating `bt-core`, `bt-net`, and `bt-storage`.
//!
//! Exposes a PhotoCraft-style handle ([`EngineHandle`]) with:
//! - an `mpsc` command channel (`EngineCommand`),
//! - a `watch` snapshot stream (`EngineSnapshot`) for `bt-ui`,
//! - a `broadcast` event stream (`EngineEvent`) for observers/tests.

pub mod choker;
pub mod geoip;
mod magnet;
pub mod rate_limit;
pub mod session;
mod stream;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bt_core::extension::{
    ExtendedHandshake, HolepunchErrorCode, HolepunchMessage, MetadataMessage, PexMessage,
    EXTENDED_HANDSHAKE_ID, LOCAL_UT_HOLEPUNCH_ID, LOCAL_UT_METADATA_ID, LOCAL_UT_PEX_ID,
    PEX_FLAG_SEED,
};
use bt_core::{
    blocks_for_piece, clamp_transfer_history_days, compute_piece_priorities, decode_peer_id,
    normalize_ip, normalize_socket_addr, sanitize_client_version, utc_day_index, AddTorrentOptions,
    BencodeValue, Bitfield, BlockSpec, EncryptionMode, EngineCommand, EngineEvent, EngineSettings,
    EngineSnapshot, FileMode, FilePriority, FileSnapshot, InfoHash, MagnetLink, Metainfo, PeerId,
    PeerMessage, PeerSnapshot, PeerState, PiecePicker, ProxyType, SpeedWindow, StreamCursor,
    TorrentPriority, TorrentProperties, TorrentSnapshot, TorrentStatus, TrackerSnapshot,
    TransferHistory, TransportMode, DEFAULT_BLOCK_SIZE,
};
use bt_net::{
    announce_counted_with_proxy, announce_with_proxy, bind_tcp_v6_only, bind_udp_v6_only,
    map_inbound_port, scrape_counted_with_proxy, unmap_inbound_port, AnnounceEvent,
    AnnounceRequest, DhtClient, LsdAnnouncement, LsdSocket, MappedPort, PeerConnError,
    PeerConnection, PeerStream, ProxyConfig, UtpMux, UtpStream, WireCounters,
    LSD_ANNOUNCE_INTERVAL, LSD_MIN_SPACING, LSD_MULTICAST_V6, LSD_PORT,
};
use bt_storage::{FilePieceStore, PieceStore};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc, oneshot, watch, Notify, Semaphore};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{interval, timeout, MissedTickBehavior};

use crate::choker::{Choker, RECHOKE_INTERVAL};
pub use crate::geoip::{
    default_geoip_search_paths, GeoIpResolver, SharedGeoIp, GEOIP_CACHE_CAPACITY,
};
use crate::magnet::{
    dedup_tracker_urls, log_event, spawn_metadata_fetcher, timestamp_hms, MetadataControl,
    MetadataFetchContext, MetadataOutcome, MetadataProgress,
};
pub use crate::rate_limit::is_local_peer_addr;
use crate::rate_limit::TokenBucketLimiter;
use crate::session::{
    load_session_state, load_settings, save_session_state, save_settings, SavedTorrent,
    SessionState,
};
use crate::stream::{spawn_stream_server, stream_url_for, StreamServerHandle};

const PIECE_BLOCK_TIMEOUT: Duration = Duration::from_secs(12);
/// Threshold above which a single iteration of the main coordinator loop logs a slow-tick warning.
const ENGINE_SLOW_TICK_WARN_THRESHOLD: Duration = Duration::from_secs(2);
/// Maximum time the coordinator waits for a synchronous session flush (e.g. on Shutdown/Reset).
const ENGINE_PERSIST_IO_TIMEOUT: Duration = Duration::from_secs(2);
/// Maximum time the coordinator waits for a blocking torrent data removal on disk.
const ENGINE_DELETE_DATA_TIMEOUT: Duration = Duration::from_secs(5);
const CHOKE_ROTATE_TIMEOUT: Duration = Duration::from_secs(15);
const FAST_CHOKE_ROTATE_TIMEOUT: Duration = Duration::from_secs(5);
const IDLE_POLL_TIMEOUT: Duration = Duration::from_secs(2);
/// How often a seeding torrent checks whether any tracker's `next_announce_at` has elapsed.
const SEEDING_REANNOUNCE_INTERVAL: Duration = Duration::from_secs(60);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(75);
const PEX_INTERVAL: Duration = Duration::from_secs(60);
const DHT_ANNOUNCE_INTERVAL: Duration = Duration::from_secs(15 * 60);
const SCRAPE_INTERVAL: Duration = Duration::from_secs(10 * 60);
const MAX_PEX_PEERS_PER_MSG: usize = 50;
/// Per-target-IP cooldown for outbound BEP 55 `ut_holepunch::Rendezvous` requests.
const HOLEPUNCH_RENDEZVOUS_COOLDOWN: Duration = Duration::from_secs(30);
/// Per-peer bounded channel depth for outbound BEP 55 `ut_holepunch` frames.
const HOLEPUNCH_OUTBOUND_QUEUE: usize = 32;
/// Per-`(introducer, target)` cooldown after an introducer replies `NotConnected`.
const HOLEPUNCH_NOT_CONNECTED_COOLDOWN: Duration = Duration::from_secs(120);
/// Sliding window duration for capping outbound BEP 55 `ut_holepunch::Rendezvous` bursts.
const HOLEPUNCH_BURST_WINDOW: Duration = Duration::from_secs(10);
/// Maximum outbound `ut_holepunch::Rendezvous` messages allowed within [`HOLEPUNCH_BURST_WINDOW`].
const HOLEPUNCH_MAX_BURST_PER_WINDOW: usize = 5;
/// Maximum tracked PEX `ut_holepunch` introducers retained per target peer.
const MAX_INTRODUCERS_PER_PEER: usize = 8;
/// Upper bound on distinct observed external IPs tracked engine-wide.
const MAX_OBSERVED_EXTERNAL_IPS: usize = 32;
const DHT_FAST_QUERY_INTERVAL: Duration = Duration::from_secs(15);
/// Minimum spacing between DHT `get_peers` lookups for a torrent that is downloading with
/// fewer than [`DHT_HEALTHY_PEER_COUNT`] connected peers.
const DHT_LOW_PEER_LOOKUP_INTERVAL: Duration = Duration::from_secs(60);
/// Minimum spacing between DHT lookups for a healthy (>= [`DHT_HEALTHY_PEER_COUNT`] peers) or
/// seeding torrent.
const DHT_HEALTHY_LOOKUP_INTERVAL: Duration = Duration::from_secs(5 * 60);
const DHT_HEALTHY_PEER_COUNT: usize = 3;
/// Floor for the periodic re-announce interval of a working tracker, regardless of the
/// advertised `interval` and whether we currently have any peers.
const TRACKER_MIN_ANNOUNCE_SECS: u64 = 300;
/// Floor for `min interval` between any two announces to the same tracker, including manual
/// **Reannounce** and start/completion events.
const TRACKER_EVENT_MIN_GAP_SECS: u64 = 60;
const DHT_WARM_NODE_THRESHOLD: usize = 16;
const KNOWN_SEEDER_COOLDOWN: Duration = Duration::from_secs(15 * 60);
const BAD_PEER_COOLDOWNS: [Duration; 2] = [
    Duration::from_secs(5 * 60),  // 1st disconnect (3 bad pieces): 5 minutes
    Duration::from_secs(30 * 60), // 2nd disconnect: 30 minutes
];
const BAD_PEER_SESSION_BAN_STRIKES: u32 = 3;

/// Per-tracker announce schedule (per torrent, keyed by normalized tracker URL).
#[derive(Debug, Clone, Copy)]
struct TrackerSchedule {
    /// When the last successful announce completed.
    last_announce_at: Instant,
    /// Earliest time a *periodic* announce may fire again.
    next_announce_at: Instant,
    /// Minimum gap before a manual/event announce may bypass `next_announce_at`
    /// (the tracker's `min interval`, never below [`TRACKER_EVENT_MIN_GAP_SECS`]).
    min_interval: Duration,
}

/// Seconds until the next periodic announce for a tracker that reported `interval` and an
/// optional `min interval`: `interval.max(min_interval.unwrap_or(300)).max(300)`.
fn tracker_next_announce_secs(interval: u64, min_interval: Option<u64>) -> u64 {
    interval
        .max(min_interval.unwrap_or(TRACKER_MIN_ANNOUNCE_SECS))
        .max(TRACKER_MIN_ANNOUNCE_SECS)
}

/// Returns `true` when `addr` is a valid, dialable peer socket address.
///
/// Rejects port `0`, unspecified addresses (`0.0.0.0` / `::`), and multicast addresses.
pub(crate) fn is_dialable_peer_addr(addr: SocketAddr) -> bool {
    let addr = normalize_socket_addr(addr);
    addr.port() != 0 && !addr.ip().is_unspecified() && !addr.ip().is_multicast()
}

/// Minimum spacing between DHT `get_peers` lookups for one torrent.
fn dht_lookup_cooldown(seeding: bool, connected_peers: usize) -> Duration {
    if seeding || connected_peers >= DHT_HEALTHY_PEER_COUNT {
        DHT_HEALTHY_LOOKUP_INTERVAL
    } else {
        DHT_LOW_PEER_LOOKUP_INTERVAL
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BadPeerPenalty {
    Cooldown(Duration),
    SessionBan,
}
const DEAD_TRACKER_BACKOFF: Duration = Duration::from_secs(15 * 60);
const DEAD_TRACKER_PERSIST_SECS: u64 = 30 * 60;
const TRANSIENT_TRACKER_RETRY_SECS: u64 = 60;
const TRACKER_ANNOUNCE_HARD_TIMEOUT: Duration = Duration::from_secs(12);
const MAX_CONCURRENT_TRACKER_ANNOUNCES: usize = 24;
const MAX_CONCURRENT_DIALS_PER_TORRENT: usize = 16;
const SESSION_AUTOSAVE_INTERVAL: Duration = Duration::from_secs(30);
const SPEED_WINDOW_MS: u64 = 3_000;
const PIPELINE_DEPTH: usize = 24;
/// Remaining unverified wanted blocks at or below which block-level endgame activates even
/// if some missing pieces are not yet in flight.
const ENDGAME_BLOCK_THRESHOLD: usize = 32;
/// Number of urgent frontier pieces starting at `StreamCursor::start_piece` eligible for
/// mini-endgame racing when a slow peer is holding up playback.
const STREAM_CURSOR_URGENT_PIECES: usize = 3;
/// Time an urgent streaming frontier piece may stay in-flight before additional fast peers
/// are allowed to race its remaining blocks (cancelling duplicates on receipt/verification).
const STREAM_CURSOR_RACE_THRESHOLD: Duration = Duration::from_secs(2);
/// Maximum concurrent peer workers allowed to race a single urgent streaming piece so
/// remaining peers keep downloading sequentially ahead.
const STREAM_CURSOR_MAX_RACE_WORKERS: usize = 3;
const MAX_UPLOAD_BLOCK_LEN: usize = 128 * 1024;
const UTP_CONNECT_TIMEOUT: Duration = Duration::from_millis(2_500);

/// Broadcast notifications for shared in-flight block assembly and block-level endgame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BlockEvent {
    /// A block was accepted into the shared `ActivePiece` for `(piece_index, attempt_id)`.
    /// Peer sessions holding an in-flight request for this block immediately send `Cancel`.
    Received {
        piece_index: u32,
        attempt_id: u64,
        begin: u32,
        length: u32,
    },
    /// The shared `ActivePiece` attempt was purged (e.g. SHA-1 mismatch or piece skipped),
    /// so any peer still working on `(piece_index, attempt_id)` aborts and cancels remaining
    /// requests immediately.
    Aborted { piece_index: u32, attempt_id: u64 },
}

/// Shared in-flight piece buffer & per-block progress enabling true block-level endgame.
struct ActivePiece {
    attempt_id: u64,
    started_at: Instant,
    blocks: Vec<BlockSpec>,
    buf: Vec<u8>,
    received: Vec<bool>,
    contributors: Vec<Option<SocketAddr>>,
    received_count: usize,
    active_workers: usize,
    /// Accepted (unverified) bytes contributed by each peer to this piece attempt so a
    /// SHA-1 mismatch or full abort rolls back every contributor cleanly.
    unverified_bytes_by_peer: HashMap<SocketAddr, u64>,
}

/// Handle returned when a peer task joins a shared `ActivePiece`.
struct JoinedPiece {
    piece_idx: u32,
    attempt_id: u64,
    blocks: Vec<BlockSpec>,
    initial_done: Vec<bool>,
    block_event_rx: broadcast::Receiver<BlockEvent>,
}

/// Result of feeding a received `PeerMessage::Piece` block into `SharedDownloadState`.
enum BlockAcceptOutcome {
    /// Block was newly accepted; piece still needs more blocks.
    Accepted { block_index: usize },
    /// Block was a late duplicate or belonged to an already-verified/aborted attempt.
    /// Bytes were already credited to download overhead (never verified payload).
    DuplicateOrStale {
        block_index: Option<usize>,
        attempt_still_active: bool,
    },
    /// Final block completed the piece and SHA-1 verification + disk write succeeded.
    PieceVerified {
        new_status: TorrentStatus,
        completed_info: Option<(String, PathBuf)>,
    },
    /// Final block completed the piece, but SHA-1 verification or disk write failed.
    /// All contributing peers have already been rolled back to overhead.
    PieceFailed {
        err: bt_storage::StorageError,
        contributors: Vec<Option<SocketAddr>>,
    },
}

enum BlockStageOutcome {
    Immediate(BlockAcceptOutcome),
    ReadyToVerify {
        piece: Box<ActivePiece>,
        store: Box<FilePieceStore>,
        disk_write_lock: Arc<Mutex<()>>,
    },
}

#[cfg(test)]
fn apply_bad_peer_ban(addr: SocketAddr, penalty: BadPeerPenalty, banned: &BannedIps) {
    if matches!(penalty, BadPeerPenalty::SessionBan) {
        lock_banned(banned).insert(normalize_ip(addr.ip()));
    }
}

fn apply_failed_piece_bans(
    outcomes: &[(SocketAddr, u32, Option<BadPeerPenalty>)],
    banned: &BannedIps,
) {
    let mut to_ban = Vec::new();
    for &(peer_addr, _, penalty) in outcomes {
        if matches!(penalty, Some(BadPeerPenalty::SessionBan)) {
            to_ban.push(normalize_ip(peer_addr.ip()));
        }
    }
    if !to_ban.is_empty() {
        let mut set = lock_banned(banned);
        for ip in to_ban {
            set.insert(ip);
        }
    }
}

type SharedRegistry = Arc<Mutex<HashMap<InfoHash, Arc<Mutex<SharedDownloadState>>>>>;
type BannedIps = Arc<Mutex<HashSet<IpAddr>>>;
type SharedSettings = Arc<Mutex<EngineSettings>>;
type SharedDht = Arc<Mutex<Option<DhtClient>>>;
type SharedGlobalConns = Arc<AtomicUsize>;
type SharedDeadTrackers = Arc<Mutex<HashMap<String, u64>>>;
type SharedBadPeerCooldowns = Arc<Mutex<HashMap<IpAddr, (u32, u64)>>>;
type SharedExternalIps = Arc<Mutex<HashSet<IpAddr>>>;
type SharedProxy = Arc<Mutex<Option<ProxyConfig>>>;
type SharedTraffic = Arc<EngineTraffic>;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct TrafficSnapshot {
    payload_down_bytes: u64,
    payload_up_bytes: u64,
    overhead_down_bytes: u64,
    overhead_up_bytes: u64,
    payload_down_rate_bps: u64,
    payload_up_rate_bps: u64,
    overhead_down_rate_bps: u64,
    overhead_up_rate_bps: u64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct HistorySnapshot {
    downloaded_bytes: u64,
    uploaded_bytes: u64,
    period_days: u32,
}

struct TransferHistoryTracker {
    ledger: TransferHistory,
    attributed_down: u64,
    attributed_up: u64,
    dirty: bool,
}

impl TransferHistoryTracker {
    fn from_session(
        buckets: BTreeMap<u64, (u64, u64)>,
        all_time_downloaded_bytes: u64,
        all_time_uploaded_bytes: u64,
    ) -> Self {
        let mut ledger = TransferHistory::from_parts(
            buckets,
            Some(all_time_downloaded_bytes),
            Some(all_time_uploaded_bytes),
        );
        ledger.prune(utc_day_index(now_unix_secs()));
        Self {
            ledger,
            attributed_down: 0,
            attributed_up: 0,
            dirty: false,
        }
    }

    fn attribute(&mut self, traffic: &EngineTraffic) -> bool {
        let (now_down, now_up) = traffic.payload_totals();
        let delta_down = now_down.saturating_sub(self.attributed_down);
        let delta_up = now_up.saturating_sub(self.attributed_up);
        self.attributed_down = now_down;
        self.attributed_up = now_up;
        if delta_down > 0 || delta_up > 0 {
            self.ledger
                .record(utc_day_index(now_unix_secs()), delta_down, delta_up);
            self.dirty = true;
            true
        } else {
            false
        }
    }

    fn reset(&mut self, traffic: &EngineTraffic) {
        let (now_down, now_up) = traffic.payload_totals();
        self.attributed_down = now_down;
        self.attributed_up = now_up;
        self.ledger.clear();
        self.dirty = true;
    }

    fn snapshot(&self, settings: &SharedSettings) -> HistorySnapshot {
        let period_days =
            clamp_transfer_history_days(lock_settings(settings).transfer_history_days);
        let today = utc_day_index(now_unix_secs());
        let (downloaded_bytes, uploaded_bytes) = self.ledger.totals_for_period(today, period_days);
        HistorySnapshot {
            downloaded_bytes,
            uploaded_bytes,
            period_days,
        }
    }
}

/// Rolling sliding-window speed meter supporting per-piece rollback if SHA-1 verification fails.
#[derive(Debug, Clone)]
struct RollbackSpeedWindow<K: Copy + Eq> {
    window_ms: u64,
    samples: VecDeque<(u64, Option<K>, u64)>,
    total_bytes: u64,
}

impl<K: Copy + Eq> RollbackSpeedWindow<K> {
    fn new(window_ms: u64) -> Self {
        Self {
            window_ms: window_ms.max(1_000),
            samples: VecDeque::new(),
            total_bytes: 0,
        }
    }

    #[cfg(test)]
    fn record(&mut self, now_ms: u64, bytes: u64) {
        self.evict_old(now_ms);
        if bytes > 0 {
            self.samples.push_back((now_ms, None, bytes));
            self.total_bytes = self.total_bytes.saturating_add(bytes);
        }
    }

    fn record_tagged(&mut self, now_ms: u64, key: K, bytes: u64) {
        self.evict_old(now_ms);
        if bytes > 0 {
            self.samples.push_back((now_ms, Some(key), bytes));
            self.total_bytes = self.total_bytes.saturating_add(bytes);
        }
    }

    fn rollback(&mut self, key: K) -> u64 {
        let mut removed = 0u64;
        self.samples.retain(|&(_, tag, bytes)| {
            if tag == Some(key) {
                removed = removed.saturating_add(bytes);
                false
            } else {
                true
            }
        });
        self.total_bytes = self.total_bytes.saturating_sub(removed);
        removed
    }

    fn rate_bps(&mut self, now_ms: u64) -> u64 {
        self.evict_old(now_ms);
        if self.total_bytes == 0 {
            return 0;
        }
        self.total_bytes.saturating_mul(1_000) / self.window_ms
    }

    fn reset(&mut self) {
        self.samples.clear();
        self.total_bytes = 0;
    }

    fn evict_old(&mut self, now_ms: u64) {
        let Some(cutoff) = now_ms.checked_sub(self.window_ms) else {
            return;
        };
        while let Some(&(ts, _, bytes)) = self.samples.front() {
            if ts <= cutoff {
                self.samples.pop_front();
                self.total_bytes = self.total_bytes.saturating_sub(bytes);
            } else {
                break;
            }
        }
    }
}

struct TrafficWindows {
    payload_down: RollbackSpeedWindow<(InfoHash, u32, SocketAddr)>,
    payload_up: SpeedWindow,
    raw_piece_rx: SpeedWindow,
    overhead_down: SpeedWindow,
    overhead_up: SpeedWindow,
}

/// Engine-wide payload vs. wire overhead traffic accounting.
///
/// Cumulative `payload_down_bytes` is incremented strictly once a downloaded piece
/// passes SHA-1 verification (`payload_up_bytes` on uploaded `PeerMessage::Piece`
/// block payloads), while live `payload_down_rate_bps` meters accepted `16 KiB`
/// piece blocks continuously (rolling back any piece that fails SHA-1 into
/// `overhead_down_bytes` / `overhead_down_rate_bps`) so large 2–4 MiB pieces report
/// steady real-time speed without multi-megabyte spikes.
struct EngineTraffic {
    wire_counters: Arc<WireCounters>,
    payload_down_bytes: AtomicU64,
    payload_up_bytes: AtomicU64,
    overhead_down_bytes: AtomicU64,
    overhead_up_bytes: AtomicU64,
    windows: Mutex<TrafficWindows>,
    started_at: Instant,
}

impl EngineTraffic {
    fn new() -> Self {
        Self {
            wire_counters: Arc::new(WireCounters::new()),
            payload_down_bytes: AtomicU64::new(0),
            payload_up_bytes: AtomicU64::new(0),
            overhead_down_bytes: AtomicU64::new(0),
            overhead_up_bytes: AtomicU64::new(0),
            windows: Mutex::new(TrafficWindows {
                payload_down: RollbackSpeedWindow::new(SPEED_WINDOW_MS),
                payload_up: SpeedWindow::new(SPEED_WINDOW_MS),
                raw_piece_rx: SpeedWindow::new(SPEED_WINDOW_MS),
                overhead_down: SpeedWindow::new(SPEED_WINDOW_MS),
                overhead_up: SpeedWindow::new(SPEED_WINDOW_MS),
            }),
            started_at: Instant::now(),
        }
    }

    fn wire(&self) -> Arc<WireCounters> {
        Arc::clone(&self.wire_counters)
    }

    fn wire_ref(&self) -> &WireCounters {
        &self.wire_counters
    }

    fn payload_totals(&self) -> (u64, u64) {
        (
            self.payload_down_bytes.load(Ordering::Relaxed),
            self.payload_up_bytes.load(Ordering::Relaxed),
        )
    }

    fn now_ms(&self) -> u64 {
        self.started_at.elapsed().as_millis() as u64
    }

    fn lock_windows(&self) -> std::sync::MutexGuard<'_, TrafficWindows> {
        self.windows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    #[cfg(test)]
    fn record_payload_down(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        self.payload_down_bytes.fetch_add(bytes, Ordering::Relaxed);
        let now_ms = self.now_ms();
        self.lock_windows().payload_down.record(now_ms, bytes);
    }

    /// Records an accepted `16 KiB` piece block immediately into the rolling payload download
    /// rate window so large pieces meter smoothly without waiting for full-piece SHA-1 finish.
    fn record_accepted_block_down(
        &self,
        info_hash: InfoHash,
        piece_index: u32,
        addr: SocketAddr,
        bytes: u64,
    ) {
        if bytes == 0 {
            return;
        }
        let now_ms = self.now_ms();
        self.lock_windows().payload_down.record_tagged(
            now_ms,
            (info_hash, piece_index, addr),
            bytes,
        );
    }

    /// Commits cumulative verified `payload_down_bytes` after SHA-1 passes (block-level
    /// samples are already reflected in the rolling `payload_down` rate window).
    fn commit_verified_piece_down(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        self.payload_down_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Rolls back unverified block samples for a failed/aborted/duplicate piece from the
    /// payload download rate window and reclassifies those bytes as download overhead.
    fn rollback_failed_piece_down(
        &self,
        info_hash: InfoHash,
        piece_index: u32,
        addr: SocketAddr,
        bytes: u64,
    ) {
        let now_ms = self.now_ms();
        let mut w = self.lock_windows();
        let rolled = w.payload_down.rollback((info_hash, piece_index, addr));
        let oh_rate_bytes = rolled.max(bytes);
        if bytes > 0 {
            self.overhead_down_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
        if oh_rate_bytes > 0 {
            w.overhead_down.record(now_ms, oh_rate_bytes);
        }
    }

    fn record_payload_up(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        self.payload_up_bytes.fetch_add(bytes, Ordering::Relaxed);
        let now_ms = self.now_ms();
        self.lock_windows().payload_up.record(now_ms, bytes);
    }

    #[cfg(test)]
    fn record_raw_piece_rx(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let now_ms = self.now_ms();
        self.lock_windows().raw_piece_rx.record(now_ms, bytes);
    }

    #[cfg(test)]
    fn record_rejected_piece_rx(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        // Rate for these raw socket bytes is already tracked in `raw_piece_rx`;
        // credit only the cumulative overhead byte counter here to avoid double-counting rate.
        self.overhead_down_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    fn record_overhead_rx(&self, bytes: u64) {
        self.wire_counters.record_rx(bytes);
    }

    fn sample(&self, dht: &SharedDht) -> TrafficSnapshot {
        let (mut rx_overhead, mut tx_overhead) = self.wire_counters.take();
        if let Some(client) = lock_dht(dht).as_ref() {
            let (dht_rx, dht_tx) = client.take_wire_bytes();
            rx_overhead = rx_overhead.saturating_add(dht_rx);
            tx_overhead = tx_overhead.saturating_add(dht_tx);
        }
        let overhead_down_bytes = if rx_overhead > 0 {
            self.overhead_down_bytes
                .fetch_add(rx_overhead, Ordering::Relaxed)
                .saturating_add(rx_overhead)
        } else {
            self.overhead_down_bytes.load(Ordering::Relaxed)
        };
        let overhead_up_bytes = if tx_overhead > 0 {
            self.overhead_up_bytes
                .fetch_add(tx_overhead, Ordering::Relaxed)
                .saturating_add(tx_overhead)
        } else {
            self.overhead_up_bytes.load(Ordering::Relaxed)
        };
        let now_ms = self.now_ms();
        let mut w = self.lock_windows();
        if rx_overhead > 0 {
            w.overhead_down.record(now_ms, rx_overhead);
        }
        if tx_overhead > 0 {
            w.overhead_up.record(now_ms, tx_overhead);
        }
        let payload_down_rate_bps = w.payload_down.rate_bps(now_ms);
        let unverified_piece_rate_bps = w
            .raw_piece_rx
            .rate_bps(now_ms)
            .saturating_sub(payload_down_rate_bps);
        let overhead_down_rate_bps = w
            .overhead_down
            .rate_bps(now_ms)
            .saturating_add(unverified_piece_rate_bps);
        TrafficSnapshot {
            payload_down_bytes: self.payload_down_bytes.load(Ordering::Relaxed),
            payload_up_bytes: self.payload_up_bytes.load(Ordering::Relaxed),
            overhead_down_bytes,
            overhead_up_bytes,
            payload_down_rate_bps,
            payload_up_rate_bps: w.payload_up.rate_bps(now_ms),
            overhead_down_rate_bps,
            overhead_up_rate_bps: w.overhead_up.rate_bps(now_ms),
        }
    }
}

/// Engine-wide shared connection counter, tracker semaphore, dead-tracker backoff table,
/// global token-bucket bandwidth limiters, and traffic accounting counters.
#[derive(Clone)]
struct EngineResources {
    global_conns: SharedGlobalConns,
    tracker_sem: Arc<Semaphore>,
    dead_trackers: SharedDeadTrackers,
    bad_peer_cooldowns: SharedBadPeerCooldowns,
    down_limiter: TokenBucketLimiter,
    up_limiter: TokenBucketLimiter,
    /// Live broadcast of `EngineSettings::limit_local_peer_bandwidth` so local peers waiting
    /// on a global limiter wake immediately when local bandwidth limiting is disabled.
    local_limit_tx: Arc<watch::Sender<bool>>,
    /// Live broadcast of effective [`TransportMode`] so active inbound and outbound peer sessions
    /// wake immediately and close if their transport violates an updated policy.
    transport_mode_tx: Arc<watch::Sender<TransportMode>>,
    traffic: SharedTraffic,
    lsd_announce_tx: mpsc::Sender<InfoHash>,
    utp_mux: Option<UtpMux>,
    observed_external_ips: SharedExternalIps,
    listen_port: u16,
    listen_port_v6: Option<u16>,
    proxy: SharedProxy,
    geoip: SharedGeoIp,
}

/// RAII guard for engine-wide active peer connections (`max_global_connections`).
/// Automatically decrements the global counter on drop so disconnects/panics never leak slots.
struct GlobalConnGuard {
    counter: SharedGlobalConns,
}

impl GlobalConnGuard {
    fn try_acquire(counter: &SharedGlobalConns, max_global: usize) -> Option<Self> {
        if max_global == 0 {
            counter.fetch_add(1, Ordering::AcqRel);
            return Some(Self {
                counter: Arc::clone(counter),
            });
        }
        loop {
            let current = counter.load(Ordering::Acquire);
            if current >= max_global {
                return None;
            }
            if counter
                .compare_exchange_weak(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Some(Self {
                    counter: Arc::clone(counter),
                });
            }
        }
    }
}

impl Drop for GlobalConnGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

fn is_udp_tracker_url(url: &str) -> bool {
    url.len() >= 6 && url[..6].eq_ignore_ascii_case("udp://")
}

fn active_proxy_config(settings: &SharedSettings) -> Option<ProxyConfig> {
    ProxyConfig::from_settings(&lock_settings(settings))
}

fn udp_trackers_enabled(settings: &SharedSettings) -> bool {
    let s = lock_settings(settings);
    s.enable_udp_trackers && ProxyConfig::from_settings(&s).is_none()
}

/// Cloneable handle used by `bt-ui`, CLIs, or tests to drive [`TorrentEngine`].
#[derive(Clone)]
pub struct EngineHandle {
    cmd_tx: mpsc::Sender<EngineCommand>,
    snapshot_rx: watch::Receiver<EngineSnapshot>,
    event_tx: broadcast::Sender<EngineEvent>,
    shutdown_done_rx: watch::Receiver<bool>,
    listen_addr: Option<SocketAddr>,
    listen_addr_v6: Option<SocketAddr>,
    utp_listen_addr: Option<SocketAddr>,
    utp_listen_addr_v6: Option<SocketAddr>,
    stream_addr: Option<SocketAddr>,
    peer_id: PeerId,
    dht: SharedDht,
    registry: SharedRegistry,
    traffic: SharedTraffic,
    settings: SharedSettings,
    up_limiter: TokenBucketLimiter,
    utp_mux: Option<UtpMux>,
    geoip: SharedGeoIp,
}

impl EngineHandle {
    /// Sends a command to the background engine.
    pub async fn send(
        &self,
        cmd: EngineCommand,
    ) -> Result<(), mpsc::error::SendError<EngineCommand>> {
        self.cmd_tx.send(cmd).await
    }

    /// Non-blocking command send (convenient for UI frames).
    pub fn try_send(
        &self,
        cmd: EngineCommand,
    ) -> Result<(), mpsc::error::TrySendError<EngineCommand>> {
        self.cmd_tx.try_send(cmd)
    }

    /// Waits up to `max_wait` for the engine coordinator task to finish shutting down.
    /// Returns `true` if the coordinator exited cleanly (or had already exited), `false` on timeout.
    pub async fn wait_for_shutdown(&self, max_wait: Duration) -> bool {
        let mut rx = self.shutdown_done_rx.clone();
        if *rx.borrow() {
            return true;
        }
        timeout(max_wait, async {
            while !*rx.borrow() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .is_ok()
    }

    /// Requests engine shutdown and waits up to `max_wait` for the coordinator to flush state
    /// and exit cleanly. Safe to call repeatedly.
    pub async fn shutdown_with_timeout(&self, max_wait: Duration) -> bool {
        if *self.shutdown_done_rx.borrow() {
            return true;
        }
        let send_budget = max_wait.min(Duration::from_millis(500));
        let _ = timeout(send_budget, self.cmd_tx.send(EngineCommand::Shutdown)).await;
        self.wait_for_shutdown(max_wait).await
    }

    /// Removes a torrent from the engine, optionally deleting its downloaded files from disk.
    pub async fn remove_torrent_with_files(
        &self,
        info_hash: InfoHash,
        delete_files: bool,
    ) -> Result<(), mpsc::error::SendError<EngineCommand>> {
        self.send(EngineCommand::Remove {
            info_hash,
            delete_files,
        })
        .await
    }

    /// Returns a `watch` receiver for the latest [`EngineSnapshot`].
    pub fn snapshots(&self) -> watch::Receiver<EngineSnapshot> {
        self.snapshot_rx.clone()
    }

    /// Returns the most recent [`EngineSnapshot`].
    pub fn current_snapshot(&self) -> EngineSnapshot {
        self.snapshot_rx.borrow().clone()
    }

    /// Subscribes to [`EngineEvent`] notifications.
    pub fn subscribe_events(&self) -> broadcast::Receiver<EngineEvent> {
        self.event_tx.subscribe()
    }

    /// Returns the bound IPv4 TCP listener address for inbound seeding connections, if bound.
    pub const fn listen_addr(&self) -> Option<SocketAddr> {
        self.listen_addr
    }

    /// Returns the bound IPv6 (`[::]`) TCP listener address for inbound seeding connections, if bound.
    pub const fn listen_addr_v6(&self) -> Option<SocketAddr> {
        self.listen_addr_v6
    }

    /// Returns the bound IPv4 UDP listener address for BEP 29 uTP peer connections, if bound.
    pub const fn utp_listen_addr(&self) -> Option<SocketAddr> {
        self.utp_listen_addr
    }

    /// Returns the bound IPv6 (`[::]`) UDP listener address for BEP 29 uTP peer connections, if bound.
    pub const fn utp_listen_addr_v6(&self) -> Option<SocketAddr> {
        self.utp_listen_addr_v6
    }

    /// Returns the bound loopback (`127.0.0.1:<port>`) HTTP range streaming server address, if bound.
    pub const fn stream_addr(&self) -> Option<SocketAddr> {
        self.stream_addr
    }

    /// Activates streaming prioritization for `(info_hash, file_index)` and returns its local HTTP URL.
    pub async fn start_stream(
        &self,
        info_hash: InfoHash,
        file_index: usize,
    ) -> Result<String, String> {
        let (reply_tx, reply_rx) = std::sync::mpsc::channel();
        self.send(EngineCommand::StartStream {
            info_hash,
            file_index,
            reply: reply_tx,
        })
        .await
        .map_err(|err| format!("engine unavailable: {err}"))?;
        tokio::task::spawn_blocking(move || reply_rx.recv_timeout(Duration::from_secs(5)))
            .await
            .map_err(|err| format!("stream setup task failed: {err}"))?
            .map_err(|err| format!("stream setup timed out: {err}"))?
    }

    /// Stops streaming prioritization for `info_hash`.
    pub async fn stop_stream(
        &self,
        info_hash: InfoHash,
    ) -> Result<(), mpsc::error::SendError<EngineCommand>> {
        self.send(EngineCommand::StopStream { info_hash }).await
    }

    /// Replaces the engine's active BEP 5 DHT client (useful for custom bootstrap or tests).
    pub fn set_dht_client(&self, client: Option<DhtClient>) {
        *lock_dht(&self.dht) = client;
    }

    /// Returns the live effective global upload cap in bytes/sec (`0` = unlimited),
    /// reflecting `alt_upload_when_not_downloading` / `alt_upload_kbps` transitions.
    pub fn effective_upload_rate_limit_bps(&self) -> u64 {
        self.up_limiter.rate_bps()
    }

    /// Builds a BEP 53 magnet URI for `info_hash` using its live name and tracker list
    /// (including manually added trackers).
    pub fn torrent_magnet_uri(&self, info_hash: InfoHash) -> Option<String> {
        if let Some(shared) = lock_registry(&self.registry).get(&info_hash).cloned() {
            let st = lock_state(&shared);
            let trackers: Vec<String> = st.trackers.iter().map(|t| t.url.clone()).collect();
            return Some(bt_core::build_magnet_uri(
                info_hash.as_bytes(),
                &st.meta.info.name,
                &trackers,
            ));
        }
        let snap = self.current_snapshot();
        let t = snap.torrents.iter().find(|t| t.info_hash == info_hash)?;
        let trackers: Vec<String> = t.trackers.iter().map(|tr| tr.url.clone()).collect();
        Some(bt_core::build_magnet_uri(
            info_hash.as_bytes(),
            &t.name,
            &trackers,
        ))
    }

    /// Exports a canonical bencoded `.torrent` file for `info_hash` using its exact `raw_info`
    /// bytes and live tracker list. Returns `None` if metadata has not been resolved yet.
    pub fn export_torrent_bytes(&self, info_hash: InfoHash) -> Option<Vec<u8>> {
        let shared = lock_registry(&self.registry).get(&info_hash).cloned()?;
        let st = lock_state(&shared);
        let trackers: Vec<String> = st.trackers.iter().map(|t| t.url.clone()).collect();
        bt_core::export_torrent_bytes(&st.meta.raw_info, &trackers).ok()
    }

    /// Starts a background BEP 10/9 metadata preview for a magnet URI without adding
    /// the torrent or downloading any payload pieces. Returns `(Metainfo, raw_info_bytes)`.
    pub fn preview_magnet(
        &self,
        uri: String,
    ) -> oneshot::Receiver<Result<(Metainfo, Vec<u8>), String>> {
        let (tx, rx) = oneshot::channel();
        let peer_id = self.peer_id;
        let port = self
            .listen_addr
            .or(self.listen_addr_v6)
            .map_or(6881, |a| a.port());
        let enable_dht_new = lock_settings(&self.settings).enable_dht_new_torrents;
        let dht = Arc::clone(&self.dht);
        let settings = Arc::clone(&self.settings);
        let utp_mux = self.utp_mux.clone();
        let wire_counters = self.traffic.wire();
        let geoip = Arc::clone(&self.geoip);
        let event_tx = self.event_tx.clone();
        tokio::spawn(async move {
            let res = match MagnetLink::parse(&uri) {
                Ok(magnet) => {
                    magnet::fetch(
                        MetadataFetchContext {
                            info_hash: magnet.info_hash,
                            trackers: magnet.trackers,
                            torrent_enable_dht: enable_dht_new,
                            peer_id,
                            listen_port: port,
                            dht,
                            settings,
                            utp_mux,
                            wire_counters,
                            geoip,
                        },
                        &event_tx,
                    )
                    .await
                }
                Err(err) => Err(err.to_string()),
            };
            let _ = tx.send(res);
        });
        rx
    }
}

struct HolepunchPeerEntry {
    session_id: u64,
    tx: mpsc::Sender<HolepunchMessage>,
    ut_holepunch_id: Option<u8>,
}

type SharedMappedPort = Arc<Mutex<Option<MappedPort>>>;

fn lock_mapped_port(mapped: &SharedMappedPort) -> std::sync::MutexGuard<'_, Option<MappedPort>> {
    mapped
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

struct ManagedTorrent {
    snapshot: TorrentSnapshot,
    desired_status: TorrentStatus,
    torrent_bytes: Option<Vec<u8>>,
    magnet_uri: Option<String>,
    download_dir: PathBuf,
    magnet_trackers: Vec<String>,
    selected_files: Vec<bool>,
    file_priorities: Vec<FilePriority>,
    shared: Option<Arc<Mutex<SharedDownloadState>>>,
    task: Option<JoinHandle<()>>,
    metadata_ctrl_tx: Option<mpsc::UnboundedSender<MetadataControl>>,
    started_at: Instant,
}

struct SharedDownloadState {
    meta: Metainfo,
    store: FilePieceStore,
    /// Serializes per-torrent piece writes (notably `.peercraft.parts` updates) inside
    /// `spawn_blocking` without ever holding `SharedDownloadState` during SHA-1 / disk I/O.
    disk_write_lock: Arc<Mutex<()>>,
    download_dir: PathBuf,
    our_bitfield: Bitfield,
    wanted_pieces: Bitfield,
    piece_priorities: Vec<FilePriority>,
    in_flight: Bitfield,
    /// Shared per-piece block buffers for concurrent block-level endgame assembly.
    active_pieces: HashMap<u32, ActivePiece>,
    next_piece_attempt_id: u64,
    availability: Vec<u32>,
    downloaded_bytes: u64,
    /// In-flight accepted `PeerMessage::Piece` block payload bytes awaiting piece SHA-1 commit
    /// (rolled back if verification fails or the piece is aborted).
    unverified_down_bytes: u64,
    uploaded_bytes: u64,
    down_speed: RollbackSpeedWindow<(u32, SocketAddr)>,
    up_speed: SpeedWindow,
    started_at: Instant,
    seeds: usize,
    priority: TorrentPriority,
    sequential_download: bool,
    stream_cursor: Option<StreamCursor>,
    /// Refcount of active HTTP stream readers currently blocked waiting for a piece to verify.
    stream_blocked_pieces: HashMap<u32, usize>,
    status: TorrentStatus,
    desired_status: TorrentStatus,
    checked_on_disk: bool,
    properties: TorrentProperties,
    trackers: Vec<TrackerSnapshot>,
    peers: HashMap<SocketAddr, PeerSnapshot>,
    peer_down_speeds: HashMap<SocketAddr, RollbackSpeedWindow<u32>>,
    peer_up_speeds: HashMap<SocketAddr, SpeedWindow>,
    choker: Choker,
    disconnected_peers: HashSet<SocketAddr>,
    /// Peer IPs discovered via BEP 14 Local Peer Discovery (LSD), treated as local peers
    /// for `limit_local_peer_bandwidth`.
    lsd_local_peers: HashSet<IpAddr>,
    /// Monotonic session identifier so overlapping simultaneous uTP opens never clobber each other on exit.
    next_peer_session_id: u64,
    peer_session_ids: HashMap<SocketAddr, u64>,
    /// Peers currently connected via an outbound `run_peer_session` (download + seed).
    outbound_peers: HashSet<SocketAddr>,
    /// Connected peers registered for BEP 55 `ut_holepunch` signaling and relay.
    holepunch_peers: HashMap<SocketAddr, HolepunchPeerEntry>,
    /// Peer endpoints ever seen on this torrent (distinguishes `NotConnected` vs `NoSuchPeer`).
    known_peer_addrs: HashSet<SocketAddr>,
    /// Maps a PEX-discovered peer to the `ut_holepunch`-capable introducer peer(s) that advertised it.
    peer_introducers: HashMap<SocketAddr, Vec<SocketAddr>>,
    /// Per-target-IP rate-limiting timestamp for outbound `ut_holepunch::Rendezvous`.
    holepunch_last_rendezvous: HashMap<IpAddr, Instant>,
    /// Sliding-window timestamps for capping outbound `ut_holepunch::Rendezvous` burst rate.
    holepunch_recent_sends: VecDeque<Instant>,
    /// Per-`(introducer, target)` cooldown after receiving `HolepunchErrorCode::NotConnected`.
    holepunch_not_connected_cooldowns: HashMap<(SocketAddr, SocketAddr), Instant>,
    /// Engine-wide observed external IP addresses (from BEP 10 `yourip` or own `peer_id` matches).
    observed_external_ips: SharedExternalIps,
    /// Local IPv4 listening port used alongside `observed_external_ips` to filter self endpoints.
    listen_port: u16,
    /// Local IPv6 listening port (if bound on `[::]`) used alongside `observed_external_ips`.
    listen_port_v6: Option<u16>,
    /// Engine-wide active proxy configuration (kept in sync with `EngineSettings`).
    proxy: SharedProxy,
    /// Engine-wide offline GeoIP resolver with bounded lookup cache.
    geoip: SharedGeoIp,
    have_tx: broadcast::Sender<u32>,
    block_event_tx: broadcast::Sender<BlockEvent>,
    peer_feed_tx: broadcast::Sender<SocketAddr>,
    holepunch_dial_tx: broadcast::Sender<SocketAddr>,
    priority_tx: watch::Sender<u64>,
    piece_verified_tx: watch::Sender<u64>,
    last_dht_query: Option<Instant>,
    last_dht_announce: Option<Instant>,
    seeder_cooldowns: HashMap<SocketAddr, Instant>,
    /// Engine-wide persisted per-IP escalating bad-peer cooldown: `(offense_count, cooldown_until_unix_secs)`.
    bad_peer_cooldowns: SharedBadPeerCooldowns,
    /// Per-piece set of peers that contributed blocks to a failed SHA-1 verification so
    /// re-requests avoid those contributors first.
    piece_tainted_peers: HashMap<usize, HashSet<SocketAddr>>,
    /// Per-IP corrupt-piece strike count within this torrent (every 3 strikes triggers a
    /// disconnect and escalates the IP's cooldown / session ban).
    peer_corrupt_piece_strikes: HashMap<IpAddr, u32>,
    /// Per-torrent tracker failure state: `(consecutive_failures, backoff_until, last_error)`.
    tracker_failures: HashMap<String, (u32, Option<Instant>, Option<String>)>,
    /// Per-torrent, per-tracker `next_announce_at` / `min_interval` schedule (successful
    /// announces only; failures are governed by `tracker_failures` backoff).
    tracker_schedule: HashMap<String, TrackerSchedule>,
    has_waiting_peers: bool,
    global_conns: SharedGlobalConns,
    tracker_sem: Arc<Semaphore>,
    dead_trackers: SharedDeadTrackers,
    global_down_limiter: TokenBucketLimiter,
    global_up_limiter: TokenBucketLimiter,
    local_limit_tx: Arc<watch::Sender<bool>>,
    transport_mode_tx: Arc<watch::Sender<TransportMode>>,
    torrent_down_limiter: TokenBucketLimiter,
    torrent_up_limiter: TokenBucketLimiter,
    traffic: SharedTraffic,
    lsd_announce_tx: mpsc::Sender<InfoHash>,
    utp_mux: Option<UtpMux>,
    run_generation: u64,
    cancel_tx: watch::Sender<bool>,
}

impl SharedDownloadState {
    fn now_ms(&self) -> u64 {
        self.started_at.elapsed().as_millis() as u64
    }

    fn is_stopped_or_paused(&self) -> bool {
        matches!(
            self.status,
            TorrentStatus::Stopped | TorrentStatus::Paused | TorrentStatus::Queued
        )
    }

    fn is_local_peer(&self, addr: SocketAddr) -> bool {
        let ip = normalize_ip(addr.ip());
        is_local_peer_addr(ip) || self.lsd_local_peers.contains(&ip)
    }

    fn record_observed_external_ip(&self, ip: IpAddr) {
        let ip = normalize_ip(ip);
        if ip.is_unspecified() {
            return;
        }
        let mut ips = lock_external_ips(&self.observed_external_ips);
        if ips.len() < MAX_OBSERVED_EXTERNAL_IPS {
            ips.insert(ip);
        }
    }

    fn is_self_listen_port(&self, port: u16) -> bool {
        if port == 0 {
            return false;
        }
        (self.listen_port != 0 && port == self.listen_port)
            || self.listen_port_v6.is_some_and(|p| p != 0 && p == port)
            || self.utp_mux.as_ref().is_some_and(|mux| {
                mux.local_addr().port() == port
                    || mux.local_addr_v4().is_some_and(|a| a.port() == port)
                    || mux.local_addr_v6().is_some_and(|a| a.port() == port)
            })
    }

    fn is_self_endpoint(&self, addr: SocketAddr) -> bool {
        let addr = normalize_socket_addr(addr);
        self.is_self_listen_port(addr.port())
            && lock_external_ips(&self.observed_external_ips).contains(&addr.ip())
    }

    fn record_peer_introducer(&mut self, target: SocketAddr, introducer: SocketAddr) {
        let target = normalize_socket_addr(target);
        let introducer = normalize_socket_addr(introducer);
        if target == introducer {
            return;
        }
        let list = self.peer_introducers.entry(target).or_default();
        if !list.contains(&introducer) {
            if list.len() >= MAX_INTRODUCERS_PER_PEER {
                list.remove(0);
            }
            list.push(introducer);
        }
    }

    fn mark_holepunch_not_connected(&mut self, introducer: SocketAddr, target: SocketAddr) {
        let introducer = normalize_socket_addr(introducer);
        let target = normalize_socket_addr(target);
        let now = Instant::now();
        self.holepunch_not_connected_cooldowns
            .retain(|_, t| now.saturating_duration_since(*t) < HOLEPUNCH_NOT_CONNECTED_COOLDOWN);
        self.holepunch_not_connected_cooldowns
            .insert((introducer, target), now);
        // Allow prompt failover to another PEX introducer (if any) without waiting out
        // the generic per-IP rendezvous cooldown; `(introducer, target)` itself stays
        // suppressed for `HOLEPUNCH_NOT_CONNECTED_COOLDOWN`.
        self.holepunch_last_rendezvous.remove(&target.ip());
    }

    fn is_on_holepunch_not_connected_cooldown(
        &self,
        introducer: SocketAddr,
        target: SocketAddr,
    ) -> bool {
        let introducer = normalize_socket_addr(introducer);
        let target = normalize_socket_addr(target);
        self.holepunch_not_connected_cooldowns
            .get(&(introducer, target))
            .is_some_and(|t| t.elapsed() < HOLEPUNCH_NOT_CONNECTED_COOLDOWN)
    }

    fn register_peer_session(
        &mut self,
        addr: SocketAddr,
    ) -> (u64, mpsc::Receiver<HolepunchMessage>) {
        self.next_peer_session_id = self.next_peer_session_id.wrapping_add(1).max(1);
        let session_id = self.next_peer_session_id;
        let (tx, rx) = mpsc::channel(HOLEPUNCH_OUTBOUND_QUEUE);
        self.peer_session_ids.insert(addr, session_id);
        self.known_peer_addrs.insert(addr);
        self.holepunch_peers.insert(
            addr,
            HolepunchPeerEntry {
                session_id,
                tx,
                ut_holepunch_id: None,
            },
        );
        (session_id, rx)
    }

    fn unregister_peer_session(&mut self, addr: SocketAddr, session_id: u64) -> bool {
        if self.peer_session_ids.get(&addr) != Some(&session_id) {
            return false;
        }
        self.peer_session_ids.remove(&addr);
        self.peers.remove(&addr);
        self.peer_down_speeds.remove(&addr);
        self.peer_up_speeds.remove(&addr);
        if self
            .holepunch_peers
            .get(&addr)
            .is_some_and(|e| e.session_id == session_id)
        {
            self.holepunch_peers.remove(&addr);
        }
        self.peer_introducers.retain(|_, intros| {
            intros.retain(|&i| i != addr);
            !intros.is_empty()
        });
        true
    }

    fn set_peer_holepunch_id(&mut self, addr: SocketAddr, ut_holepunch_id: Option<u8>) {
        if let Some(entry) = self.holepunch_peers.get_mut(&addr) {
            entry.ut_holepunch_id = ut_holepunch_id;
        }
    }

    fn try_claim_rendezvous_slot(&mut self, ip: IpAddr) -> bool {
        let ip = normalize_ip(ip);
        let now = Instant::now();
        while self
            .holepunch_recent_sends
            .front()
            .is_some_and(|t| now.saturating_duration_since(*t) >= HOLEPUNCH_BURST_WINDOW)
        {
            self.holepunch_recent_sends.pop_front();
        }
        if self.holepunch_recent_sends.len() >= HOLEPUNCH_MAX_BURST_PER_WINDOW {
            return false;
        }
        if self
            .holepunch_last_rendezvous
            .get(&ip)
            .is_some_and(|t| now.saturating_duration_since(*t) < HOLEPUNCH_RENDEZVOUS_COOLDOWN)
        {
            return false;
        }
        self.holepunch_last_rendezvous.insert(ip, now);
        self.holepunch_recent_sends.push_back(now);
        true
    }

    fn begin_new_run(&mut self) -> u64 {
        self.run_generation = self.run_generation.wrapping_add(1).max(1);
        let (tx, _) = watch::channel(false);
        self.cancel_tx = tx;
        self.run_generation
    }

    fn cancel_current_run(&mut self) {
        self.run_generation = self.run_generation.wrapping_add(1).max(1);
        let _ = self.cancel_tx.send(true);
        self.notify_piece_state_changed();
    }

    fn notify_piece_state_changed(&self) {
        let next_rev = self.piece_verified_tx.borrow().wrapping_add(1);
        let _ = self.piece_verified_tx.send(next_rev);
    }

    fn mark_seeder_cooldown(&mut self, addr: SocketAddr) {
        self.seeder_cooldowns
            .insert(normalize_socket_addr(addr), Instant::now());
    }

    fn is_on_seeder_cooldown(&self, addr: &SocketAddr) -> bool {
        let addr = normalize_socket_addr(*addr);
        self.seeder_cooldowns
            .get(&addr)
            .is_some_and(|t| t.elapsed() < KNOWN_SEEDER_COOLDOWN)
    }

    /// Escalates a peer IP's corrupt-piece penalty:
    /// 1st disconnect -> 5m cooldown, 2nd disconnect -> 30m cooldown, 3rd+ -> permanent session ban.
    ///
    /// Callers MUST apply `BadPeerPenalty::SessionBan` to [`BannedIps`] via
    /// [`apply_bad_peer_ban`] **after** releasing `lock_state` to prevent lock-order inversions.
    fn mark_bad_peer_cooldown(&mut self, addr: SocketAddr) -> BadPeerPenalty {
        let ip = normalize_ip(addr.ip());
        let now_secs = now_unix_secs();
        let mut map = lock_bad_peer_cooldowns(&self.bad_peer_cooldowns);
        let offenses = map.get(&ip).map_or(1, |(count, _)| count.saturating_add(1));
        if offenses >= BAD_PEER_SESSION_BAN_STRIKES {
            let max_cd = BAD_PEER_COOLDOWNS[BAD_PEER_COOLDOWNS.len() - 1];
            map.insert(ip, (offenses, now_secs.saturating_add(max_cd.as_secs())));
            BadPeerPenalty::SessionBan
        } else {
            let idx = (offenses.saturating_sub(1) as usize).min(BAD_PEER_COOLDOWNS.len() - 1);
            let duration = BAD_PEER_COOLDOWNS[idx];
            map.insert(ip, (offenses, now_secs.saturating_add(duration.as_secs())));
            BadPeerPenalty::Cooldown(duration)
        }
    }

    /// Attributes a failed SHA-1 verification strictly to peers that supplied blocks for
    /// `piece_idx`, taints them for re-requests of `piece_idx`, and increments their per-IP
    /// corrupt-piece strike counters (triggering disconnect/ban every 3 bad pieces).
    ///
    /// Callers MUST apply any [`BadPeerPenalty::SessionBan`] entries via
    /// [`apply_failed_piece_bans`] **after** releasing `lock_state`.
    fn record_failed_piece_contributors(
        &mut self,
        piece_idx: usize,
        contributors: &[Option<SocketAddr>],
    ) -> Vec<(SocketAddr, u32, Option<BadPeerPenalty>)> {
        let mut unique_peers: Vec<SocketAddr> = Vec::new();
        for peer in contributors.iter().flatten() {
            if !unique_peers.contains(peer) {
                unique_peers.push(*peer);
            }
        }
        if unique_peers.is_empty() {
            return Vec::new();
        }
        {
            let tainted = self.piece_tainted_peers.entry(piece_idx).or_default();
            for &peer in &unique_peers {
                tainted.insert(peer);
            }
        }

        let mut seen_ips: HashSet<IpAddr> = HashSet::new();
        let mut outcomes = Vec::new();
        for peer in unique_peers {
            let peer = normalize_socket_addr(peer);
            let ip = peer.ip();
            if !seen_ips.insert(ip) {
                continue;
            }
            let strikes = {
                let entry = self.peer_corrupt_piece_strikes.entry(ip).or_insert(0);
                *entry = entry.saturating_add(1);
                *entry
            };
            if strikes >= 3 {
                self.peer_corrupt_piece_strikes.insert(ip, 0);
                let penalty = self.mark_bad_peer_cooldown(peer);
                outcomes.push((peer, strikes, Some(penalty)));
            } else {
                outcomes.push((peer, strikes, None));
            }
        }
        outcomes
    }

    /// Counts remaining unreceived blocks across all wanted, unverified pieces.
    fn remaining_unverified_blocks(&self) -> usize {
        let mut total = 0usize;
        for idx in 0..self.our_bitfield.num_pieces() {
            if !self.wanted_pieces.has_piece(idx) || self.our_bitfield.has_piece(idx) {
                continue;
            }
            if let Some(ap) = self.active_pieces.get(&(idx as u32)) {
                total = total.saturating_add(ap.blocks.len().saturating_sub(ap.received_count));
            } else {
                let piece_size = self.meta.piece_size(idx).unwrap_or(0);
                let blocks = piece_size.div_ceil(u64::from(DEFAULT_BLOCK_SIZE)) as usize;
                total = total.saturating_add(blocks);
            }
        }
        total
    }

    /// Returns `true` when block-level endgame is active: either every remaining missing
    /// wanted piece is already in flight, or total remaining unverified wanted blocks have
    /// dropped to or below [`ENDGAME_BLOCK_THRESHOLD`].
    fn is_in_endgame(&self) -> bool {
        let mut any_missing = false;
        let mut any_unclaimed = false;
        for idx in 0..self.our_bitfield.num_pieces() {
            if !self.wanted_pieces.has_piece(idx) || self.our_bitfield.has_piece(idx) {
                continue;
            }
            any_missing = true;
            if !self.in_flight.has_piece(idx) {
                any_unclaimed = true;
                break;
            }
        }
        if !any_missing {
            return false;
        }
        if !any_unclaimed {
            return true;
        }
        self.remaining_unverified_blocks() <= ENDGAME_BLOCK_THRESHOLD
    }

    fn active_workers_by_piece(&self) -> Vec<usize> {
        let num_pieces = self.our_bitfield.num_pieces();
        let mut active_workers = vec![0usize; num_pieces];
        for (idx, slot) in active_workers.iter_mut().enumerate() {
            if self.in_flight.has_piece(idx) {
                *slot = 1;
            }
        }
        for (&p_idx, ap) in &self.active_pieces {
            if let Some(slot) = active_workers.get_mut(p_idx as usize) {
                *slot = ap.active_workers.max(1);
            }
        }
        active_workers
    }

    /// Checks the immediate streaming playback frontier (and any piece currently blocking an
    /// active HTTP stream reader) before normal streaming selection:
    /// - If an urgent frontier piece is unclaimed and available on `candidate_bf`, returns it
    ///   immediately.
    /// - If an urgent frontier piece (or playback-blocking piece) is already in-flight and
    ///   either actively blocking playback or has been in-flight longer than
    ///   [`STREAM_CURSOR_RACE_THRESHOLD`] with fewer than [`STREAM_CURSOR_MAX_RACE_WORKERS`]
    ///   workers, returns it so a fast peer can join its shared [`ActivePiece`] and cancel
    ///   slow duplicate blocks as soon as they arrive.
    fn pick_stream_urgent_or_race_piece(
        &self,
        cursor: &StreamCursor,
        candidate_bf: &Bitfield,
        now: Instant,
    ) -> Option<u32> {
        let can_race = |p: u32, force_blocking: bool| -> bool {
            let idx = p as usize;
            if idx >= self.our_bitfield.num_pieces()
                || self.our_bitfield.has_piece(idx)
                || !candidate_bf.has_piece(idx)
            {
                return false;
            }
            let prio = self
                .piece_priorities
                .get(idx)
                .copied()
                .unwrap_or(FilePriority::Normal);
            if prio == FilePriority::Skip {
                return false;
            }
            let Some(ap) = self.active_pieces.get(&p) else {
                return false;
            };
            if ap.active_workers >= STREAM_CURSOR_MAX_RACE_WORKERS
                || ap.received_count >= ap.blocks.len()
            {
                return false;
            }
            let is_blocking =
                force_blocking || self.stream_blocked_pieces.get(&p).copied().unwrap_or(0) > 0;
            let is_slow =
                now.saturating_duration_since(ap.started_at) >= STREAM_CURSOR_RACE_THRESHOLD;
            is_blocking || is_slow
        };

        // 1. Any piece actively blocking an HTTP stream reader gets immediate priority
        //    (whether unclaimed or eligible for mini-endgame racing).
        let mut blocked: Vec<u32> = self
            .stream_blocked_pieces
            .iter()
            .filter_map(|(&p, &cnt)| (cnt > 0).then_some(p))
            .collect();
        blocked.sort_unstable();
        for p in blocked {
            let idx = p as usize;
            if idx < self.our_bitfield.num_pieces()
                && !self.our_bitfield.has_piece(idx)
                && candidate_bf.has_piece(idx)
                && self
                    .piece_priorities
                    .get(idx)
                    .copied()
                    .unwrap_or(FilePriority::Normal)
                    != FilePriority::Skip
                && (!self.in_flight.has_piece(idx) || can_race(p, true))
            {
                return Some(p);
            }
        }

        // 2. Urgent playback frontier: next `STREAM_CURSOR_URGENT_PIECES` unverified pieces
        //    starting at `start_piece` (plus unverified head/tail boundaries).
        let urgent = cursor.urgent_frontier_pieces(
            &self.our_bitfield,
            &self.piece_priorities,
            STREAM_CURSOR_URGENT_PIECES,
        );
        for p in urgent {
            let idx = p as usize;
            if !candidate_bf.has_piece(idx) {
                continue;
            }
            if !self.in_flight.has_piece(idx) || can_race(p, false) {
                return Some(p);
            }
        }

        None
    }

    /// Picks the next wanted piece for `addr`, avoiding pieces where `addr` previously
    /// contributed blocks to a failed SHA-1 verification.
    fn pick_piece_for_peer(
        &mut self,
        addr: SocketAddr,
        peer_bf: &Bitfield,
        failed_pieces_on_peer: &HashSet<usize>,
    ) -> Option<u32> {
        let mut candidate_bf = peer_bf.clone();
        for &bad_idx in failed_pieces_on_peer {
            candidate_bf.clear_piece(bad_idx);
        }
        for (&tainted_idx, peers) in &self.piece_tainted_peers {
            if peers.contains(&addr) {
                candidate_bf.clear_piece(tainted_idx);
            }
        }
        for (&p_idx, ap) in &self.active_pieces {
            if ap.received_count >= ap.blocks.len() {
                candidate_bf.clear_piece(p_idx as usize);
            }
        }
        let picked = if let Some(ref cursor) = self.stream_cursor {
            if self.is_in_endgame() {
                let active_workers = self.active_workers_by_piece();
                PiecePicker::select_streaming_endgame(
                    cursor,
                    &self.our_bitfield,
                    &candidate_bf,
                    &self.piece_priorities,
                    &active_workers,
                )
            } else {
                self.pick_stream_urgent_or_race_piece(cursor, &candidate_bf, Instant::now())
                    .or_else(|| {
                        PiecePicker::select_streaming(
                            cursor,
                            &self.our_bitfield,
                            &candidate_bf,
                            &self.in_flight,
                            &self.availability,
                            &self.piece_priorities,
                            self.sequential_download,
                        )
                    })
                    .or_else(|| {
                        let active_workers = self.active_workers_by_piece();
                        PiecePicker::select_streaming_endgame(
                            cursor,
                            &self.our_bitfield,
                            &candidate_bf,
                            &self.piece_priorities,
                            &active_workers,
                        )
                    })
            }
        } else if self.is_in_endgame() {
            let active_workers = self.active_workers_by_piece();
            PiecePicker::select_endgame_least_active(
                &self.our_bitfield,
                &candidate_bf,
                &self.piece_priorities,
                &active_workers,
            )
        } else {
            let normal = if self.sequential_download {
                PiecePicker::select_sequential_prioritized(
                    &self.our_bitfield,
                    &candidate_bf,
                    &self.in_flight,
                    &self.piece_priorities,
                )
            } else {
                PiecePicker::select_rarest_first_prioritized(
                    &self.our_bitfield,
                    &candidate_bf,
                    &self.in_flight,
                    &self.availability,
                    &self.piece_priorities,
                )
            };
            normal.or_else(|| {
                let active_workers = self.active_workers_by_piece();
                PiecePicker::select_endgame_least_active(
                    &self.our_bitfield,
                    &candidate_bf,
                    &self.piece_priorities,
                    &active_workers,
                )
            })
        };
        if let Some(idx) = picked {
            self.in_flight.set_piece(idx as usize);
        }
        picked
    }

    /// Joins (or creates) the shared `ActivePiece` for `piece_idx`, subscribing to
    /// `block_event_tx` atomically with the initial `received` bitmask snapshot.
    fn join_active_piece(&mut self, piece_idx: u32) -> Option<JoinedPiece> {
        let piece_size = self.meta.piece_size(piece_idx as usize).unwrap_or(0);
        if piece_size == 0 || self.our_bitfield.has_piece(piece_idx as usize) {
            self.in_flight.clear_piece(piece_idx as usize);
            return None;
        }
        let block_event_rx = self.block_event_tx.subscribe();
        let entry = self.active_pieces.entry(piece_idx).or_insert_with(|| {
            let attempt_id = self.next_piece_attempt_id;
            self.next_piece_attempt_id = self.next_piece_attempt_id.wrapping_add(1).max(1);
            let blocks = blocks_for_piece(piece_idx, piece_size, DEFAULT_BLOCK_SIZE);
            let num_blocks = blocks.len();
            ActivePiece {
                attempt_id,
                started_at: Instant::now(),
                blocks,
                buf: vec![0u8; piece_size as usize],
                received: vec![false; num_blocks],
                contributors: vec![None; num_blocks],
                received_count: 0,
                active_workers: 0,
                unverified_bytes_by_peer: HashMap::new(),
            }
        });
        entry.active_workers = entry.active_workers.saturating_add(1);
        self.in_flight.set_piece(piece_idx as usize);
        Some(JoinedPiece {
            piece_idx,
            attempt_id: entry.attempt_id,
            blocks: entry.blocks.clone(),
            initial_done: entry.received.clone(),
            block_event_rx,
        })
    }

    /// Atomically picks the next wanted piece for `addr` and joins its shared `ActivePiece`.
    fn pick_and_join_piece_for_peer(
        &mut self,
        addr: SocketAddr,
        peer_bf: &Bitfield,
        failed_pieces_on_peer: &HashSet<usize>,
    ) -> Option<JoinedPiece> {
        let piece_idx = self.pick_piece_for_peer(addr, peer_bf, failed_pieces_on_peer)?;
        self.join_active_piece(piece_idx)
    }

    /// Accepts a `PeerMessage::Piece` block into the shared `ActivePiece`. When the final block
    /// arrives, extracts the completed [`ActivePiece`] along with a cloned [`FilePieceStore`] so
    /// the caller can perform SHA-1 verification and disk I/O inside `spawn_blocking` **without**
    /// holding `SharedDownloadState`, then finalize via [`Self::commit_verified_piece`].
    fn accept_active_block(
        &mut self,
        info_hash: InfoHash,
        piece_idx: u32,
        attempt_id: u64,
        begin: u32,
        block: &[u8],
        addr: SocketAddr,
    ) -> BlockStageOutcome {
        let blen = block.len() as u64;
        if self.our_bitfield.has_piece(piece_idx as usize) {
            self.traffic.record_overhead_rx(blen);
            return BlockStageOutcome::Immediate(BlockAcceptOutcome::DuplicateOrStale {
                block_index: None,
                attempt_still_active: false,
            });
        }
        let Some(ap) = self.active_pieces.get_mut(&piece_idx) else {
            self.traffic.record_overhead_rx(blen);
            return BlockStageOutcome::Immediate(BlockAcceptOutcome::DuplicateOrStale {
                block_index: None,
                attempt_still_active: false,
            });
        };
        if ap.attempt_id != attempt_id {
            self.traffic.record_overhead_rx(blen);
            return BlockStageOutcome::Immediate(BlockAcceptOutcome::DuplicateOrStale {
                block_index: None,
                attempt_still_active: false,
            });
        }
        let Some((b_idx, spec)) = ap
            .blocks
            .iter()
            .enumerate()
            .find(|(_, b)| b.begin == begin && b.length as usize == block.len())
            .map(|(i, b)| (i, *b))
        else {
            self.traffic.record_overhead_rx(blen);
            return BlockStageOutcome::Immediate(BlockAcceptOutcome::DuplicateOrStale {
                block_index: None,
                attempt_still_active: true,
            });
        };
        if ap.received[b_idx] {
            self.traffic.record_overhead_rx(blen);
            return BlockStageOutcome::Immediate(BlockAcceptOutcome::DuplicateOrStale {
                block_index: Some(b_idx),
                attempt_still_active: true,
            });
        }
        let start = spec.begin as usize;
        let end = start.saturating_add(block.len());
        if end > ap.buf.len() {
            self.traffic.record_overhead_rx(blen);
            return BlockStageOutcome::Immediate(BlockAcceptOutcome::DuplicateOrStale {
                block_index: Some(b_idx),
                attempt_still_active: true,
            });
        }

        ap.buf[start..end].copy_from_slice(block);
        ap.received[b_idx] = true;
        ap.contributors[b_idx] = Some(addr);
        ap.received_count += 1;
        *ap.unverified_bytes_by_peer.entry(addr).or_insert(0) += blen;
        let completed_now = ap.received_count == ap.blocks.len();

        let _ = self.block_event_tx.send(BlockEvent::Received {
            piece_index: piece_idx,
            attempt_id,
            begin: spec.begin,
            length: spec.length,
        });
        self.record_accepted_block_down(info_hash, piece_idx, addr, blen);

        if !completed_now {
            return BlockStageOutcome::Immediate(BlockAcceptOutcome::Accepted {
                block_index: b_idx,
            });
        }

        let Some(piece) = self.active_pieces.remove(&piece_idx) else {
            return BlockStageOutcome::Immediate(BlockAcceptOutcome::DuplicateOrStale {
                block_index: Some(b_idx),
                attempt_still_active: false,
            });
        };
        self.in_flight.clear_piece(piece_idx as usize);
        BlockStageOutcome::ReadyToVerify {
            piece: Box::new(piece),
            store: Box::new(self.store.clone()),
            disk_write_lock: Arc::clone(&self.disk_write_lock),
        }
    }

    /// Commits or rolls back a piece after off-lock SHA-1 verification and disk write finish.
    fn commit_verified_piece(
        &mut self,
        info_hash: InfoHash,
        piece_idx: u32,
        attempt_id: u64,
        piece: ActivePiece,
        write_res: Result<(), bt_storage::StorageError>,
    ) -> BlockAcceptOutcome {
        let was_complete = self.is_wanted_complete();
        match write_res {
            Ok(()) => {
                let verified_len = piece.buf.len() as u64;
                let total_unverified: u64 = piece.unverified_bytes_by_peer.values().copied().sum();
                self.unverified_down_bytes =
                    self.unverified_down_bytes.saturating_sub(total_unverified);
                self.traffic.commit_verified_piece_down(verified_len);
                for (&contrib_addr, &contrib_bytes) in &piece.unverified_bytes_by_peer {
                    self.choker.record_downloaded(contrib_addr, contrib_bytes);
                }
                self.our_bitfield.set_piece(piece_idx as usize);
                let notify_priority = if let Some(ref mut cursor) = self.stream_cursor {
                    let was_cursor_or_head =
                        piece_idx == cursor.start_piece || cursor.head_pieces.contains(&piece_idx);
                    let advanced = cursor.advance_past_verified(&self.our_bitfield);
                    advanced || was_cursor_or_head
                } else {
                    false
                };
                if notify_priority {
                    let next_rev = self.priority_tx.borrow().wrapping_add(1);
                    let _ = self.priority_tx.send(next_rev);
                }
                self.notify_piece_state_changed();
                self.piece_tainted_peers.remove(&(piece_idx as usize));
                self.downloaded_bytes += verified_len;
                let _ = self.have_tx.send(piece_idx);
                let now_complete = self.is_wanted_complete() && self.wanted_pieces.count_ones() > 0;
                let new_status = if now_complete {
                    self.down_speed.reset();
                    TorrentStatus::Seeding
                } else {
                    TorrentStatus::Downloading
                };
                let completed_info = if !was_complete && now_complete {
                    Some((self.meta.info.name.clone(), self.download_dir.clone()))
                } else {
                    None
                };
                BlockAcceptOutcome::PieceVerified {
                    new_status,
                    completed_info,
                }
            }
            Err(err) => {
                for (&contrib_addr, &contrib_bytes) in &piece.unverified_bytes_by_peer {
                    self.rollback_unverified_piece_down(
                        info_hash,
                        piece_idx,
                        contrib_addr,
                        contrib_bytes,
                    );
                }
                let _ = self.block_event_tx.send(BlockEvent::Aborted {
                    piece_index: piece_idx,
                    attempt_id,
                });
                BlockAcceptOutcome::PieceFailed {
                    err,
                    contributors: piece.contributors,
                }
            }
        }
    }

    /// Synchronous helper used by unit tests to accept a block and verify inline.
    #[cfg(test)]
    fn accept_active_block_and_maybe_verify(
        &mut self,
        info_hash: InfoHash,
        piece_idx: u32,
        attempt_id: u64,
        begin: u32,
        block: &[u8],
        addr: SocketAddr,
    ) -> BlockAcceptOutcome {
        match self.accept_active_block(info_hash, piece_idx, attempt_id, begin, block, addr) {
            BlockStageOutcome::Immediate(out) => out,
            BlockStageOutcome::ReadyToVerify {
                piece,
                mut store,
                disk_write_lock: _,
            } => {
                let res = store.write_verified_piece(piece_idx as usize, &piece.buf);
                self.commit_verified_piece(info_hash, piece_idx, attempt_id, *piece, res)
            }
        }
    }

    /// Detaches a peer worker from `ActivePiece` when exiting the piece loop without
    /// completing it. If other endgame workers are still active on the same attempt, the
    /// shared buffer is preserved; if this was the last worker, the piece is released and
    /// any unverified bytes are rolled back cleanly.
    fn leave_active_piece(&mut self, info_hash: InfoHash, piece_idx: u32, attempt_id: u64) {
        let should_remove = match self.active_pieces.get_mut(&piece_idx) {
            Some(ap) if ap.attempt_id == attempt_id => {
                ap.active_workers = ap.active_workers.saturating_sub(1);
                ap.active_workers == 0
            }
            _ => false,
        };
        if should_remove {
            if let Some(piece) = self.active_pieces.remove(&piece_idx) {
                self.in_flight.clear_piece(piece_idx as usize);
                for (contrib_addr, contrib_bytes) in piece.unverified_bytes_by_peer {
                    self.rollback_unverified_piece_down(
                        info_hash,
                        piece_idx,
                        contrib_addr,
                        contrib_bytes,
                    );
                }
            }
        }
    }

    /// Records an accepted `PeerMessage::Piece` block immediately for smooth sub-piece
    /// download speed metering across the torrent row, peer row, and engine Speed graph.
    fn record_accepted_block_down(
        &mut self,
        info_hash: InfoHash,
        piece_idx: u32,
        addr: SocketAddr,
        bytes: u64,
    ) {
        if bytes == 0 {
            return;
        }
        let now_ms = self.now_ms();
        self.unverified_down_bytes = self.unverified_down_bytes.saturating_add(bytes);
        self.down_speed
            .record_tagged(now_ms, (piece_idx, addr), bytes);
        let peer_rate = {
            let win = self
                .peer_down_speeds
                .entry(addr)
                .or_insert_with(|| RollbackSpeedWindow::new(SPEED_WINDOW_MS));
            win.record_tagged(now_ms, piece_idx, bytes);
            win.rate_bps(now_ms)
        };
        if let Some(ps) = self.peers.get_mut(&addr) {
            ps.download_rate_bps = peer_rate;
        }
        self.traffic
            .record_accepted_block_down(info_hash, piece_idx, addr, bytes);
    }

    /// Rolls back in-flight sub-piece metering for a failed, aborted, or duplicate piece and
    /// reclassifies those bytes as download overhead.
    fn rollback_unverified_piece_down(
        &mut self,
        info_hash: InfoHash,
        piece_idx: u32,
        addr: SocketAddr,
        unverified_bytes: u64,
    ) {
        if unverified_bytes == 0 {
            return;
        }
        let now_ms = self.now_ms();
        self.unverified_down_bytes = self.unverified_down_bytes.saturating_sub(unverified_bytes);
        self.down_speed.rollback((piece_idx, addr));
        let peer_rate = if let Some(win) = self.peer_down_speeds.get_mut(&addr) {
            win.rollback(piece_idx);
            win.rate_bps(now_ms)
        } else {
            0
        };
        if let Some(ps) = self.peers.get_mut(&addr) {
            ps.download_rate_bps = peer_rate;
        }
        self.traffic
            .rollback_failed_piece_down(info_hash, piece_idx, addr, unverified_bytes);
    }

    fn is_on_bad_peer_cooldown(&self, addr: &SocketAddr) -> bool {
        let now_secs = now_unix_secs();
        let ip = normalize_ip(addr.ip());
        lock_bad_peer_cooldowns(&self.bad_peer_cooldowns)
            .get(&ip)
            .is_some_and(|(_, until)| now_secs < *until)
    }

    fn is_tracker_backed_off(&self, url: &str) -> bool {
        let now_secs = now_unix_secs();
        if lock_dead_trackers(&self.dead_trackers)
            .get(url)
            .is_some_and(|&until| now_secs < until)
        {
            return true;
        }
        self.tracker_failures
            .get(url)
            .and_then(|(_, until, _)| *until)
            .is_some_and(|until| Instant::now() < until)
    }

    fn remaining_tracker_backoff_secs(&self, url: &str) -> u64 {
        let mut rem = 0u64;
        let now_secs = now_unix_secs();
        if let Some(&until_secs) = lock_dead_trackers(&self.dead_trackers).get(url) {
            rem = rem.max(until_secs.saturating_sub(now_secs));
        }
        if let Some((_, Some(until), _)) = self.tracker_failures.get(url) {
            rem = rem.max(until.saturating_duration_since(Instant::now()).as_secs());
        }
        rem
    }

    fn last_tracker_error(&self, url: &str) -> Option<String> {
        self.tracker_failures
            .get(url)
            .and_then(|(_, _, err)| err.clone())
    }

    fn clear_tracker_backoff(&mut self, url: &str) {
        self.tracker_failures.remove(url);
        lock_dead_trackers(&self.dead_trackers).remove(url);
    }

    fn clear_tracker_backoffs(&mut self) {
        self.tracker_failures.clear();
        let mut dead = lock_dead_trackers(&self.dead_trackers);
        for tr in &self.trackers {
            dead.remove(&tr.url);
        }
    }

    fn record_tracker_success(&mut self, url: &str) {
        self.tracker_failures.remove(url);
        lock_dead_trackers(&self.dead_trackers).remove(url);
    }

    /// Records a successful announce for `url` and schedules the next periodic announce.
    /// Returns the number of seconds until `next_announce_at`.
    fn record_tracker_schedule(
        &mut self,
        url: &str,
        interval: u64,
        min_interval: Option<u64>,
    ) -> u64 {
        self.record_tracker_schedule_at(url, interval, min_interval, Instant::now())
    }

    fn record_tracker_schedule_at(
        &mut self,
        url: &str,
        interval: u64,
        min_interval: Option<u64>,
        now: Instant,
    ) -> u64 {
        let secs = tracker_next_announce_secs(interval, min_interval);
        self.tracker_schedule.insert(
            url.to_owned(),
            TrackerSchedule {
                last_announce_at: now,
                next_announce_at: now + Duration::from_secs(secs),
                min_interval: Duration::from_secs(
                    min_interval.unwrap_or(0).max(TRACKER_EVENT_MIN_GAP_SECS),
                ),
            },
        );
        secs
    }

    /// `true` when a *periodic* announce to `url` is due (never announced, or
    /// `next_announce_at` has elapsed).
    fn tracker_periodic_due(&self, url: &str) -> bool {
        self.tracker_periodic_due_at(url, Instant::now())
    }

    fn tracker_periodic_due_at(&self, url: &str, now: Instant) -> bool {
        self.tracker_schedule
            .get(url)
            .is_none_or(|s| now >= s.next_announce_at)
    }

    /// `true` when a manual **Reannounce** or start/completion event may bypass
    /// `next_announce_at` (respecting `min_interval.max(60s)` since the last announce).
    fn tracker_event_allowed(&self, url: &str) -> bool {
        self.tracker_event_allowed_at(url, Instant::now())
    }

    fn tracker_event_allowed_at(&self, url: &str, now: Instant) -> bool {
        self.tracker_schedule
            .get(url)
            .is_none_or(|s| now.saturating_duration_since(s.last_announce_at) >= s.min_interval)
    }

    /// Seconds until the next periodic announce for `url` (0 when unscheduled / due).
    fn tracker_remaining_secs(&self, url: &str) -> u64 {
        self.tracker_schedule.get(url).map_or(0, |s| {
            s.next_announce_at
                .saturating_duration_since(Instant::now())
                .as_secs()
        })
    }

    /// Claims the right to run a DHT `get_peers` lookup for this torrent now. Returns `false`
    /// for private torrents, when DHT is disabled for the torrent, or while the per-torrent
    /// cooldown (60 s downloading with < 3 peers, 5 min when healthy or seeding) is active.
    /// `last_dht_query` is stamped here, *before* the query is spawned, so concurrent
    /// triggers can never launch duplicate lookups.
    fn try_start_dht_lookup(&mut self) -> bool {
        self.try_start_dht_lookup_at(Instant::now())
    }

    fn try_start_dht_lookup_at(&mut self, now: Instant) -> bool {
        if !self.properties.enable_dht || self.meta.info.private {
            return false;
        }
        let seeding = self.is_wanted_complete();
        let cooldown = dht_lookup_cooldown(seeding, self.peers.len());
        if self
            .last_dht_query
            .is_some_and(|last| now.saturating_duration_since(last) < cooldown)
        {
            return false;
        }
        self.last_dht_query = Some(now);
        true
    }

    /// Records a tracker failure and returns `(should_log, entered_long_backoff)`.
    /// Transient failures are scoped per `(info_hash, tracker_url)`.
    /// Only multi-strike (>= 3) DNS/NXDOMAIN failures are persisted into the shared
    /// `dead_trackers` table; other errors back off locally per torrent after 2 failures.
    fn record_tracker_failure(&mut self, url: &str, err_msg: &str) -> (bool, bool) {
        let now = Instant::now();
        let is_dns_err = err_msg.contains("Name or service not known")
            || err_msg.contains("No address associated with hostname")
            || err_msg.contains("no resolved address")
            || err_msg.contains("failed to lookup address");
        let entry = self
            .tracker_failures
            .entry(url.to_owned())
            .or_insert((0, None, None));
        entry.0 = entry.0.saturating_add(1);
        entry.2 = Some(err_msg.to_owned());
        let threshold = if is_dns_err { 3 } else { 2 };
        if entry.0 >= threshold {
            let was_active = entry.1.is_some_and(|u| now < u);
            if was_active {
                (false, false)
            } else {
                entry.1 = Some(now + DEAD_TRACKER_BACKOFF);
                if is_dns_err {
                    let persist_until = now_unix_secs().saturating_add(DEAD_TRACKER_PERSIST_SECS);
                    lock_dead_trackers(&self.dead_trackers).insert(url.to_owned(), persist_until);
                }
                (true, true)
            }
        } else {
            entry.1 = Some(now + Duration::from_secs(TRANSIENT_TRACKER_RETRY_SECS));
            (true, false)
        }
    }

    /// Returns `true` when every wanted piece has been downloaded & verified.
    fn is_wanted_complete(&self) -> bool {
        (0..self.our_bitfield.num_pieces())
            .all(|i| !self.wanted_pieces.has_piece(i) || self.our_bitfield.has_piece(i))
    }

    /// Computes exact remaining unverified bytes across wanted pieces.
    fn wanted_remaining_bytes(&self) -> u64 {
        let num_pieces = self.our_bitfield.num_pieces();
        let mut remaining = 0u64;
        for i in 0..num_pieces {
            if self.wanted_pieces.has_piece(i) && !self.our_bitfield.has_piece(i) {
                remaining = remaining.saturating_add(self.meta.piece_size(i).unwrap_or(0));
            }
        }
        remaining
    }

    /// Computes wanted-only completion progress in `[0.0, 1.0]`.
    fn wanted_progress(&self) -> f32 {
        let num_pieces = self.our_bitfield.num_pieces();
        if num_pieces == 0 || self.meta.total_length() == 0 {
            return 1.0;
        }
        let mut wanted_total = 0u64;
        let mut wanted_done = 0u64;
        for i in 0..num_pieces {
            if self.wanted_pieces.has_piece(i) {
                let sz = self.meta.piece_size(i).unwrap_or(0);
                wanted_total = wanted_total.saturating_add(sz);
                if self.our_bitfield.has_piece(i) {
                    wanted_done = wanted_done.saturating_add(sz);
                }
            }
        }
        if wanted_total == 0 {
            0.0
        } else {
            (wanted_done as f32 / wanted_total as f32).clamp(0.0, 1.0)
        }
    }
}

/// Async BitTorrent engine coordinator.
pub struct TorrentEngine;

impl TorrentEngine {
    /// Spawns the engine without disk session persistence (ideal for tests and CLI).
    pub fn spawn(listen_port: u16) -> EngineHandle {
        Self::spawn_inner(listen_port, None, true)
    }

    /// Spawns the engine coordinator with optional session persistence at `session_path`.
    pub fn spawn_with_session(listen_port: u16, session_path: Option<PathBuf>) -> EngineHandle {
        Self::spawn_inner(listen_port, session_path, true)
    }

    /// Spawns the engine in IPv4-only mode without binding `[::]` listeners (useful for
    /// IPv4-only fallback testing and hosts without IPv6 stacks).
    pub fn spawn_ipv4_only(listen_port: u16) -> EngineHandle {
        Self::spawn_inner(listen_port, None, false)
    }

    fn spawn_inner(
        listen_port: u16,
        session_path: Option<PathBuf>,
        enable_ipv6: bool,
    ) -> EngineHandle {
        let listener = std::net::TcpListener::bind(("0.0.0.0", listen_port))
            .or_else(|_| std::net::TcpListener::bind(("0.0.0.0", 0)))
            .ok()
            .and_then(|std_listener| {
                std_listener.set_nonblocking(true).ok()?;
                TcpListener::from_std(std_listener).ok()
            });
        let listen_addr = listener.as_ref().and_then(|l| l.local_addr().ok());
        let effective_port = listen_addr.map_or(listen_port, |a| a.port());

        let (cmd_tx, mut cmd_rx) = mpsc::channel::<EngineCommand>(128);
        let (snapshot_tx, snapshot_rx) = watch::channel(EngineSnapshot::default());
        let (event_tx, _) = broadcast::channel::<EngineEvent>(256);

        let listener_v6 = if enable_ipv6 {
            match bind_tcp_v6_only(effective_port).or_else(|_| bind_tcp_v6_only(0)) {
                Ok(l) => Some(l),
                Err(err) => {
                    let _ = event_tx.send(EngineEvent::Log {
                        info_hash: None,
                        message: format!(
                            "[{}] [net] IPv6 TCP listener unavailable (falling back to IPv4-only): {err}",
                            magnet::timestamp_hms()
                        ),
                    });
                    None
                }
            }
        } else {
            None
        };
        let listen_addr_v6 = listener_v6.as_ref().and_then(|l| l.local_addr().ok());
        let listen_port_v6 = listen_addr_v6.map(|a| a.port());

        let peer_id = generate_peer_id();
        let event_tx_bg = event_tx.clone();
        let registry: SharedRegistry = Arc::new(Mutex::new(HashMap::new()));
        let banned_ips: BannedIps = Arc::new(Mutex::new(HashSet::new()));
        let settings_path = session_path
            .as_ref()
            .map(|p| p.with_file_name("settings.bencode"));
        let initial_settings = settings_path
            .as_ref()
            .map(|p| load_settings(p))
            .unwrap_or_default();
        snapshot_tx.send_modify(|s| {
            s.history_period_days =
                clamp_transfer_history_days(initial_settings.transfer_history_days);
        });
        let traffic = Arc::new(EngineTraffic::new());
        let (utp_mux, utp_accept_rx, utp_listen_addr, utp_listen_addr_v6) =
            match std::net::UdpSocket::bind(("0.0.0.0", effective_port))
                .or_else(|_| std::net::UdpSocket::bind(("0.0.0.0", 0)))
                .and_then(|std_udp| {
                    std_udp.set_nonblocking(true)?;
                    let udp_v4 = tokio::net::UdpSocket::from_std(std_udp)?;
                    let v4_port = udp_v4.local_addr().ok().map_or(effective_port, |a| a.port());
                    let udp_v6 = if enable_ipv6 {
                        match bind_udp_v6_only(v4_port).or_else(|_| bind_udp_v6_only(0)) {
                            Ok(s6) => Some(Arc::new(s6)),
                            Err(err) => {
                                let _ = event_tx.send(EngineEvent::Log {
                                    info_hash: None,
                                    message: format!(
                                        "[{}] [utp] IPv6 UDP socket unavailable (IPv4-only uTP): {err}",
                                        magnet::timestamp_hms()
                                    ),
                                });
                                None
                            }
                        }
                    } else {
                        None
                    };
                    UtpMux::from_dual_sockets(Some(Arc::new(udp_v4)), udp_v6, Some(traffic.wire()), None)
                }) {
                Ok((mux, accept_rx)) => {
                    let bound_v4 = mux.local_addr_v4().or(Some(mux.local_addr()));
                    let bound_v6 = mux.local_addr_v6();
                    let label = match (bound_v4, bound_v6) {
                        (Some(v4), Some(v6)) => format!("{v4} and {v6} (dual-stack BEP 29 uTP)"),
                        (Some(v4), None) => format!("{v4} (BEP 29 uTP)"),
                        (None, Some(v6)) => format!("{v6} (BEP 29 uTP)"),
                        (None, None) => format!("{} (BEP 29 uTP)", mux.local_addr()),
                    };
                    let _ = event_tx.send(EngineEvent::Log {
                        info_hash: None,
                        message: format!(
                            "[{}] [utp] listening on {label}",
                            magnet::timestamp_hms()
                        ),
                    });
                    (Some(mux), Some(accept_rx), bound_v4, bound_v6)
                }
                Err(err) => {
                    let _ = event_tx.send(EngineEvent::Log {
                        info_hash: None,
                        message: format!(
                            "[{}] [utp] failed to bind UDP socket on port {effective_port}: {err}",
                            magnet::timestamp_hms()
                        ),
                    });
                    (None, None, None, None)
                }
            };

        let initial_proxy = ProxyConfig::from_settings(&initial_settings);
        if let Some(ref p) = initial_proxy {
            let _ = event_tx.send(EngineEvent::Log {
                info_hash: None,
                message: format!(
                    "[{}] [proxy] active: {} (UDP/DHT/LSD/uTP/holepunch/portmap suppressed)",
                    magnet::timestamp_hms(),
                    p.summary()
                ),
            });
        } else if initial_settings.proxy_type != ProxyType::None {
            let _ = event_tx.send(EngineEvent::Log {
                info_hash: None,
                message: format!(
                    "[{}] [proxy] ignored invalid proxy settings (empty host or port 0)",
                    magnet::timestamp_hms()
                ),
            });
        }

        let initial_effective_transport = effective_transport_mode(&initial_settings);
        if let Some(ref mux) = utp_mux {
            mux.set_accept_inbound(transport_allowed(initial_effective_transport, true));
        }
        let (lsd_announce_tx, lsd_announce_rx) = mpsc::channel::<InfoHash>(128);
        let (local_limit_tx, _) = watch::channel(initial_settings.limit_local_peer_bandwidth);
        let (transport_mode_tx, _) = watch::channel(initial_effective_transport);
        let geoip: SharedGeoIp = Arc::new(GeoIpResolver::load_default(session_path.as_deref()));
        if let Some(msg) = geoip.startup_log_message() {
            let _ = event_tx.send(EngineEvent::Log {
                info_hash: None,
                message: format!("[{}] {msg}", magnet::timestamp_hms()),
            });
        }
        let engine_res = EngineResources {
            global_conns: Arc::new(AtomicUsize::new(0)),
            tracker_sem: Arc::new(Semaphore::new(MAX_CONCURRENT_TRACKER_ANNOUNCES)),
            dead_trackers: Arc::new(Mutex::new(HashMap::new())),
            bad_peer_cooldowns: Arc::new(Mutex::new(HashMap::new())),
            down_limiter: TokenBucketLimiter::new(
                initial_settings.max_download_kbps.saturating_mul(1024),
            ),
            up_limiter: TokenBucketLimiter::new(
                initial_settings
                    .effective_upload_kbps(false)
                    .saturating_mul(1024),
            ),
            local_limit_tx: Arc::new(local_limit_tx),
            transport_mode_tx: Arc::new(transport_mode_tx),
            traffic,
            lsd_announce_tx,
            utp_mux,
            observed_external_ips: Arc::new(Mutex::new(HashSet::new())),
            listen_port: effective_port,
            listen_port_v6,
            proxy: Arc::new(Mutex::new(initial_proxy.clone())),
            geoip,
        };
        let shared_settings: SharedSettings = Arc::new(Mutex::new(initial_settings));

        let (internal_tx, mut internal_rx) = mpsc::channel::<InternalUpdate>(256);

        let active_port_map: SharedMappedPort = Arc::new(Mutex::new(None));

        // Spawn incoming TCP listener for seeding
        let inbound_v4_task = if let Some(tcp_listener) = listener {
            let reg_in = Arc::clone(&registry);
            let banned_in = Arc::clone(&banned_ips);
            let settings_in = Arc::clone(&shared_settings);
            let global_conns_in = Arc::clone(&engine_res.global_conns);
            let traffic_in = Arc::clone(&engine_res.traffic);
            let internal_in = internal_tx.clone();
            let event_in = event_tx.clone();
            let handle = tokio::spawn(async move {
                run_inbound_listener(
                    tcp_listener,
                    peer_id,
                    reg_in,
                    banned_in,
                    settings_in,
                    global_conns_in,
                    traffic_in,
                    internal_in,
                    event_in,
                )
                .await;
            });

            // Trigger UPnP / NAT-PMP TCP + UDP port mapping on real app startup (suppressed under proxy)
            if session_path.is_some() && initial_proxy.is_none() {
                let (upnp, nat_pmp) = {
                    let s = lock_settings(&shared_settings);
                    (s.enable_upnp, s.enable_nat_pmp)
                };
                spawn_port_mapping(
                    effective_port,
                    upnp,
                    nat_pmp,
                    Arc::clone(&active_port_map),
                    event_tx.clone(),
                );
            }
            Some(handle)
        } else {
            None
        };

        // Spawn paired IPv6 (`[::]`) incoming TCP listener alongside IPv4
        let inbound_v6_task = listener_v6.map(|tcp_listener_v6| {
            let reg_in = Arc::clone(&registry);
            let banned_in = Arc::clone(&banned_ips);
            let settings_in = Arc::clone(&shared_settings);
            let global_conns_in = Arc::clone(&engine_res.global_conns);
            let traffic_in = Arc::clone(&engine_res.traffic);
            let internal_in = internal_tx.clone();
            let event_in = event_tx.clone();
            tokio::spawn(async move {
                run_inbound_listener(
                    tcp_listener_v6,
                    peer_id,
                    reg_in,
                    banned_in,
                    settings_in,
                    global_conns_in,
                    traffic_in,
                    internal_in,
                    event_in,
                )
                .await;
            })
        });

        // Spawn incoming BEP 29 uTP listener alongside TCP
        let utp_accept_task = utp_accept_rx.map(|accept_rx| {
            let reg_in = Arc::clone(&registry);
            let banned_in = Arc::clone(&banned_ips);
            let settings_in = Arc::clone(&shared_settings);
            let global_conns_in = Arc::clone(&engine_res.global_conns);
            let traffic_in = Arc::clone(&engine_res.traffic);
            let internal_in = internal_tx.clone();
            let event_in = event_tx.clone();
            tokio::spawn(async move {
                run_inbound_utp_listener(
                    accept_rx,
                    peer_id,
                    reg_in,
                    banned_in,
                    settings_in,
                    global_conns_in,
                    traffic_in,
                    internal_in,
                    event_in,
                )
                .await;
            })
        });

        let lsd_task = tokio::spawn(run_lsd_service(
            effective_port,
            lsd_announce_rx,
            Arc::clone(&registry),
            Arc::clone(&banned_ips),
            Arc::clone(&shared_settings),
            Arc::clone(&engine_res.traffic),
            event_tx.clone(),
        ));

        let stream_server = spawn_stream_server(Arc::clone(&registry), snapshot_rx.clone());
        let stream_addr = stream_server.as_ref().map(StreamServerHandle::addr);
        let reg_coord = Arc::clone(&registry);
        let banned_coord = Arc::clone(&banned_ips);
        let settings_coord = Arc::clone(&shared_settings);
        let res_coord = engine_res.clone();
        let shared_dht: SharedDht = Arc::new(Mutex::new(None));
        let dht_coord = Arc::clone(&shared_dht);
        let port_map_coord = Arc::clone(&active_port_map);
        let (shutdown_done_tx, shutdown_done_rx) = watch::channel(false);
        let enable_dht_on_start = session_path.is_some()
            && initial_proxy.is_none()
            && lock_settings(&shared_settings).enable_dht;
        tokio::spawn(async move {
            let mut exit_guard = CoordinatorExitGuard {
                done_tx: shutdown_done_tx,
                event_tx: event_tx_bg.clone(),
                stream_server,
                clean_exit: false,
            };
            let initial_session = session_path
                .as_ref()
                .map(|sp| load_session_state(sp))
                .unwrap_or_default();
            let now_secs = now_unix_secs();
            {
                let mut dead_map = lock_dead_trackers(&res_coord.dead_trackers);
                for (url, until) in initial_session.dead_trackers {
                    if until > now_secs {
                        dead_map.insert(url, until);
                    }
                }
            }
            {
                let mut bad_peers = lock_bad_peer_cooldowns(&res_coord.bad_peer_cooldowns);
                for (ip, strikes, until) in initial_session.bad_peer_cooldowns {
                    if strikes > 0 && until > now_secs {
                        bad_peers.insert(normalize_ip(ip), (strikes, until));
                    }
                }
            }
            if let Some(mode) = initial_session.transport_mode {
                if settings_path.as_ref().is_none_or(|p| !p.exists()) {
                    let restored_effective = {
                        let mut s = lock_settings(&settings_coord);
                        s.transport_mode = mode;
                        s.enable_utp = mode != TransportMode::TcpOnly;
                        effective_transport_mode(&s)
                    };
                    if let Some(ref mux) = res_coord.utp_mux {
                        mux.set_accept_inbound(transport_allowed(restored_effective, true));
                    }
                    res_coord.transport_mode_tx.send_replace(restored_effective);
                }
            }

            let mut dht_start_task: Option<JoinHandle<()>> = if enable_dht_on_start {
                let seeds = initial_session.dht_nodes;
                let dht_bg = Arc::clone(&dht_coord);
                let settings_bg = Arc::clone(&settings_coord);
                let event_bg = event_tx_bg.clone();
                Some(tokio::spawn(async move {
                    let seed_count = seeds.len();
                    match DhtClient::spawn_public_with_seeds(seeds).await {
                        Ok(client) => {
                            let still_allowed = {
                                let s = lock_settings(&settings_bg);
                                s.enable_dht && ProxyConfig::from_settings(&s).is_none()
                            };
                            if !still_allowed {
                                return;
                            }
                            let stack = if client.has_ipv6() {
                                "BEP 5/32 dual-stack DHT (IPv4 + IPv6)"
                            } else {
                                "BEP 5 DHT (IPv4-only)"
                            };
                            *lock_dht(&dht_bg) = Some(client);
                            let _ = event_bg.send(EngineEvent::Log {
                                info_hash: None,
                                message: format!(
                                    "[{}] [dht] started {stack} (seeded with {seed_count} persisted node(s))",
                                    magnet::timestamp_hms()
                                ),
                            });
                        }
                        Err(err) => {
                            let _ = event_bg.send(EngineEvent::Log {
                                info_hash: None,
                                message: format!(
                                    "[{}] [dht] failed to bind UDP socket: {err}",
                                    magnet::timestamp_hms()
                                ),
                            });
                        }
                    }
                }))
            } else {
                None
            };

            let mut session_persister = session_path.clone().map(SessionPersister::spawn);
            let mut torrents: HashMap<InfoHash, ManagedTorrent> = HashMap::new();
            let mut tracker_tasks: HashMap<(InfoHash, String), JoinHandle<()>> = HashMap::new();
            let (meta_tx, mut meta_rx) = mpsc::channel::<MetadataOutcome>(32);
            let (meta_progress_tx, mut meta_progress_rx) = mpsc::channel::<MetadataProgress>(256);
            let mut speed_tick = interval(Duration::from_secs(1));
            speed_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
            speed_tick.tick().await; // consume immediate first tick (initial snapshot is already published)
            let mut autosave_tick = interval(SESSION_AUTOSAVE_INTERVAL);
            autosave_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
            autosave_tick.tick().await; // consume immediate first tick
            let mut last_dht_nodes = current_dht_nodes(&dht_coord);
            let mut last_traffic_snap = TrafficSnapshot::default();
            let mut transfer_history = TransferHistoryTracker::from_session(
                initial_session.transfer_history,
                initial_session.all_time_downloaded_bytes,
                initial_session.all_time_uploaded_bytes,
            );

            // Reload persisted session on startup — always start restored torrents in Checking at 0.0%
            if session_path.is_some() {
                for saved in initial_session.torrents {
                    let desired_after_check = match saved.status {
                        TorrentStatus::Paused => TorrentStatus::Paused,
                        TorrentStatus::Stopped => TorrentStatus::Stopped,
                        _ => TorrentStatus::Downloading,
                    };
                    let opts = AddTorrentOptions {
                        download_dir: saved.download_dir,
                        start_torrent: !matches!(
                            saved.status,
                            TorrentStatus::Paused | TorrentStatus::Stopped
                        ),
                        skip_hash_check: false,
                        add_to_top: false,
                        label: saved.label,
                        priority: saved.priority,
                        selected_files: saved.selected_files,
                        sequential_download: saved.sequential_download,
                    };
                    let saved_queue_pos = saved.queue_position;
                    let saved_added_at = saved.added_at;
                    let saved_completed_at = saved.completed_at;
                    let restored_hash = if let Some(bytes) = saved.torrent_bytes {
                        let fast_resume = Some(FastResumeData {
                            bitfield_bytes: saved.verified_bitfield,
                            fingerprints: saved.file_fingerprints,
                            downloaded_bytes: saved.downloaded_bytes,
                            custom_trackers: saved.custom_trackers,
                            file_priorities: saved.file_priorities,
                            enable_dht: saved.enable_dht,
                        });
                        add_torrent_bytes_with_desired(
                            &bytes,
                            opts,
                            desired_after_check,
                            fast_resume,
                            peer_id,
                            effective_port,
                            &mut torrents,
                            &reg_coord,
                            &banned_coord,
                            &settings_coord,
                            &dht_coord,
                            &res_coord,
                            &internal_tx,
                            &event_tx_bg,
                            &snapshot_tx,
                        )
                    } else if let Some(uri) = saved.magnet_uri {
                        handle_add_magnet(
                            &uri,
                            opts,
                            saved.enable_dht,
                            &saved.custom_trackers,
                            peer_id,
                            effective_port,
                            &settings_coord,
                            &dht_coord,
                            &res_coord,
                            &mut torrents,
                            &meta_tx,
                            &meta_progress_tx,
                            &event_tx_bg,
                            &snapshot_tx,
                        )
                    } else {
                        None
                    };
                    if let Some(ih) = restored_hash {
                        if let Some(entry) = torrents.get_mut(&ih) {
                            if saved_queue_pos > 0 {
                                entry.snapshot.queue_position = saved_queue_pos;
                            }
                            entry.snapshot.added_at = saved_added_at;
                            entry.snapshot.completed_at = saved_completed_at;
                        }
                    }
                }
                normalize_queue_positions(&mut torrents);
                evaluate_queue(
                    &mut torrents,
                    &mut tracker_tasks,
                    peer_id,
                    effective_port,
                    &banned_coord,
                    &settings_coord,
                    &dht_coord,
                    &res_coord,
                    &meta_tx,
                    &meta_progress_tx,
                    &internal_tx,
                    &event_tx_bg,
                    &snapshot_tx,
                );
                sync_global_upload_limit(&torrents, &settings_coord, &res_coord.up_limiter);
            }

            let mut last_history_snap = transfer_history.snapshot(&settings_coord);
            publish_snapshot_with_metrics(
                &torrents,
                last_dht_nodes,
                last_traffic_snap,
                last_history_snap,
                &snapshot_tx,
            );

            loop {
                let mut slow_tick_label: &'static str = "";
                let mut tick_started: Option<Instant> = None;
                let mut should_break = false;
                tokio::select! {
                    biased;
                    _ = speed_tick.tick() => {
                        tick_started = Some(Instant::now());
                        slow_tick_label = "speed_tick";
                        let mut changed = false;
                        for (&ih, entry) in &mut torrents {
                            if entry.task.as_ref().is_some_and(JoinHandle::is_finished) {
                                if let Some(task) = entry.task.take() {
                                    if let Err(err) = task.await {
                                        if err.is_panic() {
                                            let _ = event_tx_bg.send(EngineEvent::Error {
                                                info_hash: Some(ih),
                                                message: format!(
                                                    "[engine] torrent worker panicked: {err}"
                                                ),
                                            });
                                        }
                                    }
                                }
                            }
                            if let Some(ref shared) = entry.shared {
                                let mut st = lock_state(shared);
                                let now = st.now_ms();
                                let new_down = if matches!(
                                    st.status,
                                    TorrentStatus::Seeding
                                        | TorrentStatus::Paused
                                        | TorrentStatus::Stopped
                                        | TorrentStatus::Queued
                                ) {
                                    st.down_speed.reset();
                                    0
                                } else {
                                    st.down_speed.rate_bps(now)
                                };
                                let new_up = if matches!(
                                    st.status,
                                    TorrentStatus::Paused
                                        | TorrentStatus::Stopped
                                        | TorrentStatus::Queued
                                ) {
                                    st.up_speed.reset();
                                    0
                                } else {
                                    st.up_speed.rate_bps(now)
                                };
                                let elapsed = st.started_at.elapsed().as_secs();
                                let uploaded_now = st.uploaded_bytes;
                                if entry.snapshot.download_rate_bps != new_down
                                    || entry.snapshot.upload_rate_bps != new_up
                                    || entry.snapshot.uploaded_bytes != uploaded_now
                                    || entry.snapshot.elapsed_secs != elapsed
                                {
                                    entry.snapshot.download_rate_bps = new_down;
                                    entry.snapshot.upload_rate_bps = new_up;
                                    entry.snapshot.uploaded_bytes = uploaded_now;
                                    entry.snapshot.elapsed_secs = elapsed;
                                    changed = true;
                                }
                                let mut peer_rates_changed = false;
                                let is_inactive = matches!(
                                    st.status,
                                    TorrentStatus::Paused
                                        | TorrentStatus::Stopped
                                        | TorrentStatus::Queued
                                );
                                let is_down_inactive =
                                    is_inactive || st.status == TorrentStatus::Seeding;
                                let st_ref = &mut *st;
                                for (&peer_addr, ps) in &mut st_ref.peers {
                                    let peer_down = if is_down_inactive {
                                        if let Some(w) = st_ref.peer_down_speeds.get_mut(&peer_addr)
                                        {
                                            w.reset();
                                        }
                                        0
                                    } else {
                                        st_ref
                                            .peer_down_speeds
                                            .get_mut(&peer_addr)
                                            .map_or(0, |w| w.rate_bps(now))
                                    };
                                    if ps.download_rate_bps != peer_down {
                                        ps.download_rate_bps = peer_down;
                                        peer_rates_changed = true;
                                    }
                                    let peer_up = if is_inactive {
                                        if let Some(w) = st_ref.peer_up_speeds.get_mut(&peer_addr) {
                                            w.reset();
                                        }
                                        0
                                    } else {
                                        st_ref
                                            .peer_up_speeds
                                            .get_mut(&peer_addr)
                                            .map_or(0, |w| w.rate_bps(now))
                                    };
                                    if ps.upload_rate_bps != peer_up {
                                        ps.upload_rate_bps = peer_up;
                                        peer_rates_changed = true;
                                    }
                                }
                                if peer_rates_changed {
                                    let mut peers_vec: Vec<PeerSnapshot> =
                                        st.peers.values().cloned().collect();
                                    peers_vec.sort_by(|a, b| a.addr.cmp(&b.addr));
                                    entry.snapshot.peers = peers_vec;
                                    changed = true;
                                }
                                if !matches!(
                                    st.status,
                                    TorrentStatus::Paused
                                        | TorrentStatus::Stopped
                                        | TorrentStatus::Queued
                                ) {
                                    for tr in &mut st.trackers {
                                        if tr.update_in_secs > 0 {
                                            tr.update_in_secs -= 1;
                                            changed = true;
                                        }
                                    }
                                    for tr in &mut entry.snapshot.trackers {
                                        if tr.update_in_secs > 0 {
                                            tr.update_in_secs -= 1;
                                        }
                                    }
                                }
                            } else if entry.snapshot.status == TorrentStatus::FetchingMetadata {
                                let elapsed = entry.started_at.elapsed().as_secs();
                                if entry.snapshot.elapsed_secs != elapsed {
                                    entry.snapshot.elapsed_secs = elapsed;
                                    changed = true;
                                }
                                for tr in &mut entry.snapshot.trackers {
                                    if tr.update_in_secs > 0 {
                                        tr.update_in_secs -= 1;
                                        changed = true;
                                    }
                                }
                            }
                        }
                        sync_global_upload_limit(&torrents, &settings_coord, &res_coord.up_limiter);
                        let dht_nodes = current_dht_nodes(&dht_coord);
                        if dht_nodes != last_dht_nodes {
                            last_dht_nodes = dht_nodes;
                            changed = true;
                        }
                        transfer_history.attribute(&res_coord.traffic);
                        let traffic_snap = res_coord.traffic.sample(&dht_coord);
                        if traffic_snap != last_traffic_snap {
                            last_traffic_snap = traffic_snap;
                            changed = true;
                        }
                        let history_snap = transfer_history.snapshot(&settings_coord);
                        if history_snap != last_history_snap {
                            last_history_snap = history_snap;
                            changed = true;
                        }
                        if changed {
                            publish_snapshot_with_metrics(
                                &torrents,
                                dht_nodes,
                                traffic_snap,
                                history_snap,
                                &snapshot_tx,
                            );
                        }
                    }
                    Some(cmd) = cmd_rx.recv() => {
                        tick_started = Some(Instant::now());
                        slow_tick_label = engine_command_label(&cmd);
                        let mut should_persist = false;
                        let mut should_eval_queue = false;
                        match cmd {
                            EngineCommand::AddTorrentFile { path, download_dir } => {
                                let opts = AddTorrentOptions {
                                    download_dir,
                                    ..AddTorrentOptions::default()
                                };
                                handle_add_torrent_file(
                                    &path,
                                    opts,
                                    peer_id,
                                    effective_port,
                                    &mut torrents,
                                    &reg_coord,
                                    &banned_coord,
                                    &settings_coord,
                                    &dht_coord,
                                    &res_coord,
                                    &internal_tx,
                                    &event_tx_bg,
                                    &snapshot_tx,
                                );
                                should_persist = true;
                                should_eval_queue = true;
                            }
                            EngineCommand::AddTorrentConfigured { path, options } => {
                                handle_add_torrent_file(
                                    &path,
                                    options,
                                    peer_id,
                                    effective_port,
                                    &mut torrents,
                                    &reg_coord,
                                    &banned_coord,
                                    &settings_coord,
                                    &dht_coord,
                                    &res_coord,
                                    &internal_tx,
                                    &event_tx_bg,
                                    &snapshot_tx,
                                );
                                should_persist = true;
                                should_eval_queue = true;
                            }
                            EngineCommand::AddTorrentBytes { bytes, download_dir } => {
                                let opts = AddTorrentOptions {
                                    download_dir,
                                    ..AddTorrentOptions::default()
                                };
                                add_torrent_bytes(
                                    &bytes,
                                    opts,
                                    peer_id,
                                    effective_port,
                                    &mut torrents,
                                    &reg_coord,
                                    &banned_coord,
                                    &settings_coord,
                                    &dht_coord,
                                    &res_coord,
                                    &internal_tx,
                                    &event_tx_bg,
                                    &snapshot_tx,
                                );
                                should_persist = true;
                                should_eval_queue = true;
                            }
                            EngineCommand::AddResolvedTorrent { meta, info_bytes, options } => {
                                let torrent_bytes = build_torrent_bytes(&info_bytes, &meta.tracker_tiers());
                                add_torrent_bytes(
                                    &torrent_bytes,
                                    options,
                                    peer_id,
                                    effective_port,
                                    &mut torrents,
                                    &reg_coord,
                                    &banned_coord,
                                    &settings_coord,
                                    &dht_coord,
                                    &res_coord,
                                    &internal_tx,
                                    &event_tx_bg,
                                    &snapshot_tx,
                                );
                                should_persist = true;
                                should_eval_queue = true;
                            }
                            EngineCommand::AddMagnet { uri, download_dir } => {
                                let opts = AddTorrentOptions {
                                    download_dir,
                                    ..AddTorrentOptions::default()
                                };
                                let initial_enable_dht =
                                    lock_settings(&settings_coord).enable_dht_new_torrents;
                                handle_add_magnet(
                                    &uri,
                                    opts,
                                    initial_enable_dht,
                                    &[],
                                    peer_id,
                                    effective_port,
                                    &settings_coord,
                                    &dht_coord,
                                    &res_coord,
                                    &mut torrents,
                                    &meta_tx,
                                    &meta_progress_tx,
                                    &event_tx_bg,
                                    &snapshot_tx,
                                );
                                should_persist = true;
                                should_eval_queue = true;
                            }
                            EngineCommand::AddMagnetConfigured { uri, options } => {
                                let initial_enable_dht =
                                    lock_settings(&settings_coord).enable_dht_new_torrents;
                                handle_add_magnet(
                                    &uri,
                                    options,
                                    initial_enable_dht,
                                    &[],
                                    peer_id,
                                    effective_port,
                                    &settings_coord,
                                    &dht_coord,
                                    &res_coord,
                                    &mut torrents,
                                    &meta_tx,
                                    &meta_progress_tx,
                                    &event_tx_bg,
                                    &snapshot_tx,
                                );
                                should_persist = true;
                                should_eval_queue = true;
                            }
                            EngineCommand::SetSequentialDownload { info_hash, enabled } => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    entry.snapshot.sequential_download = enabled;
                                    if let Some(ref shared) = entry.shared {
                                        lock_state(shared).sequential_download = enabled;
                                    }
                                    log_event(
                                        &event_tx_bg,
                                        info_hash,
                                        format!(
                                            "[piece] sequential download {}",
                                            if enabled { "enabled" } else { "disabled" }
                                        ),
                                    );
                                    publish_snapshot(&torrents, &snapshot_tx);
                                    should_persist = true;
                                }
                            }
                            EngineCommand::MoveQueue { info_hash, delta } => {
                                if move_queue(&mut torrents, info_hash, delta) {
                                    publish_snapshot(&torrents, &snapshot_tx);
                                    should_persist = true;
                                    should_eval_queue = true;
                                }
                            }
                            EngineCommand::SetPriority { info_hash, priority } => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    entry.snapshot.priority = priority;
                                    if let Some(ref shared) = entry.shared {
                                        lock_state(shared).priority = priority;
                                    }
                                    log_event(
                                        &event_tx_bg,
                                        info_hash,
                                        format!("[priority] set to {}", priority.as_str()),
                                    );
                                    publish_snapshot(&torrents, &snapshot_tx);
                                    should_persist = true;
                                }
                            }
                            EngineCommand::SetLabel { info_hash, label } => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    entry.snapshot.label = label;
                                    publish_snapshot(&torrents, &snapshot_tx);
                                    should_persist = true;
                                }
                            }
                            EngineCommand::SetSelectedFiles {
                                info_hash,
                                selected_files,
                            } => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    let num_files = entry.snapshot.files.len().max(selected_files.len());
                                    let updates: Vec<(usize, FilePriority)> = (0..num_files)
                                        .map(|i| {
                                            let wanted = selected_files.get(i).copied().unwrap_or(true);
                                            let cur = entry
                                                .file_priorities
                                                .get(i)
                                                .copied()
                                                .unwrap_or(FilePriority::Normal);
                                            let next = if !wanted {
                                                FilePriority::Skip
                                            } else if cur == FilePriority::Skip {
                                                FilePriority::Normal
                                            } else {
                                                cur
                                            };
                                            (i, next)
                                        })
                                        .collect();
                                    let eval = apply_file_priorities_update(
                                        entry,
                                        info_hash,
                                        &updates,
                                        peer_id,
                                        effective_port,
                                        &banned_coord,
                                        &settings_coord,
                                        &dht_coord,
                                        &internal_tx,
                                        &event_tx_bg,
                                    );
                                    publish_snapshot(&torrents, &snapshot_tx);
                                    should_persist = true;
                                    if eval {
                                        should_eval_queue = true;
                                    }
                                }
                            }
                            EngineCommand::SetFilePriorities { info_hash, updates } => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    let eval = apply_file_priorities_update(
                                        entry,
                                        info_hash,
                                        &updates,
                                        peer_id,
                                        effective_port,
                                        &banned_coord,
                                        &settings_coord,
                                        &dht_coord,
                                        &internal_tx,
                                        &event_tx_bg,
                                    );
                                    publish_snapshot(&torrents, &snapshot_tx);
                                    should_persist = true;
                                    if eval {
                                        should_eval_queue = true;
                                    }
                                }
                            }
                            EngineCommand::UpdateTorrentProperties {
                                info_hash,
                                properties,
                            } => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    let props = *properties;
                                    let prev_by_url: HashMap<String, TrackerSnapshot> = entry
                                        .snapshot
                                        .trackers
                                        .iter()
                                        .cloned()
                                        .map(|t| (t.url.clone(), t))
                                        .collect();
                                    let mut seen_urls: HashSet<String> = HashSet::new();
                                    let mut new_trackers: Vec<TrackerSnapshot> = Vec::new();
                                    let mut added_urls: Vec<String> = Vec::new();
                                    for (tier_idx, tier) in props.tracker_tiers.iter().enumerate() {
                                        for raw_url in tier {
                                            let url = raw_url.trim().to_owned();
                                            if url.is_empty() || !seen_urls.insert(url.clone()) {
                                                continue;
                                            }
                                            if let Some(mut existing) = prev_by_url.get(&url).cloned()
                                            {
                                                existing.tier = tier_idx;
                                                new_trackers.push(existing);
                                            } else {
                                                added_urls.push(url.clone());
                                                new_trackers.push(TrackerSnapshot {
                                                    tier: tier_idx,
                                                    url,
                                                    status: "updating...".to_owned(),
                                                    update_in_secs: 0,
                                                    seeds: 0,
                                                    peers: 0,
                                                    downloaded: 0,
                                                    announcing: true,
                                                    is_error: false,
                                                });
                                            }
                                        }
                                    }
                                    let dedup_tiers = tiers_from_trackers(&new_trackers);
                                    let mut props = props;
                                    props.tracker_tiers = dedup_tiers.clone();
                                    if entry
                                        .shared
                                        .as_ref()
                                        .is_some_and(|shared| lock_state(shared).meta.info.private)
                                    {
                                        props.enable_dht = false;
                                    }
                                    entry.snapshot.trackers = new_trackers.clone();
                                    entry.snapshot.properties = props.clone();
                                    if let Some(ref shared) = entry.shared {
                                        let trigger_lsd = {
                                            let mut st = lock_state(shared);
                                            let was_lpd = st.properties.enable_lpd;
                                            st.torrent_down_limiter.set_rate_bps(
                                                props.max_download_kbps.saturating_mul(1024),
                                            );
                                            st.torrent_up_limiter.set_rate_bps(
                                                props.max_upload_kbps.saturating_mul(1024),
                                            );
                                            st.meta.announce_list = dedup_tiers;
                                            st.trackers = new_trackers;
                                            st.properties = props;
                                            !was_lpd && st.properties.enable_lpd
                                        };
                                        if trigger_lsd
                                            && is_lpd_enabled_for_torrent(shared, &settings_coord)
                                        {
                                            let _ = res_coord.lsd_announce_tx.try_send(info_hash);
                                        }
                                        for url in added_urls {
                                            if let Some(handle) = spawn_single_tracker_announce(
                                                entry,
                                                info_hash,
                                                &url,
                                                peer_id,
                                                effective_port,
                                                &settings_coord,
                                                &internal_tx,
                                                &event_tx_bg,
                                            ) {
                                                if let Some(old) =
                                                    tracker_tasks.insert((info_hash, url), handle)
                                                {
                                                    old.abort();
                                                }
                                            }
                                        }
                                    } else {
                                        entry.magnet_trackers = new_trackers
                                            .iter()
                                            .map(|t| t.url.clone())
                                            .collect();
                                        entry.magnet_uri = Some(bt_core::build_magnet_uri(
                                            info_hash.as_bytes(),
                                            &entry.snapshot.name,
                                            &entry.magnet_trackers,
                                        ));
                                        if let Some(ref ctrl_tx) = entry.metadata_ctrl_tx {
                                            let _ = ctrl_tx.send(MetadataControl::SetTrackers {
                                                trackers: entry.magnet_trackers.clone(),
                                                enable_dht: props.enable_dht,
                                            });
                                        }
                                    }
                                    log_event(
                                        &event_tx_bg,
                                        info_hash,
                                        "[properties] updated torrent properties & tracker list"
                                            .to_owned(),
                                    );
                                    publish_snapshot(&torrents, &snapshot_tx);
                                    should_persist = true;
                                }
                            }
                            EngineCommand::AddTracker { info_hash, url } => {
                                let url = url.trim().to_owned();
                                if !url.is_empty() {
                                    if let Some(entry) = torrents.get_mut(&info_hash) {
                                        let already_exists =
                                            entry.snapshot.trackers.iter().any(|t| t.url == url);
                                        if !already_exists {
                                            let tier = entry.snapshot.trackers.len();
                                            let snap = TrackerSnapshot {
                                                tier,
                                                url: url.clone(),
                                                status: "updating...".to_owned(),
                                                update_in_secs: 0,
                                                seeds: 0,
                                                peers: 0,
                                                downloaded: 0,
                                                announcing: true,
                                                is_error: false,
                                            };
                                            entry.snapshot.trackers.push(snap.clone());
                                            let tiers =
                                                tiers_from_trackers(&entry.snapshot.trackers);
                                            entry.snapshot.properties.tracker_tiers = tiers.clone();
                                            if let Some(ref shared) = entry.shared {
                                                let mut st = lock_state(shared);
                                                st.trackers.push(snap);
                                                st.meta.announce_list = tiers.clone();
                                                st.properties.tracker_tiers = tiers;
                                                drop(st);
                                                if let Some(handle) = spawn_single_tracker_announce(
                                                    entry,
                                                    info_hash,
                                                    &url,
                                                    peer_id,
                                                    effective_port,
                                                    &settings_coord,
                                                    &internal_tx,
                                                    &event_tx_bg,
                                                ) {
                                                    if let Some(old) = tracker_tasks
                                                        .insert((info_hash, url.clone()), handle)
                                                    {
                                                        old.abort();
                                                    }
                                                }
                                            } else {
                                                entry.magnet_trackers = entry
                                                    .snapshot
                                                    .trackers
                                                    .iter()
                                                    .map(|t| t.url.clone())
                                                    .collect();
                                                entry.magnet_uri = Some(bt_core::build_magnet_uri(
                                                    info_hash.as_bytes(),
                                                    &entry.snapshot.name,
                                                    &entry.magnet_trackers,
                                                ));
                                                if let Some(ref ctrl_tx) = entry.metadata_ctrl_tx {
                                                    let _ = ctrl_tx.send(
                                                        MetadataControl::AddTrackers(vec![
                                                            url.clone(),
                                                        ]),
                                                    );
                                                }
                                            }
                                            log_event(
                                                &event_tx_bg,
                                                info_hash,
                                                format!("[tracker] added {url}"),
                                            );
                                            publish_snapshot(&torrents, &snapshot_tx);
                                            should_persist = true;
                                        }
                                    }
                                }
                            }
                            EngineCommand::AnnounceTracker { info_hash, url } => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    // A manual reannounce may bypass `next_announce_at` but must
                                    // still respect `min_interval.max(60s)` after a success.
                                    if let Some(shared) = entry.shared.as_ref() {
                                        let mut st = lock_state(shared);
                                        st.clear_tracker_backoff(&url);
                                        if !st.tracker_event_allowed(&url) {
                                            drop(st);
                                            log_event(
                                                &event_tx_bg,
                                                info_hash,
                                                format!(
                                                    "[tracker] manual announce to {url} skipped (min interval not elapsed)"
                                                ),
                                            );
                                            continue;
                                        }
                                    }
                                    if let Some(old) =
                                        tracker_tasks.remove(&(info_hash, url.clone()))
                                    {
                                        old.abort();
                                    }
                                    if is_udp_tracker_url(&url)
                                        && !udp_trackers_enabled(&settings_coord)
                                    {
                                        if let Some(tr) = entry
                                            .snapshot
                                            .trackers
                                            .iter_mut()
                                            .find(|t| t.url == url)
                                        {
                                            tr.announcing = false;
                                            tr.is_error = false;
                                            tr.update_in_secs = 0;
                                            tr.status = "disabled".to_owned();
                                        }
                                        if let Some(ref shared) = entry.shared {
                                            let mut st = lock_state(shared);
                                            if let Some(tr) =
                                                st.trackers.iter_mut().find(|t| t.url == url)
                                            {
                                                tr.announcing = false;
                                                tr.is_error = false;
                                                tr.update_in_secs = 0;
                                                tr.status = "disabled".to_owned();
                                            }
                                        }
                                        publish_snapshot(&torrents, &snapshot_tx);
                                        continue;
                                    }
                                    if let Some(tr) =
                                        entry.snapshot.trackers.iter_mut().find(|t| t.url == url)
                                    {
                                        tr.announcing = true;
                                        tr.is_error = false;
                                        tr.status = "Announcing...".to_owned();
                                    }
                                    if let Some(ref shared) = entry.shared {
                                        let (downloaded, uploaded, left, tracker_sem) = {
                                            let mut st = lock_state(shared);
                                            if let Some(tr) =
                                                st.trackers.iter_mut().find(|t| t.url == url)
                                            {
                                                tr.announcing = true;
                                                tr.is_error = false;
                                                tr.status = "Announcing...".to_owned();
                                            }
                                            let total = st.meta.total_length();
                                            let left = if st.our_bitfield.is_complete() {
                                                0
                                            } else {
                                                total.saturating_sub(st.downloaded_bytes)
                                            };
                                            st.clear_tracker_backoff(&url);
                                            (
                                                st.downloaded_bytes,
                                                st.uploaded_bytes,
                                                left,
                                                Arc::clone(&st.tracker_sem),
                                            )
                                        };
                                        let req = AnnounceRequest {
                                            info_hash,
                                            peer_id,
                                            port: if effective_port == 0 {
                                                6881
                                            } else {
                                                effective_port
                                            },
                                            uploaded,
                                            downloaded,
                                            left,
                                            compact: true,
                                            event: None,
                                        };
                                        let shared_tr = Arc::clone(shared);
                                        let wire_tr = res_coord.traffic.wire();
                                        let internal_tr = internal_tx.clone();
                                        let event_tr = event_tx_bg.clone();
                                        let url_task = url.clone();
                                        let (do_scrape, proxy_tr) = {
                                            let s = lock_settings(&settings_coord);
                                            (s.enable_scrape, ProxyConfig::from_settings(&s))
                                        };
                                        let handle = tokio::spawn(async move {
                                            log_event(
                                                &event_tr,
                                                info_hash,
                                                format!("[tracker] manual announce to {url_task}"),
                                            );
                                            let _permit = tracker_sem.acquire_owned().await;
                                            let ann_res = timeout(
                                                TRACKER_ANNOUNCE_HARD_TIMEOUT,
                                                announce_counted_with_proxy(
                                                    &url_task,
                                                    &req,
                                                    &wire_tr,
                                                    proxy_tr.as_ref(),
                                                ),
                                            )
                                                .await
                                                .unwrap_or(Err(bt_net::TrackerError::Timeout));
                                            match ann_res {
                                                Ok(resp) => {
                                                    let seeds = resp.complete.unwrap_or(0) as usize;
                                                    let peers = resp.peers.len();
                                                    let (fed, seeding_now) = {
                                                        let mut st = lock_state(&shared_tr);
                                                        let next_secs = st.record_tracker_schedule(
                                                            &url_task,
                                                            resp.interval,
                                                            resp.min_interval,
                                                        );
                                                        st.seeds = st.seeds.max(seeds);
                                                        if let Some(tr) = st
                                                            .trackers
                                                            .iter_mut()
                                                            .find(|t| t.url == url_task)
                                                        {
                                                            tr.announcing = false;
                                                            tr.is_error = false;
                                                            tr.seeds = seeds;
                                                            tr.peers = peers;
                                                            tr.update_in_secs = next_secs;
                                                            tr.status = "working".to_owned();
                                                        }
                                                        let mut fed = 0usize;
                                                        for peer_addr in &resp.peers {
                                                            if is_dialable_peer_addr(*peer_addr)
                                                                && !st.is_self_endpoint(*peer_addr)
                                                                && !st.peers.contains_key(peer_addr)
                                                                && !st
                                                                    .is_on_seeder_cooldown(peer_addr)
                                                            {
                                                                let _ =
                                                                    st.peer_feed_tx.send(*peer_addr);
                                                                fed += 1;
                                                            }
                                                        }
                                                        (fed, st.our_bitfield.is_complete())
                                                    };
                                                    let st_now = lock_state(&shared_tr).status;
                                                    emit_state_update(
                                                        &shared_tr,
                                                        info_hash,
                                                        st_now,
                                                        &internal_tr,
                                                    );
                                                    log_event(
                                                        &event_tr,
                                                        info_hash,
                                                        format!(
                                                            "[tracker] {url_task} -> {peers} peer(s), {seeds} seed(s)"
                                                        ),
                                                    );
                                                    if seeding_now && fed > 0 {
                                                        log_event(
                                                            &event_tr,
                                                            info_hash,
                                                            format!(
                                                                "[seed] queued {fed} new peer(s) from tracker"
                                                            ),
                                                        );
                                                    }
                                                    if do_scrape {
                                                        scrape_and_update_tracker(
                                                            &url_task,
                                                            info_hash,
                                                            &shared_tr,
                                                            &internal_tr,
                                                        )
                                                        .await;
                                                    }
                                                }
                                                Err(err) => {
                                                    {
                                                        let mut st = lock_state(&shared_tr);
                                                        if let Some(tr) = st
                                                            .trackers
                                                            .iter_mut()
                                                            .find(|t| t.url == url_task)
                                                        {
                                                            tr.announcing = false;
                                                            tr.is_error = true;
                                                            tr.update_in_secs = 300;
                                                            tr.status = err.to_string();
                                                        }
                                                    }
                                                    let st_now = lock_state(&shared_tr).status;
                                                    emit_state_update(
                                                        &shared_tr,
                                                        info_hash,
                                                        st_now,
                                                        &internal_tr,
                                                    );
                                                    log_event(
                                                        &event_tr,
                                                        info_hash,
                                                        format!(
                                                            "[tracker] {url_task} failed: {err}"
                                                        ),
                                                    );
                                                }
                                            }
                                        });
                                        tracker_tasks.insert((info_hash, url), handle);
                                    } else if let Some(ref ctrl_tx) = entry.metadata_ctrl_tx {
                                        let _ = ctrl_tx.send(MetadataControl::ForceAnnounceUrl(url));
                                    }
                                    publish_snapshot(&torrents, &snapshot_tx);
                                }
                            }
                            EngineCommand::AnnounceAllTrackers(info_hash) => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    let (udp_ok, do_scrape) = {
                                        let s = lock_settings(&settings_coord);
                                        (s.enable_udp_trackers, s.enable_scrape)
                                    };
                                    let urls: Vec<String> = entry
                                        .snapshot
                                        .trackers
                                        .iter()
                                        .map(|t| t.url.clone())
                                        .collect();
                                    // Trackers that announced successfully less than
                                    // `min_interval.max(60s)` ago are left untouched.
                                    let throttled: HashSet<String> = entry
                                        .shared
                                        .as_ref()
                                        .map(|shared| {
                                            let mut st = lock_state(shared);
                                            st.clear_tracker_backoffs();
                                            urls.iter()
                                                .filter(|u| !st.tracker_event_allowed(u))
                                                .cloned()
                                                .collect()
                                        })
                                        .unwrap_or_default();
                                    if !throttled.is_empty() {
                                        log_event(
                                            &event_tx_bg,
                                            info_hash,
                                            format!(
                                                "[tracker] manual announce skipped for {} tracker(s) (min interval not elapsed)",
                                                throttled.len()
                                            ),
                                        );
                                    }
                                    for tr in &mut entry.snapshot.trackers {
                                        if throttled.contains(&tr.url) {
                                            continue;
                                        }
                                        if is_udp_tracker_url(&tr.url) && !udp_ok {
                                            tr.announcing = false;
                                            tr.is_error = false;
                                            tr.update_in_secs = 0;
                                            tr.status = "disabled".to_owned();
                                        } else {
                                            tr.announcing = true;
                                            tr.is_error = false;
                                            tr.update_in_secs = 0;
                                            tr.status = "updating...".to_owned();
                                        }
                                    }
                                    if let Some(ref shared) = entry.shared {
                                        let (downloaded, uploaded, left, tracker_sem) = {
                                            let mut st = lock_state(shared);
                                            st.clear_tracker_backoffs();
                                            for tr in &mut st.trackers {
                                                if throttled.contains(&tr.url) {
                                                    continue;
                                                }
                                                if is_udp_tracker_url(&tr.url) && !udp_ok {
                                                    tr.announcing = false;
                                                    tr.is_error = false;
                                                    tr.update_in_secs = 0;
                                                    tr.status = "disabled".to_owned();
                                                } else {
                                                    tr.announcing = true;
                                                    tr.is_error = false;
                                                    tr.update_in_secs = 0;
                                                    tr.status = "updating...".to_owned();
                                                }
                                            }
                                            let total = st.meta.total_length();
                                            let left = if st.our_bitfield.is_complete() {
                                                0
                                            } else {
                                                total.saturating_sub(st.downloaded_bytes)
                                            };
                                            (
                                                st.downloaded_bytes,
                                                st.uploaded_bytes,
                                                left,
                                                Arc::clone(&st.tracker_sem),
                                            )
                                        };
                                        for url in urls {
                                            if throttled.contains(&url) {
                                                continue;
                                            }
                                            if let Some(old) =
                                                tracker_tasks.remove(&(info_hash, url.clone()))
                                            {
                                                old.abort();
                                            }
                                            if is_udp_tracker_url(&url) && !udp_ok {
                                                continue;
                                            }
                                            let req = AnnounceRequest {
                                                info_hash,
                                                peer_id,
                                                port: if effective_port == 0 {
                                                    6881
                                                } else {
                                                    effective_port
                                                },
                                                uploaded,
                                                downloaded,
                                                left,
                                                compact: true,
                                                event: None,
                                            };
                                            let shared_tr = Arc::clone(shared);
                                            let wire_tr = res_coord.traffic.wire();
                                            let internal_tr = internal_tx.clone();
                                            let event_tr = event_tx_bg.clone();
                                            let url_task = url.clone();
                                            let sem_tr = Arc::clone(&tracker_sem);
                                            let proxy_tr = active_proxy_config(&settings_coord);
                                            let handle = tokio::spawn(async move {
                                                log_event(
                                                    &event_tr,
                                                    info_hash,
                                                    format!(
                                                        "[tracker] manual announce to {url_task}"
                                                    ),
                                                );
                                                let _permit = sem_tr.acquire_owned().await;
                                                let ann_res = timeout(
                                                    TRACKER_ANNOUNCE_HARD_TIMEOUT,
                                                    announce_counted_with_proxy(
                                                        &url_task,
                                                        &req,
                                                        &wire_tr,
                                                        proxy_tr.as_ref(),
                                                    ),
                                                )
                                                .await
                                                .unwrap_or(Err(bt_net::TrackerError::Timeout));
                                                match ann_res {
                                                    Ok(resp) => {
                                                        let seeds =
                                                            resp.complete.unwrap_or(0) as usize;
                                                        let peers = resp.peers.len();
                                                        let (fed, seeding_now) = {
                                                            let mut st = lock_state(&shared_tr);
                                                            let next_secs = st.record_tracker_schedule(
                                                                &url_task,
                                                                resp.interval,
                                                                resp.min_interval,
                                                            );
                                                            st.seeds = st.seeds.max(seeds);
                                                            if let Some(tr) = st
                                                                .trackers
                                                                .iter_mut()
                                                                .find(|t| t.url == url_task)
                                                            {
                                                                tr.announcing = false;
                                                                tr.is_error = false;
                                                                tr.seeds = seeds;
                                                                tr.peers = peers;
                                                                tr.update_in_secs = next_secs;
                                                                tr.status = "working".to_owned();
                                                            }
                                                            let mut fed = 0usize;
                                                            for peer_addr in &resp.peers {
                                                                if is_dialable_peer_addr(*peer_addr)
                                                                    && !st
                                                                        .is_self_endpoint(*peer_addr)
                                                                    && !st
                                                                        .peers
                                                                        .contains_key(peer_addr)
                                                                    && !st.is_on_seeder_cooldown(
                                                                        peer_addr,
                                                                    )
                                                                {
                                                                    let _ = st
                                                                        .peer_feed_tx
                                                                        .send(*peer_addr);
                                                                    fed += 1;
                                                                }
                                                            }
                                                            (fed, st.our_bitfield.is_complete())
                                                        };
                                                        let st_now = lock_state(&shared_tr).status;
                                                        emit_state_update(
                                                            &shared_tr,
                                                            info_hash,
                                                            st_now,
                                                            &internal_tr,
                                                        );
                                                        log_event(
                                                            &event_tr,
                                                            info_hash,
                                                            format!(
                                                                "[tracker] {url_task} -> {peers} peer(s), {seeds} seed(s)"
                                                            ),
                                                        );
                                                        if seeding_now && fed > 0 {
                                                            log_event(
                                                                &event_tr,
                                                                info_hash,
                                                                format!(
                                                                    "[seed] queued {fed} new peer(s) from tracker"
                                                                ),
                                                            );
                                                        }
                                                        if do_scrape {
                                                            scrape_and_update_tracker(
                                                                &url_task,
                                                                info_hash,
                                                                &shared_tr,
                                                                &internal_tr,
                                                            )
                                                            .await;
                                                        }
                                                    }
                                                    Err(err) => {
                                                        {
                                                            let mut st = lock_state(&shared_tr);
                                                            if let Some(tr) = st
                                                                .trackers
                                                                .iter_mut()
                                                                .find(|t| t.url == url_task)
                                                            {
                                                                tr.announcing = false;
                                                                tr.is_error = true;
                                                                tr.update_in_secs = 300;
                                                                tr.status = err.to_string();
                                                            }
                                                        }
                                                        let st_now = lock_state(&shared_tr).status;
                                                        emit_state_update(
                                                            &shared_tr,
                                                            info_hash,
                                                            st_now,
                                                            &internal_tr,
                                                        );
                                                        log_event(
                                                            &event_tr,
                                                            info_hash,
                                                            format!(
                                                                "[tracker] {url_task} failed: {err}"
                                                            ),
                                                        );
                                                    }
                                                }
                                            });
                                            tracker_tasks.insert((info_hash, url), handle);
                                        }
                                    } else if let Some(ref ctrl_tx) = entry.metadata_ctrl_tx {
                                        let _ = ctrl_tx.send(MetadataControl::ForceReannounce);
                                    }
                                    publish_snapshot(&torrents, &snapshot_tx);
                                }
                            }
                            EngineCommand::ForceRecheck(info_hash) => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    let Some(ref shared) = entry.shared else {
                                        continue;
                                    };
                                    if let Some(task) = entry.task.take() {
                                        task.abort();
                                    }
                                    tracker_tasks.retain(|(h, _), handle| {
                                        if *h == info_hash {
                                            handle.abort();
                                            false
                                        } else {
                                            true
                                        }
                                    });
                                    let prev_desired = match entry.snapshot.status {
                                        TorrentStatus::Paused => TorrentStatus::Paused,
                                        TorrentStatus::Stopped => TorrentStatus::Stopped,
                                        TorrentStatus::Checking => entry.desired_status,
                                        _ => TorrentStatus::Downloading,
                                    };
                                    entry.desired_status = prev_desired;
                                    let num_pieces = {
                                        let mut st = lock_state(shared);
                                        st.cancel_current_run();
                                        st.begin_new_run();
                                        let n = st.meta.num_pieces();
                                        st.our_bitfield = Bitfield::new(n);
                                        st.in_flight = Bitfield::new(n);
                                        st.active_pieces.clear();
                                        st.unverified_down_bytes = 0;
                                        st.downloaded_bytes = 0;
                                        st.down_speed.reset();
                                        st.up_speed.reset();
                                        st.peers.clear();
                                        st.peer_down_speeds.clear();
                                        st.peer_up_speeds.clear();
                                        st.choker.clear();
                                        st.checked_on_disk = false;
                                        st.desired_status = prev_desired;
                                        st.status = TorrentStatus::Checking;
                                        n
                                    };
                                    entry.snapshot.status = TorrentStatus::Checking;
                                    entry.snapshot.downloaded_bytes = 0;
                                    entry.snapshot.download_rate_bps = 0;
                                    entry.snapshot.upload_rate_bps = 0;
                                    entry.snapshot.connected_peers = 0;
                                    entry.snapshot.progress = 0.0;
                                    entry.snapshot.remaining_bytes =
                                        lock_state(shared).wanted_remaining_bytes();
                                    entry.snapshot.completed_pieces = 0;
                                    entry.snapshot.pieces = Bitfield::new(num_pieces);
                                    entry.snapshot.peers.clear();

                                    log_event(
                                        &event_tx_bg,
                                        info_hash,
                                        "[check] force re-check started".to_owned(),
                                    );
                                    entry.task = Some(spawn_torrent_worker(
                                        Arc::clone(shared),
                                        false,
                                        peer_id,
                                        effective_port,
                                        Arc::clone(&banned_coord),
                                        Arc::clone(&settings_coord),
                                        Arc::clone(&dht_coord),
                                        internal_tx.clone(),
                                        event_tx_bg.clone(),
                                    ));
                                    let _ = event_tx_bg.send(EngineEvent::StatusChanged {
                                        info_hash,
                                        status: TorrentStatus::Checking,
                                    });
                                    publish_snapshot(&torrents, &snapshot_tx);
                                    should_persist = true;
                                }
                            }
                            EngineCommand::SetLocation {
                                info_hash,
                                new_save_dir,
                            } => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    let canonical_dir = canonicalize_dir(&new_save_dir);
                                    if canonical_dir == entry.download_dir {
                                        continue;
                                    }

                                    if let Some(ref shared) = entry.shared {
                                        if let Some(task) = entry.task.take() {
                                            task.abort();
                                        }
                                        tracker_tasks.retain(|(h, _), handle| {
                                            if *h == info_hash {
                                                handle.abort();
                                                false
                                            } else {
                                                true
                                            }
                                        });
                                        let prev_desired = match entry.snapshot.status {
                                            TorrentStatus::Paused => TorrentStatus::Paused,
                                            TorrentStatus::Stopped => TorrentStatus::Stopped,
                                            TorrentStatus::Checking => entry.desired_status,
                                            _ => TorrentStatus::Downloading,
                                        };
                                        let torrent_name = {
                                            let mut st = lock_state(shared);
                                            st.cancel_current_run();
                                            st.peers.clear();
                                            st.peer_down_speeds.clear();
                                        st.peer_up_speeds.clear();
                                            st.choker.clear();
                                            st.meta.info.name.clone()
                                        };
                                        let old_target = entry.download_dir.join(&torrent_name);
                                        let new_target = canonical_dir.join(&torrent_name);
                                        if old_target.exists() && new_target.exists() {
                                            log_event(
                                                &event_tx_bg,
                                                info_hash,
                                                format!(
                                                    "[location] '{}' already exists; re-checking existing files without overwriting",
                                                    new_target.display()
                                                ),
                                            );
                                        } else if old_target.exists() {
                                            if let Err(err) =
                                                move_torrent_data_on_disk(&old_target, &new_target)
                                            {
                                                log_event(
                                                    &event_tx_bg,
                                                    info_hash,
                                                    format!(
                                                        "[location] failed to move '{}' -> '{}': {err}",
                                                        old_target.display(),
                                                        new_target.display()
                                                    ),
                                                );
                                                let _ = event_tx_bg.send(EngineEvent::Error {
                                                    info_hash: Some(info_hash),
                                                    message: format!(
                                                        "failed to move torrent files to {}: {err}",
                                                        canonical_dir.display()
                                                    ),
                                                });
                                                continue;
                                            }
                                            log_event(
                                                &event_tx_bg,
                                                info_hash,
                                                format!(
                                                    "[location] moved '{}' -> '{}'",
                                                    old_target.display(),
                                                    new_target.display()
                                                ),
                                            );
                                        }

                                        entry.download_dir = canonical_dir.clone();
                                        entry.snapshot.save_dir = canonical_dir.clone();
                                        entry.desired_status = prev_desired;
                                        let (num_pieces, new_save_path) = {
                                            let mut st = lock_state(shared);
                                            st.begin_new_run();
                                            st.store = FilePieceStore::new(
                                                st.meta.info.clone(),
                                                &canonical_dir,
                                            );
                                            st.download_dir = canonical_dir.clone();
                                            st.store.set_file_priorities(
                                                entry.file_priorities.clone(),
                                            );
                                            let n = st.meta.num_pieces();
                                            st.our_bitfield = Bitfield::new(n);
                                            st.in_flight = Bitfield::new(n);
                                            st.active_pieces.clear();
                                            st.unverified_down_bytes = 0;
                                            st.downloaded_bytes = 0;
                                            st.down_speed.reset();
                                            st.up_speed.reset();
                                            st.checked_on_disk = false;
                                            st.desired_status = prev_desired;
                                            st.status = TorrentStatus::Checking;
                                            (n, canonical_dir.join(&st.meta.info.name))
                                        };
                                        entry.snapshot.save_path = new_save_path;
                                        entry.snapshot.status = TorrentStatus::Checking;
                                        entry.snapshot.downloaded_bytes = 0;
                                        entry.snapshot.download_rate_bps = 0;
                                        entry.snapshot.upload_rate_bps = 0;
                                        entry.snapshot.connected_peers = 0;
                                        entry.snapshot.progress = 0.0;
                                        entry.snapshot.remaining_bytes =
                                            lock_state(shared).wanted_remaining_bytes();
                                        entry.snapshot.completed_pieces = 0;
                                        entry.snapshot.pieces = Bitfield::new(num_pieces);
                                        entry.snapshot.peers.clear();

                                        log_event(
                                            &event_tx_bg,
                                            info_hash,
                                            format!(
                                                "[location] save directory set to '{}'; starting re-check",
                                                canonical_dir.display()
                                            ),
                                        );
                                        entry.task = Some(spawn_torrent_worker(
                                            Arc::clone(shared),
                                            false,
                                            peer_id,
                                            effective_port,
                                            Arc::clone(&banned_coord),
                                            Arc::clone(&settings_coord),
                                            Arc::clone(&dht_coord),
                                            internal_tx.clone(),
                                            event_tx_bg.clone(),
                                        ));
                                        let _ = event_tx_bg.send(EngineEvent::StatusChanged {
                                            info_hash,
                                            status: TorrentStatus::Checking,
                                        });
                                    } else {
                                        entry.download_dir = canonical_dir.clone();
                                        entry.snapshot.save_dir = canonical_dir.clone();
                                        entry.snapshot.save_path = canonical_dir.clone();
                                        log_event(
                                            &event_tx_bg,
                                            info_hash,
                                            format!(
                                                "[location] set save directory to '{}'",
                                                canonical_dir.display()
                                            ),
                                        );
                                    }
                                    publish_snapshot(&torrents, &snapshot_tx);
                                    should_persist = true;
                                }
                            }
                            EngineCommand::CancelTrackerAnnounce { info_hash, url } => {
                                if let Some(handle) =
                                    tracker_tasks.remove(&(info_hash, url.clone()))
                                {
                                    handle.abort();
                                }
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    if let Some(tr) =
                                        entry.snapshot.trackers.iter_mut().find(|t| t.url == url)
                                    {
                                        tr.announcing = false;
                                        tr.status = "Cancelled".to_owned();
                                    }
                                    if let Some(ref shared) = entry.shared {
                                        let mut st = lock_state(shared);
                                        if let Some(tr) =
                                            st.trackers.iter_mut().find(|t| t.url == url)
                                        {
                                            tr.announcing = false;
                                            tr.status = "Cancelled".to_owned();
                                        }
                                    }
                                    log_event(
                                        &event_tx_bg,
                                        info_hash,
                                        format!("[tracker] cancelled announce to {url}"),
                                    );
                                    publish_snapshot(&torrents, &snapshot_tx);
                                }
                            }
                            EngineCommand::RemoveTracker { info_hash, url } => {
                                if let Some(handle) =
                                    tracker_tasks.remove(&(info_hash, url.clone()))
                                {
                                    handle.abort();
                                }
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    entry.snapshot.trackers.retain(|t| t.url != url);
                                    let tiers = tiers_from_trackers(&entry.snapshot.trackers);
                                    entry.snapshot.properties.tracker_tiers = tiers.clone();
                                    if let Some(ref shared) = entry.shared {
                                        let mut st = lock_state(shared);
                                        st.trackers.retain(|t| t.url != url);
                                        st.meta.announce_list = tiers.clone();
                                        st.properties.tracker_tiers = tiers;
                                    } else {
                                        entry.magnet_trackers = entry
                                            .snapshot
                                            .trackers
                                            .iter()
                                            .map(|t| t.url.clone())
                                            .collect();
                                        entry.magnet_uri = Some(bt_core::build_magnet_uri(
                                            info_hash.as_bytes(),
                                            &entry.snapshot.name,
                                            &entry.magnet_trackers,
                                        ));
                                        if let Some(ref ctrl_tx) = entry.metadata_ctrl_tx {
                                            let _ = ctrl_tx.send(MetadataControl::SetTrackers {
                                                trackers: entry.magnet_trackers.clone(),
                                                enable_dht: entry.snapshot.properties.enable_dht,
                                            });
                                        }
                                    }
                                    log_event(
                                        &event_tx_bg,
                                        info_hash,
                                        format!("[tracker] removed {url}"),
                                    );
                                    publish_snapshot(&torrents, &snapshot_tx);
                                    should_persist = true;
                                }
                            }
                            EngineCommand::ReorderTracker {
                                info_hash,
                                url,
                                move_up,
                            } => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    if let Some(pos) = entry
                                        .snapshot
                                        .trackers
                                        .iter()
                                        .position(|t| t.url == url)
                                    {
                                        let target = if move_up {
                                            pos.checked_sub(1)
                                        } else if pos + 1 < entry.snapshot.trackers.len() {
                                            Some(pos + 1)
                                        } else {
                                            None
                                        };
                                        if let Some(other) = target {
                                            entry.snapshot.trackers.swap(pos, other);
                                            for (i, t) in
                                                entry.snapshot.trackers.iter_mut().enumerate()
                                            {
                                                t.tier = i;
                                            }
                                            let tiers =
                                                tiers_from_trackers(&entry.snapshot.trackers);
                                            entry.snapshot.properties.tracker_tiers = tiers.clone();
                                            if let Some(ref shared) = entry.shared {
                                                let mut st = lock_state(shared);
                                                st.trackers = entry.snapshot.trackers.clone();
                                                st.meta.announce_list = tiers.clone();
                                                st.properties.tracker_tiers = tiers;
                                            }
                                            publish_snapshot(&torrents, &snapshot_tx);
                                            should_persist = true;
                                        }
                                    }
                                }
                            }
                            EngineCommand::UpdateSettings(new_settings) => {
                                let mut settings = *new_settings;
                                settings.transfer_history_days =
                                    clamp_transfer_history_days(settings.transfer_history_days);
                                let (
                                    prev_lpd,
                                    prev_transport_mode,
                                    prev_effective_transport,
                                    prev_upnp,
                                    prev_nat_pmp,
                                    prev_listen_port,
                                    prev_proxy,
                                ) = {
                                    let cur = lock_settings(&settings_coord);
                                    (
                                        cur.enable_lpd,
                                        cur.transport_mode,
                                        effective_transport_mode(&cur),
                                        cur.enable_upnp,
                                        cur.enable_nat_pmp,
                                        cur.listen_port,
                                        ProxyConfig::from_settings(&cur),
                                    )
                                };
                                if settings.transport_mode == TransportMode::TcpOnly {
                                    settings.enable_utp = false;
                                } else if !settings.enable_utp
                                    && settings.transport_mode == prev_transport_mode
                                {
                                    settings.transport_mode = TransportMode::TcpOnly;
                                } else {
                                    settings.enable_utp = true;
                                }
                                let (
                                    upnp,
                                    nat_pmp,
                                    enable_dht,
                                    down_bps,
                                    up_bps,
                                    limit_local_peer_bandwidth,
                                ) = (
                                    settings.enable_upnp,
                                    settings.enable_nat_pmp,
                                    settings.enable_dht,
                                    settings.max_download_kbps.saturating_mul(1024),
                                    settings.max_upload_kbps.saturating_mul(1024),
                                    settings.limit_local_peer_bandwidth,
                                );
                                if let Some(ref sp) = settings_path {
                                    let _ = save_settings(sp, &settings);
                                }
                                let next_lpd = settings.enable_lpd;
                                let new_listen_port = settings.listen_port;
                                let new_proxy = ProxyConfig::from_settings(&settings);
                                let invalid_proxy_configured =
                                    settings.proxy_type != ProxyType::None && new_proxy.is_none();
                                let new_effective_transport = effective_transport_mode(&settings);
                                let transport_changed =
                                    settings.transport_mode != prev_transport_mode;
                                let effective_transport_changed =
                                    new_effective_transport != prev_effective_transport;
                                let proxy_changed = new_proxy != prev_proxy;
                                *lock_settings(&settings_coord) = settings;
                                *lock_proxy(&res_coord.proxy) = new_proxy.clone();
                                if let Some(ref mux) = res_coord.utp_mux {
                                    mux.set_accept_inbound(transport_allowed(
                                        new_effective_transport,
                                        true,
                                    ));
                                }
                                if effective_transport_changed {
                                    res_coord
                                        .transport_mode_tx
                                        .send_replace(new_effective_transport);
                                }
                                if transport_changed {
                                    should_persist = true;
                                }
                                if proxy_changed {
                                    let proxy_msg = match &new_proxy {
                                        Some(p) => format!(
                                            "[{}] [proxy] enabled: {} (UDP/DHT/LSD/uTP/holepunch/portmap suppressed)",
                                            magnet::timestamp_hms(),
                                            p.summary()
                                        ),
                                        None => format!(
                                            "[{}] [proxy] disabled (direct connections restored)",
                                            magnet::timestamp_hms()
                                        ),
                                    };
                                    let _ = event_tx_bg.send(EngineEvent::Log {
                                        info_hash: None,
                                        message: proxy_msg,
                                    });
                                } else if invalid_proxy_configured {
                                    let _ = event_tx_bg.send(EngineEvent::Log {
                                        info_hash: None,
                                        message: format!(
                                            "[{}] [proxy] ignored invalid proxy settings (empty host or port 0)",
                                            magnet::timestamp_hms()
                                        ),
                                    });
                                }
                                if !prev_lpd && next_lpd && new_proxy.is_none() {
                                    for (&ih, entry) in &torrents {
                                        if let Some(ref shared) = entry.shared {
                                            if is_lpd_enabled_for_torrent(shared, &settings_coord) {
                                                let _ = res_coord.lsd_announce_tx.try_send(ih);
                                            }
                                        }
                                    }
                                }
                                res_coord.local_limit_tx.send_replace(limit_local_peer_bandwidth);
                                res_coord.down_limiter.set_rate_bps(down_bps);
                                sync_global_upload_limit(
                                    &torrents,
                                    &settings_coord,
                                    &res_coord.up_limiter,
                                );
                                let global_upload_slots =
                                    lock_settings(&settings_coord).upload_slots_per_torrent;
                                for entry in torrents.values() {
                                    if let Some(ref shared) = entry.shared {
                                        let mut st = lock_state(shared);
                                        let seeding = st.our_bitfield.is_complete();
                                        let slots =
                                            effective_upload_slots(&st, global_upload_slots);
                                        st.choker.rechoke(seeding, slots, false);
                                    }
                                }
                                let down_label = if down_bps == 0 {
                                    "unlimited".to_owned()
                                } else {
                                    format!("{} kB/s", down_bps / 1024)
                                };
                                let up_label = if up_bps == 0 {
                                    "unlimited".to_owned()
                                } else {
                                    format!("{} kB/s", up_bps / 1024)
                                };
                                let _ = event_tx_bg.send(EngineEvent::Log {
                                    info_hash: None,
                                    message: format!(
                                        "[{}] [settings] updated global preferences (down: {down_label}, up: {up_label})",
                                        magnet::timestamp_hms()
                                    ),
                                });
                                if enable_dht && new_proxy.is_none() {
                                    let needs_start = lock_dht(&dht_coord).is_none()
                                        && dht_start_task
                                            .as_ref()
                                            .is_none_or(JoinHandle::is_finished);
                                    if needs_start {
                                        let dht_bg = Arc::clone(&dht_coord);
                                        let settings_bg = Arc::clone(&settings_coord);
                                        dht_start_task = Some(tokio::spawn(async move {
                                            if let Ok(client) = DhtClient::spawn_public().await {
                                                let still_allowed = {
                                                    let s = lock_settings(&settings_bg);
                                                    s.enable_dht
                                                        && ProxyConfig::from_settings(&s).is_none()
                                                };
                                                if still_allowed {
                                                    *lock_dht(&dht_bg) = Some(client);
                                                }
                                            }
                                        }));
                                    }
                                } else {
                                    if let Some(task) = dht_start_task.take() {
                                        task.abort();
                                    }
                                    *lock_dht(&dht_coord) = None;
                                    last_dht_nodes = 0;
                                    publish_snapshot_with_dht(&torrents, 0, &snapshot_tx);
                                }
                                let map_port = if new_listen_port != 0 {
                                    new_listen_port
                                } else {
                                    effective_port
                                };
                                let port_map_changed = upnp != prev_upnp
                                    || nat_pmp != prev_nat_pmp
                                    || new_listen_port != prev_listen_port
                                    || new_proxy.is_some() != prev_proxy.is_some();
                                if port_map_changed {
                                    let prev_mapped = lock_mapped_port(&port_map_coord).take();
                                    if new_proxy.is_some() || (!upnp && !nat_pmp) {
                                        if let Some(prev) = prev_mapped {
                                            spawn_port_unmapping(prev, event_tx_bg.clone());
                                        }
                                    } else if prev_mapped.is_some() || session_path.is_some() {
                                        spawn_port_remapping(
                                            prev_mapped,
                                            map_port,
                                            upnp,
                                            nat_pmp,
                                            Arc::clone(&port_map_coord),
                                            event_tx_bg.clone(),
                                        );
                                    }
                                }
                                transfer_history.attribute(&res_coord.traffic);
                                let history_snap = transfer_history.snapshot(&settings_coord);
                                if history_snap != last_history_snap {
                                    last_history_snap = history_snap;
                                    publish_snapshot_with_history(
                                        &torrents,
                                        history_snap,
                                        &snapshot_tx,
                                    );
                                }
                                should_eval_queue = true;
                            }
                            EngineCommand::ResetTransferHistory => {
                                transfer_history.reset(&res_coord.traffic);
                                last_history_snap = transfer_history.snapshot(&settings_coord);
                                if let Some(ref persister) = session_persister {
                                    let job = prepare_persist_job(
                                        &torrents,
                                        &dht_coord,
                                        &res_coord,
                                        &settings_coord,
                                        &transfer_history.ledger,
                                    );
                                    persister.flush_bounded(job).await;
                                    transfer_history.dirty = false;
                                }
                                publish_snapshot_with_history(
                                    &torrents,
                                    last_history_snap,
                                    &snapshot_tx,
                                );
                                let _ = event_tx_bg.send(EngineEvent::Log {
                                    info_hash: None,
                                    message: format!(
                                        "[{}] [history] transfer usage history reset",
                                        magnet::timestamp_hms()
                                    ),
                                });
                            }
                            EngineCommand::DisconnectPeer { info_hash, addr } => {
                                if let Ok(sock) = addr.parse::<SocketAddr>() {
                                    let sock = normalize_socket_addr(sock);
                                    if let Some(entry) = torrents.get(&info_hash) {
                                        if let Some(ref shared) = entry.shared {
                                            let mut st = lock_state(shared);
                                            st.disconnected_peers.insert(sock);
                                            st.peers.remove(&sock);
                                        }
                                        log_event(
                                            &event_tx_bg,
                                            info_hash,
                                            format!("[peer] requested disconnect of {sock}"),
                                        );
                                    }
                                }
                            }
                            EngineCommand::BanPeerIp { ip } => {
                                let parsed_ip = ip
                                    .parse::<IpAddr>()
                                    .ok()
                                    .or_else(|| ip.parse::<SocketAddr>().ok().map(|s| s.ip()))
                                    .map(normalize_ip);
                                if let Some(ip_addr) = parsed_ip {
                                    lock_banned(&banned_coord).insert(ip_addr);
                                    for entry in torrents.values() {
                                        if let Some(ref shared) = entry.shared {
                                            let mut st = lock_state(shared);
                                            let matching: Vec<SocketAddr> = st
                                                .peers
                                                .keys()
                                                .copied()
                                                .filter(|s| s.ip() == ip_addr)
                                                .collect();
                                            for sock in matching {
                                                st.disconnected_peers.insert(sock);
                                                st.peers.remove(&sock);
                                            }
                                        }
                                    }
                                    let _ = event_tx_bg.send(EngineEvent::Log {
                                        info_hash: None,
                                        message: format!(
                                            "[{}] [ban] banned IP {ip_addr} for this session",
                                            magnet::timestamp_hms()
                                        ),
                                    });
                                }
                            }
                            EngineCommand::Pause(info_hash) => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    entry.metadata_ctrl_tx = None;
                                    if let Some(task) = entry.task.take() {
                                        task.abort();
                                    }
                                    tracker_tasks.retain(|(h, _), handle| {
                                        if *h == info_hash {
                                            handle.abort();
                                            false
                                        } else {
                                            true
                                        }
                                    });
                                    if let Some(ref shared) = entry.shared {
                                        let mut st = lock_state(shared);
                                        st.stream_cursor = None;
                                        st.status = TorrentStatus::Paused;
                                        st.desired_status = TorrentStatus::Paused;
                                        st.cancel_current_run();
                                        st.down_speed.reset();
                                        st.up_speed.reset();
                                        st.peers.clear();
                                        st.peer_down_speeds.clear();
                                        st.peer_up_speeds.clear();
                                        st.choker.clear();
                                    }
                                    entry.desired_status = TorrentStatus::Paused;
                                    entry.snapshot.status = TorrentStatus::Paused;
                                    entry.snapshot.connected_peers = 0;
                                    entry.snapshot.download_rate_bps = 0;
                                    entry.snapshot.upload_rate_bps = 0;
                                    entry.snapshot.peers.clear();
                                    entry.snapshot.streaming_file_index = None;
                                    entry.snapshot.stream_url = None;
                                    let _ = event_tx_bg.send(EngineEvent::StatusChanged {
                                        info_hash,
                                        status: TorrentStatus::Paused,
                                    });
                                    publish_snapshot(&torrents, &snapshot_tx);
                                    should_persist = true;
                                    should_eval_queue = true;
                                }
                            }
                            EngineCommand::Stop(info_hash) => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    entry.metadata_ctrl_tx = None;
                                    if let Some(task) = entry.task.take() {
                                        task.abort();
                                    }
                                    tracker_tasks.retain(|(h, _), handle| {
                                        if *h == info_hash {
                                            handle.abort();
                                            false
                                        } else {
                                            true
                                        }
                                    });
                                    let stop_announce_info = if let Some(ref shared) = entry.shared {
                                        let mut st = lock_state(shared);
                                        st.stream_cursor = None;
                                        st.status = TorrentStatus::Stopped;
                                        st.desired_status = TorrentStatus::Stopped;
                                        st.cancel_current_run();
                                        st.down_speed.reset();
                                        st.up_speed.reset();
                                        st.peers.clear();
                                        st.peer_down_speeds.clear();
                                        st.peer_up_speeds.clear();
                                        st.choker.clear();
                                        let tiers = st.meta.tracker_tiers();
                                        let total = st.meta.total_length();
                                        let left = if st.our_bitfield.is_complete() {
                                            0
                                        } else {
                                            total.saturating_sub(st.downloaded_bytes)
                                        };
                                        Some((tiers, st.uploaded_bytes, st.downloaded_bytes, left))
                                    } else {
                                        None
                                    };
                                    entry.desired_status = TorrentStatus::Stopped;
                                    entry.snapshot.status = TorrentStatus::Stopped;
                                    entry.snapshot.connected_peers = 0;
                                    entry.snapshot.download_rate_bps = 0;
                                    entry.snapshot.upload_rate_bps = 0;
                                    entry.snapshot.peers.clear();
                                    entry.snapshot.streaming_file_index = None;
                                    entry.snapshot.stream_url = None;
                                    let _ = event_tx_bg.send(EngineEvent::StatusChanged {
                                        info_hash,
                                        status: TorrentStatus::Stopped,
                                    });
                                    publish_snapshot(&torrents, &snapshot_tx);
                                    should_persist = true;
                                    should_eval_queue = true;

                                    // Fire background event=stopped tracker announce without blocking Stop.
                                    if let Some((tiers, uploaded, downloaded, left)) =
                                        stop_announce_info
                                    {
                                        if !tiers.is_empty() {
                                            let settings_bg = Arc::clone(&settings_coord);
                                            let wire_bg = res_coord.traffic.wire();
                                            let event_bg = event_tx_bg.clone();
                                            tokio::spawn(async move {
                                                let _ = announce_event_to_trackers(
                                                    &tiers,
                                                    info_hash,
                                                    peer_id,
                                                    effective_port,
                                                    uploaded,
                                                    downloaded,
                                                    left,
                                                    Some(AnnounceEvent::Stopped),
                                                    &settings_bg,
                                                    None,
                                                    None,
                                                    Some(wire_bg),
                                                    &event_bg,
                                                )
                                                .await;
                                            });
                                        }
                                    }
                                }
                            }
                            EngineCommand::Resume(info_hash) => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    // Always reap exited worker handles so Start/Resume is self-healing.
                                    if entry.task.as_ref().is_some_and(JoinHandle::is_finished) {
                                        entry.task = None;
                                    }

                                    if entry.snapshot.status == TorrentStatus::Checking {
                                        // Mark desired state Active so Checking transitions directly
                                        // into Downloading/Seeding as soon as disk verification completes.
                                        entry.desired_status = TorrentStatus::Downloading;
                                        if let Some(ref shared) = entry.shared {
                                            lock_state(shared).desired_status =
                                                TorrentStatus::Downloading;
                                            if entry.task.is_none() {
                                                let already_checked = {
                                                    let mut st = lock_state(shared);
                                                    st.begin_new_run();
                                                    st.checked_on_disk
                                                };
                                                entry.task = Some(spawn_torrent_worker(
                                                    Arc::clone(shared),
                                                    already_checked,
                                                    peer_id,
                                                    effective_port,
                                                    Arc::clone(&banned_coord),
                                                    Arc::clone(&settings_coord),
                                                    Arc::clone(&dht_coord),
                                                    internal_tx.clone(),
                                                    event_tx_bg.clone(),
                                                ));
                                            }
                                        }
                                        should_persist = true;
                                    } else if matches!(
                                        entry.snapshot.status,
                                        TorrentStatus::Paused
                                            | TorrentStatus::Stopped
                                            | TorrentStatus::Queued
                                            | TorrentStatus::Error
                                            | TorrentStatus::Downloading
                                            | TorrentStatus::Seeding
                                    ) {
                                        if let Some(ref shared) = entry.shared {
                                            let next_status = {
                                                let mut st = lock_state(shared);
                                                st.clear_tracker_backoffs();
                                                let target = if st.is_wanted_complete() {
                                                    TorrentStatus::Seeding
                                                } else {
                                                    TorrentStatus::Downloading
                                                };
                                                st.status = target;
                                                st.desired_status = target;
                                                if entry.task.is_none() {
                                                    st.begin_new_run();
                                                }
                                                target
                                            };
                                            let was_inactive = matches!(
                                                entry.snapshot.status,
                                                TorrentStatus::Paused
                                                    | TorrentStatus::Stopped
                                                    | TorrentStatus::Queued
                                                    | TorrentStatus::Error
                                            );
                                            entry.desired_status = next_status;
                                            entry.snapshot.status = next_status;
                                            if entry.task.is_none() {
                                                entry.task = Some(spawn_torrent_worker(
                                                    Arc::clone(shared),
                                                    true,
                                                    peer_id,
                                                    effective_port,
                                                    Arc::clone(&banned_coord),
                                                    Arc::clone(&settings_coord),
                                                    Arc::clone(&dht_coord),
                                                    internal_tx.clone(),
                                                    event_tx_bg.clone(),
                                                ));
                                            }
                                            if was_inactive {
                                                let _ = event_tx_bg.send(EngineEvent::StatusChanged {
                                                    info_hash,
                                                    status: entry.snapshot.status,
                                                });
                                                publish_snapshot(&torrents, &snapshot_tx);
                                                should_persist = true;
                                                should_eval_queue = true;
                                            }
                                        } else if entry.task.is_none() {
                                            entry.desired_status = TorrentStatus::Downloading;
                                            entry.snapshot.status = TorrentStatus::FetchingMetadata;
                                            log_event(
                                                &event_tx_bg,
                                                info_hash,
                                                "[magnet] retrying metadata fetch".to_owned(),
                                            );
                                            let (handle, ctrl_tx) = spawn_metadata_fetcher(
                                                MetadataFetchContext {
                                                    info_hash,
                                                    trackers: entry.magnet_trackers.clone(),
                                                    torrent_enable_dht: entry
                                                        .snapshot
                                                        .properties
                                                        .enable_dht,
                                                    peer_id,
                                                    listen_port: effective_port,
                                                    dht: Arc::clone(&dht_coord),
                                                    settings: Arc::clone(&settings_coord),
                                                    utp_mux: res_coord.utp_mux.clone(),
                                                    wire_counters: res_coord.traffic.wire(),
                                                    geoip: Arc::clone(&res_coord.geoip),
                                                },
                                                meta_tx.clone(),
                                                meta_progress_tx.clone(),
                                                event_tx_bg.clone(),
                                            );
                                            entry.task = Some(handle);
                                            entry.metadata_ctrl_tx = Some(ctrl_tx);
                                            let _ = event_tx_bg.send(EngineEvent::StatusChanged {
                                                info_hash,
                                                status: entry.snapshot.status,
                                            });
                                            publish_snapshot(&torrents, &snapshot_tx);
                                            should_persist = true;
                                            should_eval_queue = true;
                                        }
                                    }
                                }
                            }
                            EngineCommand::StartStream {
                                info_hash,
                                file_index,
                                reply,
                            } => {
                                let Some(addr) = stream_addr else {
                                    let _ = reply.send(Err(
                                        "local HTTP streaming server is unavailable".to_owned(),
                                    ));
                                    continue;
                                };
                                let Some(entry) = torrents.get_mut(&info_hash) else {
                                    let _ = reply.send(Err("torrent not found".to_owned()));
                                    continue;
                                };
                                let Some(shared) = entry.shared.clone() else {
                                    let _ = reply.send(Err(
                                        "torrent metadata is not ready yet".to_owned(),
                                    ));
                                    continue;
                                };
                                let validated = {
                                    let st = lock_state(&shared);
                                    let win = StreamCursor::default_window_pieces(
                                        st.meta.info.piece_length,
                                    );
                                    StreamCursor::for_file(&st.meta.info, file_index, win).map(
                                        |cursor| {
                                            let name = st
                                                .meta
                                                .info
                                                .file_name(file_index)
                                                .unwrap_or_else(|| st.meta.info.name.clone());
                                            (cursor, name)
                                        },
                                    )
                                };
                                let Some((mut cursor, file_name)) = validated else {
                                    let _ = reply.send(Err(format!(
                                        "file index {file_index} out of bounds or empty"
                                    )));
                                    continue;
                                };

                                // If the streamed file was previously skipped, promote it to High.
                                if entry.file_priorities.get(file_index)
                                    == Some(&FilePriority::Skip)
                                {
                                    let eval = apply_file_priorities_update(
                                        entry,
                                        info_hash,
                                        &[(file_index, FilePriority::High)],
                                        peer_id,
                                        effective_port,
                                        &banned_coord,
                                        &settings_coord,
                                        &dht_coord,
                                        &internal_tx,
                                        &event_tx_bg,
                                    );
                                    should_eval_queue |= eval;
                                    should_persist = true;
                                }

                                // Reap exited worker handle before checking active status.
                                if entry.task.as_ref().is_some_and(JoinHandle::is_finished) {
                                    entry.task = None;
                                }

                                // Set streaming priority cursor and wake peer sessions.
                                {
                                    let mut st = lock_state(&shared);
                                    cursor.advance_past_verified(&st.our_bitfield);
                                    st.stream_cursor = Some(cursor);
                                    let next_rev = st.priority_tx.borrow().wrapping_add(1);
                                    let _ = st.priority_tx.send(next_rev);
                                }

                                // Resume torrent if inactive or ensure worker is running.
                                if entry.snapshot.status == TorrentStatus::Checking {
                                    entry.desired_status = TorrentStatus::Downloading;
                                    lock_state(&shared).desired_status = TorrentStatus::Downloading;
                                    if entry.task.is_none() {
                                        let already_checked = {
                                            let mut st = lock_state(&shared);
                                            st.begin_new_run();
                                            st.checked_on_disk
                                        };
                                        entry.task = Some(spawn_torrent_worker(
                                            Arc::clone(&shared),
                                            already_checked,
                                            peer_id,
                                            effective_port,
                                            Arc::clone(&banned_coord),
                                            Arc::clone(&settings_coord),
                                            Arc::clone(&dht_coord),
                                            internal_tx.clone(),
                                            event_tx_bg.clone(),
                                        ));
                                    }
                                    should_persist = true;
                                } else {
                                    let was_inactive = matches!(
                                        entry.snapshot.status,
                                        TorrentStatus::Paused
                                            | TorrentStatus::Stopped
                                            | TorrentStatus::Queued
                                            | TorrentStatus::Error
                                    );
                                    if was_inactive || entry.task.is_none() {
                                        let next_status = {
                                            let mut st = lock_state(&shared);
                                            st.clear_tracker_backoffs();
                                            let target = if st.is_wanted_complete() {
                                                TorrentStatus::Seeding
                                            } else {
                                                TorrentStatus::Downloading
                                            };
                                            st.status = target;
                                            st.desired_status = target;
                                            if entry.task.is_none() {
                                                st.begin_new_run();
                                            }
                                            target
                                        };
                                        entry.desired_status = next_status;
                                        entry.snapshot.status = next_status;
                                        if entry.task.is_none() {
                                            entry.task = Some(spawn_torrent_worker(
                                                Arc::clone(&shared),
                                                true,
                                                peer_id,
                                                effective_port,
                                                Arc::clone(&banned_coord),
                                                Arc::clone(&settings_coord),
                                                Arc::clone(&dht_coord),
                                                internal_tx.clone(),
                                                event_tx_bg.clone(),
                                            ));
                                        }
                                        if was_inactive {
                                            let _ = event_tx_bg.send(EngineEvent::StatusChanged {
                                                info_hash,
                                                status: entry.snapshot.status,
                                            });
                                            should_persist = true;
                                            should_eval_queue = true;
                                        }
                                    }
                                }

                                let url = stream_url_for(addr, info_hash, file_index);
                                entry.snapshot.streaming_file_index = Some(file_index);
                                entry.snapshot.stream_url = Some(url.clone());
                                log_event(
                                    &event_tx_bg,
                                    info_hash,
                                    format!(
                                        "[stream] streaming '{file_name}' (file #{file_index}) at {url}"
                                    ),
                                );
                                publish_snapshot(&torrents, &snapshot_tx);
                                let _ = reply.send(Ok(url));
                            }
                            EngineCommand::StopStream { info_hash } => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    if let Some(ref shared) = entry.shared {
                                        let mut st = lock_state(shared);
                                        st.stream_cursor = None;
                                        let next_rev = st.priority_tx.borrow().wrapping_add(1);
                                        let _ = st.priority_tx.send(next_rev);
                                    }
                                    if entry.snapshot.streaming_file_index.is_some()
                                        || entry.snapshot.stream_url.is_some()
                                    {
                                        entry.snapshot.streaming_file_index = None;
                                        entry.snapshot.stream_url = None;
                                        log_event(
                                            &event_tx_bg,
                                            info_hash,
                                            "[stream] stopped streaming".to_owned(),
                                        );
                                        publish_snapshot(&torrents, &snapshot_tx);
                                    }
                                }
                            }
                            EngineCommand::Remove { info_hash, delete_files } => {
                                if let Some(mut entry) = torrents.remove(&info_hash) {
                                    if let Some(task) = entry.task.take() {
                                        task.abort();
                                    }
                                    tracker_tasks.retain(|(h, _), handle| {
                                        if *h == info_hash {
                                            handle.abort();
                                            false
                                        } else {
                                            true
                                        }
                                    });
                                    let delete_target = if let Some(ref shared) = entry.shared {
                                        let mut st = lock_state(shared);
                                        st.stream_cursor = None;
                                        st.status = TorrentStatus::Stopped;
                                        st.desired_status = TorrentStatus::Stopped;
                                        st.cancel_current_run();
                                        st.peers.clear();
                                        st.peer_down_speeds.clear();
                                        st.peer_up_speeds.clear();
                                        st.choker.clear();
                                        let is_multi_file =
                                            matches!(st.meta.info.mode, FileMode::MultiFile { .. });
                                        Some((st.meta.info.name.clone(), is_multi_file))
                                    } else {
                                        None
                                    };
                                    lock_registry(&reg_coord).remove(&info_hash);
                                    drop(entry.shared.take());
                                    if delete_files {
                                        if let Some((target_name, is_multi_file)) = delete_target {
                                            let delete_dir = entry.download_dir.clone();
                                            let target_for_io = target_name.clone();
                                            match timeout(
                                                ENGINE_DELETE_DATA_TIMEOUT,
                                                tokio::task::spawn_blocking(move || {
                                                    remove_torrent_data_on_disk(
                                                        &delete_dir,
                                                        &target_for_io,
                                                        is_multi_file,
                                                    )
                                                }),
                                            )
                                            .await
                                            {
                                                Ok(Ok(Ok(()))) => {}
                                                Ok(Ok(Err(err))) => {
                                                    log_event(
                                                        &event_tx_bg,
                                                        info_hash,
                                                        format!(
                                                            "[remove] failed to delete local data for '{target_name}': {err}"
                                                        ),
                                                    );
                                                }
                                                Ok(Err(err)) => {
                                                    log_event(
                                                        &event_tx_bg,
                                                        info_hash,
                                                        format!(
                                                            "[remove] disk delete task failed for '{target_name}': {err}"
                                                        ),
                                                    );
                                                }
                                                Err(_) => {
                                                    log_event(
                                                        &event_tx_bg,
                                                        info_hash,
                                                        format!(
                                                            "[remove] deleting local data for '{target_name}' timed out in foreground; continuing in background"
                                                        ),
                                                    );
                                                }
                                            }
                                        }
                                    }
                                    normalize_queue_positions(&mut torrents);
                                    let _ = event_tx_bg.send(EngineEvent::TorrentRemoved(info_hash));
                                    publish_snapshot(&torrents, &snapshot_tx);
                                    should_persist = true;
                                    should_eval_queue = true;
                                }
                            }
                            EngineCommand::Shutdown => {
                                let active_mapped = lock_mapped_port(&port_map_coord).take();
                                if let Some(mapped) = active_mapped {
                                    let ts = magnet::timestamp_hms();
                                    let message = match timeout(
                                        Duration::from_millis(1500),
                                        unmap_inbound_port(&mapped),
                                    )
                                    .await
                                    {
                                        Ok(Ok(())) => {
                                            format!("[{ts}] [portmap] {}", mapped.release_summary())
                                        }
                                        Ok(Err(err)) => {
                                            format!("[{ts}] [portmap] release failed: {err}")
                                        }
                                        Err(_) => {
                                            format!("[{ts}] [portmap] release timed out")
                                        }
                                    };
                                    let _ = event_tx_bg.send(EngineEvent::Log {
                                        info_hash: None,
                                        message,
                                    });
                                }
                                transfer_history.attribute(&res_coord.traffic);
                                if let Some(persister) = session_persister.take() {
                                    let job = prepare_persist_job(
                                        &torrents,
                                        &dht_coord,
                                        &res_coord,
                                        &settings_coord,
                                        &transfer_history.ledger,
                                    );
                                    persister.flush_bounded(job).await;
                                    persister.abort();
                                    transfer_history.dirty = false;
                                }
                                for (_, task) in tracker_tasks.drain() {
                                    task.abort();
                                }
                                for (_, mut entry) in torrents.drain() {
                                    if let Some(ref shared) = entry.shared {
                                        lock_state(shared).cancel_current_run();
                                    }
                                    if let Some(task) = entry.task.take() {
                                        task.abort();
                                    }
                                }
                                if let Some(task) = dht_start_task.take() {
                                    task.abort();
                                }
                                *lock_dht(&dht_coord) = None;
                                lsd_task.abort();
                                if let Some(ref task) = inbound_v4_task {
                                    task.abort();
                                }
                                if let Some(ref task) = inbound_v6_task {
                                    task.abort();
                                }
                                if let Some(ref task) = utp_accept_task {
                                    task.abort();
                                }
                                if let Some(ref mux) = res_coord.utp_mux {
                                    mux.shutdown();
                                }
                                if let Some(srv) = exit_guard.stream_server.take() {
                                    srv.shutdown();
                                }
                                lock_registry(&reg_coord).clear();
                                publish_snapshot(&torrents, &snapshot_tx);
                                exit_guard.clean_exit = true;
                                should_break = true;
                            }
                        }
                        if !should_break {
                            if should_eval_queue {
                                evaluate_queue(
                                    &mut torrents,
                                    &mut tracker_tasks,
                                    peer_id,
                                    effective_port,
                                    &banned_coord,
                                    &settings_coord,
                                    &dht_coord,
                                    &res_coord,
                                    &meta_tx,
                                    &meta_progress_tx,
                                    &internal_tx,
                                    &event_tx_bg,
                                    &snapshot_tx,
                                );
                            }
                            sync_global_upload_limit(
                                &torrents,
                                &settings_coord,
                                &res_coord.up_limiter,
                            );
                            if should_persist {
                                transfer_history.attribute(&res_coord.traffic);
                                if let Some(ref persister) = session_persister {
                                    let job = prepare_persist_job(
                                        &torrents,
                                        &dht_coord,
                                        &res_coord,
                                        &settings_coord,
                                        &transfer_history.ledger,
                                    );
                                    persister.enqueue(job);
                                    transfer_history.dirty = false;
                                }
                            }
                        }
                    }
                    _ = autosave_tick.tick() => {
                        tick_started = Some(Instant::now());
                        slow_tick_label = "autosave_tick";
                        transfer_history.attribute(&res_coord.traffic);
                        if let Some(ref persister) = session_persister {
                            let has_bad_peers = !lock_bad_peer_cooldowns(&res_coord.bad_peer_cooldowns).is_empty();
                            if !torrents.is_empty()
                                || current_dht_nodes(&dht_coord) > 0
                                || has_bad_peers
                                || transfer_history.dirty
                            {
                                let job = prepare_persist_job(
                                    &torrents,
                                    &dht_coord,
                                    &res_coord,
                                    &settings_coord,
                                    &transfer_history.ledger,
                                );
                                persister.enqueue(job);
                                transfer_history.dirty = false;
                            }
                        }
                    }
                    Some(progress) = meta_progress_rx.recv() => {
                        tick_started = Some(Instant::now());
                        slow_tick_label = "meta_progress_rx";
                        match progress {
                            MetadataProgress::TrackerUpdated {
                                info_hash,
                                url,
                                status,
                                update_in_secs,
                                seeds,
                                peers,
                                announcing,
                                is_error,
                            } => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    if entry.shared.is_none()
                                        && entry.snapshot.status == TorrentStatus::FetchingMetadata
                                    {
                                        if let Some(tr) = entry
                                            .snapshot
                                            .trackers
                                            .iter_mut()
                                            .find(|t| t.url == url)
                                        {
                                            tr.status = status;
                                            tr.update_in_secs = update_in_secs;
                                            tr.seeds = seeds;
                                            tr.peers = peers;
                                            tr.announcing = announcing;
                                            tr.is_error = is_error;
                                        }
                                        entry.snapshot.seeds = entry
                                            .snapshot
                                            .trackers
                                            .iter()
                                            .map(|t| t.seeds)
                                            .max()
                                            .unwrap_or(0);
                                        publish_snapshot(&torrents, &snapshot_tx);
                                    }
                                }
                            }
                            MetadataProgress::PeerConnected { info_hash, peer } => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    if entry.shared.is_none()
                                        && entry.snapshot.status == TorrentStatus::FetchingMetadata
                                    {
                                        if let Some(existing) = entry
                                            .snapshot
                                            .peers
                                            .iter_mut()
                                            .find(|p| p.addr == peer.addr)
                                        {
                                            *existing = peer;
                                        } else {
                                            entry.snapshot.peers.push(peer);
                                            entry.snapshot.peers.sort_by(|a, b| a.addr.cmp(&b.addr));
                                        }
                                        entry.snapshot.connected_peers = entry.snapshot.peers.len();
                                        publish_snapshot(&torrents, &snapshot_tx);
                                    }
                                }
                            }
                            MetadataProgress::PeerDisconnected { info_hash, addr } => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    if entry.shared.is_none() {
                                        let addr_str = addr.to_string();
                                        let before = entry.snapshot.peers.len();
                                        entry.snapshot.peers.retain(|p| p.addr != addr_str);
                                        if entry.snapshot.peers.len() != before {
                                            entry.snapshot.connected_peers =
                                                entry.snapshot.peers.len();
                                            publish_snapshot(&torrents, &snapshot_tx);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Some(outcome) = meta_rx.recv() => {
                        tick_started = Some(Instant::now());
                        slow_tick_label = "meta_rx";
                        match outcome {
                            MetadataOutcome::Ready { info_hash, meta, info_bytes } => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    entry.metadata_ctrl_tx = None;
                                    if matches!(
                                        entry.snapshot.status,
                                        TorrentStatus::Stopped | TorrentStatus::Paused
                                    ) {
                                        continue;
                                    }
                                    entry.snapshot.peers.clear();
                                    entry.snapshot.connected_peers = 0;
                                    let meta = *meta;
                                    let num_pieces = meta.num_pieces();
                                    let num_files = meta_file_count(&meta);
                                    let file_prios = if entry.file_priorities.len() == num_files {
                                        entry.file_priorities.clone()
                                    } else {
                                        file_priorities_from_selected(
                                            num_files,
                                            &entry.selected_files,
                                        )
                                    };
                                    entry.file_priorities = file_prios.clone();
                                    entry.selected_files =
                                        file_prios.iter().map(|p| p.is_wanted()).collect();
                                    let canonical_dir = canonicalize_dir(&entry.download_dir);
                                    let enable_dht =
                                        !meta.info.private && entry.snapshot.properties.enable_dht;
                                    let shared = build_shared_state(
                                        meta.clone(),
                                        &canonical_dir,
                                        entry.snapshot.priority,
                                        entry.snapshot.sequential_download,
                                        TorrentStatus::Downloading,
                                        TorrentStatus::Downloading,
                                        &file_prios,
                                        enable_dht,
                                        res_coord.clone(),
                                    );
                                    lock_registry(&reg_coord).insert(info_hash, Arc::clone(&shared));

                                    entry.torrent_bytes = Some(build_torrent_bytes(&info_bytes, &meta.tracker_tiers()));
                                    entry.snapshot.name = meta.info.name.clone();
                                    entry.snapshot.total_bytes = meta.total_length();
                                    entry.snapshot.remaining_bytes =
                                        lock_state(&shared).wanted_remaining_bytes();
                                    entry.snapshot.piece_length = meta.info.piece_length;
                                    entry.snapshot.num_pieces = num_pieces;
                                    entry.snapshot.pieces = Bitfield::new(num_pieces);
                                    entry.snapshot.completed_pieces = 0;
                                    entry.snapshot.files = build_file_snapshots(&meta, &file_prios);
                                    entry.snapshot.trackers = build_initial_trackers(&meta);
                                    entry.snapshot.properties = TorrentProperties {
                                        tracker_tiers: meta.tracker_tiers(),
                                        enable_dht,
                                        ..TorrentProperties::default()
                                    };
                                    entry.snapshot.save_dir = canonical_dir.clone();
                                    entry.snapshot.save_path = canonical_dir.join(&meta.info.name);
                                    entry.snapshot.status = TorrentStatus::Downloading;
                                    entry.shared = Some(Arc::clone(&shared));
                                    entry.task = Some(spawn_torrent_worker(
                                        shared,
                                        false,
                                        peer_id,
                                        effective_port,
                                        Arc::clone(&banned_coord),
                                        Arc::clone(&settings_coord),
                                        Arc::clone(&dht_coord),
                                        internal_tx.clone(),
                                        event_tx_bg.clone(),
                                    ));
                                    log_event(
                                        &event_tx_bg,
                                        info_hash,
                                        format!(
                                            "[metadata] '{}' ready ({} pieces); switching Metadata -> Downloading",
                                            meta.info.name, num_pieces
                                        ),
                                    );
                                    let _ = event_tx_bg.send(EngineEvent::StatusChanged {
                                        info_hash,
                                        status: TorrentStatus::Downloading,
                                    });
                                    publish_snapshot(&torrents, &snapshot_tx);
                                    evaluate_queue(
                                        &mut torrents,
                                        &mut tracker_tasks,
                                        peer_id,
                                        effective_port,
                                        &banned_coord,
                                        &settings_coord,
                                        &dht_coord,
                                        &res_coord,
                                        &meta_tx,
                                        &meta_progress_tx,
                                        &internal_tx,
                                        &event_tx_bg,
                                        &snapshot_tx,
                                    );
                                    sync_global_upload_limit(
                                        &torrents,
                                        &settings_coord,
                                        &res_coord.up_limiter,
                                    );
                                    transfer_history.attribute(&res_coord.traffic);
                                    if let Some(ref persister) = session_persister {
                                        let job = prepare_persist_job(
                                            &torrents,
                                            &dht_coord,
                                            &res_coord,
                                            &settings_coord,
                                            &transfer_history.ledger,
                                        );
                                        persister.enqueue(job);
                                        transfer_history.dirty = false;
                                    }
                                }
                            }
                            MetadataOutcome::Failed { info_hash, message } => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    entry.task = None;
                                    entry.metadata_ctrl_tx = None;
                                    entry.snapshot.peers.clear();
                                    entry.snapshot.connected_peers = 0;
                                    entry.snapshot.status = TorrentStatus::Error;
                                    let _ = event_tx_bg.send(EngineEvent::Error {
                                        info_hash: Some(info_hash),
                                        message: format!(
                                            "metadata fetch failed: {message} (press Start to retry)"
                                        ),
                                    });
                                    publish_snapshot(&torrents, &snapshot_tx);
                                    evaluate_queue(
                                        &mut torrents,
                                        &mut tracker_tasks,
                                        peer_id,
                                        effective_port,
                                        &banned_coord,
                                        &settings_coord,
                                        &dht_coord,
                                        &res_coord,
                                        &meta_tx,
                                        &meta_progress_tx,
                                        &internal_tx,
                                        &event_tx_bg,
                                        &snapshot_tx,
                                    );
                                    sync_global_upload_limit(
                                        &torrents,
                                        &settings_coord,
                                        &res_coord.up_limiter,
                                    );
                                }
                            }
                        }
                    }
                    Some(update) = internal_rx.recv() => {
                        tick_started = Some(Instant::now());
                        slow_tick_label = "internal_rx";
                        if let Some(entry) = torrents.get_mut(&update.info_hash) {
                            let current_gen = entry
                                .shared
                                .as_ref()
                                .map(|s| lock_state(s).run_generation)
                                .unwrap_or(update.run_generation);
                            if update.run_generation != current_gen {
                                continue;
                            }
                            if matches!(
                                entry.snapshot.status,
                                TorrentStatus::Stopped
                                    | TorrentStatus::Paused
                                    | TorrentStatus::Queued
                            ) && !matches!(
                                update.status,
                                TorrentStatus::Stopped
                                    | TorrentStatus::Paused
                                    | TorrentStatus::Queued
                            ) {
                                continue;
                            }
                            let prev_status = entry.snapshot.status;
                            let status_changed = prev_status != update.status;
                            let pieces_changed =
                                entry.snapshot.completed_pieces != update.pieces.count_ones()
                                    && update.status != TorrentStatus::Checking;
                            entry.snapshot.downloaded_bytes = update.downloaded_bytes;
                            entry.snapshot.uploaded_bytes = update.uploaded_bytes;
                            entry.snapshot.remaining_bytes = update.remaining_bytes;
                            entry.snapshot.download_rate_bps = update.download_rate_bps;
                            entry.snapshot.upload_rate_bps = update.upload_rate_bps;
                            entry.snapshot.connected_peers = update.connected_peers;
                            entry.snapshot.seeds = update.seeds;
                            entry.snapshot.status = update.status;
                            entry.snapshot.completed_pieces = update.pieces.count_ones();
                            entry.snapshot.pieces = update.pieces;
                            entry.snapshot.elapsed_secs = update.elapsed_secs;
                            entry.snapshot.trackers = update.trackers;
                            entry.snapshot.peers = update.peers;
                            entry.snapshot.progress = update.progress;
                            let finished_now = update.status == TorrentStatus::Seeding
                                || (prev_status == TorrentStatus::Checking
                                    && update.status != TorrentStatus::Checking
                                    && update.remaining_bytes == 0
                                    && update.progress >= 1.0 - 1e-4
                                    && entry.snapshot.num_pieces > 0);
                            if entry.snapshot.completed_at.is_none() && finished_now {
                                entry.snapshot.completed_at = Some(now_unix_secs());
                            }
                            publish_snapshot(&torrents, &snapshot_tx);
                            if status_changed {
                                evaluate_queue(
                                    &mut torrents,
                                    &mut tracker_tasks,
                                    peer_id,
                                    effective_port,
                                    &banned_coord,
                                    &settings_coord,
                                    &dht_coord,
                                    &res_coord,
                                    &meta_tx,
                                    &meta_progress_tx,
                                    &internal_tx,
                                    &event_tx_bg,
                                    &snapshot_tx,
                                );
                                sync_global_upload_limit(
                                    &torrents,
                                    &settings_coord,
                                    &res_coord.up_limiter,
                                );
                            }
                            if status_changed || pieces_changed {
                                transfer_history.attribute(&res_coord.traffic);
                                if let Some(ref persister) = session_persister {
                                    let job = prepare_persist_job(
                                        &torrents,
                                        &dht_coord,
                                        &res_coord,
                                        &settings_coord,
                                        &transfer_history.ledger,
                                    );
                                    persister.enqueue(job);
                                    transfer_history.dirty = false;
                                }
                            }
                        }
                    }
                    else => {
                        exit_guard.clean_exit = true;
                        should_break = true;
                    }
                }
                if let Some(started) = tick_started {
                    let elapsed = started.elapsed();
                    if elapsed > ENGINE_SLOW_TICK_WARN_THRESHOLD {
                        let _ = event_tx_bg.send(EngineEvent::Log {
                            info_hash: None,
                            message: format!(
                                "[{}] [engine] slow coordinator tick in `{slow_tick_label}` ({:.2}s)",
                                magnet::timestamp_hms(),
                                elapsed.as_secs_f64()
                            ),
                        });
                    }
                }
                if should_break {
                    break;
                }
            }
        });

        EngineHandle {
            cmd_tx,
            snapshot_rx,
            event_tx,
            shutdown_done_rx,
            listen_addr,
            listen_addr_v6,
            utp_listen_addr,
            utp_listen_addr_v6,
            stream_addr,
            peer_id,
            dht: shared_dht,
            registry,
            traffic: engine_res.traffic,
            settings: shared_settings,
            up_limiter: engine_res.up_limiter,
            utp_mux: engine_res.utp_mux.clone(),
            geoip: Arc::clone(&engine_res.geoip),
        }
    }
}

/// Wraps raw BEP 9 `info_bytes` + tracker tiers into a valid `.torrent` bencoded dictionary.
fn build_torrent_bytes(info_bytes: &[u8], tracker_tiers: &[Vec<String>]) -> Vec<u8> {
    let mut root = Vec::with_capacity(info_bytes.len() + 64);
    root.push(b'd');
    if !tracker_tiers.is_empty() {
        let list = BencodeValue::List(
            tracker_tiers
                .iter()
                .map(|tier| {
                    BencodeValue::List(
                        tier.iter()
                            .map(|url| BencodeValue::Bytes(url.as_bytes().to_vec()))
                            .collect(),
                    )
                })
                .collect(),
        );
        root.extend_from_slice(b"13:announce-list");
        root.extend_from_slice(&list.encode());
    }
    root.extend_from_slice(b"4:info");
    root.extend_from_slice(info_bytes);
    root.push(b'e');
    root
}

fn spawn_port_mapping(
    local_port: u16,
    enable_upnp: bool,
    enable_nat_pmp: bool,
    active_port_map: SharedMappedPort,
    event_tx: broadcast::Sender<EngineEvent>,
) {
    spawn_port_remapping(
        None,
        local_port,
        enable_upnp,
        enable_nat_pmp,
        active_port_map,
        event_tx,
    );
}

fn spawn_port_unmapping(mapped: MappedPort, event_tx: broadcast::Sender<EngineEvent>) {
    tokio::spawn(async move {
        let ts = magnet::timestamp_hms();
        let message = match unmap_inbound_port(&mapped).await {
            Ok(()) => format!("[{ts}] [portmap] {}", mapped.release_summary()),
            Err(err) => format!("[{ts}] [portmap] release failed: {err}"),
        };
        let _ = event_tx.send(EngineEvent::Log {
            info_hash: None,
            message,
        });
    });
}

fn spawn_port_remapping(
    previous: Option<MappedPort>,
    local_port: u16,
    enable_upnp: bool,
    enable_nat_pmp: bool,
    active_port_map: SharedMappedPort,
    event_tx: broadcast::Sender<EngineEvent>,
) {
    tokio::spawn(async move {
        if let Some(prev) = previous {
            let ts = magnet::timestamp_hms();
            let message = match unmap_inbound_port(&prev).await {
                Ok(()) => format!("[{ts}] [portmap] {}", prev.release_summary()),
                Err(err) => format!("[{ts}] [portmap] release failed: {err}"),
            };
            let _ = event_tx.send(EngineEvent::Log {
                info_hash: None,
                message,
            });
        }
        if !enable_upnp && !enable_nat_pmp {
            return;
        }
        let ts = magnet::timestamp_hms();
        let message = match map_inbound_port(local_port, enable_upnp, enable_nat_pmp).await {
            Ok(mapped) => {
                let summary = mapped.summary();
                *lock_mapped_port(&active_port_map) = Some(mapped);
                format!("[{ts}] [portmap] {summary}")
            }
            Err(err) => format!("[{ts}] [portmap] {err}"),
        };
        let _ = event_tx.send(EngineEvent::Log {
            info_hash: None,
            message,
        });
    });
}

struct CoordinatorExitGuard {
    done_tx: watch::Sender<bool>,
    event_tx: broadcast::Sender<EngineEvent>,
    stream_server: Option<StreamServerHandle>,
    clean_exit: bool,
}

impl Drop for CoordinatorExitGuard {
    fn drop(&mut self) {
        if let Some(srv) = self.stream_server.take() {
            srv.shutdown();
        }
        if !self.clean_exit {
            let _ = self.event_tx.send(EngineEvent::Error {
                info_hash: None,
                message: "[engine] coordinator task exited unexpectedly".to_owned(),
            });
        }
        let _ = self.done_tx.send(true);
    }
}

fn engine_command_label(cmd: &EngineCommand) -> &'static str {
    match cmd {
        EngineCommand::AddTorrentBytes { .. } => "cmd::AddTorrentBytes",
        EngineCommand::AddTorrentFile { .. } => "cmd::AddTorrentFile",
        EngineCommand::AddTorrentConfigured { .. } => "cmd::AddTorrentConfigured",
        EngineCommand::AddMagnet { .. } => "cmd::AddMagnet",
        EngineCommand::AddMagnetConfigured { .. } => "cmd::AddMagnetConfigured",
        EngineCommand::AddResolvedTorrent { .. } => "cmd::AddResolvedTorrent",
        EngineCommand::Pause(_) => "cmd::Pause",
        EngineCommand::Resume(_) => "cmd::Resume",
        EngineCommand::Stop(_) => "cmd::Stop",
        EngineCommand::SetPriority { .. } => "cmd::SetPriority",
        EngineCommand::SetLabel { .. } => "cmd::SetLabel",
        EngineCommand::SetSelectedFiles { .. } => "cmd::SetSelectedFiles",
        EngineCommand::SetFilePriorities { .. } => "cmd::SetFilePriorities",
        EngineCommand::UpdateTorrentProperties { .. } => "cmd::UpdateTorrentProperties",
        EngineCommand::UpdateSettings(_) => "cmd::UpdateSettings",
        EngineCommand::ResetTransferHistory => "cmd::ResetTransferHistory",
        EngineCommand::DisconnectPeer { .. } => "cmd::DisconnectPeer",
        EngineCommand::BanPeerIp { .. } => "cmd::BanPeerIp",
        EngineCommand::AnnounceTracker { .. } => "cmd::AnnounceTracker",
        EngineCommand::AnnounceAllTrackers(_) => "cmd::AnnounceAllTrackers",
        EngineCommand::ForceRecheck(_) => "cmd::ForceRecheck",
        EngineCommand::SetLocation { .. } => "cmd::SetLocation",
        EngineCommand::CancelTrackerAnnounce { .. } => "cmd::CancelTrackerAnnounce",
        EngineCommand::AddTracker { .. } => "cmd::AddTracker",
        EngineCommand::RemoveTracker { .. } => "cmd::RemoveTracker",
        EngineCommand::ReorderTracker { .. } => "cmd::ReorderTracker",
        EngineCommand::SetSequentialDownload { .. } => "cmd::SetSequentialDownload",
        EngineCommand::MoveQueue { .. } => "cmd::MoveQueue",
        EngineCommand::StartStream { .. } => "cmd::StartStream",
        EngineCommand::StopStream { .. } => "cmd::StopStream",
        EngineCommand::Remove { .. } => "cmd::Remove",
        EngineCommand::Shutdown => "cmd::Shutdown",
    }
}

struct PersistJob {
    state: SessionState,
    fingerprint_stores: Vec<(usize, FilePieceStore)>,
}

/// Coalescing background session persister that performs all `fs::metadata` fingerprinting
/// and atomic `session.bencode` writes off the coordinator loop on `spawn_blocking`.
struct SessionPersister {
    path: PathBuf,
    io_lock: Arc<Mutex<()>>,
    pending: Arc<Mutex<Option<PersistJob>>>,
    notify: Arc<Notify>,
    task: JoinHandle<()>,
}

impl SessionPersister {
    fn spawn(path: PathBuf) -> Self {
        let io_lock = Arc::new(Mutex::new(()));
        let pending: Arc<Mutex<Option<PersistJob>>> = Arc::new(Mutex::new(None));
        let notify = Arc::new(Notify::new());
        let path_bg = path.clone();
        let io_bg = Arc::clone(&io_lock);
        let pending_bg = Arc::clone(&pending);
        let notify_bg = Arc::clone(&notify);
        let task = tokio::spawn(async move {
            loop {
                notify_bg.notified().await;
                loop {
                    let next = pending_bg
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .take();
                    let Some(job) = next else {
                        break;
                    };
                    let p = path_bg.clone();
                    let io = Arc::clone(&io_bg);
                    let _ = tokio::task::spawn_blocking(move || {
                        write_persist_job(&p, &io, job);
                    })
                    .await;
                }
            }
        });
        Self {
            path,
            io_lock,
            pending,
            notify,
            task,
        }
    }

    /// Coalesces `job` into the background writer without blocking the coordinator loop.
    fn enqueue(&self, job: PersistJob) {
        *self
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(job);
        self.notify.notify_one();
    }

    /// Flushes `job` to disk inside a bounded `spawn_blocking` call (waiting for any in-flight
    /// background write via `io_lock`, capped by [`ENGINE_PERSIST_IO_TIMEOUT`]).
    async fn flush_bounded(&self, job: PersistJob) {
        // Clear any older queued snapshot so it cannot overwrite this newer flush.
        let _ = self
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        let path = self.path.clone();
        let io_lock = Arc::clone(&self.io_lock);
        let _ = timeout(
            ENGINE_PERSIST_IO_TIMEOUT,
            tokio::task::spawn_blocking(move || {
                write_persist_job(&path, &io_lock, job);
            }),
        )
        .await;
    }

    fn abort(self) {
        self.task.abort();
    }
}

fn write_persist_job(path: &Path, io_lock: &Mutex<()>, mut job: PersistJob) {
    for (idx, store) in job.fingerprint_stores {
        if let Some(entry) = job.state.torrents.get_mut(idx) {
            entry.file_fingerprints = store.file_fingerprints();
        }
    }
    let _guard = io_lock
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let _ = save_session_state(path, &job.state);
}

fn prepare_persist_job(
    torrents: &HashMap<InfoHash, ManagedTorrent>,
    dht: &SharedDht,
    res: &EngineResources,
    settings: &SharedSettings,
    transfer_history: &TransferHistory,
) -> PersistJob {
    let mut fingerprint_stores: Vec<(usize, FilePieceStore)> = Vec::new();
    let entries: Vec<SavedTorrent> = torrents
        .values()
        .enumerate()
        .map(|(idx, m)| {
            let status = if m.snapshot.status == TorrentStatus::Checking {
                m.desired_status
            } else {
                m.snapshot.status
            };
            let (verified_bitfield, store_for_fp, downloaded_bytes, enable_dht) =
                if let Some(ref shared) = m.shared {
                    let st = lock_state(shared);
                    let dht_flag = st.properties.enable_dht && !st.meta.info.private;
                    if st.checked_on_disk {
                        (
                            Some(st.our_bitfield.as_bytes().to_vec()),
                            Some(st.store.clone()),
                            st.downloaded_bytes,
                            dht_flag,
                        )
                    } else {
                        (None, None, 0, dht_flag)
                    }
                } else {
                    (None, None, 0, m.snapshot.properties.enable_dht)
                };
            if let Some(store) = store_for_fp {
                fingerprint_stores.push((idx, store));
            }
            let custom_trackers: Vec<String> =
                m.snapshot.trackers.iter().map(|t| t.url.clone()).collect();
            SavedTorrent {
                torrent_bytes: m.torrent_bytes.clone(),
                magnet_uri: m.magnet_uri.clone(),
                download_dir: m.download_dir.clone(),
                status,
                priority: m.snapshot.priority,
                label: m.snapshot.label.clone(),
                selected_files: m.selected_files.clone(),
                file_priorities: m.file_priorities.clone(),
                verified_bitfield,
                file_fingerprints: Vec::new(),
                downloaded_bytes,
                custom_trackers,
                sequential_download: m.snapshot.sequential_download,
                queue_position: m.snapshot.queue_position,
                enable_dht,
                added_at: m.snapshot.added_at,
                completed_at: m.snapshot.completed_at,
            }
        })
        .collect();
    let dht_nodes = lock_dht(dht)
        .as_ref()
        .map(|client| client.sample_nodes(64))
        .unwrap_or_default();
    let now_secs = now_unix_secs();
    let dead_trackers: Vec<(String, u64)> = {
        let mut dead = lock_dead_trackers(&res.dead_trackers);
        dead.retain(|_, until| *until > now_secs);
        dead.iter().map(|(u, &until)| (u.clone(), until)).collect()
    };
    let bad_peer_cooldowns: Vec<(IpAddr, u32, u64)> = {
        // Filter expired cooldowns when persisting to disk, while preserving in-memory
        // per-IP strike counts for the current session so repeat offenders still escalate.
        let bad = lock_bad_peer_cooldowns(&res.bad_peer_cooldowns);
        bad.iter()
            .filter(|(_, &(strikes, until))| strikes > 0 && until > now_secs)
            .map(|(&ip, &(strikes, until))| (ip, strikes, until))
            .collect()
    };
    let (all_time_downloaded_bytes, all_time_uploaded_bytes) = transfer_history.all_time_totals();
    let transport_mode = Some(lock_settings(settings).transport_mode);
    PersistJob {
        state: SessionState {
            torrents: entries,
            dht_nodes,
            dead_trackers,
            bad_peer_cooldowns,
            transport_mode,
            transfer_history: transfer_history.buckets().clone(),
            all_time_downloaded_bytes,
            all_time_uploaded_bytes,
        },
        fingerprint_stores,
    }
}

fn canonicalize_dir(dir: &Path) -> PathBuf {
    if let Ok(abs) = fs::canonicalize(dir) {
        return abs;
    }
    if dir.is_absolute() {
        return dir.to_path_buf();
    }
    std::env::current_dir()
        .map(|cwd| cwd.join(dir))
        .unwrap_or_else(|_| dir.to_path_buf())
}

/// Moves a torrent's file or directory on disk from `old_target` to `new_target`.
///
/// Uses an atomic `fs::rename` when on the same filesystem, falling back to a recursive
/// copy + remove when moving across mount points/filesystems.
fn move_torrent_data_on_disk(old_target: &Path, new_target: &Path) -> std::io::Result<()> {
    if let Some(parent) = new_target.parent() {
        fs::create_dir_all(parent)?;
    }
    match fs::rename(old_target, new_target) {
        Ok(()) => Ok(()),
        Err(rename_err) => {
            if old_target.is_dir() {
                copy_dir_recursive(old_target, new_target)?;
                fs::remove_dir_all(old_target)
            } else if old_target.is_file() {
                fs::copy(old_target, new_target)?;
                fs::remove_file(old_target)
            } else {
                Err(rename_err)
            }
        }
    }
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> std::io::Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let src_path = entry.path();
        let dst_path = dst.join(entry.file_name());
        if src_path.is_dir() {
            copy_dir_recursive(&src_path, &dst_path)?;
        } else {
            fs::copy(&src_path, &dst_path)?;
        }
    }
    Ok(())
}

/// Safely removes a single torrent's target file or directory inside `save_dir`.
///
/// Guards against empty, `.`, `..`, or path-traversing names so `save_dir` itself
/// and sibling files are never deleted. Ignores `ErrorKind::NotFound`.
fn remove_torrent_data_on_disk(
    save_dir: &Path,
    torrent_name: &str,
    is_multi_file: bool,
) -> std::io::Result<()> {
    let trimmed = torrent_name.trim();
    if trimmed.is_empty()
        || trimmed == "."
        || trimmed == ".."
        || trimmed.contains('/')
        || trimmed.contains('\\')
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("refusing to delete unsafe target name '{torrent_name}'"),
        ));
    }
    let rel = Path::new(trimmed);
    let mut comps = rel.components();
    match (comps.next(), comps.next()) {
        (Some(std::path::Component::Normal(_)), None) => {}
        _ => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("refusing to delete non-normal target path '{torrent_name}'"),
            ));
        }
    }
    let target = save_dir.join(rel);
    if target == save_dir {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "refusing to delete save_dir itself",
        ));
    }
    let res = if is_multi_file {
        fs::remove_dir_all(&target)
    } else {
        fs::remove_file(&target)
    };
    match res {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

#[allow(clippy::too_many_arguments)]
fn build_shared_state(
    meta: Metainfo,
    download_dir: &Path,
    priority: TorrentPriority,
    sequential_download: bool,
    status: TorrentStatus,
    desired_status: TorrentStatus,
    file_priorities: &[FilePriority],
    enable_dht: bool,
    res: EngineResources,
) -> Arc<Mutex<SharedDownloadState>> {
    let num_pieces = meta.num_pieces();
    let initial_trackers = build_initial_trackers(&meta);
    let piece_priorities = compute_piece_priorities(&meta.info, file_priorities);
    let wanted_pieces = wanted_bitfield_from_priorities(&piece_priorities);
    let properties = TorrentProperties {
        tracker_tiers: meta.tracker_tiers(),
        enable_dht: enable_dht && !meta.info.private,
        ..TorrentProperties::default()
    };
    let (have_tx, _) = broadcast::channel(256);
    let (block_event_tx, _) = broadcast::channel(512);
    let (peer_feed_tx, _) = broadcast::channel(256);
    let (holepunch_dial_tx, _) = broadcast::channel(64);
    let (priority_tx, _) = watch::channel(0u64);
    let (piece_verified_tx, _) = watch::channel(0u64);
    let (cancel_tx, _) = watch::channel(false);
    let mut store = FilePieceStore::new(meta.info.clone(), download_dir);
    store.set_file_priorities(file_priorities.to_vec());
    Arc::new(Mutex::new(SharedDownloadState {
        store,
        disk_write_lock: Arc::new(Mutex::new(())),
        download_dir: download_dir.to_path_buf(),
        meta,
        our_bitfield: Bitfield::new(num_pieces),
        wanted_pieces,
        piece_priorities,
        in_flight: Bitfield::new(num_pieces),
        active_pieces: HashMap::new(),
        next_piece_attempt_id: 1,
        availability: vec![0u32; num_pieces],
        downloaded_bytes: 0,
        unverified_down_bytes: 0,
        uploaded_bytes: 0,
        down_speed: RollbackSpeedWindow::new(SPEED_WINDOW_MS),
        up_speed: SpeedWindow::new(SPEED_WINDOW_MS),
        started_at: Instant::now(),
        seeds: 0,
        priority,
        sequential_download,
        stream_cursor: None,
        stream_blocked_pieces: HashMap::new(),
        status,
        desired_status,
        checked_on_disk: false,
        properties,
        trackers: initial_trackers,
        peers: HashMap::new(),
        peer_down_speeds: HashMap::new(),
        peer_up_speeds: HashMap::new(),
        choker: Choker::new(),
        disconnected_peers: HashSet::new(),
        lsd_local_peers: HashSet::new(),
        next_peer_session_id: 0,
        peer_session_ids: HashMap::new(),
        outbound_peers: HashSet::new(),
        holepunch_peers: HashMap::new(),
        known_peer_addrs: HashSet::new(),
        peer_introducers: HashMap::new(),
        holepunch_last_rendezvous: HashMap::new(),
        holepunch_recent_sends: VecDeque::new(),
        holepunch_not_connected_cooldowns: HashMap::new(),
        observed_external_ips: res.observed_external_ips,
        listen_port: res.listen_port,
        listen_port_v6: res.listen_port_v6,
        proxy: res.proxy,
        geoip: res.geoip,
        have_tx,
        block_event_tx,
        peer_feed_tx,
        holepunch_dial_tx,
        priority_tx,
        piece_verified_tx,
        last_dht_query: None,
        last_dht_announce: None,
        seeder_cooldowns: HashMap::new(),
        bad_peer_cooldowns: res.bad_peer_cooldowns,
        piece_tainted_peers: HashMap::new(),
        peer_corrupt_piece_strikes: HashMap::new(),
        tracker_failures: HashMap::new(),
        tracker_schedule: HashMap::new(),
        has_waiting_peers: false,
        global_conns: res.global_conns,
        tracker_sem: res.tracker_sem,
        dead_trackers: res.dead_trackers,
        global_down_limiter: res.down_limiter,
        global_up_limiter: res.up_limiter,
        local_limit_tx: res.local_limit_tx,
        transport_mode_tx: res.transport_mode_tx,
        torrent_down_limiter: TokenBucketLimiter::new(0),
        torrent_up_limiter: TokenBucketLimiter::new(0),
        traffic: res.traffic,
        lsd_announce_tx: res.lsd_announce_tx,
        utp_mux: res.utp_mux,
        run_generation: 1,
        cancel_tx,
    }))
}

fn meta_file_count(meta: &Metainfo) -> usize {
    match &meta.info.mode {
        FileMode::SingleFile { .. } => 1,
        FileMode::MultiFile { files } => files.len(),
    }
}

fn file_priorities_from_selected(num_files: usize, selected_files: &[bool]) -> Vec<FilePriority> {
    (0..num_files)
        .map(|i| {
            if selected_files.get(i).copied().unwrap_or(true) {
                FilePriority::Normal
            } else {
                FilePriority::Skip
            }
        })
        .collect()
}

fn wanted_bitfield_from_priorities(piece_priorities: &[FilePriority]) -> Bitfield {
    let mut wanted = Bitfield::new(piece_priorities.len());
    for (i, &prio) in piece_priorities.iter().enumerate() {
        if prio.is_wanted() {
            wanted.set_piece(i);
        }
    }
    wanted
}

#[allow(clippy::too_many_arguments)]
fn apply_file_priorities_update(
    entry: &mut ManagedTorrent,
    info_hash: InfoHash,
    updates: &[(usize, FilePriority)],
    peer_id: PeerId,
    effective_port: u16,
    banned_coord: &BannedIps,
    settings_coord: &SharedSettings,
    dht_coord: &SharedDht,
    internal_tx: &mpsc::Sender<InternalUpdate>,
    event_tx: &broadcast::Sender<EngineEvent>,
) -> bool {
    let num_files = entry.snapshot.files.len().max(entry.file_priorities.len());
    if entry.file_priorities.len() < num_files {
        entry
            .file_priorities
            .resize(num_files, FilePriority::Normal);
    }
    for &(idx, prio) in updates {
        if let Some(slot) = entry.file_priorities.get_mut(idx) {
            *slot = prio;
        }
    }
    entry.selected_files = entry
        .file_priorities
        .iter()
        .map(|p| p.is_wanted())
        .collect();
    for (i, f) in entry.snapshot.files.iter_mut().enumerate() {
        let prio = entry
            .file_priorities
            .get(i)
            .copied()
            .unwrap_or(FilePriority::Normal);
        f.priority = prio;
        f.selected = prio.is_wanted();
    }

    let Some(ref shared) = entry.shared else {
        return false;
    };

    let clear_stream = entry
        .snapshot
        .streaming_file_index
        .is_some_and(|idx| entry.file_priorities.get(idx) == Some(&FilePriority::Skip));
    if clear_stream {
        entry.snapshot.streaming_file_index = None;
        entry.snapshot.stream_url = None;
    }

    let (is_wanted_complete, has_any_wanted, new_progress, new_remaining) = {
        let mut st = lock_state(shared);
        if clear_stream {
            st.stream_cursor = None;
        }
        st.store.set_file_priorities(entry.file_priorities.clone());
        st.piece_priorities = compute_piece_priorities(&st.meta.info, &entry.file_priorities);
        st.wanted_pieces = wanted_bitfield_from_priorities(&st.piece_priorities);
        let next_rev = st.priority_tx.borrow().wrapping_add(1);
        let _ = st.priority_tx.send(next_rev);
        (
            st.is_wanted_complete(),
            st.wanted_pieces.count_ones() > 0,
            st.wanted_progress(),
            st.wanted_remaining_bytes(),
        )
    };
    entry.snapshot.progress = new_progress;
    entry.snapshot.remaining_bytes = new_remaining;

    let mut should_eval_queue = false;
    if entry.snapshot.status == TorrentStatus::Downloading && is_wanted_complete && has_any_wanted {
        {
            let mut st = lock_state(shared);
            st.status = TorrentStatus::Seeding;
            st.desired_status = TorrentStatus::Seeding;
            st.down_speed.reset();
        }
        entry.desired_status = TorrentStatus::Seeding;
        entry.snapshot.status = TorrentStatus::Seeding;
        entry.snapshot.download_rate_bps = 0;
        if entry.snapshot.completed_at.is_none() {
            entry.snapshot.completed_at = Some(now_unix_secs());
        }
        let _ = event_tx.send(EngineEvent::StatusChanged {
            info_hash,
            status: TorrentStatus::Seeding,
        });
        log_event(
            event_tx,
            info_hash,
            "[files] all wanted pieces complete; transitioning to Seeding (partial seed)"
                .to_owned(),
        );
        should_eval_queue = true;
    } else if entry.snapshot.status == TorrentStatus::Seeding && !is_wanted_complete {
        if entry.task.as_ref().is_some_and(JoinHandle::is_finished) {
            entry.task = None;
        }
        {
            let mut st = lock_state(shared);
            st.seeder_cooldowns.clear();
            st.status = TorrentStatus::Downloading;
            st.desired_status = TorrentStatus::Downloading;
            if entry.task.is_none() {
                st.begin_new_run();
            }
        }
        entry.desired_status = TorrentStatus::Downloading;
        entry.snapshot.status = TorrentStatus::Downloading;
        entry.snapshot.completed_at = None;
        if entry.task.is_none() {
            entry.task = Some(spawn_torrent_worker(
                Arc::clone(shared),
                true,
                peer_id,
                effective_port,
                Arc::clone(banned_coord),
                Arc::clone(settings_coord),
                Arc::clone(dht_coord),
                internal_tx.clone(),
                event_tx.clone(),
            ));
        }
        let _ = event_tx.send(EngineEvent::StatusChanged {
            info_hash,
            status: TorrentStatus::Downloading,
        });
        log_event(
            event_tx,
            info_hash,
            "[files] newly wanted pieces detected; transitioning Seeding -> Downloading".to_owned(),
        );
        should_eval_queue = true;
    }

    should_eval_queue
}

#[allow(clippy::too_many_arguments)]
fn handle_add_torrent_file(
    path: &Path,
    options: AddTorrentOptions,
    peer_id: PeerId,
    listen_port: u16,
    torrents: &mut HashMap<InfoHash, ManagedTorrent>,
    registry: &SharedRegistry,
    banned: &BannedIps,
    settings: &SharedSettings,
    dht: &SharedDht,
    res: &EngineResources,
    internal_tx: &mpsc::Sender<InternalUpdate>,
    event_tx: &broadcast::Sender<EngineEvent>,
    snapshot_tx: &watch::Sender<EngineSnapshot>,
) {
    match fs::read(path) {
        Ok(bytes) => {
            add_torrent_bytes(
                &bytes,
                options,
                peer_id,
                listen_port,
                torrents,
                registry,
                banned,
                settings,
                dht,
                res,
                internal_tx,
                event_tx,
                snapshot_tx,
            );
        }
        Err(err) => {
            let _ = event_tx.send(EngineEvent::Error {
                info_hash: None,
                message: format!("failed to read {}: {err}", path.display()),
            });
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_add_magnet(
    uri: &str,
    options: AddTorrentOptions,
    initial_enable_dht: bool,
    extra_trackers: &[String],
    peer_id: PeerId,
    listen_port: u16,
    settings: &SharedSettings,
    dht: &SharedDht,
    res: &EngineResources,
    torrents: &mut HashMap<InfoHash, ManagedTorrent>,
    meta_tx: &mpsc::Sender<MetadataOutcome>,
    meta_progress_tx: &mpsc::Sender<MetadataProgress>,
    event_tx: &broadcast::Sender<EngineEvent>,
    snapshot_tx: &watch::Sender<EngineSnapshot>,
) -> Option<InfoHash> {
    match MagnetLink::parse(uri) {
        Ok(magnet) => {
            let info_hash = magnet.info_hash;
            if torrents.contains_key(&info_hash) {
                return None;
            }
            let queue_position = assign_queue_position(torrents, options.add_to_top);
            let mut combined_trackers = magnet.trackers;
            combined_trackers.extend(extra_trackers.iter().cloned());
            let magnet_trackers = dedup_tracker_urls(&combined_trackers);
            let trackers = magnet_trackers
                .iter()
                .enumerate()
                .map(|(tier, url)| TrackerSnapshot {
                    tier,
                    url: url.clone(),
                    status: "updating...".to_owned(),
                    update_in_secs: 0,
                    seeds: 0,
                    peers: 0,
                    downloaded: 0,
                    announcing: false,
                    is_error: false,
                })
                .collect();
            let canonical_dir = canonicalize_dir(&options.download_dir);
            let initial_status = if options.start_torrent {
                TorrentStatus::FetchingMetadata
            } else {
                TorrentStatus::Paused
            };
            let snapshot = TorrentSnapshot {
                info_hash,
                name: magnet.display_name.unwrap_or_else(|| info_hash.to_hex()),
                status: initial_status,
                priority: options.priority,
                label: options.label,
                total_bytes: magnet.exact_length.unwrap_or(0),
                downloaded_bytes: 0,
                uploaded_bytes: 0,
                remaining_bytes: magnet.exact_length.unwrap_or(0),
                download_rate_bps: 0,
                upload_rate_bps: 0,
                connected_peers: 0,
                seeds: 0,
                progress: 0.0,
                save_dir: canonical_dir.clone(),
                save_path: canonical_dir.clone(),
                piece_length: 0,
                num_pieces: 0,
                completed_pieces: 0,
                pieces: Bitfield::new(0),
                elapsed_secs: 0,
                trackers,
                peers: Vec::new(),
                files: Vec::new(),
                properties: TorrentProperties {
                    tracker_tiers: magnet_trackers.iter().map(|u| vec![u.clone()]).collect(),
                    enable_dht: initial_enable_dht,
                    ..TorrentProperties::default()
                },
                sequential_download: options.sequential_download,
                queue_position,
                added_at: Some(now_unix_secs()),
                completed_at: None,
                streaming_file_index: None,
                stream_url: None,
            };
            let (task, metadata_ctrl_tx) = if options.start_torrent {
                log_event(
                    event_tx,
                    info_hash,
                    format!(
                        "[magnet] added; fetching metadata via {} tracker(s)",
                        magnet_trackers.len()
                    ),
                );
                let (handle, ctrl_tx) = spawn_metadata_fetcher(
                    MetadataFetchContext {
                        info_hash,
                        trackers: magnet_trackers.clone(),
                        torrent_enable_dht: initial_enable_dht,
                        peer_id,
                        listen_port,
                        dht: Arc::clone(dht),
                        settings: Arc::clone(settings),
                        utp_mux: res.utp_mux.clone(),
                        wire_counters: res.traffic.wire(),
                        geoip: Arc::clone(&res.geoip),
                    },
                    meta_tx.clone(),
                    meta_progress_tx.clone(),
                    event_tx.clone(),
                );
                (Some(handle), Some(ctrl_tx))
            } else {
                (None, None)
            };
            let file_priorities = options
                .selected_files
                .iter()
                .map(|&sel| {
                    if sel {
                        FilePriority::Normal
                    } else {
                        FilePriority::Skip
                    }
                })
                .collect();
            torrents.insert(
                info_hash,
                ManagedTorrent {
                    snapshot,
                    desired_status: initial_status,
                    torrent_bytes: None,
                    magnet_uri: Some(uri.to_owned()),
                    download_dir: canonical_dir,
                    magnet_trackers,
                    selected_files: options.selected_files,
                    file_priorities,
                    shared: None,
                    task,
                    metadata_ctrl_tx,
                    started_at: Instant::now(),
                },
            );
            let _ = event_tx.send(EngineEvent::TorrentAdded(info_hash));
            publish_snapshot(torrents, snapshot_tx);
            Some(info_hash)
        }
        Err(err) => {
            let _ = event_tx.send(EngineEvent::Error {
                info_hash: None,
                message: err.to_string(),
            });
            None
        }
    }
}

struct FastResumeData {
    bitfield_bytes: Option<Vec<u8>>,
    fingerprints: Vec<(u64, u64)>,
    downloaded_bytes: u64,
    custom_trackers: Vec<String>,
    file_priorities: Vec<FilePriority>,
    enable_dht: bool,
}

#[allow(clippy::too_many_arguments)]
fn add_torrent_bytes(
    bytes: &[u8],
    options: AddTorrentOptions,
    peer_id: PeerId,
    listen_port: u16,
    torrents: &mut HashMap<InfoHash, ManagedTorrent>,
    registry: &SharedRegistry,
    banned: &BannedIps,
    settings: &SharedSettings,
    dht: &SharedDht,
    res: &EngineResources,
    internal_tx: &mpsc::Sender<InternalUpdate>,
    event_tx: &broadcast::Sender<EngineEvent>,
    snapshot_tx: &watch::Sender<EngineSnapshot>,
) {
    let desired = if options.start_torrent {
        TorrentStatus::Downloading
    } else {
        TorrentStatus::Paused
    };
    add_torrent_bytes_with_desired(
        bytes,
        options,
        desired,
        None,
        peer_id,
        listen_port,
        torrents,
        registry,
        banned,
        settings,
        dht,
        res,
        internal_tx,
        event_tx,
        snapshot_tx,
    );
}

#[allow(clippy::too_many_arguments)]
fn add_torrent_bytes_with_desired(
    bytes: &[u8],
    options: AddTorrentOptions,
    desired_after_check: TorrentStatus,
    fast_resume: Option<FastResumeData>,
    peer_id: PeerId,
    listen_port: u16,
    torrents: &mut HashMap<InfoHash, ManagedTorrent>,
    registry: &SharedRegistry,
    banned: &BannedIps,
    settings: &SharedSettings,
    dht: &SharedDht,
    res: &EngineResources,
    internal_tx: &mpsc::Sender<InternalUpdate>,
    event_tx: &broadcast::Sender<EngineEvent>,
    snapshot_tx: &watch::Sender<EngineSnapshot>,
) -> Option<InfoHash> {
    match Metainfo::from_bytes(bytes) {
        Ok(mut meta) => {
            let info_hash = meta.info_hash;
            if torrents.contains_key(&info_hash) {
                return None;
            }
            if let Some(ref fr) = fast_resume {
                if !fr.custom_trackers.is_empty() {
                    meta.announce_list =
                        fr.custom_trackers.iter().map(|u| vec![u.clone()]).collect();
                    meta.announce = fr.custom_trackers.first().cloned();
                }
            }
            let total_bytes = meta.total_length();
            let num_pieces = meta.num_pieces();
            let num_files = meta_file_count(&meta);
            let file_priorities = fast_resume
                .as_ref()
                .filter(|fr| !fr.file_priorities.is_empty())
                .map(|fr| {
                    let mut p = fr.file_priorities.clone();
                    p.resize(num_files, FilePriority::Normal);
                    p
                })
                .unwrap_or_else(|| {
                    file_priorities_from_selected(num_files, &options.selected_files)
                });
            let selected_files: Vec<bool> = file_priorities.iter().map(|p| p.is_wanted()).collect();
            let files = build_file_snapshots(&meta, &file_priorities);
            let trackers = build_initial_trackers(&meta);
            let initial_enable_dht = !meta.info.private
                && fast_resume.as_ref().map_or_else(
                    || lock_settings(settings).enable_dht_new_torrents,
                    |fr| fr.enable_dht,
                );
            let properties = TorrentProperties {
                tracker_tiers: meta.tracker_tiers(),
                enable_dht: initial_enable_dht,
                ..TorrentProperties::default()
            };
            let canonical_dir = canonicalize_dir(&options.download_dir);

            let shared = build_shared_state(
                meta.clone(),
                &canonical_dir,
                options.priority,
                options.sequential_download,
                TorrentStatus::Checking,
                desired_after_check,
                &file_priorities,
                initial_enable_dht,
                res.clone(),
            );

            // Fast-resume check: if saved bitfield + file (size, mtime) fingerprints all match
            // on disk, restore immediately without full SHA-1 re-hashing.
            let mut fast_resumed = false;
            let mut initial_bf = Bitfield::new(num_pieces);
            let mut initial_downloaded = 0u64;
            if let Some(fr) = fast_resume {
                match fr
                    .bitfield_bytes
                    .and_then(|bytes| Bitfield::from_bytes(bytes, num_pieces))
                {
                    None => {
                        log_event(
                            event_tx,
                            info_hash,
                            "[fast-resume] miss: no saved verified bitfield (running full hash check)"
                                .to_owned(),
                        );
                    }
                    Some(bf) => {
                        let mut st = lock_state(&shared);
                        match st.store.check_fingerprints(&fr.fingerprints) {
                            Ok(()) => {
                                let have_count = bf.count_ones();
                                st.our_bitfield = bf.clone();
                                st.notify_piece_state_changed();
                                st.downloaded_bytes = fr.downloaded_bytes.min(total_bytes);
                                st.checked_on_disk = true;
                                let is_complete = st.is_wanted_complete();
                                let next_status = if matches!(
                                    desired_after_check,
                                    TorrentStatus::Paused | TorrentStatus::Stopped
                                ) {
                                    desired_after_check
                                } else if is_complete {
                                    TorrentStatus::Seeding
                                } else {
                                    TorrentStatus::Downloading
                                };
                                st.status = next_status;
                                initial_bf = bf;
                                initial_downloaded = st.downloaded_bytes;
                                fast_resumed = true;
                                log_event(
                                    event_tx,
                                    info_hash,
                                    format!(
                                        "[fast-resume] hit: restored {have_count}/{num_pieces} pieces without re-hashing"
                                    ),
                                );
                            }
                            Err(reason) => {
                                log_event(
                                    event_tx,
                                    info_hash,
                                    format!(
                                        "[fast-resume] miss: {reason} (running full hash check)"
                                    ),
                                );
                            }
                        }
                    }
                }
            }

            let skip_check = options.skip_hash_check || fast_resumed;
            let initial_status = if fast_resumed {
                lock_state(&shared).status
            } else if options.skip_hash_check {
                let mut st = lock_state(&shared);
                st.status = desired_after_check;
                st.checked_on_disk = true;
                desired_after_check
            } else {
                TorrentStatus::Checking
            };
            lock_registry(registry).insert(info_hash, Arc::clone(&shared));

            let (progress, remaining_bytes) = {
                let st = lock_state(&shared);
                (st.wanted_progress(), st.wanted_remaining_bytes())
            };
            let now_ts = now_unix_secs();
            let initial_completed_at = if initial_status == TorrentStatus::Seeding {
                Some(now_ts)
            } else {
                None
            };
            let queue_position = assign_queue_position(torrents, options.add_to_top);
            let snapshot = TorrentSnapshot {
                info_hash,
                name: meta.info.name.clone(),
                status: initial_status,
                priority: options.priority,
                label: options.label,
                total_bytes,
                downloaded_bytes: initial_downloaded,
                uploaded_bytes: 0,
                remaining_bytes,
                download_rate_bps: 0,
                upload_rate_bps: 0,
                connected_peers: 0,
                seeds: 0,
                progress,
                save_dir: canonical_dir.clone(),
                save_path: canonical_dir.join(&meta.info.name),
                piece_length: meta.info.piece_length,
                num_pieces,
                completed_pieces: initial_bf.count_ones(),
                pieces: initial_bf,
                elapsed_secs: 0,
                trackers,
                peers: Vec::new(),
                files,
                properties,
                sequential_download: options.sequential_download,
                queue_position,
                added_at: Some(now_ts),
                completed_at: initial_completed_at,
                streaming_file_index: None,
                stream_url: None,
            };
            // Always run worker if checking is needed (even when desired_after_check is Paused/Stopped)
            // so on-disk verified percentage is calculated smoothly before resting in Paused/Stopped.
            let should_spawn = !skip_check
                || !matches!(
                    desired_after_check,
                    TorrentStatus::Paused | TorrentStatus::Stopped
                );
            let task = if should_spawn {
                Some(spawn_torrent_worker(
                    Arc::clone(&shared),
                    skip_check,
                    peer_id,
                    listen_port,
                    Arc::clone(banned),
                    Arc::clone(settings),
                    Arc::clone(dht),
                    internal_tx.clone(),
                    event_tx.clone(),
                ))
            } else {
                None
            };
            torrents.insert(
                info_hash,
                ManagedTorrent {
                    snapshot,
                    desired_status: desired_after_check,
                    torrent_bytes: Some(bytes.to_vec()),
                    magnet_uri: None,
                    download_dir: canonical_dir,
                    magnet_trackers: Vec::new(),
                    selected_files,
                    file_priorities,
                    shared: Some(shared),
                    task,
                    metadata_ctrl_tx: None,
                    started_at: Instant::now(),
                },
            );
            let _ = event_tx.send(EngineEvent::TorrentAdded(info_hash));
            publish_snapshot(torrents, snapshot_tx);
            Some(info_hash)
        }
        Err(err) => {
            let _ = event_tx.send(EngineEvent::Error {
                info_hash: None,
                message: err.to_string(),
            });
            None
        }
    }
}

fn build_file_snapshots(meta: &Metainfo, file_priorities: &[FilePriority]) -> Vec<FileSnapshot> {
    match &meta.info.mode {
        FileMode::SingleFile { length } => {
            let priority = file_priorities
                .first()
                .copied()
                .unwrap_or(FilePriority::Normal);
            vec![FileSnapshot {
                path: meta.info.name.clone(),
                size: *length,
                selected: priority.is_wanted(),
                priority,
            }]
        }
        FileMode::MultiFile { files } => files
            .iter()
            .enumerate()
            .map(|(i, f)| {
                let priority = file_priorities
                    .get(i)
                    .copied()
                    .unwrap_or(FilePriority::Normal);
                FileSnapshot {
                    path: f.path.join("/"),
                    size: f.length,
                    selected: priority.is_wanted(),
                    priority,
                }
            })
            .collect(),
    }
}

fn normalize_tracker_url(url: &str) -> String {
    url.trim().to_owned()
}

fn dedup_tracker_tiers(tiers: Vec<Vec<String>>) -> Vec<Vec<String>> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for tier in tiers {
        let mut clean_tier = Vec::new();
        for raw in tier {
            let norm = normalize_tracker_url(&raw);
            if !norm.is_empty() && seen.insert(norm.clone()) {
                clean_tier.push(norm);
            }
        }
        if !clean_tier.is_empty() {
            out.push(clean_tier);
        }
    }
    out
}

fn trackers_from_tiers(tiers: &[Vec<String>]) -> Vec<TrackerSnapshot> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for (tier_idx, tier) in tiers.iter().enumerate() {
        for raw_url in tier {
            let url = normalize_tracker_url(raw_url);
            if url.is_empty() || !seen.insert(url.clone()) {
                continue;
            }
            out.push(TrackerSnapshot {
                tier: tier_idx,
                url,
                status: "updating...".to_owned(),
                update_in_secs: 0,
                seeds: 0,
                peers: 0,
                downloaded: 0,
                announcing: false,
                is_error: false,
            });
        }
    }
    out
}

fn tiers_from_trackers(trackers: &[TrackerSnapshot]) -> Vec<Vec<String>> {
    trackers.iter().map(|t| vec![t.url.clone()]).collect()
}

fn build_initial_trackers(meta: &Metainfo) -> Vec<TrackerSnapshot> {
    trackers_from_tiers(&meta.tracker_tiers())
}

struct InternalUpdate {
    info_hash: InfoHash,
    run_generation: u64,
    downloaded_bytes: u64,
    uploaded_bytes: u64,
    remaining_bytes: u64,
    download_rate_bps: u64,
    upload_rate_bps: u64,
    connected_peers: usize,
    seeds: usize,
    status: TorrentStatus,
    progress: f32,
    pieces: Bitfield,
    elapsed_secs: u64,
    trackers: Vec<TrackerSnapshot>,
    peers: Vec<PeerSnapshot>,
}

fn build_internal_update_guarded(
    shared: &Arc<Mutex<SharedDownloadState>>,
    info_hash: InfoHash,
    status: TorrentStatus,
    expected_gen: Option<u64>,
) -> Option<InternalUpdate> {
    let mut st = lock_state(shared);
    if let Some(gen) = expected_gen {
        if st.run_generation != gen {
            return None;
        }
    }
    let effective_status = if st.is_stopped_or_paused()
        && !matches!(
            status,
            TorrentStatus::Stopped | TorrentStatus::Paused | TorrentStatus::Queued
        ) {
        if expected_gen.is_some() {
            return None;
        }
        st.status
    } else {
        st.status = status;
        status
    };

    let now_ms = st.now_ms();
    let elapsed_secs = st.started_at.elapsed().as_secs();

    let download_rate_bps = if matches!(
        effective_status,
        TorrentStatus::Seeding
            | TorrentStatus::Paused
            | TorrentStatus::Stopped
            | TorrentStatus::Queued
    ) {
        st.down_speed.reset();
        0
    } else {
        st.down_speed.rate_bps(now_ms)
    };
    let upload_rate_bps = if matches!(
        effective_status,
        TorrentStatus::Paused | TorrentStatus::Stopped | TorrentStatus::Queued
    ) {
        st.up_speed.reset();
        0
    } else {
        st.up_speed.rate_bps(now_ms)
    };

    let mut peers: Vec<PeerSnapshot> = if matches!(
        effective_status,
        TorrentStatus::Paused | TorrentStatus::Stopped | TorrentStatus::Queued
    ) {
        Vec::new()
    } else {
        st.peers.values().cloned().collect()
    };
    peers.sort_by(|a, b| a.addr.cmp(&b.addr));
    Some(InternalUpdate {
        info_hash,
        run_generation: st.run_generation,
        downloaded_bytes: st.downloaded_bytes,
        uploaded_bytes: st.uploaded_bytes,
        remaining_bytes: st.wanted_remaining_bytes(),
        download_rate_bps,
        upload_rate_bps,
        connected_peers: peers.len(),
        seeds: st.seeds,
        status: effective_status,
        progress: st.wanted_progress(),
        pieces: st.our_bitfield.clone(),
        elapsed_secs,
        trackers: st.trackers.clone(),
        peers,
    })
}

fn emit_state_update(
    shared: &Arc<Mutex<SharedDownloadState>>,
    info_hash: InfoHash,
    status: TorrentStatus,
    internal_tx: &mpsc::Sender<InternalUpdate>,
) {
    if let Some(upd) = build_internal_update_guarded(shared, info_hash, status, None) {
        let _ = internal_tx.try_send(upd);
    }
}

fn emit_state_update_for_gen(
    shared: &Arc<Mutex<SharedDownloadState>>,
    info_hash: InfoHash,
    status: TorrentStatus,
    expected_gen: u64,
    internal_tx: &mpsc::Sender<InternalUpdate>,
) {
    if let Some(upd) = build_internal_update_guarded(shared, info_hash, status, Some(expected_gen))
    {
        let _ = internal_tx.try_send(upd);
    }
}

async fn emit_state_update_reliable_for_gen(
    shared: &Arc<Mutex<SharedDownloadState>>,
    info_hash: InfoHash,
    status: TorrentStatus,
    expected_gen: u64,
    internal_tx: &mpsc::Sender<InternalUpdate>,
) {
    if let Some(upd) = build_internal_update_guarded(shared, info_hash, status, Some(expected_gen))
    {
        let _ = timeout(Duration::from_secs(2), internal_tx.send(upd)).await;
    }
}

fn assign_queue_position(
    torrents: &mut HashMap<InfoHash, ManagedTorrent>,
    add_to_top: bool,
) -> usize {
    if add_to_top {
        for entry in torrents.values_mut() {
            entry.snapshot.queue_position = entry.snapshot.queue_position.saturating_add(1).max(2);
        }
        1
    } else {
        torrents
            .values()
            .map(|t| t.snapshot.queue_position)
            .max()
            .unwrap_or(0)
            .saturating_add(1)
    }
}

fn normalize_queue_positions(torrents: &mut HashMap<InfoHash, ManagedTorrent>) {
    let mut ordered: Vec<(InfoHash, usize, String)> = torrents
        .iter()
        .map(|(&ih, m)| (ih, m.snapshot.queue_position, m.snapshot.name.clone()))
        .collect();
    ordered.sort_by(|a, b| {
        let pa = if a.1 == 0 { usize::MAX } else { a.1 };
        let pb = if b.1 == 0 { usize::MAX } else { b.1 };
        pa.cmp(&pb)
            .then_with(|| a.2.cmp(&b.2))
            .then_with(|| a.0.as_bytes().cmp(b.0.as_bytes()))
    });
    for (idx, (ih, _, _)) in ordered.into_iter().enumerate() {
        if let Some(entry) = torrents.get_mut(&ih) {
            entry.snapshot.queue_position = idx + 1;
        }
    }
}

fn move_queue(
    torrents: &mut HashMap<InfoHash, ManagedTorrent>,
    info_hash: InfoHash,
    delta: i32,
) -> bool {
    if delta == 0 || torrents.len() < 2 || !torrents.contains_key(&info_hash) {
        return false;
    }
    normalize_queue_positions(torrents);
    let mut ordered: Vec<(InfoHash, usize)> = torrents
        .iter()
        .map(|(&ih, m)| (ih, m.snapshot.queue_position))
        .collect();
    ordered.sort_by_key(|&(_, pos)| pos);
    let Some(idx) = ordered.iter().position(|&(ih, _)| ih == info_hash) else {
        return false;
    };
    let max_idx = ordered.len().saturating_sub(1) as isize;
    let target = (idx as isize + delta as isize).clamp(0, max_idx) as usize;
    if target == idx {
        return false;
    }
    let item = ordered.remove(idx);
    ordered.insert(target, item);
    for (pos, (ih, _)) in ordered.into_iter().enumerate() {
        if let Some(entry) = torrents.get_mut(&ih) {
            entry.snapshot.queue_position = pos + 1;
        }
    }
    true
}

#[allow(clippy::too_many_arguments)]
fn evaluate_queue(
    torrents: &mut HashMap<InfoHash, ManagedTorrent>,
    tracker_tasks: &mut HashMap<(InfoHash, String), JoinHandle<()>>,
    peer_id: PeerId,
    effective_port: u16,
    banned_coord: &BannedIps,
    settings_coord: &SharedSettings,
    dht_coord: &SharedDht,
    res_coord: &EngineResources,
    meta_tx: &mpsc::Sender<MetadataOutcome>,
    meta_progress_tx: &mpsc::Sender<MetadataProgress>,
    internal_tx: &mpsc::Sender<InternalUpdate>,
    event_tx: &broadcast::Sender<EngineEvent>,
    snapshot_tx: &watch::Sender<EngineSnapshot>,
) {
    let (max_down, max_seeds, max_total) = {
        let s = lock_settings(settings_coord);
        (
            s.max_active_downloads,
            s.max_active_seeds,
            s.max_active_torrents,
        )
    };
    let down_limit = if max_down == 0 { usize::MAX } else { max_down };
    let seed_limit = if max_seeds == 0 {
        usize::MAX
    } else {
        max_seeds
    };
    let total_limit = if max_total == 0 {
        usize::MAX
    } else {
        max_total
    };

    let mut eligible: Vec<(InfoHash, bool, usize, String, bool)> = torrents
        .iter()
        .filter(|(_, m)| {
            matches!(
                m.snapshot.status,
                TorrentStatus::Downloading
                    | TorrentStatus::Seeding
                    | TorrentStatus::Queued
                    | TorrentStatus::FetchingMetadata
            )
        })
        .map(|(&ih, m)| {
            let is_complete = m
                .shared
                .as_ref()
                .is_some_and(|s| lock_state(s).is_wanted_complete());
            let is_streaming = m.snapshot.streaming_file_index.is_some();
            (
                ih,
                is_streaming,
                m.snapshot.queue_position,
                m.snapshot.name.clone(),
                is_complete,
            )
        })
        .collect();
    eligible.sort_by(|a, b| {
        b.1.cmp(&a.1)
            .then_with(|| a.2.cmp(&b.2))
            .then_with(|| a.3.cmp(&b.3))
            .then_with(|| a.0.as_bytes().cmp(b.0.as_bytes()))
    });

    let mut active_down = 0usize;
    let mut active_seeds = 0usize;
    let mut should_be_active: HashMap<InfoHash, bool> = HashMap::new();

    // First allocate slots to downloading torrents by queue order.
    for &(ih, _, _, _, is_complete) in &eligible {
        if !is_complete {
            if active_down < down_limit && active_down < total_limit {
                active_down += 1;
                should_be_active.insert(ih, true);
            } else {
                should_be_active.insert(ih, false);
            }
        }
    }
    // Then allocate remaining total slots to seeding torrents by queue order.
    for &(ih, _, _, _, is_complete) in &eligible {
        if is_complete {
            if active_seeds < seed_limit && (active_down + active_seeds) < total_limit {
                active_seeds += 1;
                should_be_active.insert(ih, true);
            } else {
                should_be_active.insert(ih, false);
            }
        }
    }

    let mut changed = false;
    for (ih, _, _, _, _) in eligible {
        let active = should_be_active.get(&ih).copied().unwrap_or(false);
        let Some(entry) = torrents.get_mut(&ih) else {
            continue;
        };
        if !active && entry.snapshot.status != TorrentStatus::Queued {
            entry.metadata_ctrl_tx = None;
            if let Some(task) = entry.task.take() {
                task.abort();
            }
            tracker_tasks.retain(|(h, _), handle| {
                if *h == ih {
                    handle.abort();
                    false
                } else {
                    true
                }
            });
            if let Some(ref shared) = entry.shared {
                let mut st = lock_state(shared);
                st.cancel_current_run();
                st.status = TorrentStatus::Queued;
                st.down_speed.reset();
                st.up_speed.reset();
                st.peers.clear();
                st.peer_down_speeds.clear();
                st.peer_up_speeds.clear();
                st.choker.clear();
            }
            entry.snapshot.status = TorrentStatus::Queued;
            entry.snapshot.connected_peers = 0;
            entry.snapshot.download_rate_bps = 0;
            entry.snapshot.upload_rate_bps = 0;
            entry.snapshot.peers.clear();
            let _ = event_tx.send(EngineEvent::StatusChanged {
                info_hash: ih,
                status: TorrentStatus::Queued,
            });
            changed = true;
        } else if active && entry.snapshot.status == TorrentStatus::Queued {
            if entry.task.as_ref().is_some_and(JoinHandle::is_finished) {
                entry.task = None;
            }
            if let Some(ref shared) = entry.shared {
                let (target, already_checked) = {
                    let mut st = lock_state(shared);
                    let target = if st.is_wanted_complete() {
                        TorrentStatus::Seeding
                    } else {
                        TorrentStatus::Downloading
                    };
                    st.status = target;
                    st.desired_status = target;
                    st.begin_new_run();
                    (target, st.checked_on_disk)
                };
                entry.desired_status = target;
                entry.snapshot.status = target;
                entry.task = Some(spawn_torrent_worker(
                    Arc::clone(shared),
                    already_checked,
                    peer_id,
                    effective_port,
                    Arc::clone(banned_coord),
                    Arc::clone(settings_coord),
                    Arc::clone(dht_coord),
                    internal_tx.clone(),
                    event_tx.clone(),
                ));
                let _ = event_tx.send(EngineEvent::StatusChanged {
                    info_hash: ih,
                    status: target,
                });
                changed = true;
            } else {
                entry.desired_status = TorrentStatus::Downloading;
                entry.snapshot.status = TorrentStatus::FetchingMetadata;
                let (handle, ctrl_tx) = spawn_metadata_fetcher(
                    MetadataFetchContext {
                        info_hash: ih,
                        trackers: entry.magnet_trackers.clone(),
                        torrent_enable_dht: entry.snapshot.properties.enable_dht,
                        peer_id,
                        listen_port: effective_port,
                        dht: Arc::clone(dht_coord),
                        settings: Arc::clone(settings_coord),
                        utp_mux: res_coord.utp_mux.clone(),
                        wire_counters: res_coord.traffic.wire(),
                        geoip: Arc::clone(&res_coord.geoip),
                    },
                    meta_tx.clone(),
                    meta_progress_tx.clone(),
                    event_tx.clone(),
                );
                entry.task = Some(handle);
                entry.metadata_ctrl_tx = Some(ctrl_tx);
                let _ = event_tx.send(EngineEvent::StatusChanged {
                    info_hash: ih,
                    status: TorrentStatus::FetchingMetadata,
                });
                changed = true;
            }
        }
    }

    if changed {
        publish_snapshot(torrents, snapshot_tx);
    }
}

fn preserved_traffic_snapshot(prev: &EngineSnapshot) -> TrafficSnapshot {
    TrafficSnapshot {
        payload_down_bytes: prev.payload_down_bytes,
        payload_up_bytes: prev.payload_up_bytes,
        overhead_down_bytes: prev.overhead_down_bytes,
        overhead_up_bytes: prev.overhead_up_bytes,
        payload_down_rate_bps: prev.payload_down_rate_bps,
        payload_up_rate_bps: prev.payload_up_rate_bps,
        overhead_down_rate_bps: prev.overhead_down_rate_bps,
        overhead_up_rate_bps: prev.overhead_up_rate_bps,
    }
}

fn preserved_history_snapshot(prev: &EngineSnapshot) -> HistorySnapshot {
    HistorySnapshot {
        downloaded_bytes: prev.history_downloaded_bytes,
        uploaded_bytes: prev.history_uploaded_bytes,
        period_days: prev.history_period_days,
    }
}

fn publish_snapshot(
    torrents: &HashMap<InfoHash, ManagedTorrent>,
    tx: &watch::Sender<EngineSnapshot>,
) {
    let (dht_nodes, traffic, history) = {
        let prev = tx.borrow();
        (
            prev.dht_nodes,
            preserved_traffic_snapshot(&prev),
            preserved_history_snapshot(&prev),
        )
    };
    publish_snapshot_with_metrics(torrents, dht_nodes, traffic, history, tx);
}

fn publish_snapshot_with_dht(
    torrents: &HashMap<InfoHash, ManagedTorrent>,
    dht_nodes: usize,
    tx: &watch::Sender<EngineSnapshot>,
) {
    let (traffic, history) = {
        let prev = tx.borrow();
        (
            preserved_traffic_snapshot(&prev),
            preserved_history_snapshot(&prev),
        )
    };
    publish_snapshot_with_metrics(torrents, dht_nodes, traffic, history, tx);
}

fn publish_snapshot_with_history(
    torrents: &HashMap<InfoHash, ManagedTorrent>,
    history: HistorySnapshot,
    tx: &watch::Sender<EngineSnapshot>,
) {
    let (dht_nodes, traffic) = {
        let prev = tx.borrow();
        (prev.dht_nodes, preserved_traffic_snapshot(&prev))
    };
    publish_snapshot_with_metrics(torrents, dht_nodes, traffic, history, tx);
}

fn publish_snapshot_with_metrics(
    torrents: &HashMap<InfoHash, ManagedTorrent>,
    dht_nodes: usize,
    traffic: TrafficSnapshot,
    history: HistorySnapshot,
    tx: &watch::Sender<EngineSnapshot>,
) {
    let mut list: Vec<TorrentSnapshot> = torrents.values().map(|t| t.snapshot.clone()).collect();
    list.sort_by(|a, b| {
        a.queue_position
            .cmp(&b.queue_position)
            .then_with(|| a.name.cmp(&b.name))
    });
    let _ = tx.send(EngineSnapshot {
        torrents: list,
        dht_nodes,
        payload_down_bytes: traffic.payload_down_bytes,
        payload_up_bytes: traffic.payload_up_bytes,
        overhead_down_bytes: traffic.overhead_down_bytes,
        overhead_up_bytes: traffic.overhead_up_bytes,
        payload_down_rate_bps: traffic.payload_down_rate_bps,
        payload_up_rate_bps: traffic.payload_up_rate_bps,
        overhead_down_rate_bps: traffic.overhead_down_rate_bps,
        overhead_up_rate_bps: traffic.overhead_up_rate_bps,
        history_downloaded_bytes: history.downloaded_bytes,
        history_uploaded_bytes: history.uploaded_bytes,
        history_period_days: history.period_days,
    });
}

/// Accepts incoming TCP peer connections for seeding active torrents.
#[allow(clippy::too_many_arguments)]
async fn run_inbound_listener(
    listener: TcpListener,
    peer_id: PeerId,
    registry: SharedRegistry,
    banned: BannedIps,
    settings: SharedSettings,
    global_conns: SharedGlobalConns,
    traffic: SharedTraffic,
    internal_tx: mpsc::Sender<InternalUpdate>,
    event_tx: broadcast::Sender<EngineEvent>,
) {
    loop {
        let Ok((stream, addr)) = listener.accept().await else {
            continue;
        };
        let addr = normalize_socket_addr(addr);
        if !transport_allowed(effective_transport_mode(&lock_settings(&settings)), false) {
            drop(stream);
            continue;
        }
        spawn_inbound_peer_task(
            PeerStream::Tcp(stream),
            addr,
            peer_id,
            &registry,
            &banned,
            &settings,
            &global_conns,
            &traffic,
            &internal_tx,
            &event_tx,
        );
    }
}

/// Accepts incoming BEP 29 uTP peer connections for seeding active torrents.
#[allow(clippy::too_many_arguments)]
async fn run_inbound_utp_listener(
    mut accept_rx: mpsc::Receiver<UtpStream>,
    peer_id: PeerId,
    registry: SharedRegistry,
    banned: BannedIps,
    settings: SharedSettings,
    global_conns: SharedGlobalConns,
    traffic: SharedTraffic,
    internal_tx: mpsc::Sender<InternalUpdate>,
    event_tx: broadcast::Sender<EngineEvent>,
) {
    while let Some(stream) = accept_rx.recv().await {
        if !transport_allowed(effective_transport_mode(&lock_settings(&settings)), true) {
            drop(stream);
            continue;
        }
        let addr = normalize_socket_addr(stream.peer_addr());
        spawn_inbound_peer_task(
            PeerStream::Utp(stream),
            addr,
            peer_id,
            &registry,
            &banned,
            &settings,
            &global_conns,
            &traffic,
            &internal_tx,
            &event_tx,
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_inbound_peer_task(
    stream: PeerStream,
    addr: SocketAddr,
    peer_id: PeerId,
    registry: &SharedRegistry,
    banned: &BannedIps,
    settings: &SharedSettings,
    global_conns: &SharedGlobalConns,
    traffic: &SharedTraffic,
    internal_tx: &mpsc::Sender<InternalUpdate>,
    event_tx: &broadcast::Sender<EngineEvent>,
) {
    let addr = normalize_socket_addr(addr);
    let is_utp = matches!(stream, PeerStream::Utp(_));
    if !transport_allowed(effective_transport_mode(&lock_settings(settings)), is_utp) {
        drop(stream);
        return;
    }
    if lock_banned(banned).contains(&addr.ip()) {
        return;
    }
    let max_global = lock_settings(settings).max_global_connections;
    let Some(conn_guard) = GlobalConnGuard::try_acquire(global_conns, max_global) else {
        drop(stream);
        return;
    };
    let reg = Arc::clone(registry);
    let banned_peer = Arc::clone(banned);
    let settings_peer = Arc::clone(settings);
    let wire_peer = traffic.wire();
    let internal_peer = internal_tx.clone();
    let event_peer = event_tx.clone();
    tokio::spawn(async move {
        let _conn_guard = conn_guard;
        let active_hashes: Vec<InfoHash> = lock_registry(&reg).keys().copied().collect();
        let (encryption_mode, allow_incoming_legacy) = {
            let s = lock_settings(&settings_peer);
            (s.encryption_mode, s.allow_incoming_legacy)
        };
        let accepted = PeerConnection::accept_stream_with_policy(
            stream,
            &active_hashes,
            encryption_mode,
            allow_incoming_legacy,
            peer_id,
        )
        .await;
        let (mut conn, info_hash) = match accepted {
            Ok(pair) => pair,
            Err(PeerConnError::EncryptionRequired) => {
                if !active_hashes.is_empty() {
                    let ts = timestamp_hms();
                    let _ = event_peer.send(EngineEvent::Log {
                        info_hash: None,
                        message: format!(
                            "[{ts}] [mse] rejected legacy plaintext peer {addr} (encryption required)"
                        ),
                    });
                }
                return;
            }
            Err(PeerConnError::Mse(err)) => {
                if encryption_mode == EncryptionMode::Forced && !active_hashes.is_empty() {
                    let ts = timestamp_hms();
                    let _ = event_peer.send(EngineEvent::Log {
                        info_hash: None,
                        message: format!("[{ts}] [mse] rejected inbound peer {addr}: {err}"),
                    });
                }
                return;
            }
            Err(_) => return,
        };
        if !transport_allowed(
            effective_transport_mode(&lock_settings(&settings_peer)),
            is_utp,
        ) {
            return;
        }
        conn.attach_wire_counters(wire_peer);
        let shared = lock_registry(&reg).get(&info_hash).cloned();
        if let Some(shared) = shared {
            if conn.remote_peer_id() == &peer_id {
                lock_state(&shared).record_observed_external_ip(addr.ip());
                return;
            }
            let _ = handle_inbound_seeding_peer(
                conn,
                info_hash,
                shared,
                banned_peer,
                settings_peer,
                internal_peer,
                event_peer,
            )
            .await;
        }
    });
}

/// Handles an incoming `PeerMessage::Request` by reading only the requested block
/// from `bt-storage` (off the mutex via `spawn_blocking`), sending `PeerMessage::Piece`,
/// and updating upload statistics.
#[allow(clippy::too_many_arguments)]
async fn serve_upload_request(
    conn: &mut PeerConnection,
    addr: SocketAddr,
    info_hash: InfoHash,
    req: BlockSpec,
    shared: &Arc<Mutex<SharedDownloadState>>,
    peer_up_speed: &mut SpeedWindow,
    internal_tx: &mpsc::Sender<InternalUpdate>,
    event_tx: &broadcast::Sender<EngineEvent>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if req.length == 0 || (req.length as usize) > MAX_UPLOAD_BLOCK_LEN {
        return Ok(());
    }
    let store_opt = {
        let st = lock_state(shared);
        if st.our_bitfield.has_piece(req.piece_index as usize) {
            Some(st.store.clone())
        } else {
            None
        }
    };

    let Some(store) = store_opt else {
        return Ok(());
    };

    let piece_idx = req.piece_index as usize;
    let begin = req.begin;
    let length = req.length;
    let read_res =
        tokio::task::spawn_blocking(move || store.read_block(piece_idx, begin, length)).await;

    let block = match read_res {
        Ok(Ok(data)) => data,
        Ok(Err(err)) => {
            log_event(
                event_tx,
                info_hash,
                format!(
                    "[upload] failed reading piece {} offset {} len {} for {addr}: {err}",
                    req.piece_index, req.begin, req.length
                ),
            );
            return Ok(());
        }
        Err(err) => {
            log_event(
                event_tx,
                info_hash,
                format!("[upload] disk task join error for {addr}: {err}"),
            );
            return Ok(());
        }
    };

    let sent_len = block.len() as u64;
    conn.send(&PeerMessage::Piece {
        index: req.piece_index,
        begin: req.begin,
        block,
    })
    .await?;
    let status = {
        let mut st = lock_state(shared);
        let now_ms = st.now_ms();
        st.traffic.record_payload_up(sent_len);
        st.uploaded_bytes = st.uploaded_bytes.saturating_add(sent_len);
        st.up_speed.record(now_ms, sent_len);
        st.choker.record_uploaded(addr, sent_len);
        peer_up_speed.record(now_ms, sent_len);
        let peer_rate = {
            let entry = st
                .peer_up_speeds
                .entry(addr)
                .or_insert_with(|| SpeedWindow::new(SPEED_WINDOW_MS));
            entry.record(now_ms, sent_len);
            entry.rate_bps(now_ms)
        };
        if let Some(ps) = st.peers.get_mut(&addr) {
            ps.upload_rate_bps = peer_rate;
        }
        st.status
    };
    emit_state_update(shared, info_hash, status, internal_tx);
    Ok(())
}

fn effective_upload_slots(st: &SharedDownloadState, global_upload_slots: usize) -> usize {
    if st.properties.upload_slots > 0 {
        st.properties.upload_slots
    } else {
        global_upload_slots
    }
}

/// Synchronizes a peer session's `am_choking` state with the torrent's BEP 3 [`Choker`],
/// immediately sending `PeerMessage::Unchoke` or `PeerMessage::Choke` when flipped.
async fn sync_choke_state(
    conn: &mut PeerConnection,
    peer_state: &mut PeerState,
    choke_rx: &mut watch::Receiver<bool>,
) -> Result<bool, PeerConnError> {
    let desired_choked = *choke_rx.borrow_and_update();
    if peer_state.am_choking != desired_choked {
        peer_state.am_choking = desired_choked;
        if desired_choked {
            conn.send(&PeerMessage::Choke).await?;
        } else {
            conn.send(&PeerMessage::Unchoke).await?;
        }
        Ok(true)
    } else {
        Ok(false)
    }
}

/// Computes the effective peer transport policy from global settings.
///
/// When a TCP proxy is active or uTP is disabled, UDP/uTP peer transport is suppressed and the
/// effective mode is [`TransportMode::TcpOnly`].
fn effective_transport_mode(settings: &EngineSettings) -> TransportMode {
    if ProxyConfig::from_settings(settings).is_some()
        || settings.transport_mode == TransportMode::TcpOnly
        || !settings.enable_utp
    {
        TransportMode::TcpOnly
    } else {
        settings.transport_mode
    }
}

/// Returns `true` when a peer connection using `is_utp` (`true` for uTP, `false` for TCP) is
/// permitted under `mode`.
const fn transport_allowed(mode: TransportMode, is_utp: bool) -> bool {
    match mode {
        TransportMode::TcpOnly => !is_utp,
        TransportMode::UtpOnly => is_utp,
        TransportMode::PreferUtp | TransportMode::PreferTcp => true,
    }
}

/// Returns `true` when the live effective transport policy disallows `is_utp`.
fn is_transport_violated(
    rx: &mut watch::Receiver<TransportMode>,
    settings: &SharedSettings,
    is_utp: bool,
) -> bool {
    !transport_allowed(*rx.borrow_and_update(), is_utp)
        || !transport_allowed(effective_transport_mode(&lock_settings(settings)), is_utp)
}

/// Resolves immediately once the live effective [`TransportMode`] disallows `is_utp`.
async fn wait_for_transport_violation(
    rx: &mut watch::Receiver<TransportMode>,
    settings: &SharedSettings,
    is_utp: bool,
) {
    loop {
        if is_transport_violated(rx, settings, is_utp) {
            return;
        }
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// Resolves if the live [`TransportMode`] switches to a strict mode that conflicts with an
/// in-flight outbound dial using `dial_mode`.
async fn wait_for_strict_dial_conflict(
    rx: &mut watch::Receiver<TransportMode>,
    dial_mode: TransportMode,
) {
    loop {
        let cur = *rx.borrow_and_update();
        let conflicts = matches!(
            (dial_mode, cur),
            (TransportMode::TcpOnly, TransportMode::UtpOnly)
                | (TransportMode::UtpOnly, TransportMode::TcpOnly)
                | (
                    TransportMode::PreferUtp | TransportMode::PreferTcp,
                    TransportMode::TcpOnly | TransportMode::UtpOnly,
                )
        );
        if conflicts {
            return;
        }
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

fn should_drop_peer(
    addr: SocketAddr,
    shared: &Arc<Mutex<SharedDownloadState>>,
    banned: &BannedIps,
) -> bool {
    let addr = normalize_socket_addr(addr);
    if lock_banned(banned).contains(&addr.ip()) {
        return true;
    }
    let mut st = lock_state(shared);
    if st.disconnected_peers.remove(&addr) {
        return true;
    }
    matches!(
        st.status,
        TorrentStatus::Paused | TorrentStatus::Stopped | TorrentStatus::Queued
    )
}

fn is_pex_enabled(shared: &Arc<Mutex<SharedDownloadState>>, settings: &SharedSettings) -> bool {
    if !lock_settings(settings).enable_pex {
        return false;
    }
    let st = lock_state(shared);
    st.properties.enable_pex && !st.meta.info.private
}

fn is_dht_enabled_for_torrent(
    shared: &Arc<Mutex<SharedDownloadState>>,
    settings: &SharedSettings,
) -> bool {
    if active_proxy_config(settings).is_some() {
        return false;
    }
    let st = lock_state(shared);
    st.properties.enable_dht && !st.meta.info.private
}

fn is_lpd_enabled_for_torrent(
    shared: &Arc<Mutex<SharedDownloadState>>,
    settings: &SharedSettings,
) -> bool {
    let lpd_globally_allowed = {
        let s = lock_settings(settings);
        s.enable_lpd && ProxyConfig::from_settings(&s).is_none()
    };
    if !lpd_globally_allowed {
        return false;
    }
    let st = lock_state(shared);
    st.properties.enable_lpd
        && !st.meta.info.private
        && matches!(
            st.status,
            TorrentStatus::Downloading | TorrentStatus::Seeding
        )
}

/// Dispatches an incoming BEP 14 LSD announcement to matching active, non-private torrents.
fn dispatch_lsd_announcement(
    ann: &LsdAnnouncement,
    registry: &SharedRegistry,
    banned: &BannedIps,
    settings: &SharedSettings,
    event_tx: &broadcast::Sender<EngineEvent>,
) -> usize {
    {
        let s = lock_settings(settings);
        if !s.enable_lpd || ProxyConfig::from_settings(&s).is_some() {
            return 0;
        }
    }
    let peer_addr = normalize_socket_addr(ann.peer_addr);
    if lock_banned(banned).contains(&peer_addr.ip()) {
        return 0;
    }
    let mut dispatched = 0usize;
    for &ih in &ann.info_hashes {
        let Some(shared) = lock_registry(registry).get(&ih).cloned() else {
            continue;
        };
        if !is_lpd_enabled_for_torrent(&shared, settings) {
            continue;
        }
        let (skip, tx) = {
            let mut st = lock_state(&shared);
            st.lsd_local_peers.insert(peer_addr.ip());
            (
                !is_dialable_peer_addr(peer_addr)
                    || st.is_self_endpoint(peer_addr)
                    || st.peers.contains_key(&peer_addr)
                    || st.is_on_bad_peer_cooldown(&peer_addr),
                st.peer_feed_tx.clone(),
            )
        };
        if skip {
            continue;
        }
        let _ = tx.send(peer_addr);
        let hex = ih.to_hex();
        let short_hash = hex.get(..8).unwrap_or(&hex);
        log_event(
            event_tx,
            ih,
            format!("[lsd] discovered local peer {peer_addr} ({short_hash})"),
        );
        dispatched += 1;
    }
    dispatched
}

/// Background BEP 14 Local Peer Discovery broadcaster and multicast listener.
async fn run_lsd_service(
    listen_port: u16,
    mut announce_rx: mpsc::Receiver<InfoHash>,
    registry: SharedRegistry,
    banned: BannedIps,
    settings: SharedSettings,
    traffic: SharedTraffic,
    event_tx: broadcast::Sender<EngineEvent>,
) {
    let socket = match LsdSocket::bind() {
        Ok(s) => s,
        Err(err) => {
            let _ = event_tx.send(EngineEvent::Log {
                info_hash: None,
                message: format!(
                    "[{}] [lsd] failed to bind UDP multicast 0.0.0.0:{LSD_PORT}: {err}",
                    magnet::timestamp_hms()
                ),
            });
            return;
        }
    };
    let lsd_listen_label = if socket.has_ipv6() {
        format!(
            "239.192.152.143:{LSD_PORT} and [{LSD_MULTICAST_V6}]:{LSD_PORT} (dual-stack BEP 14 Local Peer Discovery)"
        )
    } else {
        format!("239.192.152.143:{LSD_PORT} (BEP 14 Local Peer Discovery)")
    };
    let _ = event_tx.send(EngineEvent::Log {
        info_hash: None,
        message: format!(
            "[{}] [lsd] listening on {lsd_listen_label}",
            magnet::timestamp_hms()
        ),
    });

    let announce_port = if listen_port == 0 { 6881 } else { listen_port };
    let mut periodic_tick = interval(LSD_ANNOUNCE_INTERVAL);
    periodic_tick.tick().await; // consume immediate first tick; active torrents announce on start/resume
    let mut pending: VecDeque<InfoHash> = VecDeque::new();
    let mut last_sent_at: Option<tokio::time::Instant> = None;

    loop {
        let next_send_at = if pending.is_empty() {
            None
        } else {
            match last_sent_at {
                Some(prev) => Some(prev + LSD_MIN_SPACING),
                None => Some(tokio::time::Instant::now()),
            }
        };

        tokio::select! {
            recv_res = socket.recv(Some(traffic.wire_ref())) => {
                if let Ok(Some(ann)) = recv_res {
                    dispatch_lsd_announcement(&ann, &registry, &banned, &settings, &event_tx);
                }
            }
            maybe_ih = announce_rx.recv() => {
                let Some(ih) = maybe_ih else {
                    break;
                };
                if !pending.contains(&ih) {
                    pending.push_back(ih);
                }
            }
            _ = periodic_tick.tick() => {
                let lpd_ok = {
                    let s = lock_settings(&settings);
                    s.enable_lpd && ProxyConfig::from_settings(&s).is_none()
                };
                if lpd_ok {
                    let snapshot: Vec<(InfoHash, Arc<Mutex<SharedDownloadState>>)> = {
                        let reg = lock_registry(&registry);
                        reg.iter().map(|(&ih, s)| (ih, Arc::clone(s))).collect()
                    };
                    for (ih, shared) in snapshot {
                        if is_lpd_enabled_for_torrent(&shared, &settings) && !pending.contains(&ih) {
                            pending.push_back(ih);
                        }
                    }
                }
            }
            _ = async {
                if let Some(deadline) = next_send_at {
                    tokio::time::sleep_until(deadline).await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                while let Some(ih) = pending.pop_front() {
                    let shared_opt = lock_registry(&registry).get(&ih).cloned();
                    let eligible = shared_opt
                        .as_ref()
                        .is_some_and(|shared| is_lpd_enabled_for_torrent(shared, &settings));
                    if !eligible {
                        continue;
                    }
                    let _ = socket
                        .announce(announce_port, ih, Some(traffic.wire_ref()))
                        .await;
                    last_sent_at = Some(tokio::time::Instant::now());
                    break;
                }
            }
        }
    }
}

fn local_metadata_size(shared: &Arc<Mutex<SharedDownloadState>>) -> Option<usize> {
    let len = lock_state(shared).meta.raw_info.len();
    (len > 0).then_some(len)
}

#[derive(Debug, Clone, Copy, Default)]
struct RemoteExtIds {
    ut_pex: Option<u8>,
    ut_metadata: Option<u8>,
    ut_holepunch: Option<u8>,
}

fn is_holepunch_enabled(
    shared: &Arc<Mutex<SharedDownloadState>>,
    settings: &SharedSettings,
) -> bool {
    let hp_globally_allowed = {
        let s = lock_settings(settings);
        s.enable_utp
            && s.transport_mode != TransportMode::TcpOnly
            && ProxyConfig::from_settings(&s).is_none()
    };
    if !hp_globally_allowed {
        return false;
    }
    let st = lock_state(shared);
    !st.meta.info.private && st.utp_mux.is_some()
}

fn handle_ext_handshake(
    addr: SocketAddr,
    payload: &[u8],
    shared: &Arc<Mutex<SharedDownloadState>>,
) -> Option<RemoteExtIds> {
    let ext = ExtendedHandshake::decode(payload).ok()?;
    let hp_id = {
        let mut st = lock_state(shared);
        if let Some(ip) = ext.yourip {
            st.record_observed_external_ip(ip);
        }
        if let Some(v) = ext.client.as_deref().and_then(sanitize_client_version) {
            if let Some(ps) = st.peers.get_mut(&addr) {
                ps.client = v;
            }
        }
        let hp = if st.meta.info.private {
            None
        } else {
            ext.ut_holepunch
        };
        st.set_peer_holepunch_id(addr, hp);
        hp
    };
    Some(RemoteExtIds {
        ut_pex: ext.ut_pex,
        ut_metadata: ext.ut_metadata,
        ut_holepunch: hp_id,
    })
}

async fn send_holepunch_msg(
    conn: &mut PeerConnection,
    remote_ut_holepunch_id: Option<u8>,
    msg: &HolepunchMessage,
) -> Result<bool, PeerConnError> {
    let Some(hp_id) = remote_ut_holepunch_id else {
        return Ok(false);
    };
    conn.send(&PeerMessage::Extended {
        id: hp_id,
        payload: msg.encode(),
    })
    .await?;
    Ok(true)
}

fn maybe_send_holepunch_rendezvous(
    target_addr: SocketAddr,
    preferred_introducer: Option<SocketAddr>,
    info_hash: InfoHash,
    shared: &Arc<Mutex<SharedDownloadState>>,
    settings: &SharedSettings,
    event_tx: &broadcast::Sender<EngineEvent>,
) -> bool {
    let target_addr = normalize_socket_addr(target_addr);
    let preferred_introducer = preferred_introducer.map(normalize_socket_addr);
    if !is_holepunch_enabled(shared, settings) || !is_dialable_peer_addr(target_addr) {
        return false;
    }
    let chosen = {
        let mut st = lock_state(shared);
        if st.meta.info.private
            || st.is_self_endpoint(target_addr)
            || st.peers.contains_key(&target_addr)
        {
            return false;
        }
        let Some(introducers) = st.peer_introducers.get(&target_addr) else {
            return false;
        };
        let mut ordered_candidates: Vec<SocketAddr> = Vec::with_capacity(introducers.len());
        if let Some(pref) = preferred_introducer {
            if introducers.contains(&pref) {
                ordered_candidates.push(pref);
            }
        }
        for &intro in introducers {
            if !ordered_candidates.contains(&intro) {
                ordered_candidates.push(intro);
            }
        }
        let introducer = ordered_candidates.into_iter().find_map(|a| {
            if a == target_addr || st.is_on_holepunch_not_connected_cooldown(a, target_addr) {
                return None;
            }
            st.holepunch_peers
                .get(&a)
                .filter(|e| e.ut_holepunch_id.is_some())
                .map(|e| (a, e.tx.clone()))
        });
        let Some((intro_addr, intro_tx)) = introducer else {
            return false;
        };
        if !st.try_claim_rendezvous_slot(target_addr.ip()) {
            return false;
        }
        (intro_addr, intro_tx)
    };
    let (intro_addr, intro_tx) = chosen;
    if intro_tx
        .try_send(HolepunchMessage::Rendezvous(target_addr))
        .is_ok()
    {
        log_event(
            event_tx,
            info_hash,
            format!("[holepunch] sending Rendezvous({target_addr}) via introducer {intro_addr}"),
        );
        true
    } else {
        false
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_ut_holepunch_message(
    conn: &mut PeerConnection,
    src_addr: SocketAddr,
    remote_ut_holepunch_id: Option<u8>,
    info_hash: InfoHash,
    payload: &[u8],
    shared: &Arc<Mutex<SharedDownloadState>>,
    banned: &BannedIps,
    settings: &SharedSettings,
    event_tx: &broadcast::Sender<EngineEvent>,
) -> Result<bool, PeerConnError> {
    if !is_holepunch_enabled(shared, settings) {
        return Ok(false);
    }
    let src_addr = normalize_socket_addr(src_addr);
    let Ok(msg) = HolepunchMessage::decode(payload) else {
        return Ok(false);
    };
    match msg {
        HolepunchMessage::Rendezvous(target_addr) => {
            let target_addr = normalize_socket_addr(target_addr);
            if target_addr == src_addr {
                let sent = send_holepunch_msg(
                    conn,
                    remote_ut_holepunch_id,
                    &HolepunchMessage::Error {
                        addr: target_addr,
                        code: HolepunchErrorCode::NoSelf,
                    },
                )
                .await?;
                log_event(
                    event_tx,
                    info_hash,
                    format!(
                        "[holepunch] rejected Rendezvous({target_addr}) from {src_addr}: NoSelf"
                    ),
                );
                return Ok(sent);
            }
            if !is_dialable_peer_addr(target_addr) {
                let sent = send_holepunch_msg(
                    conn,
                    remote_ut_holepunch_id,
                    &HolepunchMessage::Error {
                        addr: target_addr,
                        code: HolepunchErrorCode::NoSuchPeer,
                    },
                )
                .await?;
                return Ok(sent);
            }
            let lookup: Result<mpsc::Sender<HolepunchMessage>, HolepunchErrorCode> = {
                let st = lock_state(shared);
                if st.meta.info.private {
                    return Ok(false);
                }
                match st.holepunch_peers.get(&target_addr) {
                    None => {
                        if st.known_peer_addrs.contains(&target_addr) {
                            Err(HolepunchErrorCode::NotConnected)
                        } else {
                            Err(HolepunchErrorCode::NoSuchPeer)
                        }
                    }
                    Some(entry) if entry.ut_holepunch_id.is_none() => {
                        Err(HolepunchErrorCode::NoSupport)
                    }
                    Some(entry) => Ok(entry.tx.clone()),
                }
            };
            match lookup {
                Err(code) => {
                    let sent = send_holepunch_msg(
                        conn,
                        remote_ut_holepunch_id,
                        &HolepunchMessage::Error {
                            addr: target_addr,
                            code,
                        },
                    )
                    .await?;
                    log_event(
                        event_tx,
                        info_hash,
                        format!(
                            "[holepunch] rejected Rendezvous({target_addr}) from {src_addr}: {code}"
                        ),
                    );
                    Ok(sent)
                }
                Ok(target_tx) => {
                    let _ = target_tx.try_send(HolepunchMessage::Connect(src_addr));
                    let sent = send_holepunch_msg(
                        conn,
                        remote_ut_holepunch_id,
                        &HolepunchMessage::Connect(target_addr),
                    )
                    .await?;
                    log_event(
                        event_tx,
                        info_hash,
                        format!(
                            "[holepunch] relayed Rendezvous between {src_addr} and {target_addr}"
                        ),
                    );
                    Ok(sent)
                }
            }
        }
        HolepunchMessage::Connect(peer_addr) => {
            let peer_addr = normalize_socket_addr(peer_addr);
            if !is_dialable_peer_addr(peer_addr)
                || peer_addr == src_addr
                || (peer_addr.ip().is_loopback() && !src_addr.ip().is_loopback())
                || lock_banned(banned).contains(&peer_addr.ip())
            {
                return Ok(false);
            }
            let triggered = {
                let mut st = lock_state(shared);
                let already_connected = if st.is_wanted_complete() {
                    st.peers.contains_key(&peer_addr)
                } else {
                    st.outbound_peers.contains(&peer_addr)
                };
                if st.meta.info.private
                    || st.is_self_endpoint(peer_addr)
                    || already_connected
                    || st.is_on_bad_peer_cooldown(&peer_addr)
                    || (st.is_wanted_complete() && st.is_on_seeder_cooldown(&peer_addr))
                {
                    false
                } else {
                    st.known_peer_addrs.insert(peer_addr);
                    let _ = st.holepunch_dial_tx.send(peer_addr);
                    true
                }
            };
            if triggered {
                log_event(
                    event_tx,
                    info_hash,
                    format!(
                        "[holepunch] received Connect({peer_addr}) from {src_addr}; initiating uTP ST_SYN dial"
                    ),
                );
            }
            Ok(false)
        }
        HolepunchMessage::Error { addr, code } => {
            let addr = normalize_socket_addr(addr);
            if code == HolepunchErrorCode::NotConnected {
                lock_state(shared).mark_holepunch_not_connected(src_addr, addr);
            }
            log_event(
                event_tx,
                info_hash,
                format!("[holepunch] introducer {src_addr} returned {code} for {addr}"),
            );
            Ok(false)
        }
    }
}

async fn handle_ut_metadata_message(
    conn: &mut PeerConnection,
    remote_ut_metadata_id: Option<u8>,
    payload: &[u8],
    shared: &Arc<Mutex<SharedDownloadState>>,
) -> Result<bool, PeerConnError> {
    let Some(remote_id) = remote_ut_metadata_id else {
        return Ok(false);
    };
    let Ok(MetadataMessage::Request { piece }) = MetadataMessage::decode(payload) else {
        return Ok(false);
    };
    let reply = {
        let st = lock_state(shared);
        MetadataMessage::reply_for_request(&st.meta.raw_info, piece)
    };
    conn.send(&PeerMessage::Extended {
        id: remote_id,
        payload: reply.encode(),
    })
    .await?;
    Ok(true)
}

fn handle_pex_message(
    src_addr: SocketAddr,
    info_hash: InfoHash,
    payload: &[u8],
    shared: &Arc<Mutex<SharedDownloadState>>,
    banned: &BannedIps,
    settings: &SharedSettings,
    event_tx: &broadcast::Sender<EngineEvent>,
) {
    if !is_pex_enabled(shared, settings) {
        return;
    }
    let src_addr = normalize_socket_addr(src_addr);
    let Ok(pex) = PexMessage::decode(payload) else {
        return;
    };
    let banned_ips: HashSet<IpAddr> = {
        let banned_set = lock_banned(banned);
        pex.added
            .iter()
            .map(|v4| IpAddr::V4(*v4.ip()))
            .chain(
                pex.added6
                    .iter()
                    .map(|v6| normalize_ip(IpAddr::V6(*v6.ip()))),
            )
            .filter(|ip| banned_set.contains(ip))
            .collect()
    };
    let mut queued_peers: Vec<SocketAddr> = Vec::new();
    let introducer_supports_hp = {
        let mut st = lock_state(shared);
        let we_are_seeding = st.our_bitfield.is_complete();
        let src_hp = !st.meta.info.private
            && st
                .holepunch_peers
                .get(&src_addr)
                .is_some_and(|e| e.ut_holepunch_id.is_some());
        for (i, v4) in pex.added.iter().enumerate() {
            if queued_peers.len() >= MAX_PEX_PEERS_PER_MSG {
                break;
            }
            let flags = pex.added_flags.get(i).copied().unwrap_or(0);
            // While seeding, skip peers explicitly flagged as seeders so we focus on leechers.
            if we_are_seeding && (flags & PEX_FLAG_SEED) != 0 {
                continue;
            }
            let sock = SocketAddr::V4(*v4);
            if !is_dialable_peer_addr(sock)
                || (v4.ip().is_loopback() && !src_addr.ip().is_loopback())
            {
                continue;
            }
            if sock == src_addr
                || st.is_self_endpoint(sock)
                || banned_ips.contains(&sock.ip())
                || st.peers.contains_key(&sock)
            {
                continue;
            }
            st.known_peer_addrs.insert(sock);
            if src_hp {
                st.record_peer_introducer(sock, src_addr);
            }
            let _ = st.peer_feed_tx.send(sock);
            queued_peers.push(sock);
        }
        for (i, v6) in pex.added6.iter().enumerate() {
            if queued_peers.len() >= MAX_PEX_PEERS_PER_MSG {
                break;
            }
            let flags = pex.added6_flags.get(i).copied().unwrap_or(0);
            if we_are_seeding && (flags & PEX_FLAG_SEED) != 0 {
                continue;
            }
            let sock = normalize_socket_addr(SocketAddr::V6(*v6));
            if !is_dialable_peer_addr(sock)
                || (sock.ip().is_loopback() && !src_addr.ip().is_loopback())
            {
                continue;
            }
            if sock == src_addr
                || st.is_self_endpoint(sock)
                || banned_ips.contains(&sock.ip())
                || st.peers.contains_key(&sock)
            {
                continue;
            }
            st.known_peer_addrs.insert(sock);
            if src_hp {
                st.record_peer_introducer(sock, src_addr);
            }
            let _ = st.peer_feed_tx.send(sock);
            queued_peers.push(sock);
        }
        src_hp
    };
    if !queued_peers.is_empty() {
        log_event(
            event_tx,
            info_hash,
            format!(
                "[pex] received {} peer(s) from {src_addr}",
                queued_peers.len()
            ),
        );
        if introducer_supports_hp {
            for sock in queued_peers {
                maybe_send_holepunch_rendezvous(
                    sock,
                    Some(src_addr),
                    info_hash,
                    shared,
                    settings,
                    event_tx,
                );
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn maybe_send_pex_update(
    conn: &mut PeerConnection,
    self_addr: SocketAddr,
    remote_ut_pex_id: Option<u8>,
    last_pex_sent: &mut Instant,
    known_pex_peers: &mut HashSet<SocketAddr>,
    shared: &Arc<Mutex<SharedDownloadState>>,
    settings: &SharedSettings,
) -> Result<bool, bt_net::PeerConnError> {
    let Some(pex_id) = remote_ut_pex_id else {
        return Ok(false);
    };
    if last_pex_sent.elapsed() < PEX_INTERVAL || !is_pex_enabled(shared, settings) {
        return Ok(false);
    }
    *last_pex_sent = Instant::now();
    let self_addr = normalize_socket_addr(self_addr);

    let current_peers: HashMap<SocketAddr, bool> = {
        let st = lock_state(shared);
        st.peers
            .iter()
            .filter_map(|(&sock, ps)| {
                let sock = normalize_socket_addr(sock);
                if sock == self_addr {
                    return None;
                }
                Some((sock, ps.progress >= 0.999))
            })
            .collect()
    };

    let mut added = Vec::new();
    let mut added_flags = Vec::new();
    let mut added6 = Vec::new();
    let mut added6_flags = Vec::new();
    for (&sock, &is_seed) in &current_peers {
        let flag = if is_seed { PEX_FLAG_SEED } else { 0 };
        match sock {
            SocketAddr::V4(v4) => {
                if added.len() < MAX_PEX_PEERS_PER_MSG && known_pex_peers.insert(sock) {
                    added.push(v4);
                    added_flags.push(flag);
                }
            }
            SocketAddr::V6(v6) => {
                if added6.len() < MAX_PEX_PEERS_PER_MSG && known_pex_peers.insert(sock) {
                    added6.push(v6);
                    added6_flags.push(flag);
                }
            }
        }
    }
    let mut dropped = Vec::new();
    let mut dropped6 = Vec::new();
    known_pex_peers.retain(|sock| {
        if current_peers.contains_key(sock) {
            true
        } else {
            match *sock {
                SocketAddr::V4(v4) if dropped.len() < MAX_PEX_PEERS_PER_MSG => dropped.push(v4),
                SocketAddr::V6(v6) if dropped6.len() < MAX_PEX_PEERS_PER_MSG => dropped6.push(v6),
                _ => {}
            }
            false
        }
    });

    if added.is_empty() && added6.is_empty() && dropped.is_empty() && dropped6.is_empty() {
        return Ok(false);
    }
    let msg = PexMessage {
        added,
        added_flags,
        added6,
        added6_flags,
        dropped,
        dropped6,
    };
    conn.send(&PeerMessage::Extended {
        id: pex_id,
        payload: msg.encode(),
    })
    .await?;
    Ok(true)
}

/// Returns `true` if any managed torrent is actively downloading wanted pieces or fetching metadata.
fn has_active_downloads(torrents: &HashMap<InfoHash, ManagedTorrent>) -> bool {
    torrents.values().any(|entry| {
        matches!(
            entry.snapshot.status,
            TorrentStatus::Downloading | TorrentStatus::FetchingMetadata
        )
    })
}

/// Synchronizes the global upload [`TokenBucketLimiter`] with `settings.max_upload_kbps`
/// or `settings.alt_upload_kbps` (when `alt_upload_when_not_downloading` is enabled and no
/// torrent is actively downloading).
fn sync_global_upload_limit(
    torrents: &HashMap<InfoHash, ManagedTorrent>,
    settings: &SharedSettings,
    up_limiter: &TokenBucketLimiter,
) -> u64 {
    let target_bps = {
        let s = lock_settings(settings);
        s.effective_upload_kbps(has_active_downloads(torrents))
            .saturating_mul(1024)
    };
    if up_limiter.rate_bps() != target_bps {
        up_limiter.set_rate_bps(target_bps);
    }
    target_bps
}

/// Returns `true` if the global token-bucket limiters should be enforced for `peer_addr`.
/// Local peers (loopback, RFC 1918, link-local, or BEP 14 LSD-discovered) bypass the global
/// limiters when `EngineSettings::limit_local_peer_bandwidth` is `false`.
fn should_apply_global_limit(
    shared: &Arc<Mutex<SharedDownloadState>>,
    settings: &SharedSettings,
    peer_addr: SocketAddr,
) -> bool {
    if lock_settings(settings).limit_local_peer_bandwidth {
        return true;
    }
    !lock_state(shared).is_local_peer(peer_addr)
}

/// Acquires `bytes` from the global (unless bypassed for a local peer with
/// `limit_local_peer_bandwidth = false`) and per-torrent [`TokenBucketLimiter`]s,
/// aborting immediately if `cancel_rx` fires.
async fn acquire_bandwidth(
    shared: &Arc<Mutex<SharedDownloadState>>,
    settings: &SharedSettings,
    peer_addr: SocketAddr,
    bytes: usize,
    is_upload: bool,
    cancel_rx: &mut watch::Receiver<bool>,
) -> bool {
    let apply_global = should_apply_global_limit(shared, settings, peer_addr);
    let (global_lim, torrent_lim, mut local_limit_rx, is_local) = {
        let st = lock_state(shared);
        let is_local = st.is_local_peer(peer_addr);
        let (global_lim, torrent_lim) = if is_upload {
            (st.global_up_limiter.clone(), st.torrent_up_limiter.clone())
        } else {
            (
                st.global_down_limiter.clone(),
                st.torrent_down_limiter.clone(),
            )
        };
        (
            global_lim,
            torrent_lim,
            st.local_limit_tx.subscribe(),
            is_local,
        )
    };
    if apply_global {
        if is_local {
            if !global_lim
                .acquire_while(bytes, cancel_rx, &mut local_limit_rx)
                .await
            {
                return false;
            }
        } else if !global_lim.acquire(bytes, cancel_rx).await {
            return false;
        }
    }
    torrent_lim.acquire(bytes, cancel_rx).await
}

/// Same as [`acquire_bandwidth`], also aborting immediately if a live [`TransportMode`] change
/// disallows the peer's active transport (`is_utp`).
#[allow(clippy::too_many_arguments)]
async fn acquire_bandwidth_for_peer(
    shared: &Arc<Mutex<SharedDownloadState>>,
    settings: &SharedSettings,
    peer_addr: SocketAddr,
    bytes: usize,
    is_upload: bool,
    cancel_rx: &mut watch::Receiver<bool>,
    transport_mode_rx: &mut watch::Receiver<TransportMode>,
    is_utp: bool,
) -> bool {
    tokio::select! {
        ok = acquire_bandwidth(shared, settings, peer_addr, bytes, is_upload, cancel_rx) => ok,
        _ = wait_for_transport_violation(transport_mode_rx, settings, is_utp) => false,
    }
}

/// Computes per-peer in-flight block pipeline depth scaled proportionally to the active
/// download cap and connected peer count so remote peers cannot dump large bursts into
/// kernel/uTP buffers when throttled.
fn compute_pipeline_depth(rate_bps: u64, active_peers: usize) -> usize {
    if rate_bps == 0 {
        return PIPELINE_DEPTH;
    }
    let denom = (active_peers.max(1) as u64).saturating_mul(DEFAULT_BLOCK_SIZE as u64);
    (rate_bps / denom.max(1)).clamp(1, PIPELINE_DEPTH as u64) as usize
}

/// Computes the live per-peer block pipeline depth for `shared` from the tighter of the
/// global (when applicable to `peer_addr`) and per-torrent download limiters (`0` = unlimited).
fn effective_pipeline_depth(
    shared: &Arc<Mutex<SharedDownloadState>>,
    settings: &SharedSettings,
    peer_addr: SocketAddr,
) -> usize {
    let apply_global = should_apply_global_limit(shared, settings, peer_addr);
    let (global_rate, torrent_rate, active_peers) = {
        let st = lock_state(shared);
        (
            if apply_global {
                st.global_down_limiter.rate_bps()
            } else {
                0
            },
            st.torrent_down_limiter.rate_bps(),
            st.peers.len(),
        )
    };
    let effective_rate = match (global_rate, torrent_rate) {
        (0, t) => t,
        (g, 0) => g,
        (g, t) => g.min(t),
    };
    compute_pipeline_depth(effective_rate, active_peers)
}

/// Isolated inbound peer seeding handler driven solely by `TcpListener` accepts.
///
/// Completely separate from the outbound download loop (`run_peer_session`).
async fn handle_inbound_seeding_peer(
    mut conn: PeerConnection,
    info_hash: InfoHash,
    shared: Arc<Mutex<SharedDownloadState>>,
    banned: BannedIps,
    settings: SharedSettings,
    internal_tx: mpsc::Sender<InternalUpdate>,
    event_tx: broadcast::Sender<EngineEvent>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let addr = normalize_socket_addr(conn.remote_addr());
    let is_utp = conn.transport_kind() == "uTP";
    let transport = conn.transport_kind().to_owned();
    let client_name = decode_peer_id(conn.remote_peer_id());
    let geoip = Arc::clone(&lock_state(&shared).geoip);
    let country = geoip.lookup_country_code(addr.ip());
    let (
        num_pieces,
        bitfield_bytes,
        has_any,
        current_status,
        mut have_rx,
        run_gen,
        mut cancel_rx,
        mut transport_mode_rx,
        mut choke_rx,
        session_id,
        mut holepunch_rx,
    ) = {
        let mut st = lock_state(&shared);
        let mut transport_mode_rx = st.transport_mode_tx.subscribe();
        if st.is_stopped_or_paused()
            || is_transport_violated(&mut transport_mode_rx, &settings, is_utp)
        {
            return Ok(());
        }
        st.peers.insert(
            addr,
            PeerSnapshot {
                addr: addr.to_string(),
                country,
                client: client_name.clone(),
                transport: transport.clone(),
                progress: 0.0,
                download_rate_bps: 0,
                upload_rate_bps: 0,
            },
        );
        let choke_rx = st.choker.register_peer(addr);
        let (session_id, holepunch_rx) = st.register_peer_session(addr);
        (
            st.meta.num_pieces(),
            st.our_bitfield.as_bytes().to_vec(),
            st.our_bitfield.count_ones() > 0,
            st.status,
            st.have_tx.subscribe(),
            st.run_generation,
            st.cancel_tx.subscribe(),
            transport_mode_rx,
            choke_rx,
            session_id,
            holepunch_rx,
        )
    };
    let mse_suffix = if conn.is_encrypted() {
        " [mse: RC4]"
    } else if conn.used_mse() {
        " [mse: plaintext]"
    } else {
        ""
    };
    let inbound_log = if transport == "uTP" {
        format!("[utp] accepted inbound peer {addr} ({client_name}){mse_suffix}")
    } else {
        format!("[seed] inbound peer {addr} ({client_name}) connected{mse_suffix}")
    };
    log_event(&event_tx, info_hash, inbound_log);
    emit_state_update_for_gen(&shared, info_hash, current_status, run_gen, &internal_tx);

    if has_any {
        conn.send(&PeerMessage::Bitfield(bitfield_bytes)).await?;
    }

    if conn.remote_supports_extensions() {
        let pex_on = is_pex_enabled(&shared, &settings);
        let hp_on = is_holepunch_enabled(&shared, &settings);
        let meta_size = local_metadata_size(&shared);
        let _ = conn
            .send(&PeerMessage::Extended {
                id: EXTENDED_HANDSHAKE_ID,
                payload: ExtendedHandshake::local_with_extensions(meta_size, pex_on, hp_on)
                    .encode(),
            })
            .await;
    }

    let mut peer_state = PeerState::new(num_pieces);
    let mut peer_up_speed = SpeedWindow::new(SPEED_WINDOW_MS);
    let mut last_sent = Instant::now();
    let mut remote_ut_pex_id: Option<u8> = None;
    let mut remote_ut_metadata_id: Option<u8> = None;
    let mut remote_ut_holepunch_id: Option<u8> = None;
    let mut last_pex_sent = Instant::now();
    let mut known_pex_peers: HashSet<SocketAddr> = HashSet::new();

    loop {
        if *cancel_rx.borrow() || should_drop_peer(addr, &shared, &banned) {
            break;
        }
        if is_transport_violated(&mut transport_mode_rx, &settings, is_utp) {
            log_event(
                &event_tx,
                info_hash,
                format!("[peer] disconnecting inbound {addr} ({transport}) due to transport mode change"),
            );
            break;
        }
        while let Ok(piece_idx) = have_rx.try_recv() {
            if conn.send(&PeerMessage::Have(piece_idx)).await.is_err() {
                break;
            }
            last_sent = Instant::now();
        }

        let msg = tokio::select! {
            _ = cancel_rx.changed() => {
                break;
            }
            _ = wait_for_transport_violation(&mut transport_mode_rx, &settings, is_utp) => {
                log_event(
                    &event_tx,
                    info_hash,
                    format!("[peer] disconnecting inbound {addr} ({transport}) due to transport mode change"),
                );
                break;
            }
            Ok(()) = choke_rx.changed() => {
                if sync_choke_state(&mut conn, &mut peer_state, &mut choke_rx).await? {
                    last_sent = Instant::now();
                }
                continue;
            }
            have_res = have_rx.recv() => {
                if let Ok(piece_idx) = have_res {
                    conn.send(&PeerMessage::Have(piece_idx)).await?;
                    last_sent = Instant::now();
                }
                continue;
            }
            Some(hp_msg) = holepunch_rx.recv() => {
                if is_holepunch_enabled(&shared, &settings)
                    && send_holepunch_msg(&mut conn, remote_ut_holepunch_id, &hp_msg).await?
                {
                    last_sent = Instant::now();
                }
                continue;
            }
            recv_res = timeout(Duration::from_secs(10), conn.recv()) => {
                match recv_res {
                    Ok(Ok(m)) => m,
                    Ok(Err(_)) => break,
                    Err(_) => {
                        if maybe_send_pex_update(
                            &mut conn,
                            addr,
                            remote_ut_pex_id,
                            &mut last_pex_sent,
                            &mut known_pex_peers,
                            &shared,
                            &settings,
                        )
                        .await?
                        {
                            last_sent = Instant::now();
                        } else if last_sent.elapsed() >= KEEPALIVE_INTERVAL {
                            conn.send(&PeerMessage::KeepAlive).await?;
                            last_sent = Instant::now();
                        }
                        continue;
                    }
                }
            }
        };
        match msg {
            PeerMessage::Interested => {
                peer_state.peer_interested = true;
                let global_slots = lock_settings(&settings).upload_slots_per_torrent;
                {
                    let mut st = lock_state(&shared);
                    let seeding = st.our_bitfield.is_complete();
                    let slots = effective_upload_slots(&st, global_slots);
                    st.choker.set_interested(addr, true, seeding, slots);
                }
                if sync_choke_state(&mut conn, &mut peer_state, &mut choke_rx).await? {
                    last_sent = Instant::now();
                }
            }
            PeerMessage::NotInterested => {
                peer_state.peer_interested = false;
                let global_slots = lock_settings(&settings).upload_slots_per_torrent;
                {
                    let mut st = lock_state(&shared);
                    let seeding = st.our_bitfield.is_complete();
                    let slots = effective_upload_slots(&st, global_slots);
                    st.choker.set_interested(addr, false, seeding, slots);
                }
                if sync_choke_state(&mut conn, &mut peer_state, &mut choke_rx).await? {
                    last_sent = Instant::now();
                }
            }
            PeerMessage::Request {
                index,
                begin,
                length,
            } => {
                if !peer_state.am_choking && length > 0 && length <= DEFAULT_BLOCK_SIZE {
                    if !acquire_bandwidth_for_peer(
                        &shared,
                        &settings,
                        addr,
                        length as usize,
                        true,
                        &mut cancel_rx,
                        &mut transport_mode_rx,
                        is_utp,
                    )
                    .await
                    {
                        break;
                    }
                    serve_upload_request(
                        &mut conn,
                        addr,
                        info_hash,
                        BlockSpec {
                            piece_index: index,
                            begin,
                            length,
                        },
                        &shared,
                        &mut peer_up_speed,
                        &internal_tx,
                        &event_tx,
                    )
                    .await?;
                    last_sent = Instant::now();
                }
            }
            PeerMessage::Extended {
                id: EXTENDED_HANDSHAKE_ID,
                payload,
            } => {
                if let Some(ids) = handle_ext_handshake(addr, &payload, &shared) {
                    remote_ut_pex_id = ids.ut_pex;
                    remote_ut_metadata_id = ids.ut_metadata;
                    remote_ut_holepunch_id = ids.ut_holepunch;
                }
            }
            PeerMessage::Extended {
                id: LOCAL_UT_METADATA_ID,
                payload,
            } => {
                if handle_ut_metadata_message(&mut conn, remote_ut_metadata_id, &payload, &shared)
                    .await?
                {
                    last_sent = Instant::now();
                }
            }
            PeerMessage::Extended {
                id: LOCAL_UT_PEX_ID,
                payload,
            } => {
                handle_pex_message(
                    addr, info_hash, &payload, &shared, &banned, &settings, &event_tx,
                );
            }
            PeerMessage::Extended {
                id: LOCAL_UT_HOLEPUNCH_ID,
                payload,
            } => {
                if handle_ut_holepunch_message(
                    &mut conn,
                    addr,
                    remote_ut_holepunch_id,
                    info_hash,
                    &payload,
                    &shared,
                    &banned,
                    &settings,
                    &event_tx,
                )
                .await?
                {
                    last_sent = Instant::now();
                }
            }
            other => {
                update_peer_and_availability(addr, &mut peer_state, &other, &shared);
                let mut st = lock_state(&shared);
                if st.our_bitfield.is_complete() && peer_state.bitfield.is_complete() {
                    st.mark_seeder_cooldown(addr);
                    break;
                }
            }
        }
    }

    let global_slots = lock_settings(&settings).upload_slots_per_torrent;
    let status = {
        let mut st = lock_state(&shared);
        if st.unregister_peer_session(addr, session_id) {
            let seeding = st.our_bitfield.is_complete();
            let slots = effective_upload_slots(&st, global_slots);
            st.choker.unregister_peer(addr, seeding, slots);
        }
        st.status
    };
    emit_state_update_for_gen(&shared, info_hash, status, run_gen, &internal_tx);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn spawn_torrent_worker(
    shared: Arc<Mutex<SharedDownloadState>>,
    skip_hash_check: bool,
    peer_id: PeerId,
    listen_port: u16,
    banned: BannedIps,
    settings: SharedSettings,
    dht: SharedDht,
    internal_tx: mpsc::Sender<InternalUpdate>,
    event_tx: broadcast::Sender<EngineEvent>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let global_cap = lock_settings(&settings).max_peers_per_torrent.max(1);
        let (info_hash, total_len, tiers, max_peers, run_gen, mut cancel_rx) = {
            let st = lock_state(&shared);
            (
                st.meta.info_hash,
                st.meta.total_length(),
                dedup_tracker_tiers(st.meta.tracker_tiers()),
                st.priority.max_peer_slots().min(global_cap),
                st.run_generation,
                st.cancel_tx.subscribe(),
            )
        };

        // 1. Incremental hash-check of existing files on disk (skip if requested or already verified)
        let should_check = !skip_hash_check && !lock_state(&shared).checked_on_disk;
        if should_check {
            let (
                piece_count,
                save_base,
                store_clone,
                uploaded_snap,
                seeds_snap,
                started_at,
                trackers_snap,
            ) = {
                let st = lock_state(&shared);
                (
                    st.meta.info.pieces.len(),
                    st.meta.info.name.clone(),
                    st.store.clone(),
                    st.uploaded_bytes,
                    st.seeds,
                    st.started_at,
                    st.trackers.clone(),
                )
            };
            emit_state_update_for_gen(
                &shared,
                info_hash,
                TorrentStatus::Checking,
                run_gen,
                &internal_tx,
            );

            // Run disk reads & SHA-1 hashing completely lock-free so the coordinator publishes live updates.
            let internal_check = internal_tx.clone();
            let checked = tokio::task::spawn_blocking(move || {
                store_clone.verify_existing_pieces_with_progress(|_, _, verified_bytes, bf| {
                    let _ = internal_check.try_send(InternalUpdate {
                        info_hash,
                        run_generation: run_gen,
                        downloaded_bytes: verified_bytes,
                        uploaded_bytes: uploaded_snap,
                        remaining_bytes: total_len.saturating_sub(verified_bytes),
                        download_rate_bps: 0,
                        upload_rate_bps: 0,
                        connected_peers: 0,
                        seeds: seeds_snap,
                        status: TorrentStatus::Checking,
                        progress: if total_len == 0 {
                            1.0
                        } else {
                            (verified_bytes as f32 / total_len as f32).clamp(0.0, 1.0)
                        },
                        pieces: bf.clone(),
                        elapsed_secs: started_at.elapsed().as_secs(),
                        trackers: trackers_snap.clone(),
                        peers: Vec::new(),
                    });
                })
            })
            .await;

            if *cancel_rx.borrow() {
                return;
            }
            if let Ok((existing_bf, existing_bytes)) = checked {
                let have_count = existing_bf.count_ones();
                let next_status = {
                    let mut st = lock_state(&shared);
                    if st.run_generation != run_gen {
                        return;
                    }
                    st.our_bitfield = existing_bf;
                    st.notify_piece_state_changed();
                    st.downloaded_bytes = existing_bytes;
                    st.checked_on_disk = true;
                    let is_complete = st.is_wanted_complete();
                    let desired = st.desired_status;
                    let next = if matches!(desired, TorrentStatus::Paused | TorrentStatus::Stopped)
                    {
                        desired
                    } else if is_complete {
                        TorrentStatus::Seeding
                    } else {
                        TorrentStatus::Downloading
                    };
                    st.status = next;
                    next
                };
                if have_count > 0 {
                    log_event(
                        &event_tx,
                        info_hash,
                        format!(
                            "[check] verified {have_count}/{piece_count} existing pieces for '{save_base}'"
                        ),
                    );
                }
                emit_state_update_reliable_for_gen(
                    &shared,
                    info_hash,
                    next_status,
                    run_gen,
                    &internal_tx,
                )
                .await;

                // If the torrent was Paused/Stopped before restart, rest here at the verified percentage.
                if matches!(next_status, TorrentStatus::Paused | TorrentStatus::Stopped) {
                    let _ = event_tx.send(EngineEvent::StatusChanged {
                        info_hash,
                        status: next_status,
                    });
                    return;
                }
            }
        }

        // 2. Unified concurrent tracker announce loop for BOTH Downloading and Seeding!
        let (downloaded_now, left_now, started_as_seeder) = {
            let st = lock_state(&shared);
            let complete = st.is_wanted_complete();
            let left = if complete {
                0
            } else {
                total_len.saturating_sub(st.downloaded_bytes)
            };
            (st.downloaded_bytes, left, complete)
        };
        if started_as_seeder {
            emit_state_update(&shared, info_hash, TorrentStatus::Seeding, &internal_tx);
            let _ = event_tx.send(EngineEvent::StatusChanged {
                info_hash,
                status: TorrentStatus::Seeding,
            });
        }
        if is_lpd_enabled_for_torrent(&shared, &settings) {
            let tx = lock_state(&shared).lsd_announce_tx.clone();
            let _ = tx.try_send(info_hash);
        }

        let req = AnnounceRequest {
            info_hash,
            peer_id,
            port: if listen_port == 0 { 6881 } else { listen_port },
            uploaded: 0,
            downloaded: downloaded_now,
            left: left_now,
            compact: true,
            event: Some(AnnounceEvent::Started),
        };

        let (tracker_sem, traffic_worker) = {
            let st = lock_state(&shared);
            (Arc::clone(&st.tracker_sem), Arc::clone(&st.traffic))
        };
        let udp_ok = udp_trackers_enabled(&settings);
        let mut tracker_set = JoinSet::new();
        let mut updated_initial_tracker_rows = false;
        for tier in &tiers {
            for url in tier {
                if is_udp_tracker_url(url) && !udp_ok {
                    let mut st = lock_state(&shared);
                    if let Some(tr) = st.trackers.iter_mut().find(|t| &t.url == url) {
                        tr.announcing = false;
                        tr.is_error = false;
                        tr.update_in_secs = 0;
                        tr.status = "disabled".to_owned();
                    }
                    updated_initial_tracker_rows = true;
                    continue;
                }
                if lock_state(&shared).is_tracker_backed_off(url) {
                    let mut st = lock_state(&shared);
                    let rem_secs = st.remaining_tracker_backoff_secs(url).max(1);
                    let last_err = st.last_tracker_error(url);
                    if let Some(tr) = st.trackers.iter_mut().find(|t| &t.url == url) {
                        tr.announcing = false;
                        tr.is_error = true;
                        tr.update_in_secs = rem_secs;
                        if tr.status == "updating..." || tr.status.is_empty() {
                            if let Some(err) = last_err {
                                tr.status = err;
                            } else {
                                tr.status = "tracker unreachable".to_owned();
                            }
                        }
                    }
                    updated_initial_tracker_rows = true;
                    continue;
                }
                if !lock_state(&shared).tracker_event_allowed(url) {
                    // Resumed/restarted right after a successful announce: honour the
                    // tracker's `min interval` instead of re-announcing immediately.
                    let mut st = lock_state(&shared);
                    let rem_secs = st.tracker_remaining_secs(url);
                    if let Some(tr) = st.trackers.iter_mut().find(|t| &t.url == url) {
                        tr.announcing = false;
                        tr.is_error = false;
                        tr.update_in_secs = rem_secs;
                        tr.status = "working".to_owned();
                    }
                    updated_initial_tracker_rows = true;
                    continue;
                }
                let url_owned = url.clone();
                let req_clone = req.clone();
                let sem_clone = Arc::clone(&tracker_sem);
                let wire_clone = traffic_worker.wire();
                let proxy_clone = active_proxy_config(&settings);
                let yield_for_downloads = started_as_seeder;
                log_event(
                    &event_tx,
                    info_hash,
                    format!("[tracker] announcing to {url_owned}"),
                );
                tracker_set.spawn(async move {
                    if yield_for_downloads && sem_clone.available_permits() <= 6 {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                    let _permit = sem_clone.acquire_owned().await;
                    let res = timeout(
                        TRACKER_ANNOUNCE_HARD_TIMEOUT,
                        announce_counted_with_proxy(
                            &url_owned,
                            &req_clone,
                            &wire_clone,
                            proxy_clone.as_ref(),
                        ),
                    )
                    .await
                    .unwrap_or(Err(bt_net::TrackerError::Timeout));
                    (url_owned, res)
                });
            }
        }
        if updated_initial_tracker_rows {
            let st_now = lock_state(&shared).status;
            emit_state_update(&shared, info_hash, st_now, &internal_tx);
        }

        let mut seen_peers: HashSet<SocketAddr> = HashSet::new();
        let mut peer_pool: VecDeque<SocketAddr> = VecDeque::new();
        let mut active_set: JoinSet<()> = JoinSet::new();
        let dial_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_DIALS_PER_TORRENT));
        let mut completed_announced = started_as_seeder;
        let (mut have_rx, mut peer_feed_rx, mut holepunch_dial_rx, global_conns) = {
            let st = lock_state(&shared);
            (
                st.have_tx.subscribe(),
                st.peer_feed_tx.subscribe(),
                st.holepunch_dial_tx.subscribe(),
                Arc::clone(&st.global_conns),
            )
        };
        let mut reannounce_tick = interval(SEEDING_REANNOUNCE_INTERVAL);
        reannounce_tick.tick().await; // consume immediate first tick
        let mut zero_peer_backoff_secs: u64 = 4;
        let mut zero_peer_deadline: Option<tokio::time::Instant> = None;
        let mut scrape_tick = interval(SCRAPE_INTERVAL);
        scrape_tick.tick().await; // consume immediate first tick
        let mut rechoke_tick = interval(RECHOKE_INTERVAL);
        rechoke_tick.tick().await; // consume immediate first tick
        let mut dht_tick = interval(DHT_FAST_QUERY_INTERVAL);
        let dht_enabled_initially =
            lock_dht(&dht).is_some() && is_dht_enabled_for_torrent(&shared, &settings);
        let has_initial_dht_nodes = dht_enabled_initially
            && lock_dht(&dht)
                .as_ref()
                .is_some_and(|c| c.node_count() > 0 || c.seed_node_count() > 0);
        // Keep `dht_warmed_queried` false until live DHT bootstrap reaches >= 16 nodes,
        // so we fire a follow-up query once bootstrap completes even after a t=0 seeded query.
        let mut dht_warmed_queried = !dht_enabled_initially
            || lock_dht(&dht)
                .as_ref()
                .is_some_and(|c| c.node_count() >= DHT_WARM_NODE_THRESHOLD);
        let mut dht_warm_tick = interval(Duration::from_millis(500));
        dht_warm_tick.tick().await; // consume immediate first tick
        if !dht_enabled_initially {
            dht_tick.tick().await; // consume immediate tick when DHT is inactive or private
        } else if has_initial_dht_nodes && !started_as_seeder {
            // Fire an immediate t=0 DHT get_peers query in parallel with bootstrap using persisted/live nodes.
            let dht_client = if lock_state(&shared).try_start_dht_lookup() {
                lock_dht(&dht).clone()
            } else {
                None
            };
            if let Some(client) = dht_client {
                let shared_dht = Arc::clone(&shared);
                let event_dht = event_tx.clone();
                tokio::spawn(async move {
                    log_event(
                        &event_dht,
                        info_hash,
                        "[dht] querying DHT for peers".to_owned(),
                    );
                    let res = client.get_peers_with_tokens(info_hash).await;
                    let mut fed = 0usize;
                    {
                        let st = lock_state(&shared_dht);
                        for p in res.peers {
                            let p = normalize_socket_addr(p);
                            if is_dialable_peer_addr(p)
                                && !st.is_self_endpoint(p)
                                && !st.peers.contains_key(&p)
                                && !st.is_on_bad_peer_cooldown(&p)
                            {
                                let _ = st.peer_feed_tx.send(p);
                                fed += 1;
                            }
                        }
                    }
                    if fed > 0 {
                        log_event(
                            &event_dht,
                            info_hash,
                            format!("[dht] dialing {fed} peer(s) from DHT get_peers"),
                        );
                    }
                });
            }
            dht_tick.tick().await; // next periodic query runs after 15s (or earlier when warm-up completes)
        }

        // 3. Stream peers from concurrent tracker announces into up to `max_peers` sessions.
        //    Actively dial leechers even when `is_complete` (Seeding), and never abort peers at 100%.
        loop {
            if *cancel_rx.borrow() {
                break;
            }
            let is_complete = lock_state(&shared).is_wanted_complete();
            if is_complete && !completed_announced {
                completed_announced = true;
                emit_state_update_for_gen(
                    &shared,
                    info_hash,
                    TorrentStatus::Seeding,
                    run_gen,
                    &internal_tx,
                );
                let uploaded = lock_state(&shared).uploaded_bytes;
                announce_event_to_trackers(
                    &tiers,
                    info_hash,
                    peer_id,
                    listen_port,
                    uploaded,
                    total_len,
                    0,
                    Some(AnnounceEvent::Completed),
                    &settings,
                    None,
                    None,
                    Some(traffic_worker.wire()),
                    &event_tx,
                )
                .await;
                if *cancel_rx.borrow() {
                    break;
                }
                let _ = event_tx.send(EngineEvent::StatusChanged {
                    info_hash,
                    status: TorrentStatus::Seeding,
                });
            }

            let mut global_cap_hit = false;
            while active_set.len() < max_peers {
                let Some(addr) = peer_pool.front().copied() else {
                    break;
                };
                let skip_peer = {
                    let st = lock_state(&shared);
                    !is_dialable_peer_addr(addr)
                        || st.is_self_endpoint(addr)
                        || st.is_on_bad_peer_cooldown(&addr)
                        || (is_complete && st.is_on_seeder_cooldown(&addr))
                };
                if lock_banned(&banned).contains(&addr.ip()) || skip_peer {
                    peer_pool.pop_front();
                    continue;
                }
                let max_global = lock_settings(&settings).max_global_connections;
                let Some(conn_guard) = GlobalConnGuard::try_acquire(&global_conns, max_global)
                else {
                    global_cap_hit = true;
                    break;
                };
                peer_pool.pop_front();
                let shared_peer = Arc::clone(&shared);
                let banned_peer = Arc::clone(&banned);
                let settings_peer = Arc::clone(&settings);
                let internal_peer = internal_tx.clone();
                let event_peer = event_tx.clone();
                let cancel_peer = cancel_rx.clone();
                let dial_sem_peer = Arc::clone(&dial_sem);
                active_set.spawn(async move {
                    let _conn_guard = conn_guard;
                    let _ = run_peer_session(
                        addr,
                        info_hash,
                        peer_id,
                        run_gen,
                        false,
                        cancel_peer,
                        dial_sem_peer,
                        shared_peer,
                        banned_peer,
                        settings_peer,
                        internal_peer,
                        event_peer,
                    )
                    .await;
                });
            }
            lock_state(&shared).has_waiting_peers = !peer_pool.is_empty();
            if !active_set.is_empty() || !peer_pool.is_empty() || !tracker_set.is_empty() {
                if !active_set.is_empty() {
                    zero_peer_backoff_secs = 4;
                }
                zero_peer_deadline = None;
            } else if !is_complete && zero_peer_deadline.is_none() {
                zero_peer_deadline =
                    Some(tokio::time::Instant::now() + Duration::from_secs(zero_peer_backoff_secs));
            }

            let dht_active =
                lock_dht(&dht).is_some() && is_dht_enabled_for_torrent(&shared, &settings);
            let has_inbound_peers = !lock_state(&shared).peers.is_empty();
            if !is_complete
                && !dht_active
                && !has_inbound_peers
                && tracker_set.is_empty()
                && active_set.is_empty()
                && peer_pool.is_empty()
            {
                break;
            }

            tokio::select! {
                _ = cancel_rx.changed() => {
                    break;
                }
                _ = rechoke_tick.tick() => {
                    let global_slots = lock_settings(&settings).upload_slots_per_torrent;
                    let mut st = lock_state(&shared);
                    let seeding = st.our_bitfield.is_complete();
                    let slots = effective_upload_slots(&st, global_slots);
                    st.choker.on_timer_tick(seeding, slots);
                }
                Some(tr_res) = tracker_set.join_next(), if !tracker_set.is_empty() => {
                    if let Ok((url, result)) = tr_res {
                        match result {
                            Ok(resp) => {
                                let seeds = resp.complete.unwrap_or(0);
                                {
                                    let mut st = lock_state(&shared);
                                    st.record_tracker_success(&url);
                                    let next_secs =
                                        st.record_tracker_schedule(&url, resp.interval, resp.min_interval);
                                    st.seeds = st.seeds.max(seeds as usize);
                                    if let Some(tr) = st.trackers.iter_mut().find(|t| t.url == url) {
                                        tr.announcing = false;
                                        tr.is_error = false;
                                        tr.seeds = seeds as usize;
                                        tr.peers = resp.peers.len();
                                        tr.update_in_secs = next_secs;
                                        tr.status = "working".to_owned();
                                    }
                                }
                                let st_now = lock_state(&shared).status;
                                emit_state_update(&shared, info_hash, st_now, &internal_tx);
                                log_event(
                                    &event_tx,
                                    info_hash,
                                    format!(
                                        "[tracker] {url} -> {} peer(s), {seeds} seed(s)",
                                        resp.peers.len()
                                    ),
                                );
                                let mut queued = 0usize;
                                {
                                    let st = lock_state(&shared);
                                    for p in resp.peers {
                                        let p = normalize_socket_addr(p);
                                        if is_dialable_peer_addr(p)
                                            && !st.is_self_endpoint(p)
                                            && !st.is_on_seeder_cooldown(&p)
                                            && seen_peers.insert(p)
                                        {
                                            peer_pool.push_back(p);
                                            queued += 1;
                                        }
                                    }
                                }
                                if is_complete && queued > 0 {
                                    log_event(
                                        &event_tx,
                                        info_hash,
                                        format!("[seed] queued {queued} new peer(s) from tracker"),
                                    );
                                }
                                if lock_settings(&settings).enable_scrape {
                                    let shared_sc = Arc::clone(&shared);
                                    let internal_sc = internal_tx.clone();
                                    let url_sc = url.clone();
                                    tokio::spawn(async move {
                                        scrape_and_update_tracker(
                                            &url_sc,
                                            info_hash,
                                            &shared_sc,
                                            &internal_sc,
                                        )
                                        .await;
                                    });
                                }
                            }
                            Err(err) => {
                                let err_str = err.to_string();
                                let (should_log, entered_backoff) = {
                                    let mut st = lock_state(&shared);
                                    let res = st.record_tracker_failure(&url, &err_str);
                                    if let Some(tr) = st.trackers.iter_mut().find(|t| t.url == url) {
                                        tr.announcing = false;
                                        tr.is_error = true;
                                        tr.update_in_secs = if res.1 {
                                            DEAD_TRACKER_PERSIST_SECS
                                        } else {
                                            TRANSIENT_TRACKER_RETRY_SECS
                                        };
                                        tr.status = err_str.clone();
                                    }
                                    res
                                };
                                let st_now = lock_state(&shared).status;
                                emit_state_update(&shared, info_hash, st_now, &internal_tx);
                                if should_log {
                                    let suffix = if entered_backoff {
                                        " (backing off 30m)"
                                    } else {
                                        ""
                                    };
                                    log_event(
                                        &event_tx,
                                        info_hash,
                                        format!("[tracker] {url} failed: {err_str}{suffix}"),
                                    );
                                }
                            }
                        }
                    }
                }
                Some(_) = active_set.join_next(), if !active_set.is_empty() => {}
                Ok(p) = peer_feed_rx.recv() => {
                    let p = normalize_socket_addr(p);
                    let skip = {
                        let st = lock_state(&shared);
                        !is_dialable_peer_addr(p)
                            || st.is_self_endpoint(p)
                            || st.peers.contains_key(&p)
                            || st.is_on_seeder_cooldown(&p)
                    };
                    if !skip && !peer_pool.contains(&p) {
                        peer_pool.push_back(p);
                    }
                }
                Ok(hp_addr) = holepunch_dial_rx.recv() => {
                    let hp_addr = normalize_socket_addr(hp_addr);
                    let can_dial = is_holepunch_enabled(&shared, &settings)
                        && !lock_banned(&banned).contains(&hp_addr.ip())
                        && {
                            let st = lock_state(&shared);
                            let already_connected = if is_complete {
                                st.peers.contains_key(&hp_addr)
                            } else {
                                st.outbound_peers.contains(&hp_addr)
                            };
                            is_dialable_peer_addr(hp_addr)
                                && !st.is_self_endpoint(hp_addr)
                                && !already_connected
                                && !st.is_on_bad_peer_cooldown(&hp_addr)
                                && !(is_complete && st.is_on_seeder_cooldown(&hp_addr))
                        };
                    if can_dial {
                        let max_global = lock_settings(&settings).max_global_connections;
                        if let Some(conn_guard) =
                            GlobalConnGuard::try_acquire(&global_conns, max_global)
                        {
                            let shared_peer = Arc::clone(&shared);
                            let banned_peer = Arc::clone(&banned);
                            let settings_peer = Arc::clone(&settings);
                            let internal_peer = internal_tx.clone();
                            let event_peer = event_tx.clone();
                            let cancel_peer = cancel_rx.clone();
                            let dial_sem_peer = Arc::clone(&dial_sem);
                            active_set.spawn(async move {
                                let _conn_guard = conn_guard;
                                let _ = run_peer_session(
                                    hp_addr,
                                    info_hash,
                                    peer_id,
                                    run_gen,
                                    true,
                                    cancel_peer,
                                    dial_sem_peer,
                                    shared_peer,
                                    banned_peer,
                                    settings_peer,
                                    internal_peer,
                                    event_peer,
                                )
                                .await;
                            });
                        }
                    }
                }
                Ok(_) = have_rx.recv(), if !completed_announced => {}
                _ = dht_tick.tick() => {
                    let torrent_dht_ok = is_dht_enabled_for_torrent(&shared, &settings);
                    let dht_client = if torrent_dht_ok {
                        lock_dht(&dht).clone()
                    } else {
                        None
                    };
                    if let Some(client) = dht_client {
                        if client.node_count() == 0 && client.seed_node_count() == 0 {
                            continue;
                        }
                        // Claim the per-torrent DHT lookup slot *before* spawning so repeated
                        // triggers (tick, warm-up, zero-peer retry) can never duplicate a lookup.
                        let (should_query, seeding_now, connected_count) = {
                            let mut st = lock_state(&shared);
                            let run = st.try_start_dht_lookup();
                            (run, st.is_wanted_complete(), st.peers.len())
                        };
                        if !should_query {
                            continue;
                        }
                        // Run DHT get_peers (+ throttled announce_peer) in the background so it NEVER blocks tracker streaming or peer dialing.
                        let shared_dht = Arc::clone(&shared);
                        let event_dht = event_tx.clone();
                        tokio::spawn(async move {
                            if seeding_now {
                                if connected_count < 4 {
                                    log_event(
                                        &event_dht,
                                        info_hash,
                                        "[seed] querying DHT for active leechers".to_owned(),
                                    );
                                }
                            } else {
                                log_event(
                                    &event_dht,
                                    info_hash,
                                    "[dht] querying DHT for peers".to_owned(),
                                );
                            }
                            let res = client.get_peers_with_tokens(info_hash).await;
                            let mut fed = 0usize;
                            let should_announce = {
                                let mut st = lock_state(&shared_dht);
                                for p in res.peers {
                                    let p = normalize_socket_addr(p);
                                    if is_dialable_peer_addr(p)
                                        && !st.is_self_endpoint(p)
                                        && !st.peers.contains_key(&p)
                                        && !st.is_on_seeder_cooldown(&p)
                                    {
                                        let _ = st.peer_feed_tx.send(p);
                                        fed += 1;
                                    }
                                }
                                let can_announce = listen_port != 0
                                    && !res.token_nodes.is_empty()
                                    && st.properties.enable_dht
                                    && !st.meta.info.private
                                    && st
                                        .last_dht_announce
                                        .is_none_or(|t| t.elapsed() >= DHT_ANNOUNCE_INTERVAL);
                                if can_announce {
                                    st.last_dht_announce = Some(Instant::now());
                                }
                                can_announce
                            };
                            if fed > 0 {
                                let msg = if seeding_now {
                                    format!("[seed] queued {fed} new peer(s) from DHT")
                                } else {
                                    format!("[dht] dialing {fed} peer(s) from DHT get_peers")
                                };
                                log_event(&event_dht, info_hash, msg);
                            }
                            if should_announce {
                                let announced = client
                                    .announce_peer(info_hash, listen_port, &res.token_nodes)
                                    .await;
                                if announced > 0 {
                                    log_event(
                                        &event_dht,
                                        info_hash,
                                        format!("DHT: announced to {announced} node(s)"),
                                    );
                                }
                            }
                        });
                    }
                }
                _ = scrape_tick.tick() => {
                    let (scrape_on, udp_on) = {
                        let s = lock_settings(&settings);
                        (
                            s.enable_scrape,
                            s.enable_udp_trackers && ProxyConfig::from_settings(&s).is_none(),
                        )
                    };
                    if scrape_on {
                        let live_tiers = lock_state(&shared).meta.tracker_tiers();
                        for tier in &live_tiers {
                            for url in tier {
                                if is_udp_tracker_url(url) && !udp_on {
                                    continue;
                                }
                                let shared_sc = Arc::clone(&shared);
                                let internal_sc = internal_tx.clone();
                                let url_sc = url.clone();
                                tokio::spawn(async move {
                                    scrape_and_update_tracker(
                                        &url_sc,
                                        info_hash,
                                        &shared_sc,
                                        &internal_sc,
                                    )
                                    .await;
                                });
                            }
                        }
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(200)), if global_cap_hit => {}
                _ = dht_warm_tick.tick(), if !is_complete && !dht_warmed_queried => {
                    let torrent_dht_ok = is_dht_enabled_for_torrent(&shared, &settings);
                    let ready_client = if torrent_dht_ok {
                        lock_dht(&dht)
                            .clone()
                            .filter(|c| c.node_count() >= DHT_WARM_NODE_THRESHOLD)
                    } else {
                        None
                    };
                    if let Some(client) = ready_client {
                        // Warm-up is a one-shot trigger; it still honours the shared per-torrent
                        // lookup cooldown so it can never duplicate a recent lookup.
                        dht_warmed_queried = true;
                        if !lock_state(&shared).try_start_dht_lookup() {
                            continue;
                        }
                        let shared_dht = Arc::clone(&shared);
                        let event_dht = event_tx.clone();
                        tokio::spawn(async move {
                            log_event(
                                &event_dht,
                                info_hash,
                                "[dht] querying DHT for peers".to_owned(),
                            );
                            let res = client.get_peers_with_tokens(info_hash).await;
                            let mut fed = 0usize;
                            {
                                let st = lock_state(&shared_dht);
                                for p in res.peers {
                                    let p = normalize_socket_addr(p);
                                    if is_dialable_peer_addr(p)
                                        && !st.is_self_endpoint(p)
                                        && !st.peers.contains_key(&p)
                                        && !st.is_on_bad_peer_cooldown(&p)
                                    {
                                        let _ = st.peer_feed_tx.send(p);
                                        fed += 1;
                                    }
                                }
                            }
                            if fed > 0 {
                                log_event(
                                    &event_dht,
                                    info_hash,
                                    format!("[dht] dialing {fed} peer(s) from DHT get_peers"),
                                );
                            }
                        });
                    }
                }
                _ = async {
                    if let Some(dl) = zero_peer_deadline {
                        tokio::time::sleep_until(dl).await;
                    }
                }, if !is_complete && zero_peer_deadline.is_some() => {
                    zero_peer_deadline = None;
                    zero_peer_backoff_secs = (zero_peer_backoff_secs * 2).min(30);
                    let (downloaded, uploaded, tiers_bg, feed_tx_bg) = {
                        let st = lock_state(&shared);
                        (
                            st.downloaded_bytes,
                            st.uploaded_bytes,
                            st.meta.tracker_tiers(),
                            st.peer_feed_tx.clone(),
                        )
                    };
                    if !tiers_bg.is_empty() {
                        let left = total_len.saturating_sub(downloaded);
                        let shared_bg = Arc::clone(&shared);
                        let settings_bg = Arc::clone(&settings);
                        let event_bg = event_tx.clone();
                        tokio::spawn(async move {
                            let _ = announce_event_to_trackers(
                                &tiers_bg,
                                info_hash,
                                peer_id,
                                listen_port,
                                uploaded,
                                downloaded,
                                left,
                                None,
                                &settings_bg,
                                Some(&feed_tx_bg),
                                Some(&shared_bg),
                                None,
                                &event_bg,
                            )
                            .await;
                        });
                    }
                    if is_dht_enabled_for_torrent(&shared, &settings) {
                        let dht_client = if lock_dht(&dht).is_some()
                            && lock_state(&shared).try_start_dht_lookup()
                        {
                            lock_dht(&dht).clone()
                        } else {
                            None
                        };
                        if let Some(client) = dht_client {
                            let shared_dht = Arc::clone(&shared);
                            let event_dht = event_tx.clone();
                            tokio::spawn(async move {
                                log_event(
                                    &event_dht,
                                    info_hash,
                                    "[dht] querying DHT for peers".to_owned(),
                                );
                                let res = client.get_peers_with_tokens(info_hash).await;
                                let mut fed = 0usize;
                                {
                                    let st = lock_state(&shared_dht);
                                    for p in res.peers {
                                        let p = normalize_socket_addr(p);
                                        if is_dialable_peer_addr(p)
                                            && !st.is_self_endpoint(p)
                                            && !st.peers.contains_key(&p)
                                            && !st.is_on_bad_peer_cooldown(&p)
                                        {
                                            let _ = st.peer_feed_tx.send(p);
                                            fed += 1;
                                        }
                                    }
                                }
                                if fed > 0 {
                                    log_event(
                                        &event_dht,
                                        info_hash,
                                        format!("[dht] dialing {fed} peer(s) from DHT get_peers"),
                                    );
                                }
                            });
                        }
                    }
                }
                _ = reannounce_tick.tick(), if completed_announced => {
                    // Cheap due-check: `announce_event_to_trackers` only contacts trackers whose
                    // per-tracker `next_announce_at` has elapsed (>= 5 min after a success).
                    let (uploaded, tiers_bg, feed_tx_bg) = {
                        let st = lock_state(&shared);
                        (
                            st.uploaded_bytes,
                            st.meta.tracker_tiers(),
                            st.peer_feed_tx.clone(),
                        )
                    };
                    let shared_bg = Arc::clone(&shared);
                    let settings_bg = Arc::clone(&settings);
                    let event_bg = event_tx.clone();
                    tokio::spawn(async move {
                        let _ = announce_event_to_trackers(
                            &tiers_bg,
                            info_hash,
                            peer_id,
                            listen_port,
                            uploaded,
                            total_len,
                            0,
                            None,
                            &settings_bg,
                            Some(&feed_tx_bg),
                            Some(&shared_bg),
                            None,
                            &event_bg,
                        )
                        .await;
                    });
                }
            }
        }
    })
}

#[allow(clippy::too_many_arguments)]
fn spawn_single_tracker_announce(
    entry: &mut ManagedTorrent,
    info_hash: InfoHash,
    url: &str,
    peer_id: PeerId,
    listen_port: u16,
    settings: &SharedSettings,
    internal_tx: &mpsc::Sender<InternalUpdate>,
    event_tx: &broadcast::Sender<EngineEvent>,
) -> Option<JoinHandle<()>> {
    let (udp_ok, do_scrape, proxy_cfg) = {
        let s = lock_settings(settings);
        let p = ProxyConfig::from_settings(&s);
        (s.enable_udp_trackers && p.is_none(), s.enable_scrape, p)
    };
    if is_udp_tracker_url(url) && !udp_ok {
        if let Some(tr) = entry.snapshot.trackers.iter_mut().find(|t| t.url == url) {
            tr.announcing = false;
            tr.is_error = false;
            tr.update_in_secs = 0;
            tr.status = "disabled".to_owned();
        }
        if let Some(ref shared) = entry.shared {
            let mut st = lock_state(shared);
            if let Some(tr) = st.trackers.iter_mut().find(|t| t.url == url) {
                tr.announcing = false;
                tr.is_error = false;
                tr.update_in_secs = 0;
                tr.status = "disabled".to_owned();
            }
        }
        return None;
    }

    let shared = entry.shared.as_ref()?.clone();
    let (downloaded, uploaded, left, tracker_sem, wire_tr) = {
        let mut st = lock_state(&shared);
        if let Some(tr) = st.trackers.iter_mut().find(|t| t.url == url) {
            tr.announcing = true;
            tr.is_error = false;
            tr.status = "updating...".to_owned();
        }
        let total = st.meta.total_length();
        let left = if st.our_bitfield.is_complete() {
            0
        } else {
            total.saturating_sub(st.downloaded_bytes)
        };
        (
            st.downloaded_bytes,
            st.uploaded_bytes,
            left,
            Arc::clone(&st.tracker_sem),
            st.traffic.wire(),
        )
    };
    let req = AnnounceRequest {
        info_hash,
        peer_id,
        port: if listen_port == 0 { 6881 } else { listen_port },
        uploaded,
        downloaded,
        left,
        compact: true,
        event: None,
    };
    let internal_tr = internal_tx.clone();
    let event_tr = event_tx.clone();
    let url_task = url.to_owned();
    Some(tokio::spawn(async move {
        log_event(
            &event_tr,
            info_hash,
            format!("[tracker] announcing to {url_task}"),
        );
        let _permit = tracker_sem.acquire_owned().await;
        let ann_res = timeout(
            TRACKER_ANNOUNCE_HARD_TIMEOUT,
            announce_counted_with_proxy(&url_task, &req, &wire_tr, proxy_cfg.as_ref()),
        )
        .await
        .unwrap_or(Err(bt_net::TrackerError::Timeout));
        match ann_res {
            Ok(resp) => {
                let seeds = resp.complete.unwrap_or(0) as usize;
                let peers = resp.peers.len();
                let (fed, seeding_now) = {
                    let mut st = lock_state(&shared);
                    let next_secs =
                        st.record_tracker_schedule(&url_task, resp.interval, resp.min_interval);
                    st.seeds = st.seeds.max(seeds);
                    if let Some(tr) = st.trackers.iter_mut().find(|t| t.url == url_task) {
                        tr.announcing = false;
                        tr.is_error = false;
                        tr.seeds = seeds;
                        tr.peers = peers;
                        tr.update_in_secs = next_secs;
                        tr.status = "working".to_owned();
                    }
                    let mut fed = 0usize;
                    for &peer_addr in &resp.peers {
                        let peer_addr = normalize_socket_addr(peer_addr);
                        if is_dialable_peer_addr(peer_addr)
                            && !st.is_self_endpoint(peer_addr)
                            && !st.peers.contains_key(&peer_addr)
                            && !st.is_on_seeder_cooldown(&peer_addr)
                        {
                            let _ = st.peer_feed_tx.send(peer_addr);
                            fed += 1;
                        }
                    }
                    (fed, st.our_bitfield.is_complete())
                };
                let st_now = lock_state(&shared).status;
                emit_state_update(&shared, info_hash, st_now, &internal_tr);
                log_event(
                    &event_tr,
                    info_hash,
                    format!("[tracker] {url_task} -> {peers} peer(s), {seeds} seed(s)"),
                );
                if seeding_now && fed > 0 {
                    log_event(
                        &event_tr,
                        info_hash,
                        format!("[seed] queued {fed} new peer(s) from tracker"),
                    );
                }
                if do_scrape {
                    scrape_and_update_tracker(&url_task, info_hash, &shared, &internal_tr).await;
                }
            }
            Err(err) => {
                {
                    let mut st = lock_state(&shared);
                    if let Some(tr) = st.trackers.iter_mut().find(|t| t.url == url_task) {
                        tr.announcing = false;
                        tr.is_error = true;
                        tr.update_in_secs = 300;
                        tr.status = err.to_string();
                    }
                }
                let st_now = lock_state(&shared).status;
                emit_state_update(&shared, info_hash, st_now, &internal_tr);
                log_event(
                    &event_tr,
                    info_hash,
                    format!("[tracker] {url_task} failed: {err}"),
                );
            }
        }
    }))
}

async fn scrape_and_update_tracker(
    url: &str,
    info_hash: InfoHash,
    shared: &Arc<Mutex<SharedDownloadState>>,
    internal_tx: &mpsc::Sender<InternalUpdate>,
) {
    let (traffic, proxy) = {
        let st = lock_state(shared);
        let traffic = Arc::clone(&st.traffic);
        let proxy = lock_proxy(&st.proxy).clone();
        (traffic, proxy)
    };
    if proxy.is_some() && is_udp_tracker_url(url) {
        return;
    }
    let Ok(resp) =
        scrape_counted_with_proxy(url, info_hash, traffic.wire_ref(), proxy.as_ref()).await
    else {
        // Never fail a torrent or mark a tracker errored if scrape is unsupported.
        return;
    };
    let status = {
        let mut st = lock_state(shared);
        st.seeds = st.seeds.max(resp.complete as usize);
        if let Some(tr) = st.trackers.iter_mut().find(|t| t.url == url) {
            tr.seeds = resp.complete as usize;
            tr.peers = resp.incomplete as usize;
            tr.downloaded = resp.downloaded as usize;
        }
        st.status
    };
    emit_state_update(shared, info_hash, status, internal_tx);
}

#[allow(clippy::too_many_arguments)]
async fn announce_event_to_trackers(
    tiers: &[Vec<String>],
    info_hash: InfoHash,
    peer_id: PeerId,
    port: u16,
    uploaded: u64,
    downloaded: u64,
    left: u64,
    event: Option<AnnounceEvent>,
    settings: &SharedSettings,
    peer_feed_tx: Option<&broadcast::Sender<SocketAddr>>,
    tracker_state: Option<&Arc<Mutex<SharedDownloadState>>>,
    wire_counters: Option<Arc<WireCounters>>,
    event_tx: &broadcast::Sender<EngineEvent>,
) -> Vec<SocketAddr> {
    let proxy_cfg = active_proxy_config(settings);
    let udp_ok = udp_trackers_enabled(settings);
    let req = AnnounceRequest {
        info_hash,
        peer_id,
        port: if port == 0 { 6881 } else { port },
        uploaded,
        downloaded,
        left,
        compact: true,
        event,
    };
    let ev_label = event.map_or("periodic", |e| e.as_str());
    let tracker_sem = tracker_state.map(|s| Arc::clone(&lock_state(s).tracker_sem));
    let wire_counters =
        wire_counters.or_else(|| tracker_state.map(|s| lock_state(s).traffic.wire()));
    let mut join_set = JoinSet::new();
    let mut seen_urls: HashSet<String> = HashSet::new();
    for tier in tiers {
        for raw_url in tier {
            let url_owned = normalize_tracker_url(raw_url);
            if url_owned.is_empty() || !seen_urls.insert(url_owned.clone()) {
                continue;
            }
            if is_udp_tracker_url(&url_owned) && !udp_ok {
                continue;
            }
            if let Some(s) = tracker_state {
                let st = lock_state(s);
                match event {
                    // Periodic: skip failure-backed-off trackers and any tracker whose
                    // `next_announce_at` has not elapsed yet.
                    None => {
                        if st.is_tracker_backed_off(&url_owned)
                            || !st.tracker_periodic_due(&url_owned)
                        {
                            continue;
                        }
                    }
                    // Start / completion events may bypass `next_announce_at` but still
                    // respect `min_interval.max(60s)`. `Stopped` is always delivered.
                    Some(AnnounceEvent::Stopped) => {}
                    Some(_) => {
                        if !st.tracker_event_allowed(&url_owned) {
                            continue;
                        }
                    }
                }
            }
            let req_clone = req.clone();
            let sem_clone = tracker_sem.clone();
            let wire_clone = wire_counters.clone();
            let proxy_clone = proxy_cfg.clone();
            join_set.spawn(async move {
                let _permit = match sem_clone {
                    Some(sem) => sem.acquire_owned().await.ok(),
                    None => None,
                };
                let res = match wire_clone {
                    Some(wire) => timeout(
                        TRACKER_ANNOUNCE_HARD_TIMEOUT,
                        announce_counted_with_proxy(
                            &url_owned,
                            &req_clone,
                            &wire,
                            proxy_clone.as_ref(),
                        ),
                    )
                    .await
                    .unwrap_or(Err(bt_net::TrackerError::Timeout)),
                    None => timeout(
                        TRACKER_ANNOUNCE_HARD_TIMEOUT,
                        announce_with_proxy(&url_owned, &req_clone, proxy_clone.as_ref()),
                    )
                    .await
                    .unwrap_or(Err(bt_net::TrackerError::Timeout)),
                };
                (url_owned, res)
            });
        }
    }

    let mut seen: HashSet<SocketAddr> = HashSet::new();
    let mut aggregated: Vec<SocketAddr> = Vec::new();
    while let Some(joined) = join_set.join_next().await {
        let Ok((url, result)) = joined else {
            continue;
        };
        match result {
            Ok(resp) => {
                if let Some(s) = tracker_state {
                    let mut st = lock_state(s);
                    st.record_tracker_success(&url);
                    let next_secs =
                        st.record_tracker_schedule(&url, resp.interval, resp.min_interval);
                    if let Some(tr) = st.trackers.iter_mut().find(|t| t.url == url) {
                        tr.update_in_secs = next_secs;
                    }
                }
                log_event(
                    event_tx,
                    info_hash,
                    format!(
                        "[tracker] {url} ({ev_label}) -> {} peer(s), {} seed(s)",
                        resp.peers.len(),
                        resp.complete.unwrap_or(0)
                    ),
                );
                for peer in resp.peers {
                    let peer = normalize_socket_addr(peer);
                    if is_dialable_peer_addr(peer) && seen.insert(peer) {
                        aggregated.push(peer);
                        if let Some(tx) = peer_feed_tx {
                            let _ = tx.send(peer);
                        }
                    }
                }
            }
            Err(err) => {
                let err_str = err.to_string();
                let (should_log, entered_backoff) = match tracker_state {
                    Some(s) => lock_state(s).record_tracker_failure(&url, &err_str),
                    None => (true, false),
                };
                if should_log {
                    let suffix = if entered_backoff {
                        " (backing off 30m)"
                    } else {
                        ""
                    };
                    log_event(
                        event_tx,
                        info_hash,
                        format!("[tracker] {url} ({ev_label}) failed: {err_str}{suffix}"),
                    );
                }
            }
        }
    }
    aggregated
}

fn is_dial_timeout_err(err: &PeerConnError) -> bool {
    matches!(err, PeerConnError::Timeout)
        || matches!(err, PeerConnError::Io(e) if e.kind() == std::io::ErrorKind::TimedOut)
}

struct DialOutcome {
    result: Result<PeerConnection, PeerConnError>,
    utp_timed_out: bool,
    fell_back_plaintext: bool,
}

async fn dial_tcp_with_encryption(
    addr: SocketAddr,
    info_hash: InfoHash,
    peer_id: PeerId,
    encryption_mode: EncryptionMode,
    proxy: Option<&ProxyConfig>,
) -> (Result<PeerConnection, PeerConnError>, bool) {
    match encryption_mode {
        EncryptionMode::Disabled => (
            PeerConnection::connect_with_proxy(addr, info_hash, peer_id, proxy).await,
            false,
        ),
        EncryptionMode::Forced => (
            PeerConnection::connect_encrypted_with_proxy(
                addr,
                info_hash,
                peer_id,
                EncryptionMode::Forced,
                proxy,
            )
            .await,
            false,
        ),
        EncryptionMode::Enabled => {
            match PeerConnection::connect_encrypted_with_proxy(
                addr,
                info_hash,
                peer_id,
                EncryptionMode::Enabled,
                proxy,
            )
            .await
            {
                Ok(conn) => (Ok(conn), false),
                Err(PeerConnError::Mse(_)) => (
                    PeerConnection::connect_with_proxy(addr, info_hash, peer_id, proxy).await,
                    true,
                ),
                Err(err) => (Err(err), false),
            }
        }
    }
}

async fn dial_utp_with_encryption(
    mux: &UtpMux,
    addr: SocketAddr,
    info_hash: InfoHash,
    peer_id: PeerId,
    encryption_mode: EncryptionMode,
) -> (Result<PeerConnection, PeerConnError>, bool) {
    match encryption_mode {
        EncryptionMode::Disabled => (
            PeerConnection::connect_utp(mux, addr, info_hash, peer_id, UTP_CONNECT_TIMEOUT).await,
            false,
        ),
        EncryptionMode::Forced => (
            PeerConnection::connect_utp_encrypted(
                mux,
                addr,
                info_hash,
                peer_id,
                UTP_CONNECT_TIMEOUT,
                EncryptionMode::Forced,
            )
            .await,
            false,
        ),
        EncryptionMode::Enabled => {
            match PeerConnection::connect_utp_encrypted(
                mux,
                addr,
                info_hash,
                peer_id,
                UTP_CONNECT_TIMEOUT,
                EncryptionMode::Enabled,
            )
            .await
            {
                Ok(conn) => (Ok(conn), false),
                Err(PeerConnError::Mse(_)) => (
                    PeerConnection::connect_utp(mux, addr, info_hash, peer_id, UTP_CONNECT_TIMEOUT)
                        .await,
                    true,
                ),
                Err(err) => (Err(err), false),
            }
        }
    }
}

async fn dial_peer_with_mode(
    addr: SocketAddr,
    info_hash: InfoHash,
    peer_id: PeerId,
    transport_mode: TransportMode,
    encryption_mode: EncryptionMode,
    utp_mux: Option<&UtpMux>,
    proxy: Option<&ProxyConfig>,
) -> DialOutcome {
    // Strictly force TCP through the proxy whenever a proxy is active (never leak direct UDP/uTP).
    if proxy.is_some() {
        let (result, fell_back_plaintext) =
            dial_tcp_with_encryption(addr, info_hash, peer_id, encryption_mode, proxy).await;
        return DialOutcome {
            result,
            utp_timed_out: false,
            fell_back_plaintext,
        };
    }
    match transport_mode {
        TransportMode::PreferUtp => {
            let mut utp_timed_out = false;
            if let Some(mux) = utp_mux {
                let (res, fell_back) =
                    dial_utp_with_encryption(mux, addr, info_hash, peer_id, encryption_mode).await;
                match res {
                    Ok(conn) => {
                        return DialOutcome {
                            result: Ok(conn),
                            utp_timed_out: false,
                            fell_back_plaintext: fell_back,
                        };
                    }
                    Err(err) => {
                        utp_timed_out = is_dial_timeout_err(&err);
                    }
                }
            }
            let (result, fell_back_plaintext) =
                dial_tcp_with_encryption(addr, info_hash, peer_id, encryption_mode, None).await;
            DialOutcome {
                result,
                utp_timed_out,
                fell_back_plaintext,
            }
        }
        TransportMode::PreferTcp => {
            let (tcp_res, tcp_fell_back) =
                dial_tcp_with_encryption(addr, info_hash, peer_id, encryption_mode, None).await;
            match tcp_res {
                Ok(conn) => DialOutcome {
                    result: Ok(conn),
                    utp_timed_out: false,
                    fell_back_plaintext: tcp_fell_back,
                },
                Err(tcp_err) => {
                    if let Some(mux) = utp_mux {
                        let (res, utp_fell_back) = dial_utp_with_encryption(
                            mux,
                            addr,
                            info_hash,
                            peer_id,
                            encryption_mode,
                        )
                        .await;
                        let timed_out = res.as_ref().err().is_some_and(is_dial_timeout_err);
                        DialOutcome {
                            result: res,
                            utp_timed_out: timed_out,
                            fell_back_plaintext: utp_fell_back,
                        }
                    } else {
                        DialOutcome {
                            result: Err(tcp_err),
                            utp_timed_out: false,
                            fell_back_plaintext: tcp_fell_back,
                        }
                    }
                }
            }
        }
        TransportMode::TcpOnly => {
            let (result, fell_back_plaintext) =
                dial_tcp_with_encryption(addr, info_hash, peer_id, encryption_mode, None).await;
            DialOutcome {
                result,
                utp_timed_out: false,
                fell_back_plaintext,
            }
        }
        TransportMode::UtpOnly => {
            let Some(mux) = utp_mux else {
                return DialOutcome {
                    result: Err(PeerConnError::Io(std::io::Error::new(
                        std::io::ErrorKind::NotConnected,
                        "uTP multiplexer is unavailable",
                    ))),
                    utp_timed_out: false,
                    fell_back_plaintext: false,
                };
            };
            let (result, fell_back_plaintext) =
                dial_utp_with_encryption(mux, addr, info_hash, peer_id, encryption_mode).await;
            let utp_timed_out = result.as_ref().err().is_some_and(is_dial_timeout_err);
            DialOutcome {
                result,
                utp_timed_out,
                fell_back_plaintext,
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_peer_session(
    addr: SocketAddr,
    info_hash: InfoHash,
    peer_id: PeerId,
    run_gen: u64,
    force_utp: bool,
    mut cancel_rx: watch::Receiver<bool>,
    dial_sem: Arc<Semaphore>,
    shared: Arc<Mutex<SharedDownloadState>>,
    banned: BannedIps,
    settings: SharedSettings,
    internal_tx: mpsc::Sender<InternalUpdate>,
    event_tx: broadcast::Sender<EngineEvent>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let addr = normalize_socket_addr(addr);
    if *cancel_rx.borrow()
        || !is_dialable_peer_addr(addr)
        || lock_banned(&banned).contains(&addr.ip())
        || lock_state(&shared).is_self_endpoint(addr)
    {
        return Ok(());
    }
    let (effective_mode, encryption_mode, proxy) = {
        let s = lock_settings(&settings);
        (
            effective_transport_mode(&s),
            s.encryption_mode,
            ProxyConfig::from_settings(&s),
        )
    };
    let transport_mode = if force_utp {
        if !transport_allowed(effective_mode, true) {
            return Ok(());
        }
        TransportMode::UtpOnly
    } else {
        effective_mode
    };
    let (utp_mux, mut transport_mode_rx) = {
        let st = lock_state(&shared);
        (
            if proxy.is_some() {
                None
            } else {
                st.utp_mux.clone()
            },
            st.transport_mode_tx.subscribe(),
        )
    };
    let (mut conn, fell_back_plaintext) = {
        let _dial_permit = tokio::select! {
            _ = cancel_rx.changed() => return Ok(()),
            _ = wait_for_strict_dial_conflict(&mut transport_mode_rx, transport_mode) => return Ok(()),
            res = dial_sem.acquire_owned() => match res {
                Ok(p) => p,
                Err(_) => return Ok(()),
            },
        };
        let outcome = tokio::select! {
            _ = cancel_rx.changed() => return Ok(()),
            _ = wait_for_strict_dial_conflict(&mut transport_mode_rx, transport_mode) => return Ok(()),
            res = dial_peer_with_mode(
                addr,
                info_hash,
                peer_id,
                transport_mode,
                encryption_mode,
                utp_mux.as_ref(),
                proxy.as_ref(),
            ) => res,
        };
        match outcome.result {
            Ok(c) => (c, outcome.fell_back_plaintext),
            Err(err) => {
                if encryption_mode == EncryptionMode::Forced
                    && matches!(
                        err,
                        PeerConnError::Mse(_) | PeerConnError::EncryptionRequired
                    )
                {
                    log_event(
                        &event_tx,
                        info_hash,
                        format!("[mse] encrypted handshake failed for {addr}: {err}"),
                    );
                }
                if outcome.utp_timed_out && !force_utp {
                    maybe_send_holepunch_rendezvous(
                        addr, None, info_hash, &shared, &settings, &event_tx,
                    );
                }
                return Err(err.into());
            }
        }
    };
    conn.attach_wire_counters(lock_state(&shared).traffic.wire());
    if *cancel_rx.borrow() {
        return Ok(());
    }
    if conn.remote_peer_id() == &peer_id {
        let mut st = lock_state(&shared);
        st.record_observed_external_ip(addr.ip());
        st.mark_seeder_cooldown(addr);
        return Ok(());
    }
    let is_utp = conn.transport_kind() == "uTP";
    if is_transport_violated(&mut transport_mode_rx, &settings, is_utp) {
        return Ok(());
    }
    let transport = conn.transport_kind().to_owned();
    let client_name = decode_peer_id(conn.remote_peer_id());
    let geoip = Arc::clone(&lock_state(&shared).geoip);
    let country = geoip.lookup_country_code(addr.ip());
    if fell_back_plaintext {
        log_event(
            &event_tx,
            info_hash,
            format!("[mse] fell back to plaintext for {addr} ({transport})"),
        );
    }
    let mse_suffix = if conn.is_encrypted() {
        " [mse: RC4]"
    } else if conn.used_mse() {
        " [mse: plaintext]"
    } else {
        ""
    };
    let proxy_suffix = if proxy.is_some() { " [proxy]" } else { "" };
    let connect_log = if transport == "uTP" {
        format!("[utp] connected to {addr} ({country} / {client_name}){mse_suffix}")
    } else {
        format!("[peer] connected to {addr} ({country} / {client_name}){mse_suffix}{proxy_suffix}")
    };
    log_event(&event_tx, info_hash, connect_log);
    let (
        num_pieces,
        our_bf_bytes,
        has_any,
        mut have_rx,
        mut priority_rx,
        cur_status,
        mut choke_rx,
        session_id,
        mut holepunch_rx,
    ) = {
        let mut st = lock_state(&shared);
        if st.run_generation != run_gen
            || st.is_stopped_or_paused()
            || is_transport_violated(&mut transport_mode_rx, &settings, is_utp)
        {
            return Ok(());
        }
        st.peers.insert(
            addr,
            PeerSnapshot {
                addr: addr.to_string(),
                country,
                client: client_name,
                transport: transport.clone(),
                progress: 0.0,
                download_rate_bps: 0,
                upload_rate_bps: 0,
            },
        );
        let choke_rx = st.choker.register_peer(addr);
        let (session_id, holepunch_rx) = st.register_peer_session(addr);
        st.outbound_peers.insert(addr);
        (
            st.meta.num_pieces(),
            st.our_bitfield.as_bytes().to_vec(),
            st.our_bitfield.count_ones() > 0,
            st.have_tx.subscribe(),
            st.priority_tx.subscribe(),
            st.status,
            choke_rx,
            session_id,
            holepunch_rx,
        )
    };
    emit_state_update_for_gen(&shared, info_hash, cur_status, run_gen, &internal_tx);

    // BEP 3: Bitfield MUST be sent immediately after handshake before any other message.
    if has_any {
        conn.send(&PeerMessage::Bitfield(our_bf_bytes)).await?;
    }

    // Send BEP 10 extended handshake so remote peers also share their `v` client string, `ut_metadata`, `ut_pex`, & `ut_holepunch`.
    if conn.remote_supports_extensions() {
        let pex_on = is_pex_enabled(&shared, &settings);
        let hp_on = is_holepunch_enabled(&shared, &settings);
        let meta_size = local_metadata_size(&shared);
        let _ = conn
            .send(&PeerMessage::Extended {
                id: EXTENDED_HANDSHAKE_ID,
                payload: ExtendedHandshake::local_with_extensions(meta_size, pex_on, hp_on)
                    .encode(),
            })
            .await;
    }

    let mut peer_state = PeerState::new(num_pieces);
    let mut interested_sent = false;
    let mut interested_since: Option<Instant> = None;
    let mut logged_seeding_leecher = false;
    let mut failed_pieces_on_peer: HashSet<usize> = HashSet::new();
    let mut last_sent = Instant::now();
    let mut remote_ut_pex_id: Option<u8> = None;
    let mut remote_ut_metadata_id: Option<u8> = None;
    let mut remote_ut_holepunch_id: Option<u8> = None;
    let mut last_pex_sent = Instant::now();
    let mut known_pex_peers: HashSet<SocketAddr> = HashSet::new();
    let mut peer_up_speed = SpeedWindow::new(SPEED_WINDOW_MS);

    loop {
        if *cancel_rx.borrow() || should_drop_peer(addr, &shared, &banned) {
            break;
        }
        if is_transport_violated(&mut transport_mode_rx, &settings, is_utp) {
            log_event(
                &event_tx,
                info_hash,
                format!("[peer] disconnecting {addr} ({transport}) due to transport mode change"),
            );
            break;
        }

        // Broadcast newly completed pieces to this peer
        loop {
            match have_rx.try_recv() {
                Ok(done_piece) => {
                    if conn.send(&PeerMessage::Have(done_piece)).await.is_err() {
                        break;
                    }
                    last_sent = Instant::now();
                }
                Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
                Err(_) => break,
            }
        }

        // Periodically send BEP 11 ut_pex updates (at most once every 60s) during both Downloading and Seeding.
        if maybe_send_pex_update(
            &mut conn,
            addr,
            remote_ut_pex_id,
            &mut last_pex_sent,
            &mut known_pex_peers,
            &shared,
            &settings,
        )
        .await?
        {
            last_sent = Instant::now();
        }

        let we_are_complete = lock_state(&shared).is_wanted_complete();
        if we_are_complete {
            // Transition this outgoing connection cleanly into persistent seeding mode!
            if interested_sent {
                let _ = conn.send(&PeerMessage::NotInterested).await;
                last_sent = Instant::now();
                peer_state.am_interested = false;
                interested_sent = false;
            }
            let msg = tokio::select! {
                _ = cancel_rx.changed() => {
                    break;
                }
                _ = wait_for_transport_violation(&mut transport_mode_rx, &settings, is_utp) => {
                    log_event(
                        &event_tx,
                        info_hash,
                        format!("[peer] disconnecting {addr} ({transport}) due to transport mode change"),
                    );
                    break;
                }
                Ok(()) = priority_rx.changed() => {
                    continue;
                }
                have_res = have_rx.recv() => {
                    if let Ok(done_piece) = have_res {
                        conn.send(&PeerMessage::Have(done_piece)).await?;
                        last_sent = Instant::now();
                    }
                    continue;
                }
                Some(hp_msg) = holepunch_rx.recv() => {
                    if is_holepunch_enabled(&shared, &settings)
                        && send_holepunch_msg(&mut conn, remote_ut_holepunch_id, &hp_msg).await?
                    {
                        last_sent = Instant::now();
                    }
                    continue;
                }
                recv_res = timeout(Duration::from_secs(10), conn.recv()) => {
                    match recv_res {
                        Ok(Ok(m)) => m,
                        Ok(Err(_)) => break,
                        Err(_) => {
                            if maybe_send_pex_update(
                                &mut conn,
                                addr,
                                remote_ut_pex_id,
                                &mut last_pex_sent,
                                &mut known_pex_peers,
                                &shared,
                                &settings,
                            )
                            .await?
                            {
                                last_sent = Instant::now();
                            } else if last_sent.elapsed() >= KEEPALIVE_INTERVAL {
                                conn.send(&PeerMessage::KeepAlive).await?;
                                last_sent = Instant::now();
                            }
                            continue;
                        }
                    }
                }
            };
            match msg {
                PeerMessage::Interested => {
                    peer_state.peer_interested = true;
                    if !logged_seeding_leecher {
                        logged_seeding_leecher = true;
                        let pct = if num_pieces == 0 {
                            0.0
                        } else {
                            (peer_state.bitfield.count_ones() as f32 / num_pieces as f32) * 100.0
                        };
                        log_event(
                            &event_tx,
                            info_hash,
                            format!("[seed] connected leecher {addr} ({pct:.0}%, interested)"),
                        );
                    }
                    let global_slots = lock_settings(&settings).upload_slots_per_torrent;
                    {
                        let mut st = lock_state(&shared);
                        let seeding = st.our_bitfield.is_complete();
                        let slots = effective_upload_slots(&st, global_slots);
                        st.choker.set_interested(addr, true, seeding, slots);
                    }
                    if sync_choke_state(&mut conn, &mut peer_state, &mut choke_rx).await? {
                        last_sent = Instant::now();
                    }
                }
                PeerMessage::NotInterested => {
                    peer_state.peer_interested = false;
                    let global_slots = lock_settings(&settings).upload_slots_per_torrent;
                    {
                        let mut st = lock_state(&shared);
                        let seeding = st.our_bitfield.is_complete();
                        let slots = effective_upload_slots(&st, global_slots);
                        st.choker.set_interested(addr, false, seeding, slots);
                    }
                    if sync_choke_state(&mut conn, &mut peer_state, &mut choke_rx).await? {
                        last_sent = Instant::now();
                    }
                }
                PeerMessage::Request {
                    index,
                    begin,
                    length,
                } => {
                    if !peer_state.am_choking
                        && length > 0
                        && (length as usize) <= MAX_UPLOAD_BLOCK_LEN
                    {
                        if !acquire_bandwidth_for_peer(
                            &shared,
                            &settings,
                            addr,
                            length as usize,
                            true,
                            &mut cancel_rx,
                            &mut transport_mode_rx,
                            is_utp,
                        )
                        .await
                        {
                            break;
                        }
                        serve_upload_request(
                            &mut conn,
                            addr,
                            info_hash,
                            BlockSpec {
                                piece_index: index,
                                begin,
                                length,
                            },
                            &shared,
                            &mut peer_up_speed,
                            &internal_tx,
                            &event_tx,
                        )
                        .await?;
                        last_sent = Instant::now();
                    }
                }
                PeerMessage::Extended {
                    id: EXTENDED_HANDSHAKE_ID,
                    payload,
                } => {
                    if let Some(ids) = handle_ext_handshake(addr, &payload, &shared) {
                        remote_ut_pex_id = ids.ut_pex;
                        remote_ut_metadata_id = ids.ut_metadata;
                        remote_ut_holepunch_id = ids.ut_holepunch;
                    }
                }
                PeerMessage::Extended {
                    id: LOCAL_UT_METADATA_ID,
                    payload,
                } => {
                    if handle_ut_metadata_message(
                        &mut conn,
                        remote_ut_metadata_id,
                        &payload,
                        &shared,
                    )
                    .await?
                    {
                        last_sent = Instant::now();
                    }
                }
                PeerMessage::Extended {
                    id: LOCAL_UT_PEX_ID,
                    payload,
                } => {
                    handle_pex_message(
                        addr, info_hash, &payload, &shared, &banned, &settings, &event_tx,
                    );
                }
                PeerMessage::Extended {
                    id: LOCAL_UT_HOLEPUNCH_ID,
                    payload,
                } => {
                    if handle_ut_holepunch_message(
                        &mut conn,
                        addr,
                        remote_ut_holepunch_id,
                        info_hash,
                        &payload,
                        &shared,
                        &banned,
                        &settings,
                        &event_tx,
                    )
                    .await?
                    {
                        last_sent = Instant::now();
                    }
                }
                other => {
                    if let PeerMessage::Piece { ref block, .. } = other {
                        lock_state(&shared)
                            .traffic
                            .record_overhead_rx(block.len() as u64);
                    }
                    update_peer_and_availability(addr, &mut peer_state, &other, &shared);
                    // Drop other 100%-complete seeders while we are seeding so slots stay open for leechers.
                    if peer_state.bitfield.is_complete() {
                        lock_state(&shared).mark_seeder_cooldown(addr);
                        log_event(
                            &event_tx,
                            info_hash,
                            format!("[seed] dropped seeder {addr} (100%)"),
                        );
                        break;
                    }
                    if !logged_seeding_leecher
                        && matches!(other, PeerMessage::Bitfield(_) | PeerMessage::Have(_))
                    {
                        logged_seeding_leecher = true;
                        let pct = if num_pieces == 0 {
                            0.0
                        } else {
                            (peer_state.bitfield.count_ones() as f32 / num_pieces as f32) * 100.0
                        };
                        log_event(
                            &event_tx,
                            info_hash,
                            format!("[seed] connected leecher {addr} ({pct:.0}%)"),
                        );
                    }
                }
            }
            continue;
        }

        if !interested_sent {
            let interesting = {
                let st = lock_state(&shared);
                let has_wanted = (0..num_pieces).any(|i| {
                    st.wanted_pieces.has_piece(i)
                        && !st.our_bitfield.has_piece(i)
                        && peer_state.bitfield.has_piece(i)
                });
                has_wanted || peer_state.bitfield.count_ones() == 0
            };
            if interesting {
                peer_state.am_interested = true;
                conn.send(&PeerMessage::Interested).await?;
                last_sent = Instant::now();
                interested_sent = true;
                interested_since = Some(Instant::now());
            }
        }

        // Rotate out peers that keep us choked while Downloading only when other peers are
        // waiting in peer_pool and we have enough connected peers (never drop the sole reachable
        // seeder before its 10s BEP 3 rechoke tick can unchoke us).
        if peer_state.peer_choking {
            if let Some(since) = interested_since {
                let rotate_after = {
                    let mut st = lock_state(&shared);
                    let now_ms = st.now_ms();
                    if !st.has_waiting_peers || st.peers.len() < 4 {
                        None
                    } else if st.down_speed.rate_bps(now_ms) == 0 {
                        Some(FAST_CHOKE_ROTATE_TIMEOUT)
                    } else {
                        Some(CHOKE_ROTATE_TIMEOUT)
                    }
                };
                if rotate_after.is_some_and(|limit| since.elapsed() > limit) {
                    break;
                }
            }
        } else {
            interested_since = None;
        }

        if peer_state.can_request() {
            let joined_piece = lock_state(&shared).pick_and_join_piece_for_peer(
                addr,
                &peer_state.bitfield,
                &failed_pieces_on_peer,
            );

            if let Some(JoinedPiece {
                piece_idx,
                attempt_id,
                blocks,
                initial_done,
                mut block_event_rx,
            }) = joined_piece
            {
                let mut local_done = initial_done;
                let mut local_requested = vec![false; blocks.len()];
                let mut next_to_send = 0usize;
                let mut in_flight_blocks = 0usize;
                let mut last_block_progress = Instant::now();
                let mut conn_broken = false;
                let mut completed_by_us = false;
                let mut should_disconnect = false;

                while local_done.iter().any(|&d| !d) {
                    if *cancel_rx.borrow() || should_drop_peer(addr, &shared, &banned) {
                        conn_broken = true;
                        break;
                    }
                    if is_transport_violated(&mut transport_mode_rx, &settings, is_utp) {
                        log_event(
                            &event_tx,
                            info_hash,
                            format!("[peer] disconnecting {addr} ({transport}) due to transport mode change"),
                        );
                        conn_broken = true;
                        break;
                    }
                    // Immediately abort & cancel if another peer already verified `piece_idx`.
                    let mut aborted_mid_piece = false;
                    loop {
                        match have_rx.try_recv() {
                            Ok(done_piece) => {
                                if conn.send(&PeerMessage::Have(done_piece)).await.is_err() {
                                    conn_broken = true;
                                    break;
                                }
                                last_sent = Instant::now();
                                if done_piece == piece_idx {
                                    aborted_mid_piece = true;
                                    break;
                                }
                            }
                            Err(broadcast::error::TryRecvError::Lagged(_)) => {
                                if lock_state(&shared)
                                    .our_bitfield
                                    .has_piece(piece_idx as usize)
                                {
                                    aborted_mid_piece = true;
                                    break;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                    if conn_broken || aborted_mid_piece {
                        break;
                    }

                    // Drain any block-level endgame events before issuing new requests.
                    let mut block_lagged = false;
                    loop {
                        match block_event_rx.try_recv() {
                            Ok(BlockEvent::Received {
                                piece_index,
                                attempt_id: ev_attempt,
                                begin,
                                length,
                            }) => {
                                if piece_index == piece_idx && ev_attempt == attempt_id {
                                    if let Some(b_idx) = blocks
                                        .iter()
                                        .position(|b| b.begin == begin && b.length == length)
                                    {
                                        if !local_done[b_idx] {
                                            if local_requested[b_idx] {
                                                if conn
                                                    .send(&PeerMessage::Cancel {
                                                        index: piece_idx,
                                                        begin,
                                                        length,
                                                    })
                                                    .await
                                                    .is_err()
                                                {
                                                    conn_broken = true;
                                                    break;
                                                }
                                                last_sent = Instant::now();
                                                in_flight_blocks =
                                                    in_flight_blocks.saturating_sub(1);
                                            }
                                            local_done[b_idx] = true;
                                        }
                                    }
                                }
                            }
                            Ok(BlockEvent::Aborted {
                                piece_index,
                                attempt_id: ev_attempt,
                            }) => {
                                if piece_index == piece_idx && ev_attempt == attempt_id {
                                    aborted_mid_piece = true;
                                    break;
                                }
                            }
                            Err(broadcast::error::TryRecvError::Lagged(_)) => {
                                block_lagged = true;
                                break;
                            }
                            Err(_) => break,
                        }
                    }
                    if block_lagged && !conn_broken && !aborted_mid_piece {
                        let sync_snapshot = {
                            let st = lock_state(&shared);
                            if st.our_bitfield.has_piece(piece_idx as usize) {
                                None
                            } else {
                                st.active_pieces
                                    .get(&piece_idx)
                                    .filter(|ap| ap.attempt_id == attempt_id)
                                    .map(|ap| ap.received.clone())
                            }
                        };
                        match sync_snapshot {
                            None => aborted_mid_piece = true,
                            Some(shared_done) => {
                                for (b_idx, &is_done) in shared_done.iter().enumerate() {
                                    if is_done && !local_done[b_idx] {
                                        if local_requested[b_idx] {
                                            let blk = &blocks[b_idx];
                                            if conn
                                                .send(&PeerMessage::Cancel {
                                                    index: blk.piece_index,
                                                    begin: blk.begin,
                                                    length: blk.length,
                                                })
                                                .await
                                                .is_err()
                                            {
                                                conn_broken = true;
                                                break;
                                            }
                                            last_sent = Instant::now();
                                            in_flight_blocks = in_flight_blocks.saturating_sub(1);
                                        }
                                        local_done[b_idx] = true;
                                    }
                                }
                            }
                        }
                    }
                    if conn_broken || aborted_mid_piece || local_done.iter().all(|&d| d) {
                        break;
                    }

                    // Dynamically clamp in-flight block requests to the active download cap,
                    // skipping any blocks already received by another endgame peer.
                    let pipeline_depth = effective_pipeline_depth(&shared, &settings, addr);
                    while in_flight_blocks < pipeline_depth && next_to_send < blocks.len() {
                        if local_done[next_to_send] {
                            next_to_send += 1;
                            continue;
                        }
                        let block = &blocks[next_to_send];
                        if conn
                            .send(&PeerMessage::Request {
                                index: block.piece_index,
                                begin: block.begin,
                                length: block.length,
                            })
                            .await
                            .is_err()
                        {
                            conn_broken = true;
                            break;
                        }
                        last_sent = Instant::now();
                        last_block_progress = Instant::now();
                        local_requested[next_to_send] = true;
                        next_to_send += 1;
                        in_flight_blocks += 1;
                    }
                    if conn_broken || local_done.iter().all(|&d| d) {
                        break;
                    }

                    let remaining_wait =
                        PIECE_BLOCK_TIMEOUT.saturating_sub(last_block_progress.elapsed());
                    let recv_res = tokio::select! {
                        _ = cancel_rx.changed() => {
                            conn_broken = true;
                            break;
                        }
                        _ = wait_for_transport_violation(&mut transport_mode_rx, &settings, is_utp) => {
                            log_event(
                                &event_tx,
                                info_hash,
                                format!("[peer] disconnecting {addr} ({transport}) due to transport mode change"),
                            );
                            conn_broken = true;
                            break;
                        }
                        Ok(()) = priority_rx.changed() => {
                            if !lock_state(&shared).wanted_pieces.has_piece(piece_idx as usize) {
                                break;
                            }
                            continue;
                        }
                        Ok(()) = choke_rx.changed() => {
                            if sync_choke_state(&mut conn, &mut peer_state, &mut choke_rx).await.is_err() {
                                conn_broken = true;
                                break;
                            }
                            continue;
                        }
                        Some(hp_msg) = holepunch_rx.recv() => {
                            if is_holepunch_enabled(&shared, &settings) {
                                match send_holepunch_msg(&mut conn, remote_ut_holepunch_id, &hp_msg).await {
                                    Ok(true) => last_sent = Instant::now(),
                                    Ok(false) => {}
                                    Err(_) => {
                                        conn_broken = true;
                                        break;
                                    }
                                }
                            }
                            continue;
                        }
                        have_res = have_rx.recv() => {
                            match have_res {
                                Ok(done_piece) => {
                                    if conn.send(&PeerMessage::Have(done_piece)).await.is_err() {
                                        conn_broken = true;
                                        break;
                                    }
                                    last_sent = Instant::now();
                                    if done_piece == piece_idx {
                                        break;
                                    }
                                }
                                Err(broadcast::error::RecvError::Lagged(_)) => {
                                    if lock_state(&shared).our_bitfield.has_piece(piece_idx as usize) {
                                        break;
                                    }
                                }
                                Err(broadcast::error::RecvError::Closed) => {
                                    conn_broken = true;
                                    break;
                                }
                            }
                            continue;
                        }
                        blk_res = block_event_rx.recv() => {
                            match blk_res {
                                Ok(BlockEvent::Received {
                                    piece_index,
                                    attempt_id: ev_attempt,
                                    begin,
                                    length,
                                }) => {
                                    if piece_index == piece_idx && ev_attempt == attempt_id {
                                        if let Some(b_idx) = blocks
                                            .iter()
                                            .position(|b| b.begin == begin && b.length == length)
                                        {
                                            if !local_done[b_idx] {
                                                if local_requested[b_idx] {
                                                    if conn
                                                        .send(&PeerMessage::Cancel {
                                                            index: piece_idx,
                                                            begin,
                                                            length,
                                                        })
                                                        .await
                                                        .is_err()
                                                    {
                                                        conn_broken = true;
                                                        break;
                                                    }
                                                    last_sent = Instant::now();
                                                    in_flight_blocks =
                                                        in_flight_blocks.saturating_sub(1);
                                                }
                                                local_done[b_idx] = true;
                                            }
                                        }
                                    }
                                }
                                Ok(BlockEvent::Aborted {
                                    piece_index,
                                    attempt_id: ev_attempt,
                                }) => {
                                    if piece_index == piece_idx && ev_attempt == attempt_id {
                                        break;
                                    }
                                }
                                Err(broadcast::error::RecvError::Lagged(_)) => {
                                    let sync_snapshot = {
                                        let st = lock_state(&shared);
                                        if st.our_bitfield.has_piece(piece_idx as usize) {
                                            None
                                        } else {
                                            st.active_pieces
                                                .get(&piece_idx)
                                                .filter(|ap| ap.attempt_id == attempt_id)
                                                .map(|ap| ap.received.clone())
                                        }
                                    };
                                    match sync_snapshot {
                                        None => break,
                                        Some(shared_done) => {
                                            for (b_idx, &is_done) in shared_done.iter().enumerate() {
                                                if is_done && !local_done[b_idx] {
                                                    if local_requested[b_idx] {
                                                        let blk = &blocks[b_idx];
                                                        if conn
                                                            .send(&PeerMessage::Cancel {
                                                                index: blk.piece_index,
                                                                begin: blk.begin,
                                                                length: blk.length,
                                                            })
                                                            .await
                                                            .is_err()
                                                        {
                                                            conn_broken = true;
                                                            break;
                                                        }
                                                        last_sent = Instant::now();
                                                        in_flight_blocks =
                                                            in_flight_blocks.saturating_sub(1);
                                                    }
                                                    local_done[b_idx] = true;
                                                }
                                            }
                                            if conn_broken {
                                                break;
                                            }
                                        }
                                    }
                                }
                                Err(broadcast::error::RecvError::Closed) => {
                                    conn_broken = true;
                                    break;
                                }
                            }
                            continue;
                        }
                        res = timeout(remaining_wait, conn.recv()) => res,
                    };
                    match recv_res {
                        Ok(Ok(PeerMessage::Piece {
                            index,
                            begin,
                            block,
                        })) if index == piece_idx => {
                            if !acquire_bandwidth_for_peer(
                                &shared,
                                &settings,
                                addr,
                                block.len(),
                                false,
                                &mut cancel_rx,
                                &mut transport_mode_rx,
                                is_utp,
                            )
                            .await
                            {
                                conn_broken = true;
                                break;
                            }
                            let staged = lock_state(&shared).accept_active_block(
                                info_hash, piece_idx, attempt_id, begin, &block, addr,
                            );
                            let outcome = match staged {
                                BlockStageOutcome::Immediate(out) => out,
                                BlockStageOutcome::ReadyToVerify {
                                    piece,
                                    mut store,
                                    disk_write_lock,
                                } => {
                                    let p_idx = piece_idx as usize;
                                    let io_res = tokio::task::spawn_blocking(move || {
                                        let _io_guard = disk_write_lock
                                            .lock()
                                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                                        let res = store.write_verified_piece(p_idx, &piece.buf);
                                        (piece, res)
                                    })
                                    .await;
                                    match io_res {
                                        Ok((piece, write_res)) => lock_state(&shared)
                                            .commit_verified_piece(
                                                info_hash, piece_idx, attempt_id, *piece, write_res,
                                            ),
                                        Err(join_err) => {
                                            let err = bt_storage::StorageError::Io(
                                                std::io::Error::other(format!(
                                                    "piece verify task join error: {join_err}"
                                                )),
                                            );
                                            let _ = lock_state(&shared).block_event_tx.send(
                                                BlockEvent::Aborted {
                                                    piece_index: piece_idx,
                                                    attempt_id,
                                                },
                                            );
                                            BlockAcceptOutcome::PieceFailed {
                                                err,
                                                contributors: Vec::new(),
                                            }
                                        }
                                    }
                                }
                            };
                            match outcome {
                                BlockAcceptOutcome::Accepted { block_index } => {
                                    last_block_progress = Instant::now();
                                    if !local_done[block_index] {
                                        if local_requested[block_index] {
                                            in_flight_blocks = in_flight_blocks.saturating_sub(1);
                                        }
                                        local_done[block_index] = true;
                                    }
                                }
                                BlockAcceptOutcome::DuplicateOrStale {
                                    block_index,
                                    attempt_still_active,
                                } => {
                                    if let Some(b_idx) = block_index {
                                        if !local_done[b_idx] {
                                            if local_requested[b_idx] {
                                                in_flight_blocks =
                                                    in_flight_blocks.saturating_sub(1);
                                            }
                                            local_done[b_idx] = true;
                                        }
                                    }
                                    if !attempt_still_active {
                                        break;
                                    }
                                }
                                BlockAcceptOutcome::PieceVerified {
                                    new_status,
                                    completed_info,
                                } => {
                                    completed_by_us = true;
                                    if let Some(b_idx) = blocks.iter().position(|b| {
                                        b.begin == begin && b.length as usize == block.len()
                                    }) {
                                        local_done[b_idx] = true;
                                    }
                                    emit_state_update_for_gen(
                                        &shared,
                                        info_hash,
                                        new_status,
                                        run_gen,
                                        &internal_tx,
                                    );
                                    let _ = event_tx.send(EngineEvent::PieceVerified {
                                        info_hash,
                                        piece_index: piece_idx,
                                    });
                                    if let Some((name, save_dir)) = completed_info {
                                        let _ = event_tx.send(EngineEvent::TorrentCompleted {
                                            info_hash,
                                            name,
                                            save_dir,
                                        });
                                    }
                                    break;
                                }
                                BlockAcceptOutcome::PieceFailed { err, contributors } => {
                                    completed_by_us = true;
                                    let is_hash_mismatch = matches!(
                                        err,
                                        bt_storage::StorageError::HashMismatch { .. }
                                    );
                                    let _ = event_tx.send(EngineEvent::Error {
                                        info_hash: Some(info_hash),
                                        message: format!("{err} (from {addr})"),
                                    });
                                    if is_hash_mismatch {
                                        failed_pieces_on_peer.insert(piece_idx as usize);
                                        let outcomes = lock_state(&shared)
                                            .record_failed_piece_contributors(
                                                piece_idx as usize,
                                                &contributors,
                                            );
                                        apply_failed_piece_bans(&outcomes, &banned);
                                        for (peer_addr, strikes, penalty) in outcomes {
                                            if let Some(pen) = penalty {
                                                match pen {
                                                    BadPeerPenalty::Cooldown(cooldown) => {
                                                        log_event(
                                                            &event_tx,
                                                            info_hash,
                                                            format!(
                                                                "[peer] disconnecting {peer_addr} after {strikes} corrupt pieces ({}s cooldown)",
                                                                cooldown.as_secs()
                                                            ),
                                                        );
                                                    }
                                                    BadPeerPenalty::SessionBan => {
                                                        log_event(
                                                            &event_tx,
                                                            info_hash,
                                                            format!(
                                                                "[peer] banning {} after repeated corrupt pieces",
                                                                peer_addr.ip()
                                                            ),
                                                        );
                                                    }
                                                }
                                                if peer_addr.ip() == addr.ip() {
                                                    should_disconnect = true;
                                                }
                                            }
                                        }
                                    }
                                    break;
                                }
                            }
                        }
                        Ok(Ok(PeerMessage::Interested)) => {
                            peer_state.peer_interested = true;
                            let global_slots = lock_settings(&settings).upload_slots_per_torrent;
                            {
                                let mut st = lock_state(&shared);
                                let seeding = st.our_bitfield.is_complete();
                                let slots = effective_upload_slots(&st, global_slots);
                                st.choker.set_interested(addr, true, seeding, slots);
                            }
                            if sync_choke_state(&mut conn, &mut peer_state, &mut choke_rx)
                                .await
                                .is_err()
                            {
                                conn_broken = true;
                                break;
                            }
                        }
                        Ok(Ok(PeerMessage::NotInterested)) => {
                            peer_state.peer_interested = false;
                            let global_slots = lock_settings(&settings).upload_slots_per_torrent;
                            {
                                let mut st = lock_state(&shared);
                                let seeding = st.our_bitfield.is_complete();
                                let slots = effective_upload_slots(&st, global_slots);
                                st.choker.set_interested(addr, false, seeding, slots);
                            }
                            if sync_choke_state(&mut conn, &mut peer_state, &mut choke_rx)
                                .await
                                .is_err()
                            {
                                conn_broken = true;
                                break;
                            }
                        }
                        Ok(Ok(PeerMessage::Request {
                            index,
                            begin,
                            length,
                        })) => {
                            if !peer_state.am_choking
                                && length > 0
                                && (length as usize) <= MAX_UPLOAD_BLOCK_LEN
                            {
                                if !acquire_bandwidth_for_peer(
                                    &shared,
                                    &settings,
                                    addr,
                                    length as usize,
                                    true,
                                    &mut cancel_rx,
                                    &mut transport_mode_rx,
                                    is_utp,
                                )
                                .await
                                {
                                    conn_broken = true;
                                    break;
                                }
                                if serve_upload_request(
                                    &mut conn,
                                    addr,
                                    info_hash,
                                    BlockSpec {
                                        piece_index: index,
                                        begin,
                                        length,
                                    },
                                    &shared,
                                    &mut peer_up_speed,
                                    &internal_tx,
                                    &event_tx,
                                )
                                .await
                                .is_err()
                                {
                                    conn_broken = true;
                                    break;
                                }
                            }
                        }
                        Ok(Ok(PeerMessage::Extended {
                            id: EXTENDED_HANDSHAKE_ID,
                            payload,
                        })) => {
                            if let Some(ids) = handle_ext_handshake(addr, &payload, &shared) {
                                remote_ut_pex_id = ids.ut_pex;
                                remote_ut_metadata_id = ids.ut_metadata;
                                remote_ut_holepunch_id = ids.ut_holepunch;
                            }
                        }
                        Ok(Ok(PeerMessage::Extended {
                            id: LOCAL_UT_METADATA_ID,
                            payload,
                        })) => {
                            if handle_ut_metadata_message(
                                &mut conn,
                                remote_ut_metadata_id,
                                &payload,
                                &shared,
                            )
                            .await
                            .is_err()
                            {
                                conn_broken = true;
                                break;
                            }
                        }
                        Ok(Ok(PeerMessage::Extended {
                            id: LOCAL_UT_PEX_ID,
                            payload,
                        })) => {
                            handle_pex_message(
                                addr, info_hash, &payload, &shared, &banned, &settings, &event_tx,
                            );
                        }
                        Ok(Ok(PeerMessage::Extended {
                            id: LOCAL_UT_HOLEPUNCH_ID,
                            payload,
                        })) => {
                            match handle_ut_holepunch_message(
                                &mut conn,
                                addr,
                                remote_ut_holepunch_id,
                                info_hash,
                                &payload,
                                &shared,
                                &banned,
                                &settings,
                                &event_tx,
                            )
                            .await
                            {
                                Ok(true) => last_sent = Instant::now(),
                                Ok(false) => {}
                                Err(_) => {
                                    conn_broken = true;
                                    break;
                                }
                            }
                        }
                        Ok(Ok(other)) => {
                            if let PeerMessage::Piece { ref block, .. } = other {
                                if !acquire_bandwidth_for_peer(
                                    &shared,
                                    &settings,
                                    addr,
                                    block.len(),
                                    false,
                                    &mut cancel_rx,
                                    &mut transport_mode_rx,
                                    is_utp,
                                )
                                .await
                                {
                                    conn_broken = true;
                                    break;
                                }
                                lock_state(&shared)
                                    .traffic
                                    .record_overhead_rx(block.len() as u64);
                            }
                            update_peer_and_availability(addr, &mut peer_state, &other, &shared);
                            if peer_state.peer_choking {
                                interested_since = Some(Instant::now());
                                break;
                            }
                        }
                        Ok(Err(_)) | Err(_) => {
                            conn_broken = true;
                            break;
                        }
                    }
                }

                if !completed_by_us {
                    lock_state(&shared).leave_active_piece(info_hash, piece_idx, attempt_id);
                }
                if !conn_broken {
                    for (idx, block) in blocks.iter().enumerate() {
                        if local_requested[idx] && !local_done[idx] {
                            if conn
                                .send(&PeerMessage::Cancel {
                                    index: block.piece_index,
                                    begin: block.begin,
                                    length: block.length,
                                })
                                .await
                                .is_err()
                            {
                                conn_broken = true;
                                break;
                            }
                            last_sent = Instant::now();
                        }
                    }
                }
                if should_disconnect || conn_broken {
                    break;
                }
                continue;
            }
        }

        let msg = tokio::select! {
            _ = cancel_rx.changed() => {
                break;
            }
            _ = wait_for_transport_violation(&mut transport_mode_rx, &settings, is_utp) => {
                log_event(
                    &event_tx,
                    info_hash,
                    format!("[peer] disconnecting {addr} ({transport}) due to transport mode change"),
                );
                break;
            }
            Ok(()) = priority_rx.changed() => {
                continue;
            }
            Ok(()) = choke_rx.changed() => {
                if sync_choke_state(&mut conn, &mut peer_state, &mut choke_rx).await? {
                    last_sent = Instant::now();
                }
                continue;
            }
            have_res = have_rx.recv() => {
                if let Ok(done_piece) = have_res {
                    conn.send(&PeerMessage::Have(done_piece)).await?;
                }
                continue;
            }
            Some(hp_msg) = holepunch_rx.recv() => {
                if is_holepunch_enabled(&shared, &settings)
                    && send_holepunch_msg(&mut conn, remote_ut_holepunch_id, &hp_msg).await?
                {
                    last_sent = Instant::now();
                }
                continue;
            }
            recv_res = timeout(IDLE_POLL_TIMEOUT, conn.recv()) => {
                match recv_res {
                    Ok(Ok(m)) => m,
                    Ok(Err(_)) => break,
                    Err(_) => continue,
                }
            }
        };
        match msg {
            PeerMessage::Interested => {
                peer_state.peer_interested = true;
                let global_slots = lock_settings(&settings).upload_slots_per_torrent;
                {
                    let mut st = lock_state(&shared);
                    let seeding = st.our_bitfield.is_complete();
                    let slots = effective_upload_slots(&st, global_slots);
                    st.choker.set_interested(addr, true, seeding, slots);
                }
                let _ = sync_choke_state(&mut conn, &mut peer_state, &mut choke_rx).await?;
            }
            PeerMessage::NotInterested => {
                peer_state.peer_interested = false;
                let global_slots = lock_settings(&settings).upload_slots_per_torrent;
                {
                    let mut st = lock_state(&shared);
                    let seeding = st.our_bitfield.is_complete();
                    let slots = effective_upload_slots(&st, global_slots);
                    st.choker.set_interested(addr, false, seeding, slots);
                }
                let _ = sync_choke_state(&mut conn, &mut peer_state, &mut choke_rx).await?;
            }
            PeerMessage::Request {
                index,
                begin,
                length,
            } => {
                if !peer_state.am_choking && length > 0 && (length as usize) <= MAX_UPLOAD_BLOCK_LEN
                {
                    if !acquire_bandwidth_for_peer(
                        &shared,
                        &settings,
                        addr,
                        length as usize,
                        true,
                        &mut cancel_rx,
                        &mut transport_mode_rx,
                        is_utp,
                    )
                    .await
                    {
                        break;
                    }
                    serve_upload_request(
                        &mut conn,
                        addr,
                        info_hash,
                        BlockSpec {
                            piece_index: index,
                            begin,
                            length,
                        },
                        &shared,
                        &mut peer_up_speed,
                        &internal_tx,
                        &event_tx,
                    )
                    .await?;
                }
            }
            PeerMessage::Extended {
                id: EXTENDED_HANDSHAKE_ID,
                payload,
            } => {
                if let Some(ids) = handle_ext_handshake(addr, &payload, &shared) {
                    remote_ut_pex_id = ids.ut_pex;
                    remote_ut_metadata_id = ids.ut_metadata;
                    remote_ut_holepunch_id = ids.ut_holepunch;
                }
            }
            PeerMessage::Extended {
                id: LOCAL_UT_METADATA_ID,
                payload,
            } => {
                let _ =
                    handle_ut_metadata_message(&mut conn, remote_ut_metadata_id, &payload, &shared)
                        .await?;
            }
            PeerMessage::Extended {
                id: LOCAL_UT_PEX_ID,
                payload,
            } => {
                handle_pex_message(
                    addr, info_hash, &payload, &shared, &banned, &settings, &event_tx,
                );
            }
            PeerMessage::Extended {
                id: LOCAL_UT_HOLEPUNCH_ID,
                payload,
            } => {
                if handle_ut_holepunch_message(
                    &mut conn,
                    addr,
                    remote_ut_holepunch_id,
                    info_hash,
                    &payload,
                    &shared,
                    &banned,
                    &settings,
                    &event_tx,
                )
                .await?
                {
                    last_sent = Instant::now();
                }
            }
            other => {
                if let PeerMessage::Piece { ref block, .. } = other {
                    lock_state(&shared)
                        .traffic
                        .record_overhead_rx(block.len() as u64);
                }
                update_peer_and_availability(addr, &mut peer_state, &other, &shared);
                if matches!(other, PeerMessage::Bitfield(_)) {
                    let drop_no_wanted = {
                        let st = lock_state(&shared);
                        let is_partial = st.piece_priorities.contains(&FilePriority::Skip);
                        if is_partial {
                            !(0..num_pieces).any(|i| {
                                st.piece_priorities
                                    .get(i)
                                    .copied()
                                    .unwrap_or(FilePriority::Normal)
                                    .is_wanted()
                                    && peer_state.bitfield.has_piece(i)
                            })
                        } else {
                            false
                        }
                    };
                    if drop_no_wanted {
                        log_event(
                            &event_tx,
                            info_hash,
                            format!("[peer] dropping {addr} (no wanted pieces)"),
                        );
                        break;
                    }
                }
            }
        }
    }

    let global_slots = lock_settings(&settings).upload_slots_per_torrent;
    let status_opt = {
        let mut st = lock_state(&shared);
        st.outbound_peers.remove(&addr);
        if st.unregister_peer_session(addr, session_id) {
            let seeding = st.our_bitfield.is_complete();
            let slots = effective_upload_slots(&st, global_slots);
            st.choker.unregister_peer(addr, seeding, slots);
        }
        if st.run_generation != run_gen || st.is_stopped_or_paused() {
            None
        } else if st.is_wanted_complete() {
            Some(TorrentStatus::Seeding)
        } else {
            Some(TorrentStatus::Downloading)
        }
    };
    if let Some(status) = status_opt {
        emit_state_update_for_gen(&shared, info_hash, status, run_gen, &internal_tx);
    }
    Ok(())
}

fn lock_state(
    shared: &Mutex<SharedDownloadState>,
) -> std::sync::MutexGuard<'_, SharedDownloadState> {
    shared
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn lock_registry(
    registry: &SharedRegistry,
) -> std::sync::MutexGuard<'_, HashMap<InfoHash, Arc<Mutex<SharedDownloadState>>>> {
    registry
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn lock_banned(banned: &BannedIps) -> std::sync::MutexGuard<'_, HashSet<IpAddr>> {
    banned
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn lock_dead_trackers(
    dead: &SharedDeadTrackers,
) -> std::sync::MutexGuard<'_, HashMap<String, u64>> {
    dead.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn lock_bad_peer_cooldowns(
    cooldowns: &SharedBadPeerCooldowns,
) -> std::sync::MutexGuard<'_, HashMap<IpAddr, (u32, u64)>> {
    cooldowns
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn lock_external_ips(ips: &SharedExternalIps) -> std::sync::MutexGuard<'_, HashSet<IpAddr>> {
    ips.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn lock_proxy(proxy: &SharedProxy) -> std::sync::MutexGuard<'_, Option<ProxyConfig>> {
    proxy
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn lock_settings(settings: &SharedSettings) -> std::sync::MutexGuard<'_, EngineSettings> {
    settings
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn lock_dht(dht: &SharedDht) -> std::sync::MutexGuard<'_, Option<DhtClient>> {
    dht.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn current_dht_nodes(dht: &SharedDht) -> usize {
    lock_dht(dht).as_ref().map_or(0, DhtClient::node_count)
}

fn update_peer_and_availability(
    addr: SocketAddr,
    peer_state: &mut PeerState,
    msg: &PeerMessage,
    shared: &Arc<Mutex<SharedDownloadState>>,
) {
    if let PeerMessage::Piece { block, .. } = msg {
        lock_state(shared)
            .traffic
            .record_overhead_rx(block.len() as u64);
    }
    let had_before = peer_state.bitfield.clone();
    peer_state.on_remote_message(msg);
    if matches!(msg, PeerMessage::Have(_) | PeerMessage::Bitfield(_)) {
        let mut st = lock_state(shared);
        let num_pieces = st.availability.len();
        for (i, slot) in st.availability.iter_mut().enumerate() {
            if !had_before.has_piece(i) && peer_state.bitfield.has_piece(i) {
                *slot = slot.saturating_add(1);
            }
        }
        if let Some(ps) = st.peers.get_mut(&addr) {
            ps.progress = if num_pieces == 0 {
                0.0
            } else {
                peer_state.bitfield.count_ones() as f32 / num_pieces as f32
            };
        }
    }
}

fn generate_peer_id() -> PeerId {
    let mut id = *b"-PC0100-000000000000";
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(1);
    let mut state = (nanos as u64)
        ^ ((nanos >> 64) as u64)
        ^ (u64::from(std::process::id()).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    if state == 0 {
        state = 0xCAFE_BABE_DEAD_BEEF;
    }
    for byte in &mut id[8..20] {
        // xorshift64* for 12 random bytes after Azureus-style `-PC0100-` prefix.
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        let r = state.wrapping_mul(0x2545_F491_4F6C_DD1D);
        *byte = (r >> 56) as u8;
    }
    id
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fs;
    use std::net::SocketAddr;
    use std::net::SocketAddrV4;

    use bt_core::{sha1, BencodeValue, Bitfield};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn downloads_and_verifies_multi_piece_torrent_end_to_end_and_seeds_inbound() {
        let payload: Vec<u8> = (0..40_000u32).map(|i| (i % 251) as u8).collect();
        let piece_len = 16_384usize;
        let mut pieces_hashes = Vec::new();
        for chunk in payload.chunks(piece_len) {
            pieces_hashes.extend_from_slice(&sha1(chunk));
        }

        let seeder_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seeder_addr = seeder_listener.local_addr().unwrap();

        let tracker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_addr = tracker_listener.local_addr().unwrap();

        let mut info = BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"sample.bin".to_vec()),
        );
        info.insert(
            b"piece length".to_vec(),
            BencodeValue::Int(piece_len as i64),
        );
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(pieces_hashes));

        let mut root = BTreeMap::new();
        root.insert(
            b"announce".to_vec(),
            BencodeValue::Bytes(format!("http://{tracker_addr}/announce").into_bytes()),
        );
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let torrent_bytes = BencodeValue::Dict(root).encode();
        let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
        let info_hash = meta.info_hash;

        let tracker_task = tokio::spawn(async move {
            for _ in 0..2 {
                let Ok((mut sock, _)) = tracker_listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;

                let SocketAddr::V4(v4) = seeder_addr else {
                    panic!("expected ipv4");
                };
                let mut compact = Vec::with_capacity(6);
                compact.extend_from_slice(&v4.ip().octets());
                compact.extend_from_slice(&v4.port().to_be_bytes());

                let mut dict = BTreeMap::new();
                dict.insert(b"interval".to_vec(), BencodeValue::Int(60));
                dict.insert(b"peers".to_vec(), BencodeValue::Bytes(compact));
                let body = BencodeValue::Dict(dict).encode();
                let resp = format!("HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.write_all(&body).await;
            }
        });

        let seeder_payload = payload.clone();
        let seeder_task = tokio::spawn(async move {
            let (stream, _) = seeder_listener.accept().await.unwrap();
            let mut conn = PeerConnection::accept(stream, info_hash, *b"-PC0001-SEEDER000001")
                .await
                .unwrap();

            let mut bf = Bitfield::new(3);
            bf.set_piece(0);
            bf.set_piece(1);
            bf.set_piece(2);
            conn.send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
                .await
                .unwrap();
            conn.send(&PeerMessage::Unchoke).await.unwrap();

            while let Ok(msg) = conn.recv().await {
                if let PeerMessage::Request {
                    index,
                    begin,
                    length,
                } = msg
                {
                    let start = (index as usize) * piece_len + (begin as usize);
                    let end = start + (length as usize);
                    conn.send(&PeerMessage::Piece {
                        index,
                        begin,
                        block: seeder_payload[start..end].to_vec(),
                    })
                    .await
                    .unwrap();
                }
            }
        });

        let tmp_dir = std::env::temp_dir().join(format!("peercraft-e2e-{}", info_hash.to_hex()));
        let _ = fs::remove_dir_all(&tmp_dir);

        let engine = TorrentEngine::spawn(0);
        let listen_addr = engine.listen_addr().expect("engine should bind listener");
        let mut events = engine.subscribe_events();
        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        let mut verified_count = 0usize;
        loop {
            match events.recv().await.unwrap() {
                EngineEvent::PieceVerified { .. } => verified_count += 1,
                EngineEvent::StatusChanged {
                    status: TorrentStatus::Seeding,
                    ..
                } => break,
                EngineEvent::Error { message, .. } => panic!("engine error: {message}"),
                _ => {}
            }
        }

        assert_eq!(verified_count, 3);
        let downloaded = fs::read(tmp_dir.join("sample.bin")).unwrap();
        assert_eq!(downloaded, payload);

        let snap = engine.current_snapshot();
        assert_eq!(snap.torrents.len(), 1);
        assert_eq!(snap.torrents[0].status, TorrentStatus::Seeding);
        assert_eq!(snap.torrents[0].download_rate_bps, 0);
        assert_eq!(snap.torrents[0].downloaded_bytes, payload.len() as u64);
        assert_eq!(snap.torrents[0].completed_pieces, 3);

        // Connect as a leecher to our engine's inbound seeding listener!
        let mut leecher = PeerConnection::connect(
            SocketAddr::from(([127, 0, 0, 1], listen_addr.port())),
            info_hash,
            *b"-qB4650-LEECH0000001",
        )
        .await
        .unwrap();
        assert!(matches!(
            leecher.recv().await.unwrap(),
            PeerMessage::Bitfield(_)
        ));
        leecher.send(&PeerMessage::Interested).await.unwrap();
        let unchoke = loop {
            match leecher.recv().await.unwrap() {
                PeerMessage::Extended { .. } => continue,
                other => break other,
            }
        };
        assert_eq!(unchoke, PeerMessage::Unchoke);
        leecher
            .send(&PeerMessage::Request {
                index: 0,
                begin: 0,
                length: 4096,
            })
            .await
            .unwrap();
        let reply = leecher.recv().await.unwrap();
        assert_eq!(
            reply,
            PeerMessage::Piece {
                index: 0,
                begin: 0,
                block: payload[0..4096].to_vec(),
            }
        );

        tokio::time::sleep(Duration::from_millis(50)).await;
        let seeded_snap = engine.current_snapshot();
        assert_eq!(seeded_snap.torrents[0].uploaded_bytes, 4096);
        assert!(seeded_snap.torrents[0].upload_rate_bps > 0);
        // Verify decoded client name & country on the connected inbound peer
        assert!(seeded_snap.torrents[0]
            .peers
            .iter()
            .any(|p| p.client == "qBittorrent 4.6.5" && p.country == "LAN"));

        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = tracker_task.await;
        let _ = seeder_task.await;
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn announce_event_to_trackers_aggregates_and_deduplicates_across_trackers() {
        use std::collections::BTreeMap;
        use std::net::Ipv4Addr;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn spawn_mock_http_tracker(peers: Vec<SocketAddrV4>) -> (String, JoinHandle<()>) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let handle = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await.unwrap();
                let mut compact = Vec::with_capacity(peers.len() * 6);
                for p in peers {
                    compact.extend_from_slice(&p.ip().octets());
                    compact.extend_from_slice(&p.port().to_be_bytes());
                }
                let mut d = BTreeMap::new();
                d.insert(b"interval".to_vec(), BencodeValue::Int(600));
                d.insert(b"complete".to_vec(), BencodeValue::Int(5));
                d.insert(b"peers".to_vec(), BencodeValue::Bytes(compact));
                let body = BencodeValue::Dict(d).encode();
                let hdr = format!("HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
                sock.write_all(hdr.as_bytes()).await.unwrap();
                sock.write_all(&body).await.unwrap();
            });
            (format!("http://{addr}/announce"), handle)
        }

        let p1 = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 1), 6881);
        let p_shared = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 2), 6882);
        let p2 = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 3), 6883);

        let (url1, t1) = spawn_mock_http_tracker(vec![p1, p_shared]).await;
        let (url2, t2) = spawn_mock_http_tracker(vec![p_shared, p2]).await;

        let settings: SharedSettings = Arc::new(Mutex::new(EngineSettings::default()));
        let (event_tx, _) = broadcast::channel(16);
        let tiers = vec![vec![url1], vec![url2]];

        let peers = announce_event_to_trackers(
            &tiers,
            InfoHash::new([0x33; 20]),
            *b"-PC0100-TESTAGG00001",
            6881,
            0,
            0,
            0,
            None,
            &settings,
            None,
            None,
            None,
            &event_tx,
        )
        .await;

        t1.await.unwrap();
        t2.await.unwrap();

        assert_eq!(
            peers.len(),
            3,
            "expected 3 deduplicated peers, got {peers:?}"
        );
        assert!(peers.contains(&SocketAddr::V4(p1)));
        assert!(peers.contains(&SocketAddr::V4(p_shared)));
        assert!(peers.contains(&SocketAddr::V4(p2)));
    }

    #[tokio::test]
    async fn announce_streams_fast_tracker_peers_without_waiting_for_slow_tracker() {
        use std::collections::BTreeMap;
        use std::net::Ipv4Addr;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn spawn_delayed_tracker(
            peers: Vec<SocketAddrV4>,
            delay: Duration,
        ) -> (String, JoinHandle<()>) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let handle = tokio::spawn(async move {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                let mut req_buf = [0u8; 1024];
                let _ = sock.read(&mut req_buf).await;
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                let mut compact = Vec::with_capacity(peers.len() * 6);
                for p in peers {
                    compact.extend_from_slice(&p.ip().octets());
                    compact.extend_from_slice(&p.port().to_be_bytes());
                }
                let mut d = BTreeMap::new();
                d.insert(b"interval".to_vec(), BencodeValue::Int(600));
                d.insert(b"complete".to_vec(), BencodeValue::Int(2));
                d.insert(b"peers".to_vec(), BencodeValue::Bytes(compact));
                let body = BencodeValue::Dict(d).encode();
                let hdr = format!("HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
                let _ = sock.write_all(hdr.as_bytes()).await;
                let _ = sock.write_all(&body).await;
            });
            (format!("http://{addr}/announce"), handle)
        }

        let fast_peer = SocketAddrV4::new(Ipv4Addr::new(10, 1, 0, 1), 6881);
        let slow_peer = SocketAddrV4::new(Ipv4Addr::new(10, 1, 0, 2), 6882);

        let (fast_url, t_fast) = spawn_delayed_tracker(vec![fast_peer], Duration::ZERO).await;
        let (slow_url, t_slow) =
            spawn_delayed_tracker(vec![slow_peer], Duration::from_secs(2)).await;

        let settings: SharedSettings = Arc::new(Mutex::new(EngineSettings::default()));
        let (event_tx, _) = broadcast::channel(16);
        let (peer_feed_tx, mut peer_feed_rx) = broadcast::channel(16);
        let tiers = vec![vec![fast_url, slow_url]];

        let started = Instant::now();
        let announce_task = tokio::spawn(async move {
            announce_event_to_trackers(
                &tiers,
                InfoHash::new([0x44; 20]),
                *b"-PC0100-TESTSTR00001",
                6881,
                0,
                0,
                0,
                None,
                &settings,
                Some(&peer_feed_tx),
                None,
                None,
                &event_tx,
            )
            .await
        });

        let first_peer = timeout(Duration::from_millis(250), peer_feed_rx.recv())
            .await
            .expect("fast tracker peer must stream to peer_feed_tx within < 250ms")
            .unwrap();
        assert_eq!(first_peer, SocketAddr::V4(fast_peer));
        assert!(
            started.elapsed() < Duration::from_millis(250),
            "fast tracker peer arrived too late: {:?}",
            started.elapsed()
        );

        announce_task.abort();
        t_fast.abort();
        t_slow.abort();
    }

    #[tokio::test]
    async fn dropped_seeder_is_skipped_during_cooldown_window() {
        use std::collections::BTreeMap;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let payload = vec![0x99u8; DEFAULT_BLOCK_SIZE as usize];
        let seeder_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seeder_addr = seeder_listener.local_addr().unwrap();
        let SocketAddr::V4(seeder_v4) = seeder_addr else {
            panic!("expected ipv4");
        };

        // Mock tracker returns the 100% seeder on every announce (initial + manual Update Tracker).
        let tracker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_addr = tracker_listener.local_addr().unwrap();
        let tracker_task = tokio::spawn(async move {
            let mut compact = Vec::with_capacity(6);
            compact.extend_from_slice(&seeder_v4.ip().octets());
            compact.extend_from_slice(&seeder_v4.port().to_be_bytes());
            let mut d = BTreeMap::new();
            d.insert(b"interval".to_vec(), BencodeValue::Int(600));
            d.insert(b"complete".to_vec(), BencodeValue::Int(2));
            d.insert(b"peers".to_vec(), BencodeValue::Bytes(compact));
            let body = BencodeValue::Dict(d).encode();
            let hdr = format!("HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());

            for _ in 0..3 {
                let Ok((mut sock, _)) = tracker_listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let _ = sock.write_all(hdr.as_bytes()).await;
                let _ = sock.write_all(&body).await;
            }
        });

        let mut info = BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"cooldown_seed.bin".to_vec()),
        );
        info.insert(
            b"piece length".to_vec(),
            BencodeValue::Int(DEFAULT_BLOCK_SIZE as i64),
        );
        info.insert(
            b"pieces".to_vec(),
            BencodeValue::Bytes(bt_core::sha1(&payload).to_vec()),
        );
        let mut root = BTreeMap::new();
        root.insert(
            b"announce".to_vec(),
            BencodeValue::Bytes(format!("http://{tracker_addr}/announce").into_bytes()),
        );
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let torrent_bytes = BencodeValue::Dict(root).encode();
        let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
        let info_hash = meta.info_hash;

        // Remote 100% seeder counts how many times Peercraft dials it.
        let dial_count = Arc::new(AtomicUsize::new(0));
        let dial_count_bg = Arc::clone(&dial_count);
        let seeder_task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = seeder_listener.accept().await else {
                    break;
                };
                dial_count_bg.fetch_add(1, Ordering::Relaxed);
                let Ok(mut conn) =
                    PeerConnection::accept(stream, info_hash, *b"-qB4650-SEEDCOOL0001").await
                else {
                    continue;
                };
                let mut bf = Bitfield::new(1);
                bf.set_piece(0);
                let _ = conn
                    .send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
                    .await;
                let _ = timeout(Duration::from_millis(500), conn.recv()).await;
            }
        });

        let tmp_dir =
            std::env::temp_dir().join(format!("peercraft-seeder-cooldown-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp_dir);
        fs::create_dir_all(&tmp_dir).unwrap();
        fs::write(tmp_dir.join("cooldown_seed.bin"), &payload).unwrap();

        let engine = TorrentEngine::spawn(0);
        let mut events = engine.subscribe_events();
        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        // Wait until Peercraft connects to the 100% seeder once and drops it.
        timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(EngineEvent::Log {
                    info_hash: Some(h),
                    message,
                }) = events.recv().await
                {
                    if h == info_hash && message.contains("dropped seeder") {
                        break;
                    }
                }
            }
        })
        .await
        .expect("Peercraft should drop the 100% seeder");
        assert_eq!(dial_count.load(Ordering::Relaxed), 1);

        // Trigger manual Update Tracker returning the same seeder — cooldown must skip re-dialing it.
        engine
            .send(EngineCommand::AnnounceAllTrackers(info_hash))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            dial_count.load(Ordering::Relaxed),
            1,
            "cooled-down 100% seeder must not be re-dialed during its cooldown window"
        );

        engine.send(EngineCommand::Shutdown).await.unwrap();
        tracker_task.abort();
        seeder_task.abort();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn add_tracker_auto_announces_and_persists_across_restart() {
        use std::collections::BTreeMap;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let payload = vec![0xAAu8; DEFAULT_BLOCK_SIZE as usize];
        let mut info = BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"trackerless_add.bin".to_vec()),
        );
        info.insert(
            b"piece length".to_vec(),
            BencodeValue::Int(DEFAULT_BLOCK_SIZE as i64),
        );
        info.insert(
            b"pieces".to_vec(),
            BencodeValue::Bytes(bt_core::sha1(&payload).to_vec()),
        );
        let mut root = BTreeMap::new();
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let torrent_bytes = BencodeValue::Dict(root).encode();
        let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
        let info_hash = meta.info_hash;

        // Mock HTTP tracker responding to announce + scrape.
        let tracker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_addr = tracker_listener.local_addr().unwrap();
        let tracker_url = format!("http://{tracker_addr}/announce");
        let tracker_task = tokio::spawn(async move {
            for _ in 0..4 {
                let Ok((mut sock, _)) = tracker_listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 1024];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req_str = String::from_utf8_lossy(&buf[..n]);
                let body = if req_str.starts_with("GET /scrape") {
                    let mut entry = BTreeMap::new();
                    entry.insert(b"complete".to_vec(), BencodeValue::Int(9));
                    entry.insert(b"incomplete".to_vec(), BencodeValue::Int(4));
                    entry.insert(b"downloaded".to_vec(), BencodeValue::Int(77));
                    let mut files = BTreeMap::new();
                    files.insert(info_hash.as_bytes().to_vec(), BencodeValue::Dict(entry));
                    let mut r = BTreeMap::new();
                    r.insert(b"files".to_vec(), BencodeValue::Dict(files));
                    BencodeValue::Dict(r).encode()
                } else {
                    let mut d = BTreeMap::new();
                    d.insert(b"interval".to_vec(), BencodeValue::Int(600));
                    d.insert(b"complete".to_vec(), BencodeValue::Int(9));
                    d.insert(b"peers".to_vec(), BencodeValue::Bytes(Vec::new()));
                    BencodeValue::Dict(d).encode()
                };
                let hdr = format!("HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
                let _ = sock.write_all(hdr.as_bytes()).await;
                let _ = sock.write_all(&body).await;
            }
        });

        let tmp_dir =
            std::env::temp_dir().join(format!("peercraft-add-tracker-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp_dir);
        fs::create_dir_all(&tmp_dir).unwrap();
        fs::write(tmp_dir.join("trackerless_add.bin"), &payload).unwrap();
        let session_path = tmp_dir.join("session.bencode");

        let engine = TorrentEngine::spawn_with_session(0, Some(session_path.clone()));
        let mut events = engine.subscribe_events();
        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(EngineEvent::StatusChanged {
                    info_hash: h,
                    status: TorrentStatus::Seeding,
                }) = events.recv().await
                {
                    if h == info_hash {
                        break;
                    }
                }
            }
        })
        .await
        .expect("trackerless torrent should enter Seeding");

        engine
            .send(EngineCommand::AddTracker {
                info_hash,
                url: tracker_url.clone(),
            })
            .await
            .unwrap();

        // Wait for auto-announce to complete and transition status out of "updating..." to "working".
        let mut became_working = false;
        for _ in 0..60 {
            let snap = engine.current_snapshot();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if let Some(tr) = t.trackers.iter().find(|tr| tr.url == tracker_url) {
                    if tr.status == "working" {
                        became_working = true;
                        break;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            became_working,
            "AddTracker must auto-announce and transition status out of updating..."
        );

        engine.send(EngineCommand::Shutdown).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Verify the manually added tracker was persisted in session.bencode.
        let saved = crate::session::load_session(&session_path);
        assert_eq!(saved.len(), 1);
        assert_eq!(saved[0].custom_trackers, vec![tracker_url]);

        tracker_task.abort();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn stop_mid_transfer_transitions_immediately_and_never_reverts() {
        use std::collections::BTreeMap;
        use std::sync::atomic::AtomicBool;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // 2-piece torrent (2 * 16 KiB) so the mock peer serves piece 0 and stalls on piece 1.
        let piece_len = DEFAULT_BLOCK_SIZE as usize;
        let payload: Vec<u8> = (0..(piece_len * 2)).map(|i| (i % 251) as u8).collect();
        let mut pieces = Vec::new();
        for chunk in payload.chunks(piece_len) {
            pieces.extend_from_slice(&bt_core::sha1(chunk));
        }

        let peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer_listener.local_addr().unwrap();
        let SocketAddr::V4(peer_v4) = peer_addr else {
            panic!("expected ipv4");
        };

        let saw_stopped_event = Arc::new(AtomicBool::new(false));
        let saw_stopped_bg = Arc::clone(&saw_stopped_event);
        let tracker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_addr = tracker_listener.local_addr().unwrap();
        let tracker_task = tokio::spawn(async move {
            let mut compact = Vec::with_capacity(6);
            compact.extend_from_slice(&peer_v4.ip().octets());
            compact.extend_from_slice(&peer_v4.port().to_be_bytes());
            let mut d = BTreeMap::new();
            d.insert(b"interval".to_vec(), BencodeValue::Int(600));
            d.insert(b"complete".to_vec(), BencodeValue::Int(1));
            d.insert(b"peers".to_vec(), BencodeValue::Bytes(compact));
            let body = BencodeValue::Dict(d).encode();
            let hdr = format!("HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());

            for _ in 0..4 {
                let Ok((mut sock, _)) = tracker_listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 1024];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                if String::from_utf8_lossy(&buf[..n]).contains("event=stopped") {
                    saw_stopped_bg.store(true, Ordering::Relaxed);
                }
                let _ = sock.write_all(hdr.as_bytes()).await;
                let _ = sock.write_all(&body).await;
            }
        });

        let mut info = BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"stop_mid_transfer.bin".to_vec()),
        );
        info.insert(
            b"piece length".to_vec(),
            BencodeValue::Int(piece_len as i64),
        );
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(pieces));
        let mut root = BTreeMap::new();
        root.insert(
            b"announce".to_vec(),
            BencodeValue::Bytes(format!("http://{tracker_addr}/announce").into_bytes()),
        );
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let torrent_bytes = BencodeValue::Dict(root).encode();
        let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
        let info_hash = meta.info_hash;

        let payload_peer = payload.clone();
        let peer_task = tokio::spawn(async move {
            let Ok((stream, _)) = peer_listener.accept().await else {
                return;
            };
            let Ok(mut conn) =
                PeerConnection::accept(stream, info_hash, *b"-qB4650-STOPTEST0001").await
            else {
                return;
            };
            let mut bf = Bitfield::new(2);
            bf.set_piece(0);
            bf.set_piece(1);
            let _ = conn
                .send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
                .await;
            let mut served_one = false;
            loop {
                match timeout(Duration::from_secs(5), conn.recv()).await {
                    Ok(Ok(PeerMessage::Interested)) => {
                        let _ = conn.send(&PeerMessage::Unchoke).await;
                    }
                    Ok(Ok(PeerMessage::Request {
                        index,
                        begin,
                        length,
                    })) => {
                        if !served_one {
                            served_one = true;
                            let start = index as usize * piece_len + begin as usize;
                            let end = start + length as usize;
                            let _ = conn
                                .send(&PeerMessage::Piece {
                                    index,
                                    begin,
                                    block: payload_peer[start..end].to_vec(),
                                })
                                .await;
                        }
                        // Stall on the second piece so the torrent stays actively Downloading.
                    }
                    Ok(Ok(_)) => {}
                    _ => break,
                }
            }
        });

        let tmp_dir =
            std::env::temp_dir().join(format!("peercraft-stop-mid-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp_dir);
        fs::create_dir_all(&tmp_dir).unwrap();

        let engine = TorrentEngine::spawn(0);
        let mut events = engine.subscribe_events();
        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        // Wait until piece 0 is verified (so transfer is actively in progress).
        timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(EngineEvent::PieceVerified {
                    info_hash: h,
                    piece_index: _,
                }) = events.recv().await
                {
                    if h == info_hash {
                        break;
                    }
                }
            }
        })
        .await
        .expect("torrent should verify first piece before Stop");

        // Send Stop mid-transfer and verify transition completes within < 200ms.
        let stop_started = Instant::now();
        engine.send(EngineCommand::Stop(info_hash)).await.unwrap();

        let mut stopped_in_time = false;
        while stop_started.elapsed() < Duration::from_millis(200) {
            let snap = engine.current_snapshot();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.status == TorrentStatus::Stopped
                    && t.connected_peers == 0
                    && t.peers.is_empty()
                    && t.download_rate_bps == 0
                    && t.upload_rate_bps == 0
                {
                    stopped_in_time = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            stopped_in_time,
            "Stop must transition to Stopped with 0 peers and 0 speeds within < 200ms"
        );

        // Wait for all exiting peer tasks to drain and confirm status NEVER reverts to Downloading.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let final_snap = engine.current_snapshot();
        let t = final_snap
            .torrents
            .iter()
            .find(|t| t.info_hash == info_hash)
            .unwrap();
        assert_eq!(t.status, TorrentStatus::Stopped);
        assert_eq!(t.connected_peers, 0);
        assert!(t.peers.is_empty());
        assert_eq!(t.download_rate_bps, 0);
        assert_eq!(t.upload_rate_bps, 0);
        assert!(
            saw_stopped_event.load(Ordering::Relaxed),
            "Stop should send background event=stopped tracker announce"
        );

        engine.send(EngineCommand::Shutdown).await.unwrap();
        tracker_task.abort();
        peer_task.abort();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn queue_limit_demotes_excess_and_promotes_on_stop() {
        let tmp_dir =
            std::env::temp_dir().join(format!("peercraft-queue-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp_dir);
        fs::create_dir_all(&tmp_dir).unwrap();

        let make_torrent = |name: &str, data: &[u8]| -> (Vec<u8>, InfoHash) {
            let piece_hash = bt_core::sha1(data);
            let mut info = std::collections::BTreeMap::new();
            info.insert(b"length".to_vec(), BencodeValue::Int(data.len() as i64));
            info.insert(
                b"name".to_vec(),
                BencodeValue::Bytes(name.as_bytes().to_vec()),
            );
            info.insert(b"piece length".to_vec(), BencodeValue::Int(16_384));
            info.insert(b"pieces".to_vec(), BencodeValue::Bytes(piece_hash.to_vec()));
            let mut root = std::collections::BTreeMap::new();
            root.insert(b"info".to_vec(), BencodeValue::Dict(info));
            let bytes = BencodeValue::Dict(root).encode();
            let meta = Metainfo::from_bytes(&bytes).unwrap();
            (bytes, meta.info_hash)
        };

        let (bytes_a, hash_a) = make_torrent("alpha.bin", &[0xAAu8; 4096]);
        let (bytes_b, hash_b) = make_torrent("beta.bin", &[0xBBu8; 4096]);
        let meta_a = Metainfo::from_bytes(&bytes_a).unwrap();
        let meta_b = Metainfo::from_bytes(&bytes_b).unwrap();

        let engine = TorrentEngine::spawn(0);
        let settings = EngineSettings {
            max_active_downloads: 1,
            max_active_seeds: 5,
            max_active_torrents: 8,
            ..EngineSettings::default()
        };
        engine
            .send(EngineCommand::UpdateSettings(Box::new(settings)))
            .await
            .unwrap();

        let opts_a = AddTorrentOptions {
            download_dir: tmp_dir.clone(),
            start_torrent: true,
            skip_hash_check: true,
            ..AddTorrentOptions::default()
        };
        let opts_b = AddTorrentOptions {
            download_dir: tmp_dir.clone(),
            start_torrent: true,
            skip_hash_check: true,
            sequential_download: true,
            ..AddTorrentOptions::default()
        };
        engine
            .send(EngineCommand::AddResolvedTorrent {
                meta: Box::new(meta_a.clone()),
                info_bytes: meta_a.raw_info,
                options: opts_a,
            })
            .await
            .unwrap();
        engine
            .send(EngineCommand::AddResolvedTorrent {
                meta: Box::new(meta_b.clone()),
                info_bytes: meta_b.raw_info,
                options: opts_b,
            })
            .await
            .unwrap();

        // Wait for snapshot to reflect A=Downloading (#1) and B=Queued (#2).
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let snap = engine.current_snapshot();
            let ta = snap.torrents.iter().find(|t| t.info_hash == hash_a);
            let tb = snap.torrents.iter().find(|t| t.info_hash == hash_b);
            if let (Some(a), Some(b)) = (ta, tb) {
                if a.status == TorrentStatus::Downloading && b.status == TorrentStatus::Queued {
                    assert_eq!(a.queue_position, 1);
                    assert_eq!(b.queue_position, 2);
                    assert!(!a.sequential_download);
                    assert!(b.sequential_download);
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "expected A=Downloading and B=Queued; got {:?}",
                snap.torrents
                    .iter()
                    .map(|t| (t.name.clone(), t.status, t.queue_position))
                    .collect::<Vec<_>>()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // Stopping A must auto-promote B from Queued -> Downloading.
        engine.send(EngineCommand::Stop(hash_a)).await.unwrap();
        let deadline2 = Instant::now() + Duration::from_secs(3);
        loop {
            let snap = engine.current_snapshot();
            let ta = snap.torrents.iter().find(|t| t.info_hash == hash_a);
            let tb = snap.torrents.iter().find(|t| t.info_hash == hash_b);
            if let (Some(a), Some(b)) = (ta, tb) {
                if a.status == TorrentStatus::Stopped && b.status == TorrentStatus::Downloading {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline2,
                "expected A=Stopped and B=Downloading after stop; got {:?}",
                snap.torrents
                    .iter()
                    .map(|t| (t.name.clone(), t.status))
                    .collect::<Vec<_>>()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // Toggle sequential download on A and reorder B to position #1.
        engine
            .send(EngineCommand::SetSequentialDownload {
                info_hash: hash_a,
                enabled: true,
            })
            .await
            .unwrap();
        engine
            .send(EngineCommand::MoveQueue {
                info_hash: hash_b,
                delta: -1,
            })
            .await
            .unwrap();

        let deadline3 = Instant::now() + Duration::from_secs(2);
        loop {
            let snap = engine.current_snapshot();
            let ta = snap.torrents.iter().find(|t| t.info_hash == hash_a);
            let tb = snap.torrents.iter().find(|t| t.info_hash == hash_b);
            if let (Some(a), Some(b)) = (ta, tb) {
                if a.sequential_download && b.queue_position == 1 && a.queue_position == 2 {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline3,
                "MoveQueue / SetSequentialDownload did not apply"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn remove_torrent_with_files_false_keeps_files_on_disk() {
        let tmp_dir =
            std::env::temp_dir().join(format!("peercraft-rm-keep-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp_dir);
        fs::create_dir_all(&tmp_dir).unwrap();

        let payload = vec![0x42u8; 2048];
        let target_file = tmp_dir.join("keep_me.bin");
        fs::write(&target_file, &payload).unwrap();

        let piece_hash = bt_core::sha1(&payload);
        let mut info = std::collections::BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"keep_me.bin".to_vec()),
        );
        info.insert(b"piece length".to_vec(), BencodeValue::Int(16_384));
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(piece_hash.to_vec()));
        let mut root = std::collections::BTreeMap::new();
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let meta = Metainfo::from_bytes(&BencodeValue::Dict(root).encode()).unwrap();
        let info_hash = meta.info_hash;

        let engine = TorrentEngine::spawn(0);
        engine
            .send(EngineCommand::AddResolvedTorrent {
                meta: Box::new(meta.clone()),
                info_bytes: meta.raw_info,
                options: AddTorrentOptions {
                    download_dir: tmp_dir.clone(),
                    start_torrent: false,
                    skip_hash_check: true,
                    ..AddTorrentOptions::default()
                },
            })
            .await
            .unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        while !engine
            .current_snapshot()
            .torrents
            .iter()
            .any(|t| t.info_hash == info_hash)
        {
            assert!(Instant::now() < deadline, "torrent was not added");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        engine
            .remove_torrent_with_files(info_hash, false)
            .await
            .unwrap();

        let deadline2 = Instant::now() + Duration::from_secs(2);
        while engine
            .current_snapshot()
            .torrents
            .iter()
            .any(|t| t.info_hash == info_hash)
        {
            assert!(Instant::now() < deadline2, "torrent was not removed");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        assert!(
            target_file.exists(),
            "delete_files: false must keep downloaded files on disk"
        );

        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn remove_torrent_with_files_true_deletes_only_target_and_preserves_siblings() {
        let tmp_dir =
            std::env::temp_dir().join(format!("peercraft-rm-delete-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp_dir);
        fs::create_dir_all(&tmp_dir).unwrap();

        // Sibling file in save_dir that must NEVER be touched.
        let sibling_file = tmp_dir.join("unrelated_sibling.txt");
        fs::write(&sibling_file, b"keep this").unwrap();

        // 1. Single-file torrent target
        let single_payload = vec![0x11u8; 1024];
        let single_path = tmp_dir.join("single_target.bin");
        fs::write(&single_path, &single_payload).unwrap();
        let mut s_info = std::collections::BTreeMap::new();
        s_info.insert(
            b"length".to_vec(),
            BencodeValue::Int(single_payload.len() as i64),
        );
        s_info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"single_target.bin".to_vec()),
        );
        s_info.insert(b"piece length".to_vec(), BencodeValue::Int(16_384));
        s_info.insert(
            b"pieces".to_vec(),
            BencodeValue::Bytes(bt_core::sha1(&single_payload).to_vec()),
        );
        let mut s_root = std::collections::BTreeMap::new();
        s_root.insert(b"info".to_vec(), BencodeValue::Dict(s_info));
        let s_meta = Metainfo::from_bytes(&BencodeValue::Dict(s_root).encode()).unwrap();
        let s_hash = s_meta.info_hash;

        // 2. Multi-file torrent target folder
        let multi_dir = tmp_dir.join("multi_bundle");
        fs::create_dir_all(multi_dir.join("sub")).unwrap();
        let f1 = vec![0x22u8; 512];
        let f2 = vec![0x33u8; 512];
        fs::write(multi_dir.join("a.bin"), &f1).unwrap();
        fs::write(multi_dir.join("sub").join("b.bin"), &f2).unwrap();
        let mut combined = f1.clone();
        combined.extend_from_slice(&f2);

        let mut file_a = std::collections::BTreeMap::new();
        file_a.insert(b"length".to_vec(), BencodeValue::Int(f1.len() as i64));
        file_a.insert(
            b"path".to_vec(),
            BencodeValue::List(vec![BencodeValue::Bytes(b"a.bin".to_vec())]),
        );
        let mut file_b = std::collections::BTreeMap::new();
        file_b.insert(b"length".to_vec(), BencodeValue::Int(f2.len() as i64));
        file_b.insert(
            b"path".to_vec(),
            BencodeValue::List(vec![
                BencodeValue::Bytes(b"sub".to_vec()),
                BencodeValue::Bytes(b"b.bin".to_vec()),
            ]),
        );
        let mut m_info = std::collections::BTreeMap::new();
        m_info.insert(
            b"files".to_vec(),
            BencodeValue::List(vec![BencodeValue::Dict(file_a), BencodeValue::Dict(file_b)]),
        );
        m_info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"multi_bundle".to_vec()),
        );
        m_info.insert(b"piece length".to_vec(), BencodeValue::Int(16_384));
        m_info.insert(
            b"pieces".to_vec(),
            BencodeValue::Bytes(bt_core::sha1(&combined).to_vec()),
        );
        let mut m_root = std::collections::BTreeMap::new();
        m_root.insert(b"info".to_vec(), BencodeValue::Dict(m_info));
        let m_meta = Metainfo::from_bytes(&BencodeValue::Dict(m_root).encode()).unwrap();
        let m_hash = m_meta.info_hash;

        let engine = TorrentEngine::spawn(0);
        for meta in [s_meta, m_meta] {
            engine
                .send(EngineCommand::AddResolvedTorrent {
                    meta: Box::new(meta.clone()),
                    info_bytes: meta.raw_info,
                    options: AddTorrentOptions {
                        download_dir: tmp_dir.clone(),
                        start_torrent: false,
                        skip_hash_check: true,
                        ..AddTorrentOptions::default()
                    },
                })
                .await
                .unwrap();
        }

        let deadline = Instant::now() + Duration::from_secs(2);
        while engine.current_snapshot().torrents.len() < 2 {
            assert!(Instant::now() < deadline, "torrents were not added");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        engine
            .remove_torrent_with_files(s_hash, true)
            .await
            .unwrap();
        engine
            .remove_torrent_with_files(m_hash, true)
            .await
            .unwrap();

        let deadline2 = Instant::now() + Duration::from_secs(2);
        while !engine.current_snapshot().torrents.is_empty() {
            assert!(Instant::now() < deadline2, "torrents were not removed");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        assert!(
            !single_path.exists(),
            "single-file torrent target must be deleted"
        );
        assert!(
            !multi_dir.exists(),
            "multi-file torrent target folder must be deleted"
        );
        assert!(
            sibling_file.exists(),
            "unrelated sibling files in save_dir must remain untouched"
        );
        assert!(tmp_dir.exists(), "save_dir itself must never be deleted");

        // Guard checks: unsafe names must be rejected and NotFound ignored.
        assert!(remove_torrent_data_on_disk(&tmp_dir, "", true).is_err());
        assert!(remove_torrent_data_on_disk(&tmp_dir, ".", true).is_err());
        assert!(remove_torrent_data_on_disk(&tmp_dir, "..", true).is_err());
        assert!(remove_torrent_data_on_disk(&tmp_dir, "nonexistent.bin", false).is_ok());

        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn force_recheck_rehashes_disk_files_and_preserves_active_vs_stopped_state() {
        let tmp_dir =
            std::env::temp_dir().join(format!("peercraft-recheck-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp_dir);
        fs::create_dir_all(&tmp_dir).unwrap();

        let payload = vec![0x5Au8; 32_768];
        let mut pieces = Vec::new();
        pieces.extend_from_slice(&bt_core::sha1(&payload[..16_384]));
        pieces.extend_from_slice(&bt_core::sha1(&payload[16_384..]));
        let mut info = std::collections::BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"recheck_payload.bin".to_vec()),
        );
        info.insert(b"piece length".to_vec(), BencodeValue::Int(16_384));
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(pieces));
        let mut root = std::collections::BTreeMap::new();
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let meta = Metainfo::from_bytes(&BencodeValue::Dict(root).encode()).unwrap();
        let info_hash = meta.info_hash;

        // 1. Add torrent with skip_hash_check = true (0% verified) and Stop it.
        let engine = TorrentEngine::spawn(0);
        engine
            .send(EngineCommand::AddResolvedTorrent {
                meta: Box::new(meta.clone()),
                info_bytes: meta.raw_info,
                options: AddTorrentOptions {
                    download_dir: tmp_dir.clone(),
                    start_torrent: true,
                    skip_hash_check: true,
                    ..AddTorrentOptions::default()
                },
            })
            .await
            .unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        while !engine
            .current_snapshot()
            .torrents
            .iter()
            .any(|t| t.info_hash == info_hash)
        {
            assert!(Instant::now() < deadline, "torrent not added");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // Write valid payload to disk after adding, then Stop the torrent.
        fs::write(tmp_dir.join("recheck_payload.bin"), &payload).unwrap();
        engine.send(EngineCommand::Stop(info_hash)).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while engine
            .current_snapshot()
            .torrents
            .iter()
            .find(|t| t.info_hash == info_hash)
            .map(|t| t.status)
            != Some(TorrentStatus::Stopped)
        {
            assert!(Instant::now() < deadline, "torrent did not stop");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // 2. ForceRecheck while Stopped -> must re-hash to 100% AND remain Stopped!
        engine
            .send(EngineCommand::ForceRecheck(info_hash))
            .await
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let snap = engine.current_snapshot();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.status == TorrentStatus::Stopped && t.completed_pieces == 2 {
                    assert!((t.progress - 1.0).abs() < 1e-6);
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "ForceRecheck while Stopped did not verify 100% and return to Stopped"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        // 3. Resume (now Seeding), then ForceRecheck while active -> must re-hash to 100% and return to Seeding!
        engine.send(EngineCommand::Resume(info_hash)).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while engine
            .current_snapshot()
            .torrents
            .iter()
            .find(|t| t.info_hash == info_hash)
            .map(|t| t.status)
            != Some(TorrentStatus::Seeding)
        {
            assert!(Instant::now() < deadline, "torrent did not enter Seeding");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        engine
            .send(EngineCommand::ForceRecheck(info_hash))
            .await
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let snap = engine.current_snapshot();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.status == TorrentStatus::Seeding && t.completed_pieces == 2 {
                    assert!((t.progress - 1.0).abs() < 1e-6);
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "ForceRecheck while active did not verify 100% and return to Seeding"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn set_location_switches_save_dir_and_rechecks_to_100_percent() {
        let base_dir =
            std::env::temp_dir().join(format!("peercraft-setloc-{}", std::process::id()));
        let dir_a = base_dir.join("dir_a");
        let dir_b = base_dir.join("dir_b");
        let _ = fs::remove_dir_all(&base_dir);
        fs::create_dir_all(&dir_a).unwrap();
        fs::create_dir_all(&dir_b).unwrap();

        let payload = vec![0x77u8; 20_000];
        let mut pieces = Vec::new();
        pieces.extend_from_slice(&bt_core::sha1(&payload[..16_384]));
        pieces.extend_from_slice(&bt_core::sha1(&payload[16_384..]));
        let mut info = std::collections::BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"moved_file.bin".to_vec()),
        );
        info.insert(b"piece length".to_vec(), BencodeValue::Int(16_384));
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(pieces));
        let mut root = std::collections::BTreeMap::new();
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let meta = Metainfo::from_bytes(&BencodeValue::Dict(root).encode()).unwrap();
        let info_hash = meta.info_hash;

        // Place payload ONLY in dir_b; initially add torrent pointing at empty dir_a.
        fs::write(dir_b.join("moved_file.bin"), &payload).unwrap();

        let engine = TorrentEngine::spawn(0);
        engine
            .send(EngineCommand::AddResolvedTorrent {
                meta: Box::new(meta.clone()),
                info_bytes: meta.raw_info,
                options: AddTorrentOptions {
                    download_dir: dir_a.clone(),
                    start_torrent: true,
                    skip_hash_check: true,
                    ..AddTorrentOptions::default()
                },
            })
            .await
            .unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        while !engine
            .current_snapshot()
            .torrents
            .iter()
            .any(|t| t.info_hash == info_hash)
        {
            assert!(Instant::now() < deadline, "torrent not added");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // Switch location to dir_b -> must update save_dir and auto-recheck to 100% Seeding!
        engine
            .send(EngineCommand::SetLocation {
                info_hash,
                new_save_dir: dir_b.clone(),
            })
            .await
            .unwrap();

        let canonical_b = canonicalize_dir(&dir_b);
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let snap = engine.current_snapshot();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.status == TorrentStatus::Seeding
                    && t.completed_pieces == 2
                    && t.save_dir == canonical_b
                {
                    assert!((t.progress - 1.0).abs() < 1e-6);
                    assert_eq!(t.save_path, canonical_b.join("moved_file.bin"));
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "SetLocation did not update save_dir and recheck to 100% Seeding"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&base_dir);
    }

    #[tokio::test]
    async fn set_location_moves_existing_seeding_files_to_new_folder() {
        let base_dir =
            std::env::temp_dir().join(format!("peercraft-moveloc-{}", std::process::id()));
        let dir_a = base_dir.join("dir_a");
        let dir_b = base_dir.join("dir_b");
        let _ = fs::remove_dir_all(&base_dir);
        fs::create_dir_all(&dir_a).unwrap();
        fs::create_dir_all(&dir_b).unwrap();

        // Multi-file torrent already 100% present in dir_a.
        let bundle_a = dir_a.join("my_ebook");
        fs::create_dir_all(&bundle_a).unwrap();
        let f1 = vec![0x31u8; 8_192];
        let f2 = vec![0x32u8; 8_192];
        fs::write(bundle_a.join("book.pdf"), &f1).unwrap();
        fs::write(bundle_a.join("notes.txt"), &f2).unwrap();
        let mut combined = f1.clone();
        combined.extend_from_slice(&f2);

        let mut file_a = std::collections::BTreeMap::new();
        file_a.insert(b"length".to_vec(), BencodeValue::Int(f1.len() as i64));
        file_a.insert(
            b"path".to_vec(),
            BencodeValue::List(vec![BencodeValue::Bytes(b"book.pdf".to_vec())]),
        );
        let mut file_b = std::collections::BTreeMap::new();
        file_b.insert(b"length".to_vec(), BencodeValue::Int(f2.len() as i64));
        file_b.insert(
            b"path".to_vec(),
            BencodeValue::List(vec![BencodeValue::Bytes(b"notes.txt".to_vec())]),
        );
        let mut info = std::collections::BTreeMap::new();
        info.insert(
            b"files".to_vec(),
            BencodeValue::List(vec![BencodeValue::Dict(file_a), BencodeValue::Dict(file_b)]),
        );
        info.insert(b"name".to_vec(), BencodeValue::Bytes(b"my_ebook".to_vec()));
        info.insert(b"piece length".to_vec(), BencodeValue::Int(16_384));
        info.insert(
            b"pieces".to_vec(),
            BencodeValue::Bytes(bt_core::sha1(&combined).to_vec()),
        );
        let mut root = std::collections::BTreeMap::new();
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let meta = Metainfo::from_bytes(&BencodeValue::Dict(root).encode()).unwrap();
        let info_hash = meta.info_hash;

        let engine = TorrentEngine::spawn(0);
        engine
            .send(EngineCommand::AddResolvedTorrent {
                meta: Box::new(meta.clone()),
                info_bytes: meta.raw_info,
                options: AddTorrentOptions {
                    download_dir: dir_a.clone(),
                    start_torrent: true,
                    skip_hash_check: false,
                    ..AddTorrentOptions::default()
                },
            })
            .await
            .unwrap();

        // Wait until torrent reaches 100% Seeding in dir_a.
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let snap = engine.current_snapshot();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.status == TorrentStatus::Seeding && t.completed_pieces == 1 {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "torrent did not reach Seeding in dir_a"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        // Move Location to dir_b -> must move my_ebook folder on disk and remain 100% Seeding!
        engine
            .send(EngineCommand::SetLocation {
                info_hash,
                new_save_dir: dir_b.clone(),
            })
            .await
            .unwrap();

        let canonical_b = canonicalize_dir(&dir_b);
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let snap = engine.current_snapshot();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.status == TorrentStatus::Seeding
                    && t.completed_pieces == 1
                    && t.save_dir == canonical_b
                {
                    assert!((t.progress - 1.0).abs() < 1e-6);
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "Move Location did not move files and return to 100% Seeding"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        assert!(
            !bundle_a.exists(),
            "old folder in dir_a should have been moved away"
        );
        assert!(
            dir_b.join("my_ebook").join("book.pdf").exists(),
            "moved files should exist in dir_b"
        );
        assert!(
            dir_b.join("my_ebook").join("notes.txt").exists(),
            "moved files should exist in dir_b"
        );

        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&base_dir);
    }

    #[tokio::test]
    async fn skipping_file_enters_partial_seeding_and_unskipping_resumes_downloading() {
        let tmp_dir =
            std::env::temp_dir().join(format!("peercraft-partial-seed-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp_dir);
        fs::create_dir_all(&tmp_dir).unwrap();

        // 2-file torrent, each file is exactly 1 piece (16 KiB):
        // - file 0 (piece 0): present on disk
        // - file 1 (piece 1): missing on disk
        let bundle = tmp_dir.join("partial_bundle");
        fs::create_dir_all(&bundle).unwrap();
        let f0 = vec![0xAAu8; 16_384];
        let f1 = vec![0xBBu8; 16_384];
        fs::write(bundle.join("wanted.bin"), &f0).unwrap();

        let mut pieces = Vec::new();
        pieces.extend_from_slice(&bt_core::sha1(&f0));
        pieces.extend_from_slice(&bt_core::sha1(&f1));

        let mut file_0 = std::collections::BTreeMap::new();
        file_0.insert(b"length".to_vec(), BencodeValue::Int(f0.len() as i64));
        file_0.insert(
            b"path".to_vec(),
            BencodeValue::List(vec![BencodeValue::Bytes(b"wanted.bin".to_vec())]),
        );
        let mut file_1 = std::collections::BTreeMap::new();
        file_1.insert(b"length".to_vec(), BencodeValue::Int(f1.len() as i64));
        file_1.insert(
            b"path".to_vec(),
            BencodeValue::List(vec![BencodeValue::Bytes(b"skipped.bin".to_vec())]),
        );
        let mut info = std::collections::BTreeMap::new();
        info.insert(
            b"files".to_vec(),
            BencodeValue::List(vec![BencodeValue::Dict(file_0), BencodeValue::Dict(file_1)]),
        );
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"partial_bundle".to_vec()),
        );
        info.insert(b"piece length".to_vec(), BencodeValue::Int(16_384));
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(pieces));
        let mut root = std::collections::BTreeMap::new();
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let meta = Metainfo::from_bytes(&BencodeValue::Dict(root).encode()).unwrap();
        let info_hash = meta.info_hash;

        let engine = TorrentEngine::spawn(0);
        engine
            .send(EngineCommand::AddResolvedTorrent {
                meta: Box::new(meta.clone()),
                info_bytes: meta.raw_info,
                options: AddTorrentOptions {
                    download_dir: tmp_dir.clone(),
                    start_torrent: true,
                    skip_hash_check: false,
                    ..AddTorrentOptions::default()
                },
            })
            .await
            .unwrap();

        // Initially both files are wanted -> piece 0 verified, piece 1 missing -> Downloading at 50%.
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let snap = engine.current_snapshot();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.status == TorrentStatus::Downloading && t.completed_pieces == 1 {
                    assert!((t.progress - 0.5).abs() < 1e-4);
                    assert_eq!(t.files[0].priority, FilePriority::Normal);
                    assert_eq!(t.files[1].priority, FilePriority::Normal);
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "expected Downloading with 1/2 pieces verified"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        // Skip file 1 -> all wanted pieces (piece 0) are verified -> transitions to Seeding (100%)!
        engine
            .send(EngineCommand::SetFilePriorities {
                info_hash,
                updates: vec![(1, FilePriority::Skip)],
            })
            .await
            .unwrap();

        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let snap = engine.current_snapshot();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.status == TorrentStatus::Seeding {
                    assert!((t.progress - 1.0).abs() < 1e-4);
                    assert_eq!(t.files[1].priority, FilePriority::Skip);
                    assert!(!t.files[1].selected);
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "skipping missing file must transition torrent to Seeding (partial seed)"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        // Unskip file 1 (set to High) -> newly wanted piece 1 is missing -> transitions back to Downloading!
        engine
            .send(EngineCommand::SetFilePriorities {
                info_hash,
                updates: vec![(1, FilePriority::High)],
            })
            .await
            .unwrap();

        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let snap = engine.current_snapshot();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.status == TorrentStatus::Downloading {
                    assert!((t.progress - 0.5).abs() < 1e-4);
                    assert_eq!(t.files[1].priority, FilePriority::High);
                    assert!(t.files[1].selected);
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "unskipping missing file must transition Seeding -> Downloading"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn high_priority_on_unavailable_file_continues_downloading_normal_pieces_and_wakes_peers()
    {
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        let piece_len = 16_384usize;
        let p0 = vec![0xA1u8; piece_len];
        let p1 = vec![0xB2u8; piece_len];
        let p2 = vec![0xC3u8; piece_len];
        let mut pieces = Vec::new();
        pieces.extend_from_slice(&bt_core::sha1(&p0));
        pieces.extend_from_slice(&bt_core::sha1(&p1));
        pieces.extend_from_slice(&bt_core::sha1(&p2));

        // Mock peer that ONLY holds pieces 0 and 1 (File 0 = Normal), NOT piece 2 (File 1 = High).
        let peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer_listener.local_addr().unwrap();

        // Mock HTTP tracker returning `peer_addr`.
        let tracker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_addr = tracker_listener.local_addr().unwrap();
        let tracker_url = format!("http://{tracker_addr}/announce");
        let tracker_task = tokio::spawn(async move {
            for _ in 0..3 {
                let Ok((mut stream, _)) = tracker_listener.accept().await else {
                    break;
                };
                let mut req_buf = [0u8; 1024];
                let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut req_buf).await;
                let mut compact = Vec::with_capacity(6);
                let SocketAddr::V4(v4) = peer_addr else {
                    unreachable!();
                };
                compact.extend_from_slice(&v4.ip().octets());
                compact.extend_from_slice(&v4.port().to_be_bytes());
                let mut d = std::collections::BTreeMap::new();
                d.insert(b"interval".to_vec(), BencodeValue::Int(60));
                d.insert(b"peers".to_vec(), BencodeValue::Bytes(compact));
                let body = BencodeValue::Dict(d).encode();
                let resp = format!(
                    "HTTP/1.0 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.write_all(&body).await;
            }
        });

        let mut file_0 = std::collections::BTreeMap::new();
        file_0.insert(
            b"length".to_vec(),
            BencodeValue::Int((piece_len * 2) as i64),
        );
        file_0.insert(
            b"path".to_vec(),
            BencodeValue::List(vec![BencodeValue::Bytes(b"normal.bin".to_vec())]),
        );
        let mut file_1 = std::collections::BTreeMap::new();
        file_1.insert(b"length".to_vec(), BencodeValue::Int(piece_len as i64));
        file_1.insert(
            b"path".to_vec(),
            BencodeValue::List(vec![BencodeValue::Bytes(b"high_unavailable.bin".to_vec())]),
        );
        let mut info = std::collections::BTreeMap::new();
        info.insert(
            b"files".to_vec(),
            BencodeValue::List(vec![BencodeValue::Dict(file_0), BencodeValue::Dict(file_1)]),
        );
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"prio_fallback_bundle".to_vec()),
        );
        info.insert(
            b"piece length".to_vec(),
            BencodeValue::Int(piece_len as i64),
        );
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(pieces));
        let mut root = std::collections::BTreeMap::new();
        root.insert(
            b"announce".to_vec(),
            BencodeValue::Bytes(tracker_url.into_bytes()),
        );
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let meta = Metainfo::from_bytes(&BencodeValue::Dict(root).encode()).unwrap();
        let info_hash = meta.info_hash;

        let p0_peer = p0.clone();
        let p1_peer = p1.clone();
        let peer_task = tokio::spawn(async move {
            let (stream, _) = peer_listener.accept().await.unwrap();
            let mut conn = PeerConnection::accept(stream, info_hash, *b"-PC0001-NORMALONLY01")
                .await
                .unwrap();
            // Advertise ONLY pieces 0 and 1 (not piece 2!).
            let mut bf = Bitfield::new(3);
            bf.set_piece(0);
            bf.set_piece(1);
            conn.send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
                .await
                .unwrap();
            conn.send(&PeerMessage::Unchoke).await.unwrap();

            let mut served = 0usize;
            while served < 2 {
                let Ok(Ok(msg)) = tokio::time::timeout(Duration::from_secs(4), conn.recv()).await
                else {
                    break;
                };
                if let PeerMessage::Request {
                    index,
                    begin,
                    length,
                } = msg
                {
                    let src = match index {
                        0 => &p0_peer,
                        1 => &p1_peer,
                        _ => continue,
                    };
                    let start = begin as usize;
                    let end = (start + length as usize).min(src.len());
                    conn.send(&PeerMessage::Piece {
                        index,
                        begin,
                        block: src[start..end].to_vec(),
                    })
                    .await
                    .unwrap();
                    served += 1;
                }
            }
        });

        let tmp_dir = std::env::temp_dir().join(format!(
            "peercraft_prio_fallback_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        fs::create_dir_all(&tmp_dir).unwrap();

        let engine = TorrentEngine::spawn(0);
        engine
            .send(EngineCommand::AddResolvedTorrent {
                meta: Box::new(meta.clone()),
                info_bytes: meta.raw_info,
                options: AddTorrentOptions {
                    download_dir: tmp_dir.clone(),
                    start_torrent: true,
                    skip_hash_check: true,
                    ..AddTorrentOptions::default()
                },
            })
            .await
            .unwrap();

        // Immediately switch File 1 (piece 2, unavailable on peer) to High while File 0 stays Normal.
        engine
            .send(EngineCommand::SetFilePriorities {
                info_hash,
                updates: vec![(1, FilePriority::High)],
            })
            .await
            .unwrap();

        // Both Normal pieces (0 and 1) must still download and verify without stalling!
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let snap = engine.current_snapshot();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.pieces.has_piece(0) && t.pieces.has_piece(1) {
                    assert_eq!(t.files[1].priority, FilePriority::High);
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "setting unavailable file to High must not stall downloading Normal pieces from peer"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let _ = peer_task.await;
        tracker_task.abort();
        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn bad_peer_cooldown_escalates_per_ip_on_repeat_offenses() {
        let payload = vec![0x5Au8; 16_384];
        let mut info = std::collections::BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"badpeer.bin".to_vec()),
        );
        info.insert(b"piece length".to_vec(), BencodeValue::Int(16_384));
        info.insert(
            b"pieces".to_vec(),
            BencodeValue::Bytes(bt_core::sha1(&payload).to_vec()),
        );
        let mut root = std::collections::BTreeMap::new();
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let meta = Metainfo::from_bytes(&BencodeValue::Dict(root).encode()).unwrap();

        let (lsd_tx, _lsd_rx) = mpsc::channel(8);
        let (local_limit_tx, _) = watch::channel(false);
        let (transport_mode_tx, _) = watch::channel(TransportMode::PreferUtp);
        let res = EngineResources {
            global_conns: Arc::new(AtomicUsize::new(0)),
            tracker_sem: Arc::new(Semaphore::new(4)),
            dead_trackers: Arc::new(Mutex::new(HashMap::new())),
            bad_peer_cooldowns: Arc::new(Mutex::new(HashMap::new())),
            down_limiter: TokenBucketLimiter::new(0),
            up_limiter: TokenBucketLimiter::new(0),
            local_limit_tx: Arc::new(local_limit_tx),
            transport_mode_tx: Arc::new(transport_mode_tx),
            traffic: Arc::new(EngineTraffic::new()),
            lsd_announce_tx: lsd_tx,
            utp_mux: None,
            observed_external_ips: Arc::new(Mutex::new(HashSet::new())),
            listen_port: 0,
            listen_port_v6: None,
            proxy: Arc::new(Mutex::new(None)),
            geoip: Arc::new(GeoIpResolver::empty()),
        };
        let shared = build_shared_state(
            meta,
            Path::new("/tmp"),
            TorrentPriority::Normal,
            false,
            TorrentStatus::Downloading,
            TorrentStatus::Downloading,
            &[FilePriority::Normal],
            true,
            res,
        );
        let banned: BannedIps = Arc::new(Mutex::new(HashSet::new()));
        let mut st = lock_state(&shared);
        let addr_p1: SocketAddr = "198.51.100.7:51413".parse().unwrap();
        let addr_p2: SocketAddr = "198.51.100.7:60000".parse().unwrap();
        let other_ip: SocketAddr = "198.51.100.8:51413".parse().unwrap();

        assert!(!st.is_on_bad_peer_cooldown(&addr_p1));
        // 1st disconnect (3 bad pieces) -> 5 minutes (300s) cooldown.
        let pen1 = st.mark_bad_peer_cooldown(addr_p1);
        assert_eq!(pen1, BadPeerPenalty::Cooldown(Duration::from_secs(5 * 60)));
        apply_bad_peer_ban(addr_p1, pen1, &banned);
        assert!(st.is_on_bad_peer_cooldown(&addr_p1));
        // Cooldown is tracked per IP, so another port on the same IP is also blocked.
        assert!(st.is_on_bad_peer_cooldown(&addr_p2));
        assert!(!st.is_on_bad_peer_cooldown(&other_ip));
        assert!(!lock_banned(&banned).contains(&addr_p1.ip()));

        // 2nd disconnect -> 30 minutes (1800s) cooldown.
        let pen2 = st.mark_bad_peer_cooldown(addr_p2);
        assert_eq!(pen2, BadPeerPenalty::Cooldown(Duration::from_secs(30 * 60)));
        apply_bad_peer_ban(addr_p2, pen2, &banned);
        assert!(!lock_banned(&banned).contains(&addr_p1.ip()));

        // 3rd disconnect -> permanent ban for the session.
        let pen3 = st.mark_bad_peer_cooldown(addr_p1);
        assert_eq!(pen3, BadPeerPenalty::SessionBan);
        apply_bad_peer_ban(addr_p1, pen3, &banned);
        assert!(lock_banned(&banned).contains(&addr_p1.ip()));
        assert!(!lock_banned(&banned).contains(&other_ip.ip()));

        // Per-block contributor tracking: only contributing peers get strikes & piece taint,
        // and re-requests avoid tainted contributors first while innocent peers can still pick it.
        let innocent_peer: SocketAddr = "203.0.113.50:6881".parse().unwrap();
        let suspect_a: SocketAddr = "203.0.113.51:6881".parse().unwrap();
        let suspect_b: SocketAddr = "203.0.113.52:6881".parse().unwrap();
        let contributors = vec![Some(suspect_a), Some(suspect_b), Some(suspect_a)];
        let outcomes = st.record_failed_piece_contributors(0, &contributors);
        apply_failed_piece_bans(&outcomes, &banned);
        assert_eq!(outcomes.len(), 2);
        assert_eq!(outcomes[0], (suspect_a, 1, None));
        assert_eq!(outcomes[1], (suspect_b, 1, None));
        assert_eq!(st.peer_corrupt_piece_strikes.get(&innocent_peer.ip()), None);

        let mut all_have_p0 = Bitfield::new(1);
        all_have_p0.set_piece(0);
        let empty_failed = HashSet::new();
        assert_eq!(
            st.pick_piece_for_peer(suspect_a, &all_have_p0, &empty_failed),
            None,
            "tainted contributor A must be avoided on re-request of piece 0"
        );
        assert_eq!(
            st.pick_piece_for_peer(suspect_b, &all_have_p0, &empty_failed),
            None,
            "tainted contributor B must be avoided on re-request of piece 0"
        );
        assert_eq!(
            st.pick_piece_for_peer(innocent_peer, &all_have_p0, &empty_failed),
            Some(0),
            "innocent peer must be chosen to re-request piece 0"
        );
    }

    #[tokio::test]
    async fn manual_reannounce_and_resume_clear_tracker_backoff_for_immediate_retry() {
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        let tracker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_addr = tracker_listener.local_addr().unwrap();
        let tracker_url = format!("http://{tracker_addr}/announce");
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_bg = Arc::clone(&hits);

        let tracker_task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = tracker_listener.accept().await else {
                    break;
                };
                let hit_num = hits_bg.fetch_add(1, Ordering::SeqCst) + 1;
                let mut req_buf = [0u8; 1024];
                let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut req_buf).await;
                if hit_num == 1 {
                    // First attempt fails with HTTP 503 so the tracker records a failure & backoff.
                    let resp = "HTTP/1.0 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                    let _ = stream.write_all(resp.as_bytes()).await;
                } else {
                    // Subsequent attempts succeed with a valid compact response.
                    let mut d = std::collections::BTreeMap::new();
                    d.insert(b"interval".to_vec(), BencodeValue::Int(120));
                    d.insert(b"complete".to_vec(), BencodeValue::Int(5));
                    d.insert(b"peers".to_vec(), BencodeValue::Bytes(Vec::new()));
                    let body = BencodeValue::Dict(d).encode();
                    let resp = format!(
                        "HTTP/1.0 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                }
            }
        });

        let payload = vec![0x7Eu8; 16_384];
        let mut info = std::collections::BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"backoff_reset.bin".to_vec()),
        );
        info.insert(b"piece length".to_vec(), BencodeValue::Int(16_384));
        info.insert(
            b"pieces".to_vec(),
            BencodeValue::Bytes(bt_core::sha1(&payload).to_vec()),
        );
        let mut root = std::collections::BTreeMap::new();
        root.insert(
            b"announce".to_vec(),
            BencodeValue::Bytes(tracker_url.as_bytes().to_vec()),
        );
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let meta = Metainfo::from_bytes(&BencodeValue::Dict(root).encode()).unwrap();
        let info_hash = meta.info_hash;

        let tmp_dir = std::env::temp_dir().join(format!(
            "peercraft_backoff_reset_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        fs::create_dir_all(&tmp_dir).unwrap();

        let engine = TorrentEngine::spawn(0);
        engine
            .send(EngineCommand::AddResolvedTorrent {
                meta: Box::new(meta.clone()),
                info_bytes: meta.raw_info,
                options: AddTorrentOptions {
                    download_dir: tmp_dir.clone(),
                    start_torrent: true,
                    skip_hash_check: true,
                    ..AddTorrentOptions::default()
                },
            })
            .await
            .unwrap();

        // Wait for initial announce (hit #1) to fail with HTTP 503 and enter transient backoff.
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let snap = engine.current_snapshot();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.trackers
                    .first()
                    .is_some_and(|tr| tr.is_error && tr.status.contains("503"))
                {
                    // Must preserve the actual failure message (never overwritten with "backed off").
                    assert_ne!(t.trackers[0].status, "backed off");
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "expected initial announce to fail with 503"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // Stop then Resume the torrent -> must clear transient backoff and re-announce immediately!
        engine.send(EngineCommand::Stop(info_hash)).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let snap = engine.current_snapshot();
            if snap
                .torrents
                .iter()
                .any(|t| t.info_hash == info_hash && t.status == TorrentStatus::Stopped)
            {
                break;
            }
            assert!(Instant::now() < deadline, "expected Stopped");
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        engine.send(EngineCommand::Resume(info_hash)).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let snap = engine.current_snapshot();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.trackers
                    .first()
                    .is_some_and(|tr| !tr.is_error && tr.status == "working")
                {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "Resume must clear tracker backoff and re-announce immediately"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        let hits_after_resume = hits.load(Ordering::SeqCst);
        assert!(hits_after_resume >= 2);

        // Force Reannounce right after a successful announce is throttled by the tracker's
        // `min_interval.max(60s)` guard, so it must NOT hit the tracker again.
        engine
            .send(EngineCommand::AnnounceAllTrackers(info_hash))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(
            hits.load(Ordering::SeqCst),
            hits_after_resume,
            "manual reannounce within min_interval of a successful announce must be throttled"
        );

        tracker_task.abort();
        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    fn tracker_test_meta(name: &str, announce: Option<&str>, private: bool) -> Metainfo {
        let payload = vec![0x3Cu8; 16_384];
        let mut info = std::collections::BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(name.as_bytes().to_vec()),
        );
        info.insert(b"piece length".to_vec(), BencodeValue::Int(16_384));
        info.insert(
            b"pieces".to_vec(),
            BencodeValue::Bytes(bt_core::sha1(&payload).to_vec()),
        );
        if private {
            info.insert(b"private".to_vec(), BencodeValue::Int(1));
        }
        let mut root = std::collections::BTreeMap::new();
        if let Some(url) = announce {
            root.insert(
                b"announce".to_vec(),
                BencodeValue::Bytes(url.as_bytes().to_vec()),
            );
        }
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        Metainfo::from_bytes(&BencodeValue::Dict(root).encode()).unwrap()
    }

    fn tracker_test_state(meta: Metainfo) -> Arc<Mutex<SharedDownloadState>> {
        let (lsd_tx, _lsd_rx) = mpsc::channel(8);
        let (local_limit_tx, _) = watch::channel(false);
        let (transport_mode_tx, _) = watch::channel(TransportMode::PreferUtp);
        let res = EngineResources {
            global_conns: Arc::new(AtomicUsize::new(0)),
            tracker_sem: Arc::new(Semaphore::new(4)),
            dead_trackers: Arc::new(Mutex::new(HashMap::new())),
            bad_peer_cooldowns: Arc::new(Mutex::new(HashMap::new())),
            down_limiter: TokenBucketLimiter::new(0),
            up_limiter: TokenBucketLimiter::new(0),
            local_limit_tx: Arc::new(local_limit_tx),
            transport_mode_tx: Arc::new(transport_mode_tx),
            traffic: Arc::new(EngineTraffic::new()),
            lsd_announce_tx: lsd_tx,
            utp_mux: None,
            observed_external_ips: Arc::new(Mutex::new(HashSet::new())),
            listen_port: 0,
            listen_port_v6: None,
            proxy: Arc::new(Mutex::new(None)),
            geoip: Arc::new(GeoIpResolver::empty()),
        };
        build_shared_state(
            meta,
            Path::new("/tmp"),
            TorrentPriority::Normal,
            false,
            TorrentStatus::Downloading,
            TorrentStatus::Downloading,
            &[FilePriority::Normal],
            true,
            res,
        )
    }

    #[test]
    fn tracker_next_announce_secs_never_faster_than_five_minutes() {
        assert_eq!(tracker_next_announce_secs(0, None), 300);
        assert_eq!(tracker_next_announce_secs(15, None), 300);
        assert_eq!(tracker_next_announce_secs(60, None), 300);
        assert_eq!(tracker_next_announce_secs(1800, None), 1800);
        assert_eq!(tracker_next_announce_secs(60, Some(900)), 900);
        assert_eq!(tracker_next_announce_secs(1800, Some(900)), 1800);
        assert_eq!(tracker_next_announce_secs(60, Some(30)), 300);
    }

    #[test]
    fn tracker_schedule_gates_periodic_and_event_announces() {
        let meta = tracker_test_meta("sched.bin", Some("http://127.0.0.1:1/announce"), false);
        let shared = tracker_test_state(meta);
        let mut st = lock_state(&shared);
        let url = "http://127.0.0.1:1/announce";
        let t0 = Instant::now();

        // Unscheduled trackers are always due / allowed.
        assert!(st.tracker_periodic_due_at(url, t0));
        assert!(st.tracker_event_allowed_at(url, t0));

        let secs = st.record_tracker_schedule_at(url, 1800, None, t0);
        assert_eq!(secs, 1800);
        // 15s later (even with 0 peers) the periodic announce is NOT due.
        assert!(!st.tracker_periodic_due_at(url, t0 + Duration::from_secs(15)));
        assert!(!st.tracker_periodic_due_at(url, t0 + Duration::from_secs(1799)));
        assert!(st.tracker_periodic_due_at(url, t0 + Duration::from_secs(1800)));
        // Events / manual reannounce respect the 60s floor.
        assert!(!st.tracker_event_allowed_at(url, t0 + Duration::from_secs(59)));
        assert!(st.tracker_event_allowed_at(url, t0 + Duration::from_secs(60)));

        // A reported `min interval` raises both the periodic and the event floors.
        st.record_tracker_schedule_at(url, 60, Some(900), t0);
        assert!(!st.tracker_periodic_due_at(url, t0 + Duration::from_secs(899)));
        assert!(st.tracker_periodic_due_at(url, t0 + Duration::from_secs(900)));
        assert!(!st.tracker_event_allowed_at(url, t0 + Duration::from_secs(899)));
        assert!(st.tracker_event_allowed_at(url, t0 + Duration::from_secs(900)));
    }

    #[tokio::test]
    async fn tracker_with_1800s_interval_is_not_reannounced_after_15s_with_zero_peers() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("http://{addr}/announce");
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_bg = Arc::clone(&hits);
        let tracker_task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                hits_bg.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let mut d = std::collections::BTreeMap::new();
                d.insert(b"interval".to_vec(), BencodeValue::Int(1800));
                d.insert(b"peers".to_vec(), BencodeValue::Bytes(Vec::new()));
                let body = BencodeValue::Dict(d).encode();
                let hdr = format!("HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
                let _ = sock.write_all(hdr.as_bytes()).await;
                let _ = sock.write_all(&body).await;
            }
        });

        let meta = tracker_test_meta("interval1800.bin", Some(&url), false);
        let info_hash = meta.info_hash;
        let tiers = meta.tracker_tiers();
        let shared = tracker_test_state(meta);
        let settings: SharedSettings = Arc::new(Mutex::new(EngineSettings::default()));
        let (event_tx, _) = broadcast::channel(16);
        let peer_id = *b"-PC0100-TESTINT00001";

        async fn periodic(
            tiers: &[Vec<String>],
            info_hash: InfoHash,
            peer_id: PeerId,
            settings: &SharedSettings,
            shared: &Arc<Mutex<SharedDownloadState>>,
            event_tx: &broadcast::Sender<EngineEvent>,
        ) {
            let _ = announce_event_to_trackers(
                tiers,
                info_hash,
                peer_id,
                6881,
                0,
                0,
                16_384,
                None,
                settings,
                None,
                Some(shared),
                None,
                event_tx,
            )
            .await;
        }

        // First periodic announce goes out and schedules `next_announce_at = now + 1800s`.
        periodic(&tiers, info_hash, peer_id, &settings, &shared, &event_tx).await;
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        {
            let st = lock_state(&shared);
            assert_eq!(st.trackers[0].update_in_secs, 1800);
            assert!(!st.tracker_periodic_due_at(&url, Instant::now() + Duration::from_secs(15)));
        }

        // Re-running the periodic loop (0 peers connected) does not hit the tracker again.
        for _ in 0..3 {
            periodic(&tiers, info_hash, peer_id, &settings, &shared, &event_tx).await;
        }
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // A start/completion event within the 60s min-gap is also skipped.
        let _ = announce_event_to_trackers(
            &tiers,
            info_hash,
            peer_id,
            6881,
            0,
            16_384,
            0,
            Some(AnnounceEvent::Completed),
            &settings,
            None,
            Some(&shared),
            None,
            &event_tx,
        )
        .await;
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // Once `next_announce_at` elapses the periodic announce is allowed again.
        {
            let mut st = lock_state(&shared);
            if let Some(sched) = st.tracker_schedule.get_mut(&url) {
                sched.next_announce_at = Instant::now();
            }
        }
        periodic(&tiers, info_hash, peer_id, &settings, &shared, &event_tx).await;
        assert_eq!(hits.load(Ordering::SeqCst), 2);

        tracker_task.abort();
    }

    #[tokio::test]
    async fn manual_reannounce_after_failure_bypasses_backoff_but_not_min_interval() {
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        let tracker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_addr = tracker_listener.local_addr().unwrap();
        let tracker_url = format!("http://{tracker_addr}/announce");
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_bg = Arc::clone(&hits);
        let tracker_task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = tracker_listener.accept().await else {
                    break;
                };
                let mut req_buf = [0u8; 1024];
                let n = tokio::io::AsyncReadExt::read(&mut stream, &mut req_buf)
                    .await
                    .unwrap_or(0);
                // Scrape requests (`/scrape`) are not announces; answer them but don't count.
                if !req_buf[..n].starts_with(b"GET /announce") {
                    let _ = stream
                        .write_all(b"HTTP/1.0 404 Not Found\r\nContent-Length: 0\r\n\r\n")
                        .await;
                    continue;
                }
                let hit_num = hits_bg.fetch_add(1, Ordering::SeqCst) + 1;
                if hit_num == 1 {
                    let resp = "HTTP/1.0 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                    let _ = stream.write_all(resp.as_bytes()).await;
                } else {
                    let mut d = std::collections::BTreeMap::new();
                    d.insert(b"interval".to_vec(), BencodeValue::Int(1800));
                    d.insert(b"peers".to_vec(), BencodeValue::Bytes(Vec::new()));
                    let body = BencodeValue::Dict(d).encode();
                    let resp = format!(
                        "HTTP/1.0 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                }
            }
        });

        let meta = tracker_test_meta("manual_after_failure.bin", Some(&tracker_url), false);
        let info_hash = meta.info_hash;
        let tmp_dir = std::env::temp_dir().join(format!(
            "peercraft_manual_after_failure_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        fs::create_dir_all(&tmp_dir).unwrap();

        let engine = TorrentEngine::spawn(0);
        engine
            .send(EngineCommand::AddResolvedTorrent {
                meta: Box::new(meta.clone()),
                info_bytes: meta.raw_info,
                options: AddTorrentOptions {
                    download_dir: tmp_dir.clone(),
                    start_torrent: true,
                    skip_hash_check: true,
                    ..AddTorrentOptions::default()
                },
            })
            .await
            .unwrap();

        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let snap = engine.current_snapshot();
            if snap
                .torrents
                .iter()
                .find(|t| t.info_hash == info_hash)
                .and_then(|t| t.trackers.first())
                .is_some_and(|tr| tr.is_error && tr.status.contains("503"))
            {
                break;
            }
            assert!(Instant::now() < deadline, "expected initial 503 failure");
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // Manual reannounce after a failure clears the failure backoff and retries immediately.
        engine
            .send(EngineCommand::AnnounceAllTrackers(info_hash))
            .await
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let snap = engine.current_snapshot();
            if snap
                .torrents
                .iter()
                .find(|t| t.info_hash == info_hash)
                .and_then(|t| t.trackers.first())
                .is_some_and(|tr| !tr.is_error && tr.status == "working")
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "manual reannounce after failure must retry immediately"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        let snap = engine.current_snapshot();
        let row_secs = snap
            .torrents
            .iter()
            .find(|t| t.info_hash == info_hash)
            .and_then(|t| t.trackers.first())
            .map(|tr| tr.update_in_secs);
        assert_eq!(row_secs, Some(1800));

        // ...but a second manual reannounce right after the success is throttled (60s floor),
        // for both "Reannounce all" and the single-tracker variant.
        engine
            .send(EngineCommand::AnnounceAllTrackers(info_hash))
            .await
            .unwrap();
        engine
            .send(EngineCommand::AnnounceTracker {
                info_hash,
                url: tracker_url.clone(),
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(hits.load(Ordering::SeqCst), 2);

        tracker_task.abort();
        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn dht_lookup_cooldown_dedupes_and_respects_private_flag() {
        let t0 = Instant::now();

        // Downloading with < 3 peers: 60s cooldown; first lookup is always allowed.
        let shared = tracker_test_state(tracker_test_meta("dht_low.bin", None, false));
        {
            let mut st = lock_state(&shared);
            st.properties.enable_dht = true;
            assert!(st.try_start_dht_lookup_at(t0));
            assert!(
                !st.try_start_dht_lookup_at(t0),
                "never twice in the same instant"
            );
            assert!(!st.try_start_dht_lookup_at(t0 + Duration::from_secs(15)));
            assert!(!st.try_start_dht_lookup_at(t0 + Duration::from_secs(59)));
            assert!(st.try_start_dht_lookup_at(t0 + Duration::from_secs(60)));
            assert!(!st.try_start_dht_lookup_at(t0 + Duration::from_secs(75)));
        }

        // Seeding torrents wait 5 minutes between lookups.
        let shared = tracker_test_state(tracker_test_meta("dht_seed.bin", None, false));
        {
            let mut st = lock_state(&shared);
            st.properties.enable_dht = true;
            st.our_bitfield.set_piece(0);
            assert!(st.is_wanted_complete());
            assert!(st.try_start_dht_lookup_at(t0));
            assert!(!st.try_start_dht_lookup_at(t0 + Duration::from_secs(60)));
            assert!(!st.try_start_dht_lookup_at(t0 + Duration::from_secs(299)));
            assert!(st.try_start_dht_lookup_at(t0 + Duration::from_secs(300)));
        }

        assert_eq!(dht_lookup_cooldown(false, 0), Duration::from_secs(60));
        assert_eq!(dht_lookup_cooldown(false, 2), Duration::from_secs(60));
        assert_eq!(dht_lookup_cooldown(false, 3), Duration::from_secs(300));
        assert_eq!(dht_lookup_cooldown(true, 0), Duration::from_secs(300));

        // Private torrents (and torrents with DHT disabled) never look up peers via DHT.
        let shared = tracker_test_state(tracker_test_meta("dht_private.bin", None, true));
        {
            let mut st = lock_state(&shared);
            st.properties.enable_dht = true;
            assert!(!st.try_start_dht_lookup_at(t0));
            assert!(st.last_dht_query.is_none());
        }
        let shared = tracker_test_state(tracker_test_meta("dht_off.bin", None, false));
        {
            let mut st = lock_state(&shared);
            st.properties.enable_dht = false;
            assert!(!st.try_start_dht_lookup_at(t0));
        }
    }

    #[tokio::test]
    async fn torrent_completed_fires_only_on_genuine_download_finish_not_resume_or_recheck() {
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        let payload = vec![0x42u8; 16_384];
        let peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer_listener.local_addr().unwrap();

        let tracker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_addr = tracker_listener.local_addr().unwrap();
        let tracker_url = format!("http://{tracker_addr}/announce");
        let tracker_task = tokio::spawn(async move {
            for _ in 0..4 {
                let Ok((mut stream, _)) = tracker_listener.accept().await else {
                    break;
                };
                let mut req_buf = [0u8; 1024];
                let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut req_buf).await;
                let mut compact = Vec::with_capacity(6);
                let SocketAddr::V4(v4) = peer_addr else {
                    unreachable!();
                };
                compact.extend_from_slice(&v4.ip().octets());
                compact.extend_from_slice(&v4.port().to_be_bytes());
                let mut d = std::collections::BTreeMap::new();
                d.insert(b"interval".to_vec(), BencodeValue::Int(60));
                d.insert(b"peers".to_vec(), BencodeValue::Bytes(compact));
                let body = BencodeValue::Dict(d).encode();
                let resp = format!(
                    "HTTP/1.0 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.write_all(&body).await;
            }
        });

        let mut info = std::collections::BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"notify_finish.bin".to_vec()),
        );
        info.insert(b"piece length".to_vec(), BencodeValue::Int(16_384));
        info.insert(
            b"pieces".to_vec(),
            BencodeValue::Bytes(bt_core::sha1(&payload).to_vec()),
        );
        let mut root = std::collections::BTreeMap::new();
        root.insert(
            b"announce".to_vec(),
            BencodeValue::Bytes(tracker_url.into_bytes()),
        );
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let torrent_bytes = BencodeValue::Dict(root).encode();
        let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
        let info_hash = meta.info_hash;

        let payload_bg = payload.clone();
        let peer_task = tokio::spawn(async move {
            let (stream, _) = peer_listener.accept().await.unwrap();
            let mut conn = PeerConnection::accept(stream, info_hash, *b"-PC0001-COMPLETE0001")
                .await
                .unwrap();
            let mut bf = Bitfield::new(1);
            bf.set_piece(0);
            conn.send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
                .await
                .unwrap();
            conn.send(&PeerMessage::Unchoke).await.unwrap();
            while let Ok(Ok(msg)) = tokio::time::timeout(Duration::from_secs(3), conn.recv()).await
            {
                if let PeerMessage::Request {
                    index: 0,
                    begin,
                    length,
                } = msg
                {
                    let start = begin as usize;
                    let end = (start + length as usize).min(payload_bg.len());
                    conn.send(&PeerMessage::Piece {
                        index: 0,
                        begin,
                        block: payload_bg[start..end].to_vec(),
                    })
                    .await
                    .unwrap();
                    break;
                }
            }
        });

        let tmp_dir = std::env::temp_dir().join(format!(
            "peercraft_completed_ev_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        fs::create_dir_all(&tmp_dir).unwrap();

        // 1. Genuine download completion must emit `EngineEvent::TorrentCompleted` once.
        let engine = TorrentEngine::spawn(0);
        let mut events = engine.subscribe_events();
        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes.clone(),
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        let completed_ev = timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(EngineEvent::TorrentCompleted {
                    info_hash: h,
                    name,
                    save_dir,
                }) = events.recv().await
                {
                    if h == info_hash {
                        break (name, save_dir);
                    }
                }
            }
        })
        .await
        .expect("genuine download completion must emit TorrentCompleted");
        assert_eq!(completed_ev.0, "notify_finish.bin");
        assert_eq!(completed_ev.1, canonicalize_dir(&tmp_dir));

        let _ = peer_task.await;

        // 2. ForceRecheck of an already-complete torrent must NOT emit `TorrentCompleted`.
        engine
            .send(EngineCommand::ForceRecheck(info_hash))
            .await
            .unwrap();
        let mut saw_completed_after_recheck = false;
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            match timeout(Duration::from_millis(50), events.recv()).await {
                Ok(Ok(EngineEvent::TorrentCompleted { info_hash: h, .. })) if h == info_hash => {
                    saw_completed_after_recheck = true;
                }
                Ok(Ok(EngineEvent::StatusChanged {
                    info_hash: h,
                    status: TorrentStatus::Seeding,
                })) if h == info_hash => {
                    break;
                }
                _ => {}
            }
            assert!(Instant::now() < deadline, "ForceRecheck must reach Seeding");
        }
        assert!(
            !saw_completed_after_recheck,
            "ForceRecheck of already-complete torrent must not emit TorrentCompleted"
        );
        engine.send(EngineCommand::Shutdown).await.unwrap();

        // 3. Adding/restoring an already-complete torrent on a fresh engine must NOT emit `TorrentCompleted`.
        let engine2 = TorrentEngine::spawn(0);
        let mut events2 = engine2.subscribe_events();
        engine2
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        let mut saw_completed_on_restore = false;
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            match timeout(Duration::from_millis(50), events2.recv()).await {
                Ok(Ok(EngineEvent::TorrentCompleted { info_hash: h, .. })) if h == info_hash => {
                    saw_completed_on_restore = true;
                }
                Ok(Ok(EngineEvent::StatusChanged {
                    info_hash: h,
                    status: TorrentStatus::Seeding,
                })) if h == info_hash => {
                    break;
                }
                _ => {}
            }
            assert!(
                Instant::now() < deadline,
                "already-complete torrent must reach Seeding"
            );
        }
        assert!(
            !saw_completed_on_restore,
            "adding/restoring an already-complete torrent must not emit TorrentCompleted"
        );

        tracker_task.abort();
        engine2.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn handshake_burst_counts_only_as_overhead_and_piece_counts_as_payload() {
        use tokio::io::AsyncWriteExt;

        let payload = vec![0x5Au8; 8 * 1024];
        let peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer_listener.local_addr().unwrap();

        let tracker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_addr = tracker_listener.local_addr().unwrap();
        let tracker_url = format!("http://{tracker_addr}/announce");

        let mut compact_peers = Vec::with_capacity(6);
        if let SocketAddr::V4(v4) = peer_addr {
            compact_peers.extend_from_slice(&v4.ip().octets());
            compact_peers.extend_from_slice(&v4.port().to_be_bytes());
        }
        let mut resp_dict = std::collections::BTreeMap::new();
        resp_dict.insert(b"interval".to_vec(), BencodeValue::Int(60));
        resp_dict.insert(b"complete".to_vec(), BencodeValue::Int(1));
        resp_dict.insert(b"peers".to_vec(), BencodeValue::Bytes(compact_peers));
        let body = BencodeValue::Dict(resp_dict).encode();

        let tracker_task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = tracker_listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut buf).await;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.write_all(&body).await;
            }
        });

        let mut info = std::collections::BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"overhead_vs_payload.bin".to_vec()),
        );
        info.insert(b"piece length".to_vec(), BencodeValue::Int(16_384));
        info.insert(
            b"pieces".to_vec(),
            BencodeValue::Bytes(bt_core::sha1(&payload).to_vec()),
        );
        let mut root = std::collections::BTreeMap::new();
        root.insert(
            b"announce".to_vec(),
            BencodeValue::Bytes(tracker_url.into_bytes()),
        );
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let torrent_bytes = BencodeValue::Dict(root).encode();
        let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
        let info_hash = meta.info_hash;

        // Gate that holds the peer in choked/handshake-only state until we verify
        // 0 payload rate & non-zero overhead rate, then releases it to send the Piece block.
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let payload_bg = payload.clone();
        let peer_task = tokio::spawn(async move {
            let (stream, _) = peer_listener.accept().await.unwrap();
            let mut conn = PeerConnection::accept(stream, info_hash, *b"-PC0001-OVRHDTEST001")
                .await
                .unwrap();
            let mut bf = Bitfield::new(1);
            bf.set_piece(0);
            conn.send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
                .await
                .unwrap();
            conn.send(&PeerMessage::Have(0)).await.unwrap();
            conn.send(&PeerMessage::KeepAlive).await.unwrap();

            // Wait until the test verifies handshake/control-only overhead counters.
            let _ = release_rx.await;

            conn.send(&PeerMessage::Unchoke).await.unwrap();
            while let Ok(Ok(msg)) = tokio::time::timeout(Duration::from_secs(3), conn.recv()).await
            {
                if let PeerMessage::Request {
                    index: 0,
                    begin,
                    length,
                } = msg
                {
                    let start = begin as usize;
                    let end = (start + length as usize).min(payload_bg.len());
                    conn.send(&PeerMessage::Piece {
                        index: 0,
                        begin,
                        block: payload_bg[start..end].to_vec(),
                    })
                    .await
                    .unwrap();
                    break;
                }
            }
        });

        let tmp_dir = std::env::temp_dir().join(format!(
            "peercraft_overhead_vs_payload_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&tmp_dir);

        let engine = TorrentEngine::spawn(0);
        let mut snaps = engine.snapshots();
        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        // Phase 1: Handshake + Bitfield + Have + tracker announce, zero Piece blocks.
        let deadline = Instant::now() + Duration::from_secs(5);
        let phase1_snap = loop {
            let snap = snaps.borrow_and_update().clone();
            if snap.overhead_down_bytes > 0
                && snap.overhead_up_bytes > 0
                && (snap.overhead_down_rate_bps > 0 || snap.overhead_up_rate_bps > 0)
            {
                break snap;
            }
            assert!(
                Instant::now() < deadline,
                "expected handshake/tracker wire overhead to be published"
            );
            let _ = timeout(Duration::from_millis(250), snaps.changed()).await;
        };
        assert_eq!(
            phase1_snap.payload_down_bytes, 0,
            "handshake burst must not increment payload_down_bytes"
        );
        assert_eq!(
            phase1_snap.payload_up_bytes, 0,
            "handshake burst must not increment payload_up_bytes"
        );
        assert_eq!(
            phase1_snap.payload_down_rate_bps, 0,
            "handshake burst must report 0 B/s payload download rate"
        );
        assert_eq!(
            phase1_snap.payload_up_rate_bps, 0,
            "handshake burst must report 0 B/s payload upload rate"
        );
        assert!(phase1_snap.overhead_down_bytes > 0);
        assert!(phase1_snap.overhead_up_bytes > 0);

        // Phase 2: Release peer to unchoke and deliver the 8 KiB Piece payload.
        let _ = release_tx.send(());
        let deadline2 = Instant::now() + Duration::from_secs(5);
        let phase2_snap = loop {
            let snap = snaps.borrow_and_update().clone();
            if snap.payload_down_bytes == payload.len() as u64 {
                break snap;
            }
            assert!(
                Instant::now() < deadline2,
                "expected payload_down_bytes to reach {} (got {})",
                payload.len(),
                snap.payload_down_bytes
            );
            let _ = timeout(Duration::from_millis(250), snaps.changed()).await;
        };
        assert_eq!(phase2_snap.payload_down_bytes, payload.len() as u64);
        assert!(
            phase2_snap.payload_down_rate_bps > 0,
            "Piece transfer must report non-zero payload download rate"
        );
        assert!(
            phase2_snap.overhead_down_bytes > phase1_snap.overhead_down_bytes,
            "Unchoke + Piece framing header must continue accruing to overhead_down_bytes"
        );

        let _ = peer_task.await;
        tracker_task.abort();
        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn multifile_boundary_piece_with_skip_verifies_persists_and_fast_resumes_cleanly() {
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        // Multi-file torrent:
        // - File A (Normal): 10 KiB (< 32 KiB piece size)
        // - File B (Skip):   40 KiB
        // Piece 0 (32 KiB = two 16 KiB blocks) spans File A (0..10_240) + File B (10_240..32_768).
        // Piece 1 (18 KiB) lies completely inside File B (Skip) and must never be requested.
        let file_a: Vec<u8> = (0..10_240usize)
            .map(|i| ((i.wrapping_mul(31) + 7) & 0xFF) as u8)
            .collect();
        let file_b: Vec<u8> = (0..40_960usize)
            .map(|i| ((i.wrapping_mul(17) + 93) & 0xFF) as u8)
            .collect();
        let mut full = Vec::with_capacity(file_a.len() + file_b.len());
        full.extend_from_slice(&file_a);
        full.extend_from_slice(&file_b);

        let piece_length = 32_768usize;
        let piece0 = full[0..piece_length].to_vec();
        let piece1 = full[piece_length..].to_vec();

        let peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer_listener.local_addr().unwrap();

        let tracker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_addr = tracker_listener.local_addr().unwrap();
        let tracker_url = format!("http://{tracker_addr}/announce");

        let mut files_bencode = Vec::new();
        for (len, name) in [
            (file_a.len() as i64, "readme.nfo"),
            (file_b.len() as i64, "skipped_payload.bin"),
        ] {
            let mut f = std::collections::BTreeMap::new();
            f.insert(b"length".to_vec(), BencodeValue::Int(len));
            f.insert(
                b"path".to_vec(),
                BencodeValue::List(vec![BencodeValue::Bytes(name.as_bytes().to_vec())]),
            );
            files_bencode.push(BencodeValue::Dict(f));
        }

        let mut pieces_cat = Vec::with_capacity(40);
        pieces_cat.extend_from_slice(&bt_core::sha1(&piece0));
        pieces_cat.extend_from_slice(&bt_core::sha1(&piece1));

        let mut info = std::collections::BTreeMap::new();
        info.insert(b"files".to_vec(), BencodeValue::List(files_bencode));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"multifile_skip_bundle".to_vec()),
        );
        info.insert(
            b"piece length".to_vec(),
            BencodeValue::Int(piece_length as i64),
        );
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(pieces_cat));

        let mut root = std::collections::BTreeMap::new();
        root.insert(
            b"announce".to_vec(),
            BencodeValue::Bytes(tracker_url.as_bytes().to_vec()),
        );
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let torrent_bytes = BencodeValue::Dict(root).encode();
        let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
        let info_hash = meta.info_hash;

        // Mock HTTP tracker returning our local seeder peer.
        let tracker_task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = tracker_listener.accept().await else {
                    break;
                };
                let mut req_buf = [0u8; 1024];
                let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut req_buf).await;
                let mut compact = Vec::with_capacity(6);
                if let SocketAddr::V4(v4) = peer_addr {
                    compact.extend_from_slice(&v4.ip().octets());
                    compact.extend_from_slice(&v4.port().to_be_bytes());
                }
                let mut resp = std::collections::BTreeMap::new();
                resp.insert(b"interval".to_vec(), BencodeValue::Int(60));
                resp.insert(b"peers".to_vec(), BencodeValue::Bytes(compact));
                let body = BencodeValue::Dict(resp).encode();
                let http = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(http.as_bytes()).await;
                let _ = stream.write_all(&body).await;
            }
        });

        // Mock seeder serving both 16 KiB blocks of piece 0.
        let piece0_bg = piece0.clone();
        let peer_task = tokio::spawn(async move {
            let (stream, _) = peer_listener.accept().await.unwrap();
            let mut conn = PeerConnection::accept(stream, info_hash, *b"-QB4500-SEEDER000001")
                .await
                .unwrap();
            let mut bf = Bitfield::new(2);
            bf.set_piece(0);
            bf.set_piece(1);
            conn.send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
                .await
                .unwrap();
            conn.send(&PeerMessage::Unchoke).await.unwrap();

            let mut served_blocks = 0usize;
            while served_blocks < 2 {
                let msg = timeout(Duration::from_secs(5), conn.recv())
                    .await
                    .expect("expected block request")
                    .expect("peer wire ok");
                if let PeerMessage::Request {
                    index,
                    begin,
                    length,
                } = msg
                {
                    assert_eq!(index, 0, "skipped piece 1 must not be requested");
                    let start = begin as usize;
                    let end = start + length as usize;
                    conn.send(&PeerMessage::Piece {
                        index,
                        begin,
                        block: piece0_bg[start..end].to_vec(),
                    })
                    .await
                    .unwrap();
                    served_blocks += 1;
                }
            }
        });

        let tmp_dir = std::env::temp_dir().join(format!(
            "peercraft_multifile_skip_fastresume_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&tmp_dir);
        fs::create_dir_all(&tmp_dir).unwrap();
        let torrent_path = tmp_dir.join("bundle.torrent");
        fs::write(&torrent_path, &torrent_bytes).unwrap();
        let session_path = tmp_dir.join("session.bencode");

        let engine = TorrentEngine::spawn_with_session(0, Some(session_path.clone()));
        let mut snaps = engine.snapshots();
        engine
            .send(EngineCommand::AddTorrentConfigured {
                path: torrent_path,
                options: AddTorrentOptions {
                    download_dir: tmp_dir.clone(),
                    selected_files: vec![true, false],
                    ..Default::default()
                },
            })
            .await
            .unwrap();

        let deadline = Instant::now() + Duration::from_secs(6);
        let completed_snap = loop {
            let snap = snaps.borrow_and_update().clone();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.status == TorrentStatus::Seeding
                    && t.pieces.has_piece(0)
                    && snap.payload_down_bytes == piece_length as u64
                {
                    break snap;
                }
            }
            assert!(
                Instant::now() < deadline,
                "boundary piece 0 with skipped neighbor should verify and enter Seeding"
            );
            let _ = timeout(Duration::from_millis(200), snaps.changed()).await;
        };
        assert_eq!(completed_snap.payload_down_bytes, piece_length as u64);

        let bundle_dir = tmp_dir.join("multifile_skip_bundle");
        let file_a_path = bundle_dir.join("readme.nfo");
        let file_b_path = bundle_dir.join("skipped_payload.bin");
        let parts_path = bundle_dir.join(".peercraft.parts");
        assert!(file_a_path.exists(), "File A (Normal) must exist on disk");
        assert_eq!(fs::read(&file_a_path).unwrap(), file_a);
        assert!(
            !file_b_path.exists(),
            "File B (Skip) must NOT be created on disk"
        );
        assert!(
            parts_path.exists(),
            ".peercraft.parts sidecar must store File B's boundary slice"
        );

        let _ = peer_task.await;
        tracker_task.abort();
        engine.send(EngineCommand::Shutdown).await.unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;

        // Restart engine from `session.bencode` -> must restore cleanly via fast-resume without SHA-1 errors.
        let engine2 = TorrentEngine::spawn_with_session(0, Some(session_path.clone()));
        let mut events2 = engine2.subscribe_events();
        let mut snaps2 = engine2.snapshots();

        let deadline2 = Instant::now() + Duration::from_secs(5);
        let mut saw_fast_resume_hit = false;
        while Instant::now() < deadline2 {
            while let Ok(ev) = events2.try_recv() {
                match ev {
                    EngineEvent::Log { message, .. } if message.contains("[fast-resume] hit") => {
                        saw_fast_resume_hit = true;
                    }
                    EngineEvent::Error { message, .. } => {
                        panic!("unexpected error during fast-resume: {message}");
                    }
                    _ => {}
                }
            }
            let snap = snaps2.borrow_and_update().clone();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.status == TorrentStatus::Seeding
                    && t.pieces.has_piece(0)
                    && saw_fast_resume_hit
                {
                    break;
                }
            }
            let _ = timeout(Duration::from_millis(100), snaps2.changed()).await;
        }
        assert!(
            saw_fast_resume_hit,
            "restarted engine must hit fast-resume for multi-file torrent with skipped neighbor"
        );

        // ForceRecheck must also pass SHA-1 combining File A on disk + File B slice in `.peercraft.parts`.
        engine2
            .send(EngineCommand::ForceRecheck(info_hash))
            .await
            .unwrap();
        let deadline3 = Instant::now() + Duration::from_secs(5);
        let mut rechecked_seeding = false;
        while Instant::now() < deadline3 {
            let snap = snaps2.borrow_and_update().clone();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.status == TorrentStatus::Seeding && t.pieces.has_piece(0) {
                    rechecked_seeding = true;
                    break;
                }
            }
            let _ = timeout(Duration::from_millis(100), snaps2.changed()).await;
        }
        assert!(
            rechecked_seeding,
            "ForceRecheck of boundary piece with skipped file must pass SHA-1 cleanly"
        );
        assert!(
            !file_b_path.exists(),
            "ForceRecheck must not materialize skipped File B"
        );

        engine2.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn failed_sha1_piece_does_not_credit_payload_throughput_and_retry_succeeds_cleanly() {
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        let piece_length = 32_768usize;
        let payload: Vec<u8> = (0..piece_length)
            .map(|i| ((i.wrapping_mul(19) + 3) & 0xFF) as u8)
            .collect();

        let bad_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bad_addr = bad_listener.local_addr().unwrap();
        let good_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let good_addr = good_listener.local_addr().unwrap();

        let tracker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_addr = tracker_listener.local_addr().unwrap();
        let tracker_url = format!("http://{tracker_addr}/announce");

        let mut info = std::collections::BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"corrupt_retry.bin".to_vec()),
        );
        info.insert(
            b"piece length".to_vec(),
            BencodeValue::Int(piece_length as i64),
        );
        info.insert(
            b"pieces".to_vec(),
            BencodeValue::Bytes(bt_core::sha1(&payload).to_vec()),
        );
        let mut root = std::collections::BTreeMap::new();
        root.insert(
            b"announce".to_vec(),
            BencodeValue::Bytes(tracker_url.as_bytes().to_vec()),
        );
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let torrent_bytes = BencodeValue::Dict(root).encode();
        let info_hash = Metainfo::from_bytes(&torrent_bytes).unwrap().info_hash;

        // Tracker returns both bad_peer and good_peer.
        let tracker_task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = tracker_listener.accept().await else {
                    break;
                };
                let mut req_buf = [0u8; 1024];
                let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut req_buf).await;
                let mut compact = Vec::with_capacity(12);
                for addr in [bad_addr, good_addr] {
                    if let SocketAddr::V4(v4) = addr {
                        compact.extend_from_slice(&v4.ip().octets());
                        compact.extend_from_slice(&v4.port().to_be_bytes());
                    }
                }
                let mut resp = std::collections::BTreeMap::new();
                resp.insert(b"interval".to_vec(), BencodeValue::Int(60));
                resp.insert(b"peers".to_vec(), BencodeValue::Bytes(compact));
                let body = BencodeValue::Dict(resp).encode();
                let http = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(http.as_bytes()).await;
                let _ = stream.write_all(&body).await;
            }
        });

        let (release_good_tx, release_good_rx) = tokio::sync::oneshot::channel::<()>();

        // Bad peer serves valid block 0 + corrupted block 1 for piece 0, then stays connected.
        let payload_bad = payload.clone();
        let bad_peer_task = tokio::spawn(async move {
            let (stream, _) = bad_listener.accept().await.unwrap();
            let mut conn = PeerConnection::accept(stream, info_hash, *b"-PC0001-BADPEER00001")
                .await
                .unwrap();
            let mut bf = Bitfield::new(1);
            bf.set_piece(0);
            conn.send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
                .await
                .unwrap();
            conn.send(&PeerMessage::Unchoke).await.unwrap();

            let mut served = 0usize;
            while served < 2 {
                match timeout(Duration::from_secs(5), conn.recv()).await {
                    Ok(Ok(PeerMessage::Request {
                        index,
                        begin,
                        length,
                    })) => {
                        let start = begin as usize;
                        let end = start + length as usize;
                        let mut block = payload_bad[start..end].to_vec();
                        if begin > 0 {
                            // Corrupt block 1 so SHA-1 fails.
                            block[0] ^= 0xFF;
                        }
                        conn.send(&PeerMessage::Piece {
                            index,
                            begin,
                            block,
                        })
                        .await
                        .unwrap();
                        served += 1;
                    }
                    Ok(Ok(_)) => continue,
                    _ => break,
                }
            }
        });

        // Good peer waits choked until signaled, then serves valid blocks 0 & 1.
        let payload_good = payload.clone();
        let good_peer_task = tokio::spawn(async move {
            let (stream, _) = good_listener.accept().await.unwrap();
            let mut conn = PeerConnection::accept(stream, info_hash, *b"-PC0001-GOODPEER0001")
                .await
                .unwrap();
            let mut bf = Bitfield::new(1);
            bf.set_piece(0);
            conn.send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
                .await
                .unwrap();
            let _ = release_good_rx.await;
            conn.send(&PeerMessage::Unchoke).await.unwrap();

            let mut served = 0usize;
            while served < 2 {
                match timeout(Duration::from_secs(5), conn.recv()).await {
                    Ok(Ok(PeerMessage::Request {
                        index,
                        begin,
                        length,
                    })) => {
                        let start = begin as usize;
                        let end = start + length as usize;
                        conn.send(&PeerMessage::Piece {
                            index,
                            begin,
                            block: payload_good[start..end].to_vec(),
                        })
                        .await
                        .unwrap();
                        served += 1;
                    }
                    Ok(Ok(_)) => continue,
                    _ => break,
                }
            }
        });

        let tmp_dir = std::env::temp_dir().join(format!(
            "peercraft_corrupt_no_spike_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&tmp_dir);

        let engine = TorrentEngine::spawn(0);
        let mut events = engine.subscribe_events();
        let mut snaps = engine.snapshots();
        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        // Phase 1: Wait for HashMismatch error from bad_peer.
        timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(EngineEvent::Error {
                    info_hash: Some(h),
                    message,
                }) = events.recv().await
                {
                    if h == info_hash && message.contains("SHA-1 hash mismatch") {
                        break;
                    }
                }
            }
        })
        .await
        .expect("expected SHA-1 hash mismatch from corrupt peer");

        // Wait one speed tick for traffic snapshot to publish overhead bytes.
        let deadline_oh = Instant::now() + Duration::from_secs(3);
        let snap_after_corrupt = loop {
            let snap = snaps.borrow_and_update().clone();
            if snap.overhead_down_bytes >= piece_length as u64 {
                break snap;
            }
            assert!(
                Instant::now() < deadline_oh,
                "corrupt piece bytes must be recorded as overhead_down_bytes (got {})",
                snap.overhead_down_bytes
            );
            let _ = timeout(Duration::from_millis(200), snaps.changed()).await;
        };
        assert_eq!(
            snap_after_corrupt.payload_down_bytes, 0,
            "corrupt piece must NOT increment payload_down_bytes"
        );
        assert_eq!(
            snap_after_corrupt.payload_down_rate_bps, 0,
            "corrupt piece must NOT cause a payload download speed spike"
        );
        let torrent_snap = snap_after_corrupt
            .torrents
            .iter()
            .find(|t| t.info_hash == info_hash)
            .unwrap();
        assert_eq!(torrent_snap.download_rate_bps, 0);
        assert_eq!(torrent_snap.downloaded_bytes, 0);

        // Phase 2: Release good_peer -> retry must pass SHA-1 cleanly without stale block contamination.
        let _ = release_good_tx.send(());
        let deadline_ok = Instant::now() + Duration::from_secs(5);
        let snap_after_good = loop {
            let snap = snaps.borrow_and_update().clone();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.status == TorrentStatus::Seeding
                    && snap.payload_down_bytes == piece_length as u64
                {
                    break snap;
                }
            }
            assert!(
                Instant::now() < deadline_ok,
                "good peer retry must pass SHA-1 and credit verified payload"
            );
            let _ = timeout(Duration::from_millis(200), snaps.changed()).await;
        };
        assert_eq!(snap_after_good.payload_down_bytes, piece_length as u64);
        assert_eq!(
            fs::read(tmp_dir.join("corrupt_retry.bin")).unwrap(),
            payload
        );

        let _ = bad_peer_task.await;
        let _ = good_peer_task.await;
        tracker_task.abort();
        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn bad_peer_cooldowns_persist_across_engine_restart() {
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        let piece_length = 16_384usize;
        let payload = vec![0x42u8; piece_length * 3];
        let mut pieces_cat = Vec::with_capacity(60);
        for chunk in payload.chunks(piece_length) {
            pieces_cat.extend_from_slice(&bt_core::sha1(chunk));
        }

        let bad_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bad_addr = bad_listener.local_addr().unwrap();
        let tracker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_addr = tracker_listener.local_addr().unwrap();
        let tracker_url = format!("http://{tracker_addr}/announce");

        let mut info = std::collections::BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"persist_cooldown.bin".to_vec()),
        );
        info.insert(
            b"piece length".to_vec(),
            BencodeValue::Int(piece_length as i64),
        );
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(pieces_cat));
        let mut root = std::collections::BTreeMap::new();
        root.insert(
            b"announce".to_vec(),
            BencodeValue::Bytes(tracker_url.as_bytes().to_vec()),
        );
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let torrent_bytes = BencodeValue::Dict(root).encode();
        let info_hash = Metainfo::from_bytes(&torrent_bytes).unwrap().info_hash;

        let tracker_task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = tracker_listener.accept().await else {
                    break;
                };
                let mut req_buf = [0u8; 1024];
                let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut req_buf).await;
                let mut compact = Vec::with_capacity(6);
                if let SocketAddr::V4(v4) = bad_addr {
                    compact.extend_from_slice(&v4.ip().octets());
                    compact.extend_from_slice(&v4.port().to_be_bytes());
                }
                let mut resp = std::collections::BTreeMap::new();
                resp.insert(b"interval".to_vec(), BencodeValue::Int(60));
                resp.insert(b"peers".to_vec(), BencodeValue::Bytes(compact));
                let body = BencodeValue::Dict(resp).encode();
                let http = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(http.as_bytes()).await;
                let _ = stream.write_all(&body).await;
            }
        });

        let bad_peer_task = tokio::spawn(async move {
            let (stream, _) = bad_listener.accept().await.unwrap();
            let mut conn = PeerConnection::accept(stream, info_hash, *b"-PC0001-CORRUPT00001")
                .await
                .unwrap();
            let mut bf = Bitfield::new(3);
            bf.set_piece(0);
            bf.set_piece(1);
            bf.set_piece(2);
            conn.send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
                .await
                .unwrap();
            conn.send(&PeerMessage::Unchoke).await.unwrap();

            let mut served = 0usize;
            while served < 3 {
                match timeout(Duration::from_secs(5), conn.recv()).await {
                    Ok(Ok(PeerMessage::Request {
                        index,
                        begin,
                        length,
                    })) => {
                        let bad_block = vec![0x99u8; length as usize];
                        let _ = conn
                            .send(&PeerMessage::Piece {
                                index,
                                begin,
                                block: bad_block,
                            })
                            .await;
                        served += 1;
                    }
                    Ok(Ok(_)) => continue,
                    _ => break,
                }
            }
            bad_listener
        });

        let tmp_dir = std::env::temp_dir().join(format!(
            "peercraft_bad_peer_persist_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&tmp_dir);
        fs::create_dir_all(&tmp_dir).unwrap();
        let session_path = tmp_dir.join("session.bencode");

        let engine = TorrentEngine::spawn_with_session(0, Some(session_path.clone()));
        let mut events = engine.subscribe_events();
        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        timeout(Duration::from_secs(6), async {
            loop {
                if let Ok(EngineEvent::Log { message, .. }) = events.recv().await {
                    if message.contains("after 3 corrupt pieces (300s cooldown)") {
                        break;
                    }
                }
            }
        })
        .await
        .expect("expected 3-strike bad-peer disconnect with 300s cooldown");

        let bad_listener = bad_peer_task.await.unwrap();
        engine.send(EngineCommand::Shutdown).await.unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;

        // Verify `session.bencode` persisted 127.0.0.1 strike count and future expiry.
        let persisted = load_session_state(&session_path);
        let now = now_unix_secs();
        assert_eq!(persisted.bad_peer_cooldowns.len(), 1);
        let (ip, strikes, until) = persisted.bad_peer_cooldowns[0];
        assert_eq!(ip, IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
        assert_eq!(strikes, 1);
        assert!(until > now);

        // Restart engine from the same `session.bencode` -> must NOT redial 127.0.0.1 while cooldown is active.
        let engine2 = TorrentEngine::spawn_with_session(0, Some(session_path.clone()));
        let redial_attempt = timeout(Duration::from_millis(600), bad_listener.accept()).await;
        assert!(
            redial_attempt.is_err(),
            "restarted engine must keep offending IP in cooldown and skip redialing it"
        );

        tracker_task.abort();
        engine2.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn engine_traffic_isolates_unverified_and_rejected_pieces_into_overhead_only() {
        let traffic = EngineTraffic::new();
        let dht: SharedDht = Arc::new(Mutex::new(None));

        // Raw socket piece blocks arrive before SHA-1 verification -> payload stays 0,
        // while overhead reflects the live unverified wire throughput.
        traffic.record_raw_piece_rx(64 * 1024);
        let before = traffic.sample(&dht);
        assert_eq!(before.payload_down_bytes, 0);
        assert_eq!(before.payload_down_rate_bps, 0);
        assert!(before.overhead_down_rate_bps > 0);

        // If the piece fails SHA-1 verification and is rejected, payload stays 0 and
        // cumulative overhead credits the rejected bytes without double-counting rate.
        traffic.record_rejected_piece_rx(64 * 1024);
        let rejected = traffic.sample(&dht);
        assert_eq!(rejected.payload_down_bytes, 0);
        assert_eq!(rejected.payload_down_rate_bps, 0);
        assert_eq!(rejected.overhead_down_bytes, 64 * 1024);
        assert_eq!(
            rejected.overhead_down_rate_bps,
            before.overhead_down_rate_bps
        );

        // When a fresh piece arrives and passes SHA-1 verification, payload credits it and
        // unverified overhead subtracts the verified rate so total incl. overhead doesn't double-count.
        let traffic2 = EngineTraffic::new();
        traffic2.record_raw_piece_rx(64 * 1024);
        let raw_rate = traffic2.sample(&dht).overhead_down_rate_bps;
        traffic2.record_payload_down(64 * 1024);
        let verified = traffic2.sample(&dht);
        assert_eq!(verified.payload_down_bytes, 64 * 1024);
        assert_eq!(verified.payload_down_rate_bps, raw_rate);
        assert_eq!(verified.overhead_down_rate_bps, 0);
    }

    #[test]
    fn lsd_dispatch_enqueues_public_peer_and_strictly_blocks_private_torrents() {
        let payload = vec![0x42u8; 16 * 1024];
        let mut info = std::collections::BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"public_lsd.bin".to_vec()),
        );
        info.insert(b"piece length".to_vec(), BencodeValue::Int(16_384));
        info.insert(
            b"pieces".to_vec(),
            BencodeValue::Bytes(bt_core::sha1(&payload).to_vec()),
        );
        let mut root = std::collections::BTreeMap::new();
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let public_meta = Metainfo::from_bytes(&BencodeValue::Dict(root).encode()).unwrap();
        let mut private_meta = public_meta.clone();
        private_meta.info.private = true;
        private_meta.info_hash = InfoHash::new([0x99; 20]);

        let tmp_dir = std::env::temp_dir().join("peercraft_lsd_dispatch_unit");
        let (lsd_tx, _lsd_rx) = mpsc::channel(8);
        let (local_limit_tx, _) = watch::channel(false);
        let (transport_mode_tx, _) = watch::channel(TransportMode::PreferUtp);
        let res = EngineResources {
            global_conns: Arc::new(AtomicUsize::new(0)),
            tracker_sem: Arc::new(Semaphore::new(4)),
            dead_trackers: Arc::new(Mutex::new(HashMap::new())),
            bad_peer_cooldowns: Arc::new(Mutex::new(HashMap::new())),
            down_limiter: TokenBucketLimiter::new(0),
            up_limiter: TokenBucketLimiter::new(0),
            local_limit_tx: Arc::new(local_limit_tx),
            transport_mode_tx: Arc::new(transport_mode_tx),
            traffic: Arc::new(EngineTraffic::new()),
            lsd_announce_tx: lsd_tx,
            utp_mux: None,
            observed_external_ips: Arc::new(Mutex::new(HashSet::new())),
            listen_port: 0,
            listen_port_v6: None,
            proxy: Arc::new(Mutex::new(None)),
            geoip: Arc::new(GeoIpResolver::empty()),
        };

        let public_shared = build_shared_state(
            public_meta.clone(),
            &tmp_dir,
            TorrentPriority::Normal,
            false,
            TorrentStatus::Downloading,
            TorrentStatus::Downloading,
            &[FilePriority::Normal],
            true,
            res.clone(),
        );
        let private_shared = build_shared_state(
            private_meta.clone(),
            &tmp_dir,
            TorrentPriority::Normal,
            false,
            TorrentStatus::Downloading,
            TorrentStatus::Downloading,
            &[FilePriority::Normal],
            true,
            res,
        );

        let mut pub_rx = lock_state(&public_shared).peer_feed_tx.subscribe();
        let mut priv_rx = lock_state(&private_shared).peer_feed_tx.subscribe();

        let registry: SharedRegistry = Arc::new(Mutex::new(HashMap::new()));
        {
            let mut reg = lock_registry(&registry);
            reg.insert(public_meta.info_hash, Arc::clone(&public_shared));
            reg.insert(private_meta.info_hash, Arc::clone(&private_shared));
        }
        let banned: BannedIps = Arc::new(Mutex::new(HashSet::new()));
        let settings: SharedSettings = Arc::new(Mutex::new(EngineSettings::default()));
        let (event_tx, mut event_rx) = broadcast::channel(16);

        assert!(is_lpd_enabled_for_torrent(&public_shared, &settings));
        assert!(!is_lpd_enabled_for_torrent(&private_shared, &settings));

        let discovered =
            SocketAddr::new(IpAddr::V4(std::net::Ipv4Addr::new(192, 168, 1, 77)), 51413);
        let ann = LsdAnnouncement {
            peer_addr: discovered,
            port: 51413,
            info_hashes: vec![public_meta.info_hash, private_meta.info_hash],
            cookie: Some("remote01".to_owned()),
        };

        let count = dispatch_lsd_announcement(&ann, &registry, &banned, &settings, &event_tx);
        assert_eq!(count, 1, "only non-private torrent may accept LSD peers");
        assert_eq!(pub_rx.try_recv().ok(), Some(discovered));
        assert!(
            priv_rx.try_recv().is_err(),
            "private torrent must never receive LSD peer"
        );

        let ev = event_rx
            .try_recv()
            .expect("expected LSD discovery log event");
        match ev {
            EngineEvent::Log { info_hash, message } => {
                assert_eq!(info_hash, Some(public_meta.info_hash));
                let short = &public_meta.info_hash.to_hex()[..8];
                assert!(
                    message.contains(&format!(
                        "[lsd] discovered local peer {discovered} ({short})"
                    )),
                    "unexpected log message: {message}"
                );
            }
            other => panic!("expected EngineEvent::Log, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn prefer_utp_falls_back_to_tcp_when_peer_only_listens_on_tcp() {
        let piece_len = 16_384usize;
        let payload: Vec<u8> = (0..piece_len).map(|i| ((i * 29 + 7) % 251) as u8).collect();

        let tracker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_addr = tracker_listener.local_addr().unwrap();

        // Mock seeder listens ONLY on TCP (no UDP socket on this port).
        let seeder_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let seeder_addr = seeder_listener.local_addr().unwrap();

        let mut info = BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"tcp_fallback.bin".to_vec()),
        );
        info.insert(
            b"piece length".to_vec(),
            BencodeValue::Int(piece_len as i64),
        );
        info.insert(
            b"pieces".to_vec(),
            BencodeValue::Bytes(bt_core::sha1(&payload).to_vec()),
        );
        let mut root = BTreeMap::new();
        root.insert(
            b"announce".to_vec(),
            BencodeValue::Bytes(format!("http://{tracker_addr}/announce").into_bytes()),
        );
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let torrent_bytes = BencodeValue::Dict(root).encode();
        let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
        let info_hash = meta.info_hash;

        let tracker_task = tokio::spawn(async move {
            for _ in 0..2 {
                let Ok((mut sock, _)) = tracker_listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let SocketAddr::V4(v4) = seeder_addr else {
                    panic!("expected ipv4");
                };
                let mut compact = Vec::with_capacity(6);
                compact.extend_from_slice(&v4.ip().octets());
                compact.extend_from_slice(&v4.port().to_be_bytes());

                let mut dict = BTreeMap::new();
                dict.insert(b"interval".to_vec(), BencodeValue::Int(60));
                dict.insert(b"peers".to_vec(), BencodeValue::Bytes(compact));
                let body = BencodeValue::Dict(dict).encode();
                let resp = format!("HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.write_all(&body).await;
            }
        });

        let seeder_payload = payload.clone();
        let seeder_task = tokio::spawn(async move {
            let (stream, _) = seeder_listener.accept().await.unwrap();
            let mut conn = PeerConnection::accept(stream, info_hash, *b"-PC0001-TCPONLY00001")
                .await
                .unwrap();
            let mut bf = Bitfield::new(1);
            bf.set_piece(0);
            conn.send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
                .await
                .unwrap();
            conn.send(&PeerMessage::Unchoke).await.unwrap();
            while let Ok(msg) = conn.recv().await {
                if let PeerMessage::Request {
                    index: 0,
                    begin,
                    length,
                } = msg
                {
                    let start = begin as usize;
                    let end = start + (length as usize);
                    conn.send(&PeerMessage::Piece {
                        index: 0,
                        begin,
                        block: seeder_payload[start..end].to_vec(),
                    })
                    .await
                    .unwrap();
                }
            }
        });

        let tmp_dir =
            std::env::temp_dir().join(format!("peercraft-utp-fallback-{}", info_hash.to_hex()));
        let _ = fs::remove_dir_all(&tmp_dir);

        let engine = TorrentEngine::spawn(0);
        engine
            .send(EngineCommand::UpdateSettings(Box::new(EngineSettings {
                transport_mode: TransportMode::PreferUtp,
                ..EngineSettings::default()
            })))
            .await
            .unwrap();
        let mut events = engine.subscribe_events();
        let mut snaps = engine.snapshots();
        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        let mut saw_tcp_snapshot = false;
        timeout(Duration::from_secs(8), async {
            loop {
                tokio::select! {
                    Ok(ev) = events.recv() => {
                        if let EngineEvent::StatusChanged {
                            info_hash: ih,
                            status: TorrentStatus::Seeding,
                        } = ev
                        {
                            if ih == info_hash {
                                break;
                            }
                        }
                    }
                    Ok(()) = snaps.changed() => {
                        let snap = snaps.borrow().clone();
                        if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                            if t.peers.iter().any(|p| p.transport == "TCP") {
                                saw_tcp_snapshot = true;
                            }
                        }
                    }
                }
            }
        })
        .await
        .expect("PreferUtp should fall back to TCP and finish downloading");

        assert!(
            saw_tcp_snapshot,
            "connected fallback peer snapshot should report transport == \"TCP\""
        );
        assert_eq!(fs::read(tmp_dir.join("tcp_fallback.bin")).unwrap(), payload);

        engine.send(EngineCommand::Shutdown).await.unwrap();
        tracker_task.abort();
        seeder_task.abort();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn utp_outbound_download_and_inbound_seeding_report_utp_transport_and_log() {
        let piece_len = 16_384usize;
        let payload: Vec<u8> = (0..piece_len)
            .map(|i| ((i * 53 + 11) % 251) as u8)
            .collect();

        let tracker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_addr = tracker_listener.local_addr().unwrap();

        // Mock seeder listens ONLY on BEP 29 uTP (no TCP listener on this port).
        let (seeder_mux, mut seeder_accept_rx) = UtpMux::bind("127.0.0.1:0").await.unwrap();
        let seeder_addr = seeder_mux.local_addr();

        let mut info = BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"utp_pure.bin".to_vec()),
        );
        info.insert(
            b"piece length".to_vec(),
            BencodeValue::Int(piece_len as i64),
        );
        info.insert(
            b"pieces".to_vec(),
            BencodeValue::Bytes(bt_core::sha1(&payload).to_vec()),
        );
        let mut root = BTreeMap::new();
        root.insert(
            b"announce".to_vec(),
            BencodeValue::Bytes(format!("http://{tracker_addr}/announce").into_bytes()),
        );
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let torrent_bytes = BencodeValue::Dict(root).encode();
        let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
        let info_hash = meta.info_hash;

        let tracker_task = tokio::spawn(async move {
            for _ in 0..2 {
                let Ok((mut sock, _)) = tracker_listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let SocketAddr::V4(v4) = seeder_addr else {
                    panic!("expected ipv4");
                };
                let mut compact = Vec::with_capacity(6);
                compact.extend_from_slice(&v4.ip().octets());
                compact.extend_from_slice(&v4.port().to_be_bytes());

                let mut dict = BTreeMap::new();
                dict.insert(b"interval".to_vec(), BencodeValue::Int(60));
                dict.insert(b"peers".to_vec(), BencodeValue::Bytes(compact));
                let body = BencodeValue::Dict(dict).encode();
                let resp = format!("HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.write_all(&body).await;
            }
        });

        let seeder_payload = payload.clone();
        let seeder_task = tokio::spawn(async move {
            let utp_stream = seeder_accept_rx.recv().await.expect("uTP inbound stream");
            let mut conn = PeerConnection::accept_stream(
                PeerStream::Utp(utp_stream),
                info_hash,
                *b"-PC0001-UTPSEED00001",
            )
            .await
            .unwrap();
            assert_eq!(conn.transport_kind(), "uTP");
            let mut bf = Bitfield::new(1);
            bf.set_piece(0);
            conn.send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
                .await
                .unwrap();
            conn.send(&PeerMessage::Unchoke).await.unwrap();
            while let Ok(msg) = conn.recv().await {
                if let PeerMessage::Request {
                    index: 0,
                    begin,
                    length,
                } = msg
                {
                    let start = begin as usize;
                    let end = start + (length as usize);
                    conn.send(&PeerMessage::Piece {
                        index: 0,
                        begin,
                        block: seeder_payload[start..end].to_vec(),
                    })
                    .await
                    .unwrap();
                }
            }
        });

        let tmp_dir =
            std::env::temp_dir().join(format!("peercraft-utp-e2e-{}", info_hash.to_hex()));
        let _ = fs::remove_dir_all(&tmp_dir);

        let engine = TorrentEngine::spawn(0);
        let engine_utp_addr = engine
            .utp_listen_addr()
            .expect("engine should bind BEP 29 uTP listener");
        let mut events = engine.subscribe_events();
        let mut snaps = engine.snapshots();
        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        let mut saw_utp_outbound_log = false;
        let mut saw_utp_peer_snapshot = false;
        timeout(Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    Ok(ev) = events.recv() => {
                        match ev {
                            EngineEvent::Log { info_hash: Some(ih), message }
                                if ih == info_hash && message.contains("[utp] connected to") =>
                            {
                                saw_utp_outbound_log = true;
                            }
                            EngineEvent::StatusChanged {
                                info_hash: ih,
                                status: TorrentStatus::Seeding,
                            } if ih == info_hash => break,
                            _ => {}
                        }
                    }
                    Ok(()) = snaps.changed() => {
                        let snap = snaps.borrow().clone();
                        if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                            if t.peers.iter().any(|p| p.transport == "uTP") {
                                saw_utp_peer_snapshot = true;
                            }
                        }
                    }
                }
            }
        })
        .await
        .expect("engine should download piece directly over uTP");

        assert!(saw_utp_outbound_log, "expected [utp] outbound connect log");
        assert!(
            saw_utp_peer_snapshot,
            "expected connected peer snapshot with transport == \"uTP\""
        );
        assert_eq!(fs::read(tmp_dir.join("utp_pure.bin")).unwrap(), payload);

        // Now test inbound uTP seeding: a remote uTP leecher dials engine's UDP uTP port.
        let (leecher_mux, _leecher_rx) = UtpMux::bind("127.0.0.1:0").await.unwrap();
        let target_utp = SocketAddr::from(([127, 0, 0, 1], engine_utp_addr.port()));
        let mut leecher_conn = PeerConnection::connect_utp(
            &leecher_mux,
            target_utp,
            info_hash,
            *b"-qB4650-UTPLEECH0001",
            Duration::from_secs(3),
        )
        .await
        .expect("inbound uTP handshake with seeding engine should succeed");
        assert_eq!(leecher_conn.transport_kind(), "uTP");

        // Receive Bitfield and send Interested -> Unchoke -> Request -> Piece over uTP.
        let bf_msg = timeout(Duration::from_secs(3), leecher_conn.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(bf_msg, PeerMessage::Bitfield(_)));
        leecher_conn.send(&PeerMessage::Interested).await.unwrap();
        let unchoke = timeout(Duration::from_secs(3), async {
            loop {
                match leecher_conn.recv().await.unwrap() {
                    PeerMessage::Extended { .. } => continue,
                    other => break other,
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(unchoke, PeerMessage::Unchoke);

        leecher_conn
            .send(&PeerMessage::Request {
                index: 0,
                begin: 0,
                length: piece_len as u32,
            })
            .await
            .unwrap();
        let piece_msg = timeout(Duration::from_secs(3), leecher_conn.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            piece_msg,
            PeerMessage::Piece {
                index: 0,
                begin: 0,
                block: payload.clone(),
            }
        );

        let mut saw_utp_inbound_log = false;
        let _ = timeout(Duration::from_millis(500), async {
            while let Ok(ev) = events.recv().await {
                if let EngineEvent::Log {
                    info_hash: Some(ih),
                    message,
                } = ev
                {
                    if ih == info_hash && message.contains("[utp] accepted inbound peer") {
                        saw_utp_inbound_log = true;
                        break;
                    }
                }
            }
        })
        .await;
        assert!(saw_utp_inbound_log, "expected [utp] inbound accept log");

        leecher_mux.shutdown();
        seeder_mux.shutdown();
        engine.send(EngineCommand::Shutdown).await.unwrap();
        tracker_task.abort();
        seeder_task.abort();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn pipeline_depth_clamps_proportionally_to_rate_limit_and_peer_count() {
        // Unlimited (`0`) uses full default pipeline depth.
        assert_eq!(compute_pipeline_depth(0, 1), PIPELINE_DEPTH);
        assert_eq!(compute_pipeline_depth(0, 8), PIPELINE_DEPTH);

        // 200 KiB/s across 2 peers => 204_800 / (2 * 16_384) = 6 blocks per peer.
        assert_eq!(compute_pipeline_depth(200 * 1024, 2), 6);
        // 200 KiB/s across 1 peer => 12 blocks; across 4 peers => 3 blocks.
        assert_eq!(compute_pipeline_depth(200 * 1024, 1), 12);
        assert_eq!(compute_pipeline_depth(200 * 1024, 4), 3);

        // Very low caps clamp to at least 1 block so downloads never stall.
        assert_eq!(compute_pipeline_depth(8 * 1024, 1), 1);
        assert_eq!(compute_pipeline_depth(200 * 1024, 32), 1);

        // High caps clamp at PIPELINE_DEPTH.
        assert_eq!(compute_pipeline_depth(50 * 1024 * 1024, 2), PIPELINE_DEPTH);
    }

    #[tokio::test]
    async fn download_rate_limit_throttles_fast_localhost_transfer_and_unthrottles_immediately() {
        // 16 pieces x 64 KiB = 1 MiB total payload over fast localhost uTP.
        let piece_len = 64 * 1024usize;
        let num_pieces = 16usize;
        let total_len = piece_len * num_pieces;
        let payload: Vec<u8> = (0..total_len)
            .map(|i| ((i * 31 + 17) % 251) as u8)
            .collect();

        let mut pieces_hashes = Vec::with_capacity(num_pieces * 20);
        for p in 0..num_pieces {
            let chunk = &payload[p * piece_len..(p + 1) * piece_len];
            pieces_hashes.extend_from_slice(&bt_core::sha1(chunk));
        }

        let tracker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_addr = tracker_listener.local_addr().unwrap();

        // Fast localhost uTP seeder (verifies rate limiting works identically over BEP 29 uTP).
        let (seeder_mux, mut seeder_accept_rx) = UtpMux::bind("127.0.0.1:0").await.unwrap();
        let seeder_addr = seeder_mux.local_addr();

        let mut info = BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(total_len as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"throttled_1mib.bin".to_vec()),
        );
        info.insert(
            b"piece length".to_vec(),
            BencodeValue::Int(piece_len as i64),
        );
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(pieces_hashes));
        let mut root = BTreeMap::new();
        root.insert(
            b"announce".to_vec(),
            BencodeValue::Bytes(format!("http://{tracker_addr}/announce").into_bytes()),
        );
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let torrent_bytes = BencodeValue::Dict(root).encode();
        let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
        let info_hash = meta.info_hash;

        let tracker_task = tokio::spawn(async move {
            for _ in 0..2 {
                let Ok((mut sock, _)) = tracker_listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let SocketAddr::V4(v4) = seeder_addr else {
                    panic!("expected ipv4");
                };
                let mut compact = Vec::with_capacity(6);
                compact.extend_from_slice(&v4.ip().octets());
                compact.extend_from_slice(&v4.port().to_be_bytes());
                let mut dict = BTreeMap::new();
                dict.insert(b"interval".to_vec(), BencodeValue::Int(60));
                dict.insert(b"peers".to_vec(), BencodeValue::Bytes(compact));
                let body = BencodeValue::Dict(dict).encode();
                let resp = format!("HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.write_all(&body).await;
            }
        });

        let seeder_payload = payload.clone();
        let seeder_task = tokio::spawn(async move {
            let utp_stream = seeder_accept_rx.recv().await.expect("uTP inbound stream");
            let mut conn = PeerConnection::accept_stream(
                PeerStream::Utp(utp_stream),
                info_hash,
                *b"-PC0001-FASTUTP00001",
            )
            .await
            .unwrap();
            let mut bf = Bitfield::new(num_pieces);
            for p in 0..num_pieces {
                bf.set_piece(p);
            }
            conn.send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
                .await
                .unwrap();
            conn.send(&PeerMessage::Unchoke).await.unwrap();
            while let Ok(msg) = conn.recv().await {
                if let PeerMessage::Request {
                    index,
                    begin,
                    length,
                } = msg
                {
                    let start = (index as usize) * piece_len + (begin as usize);
                    let end = start + (length as usize);
                    conn.send(&PeerMessage::Piece {
                        index,
                        begin,
                        block: seeder_payload[start..end].to_vec(),
                    })
                    .await
                    .unwrap();
                }
            }
        });

        let tmp_dir =
            std::env::temp_dir().join(format!("peercraft-ratelimit-{}", info_hash.to_hex()));
        let _ = fs::remove_dir_all(&tmp_dir);

        let engine = TorrentEngine::spawn(0);
        let mut events = engine.subscribe_events();

        // Phase 1: Apply 200 kB/s (204,800 B/s) download cap before adding torrent
        // (enforcing limits on loopback peer via `limit_local_peer_bandwidth: true`).
        let throttled_settings = EngineSettings {
            max_download_kbps: 200,
            limit_local_peer_bandwidth: true,
            ..EngineSettings::default()
        };
        engine
            .send(EngineCommand::UpdateSettings(Box::new(throttled_settings)))
            .await
            .unwrap();
        // Wait for settings log confirmation so limiter is active before download starts.
        timeout(Duration::from_secs(2), async {
            while let Ok(ev) = events.recv().await {
                if let EngineEvent::Log { message, .. } = ev {
                    if message.contains("down: 200 kB/s") {
                        break;
                    }
                }
            }
        })
        .await
        .expect("settings update should be logged");

        let started_at = Instant::now();
        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        // Measure steady-state rate between piece 2 (128 KiB, after initial 50 KiB burst)
        // and piece 8 (512 KiB) => 384 KiB at 200 KiB/s should take ~1.92s (~200 KiB/s +/- 20%).
        let mut verified = 0usize;
        let mut piece2_at: Option<Instant> = None;
        let mut piece8_at: Option<Instant> = None;
        timeout(Duration::from_secs(10), async {
            while let Ok(ev) = events.recv().await {
                if let EngineEvent::PieceVerified { info_hash: ih, .. } = ev {
                    if ih == info_hash {
                        verified += 1;
                        if verified == 2 {
                            piece2_at = Some(Instant::now());
                        } else if verified == 8 {
                            piece8_at = Some(Instant::now());
                            break;
                        }
                    }
                }
            }
        })
        .await
        .expect("first 8 pieces should verify under 200 kB/s cap");

        let t2 = piece2_at.expect("piece 2 timestamp");
        let t8 = piece8_at.expect("piece 8 timestamp");
        let steady_elapsed = t8.saturating_duration_since(t2).as_secs_f64();
        let steady_bytes = (6 * piece_len) as f64;
        let steady_kbps = (steady_bytes / steady_elapsed) / 1024.0;
        assert!(
            (160.0..=240.0).contains(&steady_kbps),
            "expected steady throttled download near 200 kB/s (+/-20%), got {steady_kbps:.1} kB/s ({steady_elapsed:.3}s for 384 KiB)"
        );
        // Also confirm total time for first 512 KiB wasn't a huge unthrottled burst.
        let total_first_half = t8.saturating_duration_since(started_at).as_secs_f64();
        assert!(
            total_first_half >= 1.9,
            "first 512 KiB finished too fast ({total_first_half:.3}s), indicating burst overshoot"
        );

        // Phase 2: Switch limit live back to 0 (unlimited) without pause/resume.
        let unthrottled_at = Instant::now();
        let unlimited_settings = EngineSettings {
            max_download_kbps: 0,
            ..EngineSettings::default()
        };
        engine
            .send(EngineCommand::UpdateSettings(Box::new(unlimited_settings)))
            .await
            .unwrap();

        timeout(Duration::from_secs(5), async {
            while let Ok(ev) = events.recv().await {
                if let EngineEvent::StatusChanged {
                    info_hash: ih,
                    status: TorrentStatus::Seeding,
                } = ev
                {
                    if ih == info_hash {
                        break;
                    }
                }
            }
        })
        .await
        .expect("remaining 8 pieces should finish quickly after unthrottling");

        let unthrottled_elapsed = unthrottled_at.elapsed();
        // Remaining 512 KiB would take ~2.56s at 200 kB/s; unthrottled localhost must finish well under 1.2s.
        assert!(
            unthrottled_elapsed < Duration::from_millis(1_200),
            "switching download cap back to 0 should unthrottle immediately, took {unthrottled_elapsed:?}"
        );
        assert_eq!(
            fs::read(tmp_dir.join("throttled_1mib.bin")).unwrap(),
            payload
        );

        seeder_mux.shutdown();
        engine.send(EngineCommand::Shutdown).await.unwrap();
        tracker_task.abort();
        seeder_task.abort();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn sub_piece_payload_metering_reports_continuous_rate_and_rolls_back_on_hash_mismatch() {
        // 2 MiB single piece (128 x 16 KiB blocks).
        let piece_len = 2 * 1024 * 1024usize;
        let mut info = std::collections::BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(piece_len as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"large_piece.bin".to_vec()),
        );
        info.insert(
            b"piece length".to_vec(),
            BencodeValue::Int(piece_len as i64),
        );
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(vec![0xAA; 20]));
        let mut root = std::collections::BTreeMap::new();
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let meta = Metainfo::from_bytes(&BencodeValue::Dict(root).encode()).unwrap();
        let info_hash = meta.info_hash;

        let (lsd_tx, _lsd_rx) = mpsc::channel(8);
        let (local_limit_tx, _) = watch::channel(false);
        let (transport_mode_tx, _) = watch::channel(TransportMode::PreferUtp);
        let traffic = Arc::new(EngineTraffic::new());
        let res = EngineResources {
            global_conns: Arc::new(AtomicUsize::new(0)),
            tracker_sem: Arc::new(Semaphore::new(4)),
            dead_trackers: Arc::new(Mutex::new(HashMap::new())),
            bad_peer_cooldowns: Arc::new(Mutex::new(HashMap::new())),
            down_limiter: TokenBucketLimiter::new(0),
            up_limiter: TokenBucketLimiter::new(0),
            local_limit_tx: Arc::new(local_limit_tx),
            transport_mode_tx: Arc::new(transport_mode_tx),
            traffic: Arc::clone(&traffic),
            lsd_announce_tx: lsd_tx,
            utp_mux: None,
            observed_external_ips: Arc::new(Mutex::new(HashSet::new())),
            listen_port: 0,
            listen_port_v6: None,
            proxy: Arc::new(Mutex::new(None)),
            geoip: Arc::new(GeoIpResolver::empty()),
        };
        let shared = build_shared_state(
            meta,
            Path::new("/tmp"),
            TorrentPriority::Normal,
            false,
            TorrentStatus::Downloading,
            TorrentStatus::Downloading,
            &[FilePriority::Normal],
            true,
            res,
        );
        let dht: SharedDht = Arc::new(Mutex::new(None));
        let peer_addr: SocketAddr = "198.51.100.25:51413".parse().unwrap();

        {
            let mut st = lock_state(&shared);
            st.peers.insert(
                peer_addr,
                PeerSnapshot {
                    addr: peer_addr.to_string(),
                    country: "US".to_owned(),
                    client: "PeerCraft".to_owned(),
                    transport: "uTP".to_owned(),
                    progress: 1.0,
                    download_rate_bps: 0,
                    upload_rate_bps: 0,
                },
            );

            // Stream 12 blocks (192 KiB) of the 2 MiB piece BEFORE piece verification finishes.
            let block_len = DEFAULT_BLOCK_SIZE as u64;
            for _ in 0..12 {
                st.record_accepted_block_down(info_hash, 0, peer_addr, block_len);
            }
            let expected_unverified = 12 * block_len;
            assert_eq!(st.unverified_down_bytes, expected_unverified);

            let now_ms = st.now_ms();
            let torrent_rate = st.down_speed.rate_bps(now_ms);
            let peer_rate = st.peers.get(&peer_addr).unwrap().download_rate_bps;
            let engine_snap = traffic.sample(&dht);

            // Continuous sub-piece metering must already report non-zero payload rate
            // across torrent row, peer row, and engine Speed graph (with zero bogus overhead).
            let expected_rate = expected_unverified * 1_000 / SPEED_WINDOW_MS;
            assert_eq!(torrent_rate, expected_rate);
            assert_eq!(peer_rate, expected_rate);
            assert_eq!(engine_snap.payload_down_rate_bps, expected_rate);
            assert_eq!(engine_snap.overhead_down_rate_bps, 0);
            assert_eq!(engine_snap.payload_down_bytes, 0);

            // If SHA-1 fails on piece 0, rollback clears unverified_down_bytes, zeroes payload
            // rates, and moves the rejected bytes into download overhead.
            st.rollback_unverified_piece_down(info_hash, 0, peer_addr, expected_unverified);
            assert_eq!(st.unverified_down_bytes, 0);
            let now_after_rollback = st.now_ms();
            assert_eq!(st.down_speed.rate_bps(now_after_rollback), 0);
            assert_eq!(st.peers.get(&peer_addr).unwrap().download_rate_bps, 0);
            let after_rollback = traffic.sample(&dht);
            assert_eq!(after_rollback.payload_down_rate_bps, 0);
            assert_eq!(after_rollback.payload_down_bytes, 0);
            assert_eq!(after_rollback.overhead_down_bytes, expected_unverified);
            assert_eq!(after_rollback.overhead_down_rate_bps, expected_rate);

            // On retry: stream blocks and commit SHA-1 success -> no rate jump/double-count!
            for _ in 0..12 {
                st.record_accepted_block_down(info_hash, 0, peer_addr, block_len);
            }
            let now_before_commit = st.now_ms();
            let rate_before_commit = st.down_speed.rate_bps(now_before_commit);
            st.unverified_down_bytes = st.unverified_down_bytes.saturating_sub(expected_unverified);
            st.traffic.commit_verified_piece_down(expected_unverified);
            let now_after_commit = st.now_ms();
            let rate_after_commit = st.down_speed.rate_bps(now_after_commit);
            assert_eq!(st.unverified_down_bytes, 0);
            assert_eq!(rate_after_commit, rate_before_commit);
            let after_commit = traffic.sample(&dht);
            assert_eq!(after_commit.payload_down_bytes, expected_unverified);
            assert_eq!(after_commit.payload_down_rate_bps, expected_rate);
        }
    }

    #[test]
    fn block_level_endgame_shared_assembly_cancels_and_discards_duplicates_to_overhead() {
        let piece_len = 65_536usize; // 4 x 16 KiB blocks
        let payload: Vec<u8> = (0..piece_len).map(|i| ((i * 31 + 7) % 251) as u8).collect();
        let mut info = std::collections::BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"endgame_unit.bin".to_vec()),
        );
        info.insert(
            b"piece length".to_vec(),
            BencodeValue::Int(piece_len as i64),
        );
        info.insert(
            b"pieces".to_vec(),
            BencodeValue::Bytes(bt_core::sha1(&payload).to_vec()),
        );
        let mut root = std::collections::BTreeMap::new();
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let meta = Metainfo::from_bytes(&BencodeValue::Dict(root).encode()).unwrap();
        let info_hash = meta.info_hash;

        let tmp_dir = std::env::temp_dir().join(format!(
            "peercraft_endgame_unit_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        fs::create_dir_all(&tmp_dir).unwrap();

        let (lsd_tx, _lsd_rx) = mpsc::channel(8);
        let (local_limit_tx, _) = watch::channel(false);
        let (transport_mode_tx, _) = watch::channel(TransportMode::PreferUtp);
        let traffic = Arc::new(EngineTraffic::new());
        let dht: SharedDht = Arc::new(Mutex::new(None));
        let res = EngineResources {
            global_conns: Arc::new(AtomicUsize::new(0)),
            tracker_sem: Arc::new(Semaphore::new(4)),
            dead_trackers: Arc::new(Mutex::new(HashMap::new())),
            bad_peer_cooldowns: Arc::new(Mutex::new(HashMap::new())),
            down_limiter: TokenBucketLimiter::new(0),
            up_limiter: TokenBucketLimiter::new(0),
            local_limit_tx: Arc::new(local_limit_tx),
            transport_mode_tx: Arc::new(transport_mode_tx),
            traffic: Arc::clone(&traffic),
            lsd_announce_tx: lsd_tx,
            utp_mux: None,
            observed_external_ips: Arc::new(Mutex::new(HashSet::new())),
            listen_port: 0,
            listen_port_v6: None,
            proxy: Arc::new(Mutex::new(None)),
            geoip: Arc::new(GeoIpResolver::empty()),
        };
        let shared = build_shared_state(
            meta,
            &tmp_dir,
            TorrentPriority::Normal,
            false,
            TorrentStatus::Downloading,
            TorrentStatus::Downloading,
            &[FilePriority::Normal],
            true,
            res,
        );

        let peer_slow: SocketAddr = "127.0.0.1:41001".parse().unwrap();
        let peer_fast: SocketAddr = "127.0.0.1:41002".parse().unwrap();
        let mut peer_bf = Bitfield::new(1);
        peer_bf.set_piece(0);
        let empty_failed = HashSet::new();

        let mut st = lock_state(&shared);
        // 4 remaining blocks <= ENDGAME_BLOCK_THRESHOLD -> already eligible for endgame.
        assert_eq!(st.remaining_unverified_blocks(), 4);
        assert!(st.is_in_endgame());

        // Slow peer joins piece 0 and delivers block 0.
        let mut slow_joined = st
            .pick_and_join_piece_for_peer(peer_slow, &peer_bf, &empty_failed)
            .expect("slow peer joins piece 0");
        assert_eq!(slow_joined.piece_idx, 0);
        assert_eq!(slow_joined.initial_done, vec![false, false, false, false]);

        let out0 = st.accept_active_block_and_maybe_verify(
            info_hash,
            0,
            slow_joined.attempt_id,
            0,
            &payload[0..16_384],
            peer_slow,
        );
        assert!(matches!(
            out0,
            BlockAcceptOutcome::Accepted { block_index: 0 }
        ));
        assert_eq!(st.remaining_unverified_blocks(), 3);
        assert_eq!(st.unverified_down_bytes, 16_384);

        // Drain slow peer's own block-0 event.
        assert_eq!(
            slow_joined.block_event_rx.try_recv().unwrap(),
            BlockEvent::Received {
                piece_index: 0,
                attempt_id: slow_joined.attempt_id,
                begin: 0,
                length: 16_384,
            }
        );

        // Fast peer joins piece 0 in endgame -> sees block 0 already received!
        let fast_joined = st
            .pick_and_join_piece_for_peer(peer_fast, &peer_bf, &empty_failed)
            .expect("fast peer joins piece 0 in endgame");
        assert_eq!(fast_joined.attempt_id, slow_joined.attempt_id);
        assert_eq!(fast_joined.initial_done, vec![true, false, false, false]);

        // Fast peer delivers block 1 -> slow peer immediately receives BlockEvent::Received to Cancel it.
        let out1 = st.accept_active_block_and_maybe_verify(
            info_hash,
            0,
            fast_joined.attempt_id,
            16_384,
            &payload[16_384..32_768],
            peer_fast,
        );
        assert!(matches!(
            out1,
            BlockAcceptOutcome::Accepted { block_index: 1 }
        ));
        assert_eq!(
            slow_joined.block_event_rx.try_recv().unwrap(),
            BlockEvent::Received {
                piece_index: 0,
                attempt_id: slow_joined.attempt_id,
                begin: 16_384,
                length: 16_384,
            }
        );
        assert_eq!(st.unverified_down_bytes, 32_768);

        // Late duplicate block 1 from slow peer -> discarded to wire overhead, NOT double-counted!
        let dup1 = st.accept_active_block_and_maybe_verify(
            info_hash,
            0,
            slow_joined.attempt_id,
            16_384,
            &payload[16_384..32_768],
            peer_slow,
        );
        assert!(matches!(
            dup1,
            BlockAcceptOutcome::DuplicateOrStale {
                block_index: Some(1),
                attempt_still_active: true,
            }
        ));
        assert_eq!(st.unverified_down_bytes, 32_768);
        let snap_mid = traffic.sample(&dht);
        assert_eq!(snap_mid.overhead_down_bytes, 16_384);
        assert_eq!(snap_mid.payload_down_bytes, 0);

        // Fast peer delivers blocks 2 and 3 -> verifies SHA-1 and commits exact 64 KiB payload!
        let out2 = st.accept_active_block_and_maybe_verify(
            info_hash,
            0,
            fast_joined.attempt_id,
            32_768,
            &payload[32_768..49_152],
            peer_fast,
        );
        assert!(matches!(
            out2,
            BlockAcceptOutcome::Accepted { block_index: 2 }
        ));

        let out3 = st.accept_active_block_and_maybe_verify(
            info_hash,
            0,
            fast_joined.attempt_id,
            49_152,
            &payload[49_152..65_536],
            peer_fast,
        );
        assert!(matches!(
            out3,
            BlockAcceptOutcome::PieceVerified {
                new_status: TorrentStatus::Seeding,
                completed_info: Some(_),
            }
        ));
        assert!(st.our_bitfield.has_piece(0));
        assert!(!st.is_in_endgame());
        assert_eq!(st.remaining_unverified_blocks(), 0);
        assert_eq!(st.unverified_down_bytes, 0);
        assert_eq!(st.downloaded_bytes, piece_len as u64);

        // Late duplicate block 3 arriving after verification -> discarded to overhead; verified payload stays exact.
        let dup3 = st.accept_active_block_and_maybe_verify(
            info_hash,
            0,
            slow_joined.attempt_id,
            49_152,
            &payload[49_152..65_536],
            peer_slow,
        );
        assert!(matches!(
            dup3,
            BlockAcceptOutcome::DuplicateOrStale {
                block_index: None,
                attempt_still_active: false,
            }
        ));
        let snap_final = traffic.sample(&dht);
        assert_eq!(snap_final.payload_down_bytes, piece_len as u64);
        assert_eq!(snap_final.overhead_down_bytes, 32_768);
        assert_eq!(fs::read(tmp_dir.join("endgame_unit.bin")).unwrap(), payload);

        drop(st);
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn streaming_cursor_races_slow_or_blocking_frontier_and_auto_advances_on_verify() {
        // 12 pieces x 32 KiB = 24 blocks -> well above ENDGAME_BLOCK_THRESHOLD (32) when using 64 KiB (4 blocks/piece -> 48 blocks).
        let piece_len = 65_536usize;
        let num_pieces = 12usize;
        let payload: Vec<u8> = (0..(piece_len * num_pieces))
            .map(|i| ((i * 29 + 7) % 251) as u8)
            .collect();
        let mut pieces_hashes = Vec::with_capacity(num_pieces * 20);
        for chunk in payload.chunks(piece_len) {
            pieces_hashes.extend_from_slice(&bt_core::sha1(chunk));
        }

        let mut info = std::collections::BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"stream_race_unit.mp4".to_vec()),
        );
        info.insert(
            b"piece length".to_vec(),
            BencodeValue::Int(piece_len as i64),
        );
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(pieces_hashes));
        let mut root = std::collections::BTreeMap::new();
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let meta = Metainfo::from_bytes(&BencodeValue::Dict(root).encode()).unwrap();
        let info_hash = meta.info_hash;

        let tmp_dir = std::env::temp_dir().join(format!(
            "peercraft_stream_race_unit_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        fs::create_dir_all(&tmp_dir).unwrap();

        let (lsd_tx, _lsd_rx) = mpsc::channel(8);
        let (local_limit_tx, _) = watch::channel(false);
        let (transport_mode_tx, _) = watch::channel(TransportMode::PreferUtp);
        let res = EngineResources {
            global_conns: Arc::new(AtomicUsize::new(0)),
            tracker_sem: Arc::new(Semaphore::new(4)),
            dead_trackers: Arc::new(Mutex::new(HashMap::new())),
            bad_peer_cooldowns: Arc::new(Mutex::new(HashMap::new())),
            down_limiter: TokenBucketLimiter::new(0),
            up_limiter: TokenBucketLimiter::new(0),
            local_limit_tx: Arc::new(local_limit_tx),
            transport_mode_tx: Arc::new(transport_mode_tx),
            traffic: Arc::new(EngineTraffic::new()),
            lsd_announce_tx: lsd_tx,
            utp_mux: None,
            observed_external_ips: Arc::new(Mutex::new(HashSet::new())),
            listen_port: 0,
            listen_port_v6: None,
            proxy: Arc::new(Mutex::new(None)),
            geoip: Arc::new(GeoIpResolver::empty()),
        };
        let shared = build_shared_state(
            meta,
            &tmp_dir,
            TorrentPriority::Normal,
            false,
            TorrentStatus::Downloading,
            TorrentStatus::Downloading,
            &[FilePriority::Normal],
            true,
            res,
        );

        let peer1: SocketAddr = "127.0.0.1:42001".parse().unwrap();
        let peer2: SocketAddr = "127.0.0.1:42002".parse().unwrap();
        let peer3: SocketAddr = "127.0.0.1:42003".parse().unwrap();
        let peer4: SocketAddr = "127.0.0.1:42004".parse().unwrap();
        let mut peer_bf = Bitfield::new(num_pieces);
        for p in 0..num_pieces {
            peer_bf.set_piece(p);
        }
        let empty_failed = HashSet::new();

        let mut st = lock_state(&shared);
        assert!(!st.is_in_endgame());
        st.stream_cursor = Some(StreamCursor {
            file_index: 0,
            file_first_piece: 0,
            file_last_piece: (num_pieces - 1) as u32,
            start_piece: 0,
            window_pieces: 4,
            head_pieces: vec![0, 1],
            tail_pieces: vec![11],
        });
        let mut prio_rx = st.priority_tx.subscribe();
        let _ = prio_rx.borrow_and_update();

        // Peer 1 claims start_piece (0). Because it is fresh and not blocking, Peer 2 moves on to head piece 1.
        let mut p1 = st
            .pick_and_join_piece_for_peer(peer1, &peer_bf, &empty_failed)
            .expect("peer1 joins piece 0");
        assert_eq!(p1.piece_idx, 0);

        let p2 = st
            .pick_and_join_piece_for_peer(peer2, &peer_bf, &empty_failed)
            .expect("peer2 claims piece 1");
        assert_eq!(p2.piece_idx, 1);

        // Simulate slow peer1 holding piece 0 beyond STREAM_CURSOR_RACE_THRESHOLD -> peer3 races piece 0!
        st.active_pieces
            .get_mut(&0)
            .expect("active piece 0")
            .started_at = Instant::now() - STREAM_CURSOR_RACE_THRESHOLD - Duration::from_millis(50);

        let p3 = st
            .pick_and_join_piece_for_peer(peer3, &peer_bf, &empty_failed)
            .expect("peer3 races slow cursor piece 0");
        assert_eq!(p3.piece_idx, 0);
        assert_eq!(p3.attempt_id, p1.attempt_id);
        assert_eq!(st.active_pieces.get(&0).unwrap().active_workers, 2);

        // Third racer (peer4) brings piece 0 to STREAM_CURSOR_MAX_RACE_WORKERS (3);
        // any further peer then picks the next urgent piece (tail 11) instead of piling on piece 0.
        let p4 = st
            .pick_and_join_piece_for_peer(peer4, &peer_bf, &empty_failed)
            .expect("peer4 joins piece 0 race");
        assert_eq!(p4.piece_idx, 0);
        assert_eq!(st.active_pieces.get(&0).unwrap().active_workers, 3);

        let peer5: SocketAddr = "127.0.0.1:42005".parse().unwrap();
        let p5 = st
            .pick_and_join_piece_for_peer(peer5, &peer_bf, &empty_failed)
            .expect("peer5 moves on to next urgent piece once max racers reached");
        assert_eq!(p5.piece_idx, 11);

        // Pre-verify pieces 1 and 2 so when piece 0 verifies, cursor auto-advances past 0..=2 straight to 3!
        st.our_bitfield.set_piece(1);
        st.our_bitfield.set_piece(2);

        // Fast racer (peer3) delivers all 4 blocks of piece 0 -> peer1 receives BlockEvent::Received to cancel duplicates.
        for b in 0..4usize {
            let begin = (b * 16_384) as u32;
            let end = begin as usize + 16_384;
            let out = st.accept_active_block_and_maybe_verify(
                info_hash,
                0,
                p3.attempt_id,
                begin,
                &payload[begin as usize..end],
                peer3,
            );
            if b < 3 {
                assert!(matches!(out, BlockAcceptOutcome::Accepted { .. }));
            } else {
                assert!(matches!(out, BlockAcceptOutcome::PieceVerified { .. }));
            }
            assert_eq!(
                p1.block_event_rx.try_recv().unwrap(),
                BlockEvent::Received {
                    piece_index: 0,
                    attempt_id: p1.attempt_id,
                    begin,
                    length: 16_384,
                }
            );
        }

        // Cursor must have auto-advanced past contiguous verified prefix (0, 1, 2) -> start_piece == 3,
        // and priority_tx must have incremented!
        assert_eq!(st.stream_cursor.as_ref().unwrap().start_piece, 3);
        assert!(prio_rx.has_changed().unwrap());

        // Marking piece 3 as actively blocking playback allows immediate racing even at t = 0.
        let p3_first = st
            .pick_and_join_piece_for_peer(peer1, &peer_bf, &empty_failed)
            .expect("peer1 claims piece 3");
        assert_eq!(p3_first.piece_idx, 3);
        st.stream_blocked_pieces.insert(3, 1);
        let p3_racer = st
            .pick_and_join_piece_for_peer(peer2, &peer_bf, &empty_failed)
            .expect("peer2 immediately races playback-blocking piece 3");
        assert_eq!(p3_racer.piece_idx, 3);
        assert_eq!(p3_racer.attempt_id, p3_first.attempt_id);

        drop(st);
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn lsd_discovered_peer_is_marked_local_and_respects_limit_local_peer_bandwidth() {
        let mut info = std::collections::BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(65_536));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"lsd_local_bw.bin".to_vec()),
        );
        info.insert(b"piece length".to_vec(), BencodeValue::Int(65_536));
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(vec![0x11; 20]));
        let mut root = std::collections::BTreeMap::new();
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let meta = Metainfo::from_bytes(&BencodeValue::Dict(root).encode()).unwrap();

        let (lsd_tx, _lsd_rx) = mpsc::channel(8);
        let (local_limit_tx, _) = watch::channel(false);
        let (transport_mode_tx, _) = watch::channel(TransportMode::PreferUtp);
        let res = EngineResources {
            global_conns: Arc::new(AtomicUsize::new(0)),
            tracker_sem: Arc::new(Semaphore::new(4)),
            dead_trackers: Arc::new(Mutex::new(HashMap::new())),
            bad_peer_cooldowns: Arc::new(Mutex::new(HashMap::new())),
            down_limiter: TokenBucketLimiter::new(32 * 1024),
            up_limiter: TokenBucketLimiter::new(32 * 1024),
            local_limit_tx: Arc::new(local_limit_tx),
            transport_mode_tx: Arc::new(transport_mode_tx),
            traffic: Arc::new(EngineTraffic::new()),
            lsd_announce_tx: lsd_tx,
            utp_mux: None,
            observed_external_ips: Arc::new(Mutex::new(HashSet::new())),
            listen_port: 0,
            listen_port_v6: None,
            proxy: Arc::new(Mutex::new(None)),
            geoip: Arc::new(GeoIpResolver::empty()),
        };
        let shared = build_shared_state(
            meta.clone(),
            Path::new("/tmp"),
            TorrentPriority::Normal,
            false,
            TorrentStatus::Downloading,
            TorrentStatus::Downloading,
            &[FilePriority::Normal],
            true,
            res,
        );

        let registry: SharedRegistry = Arc::new(Mutex::new(HashMap::new()));
        lock_registry(&registry).insert(meta.info_hash, Arc::clone(&shared));
        let banned: BannedIps = Arc::new(Mutex::new(HashSet::new()));
        let settings: SharedSettings = Arc::new(Mutex::new(EngineSettings {
            enable_lpd: true,
            limit_local_peer_bandwidth: false,
            ..EngineSettings::default()
        }));
        let (event_tx, _event_rx) = broadcast::channel(16);

        let lsd_peer: SocketAddr = "198.51.100.42:51413".parse().unwrap();
        let lsd_peer_inbound: SocketAddr = "198.51.100.42:60123".parse().unwrap();
        let remote_peer: SocketAddr = "198.51.100.99:51413".parse().unwrap();
        let loopback_peer: SocketAddr = "127.0.0.1:51413".parse().unwrap();

        // Before LSD announcement, public IP is remote.
        assert!(!lock_state(&shared).is_local_peer(lsd_peer));
        assert!(should_apply_global_limit(&shared, &settings, lsd_peer));
        assert!(!should_apply_global_limit(
            &shared,
            &settings,
            loopback_peer
        ));
        assert_eq!(
            effective_pipeline_depth(&shared, &settings, loopback_peer),
            PIPELINE_DEPTH
        );

        // Dispatch BEP 14 LSD announcement from `198.51.100.42:51413`.
        let ann = LsdAnnouncement {
            peer_addr: lsd_peer,
            port: lsd_peer.port(),
            info_hashes: vec![meta.info_hash],
            cookie: Some("local-bw-test".to_owned()),
        };
        assert_eq!(
            dispatch_lsd_announcement(&ann, &registry, &banned, &settings, &event_tx),
            1
        );

        // Now both the announced port and any inbound port from that IP are treated as local.
        assert!(lock_state(&shared).is_local_peer(lsd_peer));
        assert!(lock_state(&shared).is_local_peer(lsd_peer_inbound));
        assert!(!lock_state(&shared).is_local_peer(remote_peer));

        // With `limit_local_peer_bandwidth = false`, LSD peer bypasses global cap & pipeline clamp.
        assert!(!should_apply_global_limit(&shared, &settings, lsd_peer));
        assert!(!should_apply_global_limit(
            &shared,
            &settings,
            lsd_peer_inbound
        ));
        assert!(should_apply_global_limit(&shared, &settings, remote_peer));
        assert_eq!(
            effective_pipeline_depth(&shared, &settings, lsd_peer),
            PIPELINE_DEPTH
        );
        assert!(effective_pipeline_depth(&shared, &settings, remote_peer) < PIPELINE_DEPTH);

        // Flipping `limit_local_peer_bandwidth = true` enforces global limit on local & LSD peers.
        lock_settings(&settings).limit_local_peer_bandwidth = true;
        assert!(should_apply_global_limit(&shared, &settings, lsd_peer));
        assert!(should_apply_global_limit(&shared, &settings, loopback_peer));
        assert!(effective_pipeline_depth(&shared, &settings, lsd_peer) < PIPELINE_DEPTH);
    }

    async fn test_holepunch_state(
        listen_port: u16,
    ) -> (
        Arc<Mutex<SharedDownloadState>>,
        SharedSettings,
        BannedIps,
        broadcast::Sender<EngineEvent>,
        InfoHash,
        u16,
    ) {
        let mut info = std::collections::BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(65_536));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"hp_tighten.bin".to_vec()),
        );
        info.insert(b"piece length".to_vec(), BencodeValue::Int(65_536));
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(vec![0x22; 20]));
        let mut root = std::collections::BTreeMap::new();
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        let meta = Metainfo::from_bytes(&BencodeValue::Dict(root).encode()).unwrap();
        let info_hash = meta.info_hash;

        let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let (utp_mux, _accept_rx) = UtpMux::from_socket(Arc::new(udp), None, None).unwrap();
        let utp_port = utp_mux.local_addr().port();

        let (lsd_tx, _lsd_rx) = mpsc::channel(8);
        let (local_limit_tx, _) = watch::channel(false);
        let (transport_mode_tx, _) = watch::channel(TransportMode::PreferUtp);
        let res = EngineResources {
            global_conns: Arc::new(AtomicUsize::new(0)),
            tracker_sem: Arc::new(Semaphore::new(4)),
            dead_trackers: Arc::new(Mutex::new(HashMap::new())),
            bad_peer_cooldowns: Arc::new(Mutex::new(HashMap::new())),
            down_limiter: TokenBucketLimiter::new(0),
            up_limiter: TokenBucketLimiter::new(0),
            local_limit_tx: Arc::new(local_limit_tx),
            transport_mode_tx: Arc::new(transport_mode_tx),
            traffic: Arc::new(EngineTraffic::new()),
            lsd_announce_tx: lsd_tx,
            utp_mux: Some(utp_mux),
            observed_external_ips: Arc::new(Mutex::new(HashSet::new())),
            listen_port,
            listen_port_v6: None,
            proxy: Arc::new(Mutex::new(None)),
            geoip: Arc::new(GeoIpResolver::empty()),
        };
        let shared = build_shared_state(
            meta,
            Path::new("/tmp"),
            TorrentPriority::Normal,
            false,
            TorrentStatus::Downloading,
            TorrentStatus::Downloading,
            &[FilePriority::Normal],
            true,
            res,
        );
        let settings: SharedSettings = Arc::new(Mutex::new(EngineSettings {
            enable_utp: true,
            enable_pex: true,
            transport_mode: TransportMode::PreferUtp,
            ..EngineSettings::default()
        }));
        let banned: BannedIps = Arc::new(Mutex::new(HashSet::new()));
        let (event_tx, _event_rx) = broadcast::channel(64);
        (shared, settings, banned, event_tx, info_hash, utp_port)
    }

    #[tokio::test]
    async fn self_yourip_and_peer_id_endpoint_filtered_from_dialing_and_holepunch() {
        let listen_port = 51413;
        let (shared, settings, banned, event_tx, info_hash, utp_port) =
            test_holepunch_state(listen_port).await;

        let intro_addr: SocketAddr = "198.51.100.10:51413".parse().unwrap();
        let (_sid, mut intro_rx) = {
            let mut st = lock_state(&shared);
            let pair = st.register_peer_session(intro_addr);
            st.set_peer_holepunch_id(intro_addr, Some(LOCAL_UT_HOLEPUNCH_ID));
            pair
        };

        let self_v4_ip: IpAddr = "203.0.113.77".parse().unwrap();
        let self_v6_ip: IpAddr = "2001:db8::77".parse().unwrap();
        let self_v4 = SocketAddr::new(self_v4_ip, listen_port);
        let self_v4_utp = SocketAddr::new(self_v4_ip, utp_port);
        let self_v6 = SocketAddr::new(self_v6_ip, listen_port);
        let same_ip_other_port = SocketAddr::new(self_v4_ip, 60_000);
        let other_ip_same_port: SocketAddr = "198.51.100.20:51413".parse().unwrap();

        // Simulate a peer returning BEP 10 `yourip` (IPv4, then IPv6).
        let hs_v4 = ExtendedHandshake {
            ut_pex: Some(LOCAL_UT_PEX_ID),
            ut_holepunch: Some(LOCAL_UT_HOLEPUNCH_ID),
            yourip: Some(self_v4_ip),
            ..ExtendedHandshake::default()
        };
        assert!(handle_ext_handshake(intro_addr, &hs_v4.encode(), &shared).is_some());
        let hs_v6 = ExtendedHandshake {
            ut_pex: Some(LOCAL_UT_PEX_ID),
            ut_holepunch: Some(LOCAL_UT_HOLEPUNCH_ID),
            yourip: Some(self_v6_ip),
            ..ExtendedHandshake::default()
        };
        assert!(handle_ext_handshake(intro_addr, &hs_v6.encode(), &shared).is_some());

        {
            let st = lock_state(&shared);
            assert!(st.is_self_endpoint(self_v4));
            assert!(st.is_self_endpoint(self_v4_utp));
            assert!(st.is_self_endpoint(self_v6));
            // Same IP on a different port (e.g. peer behind same NAT) or different IP on same port
            // must NOT be filtered out.
            assert!(!st.is_self_endpoint(same_ip_other_port));
            assert!(!st.is_self_endpoint(other_ip_same_port));
        }

        // PEX advertising self + a valid remote peer drops self and only feeds/rendezvous the remote peer.
        let mut feed_rx = lock_state(&shared).peer_feed_tx.subscribe();
        let pex = PexMessage {
            added: vec![
                "203.0.113.77:51413".parse().unwrap(),
                "198.51.100.20:51413".parse().unwrap(),
            ],
            added_flags: vec![0, 0],
            added6: vec!["[2001:db8::77]:51413".parse().unwrap()],
            added6_flags: vec![0],
            dropped: vec![],
            dropped6: vec![],
        };
        handle_pex_message(
            intro_addr,
            info_hash,
            &pex.encode(),
            &shared,
            &banned,
            &settings,
            &event_tx,
        );
        assert_eq!(feed_rx.try_recv().ok(), Some(other_ip_same_port));
        assert!(feed_rx.try_recv().is_err());
        assert_eq!(
            intro_rx.try_recv().ok(),
            Some(HolepunchMessage::Rendezvous(other_ip_same_port))
        );
        assert!(intro_rx.try_recv().is_err());

        // Even if `peer_introducers` already recorded self before `yourip` arrived,
        // `maybe_send_holepunch_rendezvous` refuses to hole-punch self.
        lock_state(&shared).record_peer_introducer(self_v4, intro_addr);
        assert!(!maybe_send_holepunch_rendezvous(
            self_v4,
            Some(intro_addr),
            info_hash,
            &shared,
            &settings,
            &event_tx,
        ));
        assert!(intro_rx.try_recv().is_err());

        // Outbound dialing (`run_peer_session`) immediately skips self without connecting.
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let dial_sem = Arc::new(Semaphore::new(4));
        let (internal_tx, _internal_rx) = mpsc::channel(8);
        let our_peer_id: PeerId = *b"-PC0001-SELFCHECK123";
        let dial_res = tokio::time::timeout(
            Duration::from_millis(200),
            run_peer_session(
                self_v4,
                info_hash,
                our_peer_id,
                1,
                false,
                cancel_rx.clone(),
                Arc::clone(&dial_sem),
                Arc::clone(&shared),
                Arc::clone(&banned),
                Arc::clone(&settings),
                internal_tx.clone(),
                event_tx.clone(),
            ),
        )
        .await;
        assert!(dial_res.is_ok());
        assert!(dial_res.unwrap().is_ok());

        // Matching our own `peer_id` on a live handshake records the remote IP as an observed self IP.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let self_tcp_addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let (stream, _peer_addr) = listener.accept().await.unwrap();
            let _ = PeerConnection::accept(stream, info_hash, our_peer_id).await;
        });
        lock_settings(&settings).transport_mode = TransportMode::TcpOnly;
        let _ = run_peer_session(
            self_tcp_addr,
            info_hash,
            our_peer_id,
            1,
            false,
            cancel_rx,
            dial_sem,
            Arc::clone(&shared),
            Arc::clone(&banned),
            Arc::clone(&settings),
            internal_tx,
            event_tx,
        )
        .await;
        let _ = server_task.await;
        assert!(
            lock_state(&shared).is_self_endpoint(SocketAddr::new(self_tcp_addr.ip(), listen_port))
        );
    }

    #[tokio::test]
    async fn holepunch_rendezvous_targets_only_pex_introducers_respects_not_connected_cooldown_and_caps_burst(
    ) {
        let (shared, settings, banned, event_tx, info_hash, _utp_port) =
            test_holepunch_state(51413).await;

        let intro_a: SocketAddr = "198.51.100.1:51413".parse().unwrap();
        let intro_b: SocketAddr = "198.51.100.2:51413".parse().unwrap();
        let non_hp: SocketAddr = "198.51.100.3:51413".parse().unwrap();

        let (mut rx_a, mut rx_b, mut rx_non_hp) = {
            let mut st = lock_state(&shared);
            let (_, rx_a) = st.register_peer_session(intro_a);
            st.set_peer_holepunch_id(intro_a, Some(LOCAL_UT_HOLEPUNCH_ID));
            let (_, rx_b) = st.register_peer_session(intro_b);
            st.set_peer_holepunch_id(intro_b, Some(LOCAL_UT_HOLEPUNCH_ID));
            let (_, rx_non_hp) = st.register_peer_session(non_hp);
            st.set_peer_holepunch_id(non_hp, None);
            (rx_a, rx_b, rx_non_hp)
        };

        // 1. DHT/tracker target (never introduced via PEX) must NOT broadcast Rendezvous to
        //    arbitrary connected `ut_holepunch` peers.
        let dht_target: SocketAddr = "203.0.113.50:51413".parse().unwrap();
        assert!(!maybe_send_holepunch_rendezvous(
            dht_target, None, info_hash, &shared, &settings, &event_tx,
        ));
        assert!(rx_a.try_recv().is_err());
        assert!(rx_b.try_recv().is_err());

        // 2. Peer advertised via PEX by a non-`ut_holepunch` peer must NOT trigger Rendezvous
        //    to unrelated `ut_holepunch` peers.
        let non_hp_target_v4: SocketAddrV4 = "203.0.113.51:51413".parse().unwrap();
        let non_hp_target = SocketAddr::V4(non_hp_target_v4);
        let non_hp_pex = PexMessage {
            added: vec![non_hp_target_v4],
            added_flags: vec![0],
            added6: vec![],
            added6_flags: vec![],
            dropped: vec![],
            dropped6: vec![],
        };
        handle_pex_message(
            non_hp,
            info_hash,
            &non_hp_pex.encode(),
            &shared,
            &banned,
            &settings,
            &event_tx,
        );
        assert!(!maybe_send_holepunch_rendezvous(
            non_hp_target,
            None,
            info_hash,
            &shared,
            &settings,
            &event_tx,
        ));
        assert!(rx_a.try_recv().is_err());
        assert!(rx_b.try_recv().is_err());
        assert!(rx_non_hp.try_recv().is_err());

        // 3. PEX from `intro_a` targets ONLY `intro_a`, not `intro_b`.
        let pex_target_v4: SocketAddrV4 = "203.0.113.60:51413".parse().unwrap();
        let pex_target = SocketAddr::V4(pex_target_v4);
        let pex_msg = PexMessage {
            added: vec![pex_target_v4],
            added_flags: vec![0],
            added6: vec![],
            added6_flags: vec![],
            dropped: vec![],
            dropped6: vec![],
        };
        handle_pex_message(
            intro_a,
            info_hash,
            &pex_msg.encode(),
            &shared,
            &banned,
            &settings,
            &event_tx,
        );
        assert_eq!(
            rx_a.try_recv().ok(),
            Some(HolepunchMessage::Rendezvous(pex_target))
        );
        assert!(rx_b.try_recv().is_err());

        // Also advertise `pex_target` from `intro_b` (per-IP cooldown prevents immediate duplicate).
        handle_pex_message(
            intro_b,
            info_hash,
            &pex_msg.encode(),
            &shared,
            &banned,
            &settings,
            &event_tx,
        );
        assert!(rx_b.try_recv().is_err());

        // 4. When `intro_a` replies `NotConnected`, `(intro_a, pex_target)` goes on cooldown
        //    and retry fails over to `intro_b` instead of retrying `intro_a`.
        let err_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let err_addr = err_listener.local_addr().unwrap();
        let id_local: PeerId = *b"-PC0001-HPUNITLOCAL1";
        let id_remote: PeerId = *b"-PC0001-HPUNITINTROA";
        let accept_task = tokio::spawn(async move {
            let (stream, _) = err_listener.accept().await.unwrap();
            PeerConnection::accept(stream, info_hash, id_remote)
                .await
                .unwrap()
        });
        let mut conn_a = PeerConnection::connect(err_addr, info_hash, id_local)
            .await
            .unwrap();
        let _conn_remote = accept_task.await.unwrap();
        let err_payload = HolepunchMessage::Error {
            addr: pex_target,
            code: HolepunchErrorCode::NotConnected,
        }
        .encode();
        handle_ut_holepunch_message(
            &mut conn_a,
            intro_a,
            Some(LOCAL_UT_HOLEPUNCH_ID),
            info_hash,
            &err_payload,
            &shared,
            &banned,
            &settings,
            &event_tx,
        )
        .await
        .unwrap();
        assert!(lock_state(&shared).is_on_holepunch_not_connected_cooldown(intro_a, pex_target));

        assert!(maybe_send_holepunch_rendezvous(
            pex_target,
            Some(intro_a),
            info_hash,
            &shared,
            &settings,
            &event_tx,
        ));
        assert!(rx_a.try_recv().is_err());
        assert_eq!(
            rx_b.try_recv().ok(),
            Some(HolepunchMessage::Rendezvous(pex_target))
        );

        // Once `intro_b` also returns `NotConnected`, no introducer remains eligible.
        lock_state(&shared).mark_holepunch_not_connected(intro_b, pex_target);
        assert!(!maybe_send_holepunch_rendezvous(
            pex_target, None, info_hash, &shared, &settings, &event_tx,
        ));
        assert!(rx_a.try_recv().is_err());
        assert!(rx_b.try_recv().is_err());

        // 5. Outbound Rendezvous burst rate is capped at `HOLEPUNCH_MAX_BURST_PER_WINDOW`.
        let (shared_burst, settings_burst, banned_burst, event_tx_burst, ih_burst, _) =
            test_holepunch_state(51414).await;
        let (_sid, mut burst_rx) = {
            let mut st = lock_state(&shared_burst);
            let pair = st.register_peer_session(intro_a);
            st.set_peer_holepunch_id(intro_a, Some(LOCAL_UT_HOLEPUNCH_ID));
            pair
        };
        let burst_peers: Vec<SocketAddrV4> = (1..=(HOLEPUNCH_MAX_BURST_PER_WINDOW + 3))
            .map(|i| SocketAddrV4::new(std::net::Ipv4Addr::new(203, 0, 113, 100 + i as u8), 51413))
            .collect();
        let burst_pex = PexMessage {
            added: burst_peers.clone(),
            added_flags: vec![0; burst_peers.len()],
            added6: vec![],
            added6_flags: vec![],
            dropped: vec![],
            dropped6: vec![],
        };
        handle_pex_message(
            intro_a,
            ih_burst,
            &burst_pex.encode(),
            &shared_burst,
            &banned_burst,
            &settings_burst,
            &event_tx_burst,
        );
        let mut sent_count = 0usize;
        while burst_rx.try_recv().is_ok() {
            sent_count += 1;
        }
        assert_eq!(sent_count, HOLEPUNCH_MAX_BURST_PER_WINDOW);
        // Further Rendezvous attempts within the burst window are rejected.
        let extra_target = SocketAddr::V4(*burst_peers.last().unwrap());
        assert!(!maybe_send_holepunch_rendezvous(
            extra_target,
            Some(intro_a),
            ih_burst,
            &shared_burst,
            &settings_burst,
            &event_tx_burst,
        ));
        assert!(burst_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn filters_invalid_and_bogus_peer_addresses_before_dialing() {
        // 1. Direct predicate checks for port 0, unspecified (v4/v6), multicast (v4/v6), and valid peers.
        let bogus_addrs: [SocketAddr; 7] = [
            "0.0.0.0:0".parse().unwrap(),
            "0.0.0.0:65535".parse().unwrap(),
            "[::]:0".parse().unwrap(),
            "[::]:51413".parse().unwrap(),
            "198.51.100.1:0".parse().unwrap(),
            "224.0.0.1:51413".parse().unwrap(),
            "[ff02::1]:51413".parse().unwrap(),
        ];
        for addr in bogus_addrs {
            assert!(
                !is_dialable_peer_addr(addr),
                "expected bogus peer address {addr} to be rejected"
            );
        }
        for valid in [
            "127.0.0.1:51413".parse::<SocketAddr>().unwrap(),
            "198.51.100.10:6881".parse::<SocketAddr>().unwrap(),
            "[2001:db8::1]:51413".parse::<SocketAddr>().unwrap(),
        ] {
            assert!(
                is_dialable_peer_addr(valid),
                "expected valid peer address {valid} to be accepted"
            );
        }

        // 2. Magnet metadata fetcher filters 0.0.0.0:0, 0.0.0.0:65535, [::]:0, and multicast
        //    returned by a tracker before spawning any metadata dial task.
        let mock_tracker = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_addr = mock_tracker.local_addr().unwrap();
        let peer_dict = |ip: &str, port: i64| {
            let mut d = std::collections::BTreeMap::new();
            d.insert(b"ip".to_vec(), BencodeValue::Bytes(ip.as_bytes().to_vec()));
            d.insert(b"port".to_vec(), BencodeValue::Int(port));
            BencodeValue::Dict(d)
        };
        let mut resp_dict = std::collections::BTreeMap::new();
        resp_dict.insert(b"interval".to_vec(), BencodeValue::Int(60));
        resp_dict.insert(
            b"peers".to_vec(),
            BencodeValue::List(vec![
                peer_dict("0.0.0.0", 0),
                peer_dict("0.0.0.0", 65535),
                peer_dict("::", 0),
                peer_dict("224.0.0.1", 51413),
            ]),
        );
        let body = BencodeValue::Dict(resp_dict).encode();
        let body_for_server = body.clone();
        let server_task = tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            for _ in 0..2 {
                let Ok((mut sock, _)) = mock_tracker.accept().await else {
                    break;
                };
                let mut req_buf = [0u8; 2048];
                let _ = sock.read(&mut req_buf).await;
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body_for_server.len()
                );
                let _ = sock.write_all(header.as_bytes()).await;
                let _ = sock.write_all(&body_for_server).await;
                let _ = sock.shutdown().await;
            }
        });

        let tracker_url = format!("http://{tracker_addr}/announce");
        let ih = InfoHash::new([0x42; 20]);
        let peer_id: PeerId = *b"-PC0001-BOGUSFILTER1";
        let wire = Arc::new(WireCounters::new());
        let (event_tx, mut event_rx) = broadcast::channel(64);
        let test_dht: SharedDht = Arc::new(Mutex::new(None));
        let test_settings: SharedSettings = Arc::new(Mutex::new(EngineSettings::default()));
        let fetch_res = magnet::fetch(
            MetadataFetchContext {
                info_hash: ih,
                trackers: vec![tracker_url.clone()],
                torrent_enable_dht: true,
                peer_id,
                listen_port: 51413,
                dht: test_dht,
                settings: test_settings,
                utp_mux: None,
                wire_counters: wire,
                geoip: Arc::new(GeoIpResolver::empty()),
            },
            &event_tx,
        )
        .await;
        assert_eq!(fetch_res.unwrap_err(), "no peers found via trackers or DHT");
        while let Ok(ev) = event_rx.try_recv() {
            if let EngineEvent::Log { message, .. } = ev {
                assert!(
                    !message.contains("[metadata]"),
                    "bogus peers must not trigger metadata dial attempts: {message}"
                );
            }
        }

        // 3. `announce_event_to_trackers` drops all bogus peers before returning or forwarding.
        let (feed_tx, mut feed_rx) = broadcast::channel(16);
        let settings: SharedSettings = Arc::new(Mutex::new(EngineSettings::default()));
        let aggregated = announce_event_to_trackers(
            &[vec![tracker_url]],
            ih,
            peer_id,
            51413,
            0,
            0,
            1024,
            None,
            &settings,
            Some(&feed_tx),
            None,
            None,
            &event_tx,
        )
        .await;
        assert!(aggregated.is_empty());
        assert!(feed_rx.try_recv().is_err());
        let _ = server_task.await;

        // 4. `handle_pex_message` and `run_peer_session` drop bogus peers without dialing.
        let (shared, hp_settings, banned, hp_event_tx, hp_ih, _utp_port) =
            test_holepunch_state(51413).await;
        let intro_addr: SocketAddr = "198.51.100.10:51413".parse().unwrap();
        let (_sid, mut intro_rx) = {
            let mut st = lock_state(&shared);
            let pair = st.register_peer_session(intro_addr);
            st.set_peer_holepunch_id(intro_addr, Some(LOCAL_UT_HOLEPUNCH_ID));
            pair
        };
        let mut pex_feed_rx = lock_state(&shared).peer_feed_tx.subscribe();
        let bogus_pex = PexMessage {
            added: vec![
                "0.0.0.0:0".parse().unwrap(),
                "0.0.0.0:65535".parse().unwrap(),
                "224.0.0.1:51413".parse().unwrap(),
            ],
            added_flags: vec![0, 0, 0],
            added6: vec![
                "[::]:0".parse().unwrap(),
                "[ff02::1]:51413".parse().unwrap(),
            ],
            added6_flags: vec![0, 0],
            dropped: vec![],
            dropped6: vec![],
        };
        handle_pex_message(
            intro_addr,
            hp_ih,
            &bogus_pex.encode(),
            &shared,
            &banned,
            &hp_settings,
            &hp_event_tx,
        );
        assert!(pex_feed_rx.try_recv().is_err());
        assert!(intro_rx.try_recv().is_err());

        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let dial_sem = Arc::new(Semaphore::new(4));
        let (internal_tx, _internal_rx) = mpsc::channel(8);
        for addr in [
            "0.0.0.0:0".parse::<SocketAddr>().unwrap(),
            "0.0.0.0:65535".parse::<SocketAddr>().unwrap(),
            "[::]:0".parse::<SocketAddr>().unwrap(),
            "224.0.0.1:51413".parse::<SocketAddr>().unwrap(),
        ] {
            let res = tokio::time::timeout(
                Duration::from_millis(200),
                run_peer_session(
                    addr,
                    hp_ih,
                    peer_id,
                    1,
                    false,
                    cancel_rx.clone(),
                    Arc::clone(&dial_sem),
                    Arc::clone(&shared),
                    Arc::clone(&banned),
                    Arc::clone(&hp_settings),
                    internal_tx.clone(),
                    hp_event_tx.clone(),
                ),
            )
            .await;
            assert!(res.is_ok(), "run_peer_session hung on bogus peer {addr}");
            assert!(res.unwrap().is_ok());
        }
    }

    #[tokio::test]
    async fn normalizes_ipv4_mapped_ipv6_across_dedup_cooldowns_self_ip_and_pex() {
        let (shared, settings, banned, event_tx, info_hash, _utp_port) =
            test_holepunch_state(51413).await;

        // 1. Bogus IPv4-mapped addresses (`::ffff:0.0.0.0:6881`, `::ffff:224.0.0.1:6881`) are rejected.
        assert!(!is_dialable_peer_addr(
            "[::ffff:0.0.0.0]:6881".parse().unwrap()
        ));
        assert!(!is_dialable_peer_addr(
            "[::ffff:224.0.0.1]:6881".parse().unwrap()
        ));
        assert!(is_dialable_peer_addr(
            "[::ffff:198.51.100.42]:6881".parse().unwrap()
        ));

        // 2. `is_local_peer_addr` normalizes IPv4-mapped IPv6 consistently with IPv4.
        assert!(is_local_peer_addr("::ffff:127.0.0.1".parse().unwrap()));
        assert!(is_local_peer_addr("::ffff:192.168.1.10".parse().unwrap()));
        assert!(!is_local_peer_addr("::ffff:198.51.100.42".parse().unwrap()));

        // 3. Self external IP (`yourip`) recorded as IPv4-mapped IPv6 matches IPv4 self endpoint and vice versa.
        {
            let st = lock_state(&shared);
            st.record_observed_external_ip("::ffff:203.0.113.88".parse().unwrap());
            assert!(st.is_self_endpoint("203.0.113.88:51413".parse().unwrap()));
            assert!(st.is_self_endpoint("[::ffff:203.0.113.88]:51413".parse().unwrap()));
            assert!(!st.is_self_endpoint("203.0.113.88:51414".parse().unwrap()));
        }

        // 4. Bad-peer cooldown recorded on IPv4-mapped IPv6 applies to canonical IPv4 and vice versa.
        {
            let mut st = lock_state(&shared);
            let mapped: SocketAddr = "[::ffff:198.51.100.55]:6881".parse().unwrap();
            let canonical: SocketAddr = "198.51.100.55:6882".parse().unwrap();
            let _ = st.mark_bad_peer_cooldown(mapped);
            assert!(st.is_on_bad_peer_cooldown(&canonical));
            assert!(st.is_on_bad_peer_cooldown(&mapped));
        }

        // 5. `handle_pex_message` normalizes IPv4-mapped `added6` entries and skips IPv6 seeders when seeding.
        let intro_addr: SocketAddr = "[2001:db8::10]:51413".parse().unwrap();
        {
            let mut st = lock_state(&shared);
            let _ = st.register_peer_session(intro_addr);
            st.set_peer_holepunch_id(intro_addr, Some(LOCAL_UT_HOLEPUNCH_ID));
            // Mark all pieces complete so `we_are_seeding == true` to test `added6_flags`.
            let n = st.our_bitfield.num_pieces();
            for idx in 0..n {
                st.our_bitfield.set_piece(idx);
            }
        }
        let mut feed_rx = lock_state(&shared).peer_feed_tx.subscribe();
        let pex = PexMessage {
            added: vec![],
            added_flags: vec![],
            added6: vec![
                "[2001:db8::99]:51413".parse().unwrap(),
                "[2001:db8::9a]:51413".parse().unwrap(),
                "[::ffff:198.51.100.77]:51413".parse().unwrap(),
            ],
            added6_flags: vec![PEX_FLAG_SEED, 0, 0],
            dropped: vec![],
            dropped6: vec![],
        };
        handle_pex_message(
            intro_addr,
            info_hash,
            &pex.encode(),
            &shared,
            &banned,
            &settings,
            &event_tx,
        );
        let mut received = Vec::new();
        while let Ok(addr) = feed_rx.try_recv() {
            received.push(addr);
        }
        // Seed-flagged IPv6 peer `[2001:db8::99]:51413` must be skipped while seeding;
        // leecher `[2001:db8::9a]:51413` is kept as IPv6;
        // `[::ffff:198.51.100.77]:51413` is normalized to canonical IPv4 `198.51.100.77:51413`.
        assert_eq!(
            received,
            vec![
                "[2001:db8::9a]:51413".parse::<SocketAddr>().unwrap(),
                "198.51.100.77:51413".parse::<SocketAddr>().unwrap(),
            ]
        );
        assert_eq!(received[0].to_string(), "[2001:db8::9a]:51413");
        assert_eq!(received[1].to_string(), "198.51.100.77:51413");
    }

    #[tokio::test]
    async fn engine_transfer_history_period_update_and_reset_persists() {
        let base_dir = std::env::temp_dir().join(format!(
            "peercraft-engine-transfer-history-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&base_dir);
        fs::create_dir_all(&base_dir).unwrap();
        let session_path = base_dir.join("session.bencode");
        let settings_path = base_dir.join("settings.bencode");

        // Disable DHT/portmap so the test stays fully offline and fast.
        let initial_settings = EngineSettings {
            enable_dht: false,
            enable_lpd: false,
            enable_upnp: false,
            enable_nat_pmp: false,
            transfer_history_days: 31,
            ..EngineSettings::default()
        };
        save_settings(&settings_path, &initial_settings).unwrap();

        // Seed `session.bencode` with buckets across 1d, 10d, and 45d windows PLUS larger
        // multi-year all-time totals representing traffic already pruned past 365 days.
        let today = utc_day_index(now_unix_secs());
        let mut seeded_buckets = BTreeMap::new();
        seeded_buckets.insert(today, (1_000, 500));
        seeded_buckets.insert(today.saturating_sub(10), (2_000, 1_000));
        seeded_buckets.insert(today.saturating_sub(45), (4_000, 2_000));
        save_session_state(
            &session_path,
            &SessionState {
                transfer_history: seeded_buckets,
                all_time_downloaded_bytes: 500_000,
                all_time_uploaded_bytes: 250_000,
                ..SessionState::default()
            },
        )
        .unwrap();

        let engine = TorrentEngine::spawn_with_session(0, Some(session_path.clone()));
        let mut snap_rx = engine.snapshots();

        // Wait for startup snapshot reflecting the default 31-day rolling window (today + 10d ago).
        let startup_snap = timeout(Duration::from_secs(3), async {
            loop {
                let s = snap_rx.borrow_and_update().clone();
                if s.history_period_days == 31 && s.history_downloaded_bytes == 3_000 {
                    return s;
                }
                if snap_rx.changed().await.is_err() {
                    return snap_rx.borrow().clone();
                }
            }
        })
        .await
        .expect("startup transfer history snapshot");
        assert_eq!(startup_snap.history_downloaded_bytes, 3_000);
        assert_eq!(startup_snap.history_uploaded_bytes, 1_500);
        assert_eq!(startup_snap.history_period_days, 31);

        // Expand rolling period to 90 days via UpdateSettings -> includes the 45-day-old bucket.
        let expanded = EngineSettings {
            transfer_history_days: 90,
            ..initial_settings.clone()
        };
        engine
            .send(EngineCommand::UpdateSettings(Box::new(expanded)))
            .await
            .unwrap();
        let expanded_snap = timeout(Duration::from_secs(3), async {
            loop {
                let s = snap_rx.borrow_and_update().clone();
                if s.history_period_days == 90 {
                    return s;
                }
                if snap_rx.changed().await.is_err() {
                    return snap_rx.borrow().clone();
                }
            }
        })
        .await
        .expect("90-day transfer history snapshot");
        assert_eq!(expanded_snap.history_downloaded_bytes, 7_000);
        assert_eq!(expanded_snap.history_uploaded_bytes, 3_500);

        // Switch to All time (0) -> returns full multi-year all-time totals and sets period = 0.
        let all_time_settings = EngineSettings {
            transfer_history_days: bt_core::TRANSFER_HISTORY_ALL_TIME,
            ..initial_settings.clone()
        };
        engine
            .send(EngineCommand::UpdateSettings(Box::new(all_time_settings)))
            .await
            .unwrap();
        let all_time_snap = timeout(Duration::from_secs(3), async {
            loop {
                let s = snap_rx.borrow_and_update().clone();
                if s.history_period_days == bt_core::TRANSFER_HISTORY_ALL_TIME {
                    return s;
                }
                if snap_rx.changed().await.is_err() {
                    return snap_rx.borrow().clone();
                }
            }
        })
        .await
        .expect("all-time transfer history snapshot");
        assert_eq!(all_time_snap.history_downloaded_bytes, 500_000);
        assert_eq!(all_time_snap.history_uploaded_bytes, 250_000);
        assert_eq!(
            all_time_snap.history_period_days,
            bt_core::TRANSFER_HISTORY_ALL_TIME
        );

        // ResetTransferHistory clears both daily buckets and all-time counters and persists immediately.
        engine
            .send(EngineCommand::ResetTransferHistory)
            .await
            .unwrap();
        let reset_snap = timeout(Duration::from_secs(3), async {
            loop {
                let s = snap_rx.borrow_and_update().clone();
                if s.history_downloaded_bytes == 0 && s.history_uploaded_bytes == 0 {
                    return s;
                }
                if snap_rx.changed().await.is_err() {
                    return snap_rx.borrow().clone();
                }
            }
        })
        .await
        .expect("reset transfer history snapshot");
        assert_eq!(reset_snap.history_downloaded_bytes, 0);
        assert_eq!(reset_snap.history_uploaded_bytes, 0);
        assert_eq!(
            reset_snap.history_period_days,
            bt_core::TRANSFER_HISTORY_ALL_TIME
        );

        // Verify persisted `session.bencode` cleared both daily buckets and all-time totals immediately.
        let persisted = load_session_state(&session_path);
        assert!(persisted.transfer_history.is_empty());
        assert_eq!(persisted.all_time_downloaded_bytes, 0);
        assert_eq!(persisted.all_time_uploaded_bytes, 0);

        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn transfer_history_tracker_reset_does_not_reattribute_prior_session_bytes() {
        let traffic = EngineTraffic::new();
        let settings: SharedSettings = Arc::new(Mutex::new(EngineSettings::default()));
        let mut tracker = TransferHistoryTracker::from_session(BTreeMap::new(), 0, 0);

        traffic.record_payload_down(4_096);
        traffic.record_payload_up(1_024);
        assert!(tracker.attribute(&traffic));
        let snap1 = tracker.snapshot(&settings);
        assert_eq!(snap1.downloaded_bytes, 4_096);
        assert_eq!(snap1.uploaded_bytes, 1_024);

        // Resetting clears the ledger and advances watermarks past prior session bytes.
        tracker.reset(&traffic);
        assert!(!tracker.attribute(&traffic));
        let snap2 = tracker.snapshot(&settings);
        assert_eq!(snap2.downloaded_bytes, 0);
        assert_eq!(snap2.uploaded_bytes, 0);

        // Subsequent live traffic after reset is attributed cleanly without prior bytes.
        traffic.record_payload_down(2_048);
        traffic.record_payload_up(512);
        assert!(tracker.attribute(&traffic));
        let snap3 = tracker.snapshot(&settings);
        assert_eq!(snap3.downloaded_bytes, 2_048);
        assert_eq!(snap3.uploaded_bytes, 512);
    }

    fn build_test_torrent(announce: &str, name: &str, payload: &[u8], piece_len: usize) -> Vec<u8> {
        let mut pieces_hashes = Vec::new();
        for chunk in payload.chunks(piece_len) {
            pieces_hashes.extend_from_slice(&sha1(chunk));
        }
        let mut info = BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(name.as_bytes().to_vec()),
        );
        info.insert(
            b"piece length".to_vec(),
            BencodeValue::Int(piece_len as i64),
        );
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(pieces_hashes));
        let mut root = BTreeMap::new();
        root.insert(
            b"announce".to_vec(),
            BencodeValue::Bytes(announce.as_bytes().to_vec()),
        );
        root.insert(b"info".to_vec(), BencodeValue::Dict(info));
        BencodeValue::Dict(root).encode()
    }

    #[tokio::test]
    async fn coordinator_emits_snapshots_on_schedule_with_stalled_tracker_peer_and_magnet() {
        // 1. Stalled HTTP tracker: accepts TCP connections and never replies.
        let stalled_tracker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_addr = stalled_tracker_listener.local_addr().unwrap();
        let stalled_tracker_task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = stalled_tracker_listener.accept().await {
                held.push(stream);
            }
        });

        // 2. Stalled peer: accepts TCP connections and never completes handshake.
        let stalled_peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = stalled_peer_listener.local_addr().unwrap();
        let stalled_peer_task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = stalled_peer_listener.accept().await {
                held.push(stream);
            }
        });

        // 3. Tracker returning the stalled peer so peer dial/handshake stays active too.
        let tracker_with_peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker_with_peer_addr = tracker_with_peer_listener.local_addr().unwrap();
        let tracker_with_peer_task = tokio::spawn(async move {
            let SocketAddr::V4(v4) = peer_addr else {
                return;
            };
            let mut compact = Vec::with_capacity(6);
            compact.extend_from_slice(&v4.ip().octets());
            compact.extend_from_slice(&v4.port().to_be_bytes());
            let mut resp_dict = BTreeMap::new();
            resp_dict.insert(b"interval".to_vec(), BencodeValue::Int(60));
            resp_dict.insert(b"peers".to_vec(), BencodeValue::Bytes(compact));
            let body = BencodeValue::Dict(resp_dict).encode();
            while let Ok((mut stream, _)) = tracker_with_peer_listener.accept().await {
                let body_clone = body.clone();
                tokio::spawn(async move {
                    let mut req_buf = [0u8; 1024];
                    let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut req_buf).await;
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body_clone.len()
                    );
                    let _ = tokio::io::AsyncWriteExt::write_all(&mut stream, hdr.as_bytes()).await;
                    let _ = tokio::io::AsyncWriteExt::write_all(&mut stream, &body_clone).await;
                });
            }
        });

        let tmp_dir = std::env::temp_dir().join(format!(
            "peercraft-heartbeat-{}-{}",
            std::process::id(),
            now_unix_secs()
        ));
        let _ = fs::remove_dir_all(&tmp_dir);
        fs::create_dir_all(&tmp_dir).unwrap();

        let payload = vec![0x5Au8; 32 * 1024];
        let torrent_bytes = build_test_torrent(
            &format!("http://{tracker_addr}/announce"),
            "stalled-test.bin",
            &payload,
            16 * 1024,
        );
        let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
        let info_hash = meta.info_hash;

        let engine = TorrentEngine::spawn(0);
        let mut snap_rx = engine.snapshots();

        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();
        engine
            .send(EngineCommand::AddTracker {
                info_hash,
                url: format!("http://{tracker_with_peer_addr}/announce"),
            })
            .await
            .unwrap();
        let magnet_uri = format!(
            "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=stalled-magnet&tr=http://{tracker_addr}/announce"
        );
        engine
            .send(EngineCommand::AddMagnet {
                uri: magnet_uri,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        // Confirm both torrents appear and elapsed_secs advances across >= 2 scheduled 1s ticks
        // despite the unresponsive tracker, unresponsive peer, and active magnet metadata fetch.
        let mut torrent_elapsed_ticks = HashSet::new();
        let mut magnet_elapsed_ticks = HashSet::new();
        timeout(Duration::from_secs(5), async {
            loop {
                let snap = snap_rx.borrow_and_update().clone();
                if snap.torrents.len() == 2 {
                    for t in &snap.torrents {
                        if t.info_hash == info_hash {
                            torrent_elapsed_ticks.insert(t.elapsed_secs);
                        } else if t.status == TorrentStatus::FetchingMetadata {
                            magnet_elapsed_ticks.insert(t.elapsed_secs);
                        }
                    }
                    if torrent_elapsed_ticks.len() >= 2 && magnet_elapsed_ticks.len() >= 2 {
                        break;
                    }
                }
                if snap_rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .expect("engine coordinator stalled instead of emitting scheduled snapshots");

        assert!(
            torrent_elapsed_ticks.len() >= 2,
            "torrent elapsed ticks must advance on schedule"
        );
        assert!(
            magnet_elapsed_ticks.len() >= 2,
            "magnet FetchingMetadata elapsed ticks must advance on schedule"
        );

        // Verify bounded shutdown finishes cleanly while stalled network tasks are still active.
        let shut_started = Instant::now();
        let exited = engine.shutdown_with_timeout(Duration::from_secs(2)).await;
        assert!(exited, "engine shutdown must complete cleanly within 2s");
        assert!(
            shut_started.elapsed() < Duration::from_secs(2),
            "engine shutdown took too long: {:?}",
            shut_started.elapsed()
        );

        stalled_tracker_task.abort();
        stalled_peer_task.abort();
        tracker_with_peer_task.abort();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn shutdown_with_timeout_flushes_session_and_exits_bounded_with_active_tasks() {
        let stalled_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stalled_addr = stalled_listener.local_addr().unwrap();
        let stalled_task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = stalled_listener.accept().await {
                held.push(stream);
            }
        });

        let tmp_dir = std::env::temp_dir().join(format!(
            "peercraft-shutdown-flush-{}-{}",
            std::process::id(),
            now_unix_secs()
        ));
        let _ = fs::remove_dir_all(&tmp_dir);
        fs::create_dir_all(&tmp_dir).unwrap();
        let session_path = tmp_dir.join("session.bencode");

        let engine = TorrentEngine::spawn_with_session(0, Some(session_path.clone()));
        let mut snap_rx = engine.snapshots();

        let torrent_bytes = build_test_torrent(
            &format!("http://{stalled_addr}/announce"),
            "flush-check.bin",
            &[0x33u8; 16 * 1024],
            16 * 1024,
        );
        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();
        engine
            .send(EngineCommand::AddMagnet {
                uri: format!(
                    "magnet:?xt=urn:btih:fedcba9876543210fedcba9876543210fedcba98&dn=flush-magnet&tr=http://{stalled_addr}/announce"
                ),
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        timeout(Duration::from_secs(3), async {
            loop {
                if snap_rx.borrow_and_update().torrents.len() == 2 {
                    break;
                }
                if snap_rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .expect("both torrents should register before shutdown");

        let started = Instant::now();
        assert!(
            engine.shutdown_with_timeout(Duration::from_secs(2)).await,
            "shutdown_with_timeout must complete within 2s"
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "shutdown must not hang on stalled tracker/metadata tasks"
        );
        // Calling shutdown_with_timeout a second time is idempotent and returns immediately.
        assert!(
            engine
                .shutdown_with_timeout(Duration::from_millis(100))
                .await
        );

        let persisted = load_session_state(&session_path);
        assert_eq!(
            persisted.torrents.len(),
            2,
            "session.bencode must persist all torrents before coordinator exits"
        );

        stalled_task.abort();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn lock_order_concurrent_stress_settings_banned_and_state_never_deadlocks() {
        let (shared, settings, banned, event_tx, info_hash, _utp_port) =
            test_holepunch_state(51413).await;
        let registry: SharedRegistry = Arc::new(Mutex::new(HashMap::new()));
        lock_registry(&registry).insert(info_hash, Arc::clone(&shared));

        let pex_payload = PexMessage {
            added: vec![
                "198.51.100.10:51413".parse().unwrap(),
                "198.51.100.11:51414".parse().unwrap(),
            ],
            added_flags: vec![0, 0],
            added6: vec!["[2001:db8::20]:51413".parse().unwrap()],
            added6_flags: vec![0],
            dropped: vec![],
            dropped6: vec![],
        }
        .encode();
        let src_addr: SocketAddr = "198.51.100.1:51413".parse().unwrap();
        let contrib_addr: SocketAddr = "198.51.100.10:51413".parse().unwrap();

        let iterations = 1_500usize;
        let (done_tx, done_rx) = std::sync::mpsc::channel();

        // Thread 1: exercises LPD/holepunch checks + registry lookup (former lock_registry -> lock_settings -> lock_state).
        {
            let shared = Arc::clone(&shared);
            let settings = Arc::clone(&settings);
            let registry = Arc::clone(&registry);
            let done_tx = done_tx.clone();
            std::thread::spawn(move || {
                for _ in 0..iterations {
                    let s_opt = lock_registry(&registry).get(&info_hash).cloned();
                    if let Some(s) = s_opt {
                        let _ = is_lpd_enabled_for_torrent(&s, &settings);
                        let _ = is_holepunch_enabled(&s, &settings);
                    }
                    let _ = is_lpd_enabled_for_torrent(&shared, &settings);
                }
                let _ = done_tx.send("lpd_hp");
            });
        }

        // Thread 2: exercises upload-slot rechoke + settings mutation (former lock_state -> lock_settings).
        {
            let shared = Arc::clone(&shared);
            let settings = Arc::clone(&settings);
            let done_tx = done_tx.clone();
            std::thread::spawn(move || {
                for i in 0..iterations {
                    {
                        let mut s = lock_settings(&settings);
                        s.upload_slots_per_torrent = 2 + (i % 6);
                        s.enable_lpd = i % 2 == 0;
                    }
                    let global_slots = lock_settings(&settings).upload_slots_per_torrent;
                    let st = lock_state(&shared);
                    let _ = effective_upload_slots(&st, global_slots);
                }
                let _ = done_tx.send("slots");
            });
        }

        // Thread 3: exercises PEX ingestion (former lock_banned -> lock_state).
        {
            let shared = Arc::clone(&shared);
            let settings = Arc::clone(&settings);
            let banned = Arc::clone(&banned);
            let event_tx = event_tx.clone();
            let pex_payload = pex_payload.clone();
            let done_tx = done_tx.clone();
            std::thread::spawn(move || {
                for _ in 0..iterations {
                    handle_pex_message(
                        src_addr,
                        info_hash,
                        &pex_payload,
                        &shared,
                        &banned,
                        &settings,
                        &event_tx,
                    );
                }
                let _ = done_tx.send("pex");
            });
        }

        // Thread 4: exercises failed-piece contributor tracking + session ban (former lock_state -> lock_banned).
        {
            let shared = Arc::clone(&shared);
            let banned = Arc::clone(&banned);
            let done_tx = done_tx.clone();
            std::thread::spawn(move || {
                let contributors = [Some(contrib_addr)];
                for _ in 0..iterations {
                    let outcomes =
                        lock_state(&shared).record_failed_piece_contributors(0, &contributors);
                    apply_failed_piece_bans(&outcomes, &banned);
                }
                let _ = done_tx.send("bad_peer");
            });
        }
        drop(done_tx);

        for _ in 0..4 {
            let finished = done_rx.recv_timeout(Duration::from_secs(5));
            assert!(
                finished.is_ok(),
                "concurrent lock stress test deadlocked (timed out after 5s)"
            );
        }
    }

    async fn spawn_mock_http_tracker(
        body: Vec<u8>,
        hits: Arc<AtomicUsize>,
    ) -> (SocketAddr, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                hits.fetch_add(1, Ordering::AcqRel);
                let mut req_buf = [0u8; 2048];
                let _ = sock.read(&mut req_buf).await;
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = sock.write_all(header.as_bytes()).await;
                let _ = sock.write_all(&body).await;
                let _ = sock.shutdown().await;
            }
        });
        (addr, task)
    }

    fn bencode_tracker_ok(interval: i64, complete: i64, peers: &[u8]) -> Vec<u8> {
        let mut dict = BTreeMap::new();
        dict.insert(b"interval".to_vec(), BencodeValue::Int(interval));
        dict.insert(b"complete".to_vec(), BencodeValue::Int(complete));
        dict.insert(b"incomplete".to_vec(), BencodeValue::Int(0));
        dict.insert(b"peers".to_vec(), BencodeValue::Bytes(peers.to_vec()));
        BencodeValue::Dict(dict).encode()
    }

    fn bencode_tracker_err(reason: &str) -> Vec<u8> {
        let mut dict = BTreeMap::new();
        dict.insert(
            b"failure reason".to_vec(),
            BencodeValue::Bytes(reason.as_bytes().to_vec()),
        );
        BencodeValue::Dict(dict).encode()
    }

    #[tokio::test]
    async fn fetching_metadata_updates_tracker_snapshots_on_success_and_error() {
        let ok_hits = Arc::new(AtomicUsize::new(0));
        let err_hits = Arc::new(AtomicUsize::new(0));
        let (ok_addr, ok_task) =
            spawn_mock_http_tracker(bencode_tracker_ok(600, 7, &[]), Arc::clone(&ok_hits)).await;
        let (err_addr, err_task) = spawn_mock_http_tracker(
            bencode_tracker_err("tracker temporarily unavailable"),
            Arc::clone(&err_hits),
        )
        .await;

        let engine = TorrentEngine::spawn_ipv4_only(0);
        engine
            .send(EngineCommand::UpdateSettings(Box::new(EngineSettings {
                enable_dht: false,
                enable_dht_new_torrents: false,
                enable_lpd: false,
                enable_upnp: false,
                ..EngineSettings::default()
            })))
            .await
            .unwrap();

        let tmp_dir = std::env::temp_dir().join(format!(
            "peercraft-magnet-tracker-snap-{}",
            std::process::id()
        ));
        let _ = fs::create_dir_all(&tmp_dir);

        let ok_url = format!("http://{ok_addr}/announce");
        let err_url = format!("http://{err_addr}/announce");
        // Intentionally duplicate `ok_url` to verify `&tr=` deduplication on magnet add.
        let magnet_uri = format!(
            "magnet:?xt=urn:btih:1111111111111111111111111111111111111111&dn=tracker-snap-test&tr={ok_url}&tr={ok_url}&tr={err_url}"
        );
        let info_hash = MagnetLink::parse(&magnet_uri).unwrap().info_hash;
        engine
            .send(EngineCommand::AddMagnet {
                uri: magnet_uri,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        let mut snap_rx = engine.snapshots();
        let final_torrent = timeout(Duration::from_secs(5), async {
            loop {
                let snap = snap_rx.borrow_and_update().clone();
                if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                    let ok_tr = t.trackers.iter().find(|tr| tr.url == ok_url);
                    let err_tr = t.trackers.iter().find(|tr| tr.url == err_url);
                    if let (Some(ok_tr), Some(err_tr)) = (ok_tr, err_tr) {
                        if ok_tr.status == "working"
                            && !ok_tr.announcing
                            && ok_tr.update_in_secs > 0
                            && err_tr.is_error
                            && !err_tr.announcing
                            && err_tr.update_in_secs > 0
                        {
                            return t.clone();
                        }
                    }
                }
                if snap_rx.changed().await.is_err() {
                    panic!("snapshot channel closed before trackers updated");
                }
            }
        })
        .await
        .expect("FetchingMetadata trackers remained stuck on updating...");

        assert_eq!(final_torrent.status, TorrentStatus::FetchingMetadata);
        assert_eq!(
            final_torrent.trackers.len(),
            2,
            "duplicate &tr= URLs must be deduplicated"
        );
        assert_eq!(final_torrent.seeds, 7);

        let ok_tr = final_torrent
            .trackers
            .iter()
            .find(|tr| tr.url == ok_url)
            .unwrap();
        assert_eq!(ok_tr.status, "working");
        assert!(!ok_tr.is_error);
        assert!(!ok_tr.announcing);
        assert_eq!(ok_tr.seeds, 7);
        assert!(ok_tr.update_in_secs > 0 && ok_tr.update_in_secs <= 600);

        let err_tr = final_torrent
            .trackers
            .iter()
            .find(|tr| tr.url == err_url)
            .unwrap();
        assert!(err_tr.is_error);
        assert!(!err_tr.announcing);
        assert_ne!(err_tr.status, "updating...");
        assert!(
            err_tr.status.contains("tracker temporarily unavailable"),
            "unexpected error status: {}",
            err_tr.status
        );
        assert!(err_tr.update_in_secs > 0);

        assert!(engine.shutdown_with_timeout(Duration::from_secs(2)).await);
        ok_task.abort();
        err_task.abort();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn fetching_metadata_picks_up_dht_client_populated_after_spawn() {
        use bt_core::extension::{
            ExtendedHandshake, MetadataMessage, EXTENDED_HANDSHAKE_ID, LOCAL_UT_METADATA_ID,
            METADATA_PIECE_SIZE,
        };
        use bt_net::{DhtClient, PeerConnection};
        use tokio::net::UdpSocket;

        // Build a valid info dictionary to be served over BEP 10/9.
        let mut info = BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(128));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(b"late-dht.bin".to_vec()),
        );
        info.insert(b"piece length".to_vec(), BencodeValue::Int(16384));
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(vec![0x5Au8; 20]));
        let info_bytes = BencodeValue::Dict(info).encode();
        let info_hash = InfoHash::from_info_bytes(&info_bytes);

        // Local metadata-serving TCP peer.
        let peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer_listener.local_addr().unwrap();
        let served = info_bytes.clone();
        let peer_task = tokio::spawn(async move {
            const REMOTE_UT_ID: u8 = 4;
            let Ok((stream, _)) = peer_listener.accept().await else {
                return;
            };
            let Ok(mut conn) =
                PeerConnection::accept(stream, info_hash, *b"-PC0001-DHTMETAPEER1").await
            else {
                return;
            };
            let hs = ExtendedHandshake {
                ut_metadata: Some(REMOTE_UT_ID),
                ut_pex: None,
                ut_holepunch: None,
                metadata_size: Some(served.len()),
                client: Some("PeerCraft-Test".to_owned()),
                yourip: None,
            };
            let _ = conn
                .send(&PeerMessage::Extended {
                    id: EXTENDED_HANDSHAKE_ID,
                    payload: hs.encode(),
                })
                .await;
            while let Ok(msg) = conn.recv().await {
                if let PeerMessage::Extended {
                    id: REMOTE_UT_ID,
                    payload,
                } = msg
                {
                    if let Ok(MetadataMessage::Request { piece }) =
                        MetadataMessage::decode(&payload)
                    {
                        let start = piece as usize * METADATA_PIECE_SIZE;
                        let end = (start + METADATA_PIECE_SIZE).min(served.len());
                        let reply = MetadataMessage::Data {
                            piece,
                            total_size: served.len(),
                            data: served[start..end].to_vec(),
                        };
                        let _ = conn
                            .send(&PeerMessage::Extended {
                                id: LOCAL_UT_METADATA_ID,
                                payload: reply.encode(),
                            })
                            .await;
                    }
                }
            }
        });

        // Local mock BEP 5 DHT node that responds to ping/find_node/get_peers with `peer_addr`.
        let dht_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mock_dht_addr = dht_sock.local_addr().unwrap();
        let peer_compact = match peer_addr {
            SocketAddr::V4(v4) => {
                let mut bytes = [0u8; 6];
                bytes[..4].copy_from_slice(&v4.ip().octets());
                bytes[4..6].copy_from_slice(&v4.port().to_be_bytes());
                bytes.to_vec()
            }
            SocketAddr::V6(_) => unreachable!(),
        };
        let dht_server_task = tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            let node_id = vec![0xABu8; 20];
            loop {
                let Ok((n, src)) = dht_sock.recv_from(&mut buf).await else {
                    break;
                };
                let Ok(BencodeValue::Dict(req)) = bt_core::bencode::decode(&buf[..n]) else {
                    continue;
                };
                let Some(tx_id) = req.get(b"t".as_slice()).cloned() else {
                    continue;
                };
                let q = req
                    .get(b"q".as_slice())
                    .and_then(|v| v.as_bytes())
                    .unwrap_or(b"");
                let mut r_dict = BTreeMap::new();
                r_dict.insert(b"id".to_vec(), BencodeValue::Bytes(node_id.clone()));
                if q == b"get_peers" {
                    r_dict.insert(b"token".to_vec(), BencodeValue::Bytes(b"tok".to_vec()));
                    r_dict.insert(
                        b"values".to_vec(),
                        BencodeValue::List(vec![BencodeValue::Bytes(peer_compact.clone())]),
                    );
                } else if q == b"find_node" {
                    r_dict.insert(b"nodes".to_vec(), BencodeValue::Bytes(Vec::new()));
                }
                let mut resp = BTreeMap::new();
                resp.insert(b"t".to_vec(), tx_id);
                resp.insert(b"y".to_vec(), BencodeValue::Bytes(b"r".to_vec()));
                resp.insert(b"r".to_vec(), BencodeValue::Dict(r_dict));
                let _ = dht_sock
                    .send_to(&BencodeValue::Dict(resp).encode(), src)
                    .await;
            }
        });

        // Start metadata fetcher with `SharedDht = None` (simulating DHT startup race).
        let shared_dht: SharedDht = Arc::new(Mutex::new(None));
        let settings: SharedSettings = Arc::new(Mutex::new(EngineSettings {
            enable_dht: true,
            transport_mode: TransportMode::TcpOnly,
            encryption_mode: EncryptionMode::Disabled,
            ..EngineSettings::default()
        }));
        let (meta_tx, mut meta_rx) = mpsc::channel::<MetadataOutcome>(4);
        let (progress_tx, mut progress_rx) = mpsc::channel::<MetadataProgress>(64);
        let (event_tx, _event_rx) = broadcast::channel::<EngineEvent>(64);

        let (fetch_handle, _ctrl_tx) = spawn_metadata_fetcher(
            MetadataFetchContext {
                info_hash,
                trackers: Vec::new(),
                torrent_enable_dht: true,
                peer_id: *b"-PC0001-DHTFETCH0001",
                listen_port: 6881,
                dht: Arc::clone(&shared_dht),
                settings: Arc::clone(&settings),
                utp_mux: None,
                wire_counters: Arc::new(WireCounters::new()),
                geoip: Arc::new(GeoIpResolver::empty()),
            },
            meta_tx,
            progress_tx,
            event_tx,
        );

        // Fetcher must wait patiently instead of failing immediately while DHT is still `None`.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            meta_rx.try_recv().is_err(),
            "fetcher must not fail while SharedDht is still booting"
        );

        // Populate `SharedDht` after spawn and verify the fetcher picks it up automatically.
        let client =
            DhtClient::spawn_with_bootstrap("127.0.0.1:0", vec![mock_dht_addr.to_string()])
                .await
                .unwrap();
        *lock_dht(&shared_dht) = Some(client);

        let outcome = timeout(Duration::from_secs(10), meta_rx.recv())
            .await
            .expect("metadata fetch timed out after SharedDht was populated")
            .expect("outcome channel closed");
        match outcome {
            MetadataOutcome::Ready {
                info_hash: got_ih,
                meta,
                info_bytes: got_bytes,
            } => {
                assert_eq!(got_ih, info_hash);
                assert_eq!(meta.info.name, "late-dht.bin");
                assert_eq!(got_bytes, info_bytes);
            }
            MetadataOutcome::Failed { message, .. } => {
                panic!("expected MetadataOutcome::Ready, got Failed: {message}");
            }
        }

        // Verify connected peer snapshot progress was reported during the metadata exchange.
        let mut saw_connected = false;
        while let Ok(prog) = progress_rx.try_recv() {
            if let MetadataProgress::PeerConnected { peer, .. } = prog {
                if peer.addr == peer_addr.to_string() && peer.transport == "TCP" {
                    saw_connected = true;
                }
            }
        }
        assert!(
            saw_connected,
            "expected MetadataProgress::PeerConnected for the metadata peer"
        );

        fetch_handle.abort();
        peer_task.abort();
        dht_server_task.abort();
    }

    #[tokio::test]
    async fn fetching_metadata_supports_add_tracker_and_announce_all_trackers() {
        let hits_a = Arc::new(AtomicUsize::new(0));
        let hits_b = Arc::new(AtomicUsize::new(0));
        let (addr_a, task_a) =
            spawn_mock_http_tracker(bencode_tracker_ok(600, 3, &[]), Arc::clone(&hits_a)).await;
        let (addr_b, task_b) =
            spawn_mock_http_tracker(bencode_tracker_ok(600, 11, &[]), Arc::clone(&hits_b)).await;

        let url_a = format!("http://{addr_a}/announce");
        let url_b = format!("http://{addr_b}/announce");

        let engine = TorrentEngine::spawn_ipv4_only(0);
        engine
            .send(EngineCommand::UpdateSettings(Box::new(EngineSettings {
                enable_dht: false,
                enable_dht_new_torrents: false,
                enable_lpd: false,
                enable_upnp: false,
                ..EngineSettings::default()
            })))
            .await
            .unwrap();

        let tmp_dir = std::env::temp_dir().join(format!(
            "peercraft-magnet-manual-cmds-{}",
            std::process::id()
        ));
        let _ = fs::create_dir_all(&tmp_dir);

        let magnet_uri = format!(
            "magnet:?xt=urn:btih:2222222222222222222222222222222222222222&dn=manual-tr-test&tr={url_a}"
        );
        let info_hash = MagnetLink::parse(&magnet_uri).unwrap().info_hash;
        engine
            .send(EngineCommand::AddMagnet {
                uri: magnet_uri,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        let mut snap_rx = engine.snapshots();
        timeout(Duration::from_secs(5), async {
            loop {
                let snap = snap_rx.borrow_and_update().clone();
                if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                    if t.trackers
                        .iter()
                        .any(|tr| tr.url == url_a && tr.status == "working" && tr.seeds == 3)
                    {
                        break;
                    }
                }
                if snap_rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .expect("initial tracker_a did not reach working state");
        assert!(hits_a.load(Ordering::Acquire) >= 1);

        // Add a second tracker while `entry.shared` is `None` (`FetchingMetadata`).
        engine
            .send(EngineCommand::AddTracker {
                info_hash,
                url: url_b.clone(),
            })
            .await
            .unwrap();

        timeout(Duration::from_secs(5), async {
            loop {
                let snap = snap_rx.borrow_and_update().clone();
                if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                    if t.seeds == 11
                        && t.trackers
                            .iter()
                            .any(|tr| tr.url == url_b && tr.status == "working" && tr.seeds == 11)
                    {
                        break;
                    }
                }
                if snap_rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .expect("AddTracker during FetchingMetadata did not announce tracker_b");
        assert!(hits_b.load(Ordering::Acquire) >= 1);

        // Trigger AnnounceAllTrackers while still in `FetchingMetadata` (`entry.shared == None`).
        let before_a = hits_a.load(Ordering::Acquire);
        let before_b = hits_b.load(Ordering::Acquire);
        engine
            .send(EngineCommand::AnnounceAllTrackers(info_hash))
            .await
            .unwrap();

        timeout(Duration::from_secs(5), async {
            loop {
                if hits_a.load(Ordering::Acquire) > before_a
                    && hits_b.load(Ordering::Acquire) > before_b
                {
                    let snap = snap_rx.borrow_and_update().clone();
                    if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                        if t.trackers.iter().all(|tr| {
                            tr.status == "working" && !tr.announcing && tr.update_in_secs > 0
                        }) {
                            break;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("AnnounceAllTrackers during FetchingMetadata did not re-announce both trackers");

        assert!(engine.shutdown_with_timeout(Duration::from_secs(2)).await);
        task_a.abort();
        task_b.abort();
        let _ = fs::remove_dir_all(&tmp_dir);
    }
}
