//! `bt-engine`: Async BitTorrent coordinator orchestrating `bt-core`, `bt-net`, and `bt-storage`.
//!
//! Exposes a PhotoCraft-style handle ([`EngineHandle`]) with:
//! - an `mpsc` command channel (`EngineCommand`),
//! - a `watch` snapshot stream (`EngineSnapshot`) for `bt-ui`,
//! - a `broadcast` event stream (`EngineEvent`) for observers/tests.

pub mod choker;
mod magnet;
pub mod rate_limit;
pub mod session;

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::net::{IpAddr, SocketAddr, SocketAddrV4};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bt_core::extension::{
    ExtendedHandshake, MetadataMessage, PexMessage, EXTENDED_HANDSHAKE_ID, LOCAL_UT_METADATA_ID,
    LOCAL_UT_PEX_ID, PEX_FLAG_SEED,
};
use bt_core::{
    blocks_for_piece, decode_peer_id, lookup_country, sanitize_client_version, AddTorrentOptions,
    BencodeValue, Bitfield, BlockSpec, EngineCommand, EngineEvent, EngineSettings, EngineSnapshot,
    FileMode, FileSnapshot, InfoHash, MagnetLink, Metainfo, PeerId, PeerMessage, PeerSnapshot,
    PeerState, PiecePicker, SpeedWindow, TorrentPriority, TorrentProperties, TorrentSnapshot,
    TorrentStatus, TrackerSnapshot, DEFAULT_BLOCK_SIZE,
};
use bt_net::{
    announce, map_inbound_port, scrape, AnnounceEvent, AnnounceRequest, DhtClient, PeerConnError,
    PeerConnection,
};
use bt_storage::{FilePieceStore, PieceStore};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{interval, timeout};

use crate::choker::{Choker, RECHOKE_INTERVAL};
use crate::magnet::{log_event, spawn_metadata_fetcher, MetadataOutcome};
use crate::rate_limit::TokenBucketLimiter;
use crate::session::{load_session, load_settings, save_session, save_settings, SavedTorrent};

const PIECE_BLOCK_TIMEOUT: Duration = Duration::from_secs(12);
const CHOKE_ROTATE_TIMEOUT: Duration = Duration::from_secs(15);
const IDLE_POLL_TIMEOUT: Duration = Duration::from_secs(2);
const SEEDING_REANNOUNCE_INTERVAL: Duration = Duration::from_secs(300);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(75);
const PEX_INTERVAL: Duration = Duration::from_secs(60);
const DHT_ANNOUNCE_INTERVAL: Duration = Duration::from_secs(15 * 60);
const SCRAPE_INTERVAL: Duration = Duration::from_secs(10 * 60);
const MAX_PEX_PEERS_PER_MSG: usize = 50;
const DHT_QUERY_INTERVAL: Duration = Duration::from_secs(45);
const DHT_SEEDING_QUERY_INTERVAL: Duration = Duration::from_secs(3 * 60);
const KNOWN_SEEDER_COOLDOWN: Duration = Duration::from_secs(15 * 60);
const SPEED_WINDOW_MS: u64 = 3_000;
const PIPELINE_DEPTH: usize = 24;
const MAX_UPLOAD_BLOCK_LEN: usize = 128 * 1024;

type SharedRegistry = Arc<Mutex<HashMap<InfoHash, Arc<Mutex<SharedDownloadState>>>>>;
type BannedIps = Arc<Mutex<HashSet<IpAddr>>>;
type SharedSettings = Arc<Mutex<EngineSettings>>;
type SharedDht = Arc<Mutex<Option<DhtClient>>>;
type SharedGlobalConns = Arc<AtomicUsize>;

/// Engine-wide shared connection counter and global token-bucket bandwidth limiters.
#[derive(Clone)]
struct EngineResources {
    global_conns: SharedGlobalConns,
    down_limiter: TokenBucketLimiter,
    up_limiter: TokenBucketLimiter,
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

fn udp_trackers_enabled(settings: &SharedSettings) -> bool {
    lock_settings(settings).enable_udp_trackers
}

/// Cloneable handle used by `bt-ui`, CLIs, or tests to drive [`TorrentEngine`].
#[derive(Clone)]
pub struct EngineHandle {
    cmd_tx: mpsc::Sender<EngineCommand>,
    snapshot_rx: watch::Receiver<EngineSnapshot>,
    event_tx: broadcast::Sender<EngineEvent>,
    listen_addr: Option<SocketAddr>,
    peer_id: PeerId,
    dht: SharedDht,
    registry: SharedRegistry,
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

    /// Returns the bound TCP listener address for inbound seeding connections, if bound.
    pub const fn listen_addr(&self) -> Option<SocketAddr> {
        self.listen_addr
    }

    /// Replaces the engine's active BEP 5 DHT client (useful for custom bootstrap or tests).
    pub fn set_dht_client(&self, client: Option<DhtClient>) {
        *lock_dht(&self.dht) = client;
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
        let port = self.listen_addr.map_or(6881, |a| a.port());
        let dht = lock_dht(&self.dht).clone();
        let event_tx = self.event_tx.clone();
        tokio::spawn(async move {
            let res = match MagnetLink::parse(&uri) {
                Ok(magnet) => {
                    magnet::fetch(
                        magnet.info_hash,
                        &magnet.trackers,
                        peer_id,
                        port,
                        dht,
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

struct ManagedTorrent {
    snapshot: TorrentSnapshot,
    desired_status: TorrentStatus,
    torrent_bytes: Option<Vec<u8>>,
    magnet_uri: Option<String>,
    download_dir: PathBuf,
    magnet_trackers: Vec<String>,
    selected_files: Vec<bool>,
    shared: Option<Arc<Mutex<SharedDownloadState>>>,
    task: Option<JoinHandle<()>>,
}

struct SharedDownloadState {
    meta: Metainfo,
    store: FilePieceStore,
    our_bitfield: Bitfield,
    wanted_pieces: Bitfield,
    in_flight: Bitfield,
    availability: Vec<u32>,
    downloaded_bytes: u64,
    uploaded_bytes: u64,
    down_speed: SpeedWindow,
    up_speed: SpeedWindow,
    started_at: Instant,
    seeds: usize,
    priority: TorrentPriority,
    sequential_download: bool,
    status: TorrentStatus,
    desired_status: TorrentStatus,
    checked_on_disk: bool,
    properties: TorrentProperties,
    trackers: Vec<TrackerSnapshot>,
    peers: HashMap<SocketAddr, PeerSnapshot>,
    peer_up_speeds: HashMap<SocketAddr, SpeedWindow>,
    choker: Choker,
    disconnected_peers: HashSet<SocketAddr>,
    have_tx: broadcast::Sender<u32>,
    peer_feed_tx: broadcast::Sender<SocketAddr>,
    last_dht_query: Option<Instant>,
    last_dht_announce: Option<Instant>,
    seeder_cooldowns: HashMap<SocketAddr, Instant>,
    global_conns: SharedGlobalConns,
    global_down_limiter: TokenBucketLimiter,
    global_up_limiter: TokenBucketLimiter,
    torrent_down_limiter: TokenBucketLimiter,
    torrent_up_limiter: TokenBucketLimiter,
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

    fn begin_new_run(&mut self) -> u64 {
        self.run_generation = self.run_generation.wrapping_add(1).max(1);
        let (tx, _) = watch::channel(false);
        self.cancel_tx = tx;
        self.run_generation
    }

    fn cancel_current_run(&mut self) {
        self.run_generation = self.run_generation.wrapping_add(1).max(1);
        let _ = self.cancel_tx.send(true);
    }

    fn mark_seeder_cooldown(&mut self, addr: SocketAddr) {
        self.seeder_cooldowns.insert(addr, Instant::now());
    }

    fn is_on_seeder_cooldown(&self, addr: &SocketAddr) -> bool {
        self.seeder_cooldowns
            .get(addr)
            .is_some_and(|t| t.elapsed() < KNOWN_SEEDER_COOLDOWN)
    }

    /// Returns `true` when every wanted piece has been downloaded & verified.
    fn is_wanted_complete(&self) -> bool {
        (0..self.our_bitfield.num_pieces())
            .all(|i| !self.wanted_pieces.has_piece(i) || self.our_bitfield.has_piece(i))
    }

    /// Bitfield treating unwanted pieces as already satisfied for `PiecePicker`.
    fn effective_have_bitfield(&self) -> Bitfield {
        let mut bf = self.our_bitfield.clone();
        for i in 0..bf.num_pieces() {
            if !self.wanted_pieces.has_piece(i) {
                bf.set_piece(i);
            }
        }
        bf
    }
}

/// Async BitTorrent engine coordinator.
pub struct TorrentEngine;

impl TorrentEngine {
    /// Spawns the engine without disk session persistence (ideal for tests and CLI).
    pub fn spawn(listen_port: u16) -> EngineHandle {
        Self::spawn_with_session(listen_port, None)
    }

    /// Spawns the engine coordinator with optional session persistence at `session_path`.
    pub fn spawn_with_session(listen_port: u16, session_path: Option<PathBuf>) -> EngineHandle {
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
        let engine_res = EngineResources {
            global_conns: Arc::new(AtomicUsize::new(0)),
            down_limiter: TokenBucketLimiter::new(
                initial_settings.max_download_kbps.saturating_mul(1024),
            ),
            up_limiter: TokenBucketLimiter::new(
                initial_settings.max_upload_kbps.saturating_mul(1024),
            ),
        };
        let shared_settings: SharedSettings = Arc::new(Mutex::new(initial_settings));

        let (internal_tx, mut internal_rx) = mpsc::channel::<InternalUpdate>(256);

        // Spawn incoming TCP listener for seeding
        if let Some(tcp_listener) = listener {
            let reg_in = Arc::clone(&registry);
            let banned_in = Arc::clone(&banned_ips);
            let settings_in = Arc::clone(&shared_settings);
            let global_conns_in = Arc::clone(&engine_res.global_conns);
            let internal_in = internal_tx.clone();
            let event_in = event_tx.clone();
            tokio::spawn(async move {
                run_inbound_listener(
                    tcp_listener,
                    peer_id,
                    reg_in,
                    banned_in,
                    settings_in,
                    global_conns_in,
                    internal_in,
                    event_in,
                )
                .await;
            });

            // Trigger UPnP / NAT-PMP port mapping on real app startup
            if session_path.is_some() {
                let (upnp, nat_pmp) = {
                    let s = lock_settings(&shared_settings);
                    (s.enable_upnp, s.enable_nat_pmp)
                };
                spawn_port_mapping(effective_port, upnp, nat_pmp, event_tx.clone());
            }
        }

        let reg_coord = Arc::clone(&registry);
        let banned_coord = Arc::clone(&banned_ips);
        let settings_coord = Arc::clone(&shared_settings);
        let res_coord = engine_res.clone();
        let shared_dht: SharedDht = Arc::new(Mutex::new(None));
        let dht_coord = Arc::clone(&shared_dht);
        let enable_dht_on_start =
            session_path.is_some() && lock_settings(&shared_settings).enable_dht;
        tokio::spawn(async move {
            if enable_dht_on_start {
                match DhtClient::spawn_public().await {
                    Ok(client) => {
                        *lock_dht(&dht_coord) = Some(client);
                        let _ = event_tx_bg.send(EngineEvent::Log {
                            info_hash: None,
                            message: format!(
                                "[{}] [dht] started BEP 5 DHT and bootstrapping against public routers",
                                magnet::timestamp_hms()
                            ),
                        });
                    }
                    Err(err) => {
                        let _ = event_tx_bg.send(EngineEvent::Log {
                            info_hash: None,
                            message: format!(
                                "[{}] [dht] failed to bind UDP socket: {err}",
                                magnet::timestamp_hms()
                            ),
                        });
                    }
                }
            }

            let mut torrents: HashMap<InfoHash, ManagedTorrent> = HashMap::new();
            let mut tracker_tasks: HashMap<(InfoHash, String), JoinHandle<()>> = HashMap::new();
            let (meta_tx, mut meta_rx) = mpsc::channel::<MetadataOutcome>(32);
            let mut speed_tick = interval(Duration::from_secs(1));
            let mut last_dht_nodes = 0usize;

            // Reload persisted session on startup — always start restored torrents in Checking at 0.0%
            if let Some(ref sp) = session_path {
                for saved in load_session(sp) {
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
                    let restored_hash = if let Some(bytes) = saved.torrent_bytes {
                        let fast_resume = Some(FastResumeData {
                            bitfield_bytes: saved.verified_bitfield,
                            fingerprints: saved.file_fingerprints,
                            downloaded_bytes: saved.downloaded_bytes,
                            custom_trackers: saved.custom_trackers,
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
                            peer_id,
                            effective_port,
                            &dht_coord,
                            &mut torrents,
                            &meta_tx,
                            &event_tx_bg,
                            &snapshot_tx,
                        )
                    } else {
                        None
                    };
                    if let Some(ih) = restored_hash {
                        if saved_queue_pos > 0 {
                            if let Some(entry) = torrents.get_mut(&ih) {
                                entry.snapshot.queue_position = saved_queue_pos;
                            }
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
                    &meta_tx,
                    &internal_tx,
                    &event_tx_bg,
                    &snapshot_tx,
                );
            }

            loop {
                tokio::select! {
                    _ = speed_tick.tick() => {
                        let mut changed = false;
                        for entry in torrents.values_mut() {
                            if entry.task.as_ref().is_some_and(JoinHandle::is_finished) {
                                entry.task = None;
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
                                let st_ref = &mut *st;
                                for (&peer_addr, ps) in &mut st_ref.peers {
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
                            }
                        }
                        let dht_nodes = current_dht_nodes(&dht_coord);
                        if dht_nodes != last_dht_nodes {
                            last_dht_nodes = dht_nodes;
                            changed = true;
                        }
                        if changed {
                            publish_snapshot_with_dht(&torrents, dht_nodes, &snapshot_tx);
                        }
                    }
                    Some(cmd) = cmd_rx.recv() => {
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
                                handle_add_magnet(
                                    &uri,
                                    opts,
                                    peer_id,
                                    effective_port,
                                    &dht_coord,
                                    &mut torrents,
                                    &meta_tx,
                                    &event_tx_bg,
                                    &snapshot_tx,
                                );
                                should_persist = true;
                                should_eval_queue = true;
                            }
                            EngineCommand::AddMagnetConfigured { uri, options } => {
                                handle_add_magnet(
                                    &uri,
                                    options,
                                    peer_id,
                                    effective_port,
                                    &dht_coord,
                                    &mut torrents,
                                    &meta_tx,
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
                                    entry.selected_files = selected_files.clone();
                                    for (i, f) in entry.snapshot.files.iter_mut().enumerate() {
                                        f.selected = selected_files.get(i).copied().unwrap_or(true);
                                    }
                                    if let Some(ref shared) = entry.shared {
                                        let mut st = lock_state(shared);
                                        st.wanted_pieces =
                                            compute_wanted_pieces(&st.meta.info, &selected_files);
                                    }
                                    publish_snapshot(&torrents, &snapshot_tx);
                                    should_persist = true;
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
                                    entry.snapshot.trackers = new_trackers.clone();
                                    entry.snapshot.properties = props.clone();
                                    if let Some(ref shared) = entry.shared {
                                        {
                                            let mut st = lock_state(shared);
                                            st.torrent_down_limiter.set_rate_bps(
                                                props.max_download_kbps.saturating_mul(1024),
                                            );
                                            st.torrent_up_limiter.set_rate_bps(
                                                props.max_upload_kbps.saturating_mul(1024),
                                            );
                                            st.meta.announce_list = dedup_tiers;
                                            st.trackers = new_trackers;
                                            st.properties = props;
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
                                            }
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
                                                    tracker_tasks.insert((info_hash, url.clone()), handle)
                                                {
                                                    old.abort();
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
                                        let (downloaded, uploaded, left) = {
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
                                            (st.downloaded_bytes, st.uploaded_bytes, left)
                                        };
                                        let req = AnnounceRequest {
                                            info_hash,
                                            peer_id,
                                            port: effective_port,
                                            uploaded,
                                            downloaded,
                                            left,
                                            compact: true,
                                            event: None,
                                        };
                                        let shared_tr = Arc::clone(shared);
                                        let internal_tr = internal_tx.clone();
                                        let event_tr = event_tx_bg.clone();
                                        let url_task = url.clone();
                                        let do_scrape = lock_settings(&settings_coord).enable_scrape;
                                        let handle = tokio::spawn(async move {
                                            log_event(
                                                &event_tr,
                                                info_hash,
                                                format!("[tracker] manual announce to {url_task}"),
                                            );
                                            match announce(&url_task, &req).await {
                                                Ok(resp) => {
                                                    let seeds = resp.complete.unwrap_or(0) as usize;
                                                    let peers = resp.peers.len();
                                                    let (fed, seeding_now) = {
                                                        let mut st = lock_state(&shared_tr);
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
                                                            tr.update_in_secs = resp.interval.max(60);
                                                            tr.status = "working".to_owned();
                                                        }
                                                        let mut fed = 0usize;
                                                        for peer_addr in &resp.peers {
                                                            if !st.peers.contains_key(peer_addr)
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
                                    for tr in &mut entry.snapshot.trackers {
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
                                        let (downloaded, uploaded, left) = {
                                            let mut st = lock_state(shared);
                                            for tr in &mut st.trackers {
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
                                            (st.downloaded_bytes, st.uploaded_bytes, left)
                                        };
                                        for url in urls {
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
                                                port: effective_port,
                                                uploaded,
                                                downloaded,
                                                left,
                                                compact: true,
                                                event: None,
                                            };
                                            let shared_tr = Arc::clone(shared);
                                            let internal_tr = internal_tx.clone();
                                            let event_tr = event_tx_bg.clone();
                                            let url_task = url.clone();
                                            let handle = tokio::spawn(async move {
                                                log_event(
                                                    &event_tr,
                                                    info_hash,
                                                    format!(
                                                        "[tracker] manual announce to {url_task}"
                                                    ),
                                                );
                                                match announce(&url_task, &req).await {
                                                    Ok(resp) => {
                                                        let seeds =
                                                            resp.complete.unwrap_or(0) as usize;
                                                        let peers = resp.peers.len();
                                                        let (fed, seeding_now) = {
                                                            let mut st = lock_state(&shared_tr);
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
                                                                tr.update_in_secs =
                                                                    resp.interval.max(60);
                                                                tr.status = "working".to_owned();
                                                            }
                                                            let mut fed = 0usize;
                                                            for peer_addr in &resp.peers {
                                                                if !st.peers.contains_key(peer_addr)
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
                                    }
                                    publish_snapshot(&torrents, &snapshot_tx);
                                }
                            }
                            EngineCommand::ForceRecheck(info_hash) => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    if let Some(task) = entry.task.take() {
                                        task.abort();
                                    }
                                    let prev_desired = match entry.snapshot.status {
                                        TorrentStatus::Paused => TorrentStatus::Paused,
                                        TorrentStatus::Stopped => TorrentStatus::Stopped,
                                        TorrentStatus::Checking => entry.desired_status,
                                        _ => TorrentStatus::Downloading,
                                    };
                                    entry.desired_status = prev_desired;
                                    if let Some(ref shared) = entry.shared {
                                        let num_pieces = {
                                            let mut st = lock_state(shared);
                                            let n = st.meta.num_pieces();
                                            st.our_bitfield = Bitfield::new(n);
                                            st.in_flight = Bitfield::new(n);
                                            st.downloaded_bytes = 0;
                                            st.down_speed.reset();
                                            st.up_speed.reset();
                                            st.peers.clear();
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
                                    }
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
                                let settings = *new_settings;
                                let (upnp, nat_pmp, enable_dht, down_bps, up_bps) = (
                                    settings.enable_upnp,
                                    settings.enable_nat_pmp,
                                    settings.enable_dht,
                                    settings.max_download_kbps.saturating_mul(1024),
                                    settings.max_upload_kbps.saturating_mul(1024),
                                );
                                if let Some(ref sp) = settings_path {
                                    let _ = save_settings(sp, &settings);
                                }
                                *lock_settings(&settings_coord) = settings;
                                res_coord.down_limiter.set_rate_bps(down_bps);
                                res_coord.up_limiter.set_rate_bps(up_bps);
                                for entry in torrents.values() {
                                    if let Some(ref shared) = entry.shared {
                                        let mut st = lock_state(shared);
                                        let seeding = st.our_bitfield.is_complete();
                                        let slots = effective_upload_slots(&st, &settings_coord);
                                        st.choker.rechoke(seeding, slots, false);
                                    }
                                }
                                let _ = event_tx_bg.send(EngineEvent::Log {
                                    info_hash: None,
                                    message: format!(
                                        "[{}] [settings] updated global preferences",
                                        magnet::timestamp_hms()
                                    ),
                                });
                                if enable_dht {
                                    let needs_start = lock_dht(&dht_coord).is_none();
                                    if needs_start {
                                        if let Ok(client) = DhtClient::spawn_public().await {
                                            *lock_dht(&dht_coord) = Some(client);
                                        }
                                    }
                                } else {
                                    *lock_dht(&dht_coord) = None;
                                    last_dht_nodes = 0;
                                    publish_snapshot_with_dht(&torrents, 0, &snapshot_tx);
                                }
                                if upnp || nat_pmp {
                                    spawn_port_mapping(
                                        effective_port,
                                        upnp,
                                        nat_pmp,
                                        event_tx_bg.clone(),
                                    );
                                }
                                should_eval_queue = true;
                            }
                            EngineCommand::DisconnectPeer { info_hash, addr } => {
                                if let Ok(sock) = addr.parse::<SocketAddr>() {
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
                                    .or_else(|| ip.parse::<SocketAddr>().ok().map(|s| s.ip()));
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
                                        st.cancel_current_run();
                                        st.status = TorrentStatus::Paused;
                                        st.desired_status = TorrentStatus::Paused;
                                        st.down_speed.reset();
                                        st.up_speed.reset();
                                        st.peers.clear();
                                        st.peer_up_speeds.clear();
                                        st.choker.clear();
                                    }
                                    entry.desired_status = TorrentStatus::Paused;
                                    entry.snapshot.status = TorrentStatus::Paused;
                                    entry.snapshot.connected_peers = 0;
                                    entry.snapshot.download_rate_bps = 0;
                                    entry.snapshot.upload_rate_bps = 0;
                                    entry.snapshot.peers.clear();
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
                                        st.cancel_current_run();
                                        st.status = TorrentStatus::Stopped;
                                        st.desired_status = TorrentStatus::Stopped;
                                        st.down_speed.reset();
                                        st.up_speed.reset();
                                        st.peers.clear();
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
                                                let target = if st.our_bitfield.is_complete() {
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
                                            entry.task = Some(spawn_metadata_fetcher(
                                                info_hash,
                                                entry.magnet_trackers.clone(),
                                                peer_id,
                                                effective_port,
                                                lock_dht(&dht_coord).clone(),
                                                meta_tx.clone(),
                                                event_tx_bg.clone(),
                                            ));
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
                            EngineCommand::Remove { info_hash, delete_files } => {
                                if let Some(mut entry) = torrents.remove(&info_hash) {
                                    if let Some(task) = entry.task.take() {
                                        task.abort();
                                    }
                                    if delete_files {
                                        if let Some(ref shared) = entry.shared {
                                            let _ = lock_state(shared).store.delete_files_on_disk();
                                        }
                                    }
                                    lock_registry(&reg_coord).remove(&info_hash);
                                    normalize_queue_positions(&mut torrents);
                                    let _ = event_tx_bg.send(EngineEvent::TorrentRemoved(info_hash));
                                    publish_snapshot(&torrents, &snapshot_tx);
                                    should_persist = true;
                                    should_eval_queue = true;
                                }
                            }
                            EngineCommand::Shutdown => {
                                if let Some(ref sp) = session_path {
                                    persist_torrents(sp, &torrents);
                                }
                                for (_, mut entry) in torrents.drain() {
                                    if let Some(task) = entry.task.take() {
                                        task.abort();
                                    }
                                }
                                lock_registry(&reg_coord).clear();
                                publish_snapshot(&torrents, &snapshot_tx);
                                break;
                            }
                        }
                        if should_eval_queue {
                            evaluate_queue(
                                &mut torrents,
                                &mut tracker_tasks,
                                peer_id,
                                effective_port,
                                &banned_coord,
                                &settings_coord,
                                &dht_coord,
                                &meta_tx,
                                &internal_tx,
                                &event_tx_bg,
                                &snapshot_tx,
                            );
                        }
                        if should_persist {
                            if let Some(ref sp) = session_path {
                                persist_torrents(sp, &torrents);
                            }
                        }
                    }
                    Some(outcome) = meta_rx.recv() => {
                        match outcome {
                            MetadataOutcome::Ready { info_hash, meta, info_bytes } => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    if matches!(
                                        entry.snapshot.status,
                                        TorrentStatus::Stopped | TorrentStatus::Paused
                                    ) {
                                        continue;
                                    }
                                    let meta = *meta;
                                    let num_pieces = meta.num_pieces();
                                    let canonical_dir = canonicalize_dir(&entry.download_dir);
                                    let shared = build_shared_state(
                                        meta.clone(),
                                        &canonical_dir,
                                        entry.snapshot.priority,
                                        entry.snapshot.sequential_download,
                                        TorrentStatus::Downloading,
                                        TorrentStatus::Downloading,
                                        &entry.selected_files,
                                        res_coord.clone(),
                                    );
                                    lock_registry(&reg_coord).insert(info_hash, Arc::clone(&shared));

                                    entry.torrent_bytes = Some(build_torrent_bytes(&info_bytes, &meta.tracker_tiers()));
                                    entry.snapshot.name = meta.info.name.clone();
                                    entry.snapshot.total_bytes = meta.total_length();
                                    entry.snapshot.piece_length = meta.info.piece_length;
                                    entry.snapshot.num_pieces = num_pieces;
                                    entry.snapshot.pieces = Bitfield::new(num_pieces);
                                    entry.snapshot.completed_pieces = 0;
                                    entry.snapshot.files = build_file_snapshots(&meta, &entry.selected_files);
                                    entry.snapshot.trackers = build_initial_trackers(&meta);
                                    entry.snapshot.properties = TorrentProperties {
                                        tracker_tiers: meta.tracker_tiers(),
                                        ..TorrentProperties::default()
                                    };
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
                                        &meta_tx,
                                        &internal_tx,
                                        &event_tx_bg,
                                        &snapshot_tx,
                                    );
                                    if let Some(ref sp) = session_path {
                                        persist_torrents(sp, &torrents);
                                    }
                                }
                            }
                            MetadataOutcome::Failed { info_hash, message } => {
                                if let Some(entry) = torrents.get_mut(&info_hash) {
                                    entry.task = None;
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
                                        &meta_tx,
                                        &internal_tx,
                                        &event_tx_bg,
                                        &snapshot_tx,
                                    );
                                }
                            }
                        }
                    }
                    Some(update) = internal_rx.recv() => {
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
                            let status_changed = entry.snapshot.status != update.status;
                            let pieces_changed =
                                entry.snapshot.completed_pieces != update.pieces.count_ones()
                                    && update.status != TorrentStatus::Checking;
                            entry.snapshot.downloaded_bytes = update.downloaded_bytes;
                            entry.snapshot.uploaded_bytes = update.uploaded_bytes;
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
                            entry.snapshot.progress = if entry.snapshot.total_bytes == 0 {
                                1.0
                            } else {
                                (update.downloaded_bytes as f32 / entry.snapshot.total_bytes as f32)
                                    .clamp(0.0, 1.0)
                            };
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
                                    &meta_tx,
                                    &internal_tx,
                                    &event_tx_bg,
                                    &snapshot_tx,
                                );
                            }
                            if status_changed || pieces_changed {
                                if let Some(ref sp) = session_path {
                                    persist_torrents(sp, &torrents);
                                }
                            }
                        }
                    }
                    else => break,
                }
            }
        });

        EngineHandle {
            cmd_tx,
            snapshot_rx,
            event_tx,
            listen_addr,
            peer_id,
            dht: shared_dht,
            registry,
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
    event_tx: broadcast::Sender<EngineEvent>,
) {
    tokio::spawn(async move {
        let ts = magnet::timestamp_hms();
        let message = match map_inbound_port(local_port, enable_upnp, enable_nat_pmp).await {
            Ok(mapped) => format!(
                "[{ts}] [portmap] mapped external {} {}:{} -> local TCP :{}",
                mapped.protocol, mapped.external_ip, mapped.external_port, local_port
            ),
            Err(err) => format!("[{ts}] [portmap] {err}"),
        };
        let _ = event_tx.send(EngineEvent::Log {
            info_hash: None,
            message,
        });
    });
}

fn persist_torrents(path: &Path, torrents: &HashMap<InfoHash, ManagedTorrent>) {
    let entries: Vec<SavedTorrent> = torrents
        .values()
        .map(|m| {
            let status = if m.snapshot.status == TorrentStatus::Checking {
                m.desired_status
            } else {
                m.snapshot.status
            };
            let (verified_bitfield, file_fingerprints, downloaded_bytes) =
                if let Some(ref shared) = m.shared {
                    let st = lock_state(shared);
                    if st.checked_on_disk {
                        (
                            Some(st.our_bitfield.as_bytes().to_vec()),
                            st.store.file_fingerprints(),
                            st.downloaded_bytes,
                        )
                    } else {
                        (None, Vec::new(), 0)
                    }
                } else {
                    (None, Vec::new(), 0)
                };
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
                verified_bitfield,
                file_fingerprints,
                downloaded_bytes,
                custom_trackers,
                sequential_download: m.snapshot.sequential_download,
                queue_position: m.snapshot.queue_position,
            }
        })
        .collect();
    let _ = save_session(path, &entries);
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

#[allow(clippy::too_many_arguments)]
fn build_shared_state(
    meta: Metainfo,
    download_dir: &Path,
    priority: TorrentPriority,
    sequential_download: bool,
    status: TorrentStatus,
    desired_status: TorrentStatus,
    selected_files: &[bool],
    res: EngineResources,
) -> Arc<Mutex<SharedDownloadState>> {
    let num_pieces = meta.num_pieces();
    let initial_trackers = build_initial_trackers(&meta);
    let wanted_pieces = compute_wanted_pieces(&meta.info, selected_files);
    let properties = TorrentProperties {
        tracker_tiers: meta.tracker_tiers(),
        ..TorrentProperties::default()
    };
    let (have_tx, _) = broadcast::channel(256);
    let (peer_feed_tx, _) = broadcast::channel(256);
    let (cancel_tx, _) = watch::channel(false);
    Arc::new(Mutex::new(SharedDownloadState {
        store: FilePieceStore::new(meta.info.clone(), download_dir),
        meta,
        our_bitfield: Bitfield::new(num_pieces),
        wanted_pieces,
        in_flight: Bitfield::new(num_pieces),
        availability: vec![0u32; num_pieces],
        downloaded_bytes: 0,
        uploaded_bytes: 0,
        down_speed: SpeedWindow::new(SPEED_WINDOW_MS),
        up_speed: SpeedWindow::new(SPEED_WINDOW_MS),
        started_at: Instant::now(),
        seeds: 0,
        priority,
        sequential_download,
        status,
        desired_status,
        checked_on_disk: false,
        properties,
        trackers: initial_trackers,
        peers: HashMap::new(),
        peer_up_speeds: HashMap::new(),
        choker: Choker::new(),
        disconnected_peers: HashSet::new(),
        have_tx,
        peer_feed_tx,
        last_dht_query: None,
        last_dht_announce: None,
        seeder_cooldowns: HashMap::new(),
        global_conns: res.global_conns,
        global_down_limiter: res.down_limiter,
        global_up_limiter: res.up_limiter,
        torrent_down_limiter: TokenBucketLimiter::new(0),
        torrent_up_limiter: TokenBucketLimiter::new(0),
        run_generation: 1,
        cancel_tx,
    }))
}

fn compute_wanted_pieces(info: &bt_core::Info, selected_files: &[bool]) -> Bitfield {
    let num_pieces = info.pieces.len();
    let mut wanted = Bitfield::new(num_pieces);
    if selected_files.is_empty() || selected_files.iter().all(|&b| b) {
        for i in 0..num_pieces {
            wanted.set_piece(i);
        }
        return wanted;
    }

    let piece_len = info.piece_length.max(1);
    match &info.mode {
        FileMode::SingleFile { .. } => {
            if selected_files.first().copied().unwrap_or(true) {
                for i in 0..num_pieces {
                    wanted.set_piece(i);
                }
            }
        }
        FileMode::MultiFile { files } => {
            let mut offset = 0u64;
            for (idx, f) in files.iter().enumerate() {
                let end = offset.saturating_add(f.length);
                if selected_files.get(idx).copied().unwrap_or(true) && f.length > 0 {
                    let first_piece = (offset / piece_len) as usize;
                    let last_piece = ((end - 1) / piece_len) as usize;
                    for p in first_piece..=last_piece.min(num_pieces.saturating_sub(1)) {
                        wanted.set_piece(p);
                    }
                }
                offset = end;
            }
        }
    }
    wanted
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
    peer_id: PeerId,
    listen_port: u16,
    dht: &SharedDht,
    torrents: &mut HashMap<InfoHash, ManagedTorrent>,
    meta_tx: &mpsc::Sender<MetadataOutcome>,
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
            let magnet_trackers = magnet.trackers.clone();
            let trackers = magnet
                .trackers
                .into_iter()
                .enumerate()
                .map(|(tier, url)| TrackerSnapshot {
                    tier,
                    url,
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
                download_rate_bps: 0,
                upload_rate_bps: 0,
                connected_peers: 0,
                seeds: 0,
                progress: 0.0,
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
                    ..TorrentProperties::default()
                },
                sequential_download: options.sequential_download,
                queue_position,
            };
            let task = if options.start_torrent {
                log_event(
                    event_tx,
                    info_hash,
                    format!(
                        "[magnet] added; fetching metadata via {} tracker(s)",
                        magnet_trackers.len()
                    ),
                );
                Some(spawn_metadata_fetcher(
                    info_hash,
                    magnet_trackers.clone(),
                    peer_id,
                    listen_port,
                    lock_dht(dht).clone(),
                    meta_tx.clone(),
                    event_tx.clone(),
                ))
            } else {
                None
            };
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
                    shared: None,
                    task,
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
            let files = build_file_snapshots(&meta, &options.selected_files);
            let trackers = build_initial_trackers(&meta);
            let properties = TorrentProperties {
                tracker_tiers: meta.tracker_tiers(),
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
                &options.selected_files,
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
                                let is_complete = bf.is_complete();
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
                                let have_count = bf.count_ones();
                                st.our_bitfield = bf.clone();
                                st.downloaded_bytes = fr.downloaded_bytes.min(total_bytes);
                                st.checked_on_disk = true;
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

            let progress = if total_bytes == 0 {
                1.0
            } else {
                (initial_downloaded as f32 / total_bytes as f32).clamp(0.0, 1.0)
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
                download_rate_bps: 0,
                upload_rate_bps: 0,
                connected_peers: 0,
                seeds: 0,
                progress,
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
                    selected_files: options.selected_files,
                    shared: Some(shared),
                    task,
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

fn build_file_snapshots(meta: &Metainfo, selected_files: &[bool]) -> Vec<FileSnapshot> {
    match &meta.info.mode {
        FileMode::SingleFile { length } => vec![FileSnapshot {
            path: meta.info.name.clone(),
            size: *length,
            selected: selected_files.first().copied().unwrap_or(true),
        }],
        FileMode::MultiFile { files } => files
            .iter()
            .enumerate()
            .map(|(i, f)| FileSnapshot {
                path: f.path.join("/"),
                size: f.length,
                selected: selected_files.get(i).copied().unwrap_or(true),
            })
            .collect(),
    }
}

fn trackers_from_tiers(tiers: &[Vec<String>]) -> Vec<TrackerSnapshot> {
    let mut out = Vec::new();
    for (tier_idx, tier) in tiers.iter().enumerate() {
        for url in tier {
            out.push(TrackerSnapshot {
                tier: tier_idx,
                url: url.clone(),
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
    download_rate_bps: u64,
    upload_rate_bps: u64,
    connected_peers: usize,
    seeds: usize,
    status: TorrentStatus,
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
        download_rate_bps,
        upload_rate_bps,
        connected_peers: peers.len(),
        seeds: st.seeds,
        status: effective_status,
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
        let _ = internal_tx.send(upd).await;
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
    meta_tx: &mpsc::Sender<MetadataOutcome>,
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

    let mut eligible: Vec<(InfoHash, usize, String, bool)> = torrents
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
                .is_some_and(|s| lock_state(s).our_bitfield.is_complete());
            (
                ih,
                m.snapshot.queue_position,
                m.snapshot.name.clone(),
                is_complete,
            )
        })
        .collect();
    eligible.sort_by(|a, b| {
        a.1.cmp(&b.1)
            .then_with(|| a.2.cmp(&b.2))
            .then_with(|| a.0.as_bytes().cmp(b.0.as_bytes()))
    });

    let mut active_down = 0usize;
    let mut active_seeds = 0usize;
    let mut should_be_active: HashMap<InfoHash, bool> = HashMap::new();

    // First allocate slots to downloading torrents by queue order.
    for &(ih, _, _, is_complete) in &eligible {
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
    for &(ih, _, _, is_complete) in &eligible {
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
    for (ih, _, _, _) in eligible {
        let active = should_be_active.get(&ih).copied().unwrap_or(false);
        let Some(entry) = torrents.get_mut(&ih) else {
            continue;
        };
        if !active && entry.snapshot.status != TorrentStatus::Queued {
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
                    let target = if st.our_bitfield.is_complete() {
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
                entry.task = Some(spawn_metadata_fetcher(
                    ih,
                    entry.magnet_trackers.clone(),
                    peer_id,
                    effective_port,
                    lock_dht(dht_coord).clone(),
                    meta_tx.clone(),
                    event_tx.clone(),
                ));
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

fn publish_snapshot(
    torrents: &HashMap<InfoHash, ManagedTorrent>,
    tx: &watch::Sender<EngineSnapshot>,
) {
    let dht_nodes = tx.borrow().dht_nodes;
    publish_snapshot_with_dht(torrents, dht_nodes, tx);
}

fn publish_snapshot_with_dht(
    torrents: &HashMap<InfoHash, ManagedTorrent>,
    dht_nodes: usize,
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
    internal_tx: mpsc::Sender<InternalUpdate>,
    event_tx: broadcast::Sender<EngineEvent>,
) {
    loop {
        let Ok((stream, addr)) = listener.accept().await else {
            continue;
        };
        if lock_banned(&banned).contains(&addr.ip()) {
            continue;
        }
        let max_global = lock_settings(&settings).max_global_connections;
        let Some(conn_guard) = GlobalConnGuard::try_acquire(&global_conns, max_global) else {
            drop(stream);
            continue;
        };
        let reg = Arc::clone(&registry);
        let banned_peer = Arc::clone(&banned);
        let settings_peer = Arc::clone(&settings);
        let internal_peer = internal_tx.clone();
        let event_peer = event_tx.clone();
        tokio::spawn(async move {
            let _conn_guard = conn_guard;
            let accepted = PeerConnection::accept_with_lookup(
                stream,
                |hash| lock_registry(&reg).contains_key(&hash),
                peer_id,
            )
            .await;
            let Ok((conn, info_hash)) = accepted else {
                return;
            };
            let shared = lock_registry(&reg).get(&info_hash).cloned();
            if let Some(shared) = shared {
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

fn effective_upload_slots(st: &SharedDownloadState, settings: &SharedSettings) -> usize {
    if st.properties.upload_slots > 0 {
        st.properties.upload_slots
    } else {
        lock_settings(settings).upload_slots_per_torrent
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

fn should_drop_peer(
    addr: SocketAddr,
    shared: &Arc<Mutex<SharedDownloadState>>,
    banned: &BannedIps,
) -> bool {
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

fn is_dht_enabled_for_torrent(shared: &Arc<Mutex<SharedDownloadState>>) -> bool {
    let st = lock_state(shared);
    st.properties.enable_dht && !st.meta.info.private
}

fn local_metadata_size(shared: &Arc<Mutex<SharedDownloadState>>) -> Option<usize> {
    let len = lock_state(shared).meta.raw_info.len();
    (len > 0).then_some(len)
}

#[derive(Debug, Clone, Copy, Default)]
struct RemoteExtIds {
    ut_pex: Option<u8>,
    ut_metadata: Option<u8>,
}

fn handle_ext_handshake(
    addr: SocketAddr,
    payload: &[u8],
    shared: &Arc<Mutex<SharedDownloadState>>,
) -> Option<RemoteExtIds> {
    let ext = ExtendedHandshake::decode(payload).ok()?;
    if let Some(v) = ext.client.as_deref().and_then(sanitize_client_version) {
        let mut st = lock_state(shared);
        if let Some(ps) = st.peers.get_mut(&addr) {
            ps.client = v;
        }
    }
    Some(RemoteExtIds {
        ut_pex: ext.ut_pex,
        ut_metadata: ext.ut_metadata,
    })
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
    let Ok(pex) = PexMessage::decode(payload) else {
        return;
    };
    let mut queued = 0usize;
    {
        let banned_set = lock_banned(banned);
        let st = lock_state(shared);
        let we_are_seeding = st.our_bitfield.is_complete();
        for (i, v4) in pex.added.iter().enumerate() {
            if queued >= MAX_PEX_PEERS_PER_MSG {
                break;
            }
            let flags = pex.added_flags.get(i).copied().unwrap_or(0);
            // While seeding, skip peers explicitly flagged as seeders so we focus on leechers.
            if we_are_seeding && (flags & PEX_FLAG_SEED) != 0 {
                continue;
            }
            if v4.port() == 0
                || v4.ip().is_unspecified()
                || (v4.ip().is_loopback() && !src_addr.ip().is_loopback())
            {
                continue;
            }
            let sock = SocketAddr::V4(*v4);
            if sock == src_addr || banned_set.contains(&sock.ip()) || st.peers.contains_key(&sock) {
                continue;
            }
            let _ = st.peer_feed_tx.send(sock);
            queued += 1;
        }
    }
    if queued > 0 {
        log_event(
            event_tx,
            info_hash,
            format!("PEX: +{queued} peers from {}", src_addr.ip()),
        );
    }
}

#[allow(clippy::too_many_arguments)]
async fn maybe_send_pex_update(
    conn: &mut PeerConnection,
    self_addr: SocketAddr,
    remote_ut_pex_id: Option<u8>,
    last_pex_sent: &mut Instant,
    known_pex_peers: &mut HashSet<SocketAddrV4>,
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

    let current_v4: HashMap<SocketAddrV4, bool> = {
        let st = lock_state(shared);
        st.peers
            .iter()
            .filter_map(|(&sock, ps)| {
                if sock == self_addr {
                    return None;
                }
                match sock {
                    SocketAddr::V4(v4) => Some((v4, ps.progress >= 0.999)),
                    SocketAddr::V6(_) => None,
                }
            })
            .collect()
    };

    let mut added = Vec::new();
    let mut added_flags = Vec::new();
    for (&v4, &is_seed) in &current_v4 {
        if added.len() >= MAX_PEX_PEERS_PER_MSG {
            break;
        }
        if known_pex_peers.insert(v4) {
            added.push(v4);
            added_flags.push(if is_seed { PEX_FLAG_SEED } else { 0 });
        }
    }
    let mut dropped = Vec::new();
    known_pex_peers.retain(|v4| {
        if current_v4.contains_key(v4) {
            true
        } else {
            if dropped.len() < MAX_PEX_PEERS_PER_MSG {
                dropped.push(*v4);
            }
            false
        }
    });

    if added.is_empty() && dropped.is_empty() {
        return Ok(false);
    }
    let msg = PexMessage {
        added,
        added_flags,
        dropped,
    };
    conn.send(&PeerMessage::Extended {
        id: pex_id,
        payload: msg.encode(),
    })
    .await?;
    Ok(true)
}

/// Acquires `bytes` from both the global and per-torrent [`TokenBucketLimiter`]s,
/// aborting immediately if `cancel_rx` fires.
async fn acquire_bandwidth(
    shared: &Arc<Mutex<SharedDownloadState>>,
    bytes: usize,
    is_upload: bool,
    cancel_rx: &mut watch::Receiver<bool>,
) -> bool {
    let (global_lim, torrent_lim) = {
        let st = lock_state(shared);
        if is_upload {
            (st.global_up_limiter.clone(), st.torrent_up_limiter.clone())
        } else {
            (
                st.global_down_limiter.clone(),
                st.torrent_down_limiter.clone(),
            )
        }
    };
    if !global_lim.acquire(bytes, cancel_rx).await {
        return false;
    }
    torrent_lim.acquire(bytes, cancel_rx).await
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
    let addr = conn.remote_addr();
    let client_name = decode_peer_id(conn.remote_peer_id());
    let country = lookup_country(addr.ip()).to_owned();
    let (
        num_pieces,
        bitfield_bytes,
        has_any,
        current_status,
        mut have_rx,
        run_gen,
        mut cancel_rx,
        mut choke_rx,
    ) = {
        let mut st = lock_state(&shared);
        if st.is_stopped_or_paused() {
            return Ok(());
        }
        st.peers.insert(
            addr,
            PeerSnapshot {
                addr: addr.to_string(),
                country,
                client: client_name.clone(),
                progress: 0.0,
                download_rate_bps: 0,
                upload_rate_bps: 0,
            },
        );
        let choke_rx = st.choker.register_peer(addr);
        (
            st.meta.num_pieces(),
            st.our_bitfield.as_bytes().to_vec(),
            st.our_bitfield.count_ones() > 0,
            st.status,
            st.have_tx.subscribe(),
            st.run_generation,
            st.cancel_tx.subscribe(),
            choke_rx,
        )
    };
    log_event(
        &event_tx,
        info_hash,
        format!("[seed] inbound peer {addr} ({client_name}) connected"),
    );
    emit_state_update_for_gen(&shared, info_hash, current_status, run_gen, &internal_tx);

    if has_any {
        conn.send(&PeerMessage::Bitfield(bitfield_bytes)).await?;
    }

    if conn.remote_supports_extensions() {
        let pex_on = is_pex_enabled(&shared, &settings);
        let meta_size = local_metadata_size(&shared);
        let _ = conn
            .send(&PeerMessage::Extended {
                id: EXTENDED_HANDSHAKE_ID,
                payload: ExtendedHandshake::local_with_pex(meta_size, pex_on).encode(),
            })
            .await;
    }

    let mut peer_state = PeerState::new(num_pieces);
    let mut peer_up_speed = SpeedWindow::new(SPEED_WINDOW_MS);
    let mut last_sent = Instant::now();
    let mut remote_ut_pex_id: Option<u8> = None;
    let mut remote_ut_metadata_id: Option<u8> = None;
    let mut last_pex_sent = Instant::now();
    let mut known_pex_peers: HashSet<SocketAddrV4> = HashSet::new();

    loop {
        if *cancel_rx.borrow() || should_drop_peer(addr, &shared, &banned) {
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
                {
                    let mut st = lock_state(&shared);
                    let seeding = st.our_bitfield.is_complete();
                    let slots = effective_upload_slots(&st, &settings);
                    st.choker.set_interested(addr, true, seeding, slots);
                }
                if sync_choke_state(&mut conn, &mut peer_state, &mut choke_rx).await? {
                    last_sent = Instant::now();
                }
            }
            PeerMessage::NotInterested => {
                peer_state.peer_interested = false;
                {
                    let mut st = lock_state(&shared);
                    let seeding = st.our_bitfield.is_complete();
                    let slots = effective_upload_slots(&st, &settings);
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
                    if !acquire_bandwidth(&shared, length as usize, true, &mut cancel_rx).await {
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

    let status = {
        let mut st = lock_state(&shared);
        st.peers.remove(&addr);
        st.peer_up_speeds.remove(&addr);
        let seeding = st.our_bitfield.is_complete();
        let slots = effective_upload_slots(&st, &settings);
        st.choker.unregister_peer(addr, seeding, slots);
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
        let (info_hash, total_len, tiers, max_peers, run_gen, mut cancel_rx) = {
            let st = lock_state(&shared);
            let global_cap = lock_settings(&settings).max_peers_per_torrent.max(1);
            (
                st.meta.info_hash,
                st.meta.total_length(),
                st.meta.tracker_tiers(),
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
                        download_rate_bps: 0,
                        upload_rate_bps: 0,
                        connected_peers: 0,
                        seeds: seeds_snap,
                        status: TorrentStatus::Checking,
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
                let is_complete = existing_bf.is_complete();
                let next_status = {
                    let mut st = lock_state(&shared);
                    if st.run_generation != run_gen {
                        return;
                    }
                    let desired = st.desired_status;
                    let next = if matches!(desired, TorrentStatus::Paused | TorrentStatus::Stopped)
                    {
                        desired
                    } else if is_complete {
                        TorrentStatus::Seeding
                    } else {
                        TorrentStatus::Downloading
                    };
                    st.our_bitfield = existing_bf;
                    st.downloaded_bytes = existing_bytes;
                    st.checked_on_disk = true;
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
            let complete = st.our_bitfield.is_complete();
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

        let req = AnnounceRequest {
            info_hash,
            peer_id,
            port: listen_port,
            uploaded: 0,
            downloaded: downloaded_now,
            left: left_now,
            compact: true,
            event: Some(AnnounceEvent::Started),
        };

        let udp_ok = udp_trackers_enabled(&settings);
        let mut tracker_set = JoinSet::new();
        let mut disabled_any_udp = false;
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
                    disabled_any_udp = true;
                    continue;
                }
                let url_owned = url.clone();
                let req_clone = req.clone();
                log_event(
                    &event_tx,
                    info_hash,
                    format!("[tracker] announcing to {url_owned}"),
                );
                tracker_set.spawn(async move {
                    let res = announce(&url_owned, &req_clone).await;
                    (url_owned, res)
                });
            }
        }
        if disabled_any_udp {
            let st_now = lock_state(&shared).status;
            emit_state_update(&shared, info_hash, st_now, &internal_tx);
        }

        let mut seen_peers: HashSet<SocketAddr> = HashSet::new();
        let mut peer_pool: VecDeque<SocketAddr> = VecDeque::new();
        let mut active_set: JoinSet<()> = JoinSet::new();
        let mut completed_announced = started_as_seeder;
        let (mut have_rx, mut peer_feed_rx, global_conns) = {
            let st = lock_state(&shared);
            (
                st.have_tx.subscribe(),
                st.peer_feed_tx.subscribe(),
                Arc::clone(&st.global_conns),
            )
        };
        let mut reannounce_tick = interval(SEEDING_REANNOUNCE_INTERVAL);
        reannounce_tick.tick().await; // consume immediate first tick
        let mut scrape_tick = interval(SCRAPE_INTERVAL);
        scrape_tick.tick().await; // consume immediate first tick
        let mut rechoke_tick = interval(RECHOKE_INTERVAL);
        rechoke_tick.tick().await; // consume immediate first tick
        let mut dht_tick = interval(DHT_QUERY_INTERVAL);
        let dht_enabled_initially = lock_dht(&dht).is_some() && is_dht_enabled_for_torrent(&shared);
        if !dht_enabled_initially {
            dht_tick.tick().await; // consume immediate tick when DHT is inactive or private
        }

        // 3. Stream peers from concurrent tracker announces into up to `max_peers` sessions.
        //    Actively dial leechers even when `is_complete` (Seeding), and never abort peers at 100%.
        loop {
            if *cancel_rx.borrow() {
                break;
            }
            let is_complete = lock_state(&shared).our_bitfield.is_complete();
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
                if lock_banned(&banned).contains(&addr.ip())
                    || lock_state(&shared).is_on_seeder_cooldown(&addr)
                {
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
                active_set.spawn(async move {
                    let _conn_guard = conn_guard;
                    let _ = run_peer_session(
                        addr,
                        info_hash,
                        peer_id,
                        run_gen,
                        cancel_peer,
                        shared_peer,
                        banned_peer,
                        settings_peer,
                        internal_peer,
                        event_peer,
                    )
                    .await;
                });
            }

            let dht_active = lock_dht(&dht).is_some() && is_dht_enabled_for_torrent(&shared);
            if !is_complete
                && !dht_active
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
                    let mut st = lock_state(&shared);
                    let seeding = st.our_bitfield.is_complete();
                    let slots = effective_upload_slots(&st, &settings);
                    st.choker.on_timer_tick(seeding, slots);
                }
                Some(tr_res) = tracker_set.join_next(), if !tracker_set.is_empty() => {
                    if let Ok((url, result)) = tr_res {
                        match result {
                            Ok(resp) => {
                                let seeds = resp.complete.unwrap_or(0);
                                {
                                    let mut st = lock_state(&shared);
                                    st.seeds = st.seeds.max(seeds as usize);
                                    if let Some(tr) = st.trackers.iter_mut().find(|t| t.url == url) {
                                        tr.announcing = false;
                                        tr.is_error = false;
                                        tr.seeds = seeds as usize;
                                        tr.peers = resp.peers.len();
                                        tr.update_in_secs = resp.interval.max(60);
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
                                        if !st.is_on_seeder_cooldown(&p) && seen_peers.insert(p) {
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
                                {
                                    let mut st = lock_state(&shared);
                                    if let Some(tr) = st.trackers.iter_mut().find(|t| t.url == url) {
                                        tr.announcing = false;
                                        tr.is_error = true;
                                        tr.update_in_secs = 300;
                                        tr.status = err.to_string();
                                    }
                                }
                                let st_now = lock_state(&shared).status;
                                emit_state_update(&shared, info_hash, st_now, &internal_tx);
                                log_event(
                                    &event_tx,
                                    info_hash,
                                    format!("[tracker] {url} failed: {err}"),
                                );
                            }
                        }
                    }
                }
                Some(_) = active_set.join_next(), if !active_set.is_empty() => {}
                Ok(p) = peer_feed_rx.recv() => {
                    let skip = {
                        let st = lock_state(&shared);
                        st.peers.contains_key(&p) || st.is_on_seeder_cooldown(&p)
                    };
                    if !skip && !peer_pool.contains(&p) {
                        peer_pool.push_back(p);
                    }
                }
                Ok(_) = have_rx.recv(), if !completed_announced => {}
                _ = dht_tick.tick() => {
                    let torrent_dht_ok = is_dht_enabled_for_torrent(&shared);
                    let dht_client = if torrent_dht_ok {
                        lock_dht(&dht).clone()
                    } else {
                        None
                    };
                    if let Some(client) = dht_client {
                        // Run DHT get_peers (+ throttled announce_peer) in the background so it NEVER blocks tracker streaming or peer dialing.
                        let shared_dht = Arc::clone(&shared);
                        let event_dht = event_tx.clone();
                        tokio::spawn(async move {
                            let (seeding_now, connected_count, should_query) = {
                                let mut st = lock_state(&shared_dht);
                                let seeding = st.our_bitfield.is_complete();
                                let allowed = st.properties.enable_dht && !st.meta.info.private;
                                let throttle_ok = !seeding
                                    || st
                                        .last_dht_query
                                        .is_none_or(|t| t.elapsed() >= DHT_SEEDING_QUERY_INTERVAL);
                                let run = allowed && throttle_ok;
                                if run {
                                    st.last_dht_query = Some(Instant::now());
                                }
                                (seeding, st.peers.len(), run)
                            };
                            if !should_query {
                                return;
                            }
                            if seeding_now && connected_count < 4 {
                                log_event(
                                    &event_dht,
                                    info_hash,
                                    "[seed] querying DHT for active leechers".to_owned(),
                                );
                            }
                            let res = client.get_peers_with_tokens(info_hash).await;
                            let mut fed = 0usize;
                            let should_announce = {
                                let mut st = lock_state(&shared_dht);
                                for p in res.peers {
                                    if !st.peers.contains_key(&p) && !st.is_on_seeder_cooldown(&p) {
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
                        (s.enable_scrape, s.enable_udp_trackers)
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
                _ = reannounce_tick.tick(), if completed_announced => {
                    let (uploaded, tiers_bg) = {
                        let st = lock_state(&shared);
                        (st.uploaded_bytes, st.meta.tracker_tiers())
                    };
                    let shared_bg = Arc::clone(&shared);
                    let settings_bg = Arc::clone(&settings);
                    let event_bg = event_tx.clone();
                    tokio::spawn(async move {
                        let new_peers = announce_event_to_trackers(
                            &tiers_bg,
                            info_hash,
                            peer_id,
                            listen_port,
                            uploaded,
                            total_len,
                            0,
                            None,
                            &settings_bg,
                            &event_bg,
                        )
                        .await;
                        let mut fed = 0usize;
                        {
                            let st = lock_state(&shared_bg);
                            for p in new_peers {
                                if !st.peers.contains_key(&p) && !st.is_on_seeder_cooldown(&p) {
                                    let _ = st.peer_feed_tx.send(p);
                                    fed += 1;
                                }
                            }
                        }
                        if fed > 0 {
                            log_event(
                                &event_bg,
                                info_hash,
                                format!("[seed] queued {fed} new peer(s) from tracker"),
                            );
                        }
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
    let (udp_ok, do_scrape) = {
        let s = lock_settings(settings);
        (s.enable_udp_trackers, s.enable_scrape)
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
    let (downloaded, uploaded, left) = {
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
        (st.downloaded_bytes, st.uploaded_bytes, left)
    };
    let req = AnnounceRequest {
        info_hash,
        peer_id,
        port: listen_port,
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
        match announce(&url_task, &req).await {
            Ok(resp) => {
                let seeds = resp.complete.unwrap_or(0) as usize;
                let peers = resp.peers.len();
                let (fed, seeding_now) = {
                    let mut st = lock_state(&shared);
                    st.seeds = st.seeds.max(seeds);
                    if let Some(tr) = st.trackers.iter_mut().find(|t| t.url == url_task) {
                        tr.announcing = false;
                        tr.is_error = false;
                        tr.seeds = seeds;
                        tr.peers = peers;
                        tr.update_in_secs = resp.interval.max(60);
                        tr.status = "working".to_owned();
                    }
                    let mut fed = 0usize;
                    for peer_addr in &resp.peers {
                        if !st.peers.contains_key(peer_addr) && !st.is_on_seeder_cooldown(peer_addr)
                        {
                            let _ = st.peer_feed_tx.send(*peer_addr);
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
    let Ok(resp) = scrape(url, info_hash).await else {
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
    event_tx: &broadcast::Sender<EngineEvent>,
) -> Vec<SocketAddr> {
    let udp_ok = udp_trackers_enabled(settings);
    let req = AnnounceRequest {
        info_hash,
        peer_id,
        port,
        uploaded,
        downloaded,
        left,
        compact: true,
        event,
    };
    let ev_label = event.map_or("periodic", |e| e.as_str());
    let mut join_set = JoinSet::new();
    for tier in tiers {
        for url in tier {
            if is_udp_tracker_url(url) && !udp_ok {
                continue;
            }
            let url_owned = url.clone();
            let req_clone = req.clone();
            join_set.spawn(async move {
                let res = announce(&url_owned, &req_clone).await;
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
                    if seen.insert(peer) {
                        aggregated.push(peer);
                    }
                }
            }
            Err(err) => {
                log_event(
                    event_tx,
                    info_hash,
                    format!("[tracker] {url} ({ev_label}) failed: {err}"),
                );
            }
        }
    }
    aggregated
}

#[allow(clippy::too_many_arguments)]
async fn run_peer_session(
    addr: SocketAddr,
    info_hash: InfoHash,
    peer_id: PeerId,
    run_gen: u64,
    mut cancel_rx: watch::Receiver<bool>,
    shared: Arc<Mutex<SharedDownloadState>>,
    banned: BannedIps,
    settings: SharedSettings,
    internal_tx: mpsc::Sender<InternalUpdate>,
    event_tx: broadcast::Sender<EngineEvent>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if *cancel_rx.borrow() || lock_banned(&banned).contains(&addr.ip()) {
        return Ok(());
    }
    let mut conn = tokio::select! {
        _ = cancel_rx.changed() => return Ok(()),
        res = PeerConnection::connect(addr, info_hash, peer_id) => res?,
    };
    if *cancel_rx.borrow() {
        return Ok(());
    }
    if conn.remote_peer_id() == &peer_id {
        lock_state(&shared).mark_seeder_cooldown(addr);
        return Ok(());
    }
    let client_name = decode_peer_id(conn.remote_peer_id());
    let country = lookup_country(addr.ip()).to_owned();
    log_event(
        &event_tx,
        info_hash,
        format!("[peer] connected to {addr} ({country} / {client_name})"),
    );
    let (num_pieces, our_bf_bytes, has_any, mut have_rx, cur_status, mut choke_rx) = {
        let mut st = lock_state(&shared);
        if st.run_generation != run_gen || st.is_stopped_or_paused() {
            return Ok(());
        }
        st.peers.insert(
            addr,
            PeerSnapshot {
                addr: addr.to_string(),
                country,
                client: client_name,
                progress: 0.0,
                download_rate_bps: 0,
                upload_rate_bps: 0,
            },
        );
        let choke_rx = st.choker.register_peer(addr);
        (
            st.meta.num_pieces(),
            st.our_bitfield.as_bytes().to_vec(),
            st.our_bitfield.count_ones() > 0,
            st.have_tx.subscribe(),
            st.status,
            choke_rx,
        )
    };
    emit_state_update_for_gen(&shared, info_hash, cur_status, run_gen, &internal_tx);

    // BEP 3: Bitfield MUST be sent immediately after handshake before any other message.
    if has_any {
        conn.send(&PeerMessage::Bitfield(our_bf_bytes)).await?;
    }

    // Send BEP 10 extended handshake so remote peers also share their `v` client string, `ut_metadata`, & `ut_pex`.
    if conn.remote_supports_extensions() {
        let pex_on = is_pex_enabled(&shared, &settings);
        let meta_size = local_metadata_size(&shared);
        let _ = conn
            .send(&PeerMessage::Extended {
                id: EXTENDED_HANDSHAKE_ID,
                payload: ExtendedHandshake::local_with_pex(meta_size, pex_on).encode(),
            })
            .await;
    }

    let mut peer_state = PeerState::new(num_pieces);
    let mut interested_sent = false;
    let mut interested_since: Option<Instant> = None;
    let mut logged_seeding_leecher = false;
    let mut last_sent = Instant::now();
    let mut remote_ut_pex_id: Option<u8> = None;
    let mut remote_ut_metadata_id: Option<u8> = None;
    let mut last_pex_sent = Instant::now();
    let mut known_pex_peers: HashSet<SocketAddrV4> = HashSet::new();
    let mut peer_down_speed = SpeedWindow::new(SPEED_WINDOW_MS);
    let mut peer_up_speed = SpeedWindow::new(SPEED_WINDOW_MS);

    loop {
        if *cancel_rx.borrow() || should_drop_peer(addr, &shared, &banned) {
            break;
        }

        // Broadcast newly completed pieces to this peer
        while let Ok(done_piece) = have_rx.try_recv() {
            if conn.send(&PeerMessage::Have(done_piece)).await.is_err() {
                break;
            }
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
                have_res = have_rx.recv() => {
                    if let Ok(done_piece) = have_res {
                        conn.send(&PeerMessage::Have(done_piece)).await?;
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
                    {
                        let mut st = lock_state(&shared);
                        let seeding = st.our_bitfield.is_complete();
                        let slots = effective_upload_slots(&st, &settings);
                        st.choker.set_interested(addr, true, seeding, slots);
                    }
                    if sync_choke_state(&mut conn, &mut peer_state, &mut choke_rx).await? {
                        last_sent = Instant::now();
                    }
                }
                PeerMessage::NotInterested => {
                    peer_state.peer_interested = false;
                    {
                        let mut st = lock_state(&shared);
                        let seeding = st.our_bitfield.is_complete();
                        let slots = effective_upload_slots(&st, &settings);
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
                    if !peer_state.am_choking {
                        if !acquire_bandwidth(&shared, length as usize, true, &mut cancel_rx).await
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
                other => {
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
                st.our_bitfield
                    .has_interesting_pieces_in(&peer_state.bitfield)
                    || peer_state.bitfield.count_ones() == 0
            };
            if interesting {
                peer_state.am_interested = true;
                conn.send(&PeerMessage::Interested).await?;
                interested_sent = true;
                interested_since = Some(Instant::now());
            }
        }

        // Rotate out peers that keep us choked while Downloading so slots stay open for seeders.
        if peer_state.peer_choking {
            if let Some(since) = interested_since {
                if since.elapsed() > CHOKE_ROTATE_TIMEOUT {
                    break;
                }
            }
        } else {
            interested_since = None;
        }

        if peer_state.can_request() {
            let next_piece = {
                let mut st = lock_state(&shared);
                let eff_have = st.effective_have_bitfield();
                let picked = if st.sequential_download {
                    PiecePicker::select_sequential(&eff_have, &peer_state.bitfield, &st.in_flight)
                } else {
                    PiecePicker::select_rarest_first(
                        &eff_have,
                        &peer_state.bitfield,
                        &st.in_flight,
                        &st.availability,
                    )
                }
                .or_else(|| PiecePicker::select_endgame(&eff_have, &peer_state.bitfield));
                if let Some(idx) = picked {
                    st.in_flight.set_piece(idx as usize);
                }
                picked
            };

            if let Some(piece_idx) = next_piece {
                let piece_size = lock_state(&shared)
                    .meta
                    .piece_size(piece_idx as usize)
                    .unwrap_or(0);
                let blocks = blocks_for_piece(piece_idx, piece_size, DEFAULT_BLOCK_SIZE);
                let mut piece_buf = vec![0u8; piece_size as usize];
                let mut block_received = vec![false; blocks.len()];
                let mut received_count = 0usize;
                let mut next_to_send = 0usize;
                let mut in_flight_blocks = 0usize;
                let mut conn_broken = false;

                while received_count < blocks.len() {
                    if *cancel_rx.borrow() || should_drop_peer(addr, &shared, &banned) {
                        conn_broken = true;
                        break;
                    }
                    while let Ok(done_piece) = have_rx.try_recv() {
                        if conn.send(&PeerMessage::Have(done_piece)).await.is_err() {
                            conn_broken = true;
                            break;
                        }
                    }
                    if conn_broken {
                        break;
                    }
                    // Keep up to PIPELINE_DEPTH (24) block requests in flight
                    while in_flight_blocks < PIPELINE_DEPTH && next_to_send < blocks.len() {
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
                        next_to_send += 1;
                        in_flight_blocks += 1;
                    }
                    if conn_broken {
                        break;
                    }

                    let recv_res = tokio::select! {
                        _ = cancel_rx.changed() => {
                            conn_broken = true;
                            break;
                        }
                        Ok(()) = choke_rx.changed() => {
                            if sync_choke_state(&mut conn, &mut peer_state, &mut choke_rx).await.is_err() {
                                conn_broken = true;
                                break;
                            }
                            continue;
                        }
                        res = timeout(PIECE_BLOCK_TIMEOUT, conn.recv()) => res,
                    };
                    match recv_res {
                        Ok(Ok(PeerMessage::Piece {
                            index,
                            begin,
                            block,
                        })) if index == piece_idx => {
                            if !acquire_bandwidth(&shared, block.len(), false, &mut cancel_rx).await
                            {
                                conn_broken = true;
                                break;
                            }
                            if let Some((b_idx, spec)) = blocks
                                .iter()
                                .enumerate()
                                .find(|(_, b)| b.begin == begin && b.length as usize == block.len())
                            {
                                if !block_received[b_idx] {
                                    let start = spec.begin as usize;
                                    let end = start + block.len();
                                    if end <= piece_buf.len() {
                                        piece_buf[start..end].copy_from_slice(&block);
                                        block_received[b_idx] = true;
                                        received_count += 1;
                                        in_flight_blocks = in_flight_blocks.saturating_sub(1);

                                        let blen = block.len() as u64;
                                        let mut st = lock_state(&shared);
                                        let now_ms = st.now_ms();
                                        st.down_speed.record(now_ms, blen);
                                        st.choker.record_downloaded(addr, blen);
                                        peer_down_speed.record(now_ms, blen);
                                        let peer_rate = peer_down_speed.rate_bps(now_ms);
                                        if let Some(ps) = st.peers.get_mut(&addr) {
                                            ps.download_rate_bps = peer_rate;
                                        }
                                    }
                                }
                            }
                        }
                        Ok(Ok(PeerMessage::Interested)) => {
                            peer_state.peer_interested = true;
                            {
                                let mut st = lock_state(&shared);
                                let seeding = st.our_bitfield.is_complete();
                                let slots = effective_upload_slots(&st, &settings);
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
                            {
                                let mut st = lock_state(&shared);
                                let seeding = st.our_bitfield.is_complete();
                                let slots = effective_upload_slots(&st, &settings);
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
                            if !peer_state.am_choking {
                                if !acquire_bandwidth(
                                    &shared,
                                    length as usize,
                                    true,
                                    &mut cancel_rx,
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
                        Ok(Ok(other)) => {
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

                if received_count == blocks.len() {
                    let (write_res, new_status) = {
                        let mut st = lock_state(&shared);
                        st.in_flight.clear_piece(piece_idx as usize);
                        if st.our_bitfield.has_piece(piece_idx as usize) {
                            (None, None)
                        } else {
                            let res = st
                                .store
                                .write_verified_piece(piece_idx as usize, &piece_buf);
                            let status = if res.is_ok() {
                                st.our_bitfield.set_piece(piece_idx as usize);
                                st.downloaded_bytes += piece_buf.len() as u64;
                                let _ = st.have_tx.send(piece_idx);
                                Some(if st.our_bitfield.is_complete() {
                                    st.down_speed.reset();
                                    TorrentStatus::Seeding
                                } else {
                                    TorrentStatus::Downloading
                                })
                            } else {
                                None
                            };
                            (Some(res), status)
                        }
                    };

                    if let Some(status) = new_status {
                        emit_state_update_for_gen(
                            &shared,
                            info_hash,
                            status,
                            run_gen,
                            &internal_tx,
                        );
                    }
                    if let Some(res) = write_res {
                        if res.is_ok() {
                            let _ = event_tx.send(EngineEvent::PieceVerified {
                                info_hash,
                                piece_index: piece_idx,
                            });
                        } else if let Err(err) = res {
                            let _ = event_tx.send(EngineEvent::Error {
                                info_hash: Some(info_hash),
                                message: err.to_string(),
                            });
                        }
                    }
                } else {
                    lock_state(&shared)
                        .in_flight
                        .clear_piece(piece_idx as usize);
                    if conn_broken {
                        break;
                    }
                }
                continue;
            }
        }

        let msg = tokio::select! {
            _ = cancel_rx.changed() => {
                break;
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
                {
                    let mut st = lock_state(&shared);
                    let seeding = st.our_bitfield.is_complete();
                    let slots = effective_upload_slots(&st, &settings);
                    st.choker.set_interested(addr, true, seeding, slots);
                }
                let _ = sync_choke_state(&mut conn, &mut peer_state, &mut choke_rx).await?;
            }
            PeerMessage::NotInterested => {
                peer_state.peer_interested = false;
                {
                    let mut st = lock_state(&shared);
                    let seeding = st.our_bitfield.is_complete();
                    let slots = effective_upload_slots(&st, &settings);
                    st.choker.set_interested(addr, false, seeding, slots);
                }
                let _ = sync_choke_state(&mut conn, &mut peer_state, &mut choke_rx).await?;
            }
            PeerMessage::Request {
                index,
                begin,
                length,
            } => {
                if !peer_state.am_choking {
                    if !acquire_bandwidth(&shared, length as usize, true, &mut cancel_rx).await {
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
            other => update_peer_and_availability(addr, &mut peer_state, &other, &shared),
        }
    }

    let status_opt = {
        let mut st = lock_state(&shared);
        st.peers.remove(&addr);
        st.peer_up_speeds.remove(&addr);
        let seeding = st.our_bitfield.is_complete();
        let slots = effective_upload_slots(&st, &settings);
        st.choker.unregister_peer(addr, seeding, slots);
        if st.run_generation != run_gen || st.is_stopped_or_paused() {
            None
        } else if st.our_bitfield.is_complete() {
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
        let saved = load_session(&session_path);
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
}
