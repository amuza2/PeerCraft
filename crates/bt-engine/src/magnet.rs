//! Magnet-link metadata acquisition (BEP 9 / BEP 10) orchestration with concurrent
//! tracker announces, live DHT polling, TransportMode-aware dialing, and snapshot progress.

use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bt_core::{
    decode_peer_id, normalize_socket_addr, EngineEvent, InfoHash, Metainfo, PeerId, PeerSnapshot,
};
use bt_net::{
    announce_counted_with_proxy, fetch_metadata_over_connection, AnnounceEvent, AnnounceRequest,
    MetadataFetchError, ProxyConfig, UtpMux, WireCounters,
};
use tokio::sync::{broadcast, mpsc, Notify};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{interval, timeout, MissedTickBehavior};

use crate::geoip::SharedGeoIp;
use crate::{
    active_proxy_config, dial_peer_with_mode, effective_transport_mode, is_dialable_peer_addr,
    is_udp_tracker_url, lock_dht, lock_settings, normalize_tracker_url, udp_trackers_enabled,
    SharedDht, SharedSettings, DEAD_TRACKER_PERSIST_SECS, TRACKER_ANNOUNCE_HARD_TIMEOUT,
    TRANSIENT_TRACKER_RETRY_SECS,
};

const MAX_PARALLEL_METADATA_PEERS: usize = 16;
const PEER_RETRY_COOLDOWN: Duration = Duration::from_secs(50);
const DHT_PERSISTENT_POLL_INTERVAL: Duration = Duration::from_secs(12);
const DHT_WAITING_POLL_INTERVAL: Duration = Duration::from_millis(250);
const DHT_DISABLED_POLL_INTERVAL: Duration = Duration::from_secs(2);
const DHT_PREVIEW_POLL_INTERVAL: Duration = Duration::from_secs(2);
const UDP_DISABLED_RECHECK_SECS: u64 = 30;
const MIN_TRACKER_INTERVAL_SECS: u64 = 60;
const MAX_TRACKER_INTERVAL_SECS: u64 = 1800;

/// Result of a magnet metadata fetch, delivered back to the engine coordinator.
pub(crate) enum MetadataOutcome {
    Ready {
        info_hash: InfoHash,
        meta: Box<Metainfo>,
        info_bytes: Vec<u8>,
    },
    Failed {
        info_hash: InfoHash,
        message: String,
    },
}

/// Live progress emitted during `FetchingMetadata` so the coordinator can update
/// tracker statuses, seed/peer counts, and connected metadata peers in real time.
pub(crate) enum MetadataProgress {
    TrackerUpdated {
        info_hash: InfoHash,
        url: String,
        status: String,
        update_in_secs: u64,
        seeds: usize,
        peers: usize,
        announcing: bool,
        is_error: bool,
    },
    PeerConnected {
        info_hash: InfoHash,
        peer: PeerSnapshot,
    },
    PeerDisconnected {
        info_hash: InfoHash,
        addr: SocketAddr,
    },
}

/// Live control messages sent from the engine coordinator to a running metadata fetcher.
pub(crate) enum MetadataControl {
    ForceReannounce,
    ForceAnnounceUrl(String),
    AddTrackers(Vec<String>),
    SetTrackers {
        trackers: Vec<String>,
        enable_dht: bool,
    },
}

/// Parameters required to run a magnet metadata fetch.
pub(crate) struct MetadataFetchContext {
    pub info_hash: InfoHash,
    pub trackers: Vec<String>,
    pub torrent_enable_dht: bool,
    pub peer_id: PeerId,
    pub listen_port: u16,
    pub dht: SharedDht,
    pub settings: SharedSettings,
    pub utp_mux: Option<UtpMux>,
    pub wire_counters: Arc<WireCounters>,
    pub geoip: SharedGeoIp,
}

struct MagnetTrackerState {
    next_announce_at: Instant,
    in_flight: bool,
    consecutive_failures: u32,
    last_seeds: usize,
    last_peers: usize,
}

impl MagnetTrackerState {
    fn new_due_now() -> Self {
        Self {
            next_announce_at: Instant::now(),
            in_flight: false,
            consecutive_failures: 0,
            last_seeds: 0,
            last_peers: 0,
        }
    }
}

struct PeerDisconnectGuard {
    progress_tx: Option<mpsc::Sender<MetadataProgress>>,
    info_hash: InfoHash,
    addr: SocketAddr,
}

impl Drop for PeerDisconnectGuard {
    fn drop(&mut self) {
        if let Some(ref tx) = self.progress_tx {
            let _ = tx.try_send(MetadataProgress::PeerDisconnected {
                info_hash: self.info_hash,
                addr: self.addr,
            });
        }
    }
}

/// Formats the current UTC `HH:MM:SS` timestamp for Logger entries.
pub(crate) fn timestamp_hms() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let h = (secs / 3600) % 24;
    let m = (secs / 60) % 60;
    let s = secs % 60;
    format!("{h:02}:{m:02}:{s:02}")
}

/// Emits a timestamped Logger line for `info_hash`.
pub(crate) fn log_event(
    event_tx: &broadcast::Sender<EngineEvent>,
    info_hash: InfoHash,
    message: String,
) {
    let ts = timestamp_hms();
    let _ = event_tx.send(EngineEvent::Log {
        info_hash: Some(info_hash),
        message: format!("[{ts}] {message}"),
    });
}

/// Deduplicates and normalizes tracker URLs while preserving original order.
pub(crate) fn dedup_tracker_urls(urls: &[String]) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for raw in urls {
        let norm = normalize_tracker_url(raw);
        if !norm.is_empty() && seen.insert(norm.clone()) {
            out.push(norm);
        }
    }
    out
}

async fn send_progress(tx: &Option<mpsc::Sender<MetadataProgress>>, msg: MetadataProgress) {
    if let Some(ref sender) = tx {
        match sender.try_send(msg) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(msg)) => {
                let _ = timeout(Duration::from_millis(50), sender.send(msg)).await;
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {}
        }
    }
}

fn tracker_retry_backoff_secs(consecutive_failures: u32) -> u64 {
    let shift = consecutive_failures.saturating_sub(1).min(4);
    TRANSIENT_TRACKER_RETRY_SECS
        .saturating_mul(1u64 << shift)
        .min(DEAD_TRACKER_PERSIST_SECS)
}

/// Spawns a persistent task that announces to the magnet's trackers (re-announcing on
/// schedule), polls `SharedDht` live (eliminating startup races), dials peers using the
/// active `TransportMode` (TCP/uTP), emits live [`MetadataProgress`] updates, and delivers
/// the verified [`MetadataOutcome`].
pub(crate) fn spawn_metadata_fetcher(
    ctx: MetadataFetchContext,
    outcome_tx: mpsc::Sender<MetadataOutcome>,
    progress_tx: mpsc::Sender<MetadataProgress>,
    event_tx: broadcast::Sender<EngineEvent>,
) -> (JoinHandle<()>, mpsc::UnboundedSender<MetadataControl>) {
    let (control_tx, control_rx) = mpsc::unbounded_channel();
    let info_hash = ctx.info_hash;
    let handle = tokio::spawn(async move {
        let outcome =
            match fetch_inner(ctx, true, Some(progress_tx), Some(control_rx), &event_tx).await {
                Ok((meta, info_bytes)) => MetadataOutcome::Ready {
                    info_hash,
                    meta: Box::new(meta),
                    info_bytes,
                },
                Err(message) => MetadataOutcome::Failed { info_hash, message },
            };
        let _ = outcome_tx.send(outcome).await;
    });
    (handle, control_tx)
}

/// Announces to all magnet trackers concurrently (and queries BEP 5 DHT when active,
/// including for trackerless magnets) and immediately dials discovered peers in parallel
/// to download and verify the BEP 9 `info` dictionary (bounded for modal preview).
pub(crate) async fn fetch(
    ctx: MetadataFetchContext,
    event_tx: &broadcast::Sender<EngineEvent>,
) -> Result<(Metainfo, Vec<u8>), String> {
    fetch_inner(ctx, false, None, None, event_tx).await
}

#[allow(clippy::too_many_arguments)]
async fn launch_tracker_announce(
    url: &str,
    state: &mut MagnetTrackerState,
    info_hash: InfoHash,
    peer_id: PeerId,
    listen_port: u16,
    settings: &SharedSettings,
    wire_counters: &Arc<WireCounters>,
    tracker_set: &mut JoinSet<(
        String,
        Result<bt_net::AnnounceResponse, bt_net::TrackerError>,
    )>,
    progress_tx: &Option<mpsc::Sender<MetadataProgress>>,
    event_tx: &broadcast::Sender<EngineEvent>,
) {
    let udp_ok = udp_trackers_enabled(settings);
    let proxy = active_proxy_config(settings);
    if is_udp_tracker_url(url) && !udp_ok {
        state.in_flight = false;
        state.next_announce_at = Instant::now() + Duration::from_secs(UDP_DISABLED_RECHECK_SECS);
        send_progress(
            progress_tx,
            MetadataProgress::TrackerUpdated {
                info_hash,
                url: url.to_owned(),
                status: "disabled".to_owned(),
                update_in_secs: 0,
                seeds: 0,
                peers: 0,
                announcing: false,
                is_error: false,
            },
        )
        .await;
        return;
    }

    state.in_flight = true;
    send_progress(
        progress_tx,
        MetadataProgress::TrackerUpdated {
            info_hash,
            url: url.to_owned(),
            status: "updating...".to_owned(),
            update_in_secs: 0,
            seeds: state.last_seeds,
            peers: state.last_peers,
            announcing: true,
            is_error: false,
        },
    )
    .await;

    let req = AnnounceRequest {
        info_hash,
        peer_id,
        port: if listen_port == 0 { 6881 } else { listen_port },
        uploaded: 0,
        downloaded: 0,
        left: 1,
        compact: true,
        event: Some(AnnounceEvent::Started),
    };
    let url_owned = url.to_owned();
    let wire = Arc::clone(wire_counters);
    log_event(
        event_tx,
        info_hash,
        format!("[tracker] announcing to {url_owned}"),
    );
    tracker_set.spawn(async move {
        let res = timeout(
            TRACKER_ANNOUNCE_HARD_TIMEOUT,
            announce_counted_with_proxy(&url_owned, &req, &wire, proxy.as_ref()),
        )
        .await
        .unwrap_or(Err(bt_net::TrackerError::Timeout));
        (url_owned, res)
    });
}

fn enqueue_discovered_peers(
    peers: impl IntoIterator<Item = SocketAddr>,
    in_flight_peers: &HashSet<SocketAddr>,
    pending_set: &mut HashSet<SocketAddr>,
    pending_peers: &mut VecDeque<SocketAddr>,
    peer_cooldowns: &mut HashMap<SocketAddr, Instant>,
    ever_saw_peer: &mut bool,
) {
    let now = Instant::now();
    if peer_cooldowns.len() > 4096 {
        peer_cooldowns.retain(|_, failed_at| now.duration_since(*failed_at) < PEER_RETRY_COOLDOWN);
    }
    for peer in peers {
        let peer = normalize_socket_addr(peer);
        if !is_dialable_peer_addr(peer) {
            continue;
        }
        *ever_saw_peer = true;
        if in_flight_peers.contains(&peer) || pending_set.contains(&peer) {
            continue;
        }
        if peer_cooldowns
            .get(&peer)
            .is_some_and(|failed_at| now.duration_since(*failed_at) < PEER_RETRY_COOLDOWN)
        {
            continue;
        }
        pending_set.insert(peer);
        pending_peers.push_back(peer);
    }
}

async fn fetch_inner(
    ctx: MetadataFetchContext,
    persistent: bool,
    progress_tx: Option<mpsc::Sender<MetadataProgress>>,
    mut control_rx: Option<mpsc::UnboundedReceiver<MetadataControl>>,
    event_tx: &broadcast::Sender<EngineEvent>,
) -> Result<(Metainfo, Vec<u8>), String> {
    let MetadataFetchContext {
        info_hash,
        trackers,
        torrent_enable_dht,
        peer_id,
        listen_port,
        dht,
        settings,
        utp_mux,
        wire_counters,
        geoip,
    } = ctx;

    let mut tracker_order = dedup_tracker_urls(&trackers);

    // In bounded modal-preview mode, fail fast if neither usable trackers nor an active DHT exist.
    if !persistent {
        let (udp_ok, global_dht_ok, proxy_active) = {
            let s = lock_settings(&settings);
            let proxy = ProxyConfig::from_settings(&s);
            (
                s.enable_udp_trackers && proxy.is_none(),
                s.enable_dht && proxy.is_none(),
                proxy.is_some(),
            )
        };
        let has_usable_tracker = tracker_order
            .iter()
            .any(|url| !(is_udp_tracker_url(url) && !udp_ok));
        let has_active_dht = torrent_enable_dht && global_dht_ok && lock_dht(&dht).is_some();
        if !has_usable_tracker && !has_active_dht {
            if proxy_active {
                return Err(
                    "no HTTP/HTTPS trackers available while proxy is active (UDP/DHT disabled)"
                        .to_owned(),
                );
            }
            return Err("magnet link has no trackers and DHT is disabled".to_owned());
        }
    }

    let mut tracker_states: HashMap<String, MagnetTrackerState> = tracker_order
        .iter()
        .map(|u| (u.clone(), MagnetTrackerState::new_due_now()))
        .collect();

    // Launch initial tracker announces concurrently so one dead tracker never stalls metadata fetch.
    let mut tracker_set = JoinSet::new();
    for url in &tracker_order {
        if let Some(state) = tracker_states.get_mut(url) {
            launch_tracker_announce(
                url,
                state,
                info_hash,
                peer_id,
                listen_port,
                &settings,
                &wire_counters,
                &mut tracker_set,
                &progress_tx,
                event_tx,
            )
            .await;
        }
    }

    // Live DHT lookup loop: re-reads `SharedDht` & `SharedSettings` on every tick so
    // magnets added before `dht_start_task` completes (or before DHT is enabled) recover
    // automatically without restarting.
    let torrent_dht_flag = Arc::new(AtomicBool::new(torrent_enable_dht));
    let dht_wake = Arc::new(Notify::new());
    let (dht_tx, mut dht_rx) = mpsc::unbounded_channel::<Vec<SocketAddr>>();
    let dht_task = {
        let dht_shared = Arc::clone(&dht);
        let settings_dht = Arc::clone(&settings);
        let torrent_dht = Arc::clone(&torrent_dht_flag);
        let wake = Arc::clone(&dht_wake);
        let event_dht = event_tx.clone();
        let tx = dht_tx.clone();
        tokio::spawn(async move {
            let mut round = 0usize;
            let mut announced_search = false;
            loop {
                let dht_allowed = {
                    let s = lock_settings(&settings_dht);
                    torrent_dht.load(Ordering::Acquire)
                        && s.enable_dht
                        && ProxyConfig::from_settings(&s).is_none()
                };
                if !dht_allowed {
                    if !persistent {
                        break;
                    }
                    tokio::select! {
                        _ = tokio::time::sleep(DHT_DISABLED_POLL_INTERVAL) => {}
                        _ = wake.notified() => {}
                    }
                    continue;
                }

                let client_opt = lock_dht(&dht_shared).clone();
                let Some(client) = client_opt else {
                    if !persistent {
                        break;
                    }
                    tokio::select! {
                        _ = tokio::time::sleep(DHT_WAITING_POLL_INTERVAL) => {}
                        _ = wake.notified() => {}
                    }
                    continue;
                };

                if !announced_search {
                    announced_search = true;
                    log_event(
                        &event_dht,
                        info_hash,
                        "[dht] searching DHT for metadata peers".to_owned(),
                    );
                }

                if round == 0 && client.node_count() == 0 && client.seed_node_count() == 0 {
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                        _ = wake.notified() => {}
                    }
                }

                let peers = client.get_peers(info_hash).await;
                log_event(
                    &event_dht,
                    info_hash,
                    format!(
                        "[dht] get_peers round {} returned {} peer(s)",
                        round + 1,
                        peers.len()
                    ),
                );
                if !peers.is_empty() && tx.send(peers).is_err() {
                    break;
                }
                round += 1;
                if !persistent && round >= 4 {
                    break;
                }
                let wait = if persistent {
                    DHT_PERSISTENT_POLL_INTERVAL
                } else {
                    DHT_PREVIEW_POLL_INTERVAL
                };
                tokio::select! {
                    _ = tokio::time::sleep(wait) => {}
                    _ = wake.notified() => {}
                }
            }
        })
    };
    drop(dht_tx);
    let mut dht_done = false;

    let mut in_flight_peers: HashSet<SocketAddr> = HashSet::new();
    let mut pending_set: HashSet<SocketAddr> = HashSet::new();
    let mut pending_peers: VecDeque<SocketAddr> = VecDeque::new();
    let mut peer_cooldowns: HashMap<SocketAddr, Instant> = HashMap::new();
    let mut ever_saw_peer = false;
    let mut peer_set = JoinSet::new();

    let mut schedule_tick = interval(Duration::from_secs(1));
    schedule_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    schedule_tick.tick().await;

    loop {
        while peer_set.len() < MAX_PARALLEL_METADATA_PEERS {
            let Some(addr) = pending_peers.pop_front() else {
                break;
            };
            pending_set.remove(&addr);
            if !is_dialable_peer_addr(addr) || !in_flight_peers.insert(addr) {
                continue;
            }
            let wire = Arc::clone(&wire_counters);
            let settings_peer = Arc::clone(&settings);
            let utp_peer = utp_mux.clone();
            let progress_peer = progress_tx.clone();
            let geoip_peer = Arc::clone(&geoip);
            peer_set.spawn(async move {
                let (transport_mode, encryption_mode, proxy) = {
                    let s = lock_settings(&settings_peer);
                    (
                        effective_transport_mode(&s),
                        s.encryption_mode,
                        ProxyConfig::from_settings(&s),
                    )
                };
                let dial = dial_peer_with_mode(
                    addr,
                    info_hash,
                    peer_id,
                    transport_mode,
                    encryption_mode,
                    utp_peer.as_ref(),
                    proxy.as_ref(),
                )
                .await;
                let mut conn = match dial.result {
                    Ok(c) => c,
                    Err(err) => return (addr, Err(MetadataFetchError::Connection(err))),
                };
                if conn.remote_peer_id() == &peer_id {
                    return (
                        addr,
                        Err(MetadataFetchError::Connection(bt_net::PeerConnError::Io(
                            std::io::Error::new(
                                std::io::ErrorKind::ConnectionRefused,
                                "self-connection",
                            ),
                        ))),
                    );
                }
                conn.attach_wire_counters(wire);
                let peer_snap = PeerSnapshot {
                    addr: addr.to_string(),
                    country: geoip_peer.lookup_country_code(addr.ip()),
                    client: decode_peer_id(conn.remote_peer_id()),
                    transport: conn.transport_kind().to_owned(),
                    progress: 0.0,
                    download_rate_bps: 0,
                    upload_rate_bps: 0,
                };
                send_progress(
                    &progress_peer,
                    MetadataProgress::PeerConnected {
                        info_hash,
                        peer: peer_snap,
                    },
                )
                .await;
                let _disconnect_guard = PeerDisconnectGuard {
                    progress_tx: progress_peer,
                    info_hash,
                    addr,
                };
                let res = fetch_metadata_over_connection(conn, info_hash).await;
                (addr, res)
            });
        }

        if !persistent && tracker_set.is_empty() && peer_set.is_empty() && dht_done {
            break;
        }

        tokio::select! {
            Some(tr_res) = tracker_set.join_next(), if !tracker_set.is_empty() => {
                if let Ok((url, result)) = tr_res {
                    match result {
                        Ok(resp) => {
                            let seeds = resp.complete.unwrap_or(0) as usize;
                            let peer_count = resp.peers.len();
                            let min_iv = resp
                                .min_interval
                                .unwrap_or(MIN_TRACKER_INTERVAL_SECS)
                                .max(MIN_TRACKER_INTERVAL_SECS);
                            let next_secs = resp
                                .interval
                                .clamp(min_iv, MAX_TRACKER_INTERVAL_SECS);
                            if let Some(state) = tracker_states.get_mut(&url) {
                                state.in_flight = false;
                                state.consecutive_failures = 0;
                                state.last_seeds = seeds;
                                state.last_peers = peer_count;
                                state.next_announce_at =
                                    Instant::now() + Duration::from_secs(next_secs);
                                send_progress(
                                    &progress_tx,
                                    MetadataProgress::TrackerUpdated {
                                        info_hash,
                                        url: url.clone(),
                                        status: "working".to_owned(),
                                        update_in_secs: next_secs,
                                        seeds,
                                        peers: peer_count,
                                        announcing: false,
                                        is_error: false,
                                    },
                                )
                                .await;
                            }
                            log_event(
                                event_tx,
                                info_hash,
                                format!("[tracker] {url} -> {peer_count} peer(s), {seeds} seed(s)"),
                            );
                            enqueue_discovered_peers(
                                resp.peers,
                                &in_flight_peers,
                                &mut pending_set,
                                &mut pending_peers,
                                &mut peer_cooldowns,
                                &mut ever_saw_peer,
                            );
                        }
                        Err(err) => {
                            let err_str = err.to_string();
                            if let Some(state) = tracker_states.get_mut(&url) {
                                state.in_flight = false;
                                state.consecutive_failures =
                                    state.consecutive_failures.saturating_add(1);
                                let retry_secs =
                                    tracker_retry_backoff_secs(state.consecutive_failures);
                                state.next_announce_at =
                                    Instant::now() + Duration::from_secs(retry_secs);
                                send_progress(
                                    &progress_tx,
                                    MetadataProgress::TrackerUpdated {
                                        info_hash,
                                        url: url.clone(),
                                        status: err_str.clone(),
                                        update_in_secs: retry_secs,
                                        seeds: 0,
                                        peers: 0,
                                        announcing: false,
                                        is_error: true,
                                    },
                                )
                                .await;
                            }
                            log_event(
                                event_tx,
                                info_hash,
                                format!("[tracker] {url} failed: {err_str}"),
                            );
                        }
                    }
                }
            }
            dht_res = dht_rx.recv(), if !dht_done => {
                match dht_res {
                    Some(peers) => {
                        enqueue_discovered_peers(
                            peers,
                            &in_flight_peers,
                            &mut pending_set,
                            &mut pending_peers,
                            &mut peer_cooldowns,
                            &mut ever_saw_peer,
                        );
                    }
                    None => {
                        dht_done = true;
                    }
                }
            }
            Some(peer_res) = peer_set.join_next(), if !peer_set.is_empty() => {
                if let Ok((addr, result)) = peer_res {
                    in_flight_peers.remove(&addr);
                    match result {
                        Ok(info_bytes) => {
                            log_event(
                                event_tx,
                                info_hash,
                                format!(
                                    "[metadata] received {} bytes from {addr}; SHA-1 verified",
                                    info_bytes.len()
                                ),
                            );
                            let tiers: Vec<Vec<String>> =
                                tracker_order.iter().map(|t| vec![t.clone()]).collect();
                            match Metainfo::from_info_bytes(&info_bytes, &tiers) {
                                Ok(meta) => {
                                    tracker_set.abort_all();
                                    peer_set.abort_all();
                                    dht_task.abort();
                                    return Ok((meta, info_bytes));
                                }
                                Err(err) => {
                                    peer_cooldowns.insert(addr, Instant::now());
                                    log_event(
                                        event_tx,
                                        info_hash,
                                        format!("[metadata] invalid info dict from {addr}: {err}"),
                                    );
                                }
                            }
                        }
                        Err(err) => {
                            peer_cooldowns.insert(addr, Instant::now());
                            log_event(event_tx, info_hash, format!("[metadata] {addr}: {err}"));
                        }
                    }
                }
            }
            _ = schedule_tick.tick(), if persistent => {
                let now = Instant::now();
                let due: Vec<String> = tracker_order
                    .iter()
                    .filter(|url| {
                        tracker_states
                            .get(*url)
                            .is_some_and(|st| !st.in_flight && now >= st.next_announce_at)
                    })
                    .cloned()
                    .collect();
                for url in due {
                    if let Some(state) = tracker_states.get_mut(&url) {
                        launch_tracker_announce(
                            &url,
                            state,
                            info_hash,
                            peer_id,
                            listen_port,
                            &settings,
                            &wire_counters,
                            &mut tracker_set,
                            &progress_tx,
                            event_tx,
                        )
                        .await;
                    }
                }
            }
            ctrl = async {
                match control_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                match ctrl {
                    Some(MetadataControl::ForceReannounce) => {
                        peer_cooldowns.clear();
                        dht_wake.notify_one();
                        let urls = tracker_order.clone();
                        for url in urls {
                            if let Some(state) = tracker_states.get_mut(&url) {
                                state.consecutive_failures = 0;
                                state.next_announce_at = Instant::now();
                                if !state.in_flight {
                                    launch_tracker_announce(
                                        &url,
                                        state,
                                        info_hash,
                                        peer_id,
                                        listen_port,
                                        &settings,
                                        &wire_counters,
                                        &mut tracker_set,
                                        &progress_tx,
                                        event_tx,
                                    )
                                    .await;
                                }
                            }
                        }
                    }
                    Some(MetadataControl::ForceAnnounceUrl(raw_url)) => {
                        let url = normalize_tracker_url(&raw_url);
                        if let Some(state) = tracker_states.get_mut(&url) {
                            state.consecutive_failures = 0;
                            state.next_announce_at = Instant::now();
                            if !state.in_flight {
                                launch_tracker_announce(
                                    &url,
                                    state,
                                    info_hash,
                                    peer_id,
                                    listen_port,
                                    &settings,
                                    &wire_counters,
                                    &mut tracker_set,
                                    &progress_tx,
                                    event_tx,
                                )
                                .await;
                            }
                        }
                    }
                    Some(MetadataControl::AddTrackers(raw_urls)) => {
                        for raw in raw_urls {
                            let url = normalize_tracker_url(&raw);
                            if url.is_empty() || tracker_states.contains_key(&url) {
                                continue;
                            }
                            tracker_order.push(url.clone());
                            let mut state = MagnetTrackerState::new_due_now();
                            launch_tracker_announce(
                                &url,
                                &mut state,
                                info_hash,
                                peer_id,
                                listen_port,
                                &settings,
                                &wire_counters,
                                &mut tracker_set,
                                &progress_tx,
                                event_tx,
                            )
                            .await;
                            tracker_states.insert(url, state);
                        }
                    }
                    Some(MetadataControl::SetTrackers {
                        trackers: new_urls,
                        enable_dht,
                    }) => {
                        torrent_dht_flag.store(enable_dht, Ordering::Release);
                        if enable_dht {
                            dht_wake.notify_one();
                        }
                        let new_order = dedup_tracker_urls(&new_urls);
                        let new_set: HashSet<String> = new_order.iter().cloned().collect();
                        tracker_states.retain(|u, _| new_set.contains(u));
                        for url in &new_order {
                            if !tracker_states.contains_key(url) {
                                let mut state = MagnetTrackerState::new_due_now();
                                launch_tracker_announce(
                                    url,
                                    &mut state,
                                    info_hash,
                                    peer_id,
                                    listen_port,
                                    &settings,
                                    &wire_counters,
                                    &mut tracker_set,
                                    &progress_tx,
                                    event_tx,
                                )
                                .await;
                                tracker_states.insert(url.clone(), state);
                            }
                        }
                        tracker_order = new_order;
                    }
                    None => {
                        // Coordinator dropped our control channel; keep going only if not aborted.
                        control_rx = None;
                    }
                }
            }
        }
    }

    dht_task.abort();

    if !ever_saw_peer {
        Err("no peers found via trackers or DHT".to_owned())
    } else {
        Err("metadata could not be fetched from any peer".to_owned())
    }
}
