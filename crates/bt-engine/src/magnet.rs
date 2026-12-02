//! Magnet-link metadata acquisition (BEP 9 / BEP 10) orchestration with concurrent
//! tracker announces and parallel peer metadata dialing.

use std::collections::{HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bt_core::{normalize_socket_addr, EncryptionMode, EngineEvent, InfoHash, Metainfo, PeerId};
use bt_net::{
    announce_counted_with_proxy, fetch_metadata_counted_with_proxy, AnnounceEvent, AnnounceRequest,
    DhtClient, ProxyConfig, WireCounters,
};
use tokio::sync::{broadcast, mpsc};
use tokio::task::{JoinHandle, JoinSet};

use crate::is_dialable_peer_addr;

const MAX_PARALLEL_METADATA_PEERS: usize = 16;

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

/// Spawns a task that announces to the magnet's trackers (and/or queries BEP 5 DHT)
/// concurrently, fetches the `info` dictionary from peers, and reports a [`MetadataOutcome`].
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_metadata_fetcher(
    info_hash: InfoHash,
    trackers: Vec<String>,
    peer_id: PeerId,
    listen_port: u16,
    dht: Option<DhtClient>,
    encryption_mode: EncryptionMode,
    proxy: Option<ProxyConfig>,
    wire_counters: Arc<WireCounters>,
    outcome_tx: mpsc::Sender<MetadataOutcome>,
    event_tx: broadcast::Sender<EngineEvent>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let outcome = match fetch_inner(
            info_hash,
            &trackers,
            peer_id,
            listen_port,
            dht,
            encryption_mode,
            proxy,
            wire_counters,
            true,
            &event_tx,
        )
        .await
        {
            Ok((meta, info_bytes)) => MetadataOutcome::Ready {
                info_hash,
                meta: Box::new(meta),
                info_bytes,
            },
            Err(message) => MetadataOutcome::Failed { info_hash, message },
        };
        let _ = outcome_tx.send(outcome).await;
    })
}

/// Announces to all magnet trackers concurrently (and queries BEP 5 DHT when active,
/// including for trackerless magnets) and immediately dials discovered peers in parallel
/// to download and verify the BEP 9 `info` dictionary (bounded for modal preview).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn fetch(
    info_hash: InfoHash,
    trackers: &[String],
    peer_id: PeerId,
    listen_port: u16,
    dht: Option<DhtClient>,
    encryption_mode: EncryptionMode,
    proxy: Option<ProxyConfig>,
    wire_counters: Arc<WireCounters>,
    event_tx: &broadcast::Sender<EngineEvent>,
) -> Result<(Metainfo, Vec<u8>), String> {
    fetch_inner(
        info_hash,
        trackers,
        peer_id,
        listen_port,
        dht,
        encryption_mode,
        proxy,
        wire_counters,
        false,
        event_tx,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn fetch_inner(
    info_hash: InfoHash,
    trackers: &[String],
    peer_id: PeerId,
    listen_port: u16,
    dht: Option<DhtClient>,
    encryption_mode: EncryptionMode,
    proxy: Option<ProxyConfig>,
    wire_counters: Arc<WireCounters>,
    persistent_dht_retry: bool,
    event_tx: &broadcast::Sender<EngineEvent>,
) -> Result<(Metainfo, Vec<u8>), String> {
    // Suppress direct UDP DHT and UDP trackers whenever a proxy is active to prevent IP leaks.
    let effective_dht = if proxy.is_some() { None } else { dht };
    let usable_trackers: Vec<String> = trackers
        .iter()
        .filter(|url| !(proxy.is_some() && url.starts_with("udp://")))
        .cloned()
        .collect();

    if usable_trackers.is_empty() && effective_dht.is_none() {
        if proxy.is_some() {
            return Err(
                "no HTTP/HTTPS trackers available while proxy is active (UDP/DHT disabled)"
                    .to_owned(),
            );
        }
        return Err("magnet link has no trackers and DHT is disabled".to_owned());
    }

    let req = AnnounceRequest {
        info_hash,
        peer_id,
        port: listen_port,
        uploaded: 0,
        downloaded: 0,
        left: 1,
        compact: true,
        event: Some(AnnounceEvent::Started),
    };

    // Announce to all trackers concurrently so one dead tracker never blocks metadata fetch.
    let mut tracker_set = JoinSet::new();
    for url in &usable_trackers {
        let url_owned = url.clone();
        let req_clone = req.clone();
        let wire = Arc::clone(&wire_counters);
        let proxy_tr = proxy.clone();
        log_event(
            event_tx,
            info_hash,
            format!("[tracker] announcing to {url_owned}"),
        );
        tracker_set.spawn(async move {
            let res =
                announce_counted_with_proxy(&url_owned, &req_clone, &wire, proxy_tr.as_ref()).await;
            (url_owned, res)
        });
    }

    // Query BEP 5 DHT concurrently (essential for trackerless magnets and extra peers).
    let (dht_tx, mut dht_rx) = mpsc::unbounded_channel::<Vec<SocketAddr>>();
    let dht_task = effective_dht.map(|client| {
        let event_dht = event_tx.clone();
        let tx = dht_tx.clone();
        tokio::spawn(async move {
            log_event(
                &event_dht,
                info_hash,
                "[dht] searching DHT for metadata peers".to_owned(),
            );
            let mut round = 0usize;
            loop {
                if client.node_count() == 0 {
                    tokio::time::sleep(Duration::from_secs(2)).await;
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
                if !persistent_dht_retry && round >= 4 {
                    break;
                }
                let wait = if persistent_dht_retry {
                    Duration::from_secs(12)
                } else {
                    Duration::from_secs(2)
                };
                tokio::time::sleep(wait).await;
            }
        })
    });
    drop(dht_tx);
    let mut dht_done = dht_task.is_none();

    let tiers: Vec<Vec<String>> = trackers.iter().map(|t| vec![t.clone()]).collect();
    let mut seen_peers: HashSet<SocketAddr> = HashSet::new();
    let mut pending_peers: VecDeque<SocketAddr> = VecDeque::new();
    let mut peer_set = JoinSet::new();

    loop {
        while peer_set.len() < MAX_PARALLEL_METADATA_PEERS {
            let Some(addr) = pending_peers.pop_front() else {
                break;
            };
            if !is_dialable_peer_addr(addr) {
                continue;
            }
            let wire = Arc::clone(&wire_counters);
            let proxy_peer = proxy.clone();
            peer_set.spawn(async move {
                (
                    addr,
                    fetch_metadata_counted_with_proxy(
                        addr,
                        info_hash,
                        peer_id,
                        wire,
                        encryption_mode,
                        proxy_peer.as_ref(),
                    )
                    .await,
                )
            });
        }

        if tracker_set.is_empty() && peer_set.is_empty() && dht_done {
            break;
        }

        tokio::select! {
            Some(tr_res) = tracker_set.join_next(), if !tracker_set.is_empty() => {
                if let Ok((url, result)) = tr_res {
                    match result {
                        Ok(resp) => {
                            let seeds = resp.complete.unwrap_or(0);
                            log_event(
                                event_tx,
                                info_hash,
                                format!(
                                    "[tracker] {url} -> {} peer(s), {seeds} seed(s)",
                                    resp.peers.len()
                                ),
                            );
                            for peer in resp.peers {
                                let peer = normalize_socket_addr(peer);
                                if is_dialable_peer_addr(peer) && seen_peers.insert(peer) {
                                    pending_peers.push_back(peer);
                                }
                            }
                        }
                        Err(err) => {
                            log_event(
                                event_tx,
                                info_hash,
                                format!("[tracker] {url} failed: {err}"),
                            );
                        }
                    }
                }
            }
            dht_res = dht_rx.recv(), if !dht_done => {
                match dht_res {
                    Some(peers) => {
                        for peer in peers {
                            let peer = normalize_socket_addr(peer);
                            if is_dialable_peer_addr(peer) && seen_peers.insert(peer) {
                                pending_peers.push_back(peer);
                            }
                        }
                    }
                    None => {
                        dht_done = true;
                    }
                }
            }
            Some(peer_res) = peer_set.join_next(), if !peer_set.is_empty() => {
                if let Ok((addr, result)) = peer_res {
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
                            match Metainfo::from_info_bytes(&info_bytes, &tiers) {
                                Ok(meta) => {
                                    tracker_set.abort_all();
                                    peer_set.abort_all();
                                    if let Some(h) = dht_task {
                                        h.abort();
                                    }
                                    return Ok((meta, info_bytes));
                                }
                                Err(err) => log_event(
                                    event_tx,
                                    info_hash,
                                    format!("[metadata] invalid info dict from {addr}: {err}"),
                                ),
                            }
                        }
                        Err(err) => {
                            log_event(event_tx, info_hash, format!("[metadata] {addr}: {err}"));
                        }
                    }
                }
            }
        }
    }

    if let Some(h) = dht_task {
        h.abort();
    }

    if seen_peers.is_empty() {
        Err("no peers found via trackers or DHT".to_owned())
    } else {
        Err("metadata could not be fetched from any peer".to_owned())
    }
}
