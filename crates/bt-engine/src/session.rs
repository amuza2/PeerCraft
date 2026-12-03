//! Bencoded session persistence for reloading torrents across restarts.

use std::collections::BTreeMap;
use std::fs;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use bt_core::{
    bencode, utc_day_index, BencodeValue, EngineSettings, FilePriority, TorrentPriority,
    TorrentStatus, TransferHistory, TransportMode,
};

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Full persisted session state in `session.bencode` (torrents + warm DHT seed nodes + dead tracker / bad peer backoff + transfer history).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionState {
    pub torrents: Vec<SavedTorrent>,
    /// Up to 64 known-good DHT node addresses persisted across restarts for fast warm-up.
    pub dht_nodes: Vec<SocketAddr>,
    /// Persisted `(tracker_url, backoff_until_unix_secs)` entries so dead/NXDOMAIN hosts are skipped on restart.
    pub dead_trackers: Vec<(String, u64)>,
    /// Persisted `(peer_ip, strike_count, cooldown_until_unix_secs)` entries so repeat corrupt peers stay in exponential backoff across restarts.
    pub bad_peer_cooldowns: Vec<(IpAddr, u32, u64)>,
    /// Optional persisted peer transport preference (`prefer_utp`, `prefer_tcp`, `tcp_only`, `utp_only`).
    pub transport_mode: Option<TransportMode>,
    /// Rolling daily transfer ledger mapping UTC day index (`unix_secs / 86_400`) to `(downloaded_bytes, uploaded_bytes)`, pruned to at most 365 days.
    pub transfer_history: BTreeMap<u64, (u64, u64)>,
    /// Persistent multi-year all-time downloaded payload bytes (preserved even after >365-day daily buckets are pruned).
    pub all_time_downloaded_bytes: u64,
    /// Persistent multi-year all-time uploaded payload bytes (preserved even after >365-day daily buckets are pruned).
    pub all_time_uploaded_bytes: u64,
}

/// One persisted torrent entry in `session.bencode`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedTorrent {
    pub torrent_bytes: Option<Vec<u8>>,
    pub magnet_uri: Option<String>,
    pub download_dir: PathBuf,
    pub status: TorrentStatus,
    pub priority: TorrentPriority,
    pub label: Option<String>,
    pub selected_files: Vec<bool>,
    /// Per-file download priorities (`Skip`, `Normal`, `High`), persisted for backwards compatibility.
    pub file_priorities: Vec<FilePriority>,
    /// Fast-resume verified piece bitfield bytes (optional for backwards compatibility).
    pub verified_bitfield: Option<Vec<u8>>,
    /// Fast-resume `(file_size, mtime_unix_secs)` per torrent file.
    pub file_fingerprints: Vec<(u64, u64)>,
    /// Persisted verified downloaded byte count for fast-resume.
    pub downloaded_bytes: u64,
    /// Persisted tracker URLs (including manually added trackers).
    pub custom_trackers: Vec<String>,
    /// Whether sequential piece downloading is enabled for this torrent.
    pub sequential_download: bool,
    /// Deterministic 1-based queue position across torrents.
    pub queue_position: usize,
    /// Per-torrent BEP 5 DHT enabled flag (defaults to `true` on legacy sessions).
    pub enable_dht: bool,
    /// Unix timestamp (UTC seconds) when the torrent was added (`None` for legacy sessions).
    pub added_at: Option<u64>,
    /// Unix timestamp (UTC seconds) when the torrent reached 100% completion (`None` if unfinished or legacy).
    pub completed_at: Option<u64>,
}

/// Default config path for PeerCraft's session state file.
pub fn default_session_path() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME") {
        if !xdg.trim().is_empty() {
            return PathBuf::from(xdg).join("peercraft").join("session.bencode");
        }
    }
    #[cfg(windows)]
    {
        for var in ["APPDATA", "LOCALAPPDATA"] {
            if let Ok(dir) = std::env::var(var) {
                if !dir.trim().is_empty() {
                    return PathBuf::from(dir).join("PeerCraft").join("session.bencode");
                }
            }
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        if !home.trim().is_empty() {
            return PathBuf::from(home)
                .join(".config")
                .join("peercraft")
                .join("session.bencode");
        }
    }
    PathBuf::from("./peercraft-session.bencode")
}

/// Default config path for Peercraft's global settings file.
pub fn default_settings_path() -> PathBuf {
    default_session_path().with_file_name("settings.bencode")
}

/// Persists global [`EngineSettings`] atomically to `path`.
pub fn save_settings(path: &Path, settings: &EngineSettings) -> Result<(), std::io::Error> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("bencode.tmp");
    fs::write(&tmp, settings.encode())?;
    fs::rename(&tmp, path)?;
    Ok(())
}

/// Loads global [`EngineSettings`] from `path`, falling back to defaults if absent.
pub fn load_settings(path: &Path) -> EngineSettings {
    match fs::read(path) {
        Ok(bytes) => EngineSettings::decode(&bytes),
        Err(_) => EngineSettings::default(),
    }
}

/// Persists `entries` atomically to `path`.
pub fn save_session(path: &Path, entries: &[SavedTorrent]) -> Result<(), std::io::Error> {
    save_session_state(
        path,
        &SessionState {
            torrents: entries.to_vec(),
            dht_nodes: Vec::new(),
            dead_trackers: Vec::new(),
            bad_peer_cooldowns: Vec::new(),
            transport_mode: None,
            transfer_history: BTreeMap::new(),
            all_time_downloaded_bytes: 0,
            all_time_uploaded_bytes: 0,
        },
    )
}

/// Persists torrents, warm DHT node addresses, dead tracker backoffs, active bad-peer cooldowns,
/// and rolling daily transfer history atomically to `path`.
pub fn save_session_state(path: &Path, state: &SessionState) -> Result<(), std::io::Error> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    let now_secs = now_unix_secs();
    let list = encode_torrents(&state.torrents);
    let mut root = BTreeMap::new();
    root.insert(b"torrents".to_vec(), BencodeValue::List(list));
    if !state.dht_nodes.is_empty() {
        let nodes: Vec<BencodeValue> = state
            .dht_nodes
            .iter()
            .take(64)
            .map(|a| BencodeValue::Bytes(a.to_string().into_bytes()))
            .collect();
        root.insert(b"dht_nodes".to_vec(), BencodeValue::List(nodes));
    }
    if !state.dead_trackers.is_empty() {
        let dead: Vec<BencodeValue> = state
            .dead_trackers
            .iter()
            .map(|(url, until)| {
                BencodeValue::List(vec![
                    BencodeValue::Bytes(url.as_bytes().to_vec()),
                    BencodeValue::Int(*until as i64),
                ])
            })
            .collect();
        root.insert(b"dead_trackers".to_vec(), BencodeValue::List(dead));
    }
    let active_bad_peers: Vec<BencodeValue> = state
        .bad_peer_cooldowns
        .iter()
        .filter(|(_, strikes, until)| *strikes > 0 && *until > now_secs)
        .map(|(ip, strikes, until)| {
            BencodeValue::List(vec![
                BencodeValue::Bytes(ip.to_string().into_bytes()),
                BencodeValue::Int(i64::from(*strikes)),
                BencodeValue::Int(*until as i64),
            ])
        })
        .collect();
    if !active_bad_peers.is_empty() {
        root.insert(
            b"bad_peer_cooldowns".to_vec(),
            BencodeValue::List(active_bad_peers),
        );
    }
    if let Some(mode) = state.transport_mode {
        root.insert(
            b"transport_mode".to_vec(),
            BencodeValue::Bytes(mode.as_str().as_bytes().to_vec()),
        );
    }
    let mut pruned_history = TransferHistory::from_parts(
        state.transfer_history.clone(),
        Some(state.all_time_downloaded_bytes),
        Some(state.all_time_uploaded_bytes),
    );
    pruned_history.prune(utc_day_index(now_secs));
    if !pruned_history.buckets().is_empty() {
        let rows: Vec<BencodeValue> = pruned_history
            .buckets()
            .iter()
            .map(|(&day, &(down, up))| {
                BencodeValue::List(vec![
                    BencodeValue::Int(day.min(i64::MAX as u64) as i64),
                    BencodeValue::Int(down.min(i64::MAX as u64) as i64),
                    BencodeValue::Int(up.min(i64::MAX as u64) as i64),
                ])
            })
            .collect();
        root.insert(b"transfer_history".to_vec(), BencodeValue::List(rows));
    }
    let (all_down, all_up) = pruned_history.all_time_totals();
    if all_down > 0 {
        root.insert(
            b"all_time_downloaded_bytes".to_vec(),
            BencodeValue::Int(all_down.min(i64::MAX as u64) as i64),
        );
    }
    if all_up > 0 {
        root.insert(
            b"all_time_uploaded_bytes".to_vec(),
            BencodeValue::Int(all_up.min(i64::MAX as u64) as i64),
        );
    }

    let encoded = BencodeValue::Dict(root).encode();
    let tmp = path.with_extension("bencode.tmp");
    fs::write(&tmp, &encoded)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

fn encode_torrents(entries: &[SavedTorrent]) -> Vec<BencodeValue> {
    entries
        .iter()
        .map(|entry| {
            let mut d = BTreeMap::new();
            if let Some(ref bytes) = entry.torrent_bytes {
                d.insert(
                    b"torrent_bytes".to_vec(),
                    BencodeValue::Bytes(bytes.clone()),
                );
            }
            if let Some(ref uri) = entry.magnet_uri {
                d.insert(
                    b"magnet_uri".to_vec(),
                    BencodeValue::Bytes(uri.as_bytes().to_vec()),
                );
            }
            d.insert(
                b"download_dir".to_vec(),
                BencodeValue::Bytes(entry.download_dir.to_string_lossy().as_bytes().to_vec()),
            );
            d.insert(
                b"status".to_vec(),
                BencodeValue::Bytes(status_to_str(entry.status).as_bytes().to_vec()),
            );
            d.insert(
                b"priority".to_vec(),
                BencodeValue::Bytes(entry.priority.as_str().as_bytes().to_vec()),
            );
            if let Some(ref lbl) = entry.label {
                d.insert(
                    b"label".to_vec(),
                    BencodeValue::Bytes(lbl.as_bytes().to_vec()),
                );
            }
            if !entry.selected_files.is_empty() {
                let sel: Vec<BencodeValue> = entry
                    .selected_files
                    .iter()
                    .map(|&b| BencodeValue::Int(i64::from(b)))
                    .collect();
                d.insert(b"selected_files".to_vec(), BencodeValue::List(sel));
            }
            if !entry.file_priorities.is_empty() {
                let prios: Vec<BencodeValue> = entry
                    .file_priorities
                    .iter()
                    .map(|&p| BencodeValue::Int(i64::from(p.as_u8())))
                    .collect();
                d.insert(b"file_priorities".to_vec(), BencodeValue::List(prios));
            }
            if let Some(ref bf) = entry.verified_bitfield {
                d.insert(
                    b"verified_bitfield".to_vec(),
                    BencodeValue::Bytes(bf.clone()),
                );
            }
            if !entry.file_fingerprints.is_empty() {
                let fps: Vec<BencodeValue> = entry
                    .file_fingerprints
                    .iter()
                    .map(|&(sz, mt)| {
                        BencodeValue::List(vec![
                            BencodeValue::Int(sz as i64),
                            BencodeValue::Int(mt as i64),
                        ])
                    })
                    .collect();
                d.insert(b"file_fingerprints".to_vec(), BencodeValue::List(fps));
            }
            if entry.downloaded_bytes > 0 {
                d.insert(
                    b"downloaded_bytes".to_vec(),
                    BencodeValue::Int(entry.downloaded_bytes as i64),
                );
            }
            if !entry.custom_trackers.is_empty() {
                let trs: Vec<BencodeValue> = entry
                    .custom_trackers
                    .iter()
                    .map(|u| BencodeValue::Bytes(u.as_bytes().to_vec()))
                    .collect();
                d.insert(b"custom_trackers".to_vec(), BencodeValue::List(trs));
            }
            if entry.sequential_download {
                d.insert(b"sequential_download".to_vec(), BencodeValue::Int(1));
            }
            if entry.queue_position > 0 {
                d.insert(
                    b"queue_position".to_vec(),
                    BencodeValue::Int(entry.queue_position as i64),
                );
            }
            d.insert(
                b"enable_dht".to_vec(),
                BencodeValue::Int(i64::from(entry.enable_dht)),
            );
            if let Some(ts) = entry.added_at {
                d.insert(
                    b"added_at".to_vec(),
                    BencodeValue::Int(ts.min(i64::MAX as u64) as i64),
                );
            }
            if let Some(ts) = entry.completed_at {
                d.insert(
                    b"completed_at".to_vec(),
                    BencodeValue::Int(ts.min(i64::MAX as u64) as i64),
                );
            }
            BencodeValue::Dict(d)
        })
        .collect()
}

/// Loads previously saved torrents from `path`. Returns an empty list if not found.
pub fn load_session(path: &Path) -> Vec<SavedTorrent> {
    load_session_state(path).torrents
}

/// Loads full session state (torrents + warm DHT nodes + active backoffs + transfer history) from `path`.
/// Backwards-compatible with legacy list-only and older dict `session.bencode` files.
pub fn load_session_state(path: &Path) -> SessionState {
    let Ok(bytes) = fs::read(path) else {
        return SessionState::default();
    };
    let Ok(val) = bencode::decode(&bytes) else {
        return SessionState::default();
    };

    let (items, dht_nodes) = if let Some(list) = val.as_list() {
        (list, Vec::new())
    } else if let Some(root) = val.as_dict() {
        let now_secs = now_unix_secs();
        let list = root
            .get(b"torrents".as_slice())
            .and_then(BencodeValue::as_list)
            .map(<[BencodeValue]>::to_vec)
            .unwrap_or_default();
        let nodes = root
            .get(b"dht_nodes".as_slice())
            .and_then(BencodeValue::as_list)
            .map(|l| {
                l.iter()
                    .filter_map(BencodeValue::as_str)
                    .filter_map(|s| s.parse::<SocketAddr>().ok())
                    .take(64)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let dead_trackers = root
            .get(b"dead_trackers".as_slice())
            .and_then(BencodeValue::as_list)
            .map(|l| {
                l.iter()
                    .filter_map(|pair| {
                        let items = pair.as_list()?;
                        let url = items.first()?.as_str()?.to_owned();
                        let until = items.get(1)?.as_int()?.max(0) as u64;
                        Some((url, until))
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let bad_peer_cooldowns = root
            .get(b"bad_peer_cooldowns".as_slice())
            .and_then(BencodeValue::as_list)
            .map(|l| {
                l.iter()
                    .filter_map(|entry| {
                        let items = entry.as_list()?;
                        let ip = items.first()?.as_str()?.parse::<IpAddr>().ok()?;
                        let strikes_i64 = items.get(1)?.as_int()?;
                        let until_i64 = items.get(2)?.as_int()?;
                        if strikes_i64 <= 0 || until_i64 <= 0 {
                            return None;
                        }
                        let strikes = u32::try_from(strikes_i64).ok()?;
                        let until = until_i64 as u64;
                        if until <= now_secs {
                            return None;
                        }
                        Some((ip, strikes, until))
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let transport_mode = root
            .get(b"transport_mode".as_slice())
            .and_then(BencodeValue::as_str)
            .map(TransportMode::from_str_lossy);
        let raw_history: BTreeMap<u64, (u64, u64)> = root
            .get(b"transfer_history".as_slice())
            .and_then(BencodeValue::as_list)
            .map(|l| {
                let mut map = BTreeMap::new();
                for entry in l {
                    let Some(items) = entry.as_list() else {
                        continue;
                    };
                    let (Some(day_i64), Some(down_i64), Some(up_i64)) = (
                        items.first().and_then(BencodeValue::as_int),
                        items.get(1).and_then(BencodeValue::as_int),
                        items.get(2).and_then(BencodeValue::as_int),
                    ) else {
                        continue;
                    };
                    if day_i64 < 0 || down_i64 < 0 || up_i64 < 0 {
                        continue;
                    }
                    let day = day_i64 as u64;
                    let down = down_i64 as u64;
                    let up = up_i64 as u64;
                    if down > 0 || up > 0 {
                        let slot = map.entry(day).or_insert((0u64, 0u64));
                        slot.0 = slot.0.saturating_add(down);
                        slot.1 = slot.1.saturating_add(up);
                    }
                }
                map
            })
            .unwrap_or_default();
        let saved_all_down = root
            .get(b"all_time_downloaded_bytes".as_slice())
            .and_then(BencodeValue::as_int)
            .and_then(|v| u64::try_from(v).ok());
        let saved_all_up = root
            .get(b"all_time_uploaded_bytes".as_slice())
            .and_then(BencodeValue::as_int)
            .and_then(|v| u64::try_from(v).ok());
        let mut history = TransferHistory::from_parts(raw_history, saved_all_down, saved_all_up);
        history.prune(utc_day_index(now_secs));
        let (all_time_downloaded_bytes, all_time_uploaded_bytes) = history.all_time_totals();
        return SessionState {
            torrents: decode_torrents(&list),
            dht_nodes: nodes,
            dead_trackers,
            bad_peer_cooldowns,
            transport_mode,
            transfer_history: history.into_buckets(),
            all_time_downloaded_bytes,
            all_time_uploaded_bytes,
        };
    } else {
        return SessionState::default();
    };

    SessionState {
        torrents: decode_torrents(items),
        dht_nodes,
        dead_trackers: Vec::new(),
        bad_peer_cooldowns: Vec::new(),
        transport_mode: None,
        transfer_history: BTreeMap::new(),
        all_time_downloaded_bytes: 0,
        all_time_uploaded_bytes: 0,
    }
}

fn decode_torrents(items: &[BencodeValue]) -> Vec<SavedTorrent> {
    let mut out = Vec::new();
    for item in items {
        let Some(d) = item.as_dict() else {
            continue;
        };
        let torrent_bytes = d
            .get(b"torrent_bytes".as_slice())
            .and_then(BencodeValue::as_bytes)
            .map(<[u8]>::to_vec);
        let magnet_uri = d
            .get(b"magnet_uri".as_slice())
            .and_then(BencodeValue::as_str)
            .map(str::to_owned);
        if torrent_bytes.is_none() && magnet_uri.is_none() {
            continue;
        }
        let Some(dir_str) = d
            .get(b"download_dir".as_slice())
            .and_then(BencodeValue::as_str)
        else {
            continue;
        };
        let status = d
            .get(b"status".as_slice())
            .and_then(BencodeValue::as_str)
            .map(status_from_str)
            .unwrap_or(TorrentStatus::Downloading);
        let priority = d
            .get(b"priority".as_slice())
            .and_then(BencodeValue::as_str)
            .map(TorrentPriority::from_str_lossy)
            .unwrap_or(TorrentPriority::Normal);
        let label = d
            .get(b"label".as_slice())
            .and_then(BencodeValue::as_str)
            .map(str::to_owned);
        let selected_files = d
            .get(b"selected_files".as_slice())
            .and_then(BencodeValue::as_list)
            .map(|l| {
                l.iter()
                    .map(|v| v.as_int().unwrap_or(1) != 0)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let file_priorities = d
            .get(b"file_priorities".as_slice())
            .and_then(BencodeValue::as_list)
            .map(|l| {
                l.iter()
                    .map(|v| FilePriority::from_u8(v.as_int().unwrap_or(1).clamp(0, 2) as u8))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_else(|| {
                selected_files
                    .iter()
                    .map(|&sel| {
                        if sel {
                            FilePriority::Normal
                        } else {
                            FilePriority::Skip
                        }
                    })
                    .collect()
            });
        let verified_bitfield = d
            .get(b"verified_bitfield".as_slice())
            .and_then(BencodeValue::as_bytes)
            .map(<[u8]>::to_vec);
        let file_fingerprints = d
            .get(b"file_fingerprints".as_slice())
            .and_then(BencodeValue::as_list)
            .map(|l| {
                l.iter()
                    .filter_map(|pair| {
                        let items = pair.as_list()?;
                        let sz = items.first()?.as_int()? as u64;
                        let mt = items.get(1)?.as_int()? as u64;
                        Some((sz, mt))
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let downloaded_bytes = d
            .get(b"downloaded_bytes".as_slice())
            .and_then(BencodeValue::as_int)
            .map(|v| v.max(0) as u64)
            .unwrap_or(0);
        let custom_trackers = d
            .get(b"custom_trackers".as_slice())
            .and_then(BencodeValue::as_list)
            .map(|l| {
                l.iter()
                    .filter_map(BencodeValue::as_str)
                    .map(str::to_owned)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let sequential_download = d
            .get(b"sequential_download".as_slice())
            .and_then(BencodeValue::as_int)
            .unwrap_or(0)
            != 0;
        let queue_position = d
            .get(b"queue_position".as_slice())
            .and_then(BencodeValue::as_int)
            .map(|v| v.max(0) as usize)
            .unwrap_or(0);
        let enable_dht = d
            .get(b"enable_dht".as_slice())
            .and_then(BencodeValue::as_int)
            .is_none_or(|v| v != 0);
        let added_at = d
            .get(b"added_at".as_slice())
            .and_then(BencodeValue::as_int)
            .and_then(|v| u64::try_from(v).ok());
        let completed_at = d
            .get(b"completed_at".as_slice())
            .and_then(BencodeValue::as_int)
            .and_then(|v| u64::try_from(v).ok());

        out.push(SavedTorrent {
            torrent_bytes,
            magnet_uri,
            download_dir: PathBuf::from(dir_str),
            status,
            priority,
            label,
            selected_files,
            file_priorities,
            verified_bitfield,
            file_fingerprints,
            downloaded_bytes,
            custom_trackers,
            sequential_download,
            queue_position,
            enable_dht,
            added_at,
            completed_at,
        });
    }
    out
}

fn status_to_str(status: TorrentStatus) -> &'static str {
    match status {
        TorrentStatus::FetchingMetadata => "metadata",
        TorrentStatus::Checking => "checking",
        TorrentStatus::Queued => "queued",
        TorrentStatus::Downloading => "downloading",
        TorrentStatus::Seeding => "seeding",
        TorrentStatus::Paused => "paused",
        TorrentStatus::Stopped => "stopped",
        TorrentStatus::Error => "error",
    }
}

fn status_from_str(s: &str) -> TorrentStatus {
    match s {
        "metadata" => TorrentStatus::FetchingMetadata,
        "checking" => TorrentStatus::Checking,
        "queued" => TorrentStatus::Queued,
        "seeding" => TorrentStatus::Seeding,
        "paused" => TorrentStatus::Paused,
        "stopped" => TorrentStatus::Stopped,
        "error" => TorrentStatus::Error,
        _ => TorrentStatus::Downloading,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_save_and_load_roundtrip() {
        let path = std::env::temp_dir().join("peercraft-session-roundtrip-test.bencode");
        let _ = fs::remove_file(&path);

        let entries = vec![
            SavedTorrent {
                torrent_bytes: Some(b"raw-torrent".to_vec()),
                magnet_uri: None,
                download_dir: PathBuf::from("/tmp/downloads"),
                status: TorrentStatus::Seeding,
                priority: TorrentPriority::High,
                label: Some("Books".to_owned()),
                selected_files: vec![true, false, true],
                file_priorities: vec![FilePriority::High, FilePriority::Skip, FilePriority::Normal],
                verified_bitfield: Some(vec![0b1100_0000]),
                file_fingerprints: vec![(16384, 1_700_000_000)],
                downloaded_bytes: 16384,
                custom_trackers: vec!["http://tracker.example.com/announce".to_owned()],
                sequential_download: true,
                queue_position: 1,
                enable_dht: true,
                added_at: Some(1_700_000_123),
                completed_at: Some(1_700_005_678),
            },
            SavedTorrent {
                torrent_bytes: None,
                magnet_uri: Some(
                    "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567".to_owned(),
                ),
                download_dir: PathBuf::from("/tmp/downloads"),
                status: TorrentStatus::Paused,
                priority: TorrentPriority::Low,
                label: None,
                selected_files: Vec::new(),
                file_priorities: Vec::new(),
                verified_bitfield: None,
                file_fingerprints: Vec::new(),
                downloaded_bytes: 0,
                custom_trackers: Vec::new(),
                sequential_download: false,
                queue_position: 2,
                enable_dht: false,
                added_at: None,
                completed_at: None,
            },
        ];

        save_session(&path, &entries).unwrap();
        let loaded = load_session(&path);
        assert_eq!(loaded, entries);

        // Legacy torrent entry lacking `added_at` / `completed_at` loads cleanly with `None`.
        let mut legacy_entry = BTreeMap::new();
        legacy_entry.insert(
            b"magnet_uri".to_vec(),
            BencodeValue::Bytes(
                b"magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567".to_vec(),
            ),
        );
        legacy_entry.insert(
            b"download_dir".to_vec(),
            BencodeValue::Bytes(b"/tmp/legacy".to_vec()),
        );
        let mut legacy_root = BTreeMap::new();
        legacy_root.insert(
            b"torrents".to_vec(),
            BencodeValue::List(vec![BencodeValue::Dict(legacy_entry)]),
        );
        fs::write(&path, BencodeValue::Dict(legacy_root).encode()).unwrap();
        let legacy_loaded = load_session(&path);
        assert_eq!(legacy_loaded.len(), 1);
        assert_eq!(legacy_loaded[0].added_at, None);
        assert_eq!(legacy_loaded[0].completed_at, None);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn session_dht_nodes_roundtrip_and_legacy_list_defaults_empty() {
        let path = std::env::temp_dir().join(format!(
            "peercraft-session-dht-test-{}.bencode",
            std::process::id()
        ));
        let _ = fs::remove_file(&path);

        let nodes: Vec<SocketAddr> = vec![
            "1.2.3.4:6881".parse().unwrap(),
            "5.6.7.8:51413".parse().unwrap(),
        ];
        let future_until = now_unix_secs().saturating_add(3600);
        let state = SessionState {
            torrents: Vec::new(),
            dht_nodes: nodes.clone(),
            dead_trackers: vec![("udp://dead.example:6969/announce".to_owned(), future_until)],
            bad_peer_cooldowns: vec![("198.51.100.7".parse().unwrap(), 2, future_until)],
            transport_mode: Some(TransportMode::PreferTcp),
            transfer_history: BTreeMap::new(),
            all_time_downloaded_bytes: 0,
            all_time_uploaded_bytes: 0,
        };
        save_session_state(&path, &state).unwrap();
        let loaded = load_session_state(&path);
        assert_eq!(loaded.dht_nodes, nodes);
        assert_eq!(loaded.dead_trackers, state.dead_trackers);
        assert_eq!(loaded.bad_peer_cooldowns, state.bad_peer_cooldowns);
        assert_eq!(loaded.transport_mode, Some(TransportMode::PreferTcp));
        assert!(loaded.transfer_history.is_empty());
        assert!(loaded.torrents.is_empty());

        // Legacy list-format session file without dict wrapper must load with empty tables.
        let legacy_bytes = BencodeValue::List(Vec::new()).encode();
        fs::write(&path, legacy_bytes).unwrap();
        let legacy = load_session_state(&path);
        assert!(legacy.dht_nodes.is_empty());
        assert!(legacy.dead_trackers.is_empty());
        assert!(legacy.bad_peer_cooldowns.is_empty());
        assert_eq!(legacy.transport_mode, None);
        assert!(legacy.transfer_history.is_empty());
        assert!(legacy.torrents.is_empty());

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn session_bad_peer_cooldowns_prunes_expired_on_save_and_load() {
        let path = std::env::temp_dir().join(format!(
            "peercraft-session-bad-peers-{}.bencode",
            std::process::id()
        ));
        let _ = fs::remove_file(&path);

        let now = now_unix_secs();
        let active_ip: IpAddr = "203.0.113.10".parse().unwrap();
        let expired_ip: IpAddr = "203.0.113.11".parse().unwrap();
        let active_until = now.saturating_add(1800);
        let expired_until = now.saturating_sub(10);

        let state = SessionState {
            torrents: Vec::new(),
            dht_nodes: Vec::new(),
            dead_trackers: Vec::new(),
            bad_peer_cooldowns: vec![(active_ip, 3, active_until), (expired_ip, 1, expired_until)],
            transport_mode: None,
            transfer_history: BTreeMap::new(),
            all_time_downloaded_bytes: 0,
            all_time_uploaded_bytes: 0,
        };
        save_session_state(&path, &state).unwrap();

        // Expired entry must be pruned on save (not present in bencoded file).
        let raw = fs::read(&path).unwrap();
        let decoded = bencode::decode(&raw).unwrap();
        let saved_list = decoded
            .as_dict()
            .and_then(|d| d.get(b"bad_peer_cooldowns".as_slice()))
            .and_then(BencodeValue::as_list)
            .expect("active bad peer saved");
        assert_eq!(saved_list.len(), 1);

        let loaded = load_session_state(&path);
        assert_eq!(
            loaded.bad_peer_cooldowns,
            vec![(active_ip, 3, active_until)]
        );

        // Manually write a session file containing an expired entry and confirm load prunes it.
        let mut root = BTreeMap::new();
        root.insert(b"torrents".to_vec(), BencodeValue::List(Vec::new()));
        root.insert(
            b"bad_peer_cooldowns".to_vec(),
            BencodeValue::List(vec![
                BencodeValue::List(vec![
                    BencodeValue::Bytes(expired_ip.to_string().into_bytes()),
                    BencodeValue::Int(2),
                    BencodeValue::Int(expired_until as i64),
                ]),
                BencodeValue::List(vec![
                    BencodeValue::Bytes(active_ip.to_string().into_bytes()),
                    BencodeValue::Int(2),
                    BencodeValue::Int(active_until as i64),
                ]),
            ]),
        );
        fs::write(&path, BencodeValue::Dict(root).encode()).unwrap();
        let pruned_on_load = load_session_state(&path);
        assert_eq!(
            pruned_on_load.bad_peer_cooldowns,
            vec![(active_ip, 2, active_until)]
        );

        // Older dict format without `bad_peer_cooldowns` key loads cleanly.
        let mut legacy_dict = BTreeMap::new();
        legacy_dict.insert(b"torrents".to_vec(), BencodeValue::List(Vec::new()));
        fs::write(&path, BencodeValue::Dict(legacy_dict).encode()).unwrap();
        let legacy = load_session_state(&path);
        assert!(legacy.bad_peer_cooldowns.is_empty());
        assert_eq!(legacy.transport_mode, None);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn session_transfer_history_roundtrip_pruning_and_legacy_compat() {
        let path = std::env::temp_dir().join(format!(
            "peercraft-session-transfer-history-{}.bencode",
            std::process::id()
        ));
        let _ = fs::remove_file(&path);

        let today = utc_day_index(now_unix_secs());
        let mut buckets = BTreeMap::new();
        buckets.insert(today, (1_500_000, 750_000));
        buckets.insert(today.saturating_sub(10), (500_000, 250_000));
        buckets.insert(today.saturating_sub(364), (10_000, 5_000));
        // Older than 365 days (must be pruned on save).
        buckets.insert(today.saturating_sub(365), (999_999, 888_888));

        let state = SessionState {
            transfer_history: buckets,
            all_time_downloaded_bytes: 50_000_000,
            all_time_uploaded_bytes: 25_000_000,
            ..SessionState::default()
        };
        save_session_state(&path, &state).unwrap();

        let loaded = load_session_state(&path);
        assert_eq!(loaded.transfer_history.len(), 3);
        assert_eq!(
            loaded.transfer_history.get(&today),
            Some(&(1_500_000, 750_000))
        );
        assert_eq!(
            loaded.transfer_history.get(&today.saturating_sub(10)),
            Some(&(500_000, 250_000))
        );
        assert_eq!(
            loaded.transfer_history.get(&today.saturating_sub(364)),
            Some(&(10_000, 5_000))
        );
        assert!(!loaded
            .transfer_history
            .contains_key(&today.saturating_sub(365)));
        // Multi-year all-time totals persist intact even when >365-day daily buckets are pruned.
        assert_eq!(loaded.all_time_downloaded_bytes, 50_000_000);
        assert_eq!(loaded.all_time_uploaded_bytes, 25_000_000);

        // Older session.bencode with `transfer_history` buckets but NO all-time keys seeds
        // all-time totals from existing daily buckets (including >365-day buckets before pruning).
        let mut root = BTreeMap::new();
        root.insert(b"torrents".to_vec(), BencodeValue::List(Vec::new()));
        root.insert(
            b"transfer_history".to_vec(),
            BencodeValue::List(vec![
                BencodeValue::List(vec![
                    BencodeValue::Int(today.saturating_sub(400) as i64),
                    BencodeValue::Int(123_456),
                    BencodeValue::Int(654_321),
                ]),
                BencodeValue::List(vec![
                    BencodeValue::Int(today as i64),
                    BencodeValue::Int(4_096),
                    BencodeValue::Int(2_048),
                ]),
            ]),
        );
        fs::write(&path, BencodeValue::Dict(root).encode()).unwrap();
        let pruned = load_session_state(&path);
        assert_eq!(pruned.transfer_history.len(), 1);
        assert_eq!(pruned.transfer_history.get(&today), Some(&(4_096, 2_048)));
        assert_eq!(pruned.all_time_downloaded_bytes, 123_456 + 4_096);
        assert_eq!(pruned.all_time_uploaded_bytes, 654_321 + 2_048);

        // Legacy session.bencode without `transfer_history` or all-time keys loads cleanly with zeros.
        let mut legacy_dict = BTreeMap::new();
        legacy_dict.insert(b"torrents".to_vec(), BencodeValue::List(Vec::new()));
        fs::write(&path, BencodeValue::Dict(legacy_dict).encode()).unwrap();
        let legacy = load_session_state(&path);
        assert!(legacy.transfer_history.is_empty());
        assert_eq!(legacy.all_time_downloaded_bytes, 0);
        assert_eq!(legacy.all_time_uploaded_bytes, 0);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn legacy_session_without_enable_dht_defaults_to_true() {
        let path = std::env::temp_dir().join(format!(
            "peercraft-session-legacy-dht-{}.bencode",
            std::process::id()
        ));
        let _ = fs::remove_file(&path);

        let mut item = BTreeMap::new();
        item.insert(
            b"torrent_bytes".to_vec(),
            BencodeValue::Bytes(b"legacy-bytes".to_vec()),
        );
        item.insert(
            b"download_dir".to_vec(),
            BencodeValue::Bytes(b"/tmp/downloads".to_vec()),
        );
        let mut root = BTreeMap::new();
        root.insert(
            b"torrents".to_vec(),
            BencodeValue::List(vec![BencodeValue::Dict(item)]),
        );
        fs::write(&path, BencodeValue::Dict(root).encode()).unwrap();

        let loaded = load_session(&path);
        assert_eq!(loaded.len(), 1);
        assert!(loaded[0].enable_dht);

        let _ = fs::remove_file(&path);
    }
}
