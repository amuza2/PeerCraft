//! Bencoded session persistence for reloading torrents across restarts.

use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use bt_core::{
    bencode, BencodeValue, EngineSettings, FilePriority, TorrentPriority, TorrentStatus,
};

/// Full persisted session state in `session.bencode` (torrents + warm DHT seed nodes + dead tracker backoff).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionState {
    pub torrents: Vec<SavedTorrent>,
    /// Up to 64 known-good DHT node addresses persisted across restarts for fast warm-up.
    pub dht_nodes: Vec<SocketAddr>,
    /// Persisted `(tracker_url, backoff_until_unix_secs)` entries so dead/NXDOMAIN hosts are skipped on restart.
    pub dead_trackers: Vec<(String, u64)>,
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
}

/// Default config path for Peercraft's session state file.
pub fn default_session_path() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME") {
        if !xdg.trim().is_empty() {
            return PathBuf::from(xdg).join("peercraft").join("session.bencode");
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
        },
    )
}

/// Persists both torrents and warm DHT node addresses atomically to `path`.
pub fn save_session_state(path: &Path, state: &SessionState) -> Result<(), std::io::Error> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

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
            BencodeValue::Dict(d)
        })
        .collect()
}

/// Loads previously saved torrents from `path`. Returns an empty list if not found.
pub fn load_session(path: &Path) -> Vec<SavedTorrent> {
    load_session_state(path).torrents
}

/// Loads full session state (torrents + warm DHT nodes) from `path`.
/// Backwards-compatible with legacy list-only `session.bencode` files (defaults `dht_nodes` to empty).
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
        return SessionState {
            torrents: decode_torrents(&list),
            dht_nodes: nodes,
            dead_trackers,
        };
    } else {
        return SessionState::default();
    };

    SessionState {
        torrents: decode_torrents(items),
        dht_nodes,
        dead_trackers: Vec::new(),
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
            },
        ];

        save_session(&path, &entries).unwrap();
        let loaded = load_session(&path);
        assert_eq!(loaded, entries);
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
        let state = SessionState {
            torrents: Vec::new(),
            dht_nodes: nodes.clone(),
            dead_trackers: vec![("udp://dead.example:6969/announce".to_owned(), 2_000_000_000)],
        };
        save_session_state(&path, &state).unwrap();
        let loaded = load_session_state(&path);
        assert_eq!(loaded.dht_nodes, nodes);
        assert_eq!(loaded.dead_trackers, state.dead_trackers);
        assert!(loaded.torrents.is_empty());

        // Legacy list-format session file without `dht_nodes` must load with empty `dht_nodes`.
        let legacy_bytes = BencodeValue::List(Vec::new()).encode();
        fs::write(&path, legacy_bytes).unwrap();
        let legacy = load_session_state(&path);
        assert!(legacy.dht_nodes.is_empty());
        assert!(legacy.dead_trackers.is_empty());
        assert!(legacy.torrents.is_empty());

        let _ = fs::remove_file(&path);
    }
}
