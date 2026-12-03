//! Engine-first command, event, and snapshot types shared across crates.
//!
//! Following the PhotoCraft layered architecture, `bt-ui` never touches network
//! sockets or disk I/O directly — it only renders [`EngineSnapshot`] and dispatches
//! [`EngineCommand`] values to the engine.

use std::path::PathBuf;

use crate::bitfield::Bitfield;
use crate::history::DEFAULT_TRANSFER_HISTORY_DAYS;
use crate::metainfo::Metainfo;
use crate::settings::{EngineSettings, TorrentProperties};
use crate::sha1::InfoHash;

/// Peer-slot scheduling priority for a torrent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum TorrentPriority {
    Low,
    #[default]
    Normal,
    High,
}

impl TorrentPriority {
    /// Maximum concurrent peer connections allocated for a torrent at this priority.
    pub const fn max_peer_slots(self) -> usize {
        match self {
            Self::Low => 40,
            Self::Normal => 50,
            Self::High => 60,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Low => "Low",
            Self::Normal => "Normal",
            Self::High => "High",
        }
    }

    pub fn from_str_lossy(s: &str) -> Self {
        match s.to_ascii_lowercase().as_str() {
            "low" => Self::Low,
            "high" => Self::High,
            _ => Self::Normal,
        }
    }
}

/// Options selected in the "Add New Torrent" dialog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddTorrentOptions {
    pub download_dir: PathBuf,
    pub start_torrent: bool,
    pub skip_hash_check: bool,
    pub add_to_top: bool,
    pub label: Option<String>,
    pub priority: TorrentPriority,
    /// Optional per-file selection mask (empty means all files selected).
    pub selected_files: Vec<bool>,
    /// Download pieces sequentially from lowest index to highest.
    pub sequential_download: bool,
}

impl Default for AddTorrentOptions {
    fn default() -> Self {
        Self {
            download_dir: PathBuf::from("./downloads"),
            start_torrent: true,
            skip_hash_check: false,
            add_to_top: false,
            label: None,
            priority: TorrentPriority::Normal,
            selected_files: Vec::new(),
            sequential_download: false,
        }
    }
}

/// Commands sent from `bt-ui` (or a CLI/MCP adapter) into the BitTorrent engine.
#[derive(Debug, Clone)]
pub enum EngineCommand {
    AddTorrentBytes {
        bytes: Vec<u8>,
        download_dir: PathBuf,
    },
    /// Reads a `.torrent` file inside `bt-engine` so `bt-ui` never performs disk I/O.
    AddTorrentFile {
        path: PathBuf,
        download_dir: PathBuf,
    },
    /// Adds a `.torrent` file with full dialog options.
    AddTorrentConfigured {
        path: PathBuf,
        options: AddTorrentOptions,
    },
    AddMagnet {
        uri: String,
        download_dir: PathBuf,
    },
    /// Adds a magnet URI with full dialog options.
    AddMagnetConfigured {
        uri: String,
        options: AddTorrentOptions,
    },
    /// Adds a torrent whose metadata was already fetched in the Add Modal,
    /// skipping redundant BEP 9 metadata fetching and starting piece downloads immediately.
    AddResolvedTorrent {
        meta: Box<Metainfo>,
        info_bytes: Vec<u8>,
        options: AddTorrentOptions,
    },
    Pause(InfoHash),
    Resume(InfoHash),
    Stop(InfoHash),
    SetPriority {
        info_hash: InfoHash,
        priority: TorrentPriority,
    },
    /// Assigns or clears a custom label on a torrent.
    SetLabel {
        info_hash: InfoHash,
        label: Option<String>,
    },
    /// Updates which files should be downloaded for a torrent.
    SetSelectedFiles {
        info_hash: InfoHash,
        selected_files: Vec<bool>,
    },
    /// Atomically updates per-file download priorities (`Skip`, `Normal`, `High`).
    SetFilePriorities {
        info_hash: InfoHash,
        updates: Vec<(usize, FilePriority)>,
    },
    /// Updates per-torrent properties (trackers, bandwidth caps, seeding goal, flags).
    UpdateTorrentProperties {
        info_hash: InfoHash,
        properties: Box<TorrentProperties>,
    },
    /// Updates global engine settings (Connection, Bandwidth, BitTorrent, Labels).
    UpdateSettings(Box<EngineSettings>),
    /// Clears all recorded daily transfer history buckets, resets active period totals to `0`,
    /// and persists the cleared ledger immediately.
    ResetTransferHistory,
    /// Disconnects a specific peer (`ip:port`) from a torrent.
    DisconnectPeer {
        info_hash: InfoHash,
        addr: String,
    },
    /// Bans an IP address across the session and disconnects active sessions from it.
    BanPeerIp {
        ip: String,
    },
    /// Triggers an immediate re-announce to a specific tracker URL.
    AnnounceTracker {
        info_hash: InfoHash,
        url: String,
    },
    /// Triggers an immediate re-announce to all trackers on the torrent.
    AnnounceAllTrackers(InfoHash),
    /// Stops the torrent, clears its in-memory bitfield, and re-verifies all pieces on disk.
    ForceRecheck(InfoHash),
    /// Changes the torrent's base save directory and triggers a full re-check at the new location.
    SetLocation {
        info_hash: InfoHash,
        new_save_dir: PathBuf,
    },
    /// Cancels an in-flight manual announce to a specific tracker URL.
    CancelTrackerAnnounce {
        info_hash: InfoHash,
        url: String,
    },
    /// Adds a tracker URL to the torrent and immediately announces to it.
    AddTracker {
        info_hash: InfoHash,
        url: String,
    },
    /// Removes a tracker URL from the torrent.
    RemoveTracker {
        info_hash: InfoHash,
        url: String,
    },
    /// Moves a tracker up or down in the torrent's tracker list.
    ReorderTracker {
        info_hash: InfoHash,
        url: String,
        move_up: bool,
    },
    /// Toggles sequential piece selection for a torrent.
    SetSequentialDownload {
        info_hash: InfoHash,
        enabled: bool,
    },
    /// Moves a torrent up (`delta < 0`) or down (`delta > 0`) in the queue and re-evaluates queue limits.
    MoveQueue {
        info_hash: InfoHash,
        delta: i32,
    },
    /// Activates HTTP range streaming for `(info_hash, file_index)`.
    /// Promotes the file from `Skip` to `High` if needed, resumes the torrent if paused/stopped,
    /// prioritizes streaming pieces, and replies with `Ok(local_stream_url)` or `Err(reason)`.
    StartStream {
        info_hash: InfoHash,
        file_index: usize,
        reply: std::sync::mpsc::Sender<Result<String, String>>,
    },
    /// Clears any active streaming priority window on `info_hash`.
    StopStream {
        info_hash: InfoHash,
    },
    Remove {
        info_hash: InfoHash,
        delete_files: bool,
    },
    Shutdown,
}

/// Lifecycle state of a single torrent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TorrentStatus {
    FetchingMetadata,
    Checking,
    Queued,
    Downloading,
    Seeding,
    Paused,
    Stopped,
    Error,
}

/// Read-only view of one tracker entry for a torrent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackerSnapshot {
    pub tier: usize,
    pub url: String,
    pub status: String,
    pub update_in_secs: u64,
    pub seeds: usize,
    pub peers: usize,
    pub downloaded: usize,
    pub announcing: bool,
    pub is_error: bool,
}

/// Read-only view of one connected peer.
#[derive(Debug, Clone, PartialEq)]
pub struct PeerSnapshot {
    pub addr: String,
    pub country: String,
    pub client: String,
    pub transport: String,
    pub progress: f32,
    pub download_rate_bps: u64,
    pub upload_rate_bps: u64,
}

/// Per-file download priority.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FilePriority {
    Skip = 0,
    #[default]
    Normal = 1,
    High = 2,
}

impl FilePriority {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Skip => "Skip",
            Self::Normal => "Normal",
            Self::High => "High",
        }
    }

    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    pub const fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Skip,
            2 => Self::High,
            _ => Self::Normal,
        }
    }

    pub const fn is_wanted(self) -> bool {
        !matches!(self, Self::Skip)
    }
}

/// Read-only view of one file inside a torrent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileSnapshot {
    pub path: String,
    pub size: u64,
    pub selected: bool,
    pub priority: FilePriority,
}

/// Read-only view of a single torrent for rendering in `bt-ui`.
#[derive(Debug, Clone, PartialEq)]
pub struct TorrentSnapshot {
    pub info_hash: InfoHash,
    pub name: String,
    pub status: TorrentStatus,
    pub priority: TorrentPriority,
    pub label: Option<String>,
    pub total_bytes: u64,
    pub downloaded_bytes: u64,
    pub uploaded_bytes: u64,
    pub remaining_bytes: u64,
    pub download_rate_bps: u64,
    pub upload_rate_bps: u64,
    pub connected_peers: usize,
    pub seeds: usize,
    pub progress: f32,
    pub save_dir: PathBuf,
    pub save_path: PathBuf,
    pub piece_length: u64,
    pub num_pieces: usize,
    pub completed_pieces: usize,
    pub pieces: Bitfield,
    pub elapsed_secs: u64,
    pub trackers: Vec<TrackerSnapshot>,
    pub peers: Vec<PeerSnapshot>,
    pub files: Vec<FileSnapshot>,
    pub properties: TorrentProperties,
    pub sequential_download: bool,
    pub queue_position: usize,
    /// Unix timestamp (UTC seconds) when the torrent was added (`None` for legacy sessions).
    pub added_at: Option<u64>,
    /// Unix timestamp (UTC seconds) when the torrent finished downloading/verifying 100%.
    pub completed_at: Option<u64>,
    /// File index currently being streamed via the local HTTP range server, if active.
    pub streaming_file_index: Option<usize>,
    /// Local loopback HTTP streaming URL while streaming is active, if any.
    pub stream_url: Option<String>,
}

impl TorrentSnapshot {
    /// Returns the preferred destination folder candidate for opening in the OS file manager:
    /// `<save_dir>/<name>` for multi-file torrents, or `save_dir` for single-file / unresolved torrents.
    pub fn destination_folder_candidate(&self) -> PathBuf {
        if self.files.len() > 1 && !self.name.is_empty() {
            self.save_dir.join(&self.name)
        } else {
            self.save_dir.clone()
        }
    }
}

/// Read-only snapshot of the entire engine state.
#[derive(Debug, Clone, PartialEq)]
pub struct EngineSnapshot {
    pub torrents: Vec<TorrentSnapshot>,
    /// Number of active nodes in the DHT routing table (0 if DHT is disabled).
    pub dht_nodes: usize,
    /// Cumulative downloaded `PeerMessage::Piece` block payload bytes across the session.
    pub payload_down_bytes: u64,
    /// Cumulative uploaded `PeerMessage::Piece` block payload bytes across the session.
    pub payload_up_bytes: u64,
    /// Cumulative downloaded wire overhead bytes (handshakes, bitfields, Have, PEX, DHT,
    /// trackers, and message framing headers).
    pub overhead_down_bytes: u64,
    /// Cumulative uploaded wire overhead bytes (handshakes, bitfields, Have, PEX, DHT,
    /// trackers, and message framing headers).
    pub overhead_up_bytes: u64,
    /// Live global payload-only download rate (bytes/sec, strictly `PeerMessage::Piece` blocks).
    pub payload_down_rate_bps: u64,
    /// Live global payload-only upload rate (bytes/sec, strictly `PeerMessage::Piece` blocks).
    pub payload_up_rate_bps: u64,
    /// Live global wire overhead download rate (bytes/sec).
    pub overhead_down_rate_bps: u64,
    /// Live global wire overhead upload rate (bytes/sec).
    pub overhead_up_rate_bps: u64,
    /// Persistent downloaded bytes across `history_period_days` (or all-time when `0`).
    pub history_downloaded_bytes: u64,
    /// Persistent uploaded bytes across `history_period_days` (or all-time when `0`).
    pub history_uploaded_bytes: u64,
    /// Active transfer history period in days (`1..=365`, or `0` for all time).
    pub history_period_days: u32,
}

impl Default for EngineSnapshot {
    fn default() -> Self {
        Self {
            torrents: Vec::new(),
            dht_nodes: 0,
            payload_down_bytes: 0,
            payload_up_bytes: 0,
            overhead_down_bytes: 0,
            overhead_up_bytes: 0,
            payload_down_rate_bps: 0,
            payload_up_rate_bps: 0,
            overhead_down_rate_bps: 0,
            overhead_up_rate_bps: 0,
            history_downloaded_bytes: 0,
            history_uploaded_bytes: 0,
            history_period_days: DEFAULT_TRANSFER_HISTORY_DAYS,
        }
    }
}

/// Events emitted by the engine to observers (UI, logger, CLI).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineEvent {
    TorrentAdded(InfoHash),
    PieceVerified {
        info_hash: InfoHash,
        piece_index: u32,
    },
    StatusChanged {
        info_hash: InfoHash,
        status: TorrentStatus,
    },
    /// Emitted once when an active `Downloading` torrent verifies its final wanted piece
    /// and transitions to `Seeding`.
    TorrentCompleted {
        info_hash: InfoHash,
        name: String,
        save_dir: PathBuf,
    },
    /// Human-readable progress line (tracker announces, metadata fetch, peers) for the Logger.
    Log {
        info_hash: Option<InfoHash>,
        message: String,
    },
    TorrentRemoved(InfoHash),
    Error {
        info_hash: Option<InfoHash>,
        message: String,
    },
}
