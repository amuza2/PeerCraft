//! Pure-data BitTorrent Classic settings and per-torrent properties models
//! with canonical Bencode serialization for config persistence.

use std::collections::BTreeMap;

use crate::bencode::{self, BencodeValue};
use crate::history::{
    clamp_transfer_history_days, DEFAULT_TRANSFER_HISTORY_DAYS, MAX_TRANSFER_HISTORY_DAYS,
};

/// Default desktop UI base font size in logical pixels.
pub const DEFAULT_UI_FONT_SIZE: u8 = 13;
/// Minimum allowed desktop UI base font size in logical pixels.
pub const MIN_UI_FONT_SIZE: u8 = 10;
/// Maximum allowed desktop UI base font size in logical pixels.
pub const MAX_UI_FONT_SIZE: u8 = 18;

/// Clamps a UI font size into the supported `10..=18` px range.
pub const fn clamp_ui_font_size(size: u8) -> u8 {
    if size < MIN_UI_FONT_SIZE {
        MIN_UI_FONT_SIZE
    } else if size > MAX_UI_FONT_SIZE {
        MAX_UI_FONT_SIZE
    } else {
        size
    }
}

/// Preferred external media player for Watch-Without-Waiting torrent streaming.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StreamPlayerPreference {
    /// Automatically probe `mpv`, `vlc`, and other native media players on `PATH`.
    #[default]
    Auto,
    /// Prefer `mpv` (supports live in-app JSON IPC playback controls).
    Mpv,
    /// Prefer VLC media player.
    Vlc,
    /// Launch a user-configured custom command line.
    Custom,
}

impl StreamPlayerPreference {
    /// All selectable player modes in UI order.
    pub const ALL: &'static [Self] = &[Self::Auto, Self::Mpv, Self::Vlc, Self::Custom];

    /// Stable canonical string key for Bencode persistence.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Mpv => "mpv",
            Self::Vlc => "vlc",
            Self::Custom => "custom",
        }
    }

    /// Human-readable label shown in Preferences.
    pub const fn display_name(self) -> &'static str {
        match self {
            Self::Auto => "Auto (mpv / VLC)",
            Self::Mpv => "mpv",
            Self::Vlc => "VLC",
            Self::Custom => "Custom command",
        }
    }

    /// Parses a persisted string key, defaulting to [`Self::Auto`] on unknown values.
    pub fn from_str_lossy(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "mpv" => Self::Mpv,
            "vlc" => Self::Vlc,
            "custom" => Self::Custom,
            _ => Self::Auto,
        }
    }
}

/// Configurable columns for the main torrent table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TorrentColumn {
    Queue,
    Name,
    Size,
    Status,
    Seeds,
    Peers,
    DownSpeed,
    UpSpeed,
    Eta,
    Ratio,
    Downloaded,
    Uploaded,
    Remaining,
    Label,
    Added,
    CompletedOn,
    SavePath,
}

impl TorrentColumn {
    /// Canonical list of all torrent table columns in display order.
    pub const ALL: &'static [Self] = &[
        Self::Queue,
        Self::Name,
        Self::Size,
        Self::Status,
        Self::Seeds,
        Self::Peers,
        Self::DownSpeed,
        Self::UpSpeed,
        Self::Eta,
        Self::Ratio,
        Self::Downloaded,
        Self::Uploaded,
        Self::Remaining,
        Self::Label,
        Self::Added,
        Self::CompletedOn,
        Self::SavePath,
    ];

    /// Columns visible by default in a fresh configuration.
    pub const DEFAULTS: &'static [Self] = &[
        Self::Queue,
        Self::Name,
        Self::Size,
        Self::Status,
        Self::Seeds,
        Self::Peers,
        Self::DownSpeed,
        Self::UpSpeed,
        Self::Eta,
        Self::Ratio,
    ];

    /// Stable canonical string key for Bencode persistence.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queue => "queue",
            Self::Name => "name",
            Self::Size => "size",
            Self::Status => "status",
            Self::Seeds => "seeds",
            Self::Peers => "peers",
            Self::DownSpeed => "down_speed",
            Self::UpSpeed => "up_speed",
            Self::Eta => "eta",
            Self::Ratio => "ratio",
            Self::Downloaded => "downloaded",
            Self::Uploaded => "uploaded",
            Self::Remaining => "remaining",
            Self::Label => "label",
            Self::Added => "added",
            Self::CompletedOn => "completed_on",
            Self::SavePath => "save_path",
        }
    }

    /// Parses a persisted column key string.
    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "queue" => Some(Self::Queue),
            "name" => Some(Self::Name),
            "size" => Some(Self::Size),
            "status" => Some(Self::Status),
            "seeds" => Some(Self::Seeds),
            "peers" => Some(Self::Peers),
            "down_speed" => Some(Self::DownSpeed),
            "up_speed" => Some(Self::UpSpeed),
            "eta" => Some(Self::Eta),
            "ratio" => Some(Self::Ratio),
            "downloaded" => Some(Self::Downloaded),
            "uploaded" => Some(Self::Uploaded),
            "remaining" => Some(Self::Remaining),
            "label" => Some(Self::Label),
            "added" => Some(Self::Added),
            "completed_on" => Some(Self::CompletedOn),
            "save_path" => Some(Self::SavePath),
            _ => None,
        }
    }

    /// Human-readable column header and context-menu label.
    pub const fn header_label(self) -> &'static str {
        match self {
            Self::Queue => "#",
            Self::Name => "Name",
            Self::Size => "Size",
            Self::Status => "Status",
            Self::Seeds => "Seeds",
            Self::Peers => "Peers",
            Self::DownSpeed => "Down Speed",
            Self::UpSpeed => "Up Speed",
            Self::Eta => "ETA",
            Self::Ratio => "Ratio",
            Self::Downloaded => "Downloaded",
            Self::Uploaded => "Uploaded",
            Self::Remaining => "Remaining",
            Self::Label => "Label",
            Self::Added => "Added",
            Self::CompletedOn => "Completed On",
            Self::SavePath => "Save Path",
        }
    }

    /// Returns `true` for columns that cannot be hidden (`Name`).
    pub const fn is_required(self) -> bool {
        matches!(self, Self::Name)
    }

    /// Returns `true` if this column is enabled by default.
    pub const fn default_visible(self) -> bool {
        matches!(
            self,
            Self::Queue
                | Self::Name
                | Self::Size
                | Self::Status
                | Self::Seeds
                | Self::Peers
                | Self::DownSpeed
                | Self::UpSpeed
                | Self::Eta
                | Self::Ratio
        )
    }

    fn canonical_index(self) -> usize {
        Self::ALL
            .iter()
            .position(|&c| c == self)
            .unwrap_or(Self::ALL.len())
    }
}

/// Normalizes a column list by deduplicating entries and ensuring `TorrentColumn::Name` is always present.
pub fn normalize_visible_columns(cols: &[TorrentColumn]) -> Vec<TorrentColumn> {
    if cols.is_empty() {
        return TorrentColumn::DEFAULTS.to_vec();
    }
    let mut out = Vec::with_capacity(cols.len() + 1);
    for &col in cols {
        if !out.contains(&col) {
            out.push(col);
        }
    }
    if !out.contains(&TorrentColumn::Name) {
        let insert_idx = out
            .iter()
            .position(|c| c.canonical_index() > TorrentColumn::Name.canonical_index())
            .unwrap_or(out.len());
        out.insert(insert_idx, TorrentColumn::Name);
    }
    out
}

/// Proxy protocol type for `Preferences -> Connection`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProxyType {
    #[default]
    None,
    Socks4,
    Socks5,
    Http,
}

impl ProxyType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "None",
            Self::Socks4 => "Socks4",
            Self::Socks5 => "Socks5",
            Self::Http => "HTTP",
        }
    }

    pub fn from_str_lossy(s: &str) -> Self {
        match s {
            "Socks4" => Self::Socks4,
            "Socks5" => Self::Socks5,
            "HTTP" => Self::Http,
            _ => Self::None,
        }
    }
}

/// Protocol encryption mode for `Preferences -> BitTorrent`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EncryptionMode {
    #[default]
    Enabled,
    Disabled,
    Forced,
}

impl EncryptionMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "Disabled",
            Self::Enabled => "Enabled",
            Self::Forced => "Forced",
        }
    }

    pub fn from_str_lossy(s: &str) -> Self {
        match s {
            "Disabled" => Self::Disabled,
            "Forced" => Self::Forced,
            _ => Self::Enabled,
        }
    }
}

/// Peer transport protocol preference (BEP 29 uTP vs. TCP).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TransportMode {
    PreferUtp,
    #[default]
    PreferTcp,
    TcpOnly,
    UtpOnly,
}

impl TransportMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PreferUtp => "PreferUtp",
            Self::PreferTcp => "PreferTcp",
            Self::TcpOnly => "TcpOnly",
            Self::UtpOnly => "UtpOnly",
        }
    }

    pub const fn display_label(self) -> &'static str {
        match self {
            Self::PreferUtp => "Prefer uTP (UDP > TCP)",
            Self::PreferTcp => "Prefer TCP (TCP > uTP)",
            Self::TcpOnly => "TCP Only",
            Self::UtpOnly => "uTP Only",
        }
    }

    pub fn from_str_lossy(s: &str) -> Self {
        match s {
            "PreferUtp" => Self::PreferUtp,
            "PreferTcp" => Self::PreferTcp,
            "TcpOnly" => Self::TcpOnly,
            "UtpOnly" => Self::UtpOnly,
            _ => Self::PreferTcp,
        }
    }
}

/// Global client preferences (Connection, Bandwidth, BitTorrent, and custom Labels).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineSettings {
    // Connection
    pub listen_port: u16,
    pub enable_upnp: bool,
    pub enable_nat_pmp: bool,
    pub randomize_port: bool,
    pub proxy_type: ProxyType,
    pub proxy_host: String,
    pub proxy_port: u16,
    pub proxy_auth: bool,
    pub proxy_username: String,
    pub proxy_password: String,

    // Bandwidth (0 = unlimited) & Transfer History
    pub max_upload_kbps: u64,
    pub alt_upload_when_not_downloading: bool,
    pub alt_upload_kbps: u64,
    pub max_download_kbps: u64,
    pub max_global_connections: usize,
    pub max_peers_per_torrent: usize,
    pub upload_slots_per_torrent: usize,
    /// Rolling window in days (`1..=365`), or `0` ([`crate::TRANSFER_HISTORY_ALL_TIME`]) for all-time totals.
    pub transfer_history_days: u32,

    // Queueing (0 = unlimited)
    pub max_active_downloads: usize,
    pub max_active_seeds: usize,
    pub max_active_torrents: usize,

    // BitTorrent
    pub enable_dht: bool,
    pub enable_dht_new_torrents: bool,
    pub enable_lpd: bool,
    pub enable_utp: bool,
    pub transport_mode: TransportMode,
    pub enable_udp_trackers: bool,
    pub enable_scrape: bool,
    pub enable_pex: bool,
    pub limit_local_peer_bandwidth: bool,
    pub encryption_mode: EncryptionMode,
    pub allow_incoming_legacy: bool,

    // UI & Labels
    pub dark_mode: bool,
    /// Optional custom UI font family name (`None` = `"System Default"`).
    pub ui_font_family: Option<String>,
    /// UI base font size in logical pixels (default `13`, clamped `10..=18`).
    pub ui_font_size: u8,
    /// Ordered list of visible torrent table columns (`TorrentColumn::Name` is always kept visible).
    pub visible_torrent_columns: Vec<TorrentColumn>,
    pub close_to_tray: bool,
    pub desktop_notifications: bool,
    /// Preferred external media player for torrent streaming.
    pub stream_player: StreamPlayerPreference,
    /// Custom player command used when `stream_player == StreamPlayerPreference::Custom`.
    pub stream_player_custom_cmd: String,
    pub labels: Vec<String>,
}

impl Default for EngineSettings {
    fn default() -> Self {
        Self {
            listen_port: 6881,
            enable_upnp: true,
            enable_nat_pmp: true,
            randomize_port: false,
            proxy_type: ProxyType::None,
            proxy_host: String::new(),
            proxy_port: 8080,
            proxy_auth: false,
            proxy_username: String::new(),
            proxy_password: String::new(),

            max_upload_kbps: 0,
            alt_upload_when_not_downloading: false,
            alt_upload_kbps: 0,
            max_download_kbps: 0,
            max_global_connections: 200,
            max_peers_per_torrent: 50,
            upload_slots_per_torrent: 4,
            transfer_history_days: DEFAULT_TRANSFER_HISTORY_DAYS,

            max_active_downloads: 3,
            max_active_seeds: 5,
            max_active_torrents: 8,

            enable_dht: true,
            enable_dht_new_torrents: true,
            enable_lpd: true,
            enable_utp: true,
            transport_mode: TransportMode::PreferTcp,
            enable_udp_trackers: true,
            enable_scrape: true,
            enable_pex: true,
            limit_local_peer_bandwidth: false,
            encryption_mode: EncryptionMode::Enabled,
            allow_incoming_legacy: true,

            dark_mode: false,
            ui_font_family: None,
            ui_font_size: DEFAULT_UI_FONT_SIZE,
            visible_torrent_columns: TorrentColumn::DEFAULTS.to_vec(),
            close_to_tray: true,
            desktop_notifications: true,
            stream_player: StreamPlayerPreference::Auto,
            stream_player_custom_cmd: String::new(),
            labels: vec!["Books".to_owned(), "Linux".to_owned(), "Media".to_owned()],
        }
    }
}

impl EngineSettings {
    /// Returns the effective global upload cap in kB/s (`0` = unlimited), switching to
    /// `alt_upload_kbps` when `alt_upload_when_not_downloading` is enabled and no torrent
    /// is actively downloading.
    pub const fn effective_upload_kbps(&self, has_active_downloads: bool) -> u64 {
        if self.alt_upload_when_not_downloading && !has_active_downloads {
            self.alt_upload_kbps
        } else {
            self.max_upload_kbps
        }
    }

    /// Returns the normalized ordered list of visible torrent table columns,
    /// always guaranteeing `TorrentColumn::Name` is present.
    pub fn visible_columns(&self) -> Vec<TorrentColumn> {
        normalize_visible_columns(&self.visible_torrent_columns)
    }

    /// Returns `true` if `col` is currently visible in the torrent table.
    pub fn is_column_visible(&self, col: TorrentColumn) -> bool {
        self.visible_columns().contains(&col)
    }

    /// Shows or hides a torrent table column (`TorrentColumn::Name` cannot be hidden).
    pub fn set_column_visible(&mut self, col: TorrentColumn, visible: bool) {
        let mut cols = self.visible_columns();
        if visible {
            if !cols.contains(&col) {
                let target_idx = col.canonical_index();
                let insert_pos = cols
                    .iter()
                    .position(|c| c.canonical_index() > target_idx)
                    .unwrap_or(cols.len());
                cols.insert(insert_pos, col);
            }
        } else if !col.is_required() {
            cols.retain(|&c| c != col);
        }
        self.visible_torrent_columns = normalize_visible_columns(&cols);
    }

    /// Toggles visibility of a torrent table column (`TorrentColumn::Name` remains visible).
    pub fn toggle_column_visible(&mut self, col: TorrentColumn) {
        let currently_visible = self.is_column_visible(col);
        self.set_column_visible(col, !currently_visible);
    }

    /// Restores torrent table column visibility and order to defaults.
    pub fn reset_visible_columns(&mut self) {
        self.visible_torrent_columns = TorrentColumn::DEFAULTS.to_vec();
    }

    /// Encodes settings into canonical Bencode bytes for disk persistence.
    pub fn encode(&self) -> Vec<u8> {
        let mut d = BTreeMap::new();
        insert_i64(&mut d, "listen_port", i64::from(self.listen_port));
        insert_bool(&mut d, "enable_upnp", self.enable_upnp);
        insert_bool(&mut d, "enable_nat_pmp", self.enable_nat_pmp);
        insert_bool(&mut d, "randomize_port", self.randomize_port);
        insert_str(&mut d, "proxy_type", self.proxy_type.as_str());
        insert_str(&mut d, "proxy_host", &self.proxy_host);
        insert_i64(&mut d, "proxy_port", i64::from(self.proxy_port));
        insert_bool(&mut d, "proxy_auth", self.proxy_auth);
        insert_str(&mut d, "proxy_username", &self.proxy_username);
        insert_str(&mut d, "proxy_password", &self.proxy_password);

        insert_i64(&mut d, "max_upload_kbps", self.max_upload_kbps as i64);
        insert_bool(
            &mut d,
            "alt_upload_when_not_downloading",
            self.alt_upload_when_not_downloading,
        );
        insert_i64(&mut d, "alt_upload_kbps", self.alt_upload_kbps as i64);
        insert_i64(&mut d, "max_download_kbps", self.max_download_kbps as i64);
        insert_i64(
            &mut d,
            "max_global_connections",
            self.max_global_connections as i64,
        );
        insert_i64(
            &mut d,
            "max_peers_per_torrent",
            self.max_peers_per_torrent as i64,
        );
        insert_i64(
            &mut d,
            "upload_slots_per_torrent",
            self.upload_slots_per_torrent as i64,
        );
        insert_i64(
            &mut d,
            "transfer_history_days",
            i64::from(clamp_transfer_history_days(self.transfer_history_days)),
        );
        insert_i64(
            &mut d,
            "max_active_downloads",
            self.max_active_downloads as i64,
        );
        insert_i64(&mut d, "max_active_seeds", self.max_active_seeds as i64);
        insert_i64(
            &mut d,
            "max_active_torrents",
            self.max_active_torrents as i64,
        );

        insert_bool(&mut d, "enable_dht", self.enable_dht);
        insert_bool(
            &mut d,
            "enable_dht_new_torrents",
            self.enable_dht_new_torrents,
        );
        insert_bool(&mut d, "enable_lpd", self.enable_lpd);
        insert_bool(&mut d, "enable_utp", self.enable_utp);
        insert_str(&mut d, "transport_mode", self.transport_mode.as_str());
        insert_bool(&mut d, "enable_udp_trackers", self.enable_udp_trackers);
        insert_bool(&mut d, "enable_scrape", self.enable_scrape);
        insert_bool(&mut d, "enable_pex", self.enable_pex);
        insert_bool(
            &mut d,
            "limit_local_peer_bandwidth",
            self.limit_local_peer_bandwidth,
        );
        insert_str(&mut d, "encryption_mode", self.encryption_mode.as_str());
        insert_bool(&mut d, "allow_incoming_legacy", self.allow_incoming_legacy);
        insert_bool(&mut d, "dark_mode", self.dark_mode);
        if let Some(ref family) = self.ui_font_family {
            let trimmed = family.trim();
            if !trimmed.is_empty() {
                insert_str(&mut d, "ui_font_family", trimmed);
            }
        }
        insert_i64(
            &mut d,
            "ui_font_size",
            i64::from(clamp_ui_font_size(self.ui_font_size)),
        );
        insert_bool(&mut d, "close_to_tray", self.close_to_tray);
        insert_bool(&mut d, "desktop_notifications", self.desktop_notifications);
        insert_str(&mut d, "stream_player", self.stream_player.as_str());
        let custom_cmd = self.stream_player_custom_cmd.trim();
        if !custom_cmd.is_empty() {
            insert_str(&mut d, "stream_player_custom_cmd", custom_cmd);
        }

        let cols: Vec<BencodeValue> = self
            .visible_columns()
            .into_iter()
            .map(|c| BencodeValue::Bytes(c.as_str().as_bytes().to_vec()))
            .collect();
        d.insert(
            b"visible_torrent_columns".to_vec(),
            BencodeValue::List(cols),
        );

        let lbls: Vec<BencodeValue> = self
            .labels
            .iter()
            .map(|l| BencodeValue::Bytes(l.as_bytes().to_vec()))
            .collect();
        d.insert(b"labels".to_vec(), BencodeValue::List(lbls));

        BencodeValue::Dict(d).encode()
    }

    /// Decodes settings from Bencode bytes, falling back to defaults for any missing fields.
    pub fn decode(bytes: &[u8]) -> Self {
        let mut s = Self::default();
        let Ok(val) = bencode::decode(bytes) else {
            return s;
        };
        let Some(d) = val.as_dict() else {
            return s;
        };

        if let Some(v) = get_i64(d, "listen_port") {
            if let Ok(p) = u16::try_from(v) {
                s.listen_port = p;
            }
        }
        if let Some(v) = get_bool(d, "enable_upnp") {
            s.enable_upnp = v;
        }
        if let Some(v) = get_bool(d, "enable_nat_pmp") {
            s.enable_nat_pmp = v;
        }
        if let Some(v) = get_bool(d, "randomize_port") {
            s.randomize_port = v;
        }
        if let Some(v) = get_str(d, "proxy_type") {
            s.proxy_type = ProxyType::from_str_lossy(v);
        }
        if let Some(v) = get_str(d, "proxy_host") {
            s.proxy_host = v.to_owned();
        }
        if let Some(v) = get_i64(d, "proxy_port") {
            if let Ok(p) = u16::try_from(v) {
                s.proxy_port = p;
            }
        }
        if let Some(v) = get_bool(d, "proxy_auth") {
            s.proxy_auth = v;
        }
        if let Some(v) = get_str(d, "proxy_username") {
            s.proxy_username = v.to_owned();
        }
        if let Some(v) = get_str(d, "proxy_password") {
            s.proxy_password = v.to_owned();
        }

        if let Some(v) = get_i64(d, "max_upload_kbps") {
            s.max_upload_kbps = v.max(0) as u64;
        }
        if let Some(v) = get_bool(d, "alt_upload_when_not_downloading") {
            s.alt_upload_when_not_downloading = v;
        }
        if let Some(v) = get_i64(d, "alt_upload_kbps") {
            s.alt_upload_kbps = v.max(0) as u64;
        }
        if let Some(v) = get_i64(d, "max_download_kbps") {
            s.max_download_kbps = v.max(0) as u64;
        }
        if let Some(v) = get_i64(d, "max_global_connections") {
            s.max_global_connections = v.max(1) as usize;
        }
        if let Some(v) = get_i64(d, "max_peers_per_torrent") {
            s.max_peers_per_torrent = v.max(1) as usize;
        }
        if let Some(v) = get_i64(d, "upload_slots_per_torrent") {
            s.upload_slots_per_torrent = v.max(0) as usize;
        }
        if let Some(v) = get_i64(d, "transfer_history_days") {
            s.transfer_history_days = v.clamp(0, i64::from(MAX_TRANSFER_HISTORY_DAYS)) as u32;
        }
        if let Some(v) = get_i64(d, "max_active_downloads") {
            s.max_active_downloads = v.max(0) as usize;
        }
        if let Some(v) = get_i64(d, "max_active_seeds") {
            s.max_active_seeds = v.max(0) as usize;
        }
        if let Some(v) = get_i64(d, "max_active_torrents") {
            s.max_active_torrents = v.max(0) as usize;
        }

        if let Some(v) = get_bool(d, "enable_dht") {
            s.enable_dht = v;
        }
        if let Some(v) = get_bool(d, "enable_dht_new_torrents") {
            s.enable_dht_new_torrents = v;
        }
        if let Some(v) = get_bool(d, "enable_lpd") {
            s.enable_lpd = v;
        }
        if let Some(v) = get_bool(d, "enable_utp") {
            s.enable_utp = v;
        }
        if let Some(v) = get_str(d, "transport_mode") {
            s.transport_mode = TransportMode::from_str_lossy(v);
        } else if !s.enable_utp {
            s.transport_mode = TransportMode::TcpOnly;
        }
        if let Some(v) = get_bool(d, "enable_udp_trackers") {
            s.enable_udp_trackers = v;
        }
        if let Some(v) = get_bool(d, "enable_scrape") {
            s.enable_scrape = v;
        }
        if let Some(v) = get_bool(d, "enable_pex") {
            s.enable_pex = v;
        }
        if let Some(v) = get_bool(d, "limit_local_peer_bandwidth") {
            s.limit_local_peer_bandwidth = v;
        }
        if let Some(v) = get_str(d, "encryption_mode") {
            s.encryption_mode = EncryptionMode::from_str_lossy(v);
        }
        if let Some(v) = get_bool(d, "allow_incoming_legacy") {
            s.allow_incoming_legacy = v;
        }
        if let Some(v) = get_bool(d, "dark_mode") {
            s.dark_mode = v;
        }
        if let Some(v) = get_str(d, "ui_font_family") {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                s.ui_font_family = Some(trimmed.to_owned());
            }
        }
        if let Some(v) = get_i64(d, "ui_font_size") {
            s.ui_font_size =
                v.clamp(i64::from(MIN_UI_FONT_SIZE), i64::from(MAX_UI_FONT_SIZE)) as u8;
        }
        if let Some(v) = get_bool(d, "close_to_tray") {
            s.close_to_tray = v;
        }
        if let Some(v) = get_bool(d, "desktop_notifications") {
            s.desktop_notifications = v;
        }
        if let Some(v) = get_str(d, "stream_player") {
            s.stream_player = StreamPlayerPreference::from_str_lossy(v);
        }
        if let Some(v) = get_str(d, "stream_player_custom_cmd") {
            s.stream_player_custom_cmd = v.trim().to_owned();
        }

        if let Some(list) = d
            .get(b"visible_torrent_columns".as_slice())
            .and_then(BencodeValue::as_list)
        {
            let parsed: Vec<TorrentColumn> = list
                .iter()
                .filter_map(BencodeValue::as_str)
                .filter_map(TorrentColumn::from_str_opt)
                .collect();
            s.visible_torrent_columns = normalize_visible_columns(&parsed);
        }

        if let Some(list) = d.get(b"labels".as_slice()).and_then(BencodeValue::as_list) {
            s.labels = list
                .iter()
                .filter_map(BencodeValue::as_str)
                .map(str::to_owned)
                .collect();
        }

        s
    }
}

/// Per-torrent properties edited in the BitTorrent Classic `Properties` modal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TorrentProperties {
    /// Tracker tiers (empty line separates tiers in the UI text box).
    pub tracker_tiers: Vec<Vec<String>>,
    /// Per-torrent max upload rate in kB/s (0 = unlimited).
    pub max_upload_kbps: u64,
    /// Per-torrent max download rate in kB/s (0 = unlimited).
    pub max_download_kbps: u64,
    /// Per-torrent upload slots (0 = use global default).
    pub upload_slots: usize,
    // Seeding Goal
    pub override_seeding_goal: bool,
    pub min_ratio_pct: u32,
    pub min_seeding_mins: u32,
    pub min_available_seeds: u32,
    // Other Settings
    pub initial_seeding: bool,
    pub enable_dht: bool,
    pub enable_pex: bool,
    pub enable_lpd: bool,
}

impl Default for TorrentProperties {
    fn default() -> Self {
        Self {
            tracker_tiers: Vec::new(),
            max_upload_kbps: 0,
            max_download_kbps: 0,
            upload_slots: 0,
            override_seeding_goal: false,
            min_ratio_pct: 150,
            min_seeding_mins: 0,
            min_available_seeds: 0,
            initial_seeding: false,
            enable_dht: true,
            enable_pex: true,
            enable_lpd: true,
        }
    }
}

impl TorrentProperties {
    /// Formats `tracker_tiers` into a BitTorrent Classic multi-line string (blank line between tiers).
    pub fn trackers_to_text(&self) -> String {
        self.tracker_tiers
            .iter()
            .map(|tier| tier.join("\n"))
            .collect::<Vec<_>>()
            .join("\n\n")
    }

    /// Parses a multi-line tracker string (blank line separates tiers) into `Vec<Vec<String>>`.
    pub fn parse_trackers_text(text: &str) -> Vec<Vec<String>> {
        let mut tiers = Vec::new();
        let mut current = Vec::new();
        for raw_line in text.lines() {
            let line = raw_line.trim();
            if line.is_empty() {
                if !current.is_empty() {
                    tiers.push(std::mem::take(&mut current));
                }
            } else {
                current.push(line.to_owned());
            }
        }
        if !current.is_empty() {
            tiers.push(current);
        }
        tiers
    }
}

fn insert_i64(d: &mut BTreeMap<Vec<u8>, BencodeValue>, key: &str, val: i64) {
    d.insert(key.as_bytes().to_vec(), BencodeValue::Int(val));
}

fn insert_bool(d: &mut BTreeMap<Vec<u8>, BencodeValue>, key: &str, val: bool) {
    d.insert(key.as_bytes().to_vec(), BencodeValue::Int(i64::from(val)));
}

fn insert_str(d: &mut BTreeMap<Vec<u8>, BencodeValue>, key: &str, val: &str) {
    d.insert(
        key.as_bytes().to_vec(),
        BencodeValue::Bytes(val.as_bytes().to_vec()),
    );
}

fn get_i64(d: &BTreeMap<Vec<u8>, BencodeValue>, key: &str) -> Option<i64> {
    d.get(key.as_bytes()).and_then(BencodeValue::as_int)
}

fn get_bool(d: &BTreeMap<Vec<u8>, BencodeValue>, key: &str) -> Option<bool> {
    get_i64(d, key).map(|n| n != 0)
}

fn get_str<'a>(d: &'a BTreeMap<Vec<u8>, BencodeValue>, key: &str) -> Option<&'a str> {
    d.get(key.as_bytes()).and_then(BencodeValue::as_str)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn engine_settings_bencode_roundtrip() {
        let s = EngineSettings {
            listen_port: 51413,
            max_download_kbps: 2500,
            max_upload_kbps: 500,
            alt_upload_when_not_downloading: true,
            alt_upload_kbps: 1200,
            transfer_history_days: 90,
            enable_dht_new_torrents: false,
            limit_local_peer_bandwidth: true,
            proxy_type: ProxyType::Socks5,
            proxy_host: "127.0.0.1".to_owned(),
            encryption_mode: EncryptionMode::Forced,
            labels: vec!["Work".to_owned(), "ISOs".to_owned()],
            ..EngineSettings::default()
        };

        let encoded = s.encode();
        let decoded = EngineSettings::decode(&encoded);
        assert_eq!(decoded, s);
    }

    #[test]
    fn transfer_history_days_defaults_and_clamps() {
        // Legacy bencode dictionary missing `transfer_history_days` defaults to 31.
        let mut legacy = BTreeMap::new();
        insert_i64(&mut legacy, "listen_port", 6881);
        let decoded = EngineSettings::decode(&BencodeValue::Dict(legacy).encode());
        assert_eq!(decoded.transfer_history_days, 31);

        // `0` (`TRANSFER_HISTORY_ALL_TIME`) round-trips cleanly.
        let all_time = EngineSettings {
            transfer_history_days: 0,
            ..EngineSettings::default()
        };
        assert_eq!(
            EngineSettings::decode(&all_time.encode()).transfer_history_days,
            0
        );

        // Negative values clamp to `0` (All time), values > 365 clamp to `365`.
        let mut negative = BTreeMap::new();
        insert_i64(&mut negative, "transfer_history_days", -5);
        assert_eq!(
            EngineSettings::decode(&BencodeValue::Dict(negative).encode()).transfer_history_days,
            0
        );

        let mut too_large = BTreeMap::new();
        insert_i64(&mut too_large, "transfer_history_days", 1000);
        assert_eq!(
            EngineSettings::decode(&BencodeValue::Dict(too_large).encode()).transfer_history_days,
            365
        );
    }

    #[test]
    fn tracker_text_roundtrip() {
        let text = "udp://t1:1337/announce\nudp://t2:1337/announce\n\nhttp://t3/announce";
        let tiers = TorrentProperties::parse_trackers_text(text);
        assert_eq!(tiers.len(), 2);
        assert_eq!(tiers[0].len(), 2);
        assert_eq!(tiers[1], vec!["http://t3/announce"]);
    }

    #[test]
    fn legacy_settings_without_tray_flags_default_to_true() {
        // Legacy bencode dictionary missing `close_to_tray` and `desktop_notifications`.
        let mut legacy = BTreeMap::new();
        insert_i64(&mut legacy, "listen_port", 6889);
        let decoded = EngineSettings::decode(&BencodeValue::Dict(legacy).encode());
        assert_eq!(decoded.listen_port, 6889);
        assert!(decoded.close_to_tray);
        assert!(decoded.desktop_notifications);

        // Explicit `false` values round-trip cleanly.
        let custom = EngineSettings {
            close_to_tray: false,
            desktop_notifications: false,
            ..EngineSettings::default()
        };
        let rt = EngineSettings::decode(&custom.encode());
        assert!(!rt.close_to_tray);
        assert!(!rt.desktop_notifications);
    }

    #[test]
    fn ui_appearance_settings_roundtrip_clamp_and_legacy_defaults() {
        // Legacy bencode dictionary missing font/theme fields loads cleanly with defaults.
        let mut legacy = BTreeMap::new();
        insert_i64(&mut legacy, "listen_port", 6881);
        let decoded = EngineSettings::decode(&BencodeValue::Dict(legacy).encode());
        assert!(!decoded.dark_mode);
        assert_eq!(decoded.ui_font_family, None);
        assert_eq!(decoded.ui_font_size, DEFAULT_UI_FONT_SIZE);
        assert_eq!(decoded.stream_player, StreamPlayerPreference::Auto);
        assert!(decoded.stream_player_custom_cmd.is_empty());

        // Custom font family, dark mode, and size round-trip cleanly.
        let custom = EngineSettings {
            dark_mode: true,
            ui_font_family: Some("Noto Sans".to_owned()),
            ui_font_size: 15,
            stream_player: StreamPlayerPreference::Custom,
            stream_player_custom_cmd: "mpv --fs {url}".to_owned(),
            ..EngineSettings::default()
        };
        let rt = EngineSettings::decode(&custom.encode());
        assert!(rt.dark_mode);
        assert_eq!(rt.ui_font_family.as_deref(), Some("Noto Sans"));
        assert_eq!(rt.ui_font_size, 15);
        assert_eq!(rt.stream_player, StreamPlayerPreference::Custom);
        assert_eq!(rt.stream_player_custom_cmd, "mpv --fs {url}");

        // Out-of-range font sizes clamp into 10..=18.
        assert_eq!(clamp_ui_font_size(0), MIN_UI_FONT_SIZE);
        assert_eq!(clamp_ui_font_size(9), MIN_UI_FONT_SIZE);
        assert_eq!(clamp_ui_font_size(12), 12);
        assert_eq!(clamp_ui_font_size(24), MAX_UI_FONT_SIZE);

        let mut too_small = BTreeMap::new();
        insert_i64(&mut too_small, "ui_font_size", 4);
        assert_eq!(
            EngineSettings::decode(&BencodeValue::Dict(too_small).encode()).ui_font_size,
            MIN_UI_FONT_SIZE
        );

        let mut too_large = BTreeMap::new();
        insert_i64(&mut too_large, "ui_font_size", 40);
        assert_eq!(
            EngineSettings::decode(&BencodeValue::Dict(too_large).encode()).ui_font_size,
            MAX_UI_FONT_SIZE
        );
    }

    #[test]
    fn visible_torrent_columns_defaults_toggle_reset_and_legacy_backcompat() {
        // Legacy bencode missing `visible_torrent_columns` loads with the 10 defaults.
        let mut legacy = BTreeMap::new();
        insert_i64(&mut legacy, "listen_port", 6881);
        let decoded = EngineSettings::decode(&BencodeValue::Dict(legacy).encode());
        assert_eq!(decoded.visible_columns(), TorrentColumn::DEFAULTS);
        assert!(decoded.is_column_visible(TorrentColumn::Name));
        assert!(decoded.is_column_visible(TorrentColumn::Ratio));
        assert!(!decoded.is_column_visible(TorrentColumn::Added));
        assert!(!decoded.is_column_visible(TorrentColumn::CompletedOn));
        assert!(!decoded.is_column_visible(TorrentColumn::SavePath));

        // Toggling optional columns on/off works while Name cannot be hidden.
        let mut s = EngineSettings::default();
        s.toggle_column_visible(TorrentColumn::Name);
        assert!(s.is_column_visible(TorrentColumn::Name));
        s.set_column_visible(TorrentColumn::Name, false);
        assert!(s.is_column_visible(TorrentColumn::Name));

        s.toggle_column_visible(TorrentColumn::Added);
        s.toggle_column_visible(TorrentColumn::SavePath);
        s.toggle_column_visible(TorrentColumn::Ratio);
        assert!(s.is_column_visible(TorrentColumn::Added));
        assert!(s.is_column_visible(TorrentColumn::SavePath));
        assert!(!s.is_column_visible(TorrentColumn::Ratio));

        // Round-trip via canonical bencode preserves visibility cleanly.
        let rt = EngineSettings::decode(&s.encode());
        assert_eq!(rt.visible_columns(), s.visible_columns());

        // Decoding a corrupted list missing Name still forces Name visible.
        let mut no_name = BTreeMap::new();
        no_name.insert(
            b"visible_torrent_columns".to_vec(),
            BencodeValue::List(vec![
                BencodeValue::Bytes(b"size".to_vec()),
                BencodeValue::Bytes(b"unknown_col".to_vec()),
                BencodeValue::Bytes(b"size".to_vec()),
            ]),
        );
        let repaired = EngineSettings::decode(&BencodeValue::Dict(no_name).encode());
        assert_eq!(
            repaired.visible_columns(),
            vec![TorrentColumn::Name, TorrentColumn::Size]
        );

        // Reset Columns restores the exact 10 default columns.
        s.reset_visible_columns();
        assert_eq!(s.visible_columns(), TorrentColumn::DEFAULTS);
    }

    #[test]
    fn effective_upload_kbps_switches_on_download_activity() {
        let mut s = EngineSettings {
            max_upload_kbps: 150,
            alt_upload_when_not_downloading: false,
            alt_upload_kbps: 500,
            ..EngineSettings::default()
        };
        assert_eq!(s.effective_upload_kbps(true), 150);
        assert_eq!(s.effective_upload_kbps(false), 150);

        s.alt_upload_when_not_downloading = true;
        assert_eq!(s.effective_upload_kbps(true), 150);
        assert_eq!(s.effective_upload_kbps(false), 500);

        // `0` means unlimited when not downloading.
        s.alt_upload_kbps = 0;
        assert_eq!(s.effective_upload_kbps(true), 150);
        assert_eq!(s.effective_upload_kbps(false), 0);
    }

    #[test]
    fn transport_mode_defaults_to_prefer_tcp_and_preserves_saved_modes() {
        assert_eq!(TransportMode::default(), TransportMode::PreferTcp);
        assert_eq!(
            TransportMode::default().display_label(),
            "Prefer TCP (TCP > uTP)"
        );
        assert_eq!(
            EngineSettings::default().transport_mode,
            TransportMode::PreferTcp
        );
        assert_eq!(
            TransportMode::from_str_lossy("unknown"),
            TransportMode::PreferTcp
        );

        // Fresh/legacy settings without `transport_mode` default to PreferTcp (unless enable_utp=false).
        let mut legacy = BTreeMap::new();
        insert_i64(&mut legacy, "listen_port", 6881);
        let decoded = EngineSettings::decode(&BencodeValue::Dict(legacy).encode());
        assert_eq!(decoded.transport_mode, TransportMode::PreferTcp);

        let mut legacy_no_utp = BTreeMap::new();
        insert_bool(&mut legacy_no_utp, "enable_utp", false);
        let decoded_no_utp = EngineSettings::decode(&BencodeValue::Dict(legacy_no_utp).encode());
        assert_eq!(decoded_no_utp.transport_mode, TransportMode::TcpOnly);

        // Explicit saved transport modes must round-trip unchanged.
        for mode in [
            TransportMode::PreferUtp,
            TransportMode::PreferTcp,
            TransportMode::TcpOnly,
            TransportMode::UtpOnly,
        ] {
            let s = EngineSettings {
                transport_mode: mode,
                enable_utp: mode != TransportMode::TcpOnly,
                ..EngineSettings::default()
            };
            let rt = EngineSettings::decode(&s.encode());
            assert_eq!(rt.transport_mode, mode);
        }
    }
}
