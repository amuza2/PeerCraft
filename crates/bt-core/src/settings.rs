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
    #[default]
    PreferUtp,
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
            "PreferTcp" => Self::PreferTcp,
            "TcpOnly" => Self::TcpOnly,
            "UtpOnly" => Self::UtpOnly,
            _ => Self::PreferUtp,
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
    /// UI base font size in logical pixels (default `12`, clamped `10..=18`).
    pub ui_font_size: u8,
    pub close_to_tray: bool,
    pub desktop_notifications: bool,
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
            transport_mode: TransportMode::PreferUtp,
            enable_udp_trackers: true,
            enable_scrape: true,
            enable_pex: true,
            limit_local_peer_bandwidth: false,
            encryption_mode: EncryptionMode::Enabled,
            allow_incoming_legacy: true,

            dark_mode: false,
            ui_font_family: None,
            ui_font_size: DEFAULT_UI_FONT_SIZE,
            close_to_tray: true,
            desktop_notifications: true,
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

        // Custom font family, dark mode, and size round-trip cleanly.
        let custom = EngineSettings {
            dark_mode: true,
            ui_font_family: Some("Noto Sans".to_owned()),
            ui_font_size: 15,
            ..EngineSettings::default()
        };
        let rt = EngineSettings::decode(&custom.encode());
        assert!(rt.dark_mode);
        assert_eq!(rt.ui_font_family.as_deref(), Some("Noto Sans"));
        assert_eq!(rt.ui_font_size, 15);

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
}
