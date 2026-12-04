//! `bt-core`: Pure-data BitTorrent protocol models and deterministic state machines.
//!
//! This crate has zero I/O or networking dependencies so it can be tested deterministically
//! and shared by `bt-net`, `bt-storage`, and `bt-ui`.

pub mod bencode;
pub mod bitfield;
pub mod creator;
pub mod engine;
pub mod extension;
pub mod geoip;
pub mod history;
pub mod magnet;
pub mod metainfo;
pub mod peer;
pub mod peer_client;
pub mod piece;
pub mod settings;
pub mod sha1;
pub mod speed;

pub use bencode::{BencodeError, BencodeValue};
pub use bitfield::Bitfield;
pub use creator::{
    auto_piece_length, create_torrent_bytes, CreateTorrentError, CreateTorrentOptions,
    PIECE_SIZE_CHOICES,
};
pub use engine::{
    AddTorrentOptions, EngineCommand, EngineEvent, EngineSnapshot, FilePriority, FileSnapshot,
    PeerSnapshot, TorrentPriority, TorrentSnapshot, TorrentStatus, TrackerSnapshot,
};
pub use geoip::{resolve_country_code, resolve_peer_location, GeoIpDb, GeoIpError, PeerLocation};
pub use history::{
    clamp_transfer_history_days, utc_day_index, TransferHistory, DEFAULT_TRANSFER_HISTORY_DAYS,
    MAX_TRANSFER_HISTORY_DAYS, SECONDS_PER_DAY, TRANSFER_HISTORY_ALL_TIME,
    TRANSFER_HISTORY_PERIOD_CHOICES,
};
pub use magnet::{MagnetError, MagnetLink};
pub use metainfo::{
    build_magnet_uri, export_torrent_bytes, FileMode, Info, Metainfo, MetainfoError, TorrentFile,
};
pub use peer::{
    normalize_ip, normalize_socket_addr, Handshake, PeerId, PeerMessage, PeerState, PeerWireError,
};
pub use peer_client::{decode_peer_id, sanitize_client_version};
pub use piece::{
    blocks_for_piece, compute_piece_priorities, verify_piece, BlockSpec, PiecePicker, StreamCursor,
    DEFAULT_BLOCK_SIZE,
};
pub use settings::{
    clamp_ui_font_size, normalize_visible_columns, EncryptionMode, EngineSettings, ProxyType,
    StreamPlayerPreference, TorrentColumn, TorrentProperties, TransportMode, DEFAULT_UI_FONT_SIZE,
    MAX_UI_FONT_SIZE, MIN_UI_FONT_SIZE,
};
pub use sha1::{sha1, InfoHash, InfoHashError, Sha1};
pub use speed::SpeedWindow;
