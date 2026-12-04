//! BitTorrent Classic–style `eframe` / `egui` frontend.
//!
//! Strictly pure UI: depends only on `bt-core`, `eframe`, `egui`, `egui_extras`, and `rfd`.
//! Communicates with the engine and OS file utilities exclusively through [`EngineBridge`].

use std::cmp::Ordering as CmpOrdering;
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use bt_core::{
    clamp_transfer_history_days, clamp_ui_font_size, AddTorrentOptions, CreateTorrentOptions,
    EngineCommand, EngineEvent, EngineSettings, EngineSnapshot, FileMode, InfoHash, MagnetLink,
    Metainfo, PeerSnapshot, ProxyType, StreamPlayerPreference, TorrentColumn, TorrentPriority,
    TorrentSnapshot, TorrentStatus, TrackerSnapshot,
};
use egui::emath::GuiRounding as _;
use egui::{
    Align, Color32, CornerRadius, CursorIcon, Direction, FontId, Frame, Layout, Margin, Pos2, Rect,
    RichText, Sense, Stroke, StrokeKind, Vec2,
};
use egui_extras::{Column, TableBuilder};

use crate::flags;
use crate::format::{
    format_bytes, format_duration, format_eta, format_ratio, format_speed, format_speed_or_empty,
    format_swarm_count, format_timestamp_opt,
};
use crate::icons::{self, Icon};
use crate::launch::LaunchInput;
use crate::modals::{
    find_existing_target_paths, primary_media_file_index, render_create_torrent_modal,
    render_existing_files_modal, render_files_tree_tab, render_preferences_modal,
    render_properties_modal, render_remove_confirm_modal, CreateTorrentAction, CreateTorrentDialog,
    CreateTorrentJob, ExistingFilesAction, FilesSortColumn, FilesTabAction, PrefsTab,
    PropertiesDialog, RemoveConfirmAction, RemoveConfirmDialog,
};
use crate::player::{
    detect_stream_playback_state, MpvCommand, MpvOverlayTracker, MpvPlayerState, PlayerLaunchError,
    StreamBufferingReason, StreamPlaybackInputs, StreamPlaybackState,
};
use crate::theme;
use crate::tray::{send_completion_notification, TrayCommand, TrayController};
use crate::PeercraftUi;

const SPEED_HISTORY_CAPACITY: usize = 90;
const SEARCH_FILTER_ID: &str = "toolbar_search_filter";

/// Channel delivering resolved `(Metainfo, raw_info_bytes)` from a background magnet preview.
pub type MagnetPreviewRx = mpsc::Receiver<Result<(Metainfo, Vec<u8>), String>>;

/// Channel and OS helper abstraction passed from `main.rs` so `app.rs` never imports
/// `bt-engine`, `tokio`, or performs direct disk I/O.
pub trait EngineBridge {
    fn send_command(&mut self, cmd: EngineCommand);
    fn latest_snapshot(&mut self) -> EngineSnapshot;
    fn drain_events(&mut self) -> Vec<EngineEvent>;
    fn inspect_torrent(&self, path: &Path) -> Result<Metainfo, String>;
    fn preview_magnet(&self, uri: &str) -> MagnetPreviewRx;
    fn open_in_folder(&self, path: &Path) -> Result<(), String>;
    fn open_file(&self, path: &Path) -> Result<(), String>;
    fn launch_stream_player(
        &mut self,
        info_hash: InfoHash,
        url: &str,
        filename: &str,
        pref: StreamPlayerPreference,
        custom_cmd: &str,
    ) -> Result<String, PlayerLaunchError>;
    fn player_ipc_state(&mut self) -> Option<MpvPlayerState>;
    fn send_player_command(&mut self, cmd: MpvCommand);
    fn stop_player_session(&mut self);
    fn torrent_magnet_uri(&self, info_hash: InfoHash) -> Option<String>;
    fn export_torrent_bytes(&self, info_hash: InfoHash) -> Option<Vec<u8>>;
    fn write_file(&self, path: &Path, bytes: &[u8]) -> Result<(), String>;
    fn start_create_torrent(
        &self,
        options: CreateTorrentOptions,
        output_path: PathBuf,
        bytes_done: Arc<AtomicU64>,
        bytes_total: Arc<AtomicU64>,
        cancel: Arc<AtomicBool>,
        repaint_ctx: egui::Context,
    ) -> mpsc::Receiver<Result<Vec<u8>, String>>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SidebarCategory {
    All,
    Downloading,
    Seeding,
    Completed,
    Active,
    Inactive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DetailTab {
    Info,
    Trackers,
    Peers,
    Pieces,
    Files,
    Player,
    Speed,
    Logger,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TrackerSortColumn {
    Name,
    Status,
    UpdateIn,
    Seeds,
    Peers,
    Downloaded,
}

impl TrackerSortColumn {
    const fn default_asc(self) -> bool {
        matches!(self, Self::Name | Self::Status)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PeerSortColumn {
    Ip,
    Country,
    Client,
    Proto,
    Progress,
    DownSpeed,
    UpSpeed,
}

impl PeerSortColumn {
    const fn default_asc(self) -> bool {
        matches!(self, Self::Ip | Self::Country | Self::Client | Self::Proto)
    }
}

fn toggle_sort<C: Copy + PartialEq>(col: &mut C, asc: &mut bool, clicked: C, default_asc: bool) {
    if *col == clicked {
        *asc = !*asc;
    } else {
        *col = clicked;
        *asc = default_asc;
    }
}

struct LogEntry {
    pub torrent_id: Option<InfoHash>,
    pub message: String,
}

#[derive(Debug, Clone, Copy)]
struct SpeedSample {
    down_bps: u64,
    up_bps: u64,
    down_incl_overhead_bps: u64,
    up_incl_overhead_bps: u64,
}

#[derive(Debug, Clone)]
struct DialogFileEntry {
    name: String,
    path: String,
    size: u64,
    selected: bool,
}

#[derive(Debug, Clone)]
enum AddSource {
    TorrentFile { path: PathBuf },
    Magnet { uri: String },
}

const ADD_FILE_CHECK_COL_W: f32 = 28.0;
const ADD_FILE_NAME_MIN: f32 = 90.0;
const ADD_FILE_NAME_MAX: f32 = 640.0;
const ADD_FILE_PATH_MIN: f32 = 90.0;
const ADD_FILE_PATH_MAX: f32 = 720.0;
const ADD_FILE_SIZE_MIN: f32 = 64.0;
const ADD_FILE_SIZE_MAX: f32 = 200.0;

#[derive(Debug, Clone, Copy, PartialEq)]
struct AddTorrentFileColumns {
    initialized: bool,
    name: f32,
    path: f32,
    size: f32,
}

impl Default for AddTorrentFileColumns {
    fn default() -> Self {
        Self {
            initialized: false,
            name: 180.0,
            path: 200.0,
            size: 84.0,
        }
    }
}

impl AddTorrentFileColumns {
    fn ensure_initialized(&mut self, avail_w: f32, scale: f32) {
        if self.initialized {
            return;
        }
        let size = (84.0 * scale)
            .round()
            .clamp(ADD_FILE_SIZE_MIN, ADD_FILE_SIZE_MAX);
        let flex = (avail_w - ADD_FILE_CHECK_COL_W - size - 16.0).max(200.0);
        let name = (flex * 0.44)
            .round()
            .clamp(ADD_FILE_NAME_MIN, ADD_FILE_NAME_MAX);
        let path = (flex - name)
            .round()
            .clamp(ADD_FILE_PATH_MIN, ADD_FILE_PATH_MAX);
        self.name = name;
        self.path = path;
        self.size = size;
        self.initialized = true;
    }

    fn total_width(&self) -> f32 {
        ADD_FILE_CHECK_COL_W + self.name + self.path + self.size
    }

    fn resize_name(&mut self, delta: f32) {
        self.name = (self.name + delta).clamp(ADD_FILE_NAME_MIN, ADD_FILE_NAME_MAX);
    }

    fn resize_path(&mut self, delta: f32) {
        self.path = (self.path + delta).clamp(ADD_FILE_PATH_MIN, ADD_FILE_PATH_MAX);
    }

    fn resize_size(&mut self, delta: f32) {
        self.size = (self.size + delta).clamp(ADD_FILE_SIZE_MIN, ADD_FILE_SIZE_MAX);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FileSelectionState {
    None,
    Partial,
    All,
}

fn files_selection_state(files: &[DialogFileEntry]) -> FileSelectionState {
    let selected = files.iter().filter(|f| f.selected).count();
    if selected == 0 {
        FileSelectionState::None
    } else if selected == files.len() {
        FileSelectionState::All
    } else {
        FileSelectionState::Partial
    }
}

fn next_select_all_state(state: FileSelectionState) -> bool {
    !matches!(state, FileSelectionState::All)
}

struct AddTorrentDialog {
    source: AddSource,
    info_hash: Option<InfoHash>,
    save_as: String,
    start_torrent: bool,
    skip_hash_check: bool,
    add_to_top: bool,
    label: String,
    name: String,
    comment: String,
    total_size: Option<u64>,
    creation_date: Option<i64>,
    files: Vec<DialogFileEntry>,
    file_cols: AddTorrentFileColumns,
    parse_error: Option<String>,
    resolved_meta: Option<(Metainfo, Vec<u8>)>,
    metadata_rx: Option<MagnetPreviewRx>,
    metadata_status: Option<String>,
}

#[derive(Debug, Clone)]
enum LabelModalMode {
    Create,
    Rename { old_name: String },
}

#[derive(Debug, Clone)]
struct LabelModal {
    mode: LabelModalMode,
    input: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StreamLaunchMode {
    OpenPlayer,
    CopyUrl,
}

struct PendingStreamRequest {
    info_hash: InfoHash,
    file_index: usize,
    mode: StreamLaunchMode,
    rx: mpsc::Receiver<Result<String, String>>,
    started_at: Instant,
}

#[derive(Debug, Clone)]
struct StreamPlayerNotice {
    filename: String,
    url: String,
    message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PendingStreamResolution {
    Ready {
        info_hash: InfoHash,
        file_index: usize,
        mode: StreamLaunchMode,
    },
    NoMediaFound {
        info_hash: InfoHash,
        name: String,
    },
    TorrentRemoved {
        info_hash: InfoHash,
    },
}

enum PlayerTabAction {
    StartPrimary(Box<TorrentSnapshot>),
    LaunchPlayer {
        info_hash: InfoHash,
        url: String,
        filename: String,
    },
    FocusPlayer,
    CopyStreamUrl(String),
    StopStream(InfoHash),
    Mpv(MpvCommand),
}

/// Top-level `eframe::App` implementing the BitTorrent Classic desktop UI.
pub struct PeercraftApp {
    ui: PeercraftUi,
    bridge: Box<dyn EngineBridge>,
    settings: EngineSettings,
    prefs_tab: PrefsTab,

    // View visibility toggles (Options menu)
    show_toolbar: bool,
    show_sidebar: bool,
    show_details: bool,
    show_status_bar: bool,
    dark_mode: bool,
    applied_font_family: Option<String>,

    // Navigation & selection
    category: SidebarCategory,
    selected_label: Option<String>,
    selection: TorrentSelection,
    scroll_selected_into_view: bool,
    selected_peer_addr: Option<String>,
    selected_tracker_url: Option<String>,
    queue_order: Vec<InfoHash>,
    pending_top_hashes: Vec<InfoHash>,
    detail_tab: DetailTab,

    // Sorting, columns & search filter
    sort_col: TorrentColumn,
    sort_asc: bool,
    last_table_viewport_width: f32,
    table_reset_nonce: u64,
    trackers_sort_col: TrackerSortColumn,
    trackers_sort_asc: bool,
    peers_sort_col: PeerSortColumn,
    peers_sort_asc: bool,
    files_sort_col: FilesSortColumn,
    files_sort_asc: bool,
    search_query: String,
    focus_search_requested: bool,

    // Modals
    add_dialog: Option<AddTorrentDialog>,
    existing_files_warning: Option<Vec<PathBuf>>,
    create_torrent_dialog: Option<CreateTorrentDialog>,
    properties_dialog: Option<PropertiesDialog>,
    label_modal: Option<LabelModal>,
    confirm_remove: Option<RemoveConfirmDialog>,
    show_magnet_prompt: bool,
    focus_magnet_input: bool,
    show_preferences_modal: bool,
    show_about_modal: bool,
    about_icon_texture: Option<egui::TextureHandle>,
    download_dir_input: String,

    // Live telemetry & logger
    speed_history: VecDeque<SpeedSample>,
    last_sample_at: Instant,
    logs: VecDeque<LogEntry>,
    filter_logs_selected: bool,

    // External CLI %U & single-instance IPC inputs
    pending_launch_inputs: VecDeque<LaunchInput>,
    ipc_rx: Option<mpsc::Receiver<LaunchInput>>,

    // In-flight local HTTP stream setup requests, pending magnet auto-streams & mpv IPC state
    pending_stream_requests: Vec<PendingStreamRequest>,
    pending_stream_torrents: HashMap<InfoHash, StreamLaunchMode>,
    stream_player_notice: Option<StreamPlayerNotice>,
    player_state: Option<MpvPlayerState>,
    player_seek_drag: Option<(InfoHash, f64)>,
    mpv_overlay: MpvOverlayTracker,

    // System tray & desktop notifications
    tray: Option<TrayController>,
    tray_rx: Option<mpsc::Receiver<TrayCommand>>,
    tray_repaint_ctx: Arc<Mutex<Option<egui::Context>>>,
    notify_err_tx: mpsc::Sender<String>,
    notify_err_rx: mpsc::Receiver<String>,
    window_hidden: bool,
    hidden_since: Option<Instant>,
    quitting: bool,
    external_shutdown: Arc<AtomicBool>,
}

impl PeercraftApp {
    pub fn new(
        cc: &eframe::CreationContext<'_>,
        default_download_dir: PathBuf,
        mut settings: EngineSettings,
        bridge: Box<dyn EngineBridge>,
    ) -> Self {
        settings.ui_font_size = clamp_ui_font_size(settings.ui_font_size);
        let initial_dark = settings.dark_mode;
        // Start scanning OS font directories in the background immediately so opening Preferences
        // never stalls the UI thread or flashes an unrendered black viewport frame.
        theme::prefetch_system_fonts(Some(cc.egui_ctx.clone()));
        let (initial_font_path, initial_applied_family) = match settings.ui_font_family.as_deref() {
            None => (None, None),
            Some(fam) => {
                if theme::try_discovered_system_fonts().is_some() {
                    (
                        theme::try_resolve_font_path_by_family(fam),
                        Some(fam.to_owned()),
                    )
                } else {
                    // Apply System Default immediately; `update()` swaps in the persisted font as
                    // soon as the background scan completes.
                    (None, None)
                }
            }
        };
        theme::apply_fonts(&cc.egui_ctx, initial_font_path);
        theme::apply_style(&cc.egui_ctx, initial_dark, settings.ui_font_size);

        let dir_str = default_download_dir.to_string_lossy().into_owned();
        let mut logs = VecDeque::with_capacity(200);
        logs.push_back(LogEntry {
            torrent_id: None,
            message: "PeerCraft started (engine ready).".to_owned(),
        });

        let (notify_err_tx, notify_err_rx) = mpsc::channel();
        let tray_repaint_ctx = Arc::new(Mutex::new(Some(cc.egui_ctx.clone())));
        Self {
            ui: PeercraftUi::new(default_download_dir),
            bridge,
            settings,
            prefs_tab: PrefsTab::General,
            show_toolbar: true,
            show_sidebar: true,
            show_details: true,
            show_status_bar: true,
            dark_mode: initial_dark,
            applied_font_family: initial_applied_family,
            category: SidebarCategory::All,
            selected_label: None,
            selection: TorrentSelection::default(),
            scroll_selected_into_view: false,
            selected_peer_addr: None,
            selected_tracker_url: None,
            queue_order: Vec::new(),
            pending_top_hashes: Vec::new(),
            detail_tab: DetailTab::Info,
            sort_col: TorrentColumn::Queue,
            sort_asc: true,
            last_table_viewport_width: 0.0,
            table_reset_nonce: 0,
            trackers_sort_col: TrackerSortColumn::Name,
            trackers_sort_asc: true,
            peers_sort_col: PeerSortColumn::Ip,
            peers_sort_asc: true,
            files_sort_col: FilesSortColumn::Name,
            files_sort_asc: true,
            search_query: String::new(),
            focus_search_requested: false,
            add_dialog: None,
            existing_files_warning: None,
            create_torrent_dialog: None,
            properties_dialog: None,
            label_modal: None,
            confirm_remove: None,
            show_magnet_prompt: false,
            focus_magnet_input: false,
            show_preferences_modal: false,
            show_about_modal: false,
            about_icon_texture: None,
            download_dir_input: dir_str,
            speed_history: VecDeque::with_capacity(SPEED_HISTORY_CAPACITY),
            last_sample_at: Instant::now(),
            logs,
            filter_logs_selected: false,
            pending_launch_inputs: VecDeque::new(),
            ipc_rx: None,
            pending_stream_requests: Vec::new(),
            pending_stream_torrents: HashMap::new(),
            stream_player_notice: None,
            player_state: None,
            player_seek_drag: None,
            mpv_overlay: MpvOverlayTracker::new(),
            tray: None,
            tray_rx: None,
            tray_repaint_ctx,
            notify_err_tx,
            notify_err_rx,
            window_hidden: false,
            hidden_since: None,
            quitting: false,
            external_shutdown: Arc::new(AtomicBool::new(false)),
        }
    }

    fn stream_filename_for(&self, info_hash: InfoHash, file_index: usize) -> String {
        self.ui
            .snapshot
            .torrents
            .iter()
            .find(|t| t.info_hash == info_hash)
            .map(|t| torrent_file_display_name(t, file_index))
            .unwrap_or_else(|| info_hash.to_hex())
    }

    fn launch_player_for_stream(&mut self, info_hash: InfoHash, url: &str, filename: &str) {
        let pref = self.settings.stream_player;
        let custom_cmd = self.settings.stream_player_custom_cmd.clone();
        match self
            .bridge
            .launch_stream_player(info_hash, url, filename, pref, &custom_cmd)
        {
            Ok(player_name) => {
                self.stream_player_notice = None;
                self.player_seek_drag = None;
                self.detail_tab = DetailTab::Player;
                self.show_details = true;
                self.push_log(
                    Some(info_hash),
                    format!("[stream] launched {player_name} for '{filename}' ({url})"),
                );
            }
            Err(err) => {
                let message = err.to_string();
                self.push_log(Some(info_hash), format!("[stream] {message}"));
                self.stream_player_notice = Some(StreamPlayerNotice {
                    filename: filename.to_owned(),
                    url: url.to_owned(),
                    message,
                });
            }
        }
    }

    fn trigger_stream_primary_for(
        &mut self,
        t: &TorrentSnapshot,
        mode: StreamLaunchMode,
        ctx: &egui::Context,
    ) {
        if t.status == TorrentStatus::FetchingMetadata || t.files.is_empty() {
            self.pending_stream_torrents.insert(t.info_hash, mode);
            if mode == StreamLaunchMode::OpenPlayer {
                self.detail_tab = DetailTab::Player;
                self.show_details = true;
            }
            self.push_log(
                Some(t.info_hash),
                format!(
                    "[stream] queued auto-stream for '{}' until magnet metadata arrives",
                    t.name
                ),
            );
            ctx.request_repaint();
            return;
        }
        if let Some(file_index) = primary_media_file_index(&t.files) {
            if mode == StreamLaunchMode::OpenPlayer {
                self.detail_tab = DetailTab::Player;
                self.show_details = true;
            }
            self.request_start_stream(t.info_hash, file_index, mode, ctx);
        }
    }

    fn stop_player_if_for(&mut self, info_hash: InfoHash) {
        if self
            .player_state
            .as_ref()
            .is_some_and(|p| p.info_hash == info_hash)
        {
            self.bridge.stop_player_session();
            self.player_state = None;
            self.player_seek_drag = None;
            self.mpv_overlay.reset();
        }
    }

    fn sync_mpv_buffering_overlay(&mut self) {
        let Some(p) = self.player_state.as_ref() else {
            self.mpv_overlay.reset();
            return;
        };
        let torrent = self
            .ui
            .snapshot
            .torrents
            .iter()
            .find(|t| t.info_hash == p.info_hash);
        let (title, buffer_pct, speed_label) = match torrent {
            Some(t) => {
                if let Some(file_index) = t.streaming_file_index {
                    let cursor_frac = (p.duration.is_finite() && p.duration > 0.0)
                        .then(|| (p.time_pos / p.duration).clamp(0.0, 1.0));
                    let readiness = file_piece_readiness_at(t, file_index, cursor_frac);
                    let pct = (readiness.buffer_fraction * 100.0)
                        .round()
                        .clamp(0.0, 100.0) as u8;
                    (
                        torrent_file_display_name(t, file_index),
                        pct,
                        format_speed(t.download_rate_bps),
                    )
                } else {
                    (t.name.clone(), 0, format_speed(t.download_rate_bps))
                }
            }
            None => (String::new(), 0, "0 B/s".to_owned()),
        };

        if let Some(cmd) = self.mpv_overlay.update(
            self.player_state.as_ref(),
            &title,
            buffer_pct,
            &speed_label,
            Instant::now(),
        ) {
            self.bridge.send_player_command(cmd);
        }
    }

    fn is_active_stream_buffering(&self) -> bool {
        if !self.pending_stream_torrents.is_empty() {
            return true;
        }
        if self.mpv_overlay.is_visible() {
            return true;
        }
        let player_ref = self.player_state.as_ref();
        self.ui.snapshot.torrents.iter().any(|t| {
            let Some(file_index) = t.streaming_file_index else {
                return false;
            };
            let mpv = player_ref.filter(|p| p.info_hash == t.info_hash);
            let cursor_frac = mpv.and_then(|p| {
                (p.duration.is_finite() && p.duration > 0.0)
                    .then(|| (p.time_pos / p.duration).clamp(0.0, 1.0))
            });
            let readiness = file_piece_readiness_at(t, file_index, cursor_frac);
            detect_stream_playback_state(StreamPlaybackInputs {
                metadata_pending: false,
                initial_buffer_ready: readiness.initial_buffer_ready,
                mpv,
            })
            .is_buffering()
        })
    }

    fn stop_stream_for(&mut self, info_hash: InfoHash) {
        self.pending_stream_torrents.remove(&info_hash);
        self.bridge
            .send_command(EngineCommand::StopStream { info_hash });
        self.stop_player_if_for(info_hash);
    }

    fn process_pending_magnet_streams(&mut self, ctx: &egui::Context) {
        if self.pending_stream_torrents.is_empty() {
            return;
        }
        let resolved = resolve_pending_magnet_streams(
            &mut self.pending_stream_torrents,
            &self.ui.snapshot.torrents,
        );
        for item in resolved {
            match item {
                PendingStreamResolution::Ready {
                    info_hash,
                    file_index,
                    mode,
                } => {
                    let filename = self.stream_filename_for(info_hash, file_index);
                    self.push_log(
                        Some(info_hash),
                        format!("[stream] metadata arrived; starting stream for '{filename}'"),
                    );
                    if mode == StreamLaunchMode::OpenPlayer {
                        self.detail_tab = DetailTab::Player;
                        self.show_details = true;
                    }
                    self.request_start_stream(info_hash, file_index, mode, ctx);
                }
                PendingStreamResolution::NoMediaFound { info_hash, name } => {
                    self.push_log(
                        Some(info_hash),
                        format!(
                            "[stream] metadata arrived for '{name}', but no streamable media file was found"
                        ),
                    );
                }
                PendingStreamResolution::TorrentRemoved { .. } => {}
            }
        }
    }

    fn request_start_stream(
        &mut self,
        info_hash: InfoHash,
        file_index: usize,
        mode: StreamLaunchMode,
        ctx: &egui::Context,
    ) {
        let (reply_tx, reply_rx) = mpsc::channel();
        self.bridge.send_command(EngineCommand::StartStream {
            info_hash,
            file_index,
            reply: reply_tx,
        });
        self.pending_stream_requests.push(PendingStreamRequest {
            info_hash,
            file_index,
            mode,
            rx: reply_rx,
            started_at: Instant::now(),
        });
        ctx.request_repaint();
    }

    fn drain_stream_requests(&mut self, ctx: &egui::Context) {
        if self.pending_stream_requests.is_empty() {
            return;
        }
        let mut remaining = Vec::with_capacity(self.pending_stream_requests.len());
        let mut completed: Vec<(InfoHash, usize, StreamLaunchMode, Result<String, String>)> =
            Vec::new();
        for req in self.pending_stream_requests.drain(..) {
            match req.rx.try_recv() {
                Ok(res) => completed.push((req.info_hash, req.file_index, req.mode, res)),
                Err(mpsc::TryRecvError::Disconnected) => {
                    completed.push((
                        req.info_hash,
                        req.file_index,
                        req.mode,
                        Err("engine dropped stream request".to_owned()),
                    ));
                }
                Err(mpsc::TryRecvError::Empty) => {
                    if req.started_at.elapsed() >= Duration::from_secs(6) {
                        completed.push((
                            req.info_hash,
                            req.file_index,
                            req.mode,
                            Err("timed out waiting for local stream server".to_owned()),
                        ));
                    } else {
                        remaining.push(req);
                    }
                }
            }
        }
        self.pending_stream_requests = remaining;

        for (info_hash, file_index, mode, res) in completed {
            match res {
                Ok(url) => match mode {
                    StreamLaunchMode::OpenPlayer => {
                        let filename = self.stream_filename_for(info_hash, file_index);
                        self.launch_player_for_stream(info_hash, &url, &filename);
                    }
                    StreamLaunchMode::CopyUrl => {
                        ctx.copy_text(url.clone());
                        self.push_log(
                            Some(info_hash),
                            format!("[stream] copied stream URL to clipboard: {url}"),
                        );
                    }
                },
                Err(err) => {
                    self.push_log(
                        Some(info_hash),
                        format!("[stream] failed to start stream: {err}"),
                    );
                }
            }
        }
    }

    /// Attaches an external shutdown flag (e.g. triggered by `SIGINT` / `Ctrl+C`) so window
    /// close requests bypass minimize-to-tray and terminate the UI cleanly.
    pub fn with_shutdown_flag(mut self, flag: Arc<AtomicBool>) -> Self {
        self.external_shutdown = flag;
        self
    }

    /// Returns `true` only on pure Linux Wayland sessions (no X11 `DISPLAY`), where
    /// `ViewportCommand::Visible(false)` cannot reliably un-hide windows on all compositors.
    /// On Windows, macOS, and Linux X11/XWayland, hiding to tray uses `Visible(false)`.
    fn uses_minimize_for_tray_hide() -> bool {
        #[cfg(target_os = "linux")]
        {
            std::env::var_os("DISPLAY").is_none()
        }
        #[cfg(not(target_os = "linux"))]
        {
            false
        }
    }

    /// Spawns the native system tray icon if supported by the desktop environment.
    pub fn with_tray(
        mut self,
        ctx: &egui::Context,
        icon_rgba: Option<(u32, u32, Vec<u8>)>,
    ) -> Self {
        if let Ok(mut guard) = self.tray_repaint_ctx.lock() {
            *guard = Some(ctx.clone());
        }
        let (tray, rx) = TrayController::spawn(Arc::clone(&self.tray_repaint_ctx), icon_rgba);
        self.tray = tray;
        self.tray_rx = Some(rx);
        self
    }

    fn hide_to_tray(&mut self, ctx: &egui::Context) {
        self.window_hidden = true;
        self.hidden_since = Some(Instant::now());
        if Self::uses_minimize_for_tray_hide() {
            ctx.send_viewport_cmd(egui::ViewportCommand::Minimized(true));
        } else {
            ctx.send_viewport_cmd(egui::ViewportCommand::Visible(false));
        }
        if let Some(ref mut tray) = self.tray {
            tray.set_window_hidden(true);
        }
    }

    fn restore_from_tray(&mut self, ctx: &egui::Context) {
        self.window_hidden = false;
        self.hidden_since = None;
        ctx.send_viewport_cmd(egui::ViewportCommand::Visible(true));
        ctx.send_viewport_cmd(egui::ViewportCommand::Minimized(false));
        ctx.send_viewport_cmd(egui::ViewportCommand::Focus);
        if Self::uses_minimize_for_tray_hide() {
            ctx.send_viewport_cmd(egui::ViewportCommand::RequestUserAttention(
                egui::UserAttentionType::Informational,
            ));
        }
        if let Some(ref mut tray) = self.tray {
            tray.set_window_hidden(false);
        }
        ctx.request_repaint();
    }

    fn request_quit(&mut self, ctx: &egui::Context) {
        self.quitting = true;
        if let Some(ref tray) = self.tray {
            tray.shutdown();
        }
        self.bridge.send_command(EngineCommand::Shutdown);
        ctx.send_viewport_cmd(egui::ViewportCommand::Close);
    }

    fn drain_tray_commands(&mut self, ctx: &egui::Context) {
        let mut cmds = Vec::new();
        if let Some(ref rx) = self.tray_rx {
            while let Ok(cmd) = rx.try_recv() {
                cmds.push(cmd);
            }
        }
        for cmd in cmds {
            match cmd {
                TrayCommand::ShowWindow => {
                    self.restore_from_tray(ctx);
                }
                TrayCommand::ToggleVisibility => {
                    if self.window_hidden {
                        self.restore_from_tray(ctx);
                    } else {
                        self.hide_to_tray(ctx);
                    }
                }
                TrayCommand::ResumeAll => {
                    let hashes: Vec<InfoHash> = self
                        .ui
                        .snapshot
                        .torrents
                        .iter()
                        .filter(|t| {
                            matches!(
                                t.status,
                                TorrentStatus::Stopped
                                    | TorrentStatus::Paused
                                    | TorrentStatus::Error
                            )
                        })
                        .map(|t| t.info_hash)
                        .collect();
                    for h in hashes {
                        self.ui.resume_torrent(h);
                    }
                }
                TrayCommand::PauseAll => {
                    let hashes: Vec<InfoHash> = self
                        .ui
                        .snapshot
                        .torrents
                        .iter()
                        .filter(|t| {
                            matches!(
                                t.status,
                                TorrentStatus::Downloading
                                    | TorrentStatus::Seeding
                                    | TorrentStatus::FetchingMetadata
                                    | TorrentStatus::Queued
                            )
                        })
                        .map(|t| t.info_hash)
                        .collect();
                    for h in hashes {
                        self.ui.pause_torrent(h);
                    }
                }
                TrayCommand::Quit => {
                    self.request_quit(ctx);
                }
            }
        }
    }

    fn update_tray_tooltip(&mut self) {
        if self.tray.is_none() {
            return;
        }
        let (down_bps, up_bps) = self.global_speeds();
        let downloading = self
            .ui
            .snapshot
            .torrents
            .iter()
            .filter(|t| t.status == TorrentStatus::Downloading)
            .count();
        let seeding = self
            .ui
            .snapshot
            .torrents
            .iter()
            .filter(|t| t.status == TorrentStatus::Seeding)
            .count();
        let tooltip = format!(
            "PeerCraft — ↓ {} / ↑ {} ({downloading} down, {seeding} seed)",
            format_speed(down_bps),
            format_speed(up_bps),
        );
        if let Some(ref mut tray) = self.tray {
            tray.update_tooltip(tooltip);
        }
    }

    /// Attaches startup CLI `%U` targets and an optional single-instance IPC receiver.
    pub fn with_launch_inputs(
        mut self,
        initial: Vec<LaunchInput>,
        ipc_rx: Option<mpsc::Receiver<LaunchInput>>,
    ) -> Self {
        self.pending_launch_inputs.extend(initial);
        self.ipc_rx = ipc_rx;
        self
    }

    fn drain_launch_inputs(&mut self, ctx: &egui::Context) {
        let mut notify_window = false;
        if let Some(ref rx) = self.ipc_rx {
            while let Ok(input) = rx.try_recv() {
                notify_window = true;
                if !matches!(input, LaunchInput::FocusOnly) {
                    self.pending_launch_inputs.push_back(input);
                }
            }
        }
        if notify_window {
            self.restore_from_tray(ctx);
            ctx.send_viewport_cmd(egui::ViewportCommand::RequestUserAttention(
                egui::UserAttentionType::Informational,
            ));
        }

        if self.add_dialog.is_none() {
            while let Some(next) = self.pending_launch_inputs.pop_front() {
                match next {
                    LaunchInput::Magnet(uri) => {
                        self.open_add_dialog_for_magnet(uri);
                        break;
                    }
                    LaunchInput::TorrentFile(path) => {
                        self.open_add_dialog_for_file(path);
                        break;
                    }
                    LaunchInput::FocusOnly => {}
                }
            }
        }
    }

    fn open_torrent_file_dialog(&mut self) {
        if let Some(path) = rfd::FileDialog::new()
            .set_title("Add .torrent file")
            .add_filter("BitTorrent files", &["torrent"])
            .pick_file()
        {
            self.open_add_dialog_for_file(path);
        }
    }

    fn open_add_dialog_for_file(&mut self, path: PathBuf) {
        let save_as = self.ui.default_download_dir.to_string_lossy().into_owned();
        match self.bridge.inspect_torrent(&path) {
            Ok(meta) => {
                let files = match &meta.info.mode {
                    FileMode::SingleFile { length } => vec![DialogFileEntry {
                        name: meta.info.name.clone(),
                        path: meta.info.name.clone(),
                        size: *length,
                        selected: true,
                    }],
                    FileMode::MultiFile { files } => files
                        .iter()
                        .map(|f| DialogFileEntry {
                            name: f
                                .path
                                .last()
                                .cloned()
                                .unwrap_or_else(|| meta.info.name.clone()),
                            path: f.path.join("/"),
                            size: f.length,
                            selected: true,
                        })
                        .collect(),
                };
                let total_size = meta.total_length();
                self.add_dialog = Some(AddTorrentDialog {
                    source: AddSource::TorrentFile { path },
                    info_hash: Some(meta.info_hash),
                    save_as,
                    start_torrent: true,
                    skip_hash_check: false,
                    add_to_top: false,
                    label: String::new(),
                    name: meta.info.name,
                    comment: meta.comment.unwrap_or_default(),
                    total_size: Some(total_size),
                    creation_date: meta.creation_date,
                    files,
                    file_cols: AddTorrentFileColumns::default(),
                    parse_error: None,
                    resolved_meta: None,
                    metadata_rx: None,
                    metadata_status: None,
                });
            }
            Err(err) => {
                self.add_dialog = Some(AddTorrentDialog {
                    source: AddSource::TorrentFile { path: path.clone() },
                    info_hash: None,
                    save_as,
                    start_torrent: true,
                    skip_hash_check: false,
                    add_to_top: false,
                    label: String::new(),
                    name: path
                        .file_name()
                        .map(|n| n.to_string_lossy().into_owned())
                        .unwrap_or_default(),
                    comment: String::new(),
                    total_size: None,
                    creation_date: None,
                    files: Vec::new(),
                    file_cols: AddTorrentFileColumns::default(),
                    parse_error: Some(err),
                    resolved_meta: None,
                    metadata_rx: None,
                    metadata_status: None,
                });
            }
        }
    }

    fn open_add_dialog_for_magnet(&mut self, uri: String) {
        let save_as = self.ui.default_download_dir.to_string_lossy().into_owned();
        match MagnetLink::parse(&uri) {
            Ok(magnet) => {
                let name = magnet
                    .display_name
                    .unwrap_or_else(|| magnet.info_hash.to_hex());
                // Immediately start background BEP 10/9 metadata fetch without starting piece downloads.
                let rx = self.bridge.preview_magnet(&uri);
                self.add_dialog = Some(AddTorrentDialog {
                    source: AddSource::Magnet { uri },
                    info_hash: Some(magnet.info_hash),
                    save_as,
                    start_torrent: true,
                    skip_hash_check: false,
                    add_to_top: false,
                    label: String::new(),
                    name,
                    comment: String::new(),
                    total_size: magnet.exact_length,
                    creation_date: None,
                    files: Vec::new(),
                    file_cols: AddTorrentFileColumns::default(),
                    parse_error: None,
                    resolved_meta: None,
                    metadata_rx: Some(rx),
                    metadata_status: Some(
                        "Fetching metadata from peers (BEP 9/10)... (or click OK to start immediately)"
                            .to_owned(),
                    ),
                });
            }
            Err(err) => {
                self.push_log(None, format!("[error] invalid magnet URI: {err}"));
            }
        }
    }

    fn handle_dropped_files(&mut self, ctx: &egui::Context) {
        let dropped = ctx.input(|i| i.raw.dropped_files.clone());
        for file in dropped {
            if let Some(path) = file.path {
                let is_torrent = path
                    .extension()
                    .and_then(|ext| ext.to_str())
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("torrent"));
                if is_torrent {
                    self.push_log(None, format!("[ui] dropped {}", path.display()));
                    self.open_add_dialog_for_file(path);
                } else {
                    self.push_log(
                        None,
                        format!("[ui] ignored non-.torrent drop: {}", path.display()),
                    );
                }
            }
        }

        let hovering = ctx.input(|i| !i.raw.hovered_files.is_empty());
        if hovering {
            let screen = ctx.screen_rect();
            let painter = ctx.layer_painter(egui::LayerId::new(
                egui::Order::Foreground,
                egui::Id::new("drop_overlay"),
            ));
            painter.rect_filled(screen, 0.0, Color32::from_black_alpha(150));
            theme::paint_centered_galley(
                &painter,
                screen,
                "Drop .torrent file to add",
                egui::FontId::proportional(22.0),
                Color32::WHITE,
            );
        }
    }

    fn sync_engine(&mut self) {
        let snapshot = self.bridge.latest_snapshot();
        for t in &snapshot.torrents {
            if !self.queue_order.contains(&t.info_hash) {
                if let Some(pos) = self
                    .pending_top_hashes
                    .iter()
                    .position(|&h| h == t.info_hash)
                {
                    self.pending_top_hashes.remove(pos);
                    self.queue_order.insert(0, t.info_hash);
                } else {
                    self.queue_order.push(t.info_hash);
                }
            }
        }
        self.queue_order
            .retain(|h| snapshot.torrents.iter().any(|t| &t.info_hash == h));
        let live_hashes: HashSet<[u8; 20]> =
            snapshot.torrents.iter().map(|t| t.info_hash.0).collect();
        self.selection.prune(&live_hashes);
        self.ui.apply_snapshot(snapshot);

        for ev in self.bridge.drain_events() {
            if let EngineEvent::TorrentCompleted { ref name, .. } = ev {
                if self.settings.desktop_notifications {
                    send_completion_notification(name.clone(), Some(self.notify_err_tx.clone()));
                }
            }
            self.push_log(event_torrent_id(&ev), format_event(&ev));
        }
        while let Ok(err_msg) = self.notify_err_rx.try_recv() {
            self.push_log(None, err_msg);
        }

        if self.last_sample_at.elapsed() >= Duration::from_secs(1) {
            self.last_sample_at = Instant::now();
            let sample = speed_sample_from_snapshot(&self.ui.snapshot);
            if self.speed_history.len() == SPEED_HISTORY_CAPACITY {
                self.speed_history.pop_front();
            }
            self.speed_history.push_back(sample);
        }
    }

    fn flush_commands(&mut self) {
        for cmd in self.ui.drain_commands() {
            match &cmd {
                EngineCommand::Pause(h) => {
                    self.stop_player_if_for(*h);
                }
                EngineCommand::Stop(h)
                | EngineCommand::Remove { info_hash: h, .. }
                | EngineCommand::StopStream { info_hash: h } => {
                    self.pending_stream_torrents.remove(h);
                    self.stop_player_if_for(*h);
                }
                _ => {}
            }
            self.bridge.send_command(cmd);
        }
    }

    fn push_log(&mut self, torrent_id: Option<InfoHash>, line: String) {
        if self.logs.len() >= 200 {
            self.logs.pop_front();
        }
        self.logs.push_back(LogEntry {
            torrent_id,
            message: line,
        });
    }

    fn global_speeds(&self) -> (u64, u64) {
        self.ui
            .snapshot
            .torrents
            .iter()
            .fold((0u64, 0u64), |(d, u), t| {
                (d + t.download_rate_bps, u + t.upload_rate_bps)
            })
    }

    fn total_connected_peers(&self) -> usize {
        self.ui
            .snapshot
            .torrents
            .iter()
            .map(|t| t.connected_peers)
            .sum()
    }

    fn has_checking_torrents(&self) -> bool {
        self.ui
            .snapshot
            .torrents
            .iter()
            .any(|t| t.status == TorrentStatus::Checking)
    }

    fn has_active_torrents(&self) -> bool {
        self.ui.snapshot.torrents.iter().any(|t| {
            matches!(
                t.status,
                TorrentStatus::Downloading
                    | TorrentStatus::FetchingMetadata
                    | TorrentStatus::Checking
                    | TorrentStatus::Seeding
            )
        })
    }

    fn queue_index(&self, hash: InfoHash) -> usize {
        self.queue_order
            .iter()
            .position(|&h| h == hash)
            .map_or(0, |i| i + 1)
    }

    fn open_magnet_prompt(&mut self) {
        self.show_magnet_prompt = true;
        self.focus_magnet_input = true;
    }

    fn selected_info_hashes(&self) -> Vec<InfoHash> {
        self.selection
            .ordered_selected_info_hashes(&self.ui.snapshot.torrents)
    }

    fn move_hashes_in_queue(&mut self, mut hashes: Vec<InfoHash>, delta: isize) {
        if hashes.is_empty() {
            return;
        }
        hashes.sort_by_key(|&h| {
            self.ui
                .snapshot
                .torrents
                .iter()
                .find(|t| t.info_hash == h)
                .map(|t| {
                    if t.queue_position > 0 {
                        t.queue_position
                    } else {
                        self.queue_index(h)
                    }
                })
                .unwrap_or_else(|| self.queue_index(h))
        });
        if delta > 0 {
            hashes.reverse();
        }
        for info_hash in hashes {
            self.bridge.send_command(EngineCommand::MoveQueue {
                info_hash,
                delta: delta as i32,
            });
        }
    }

    fn move_selected(&mut self, delta: isize) {
        let hashes = self.selected_info_hashes();
        self.move_hashes_in_queue(hashes, delta);
    }

    fn category_count(&self, cat: SidebarCategory) -> usize {
        self.ui
            .snapshot
            .torrents
            .iter()
            .filter(|t| matches_category(t, cat))
            .count()
    }

    fn label_count(&self, label: &str) -> usize {
        self.ui
            .snapshot
            .torrents
            .iter()
            .filter(|t| t.label.as_deref() == Some(label))
            .count()
    }

    fn filtered_sorted_torrents(&self) -> Vec<TorrentSnapshot> {
        let mut rows: Vec<TorrentSnapshot> = self
            .ui
            .snapshot
            .torrents
            .iter()
            .filter(|t| {
                let matches_sidebar = if let Some(ref lbl) = self.selected_label {
                    t.label.as_deref() == Some(lbl.as_str())
                } else {
                    matches_category(t, self.category)
                };
                matches_sidebar
                    && matches_search_query(&t.name, t.label.as_deref(), &self.search_query)
            })
            .cloned()
            .collect();

        rows.sort_by(|a, b| {
            let ord = match self.sort_col {
                TorrentColumn::Queue => a
                    .queue_position
                    .cmp(&b.queue_position)
                    .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase())),
                TorrentColumn::Name => a.name.to_lowercase().cmp(&b.name.to_lowercase()),
                TorrentColumn::Size => selected_total_bytes(a).cmp(&selected_total_bytes(b)),
                TorrentColumn::Status => status_label(a.status)
                    .cmp(status_label(b.status))
                    .then_with(|| a.progress.total_cmp(&b.progress)),
                TorrentColumn::Seeds => a.seeds.cmp(&b.seeds),
                TorrentColumn::Peers => a.connected_peers.cmp(&b.connected_peers),
                TorrentColumn::DownSpeed => a.download_rate_bps.cmp(&b.download_rate_bps),
                TorrentColumn::UpSpeed => a.upload_rate_bps.cmp(&b.upload_rate_bps),
                TorrentColumn::Eta => eta_secs(a).cmp(&eta_secs(b)),
                TorrentColumn::Ratio => ratio_f64(a).total_cmp(&ratio_f64(b)),
                TorrentColumn::Downloaded => a.downloaded_bytes.cmp(&b.downloaded_bytes),
                TorrentColumn::Uploaded => a.uploaded_bytes.cmp(&b.uploaded_bytes),
                TorrentColumn::Remaining => {
                    selected_remaining_bytes(a).cmp(&selected_remaining_bytes(b))
                }
                TorrentColumn::Label => a
                    .label
                    .as_deref()
                    .unwrap_or("")
                    .to_lowercase()
                    .cmp(&b.label.as_deref().unwrap_or("").to_lowercase()),
                TorrentColumn::Added => a.added_at.cmp(&b.added_at),
                TorrentColumn::CompletedOn => a.completed_at.cmp(&b.completed_at),
                TorrentColumn::SavePath => a
                    .save_path
                    .to_string_lossy()
                    .to_lowercase()
                    .cmp(&b.save_path.to_string_lossy().to_lowercase()),
            };
            if self.sort_asc {
                ord
            } else {
                ord.reverse()
            }
        });
        rows
    }

    fn apply_theme(&mut self, ctx: &egui::Context) {
        self.settings.ui_font_size = clamp_ui_font_size(self.settings.ui_font_size);
        if self.applied_font_family != self.settings.ui_font_family {
            match self.settings.ui_font_family.as_deref() {
                None => {
                    theme::apply_fonts(ctx, None);
                    self.applied_font_family = None;
                }
                Some(family) => {
                    if theme::try_discovered_system_fonts().is_some() {
                        let font_path = theme::try_resolve_font_path_by_family(family);
                        theme::apply_fonts(ctx, font_path);
                        self.applied_font_family = Some(family.to_owned());
                    } else {
                        theme::prefetch_system_fonts(Some(ctx.clone()));
                    }
                }
            }
        }
        theme::apply_style(ctx, self.dark_mode, self.settings.ui_font_size);
        ctx.request_repaint();
    }

    fn open_preferences_modal(&mut self, ctx: &egui::Context) {
        theme::prefetch_system_fonts(Some(ctx.clone()));
        self.show_preferences_modal = true;
        ctx.request_repaint();
    }

    fn render_menu_bar(&mut self, ctx: &egui::Context) {
        let dark = self.dark_mode;
        egui::TopBottomPanel::top("menu_bar")
            .exact_height(theme::table_header_height(self.settings.ui_font_size))
            .frame(theme::chrome_bar_frame(dark))
            .show(ctx, |ui| {
                theme::paint_bottom_hairline(ui, dark);
                egui::menu::bar(ui, |ui| {
                    ui.menu_button("File", |ui| {
                        if ui
                            .button("Add Torrent... (Ctrl+O)")
                            .on_hover_text("Open a .torrent file (Ctrl+O)")
                            .clicked()
                        {
                            ui.close_menu();
                            self.open_torrent_file_dialog();
                        }
                        if ui
                            .button("Add Torrent from URL... (Ctrl+M)")
                            .on_hover_text("Add a magnet link or URL (Ctrl+M)")
                            .clicked()
                        {
                            self.open_magnet_prompt();
                            ui.close_menu();
                        }
                        if ui.button("Create Torrent...").clicked() {
                            if self.create_torrent_dialog.is_none() {
                                self.create_torrent_dialog = Some(CreateTorrentDialog::default());
                            }
                            ui.close_menu();
                        }
                        ui.separator();
                        let selected_snap = self
                            .selection
                            .primary_info_hash()
                            .and_then(|h| {
                                self.ui.snapshot.torrents.iter().find(|t| t.info_hash == h)
                            })
                            .cloned();
                        let is_pending_magnet = selected_snap.as_ref().is_some_and(|t| {
                            t.status == TorrentStatus::FetchingMetadata || t.files.is_empty()
                        });
                        let can_stream = selected_snap.as_ref().is_some_and(|t| {
                            t.status == TorrentStatus::FetchingMetadata
                                || t.files.is_empty()
                                || primary_media_file_index(&t.files).is_some()
                        });
                        let is_streaming = selected_snap
                            .as_ref()
                            .is_some_and(|t| t.streaming_file_index.is_some());
                        let is_queued = selected_snap.as_ref().is_some_and(|t| {
                            self.pending_stream_torrents.contains_key(&t.info_hash)
                        });
                        let stream_label = if is_pending_magnet {
                            "Stream Primary File... (Queue)"
                        } else {
                            "Stream Primary File..."
                        };
                        if ui
                            .add_enabled(can_stream, egui::Button::new(stream_label))
                            .on_hover_text(
                                "Stream the primary media file in an external player (or queue until magnet metadata arrives)",
                            )
                            .clicked()
                        {
                            if let Some(ref snap) = selected_snap {
                                self.trigger_stream_primary_for(
                                    snap,
                                    StreamLaunchMode::OpenPlayer,
                                    ctx,
                                );
                            }
                            ui.close_menu();
                        }
                        if (is_streaming || is_queued)
                            && ui
                                .button(if is_streaming {
                                    "Stop Streaming"
                                } else {
                                    "Cancel Queued Stream"
                                })
                                .clicked()
                        {
                            if let Some(ref snap) = selected_snap {
                                self.stop_stream_for(snap.info_hash);
                            }
                            ui.close_menu();
                        }
                        ui.separator();
                        if ui.button("Quit (Ctrl+Q)").clicked() {
                            self.request_quit(ctx);
                            ui.close_menu();
                        }
                    });

                    ui.menu_button("Options", |ui| {
                        if ui
                            .button("Preferences... (Ctrl+,)")
                            .on_hover_text("Open Preferences (Ctrl+,)")
                            .clicked()
                        {
                            self.open_preferences_modal(ctx);
                            ui.close_menu();
                        }
                        ui.separator();
                        if ui.checkbox(&mut self.dark_mode, "Dark Theme").changed() {
                            self.settings.dark_mode = self.dark_mode;
                            self.apply_theme(ctx);
                            self.bridge
                                .send_command(EngineCommand::UpdateSettings(Box::new(
                                    self.settings.clone(),
                                )));
                        }
                        ui.separator();
                        ui.checkbox(&mut self.show_toolbar, "Show Toolbar");
                        ui.checkbox(&mut self.show_sidebar, "Show Sidebar");
                        ui.checkbox(&mut self.show_details, "Show Detailed Info");
                        ui.checkbox(&mut self.show_status_bar, "Show Status Bar");
                    });

                    ui.menu_button("Help", |ui| {
                        if ui.button("About PeerCraft").clicked() {
                            self.show_about_modal = true;
                            ui.close_menu();
                        }
                    });
                });
            });
    }

    fn render_toolbar(&mut self, ctx: &egui::Context) {
        if !self.show_toolbar {
            return;
        }
        let dark = self.dark_mode;
        egui::TopBottomPanel::top("toolbar")
            .exact_height((theme::table_header_height(self.settings.ui_font_size) + 8.0).max(32.0))
            .frame(theme::chrome_bar_frame(dark))
            .show(ctx, |ui| {
                theme::paint_bottom_hairline(ui, dark);
                ui.horizontal_centered(|ui| {
                    ui.spacing_mut().item_spacing.x = 3.0;
                    let has_sel = !self.selection.is_empty();

                    // Group 1: Add / Create / Remove
                    if icons::toolbar_button(ui, Icon::AddTorrent, "Add .torrent (Ctrl+O)", true)
                        .clicked()
                    {
                        self.open_torrent_file_dialog();
                    }
                    if icons::toolbar_button(ui, Icon::AddUrl, "Add URL / Magnet (Ctrl+M)", true)
                        .clicked()
                    {
                        self.open_magnet_prompt();
                    }
                    if icons::toolbar_button(ui, Icon::CreateTorrent, "Create Torrent...", true)
                        .clicked()
                        && self.create_torrent_dialog.is_none()
                    {
                        self.create_torrent_dialog = Some(CreateTorrentDialog::default());
                    }
                    if icons::toolbar_button(ui, Icon::Remove, "Remove (Delete)", has_sel).clicked()
                    {
                        self.request_remove_selected();
                    }

                    theme::toolbar_divider(ui, dark);

                    // Group 2: Start / Pause / Stop
                    if icons::toolbar_button(ui, Icon::Start, "Start / Resume (Space)", has_sel)
                        .clicked()
                    {
                        for h in self.selected_info_hashes() {
                            self.ui.resume_torrent(h);
                        }
                    }
                    if icons::toolbar_button(ui, Icon::Pause, "Pause / Resume (Space)", has_sel)
                        .clicked()
                    {
                        for h in self.selected_info_hashes() {
                            self.stop_player_if_for(h);
                            self.ui.pause_torrent(h);
                        }
                    }
                    if icons::toolbar_button(ui, Icon::Stop, "Stop", has_sel).clicked() {
                        for h in self.selected_info_hashes() {
                            self.pending_stream_torrents.remove(&h);
                            self.stop_player_if_for(h);
                            self.ui.stop_torrent(h);
                        }
                    }

                    theme::toolbar_divider(ui, dark);

                    // Group 3: Queue Up / Down
                    if icons::toolbar_button(ui, Icon::MoveUp, "Move Up Queue", has_sel).clicked() {
                        self.move_selected(-1);
                    }
                    if icons::toolbar_button(ui, Icon::MoveDown, "Move Down Queue", has_sel)
                        .clicked()
                    {
                        self.move_selected(1);
                    }

                    // Right-aligned Preferences gear, Theme toggle, and Search input
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        ui.spacing_mut().item_spacing.x = 4.0;
                        let (theme_icon, theme_tooltip) = if self.dark_mode {
                            (Icon::ThemeLight, "Switch to Light Theme")
                        } else {
                            (Icon::ThemeDark, "Switch to Dark Theme")
                        };
                        if icons::toolbar_button(ui, theme_icon, theme_tooltip, true).clicked() {
                            self.dark_mode = !self.dark_mode;
                            self.settings.dark_mode = self.dark_mode;
                            self.apply_theme(ctx);
                            self.bridge
                                .send_command(EngineCommand::UpdateSettings(Box::new(
                                    self.settings.clone(),
                                )));
                        }
                        if icons::toolbar_button(
                            ui,
                            Icon::Preferences,
                            "Preferences (Ctrl+,)",
                            true,
                        )
                        .clicked()
                        {
                            self.open_preferences_modal(ctx);
                        }

                        theme::toolbar_divider(ui, dark);

                        let search_w = theme::toolbar_search_width(self.settings.ui_font_size);
                        let search_h = theme::table_row_height(self.settings.ui_font_size) - 2.0;
                        ui.push_id("toolbar_search_clear", |ui| {
                            let clear_resp = ui.add_visible(
                                !self.search_query.is_empty(),
                                egui::Button::new("×").min_size(Vec2::new(search_h, search_h)),
                            );
                            if !self.search_query.is_empty()
                                && clear_resp.on_hover_text("Clear filter (Esc)").clicked()
                            {
                                self.search_query.clear();
                            }
                        });
                        let search_resp = ui
                            .allocate_ui_with_layout(
                                Vec2::new(search_w, search_h),
                                Layout::centered_and_justified(Direction::LeftToRight),
                                |ui| {
                                    ui.add(
                                        egui::TextEdit::singleline(&mut self.search_query)
                                            .id(egui::Id::new(SEARCH_FILTER_ID))
                                            .hint_text("Filter... (Ctrl+F)")
                                            .vertical_align(Align::Center)
                                            .desired_width(search_w),
                                    )
                                    .on_hover_text("Filter torrents by name or label (Ctrl+F or /)")
                                },
                            )
                            .inner;
                        if self.focus_search_requested {
                            search_resp.request_focus();
                            self.focus_search_requested = false;
                        }
                    });
                });
            });
    }

    fn render_sidebar(&mut self, ctx: &egui::Context) {
        if !self.show_sidebar {
            return;
        }
        let dark = self.dark_mode;
        egui::SidePanel::left("category_sidebar")
            .resizable(true)
            .default_width(178.0)
            .min_width(136.0)
            .max_width(290.0)
            .frame(theme::sidebar_panel_frame(dark))
            .show(ctx, |ui| {
                theme::paint_right_hairline(ui, dark);
                ui.add_space(2.0);
                let categories = [
                    (SidebarCategory::All, Icon::CatAll, "Torrents"),
                    (
                        SidebarCategory::Downloading,
                        Icon::CatDownloading,
                        "Downloading",
                    ),
                    (SidebarCategory::Seeding, Icon::CatSeeding, "Seeding"),
                    (SidebarCategory::Completed, Icon::CatCompleted, "Completed"),
                    (SidebarCategory::Active, Icon::CatActive, "Active"),
                    (SidebarCategory::Inactive, Icon::CatInactive, "Inactive"),
                ];

                ui.spacing_mut().item_spacing.y = 2.0;
                for (cat, icon, label) in categories {
                    let count = self.category_count(cat);
                    let selected = self.category == cat && self.selected_label.is_none();
                    if theme::sidebar_filter_item(ui, icon, label, count, selected, dark).clicked()
                    {
                        self.category = cat;
                        self.selected_label = None;
                    }
                }

                ui.add_space(6.0);
                ui.separator();
                ui.add_space(2.0);
                let mut rename_req: Option<String> = None;
                let mut delete_req: Option<String> = None;
                let mut add_label_clicked = false;
                let labels_snapshot = self.settings.labels.clone();

                ui.horizontal(|ui| {
                    ui.label(RichText::new("Labels").strong());
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if ui.small_button("+").on_hover_text("Add Label").clicked() {
                            add_label_clicked = true;
                        }
                    });
                });

                ui.add_space(2.0);
                if labels_snapshot.is_empty() {
                    ui.label(
                        RichText::new("No labels yet")
                            .size(theme::small_font_size(ui))
                            .color(ui.visuals().weak_text_color()),
                    );
                } else {
                    ui.spacing_mut().item_spacing.y = 2.0;
                    for lbl in &labels_snapshot {
                        let count = self.label_count(lbl);
                        let selected = self.selected_label.as_deref() == Some(lbl.as_str());
                        let resp = theme::sidebar_filter_item(
                            ui,
                            Icon::CatLabels,
                            lbl,
                            count,
                            selected,
                            dark,
                        );
                        if resp.clicked() {
                            self.selected_label = Some(lbl.clone());
                        }
                        resp.context_menu(|ui| {
                            if ui.button("Rename...").clicked() {
                                rename_req = Some(lbl.clone());
                                ui.close_menu();
                            }
                            if ui.button("Delete").clicked() {
                                delete_req = Some(lbl.clone());
                                ui.close_menu();
                            }
                        });
                    }
                }

                if add_label_clicked {
                    self.label_modal = Some(LabelModal {
                        mode: LabelModalMode::Create,
                        input: String::new(),
                    });
                }
                if let Some(old_name) = rename_req {
                    self.label_modal = Some(LabelModal {
                        mode: LabelModalMode::Rename {
                            old_name: old_name.clone(),
                        },
                        input: old_name,
                    });
                }
                if let Some(del_name) = delete_req {
                    self.settings.labels.retain(|l| l != &del_name);
                    if self.selected_label.as_deref() == Some(del_name.as_str()) {
                        self.selected_label = None;
                    }
                    let affected: Vec<InfoHash> = self
                        .ui
                        .snapshot
                        .torrents
                        .iter()
                        .filter(|t| t.label.as_deref() == Some(del_name.as_str()))
                        .map(|t| t.info_hash)
                        .collect();
                    for h in affected {
                        self.bridge.send_command(EngineCommand::SetLabel {
                            info_hash: h,
                            label: None,
                        });
                    }
                    self.bridge
                        .send_command(EngineCommand::UpdateSettings(Box::new(
                            self.settings.clone(),
                        )));
                }
            });
    }

    fn render_status_bar(&mut self, ctx: &egui::Context) {
        if !self.show_status_bar {
            return;
        }
        let (down_bps, up_bps) = self.global_speeds();
        let total_down_bytes = self.ui.snapshot.payload_down_bytes;
        let total_up_bytes = self.ui.snapshot.payload_up_bytes;
        let peers = self.total_connected_peers();
        let dht_enabled = self.settings.enable_dht && self.settings.proxy_type == ProxyType::None;
        let dht_text = if dht_enabled {
            format!("DHT: {} nodes", self.ui.snapshot.dht_nodes)
        } else {
            "DHT: Off".to_owned()
        };
        let active = peers > 0 || down_bps > 0 || up_bps > 0;
        let (port_icon, port_label, port_tooltip) = if self.settings.proxy_type != ProxyType::None {
            (
                if active {
                    Icon::StatusConnected
                } else {
                    Icon::StatusIdle
                },
                format!("Proxy: {}", self.settings.proxy_type.as_str()),
                format!(
                    "Routing traffic via {} proxy ({}:{})",
                    self.settings.proxy_type.as_str(),
                    self.settings.proxy_host,
                    self.settings.proxy_port
                ),
            )
        } else if active {
            (
                Icon::StatusConnected,
                format!("Port {} • Connected", self.settings.listen_port),
                format!(
                    "Listening on port {} ({} connected peers)",
                    self.settings.listen_port, peers
                ),
            )
        } else {
            (
                Icon::StatusIdle,
                format!("Port {} • Idle", self.settings.listen_port),
                format!("Listening on port {}", self.settings.listen_port),
            )
        };

        let dark = self.dark_mode;
        egui::TopBottomPanel::bottom("status_bar")
            .exact_height(theme::table_header_height(self.settings.ui_font_size))
            .frame(theme::status_bar_frame(dark))
            .show(ctx, |ui| {
                theme::paint_top_hairline(ui, dark);
                let status_font_size = theme::small_font_size(ui);
                ui.horizontal_centered(|ui| {
                    ui.spacing_mut().item_spacing.x = 4.0;
                    theme::status_bar_label(ui, &dht_text, status_font_size);
                    theme::status_bar_divider(ui, dark);
                    theme::status_bar_label(
                        ui,
                        &format!(
                            "D: {} (T: {})",
                            format_speed(down_bps),
                            format_bytes(total_down_bytes)
                        ),
                        status_font_size,
                    );
                    theme::status_bar_divider(ui, dark);
                    theme::status_bar_label(
                        ui,
                        &format!(
                            "U: {} (T: {})",
                            format_speed(up_bps),
                            format_bytes(total_up_bytes)
                        ),
                        status_font_size,
                    );
                    theme::status_bar_divider(ui, dark);
                    theme::status_bar_label(ui, &format!("Peers: {peers}"), status_font_size);

                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        ui.spacing_mut().item_spacing.x = 4.0;
                        let lbl_resp = theme::status_bar_label(ui, &port_label, status_font_size);
                        icons::inline_icon(ui, port_icon, 10.0, None);
                        lbl_resp.on_hover_text(port_tooltip);
                    });
                });
            });
    }

    fn render_detail_pane(&mut self, ctx: &egui::Context) {
        if !self.show_details {
            return;
        }
        let primary_hash = self.selection.primary_info_hash();
        let selected = primary_hash
            .and_then(|h| self.ui.snapshot.torrents.iter().find(|t| t.info_hash == h))
            .cloned();

        let mut peer_action: Option<EngineCommand> = None;
        let mut copy_peer: Option<String> = None;
        let mut edit_trackers_for: Option<TorrentSnapshot> = None;
        let mut open_file_req: Option<PathBuf> = None;
        let mut open_folder_req: Option<PathBuf> = None;
        let mut stream_file_req: Option<(InfoHash, usize, StreamLaunchMode)> = None;
        let mut stop_stream_req: Option<InfoHash> = None;
        let mut player_action: Option<PlayerTabAction> = None;

        let dark = self.dark_mode;
        egui::TopBottomPanel::bottom("detail_pane")
            .resizable(true)
            .default_height(226.0)
            .min_height(136.0)
            .max_height(500.0)
            .frame(theme::detail_panel_frame(dark))
            .show(ctx, |ui| {
                theme::paint_top_hairline(ui, dark);
                // Connected tab strip with crisp 1px baseline broken under the active tab.
                let mut active_tab_rect: Option<Rect> = None;
                let strip_resp = Frame::NONE
                    .fill(theme::chrome_bg(dark))
                    .inner_margin(Margin {
                        left: 6,
                        right: 6,
                        top: 4,
                        bottom: 0,
                    })
                    .show(ui, |ui| {
                        ui.set_width(ui.available_width());
                        ui.horizontal(|ui| {
                            ui.spacing_mut().item_spacing.x = 2.0;
                            let tabs = [
                                (DetailTab::Info, Icon::TabInfo, "Info"),
                                (DetailTab::Trackers, Icon::TabTrackers, "Trackers"),
                                (DetailTab::Peers, Icon::TabPeers, "Peers"),
                                (DetailTab::Pieces, Icon::TabPieces, "Pieces"),
                                (DetailTab::Files, Icon::TabFiles, "Files"),
                                (DetailTab::Player, Icon::TabPlayer, "Player"),
                                (DetailTab::Speed, Icon::TabSpeed, "Speed"),
                                (DetailTab::Logger, Icon::TabLogger, "Logger"),
                            ];
                            for (tab, icon, label) in tabs {
                                let is_active = self.detail_tab == tab;
                                let resp =
                                    theme::detail_tab_button(ui, icon, label, is_active, dark);
                                if is_active {
                                    active_tab_rect = Some(resp.rect);
                                }
                                if resp.clicked() {
                                    self.detail_tab = tab;
                                }
                            }
                        });
                    });
                theme::paint_tab_strip_baseline(
                    ui,
                    strip_resp.response.rect,
                    active_tab_rect,
                    dark,
                );

                let body_margin = match self.detail_tab {
                    DetailTab::Trackers | DetailTab::Peers | DetailTab::Files => Margin::ZERO,
                    DetailTab::Info
                    | DetailTab::Pieces
                    | DetailTab::Player
                    | DetailTab::Speed
                    | DetailTab::Logger => Margin::same(8),
                };
                Frame::NONE
                    .fill(theme::surface_bg(dark))
                    .inner_margin(body_margin)
                    .show(ui, |ui| {
                        // auto_shrink([false, false]) guarantees switching tabs never collapses or resets panel height.
                        egui::ScrollArea::both()
                            .id_salt(("detail_tab_scroll", self.detail_tab as u8))
                            .auto_shrink([false, false])
                            .show(ui, |ui| match self.detail_tab {
                                DetailTab::Info => render_info_tab(ui, selected.as_ref(), dark),
                                DetailTab::Trackers => render_trackers_tab(
                                    ui,
                                    selected.as_ref(),
                                    &mut self.selected_tracker_url,
                                    &mut self.trackers_sort_col,
                                    &mut self.trackers_sort_asc,
                                    &mut peer_action,
                                    &mut edit_trackers_for,
                                    dark,
                                ),
                                DetailTab::Peers => render_peers_tab(
                                    ui,
                                    selected.as_ref(),
                                    &mut self.selected_peer_addr,
                                    &mut self.peers_sort_col,
                                    &mut self.peers_sort_asc,
                                    &mut peer_action,
                                    &mut copy_peer,
                                    dark,
                                ),
                                DetailTab::Pieces => render_pieces_tab(ui, selected.as_ref()),
                                DetailTab::Files => {
                                    if let Some(action) = render_files_tree_tab(
                                        ui,
                                        selected.as_ref(),
                                        &mut self.files_sort_col,
                                        &mut self.files_sort_asc,
                                    ) {
                                        match action {
                                            FilesTabAction::UpdateSelection(cmd) => {
                                                peer_action = Some(cmd);
                                            }
                                            FilesTabAction::OpenFile(p) => {
                                                open_file_req = Some(p);
                                            }
                                            FilesTabAction::OpenContainingFolder(p) => {
                                                open_folder_req = Some(p);
                                            }
                                            FilesTabAction::StreamInPlayer {
                                                info_hash,
                                                file_index,
                                            } => {
                                                stream_file_req = Some((
                                                    info_hash,
                                                    file_index,
                                                    StreamLaunchMode::OpenPlayer,
                                                ));
                                            }
                                            FilesTabAction::CopyStreamUrl {
                                                info_hash,
                                                file_index,
                                            } => {
                                                stream_file_req = Some((
                                                    info_hash,
                                                    file_index,
                                                    StreamLaunchMode::CopyUrl,
                                                ));
                                            }
                                            FilesTabAction::StopStream { info_hash } => {
                                                stop_stream_req = Some(info_hash);
                                            }
                                        }
                                    }
                                }
                                DetailTab::Player => {
                                    player_action = render_player_tab(
                                        ui,
                                        selected.as_ref(),
                                        &self.ui.snapshot.torrents,
                                        &self.pending_stream_torrents,
                                        self.player_state.as_ref(),
                                        &mut self.player_seek_drag,
                                        dark,
                                    );
                                }
                                DetailTab::Speed => render_speed_tab(ui, &self.speed_history, dark),
                                DetailTab::Logger => render_logger_tab(
                                    ui,
                                    &self.logs,
                                    primary_hash,
                                    &mut self.filter_logs_selected,
                                ),
                            });
                    });
            });

        if let Some(cmd) = peer_action {
            self.bridge.send_command(cmd);
        }
        if let Some(text) = copy_peer {
            ctx.copy_text(text);
        }
        if let Some(snap) = edit_trackers_for {
            self.properties_dialog = Some(PropertiesDialog::from_snapshot(&snap, true));
        }
        if let Some((info_hash, file_index, mode)) = stream_file_req {
            if mode == StreamLaunchMode::OpenPlayer {
                self.detail_tab = DetailTab::Player;
                self.show_details = true;
            }
            self.request_start_stream(info_hash, file_index, mode, ctx);
        }
        if let Some(info_hash) = stop_stream_req {
            self.stop_stream_for(info_hash);
        }
        if let Some(action) = player_action {
            match action {
                PlayerTabAction::StartPrimary(snap) => {
                    self.trigger_stream_primary_for(&snap, StreamLaunchMode::OpenPlayer, ctx);
                }
                PlayerTabAction::LaunchPlayer {
                    info_hash,
                    url,
                    filename,
                } => {
                    self.launch_player_for_stream(info_hash, &url, &filename);
                }
                PlayerTabAction::FocusPlayer => {
                    self.bridge.send_player_command(MpvCommand::FocusWindow);
                }
                PlayerTabAction::CopyStreamUrl(url) => {
                    ctx.copy_text(url.clone());
                    self.push_log(
                        primary_hash,
                        format!("[stream] copied stream URL to clipboard: {url}"),
                    );
                }
                PlayerTabAction::StopStream(info_hash) => {
                    self.stop_stream_for(info_hash);
                }
                PlayerTabAction::Mpv(cmd) => {
                    self.bridge.send_player_command(cmd);
                    ctx.request_repaint();
                }
            }
        }
        if let Some(path) = open_file_req {
            if let Err(err) = self.bridge.open_file(&path) {
                self.push_log(primary_hash, format!("[files] {err}"));
            }
        }
        if let Some(path) = open_folder_req {
            if let Err(err) = self.bridge.open_in_folder(&path) {
                self.push_log(primary_hash, format!("[files] {err}"));
            }
        }
    }

    fn render_torrent_table(&mut self, ctx: &egui::Context) {
        let rows = self.filtered_sorted_torrents();
        let dark = self.dark_mode;

        egui::CentralPanel::default()
            .frame(theme::table_surface_frame(dark))
            .show(ctx, |ui| {
            let visible_cols = self.settings.visible_columns();
            let mut clicked_sort: Option<TorrentColumn> = None;
            let mut toggle_col: Option<TorrentColumn> = None;
            let mut reset_cols = false;
            let mut action_cmds: Vec<EngineCommand> = Vec::new();
            let mut queue_move_req: Option<(Vec<InfoHash>, isize)> = None;
            let mut open_folder_path: Option<PathBuf> = None;
            let mut set_location_for: Option<(InfoHash, PathBuf)> = None;
            let mut open_details_for: Option<InfoHash> = None;
            let mut open_properties_for: Option<TorrentSnapshot> = None;
            let mut request_remove: Option<Vec<(InfoHash, String)>> = None;
            let mut copy_hash: Option<String> = None;
            let mut copy_magnet_for: Option<InfoHash> = None;
            let mut save_torrent_for: Option<(InfoHash, String)> = None;
            let mut stream_req: Option<(InfoHash, usize, StreamLaunchMode)> = None;
            let mut queue_stream_req: Option<(TorrentSnapshot, StreamLaunchMode)> = None;
            let mut stop_stream_req: Option<InfoHash> = None;
            let visible_hashes: Vec<[u8; 20]> = rows.iter().map(|t| t.info_hash.0).collect();
            let mut new_selection = self.selection.clone();
            let mut row_clicked = false;
            let panel_rect = ui.max_rect();
            let panel_avail_w = ui.available_width();

            // Horizontal scrolling prevents clipping right-side columns on narrow windows,
            // while `Name` stretches dynamically to fill all available horizontal space.
            theme::table_surface_frame(dark).show(ui, |ui| {
                ui.set_min_width(panel_avail_w);
                egui::ScrollArea::horizontal()
                    .id_salt("torrent_table_hscroll")
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        ui.scope(|ui| {
                            theme::configure_table_visuals(ui, dark);
                            let table_clip_right = ui.clip_rect().right();
                            let cols_salt = table_columns_salt(&visible_cols);
                            let mut builder = TableBuilder::new(ui)
                                .id_salt((
                                    "torrent_table",
                                    cols_salt,
                                    self.table_reset_nonce,
                                ))
                                .auto_shrink([false, false])
                                .striped(true)
                                .resizable(true)
                                .cell_layout(Layout::left_to_right(Align::Center))
                                .sense(Sense::click());
                            for &col in &visible_cols {
                                builder = builder.column(torrent_table_column_spec(
                                    col,
                                    self.settings.ui_font_size,
                                ));
                            }
                            if (panel_avail_w - self.last_table_viewport_width).abs() > 1.0 {
                                builder.reset();
                                self.last_table_viewport_width = panel_avail_w;
                            }
                            builder
                                .header(
                                    theme::table_header_height(self.settings.ui_font_size),
                                    |mut header| {
                                    for (idx, &col) in visible_cols.iter().enumerate() {
                                        let title = col.header_label();
                                        let align = torrent_column_align(col);
                                        header.col(|ui| {
                                            ui.spacing_mut().button_padding.x = 2.0;
                                            let r = ui.max_rect();
                                            let cell_resp = ui.interact(
                                                r,
                                                ui.id().with(("torrent_hdr_ctx", col)),
                                                Sense::click(),
                                            );
                                            let is_sorted = self.sort_col == col;
                                            let sort_icon = if self.sort_asc {
                                                Icon::SortAsc
                                            } else {
                                                Icon::SortDesc
                                            };
                                            let label_resp = match align {
                                                TorrentColAlign::Center => {
                                                    ui.with_layout(
                                                        Layout::centered_and_justified(
                                                            Direction::LeftToRight,
                                                        ),
                                                        |ui| {
                                                            ui.selectable_label(
                                                                false,
                                                                RichText::new(title).strong(),
                                                            )
                                                        },
                                                    )
                                                    .inner
                                                }
                                                TorrentColAlign::Left => {
                                                    ui.horizontal(|ui| {
                                                        ui.add_space(theme::CELL_PAD_X - 2.0);
                                                        ui.spacing_mut().item_spacing.x = 3.0;
                                                        let resp = ui.selectable_label(
                                                            false,
                                                            RichText::new(title).strong(),
                                                        );
                                                        if is_sorted {
                                                            icons::inline_icon(
                                                                ui, sort_icon, 9.0, None,
                                                            );
                                                        }
                                                        resp
                                                    })
                                                    .inner
                                                }
                                                TorrentColAlign::Right => {
                                                    let left_pad = 2.0;
                                                    let right_pad = theme::CELL_PAD_X - 2.0;
                                                    let inner_w = (ui.available_width()
                                                        - left_pad
                                                        - right_pad)
                                                        .max(0.0);
                                                    ui.horizontal(|ui| {
                                                        ui.spacing_mut().item_spacing.x = 0.0;
                                                        ui.add_space(left_pad);
                                                        ui.allocate_ui_with_layout(
                                                            Vec2::new(
                                                                inner_w,
                                                                ui.available_height(),
                                                            ),
                                                            Layout::right_to_left(Align::Center),
                                                            |ui| {
                                                                ui.spacing_mut().item_spacing.x =
                                                                    3.0;
                                                                let resp = ui.selectable_label(
                                                                    false,
                                                                    RichText::new(title).strong(),
                                                                );
                                                                if is_sorted {
                                                                    icons::inline_icon(
                                                                        ui, sort_icon, 9.0, None,
                                                                    );
                                                                }
                                                                resp
                                                            },
                                                        )
                                                        .inner
                                                    })
                                                    .inner
                                                }
                                            };
                                            label_resp.context_menu(|ui| {
                                                render_column_visibility_menu(
                                                    ui,
                                                    &visible_cols,
                                                    &mut toggle_col,
                                                    &mut reset_cols,
                                                );
                                            });
                                            cell_resp.context_menu(|ui| {
                                                render_column_visibility_menu(
                                                    ui,
                                                    &visible_cols,
                                                    &mut toggle_col,
                                                    &mut reset_cols,
                                                );
                                            });
                                            paint_header_cell_bottom_border(
                                                ui,
                                                r,
                                                idx + 1 == visible_cols.len(),
                                                table_clip_right,
                                                dark,
                                            );
                                            if idx + 1 < visible_cols.len() {
                                                theme::paint_header_column_divider(
                                                    ui,
                                                    r,
                                                    col != TorrentColumn::Queue,
                                                    dark,
                                                );
                                            }
                                            if label_resp.clicked() || cell_resp.clicked() {
                                                clicked_sort = Some(col);
                                            }
                                        });
                                    }
                                })
                                .body(|mut body| {
                                    for t in &rows {
                                        let is_selected = new_selection.contains(t.info_hash);
                                        let is_primary =
                                            new_selection.primary_info_hash() == Some(t.info_hash);
                                        let q_num = if t.queue_position > 0 {
                                            t.queue_position
                                        } else {
                                            self.queue_index(t.info_hash)
                                        };
                                        let selected_size = selected_total_bytes(t);
                                        let remaining = selected_remaining_bytes(t);
                                        let (conn_seeds, swarm_seeds) = torrent_seed_counts(t);
                                        let (conn_peers, swarm_peers) = torrent_peer_counts(t);

                                        body.row(
                                            theme::table_row_height(self.settings.ui_font_size),
                                            |mut row| {
                                            let row_idx = row.index();
                                            let mut tail_ctx: Option<(egui::Painter, Vec2)> = None;
                                            row.set_selected(is_selected);

                                            for (col_idx, &col) in visible_cols.iter().enumerate() {
                                                row.col(|ui| {
                                                    match col {
                                                        TorrentColumn::Queue => {
                                                            theme::table_cell_center(
                                                                ui,
                                                                &q_num.to_string(),
                                                                is_selected,
                                                            );
                                                        }
                                                        TorrentColumn::Name => {
                                                            let is_queued = self
                                                                .pending_stream_torrents
                                                                .contains_key(&t.info_hash);
                                                            let badge = if t
                                                                .streaming_file_index
                                                                .is_some()
                                                            {
                                                                Some("Streaming")
                                                            } else if is_queued {
                                                                Some("Stream Queued")
                                                            } else {
                                                                None
                                                            };
                                                            let name_resp =
                                                                theme::table_cell_left_with_badge(
                                                                    ui,
                                                                    &t.name,
                                                                    badge,
                                                                    is_selected,
                                                                    dark,
                                                                );
                                                            if let Some(ref url) = t.stream_url {
                                                                name_resp.on_hover_text(format!(
                                                                    "Streaming: {url}"
                                                                ));
                                                            } else if is_queued {
                                                                name_resp.on_hover_text(
                                                                    "Auto-stream queued: will start once magnet metadata resolves",
                                                                );
                                                            }
                                                        }
                                                        TorrentColumn::Size => {
                                                            theme::table_cell_right(
                                                                ui,
                                                                &format_bytes(selected_size),
                                                                is_selected,
                                                            );
                                                        }
                                                        TorrentColumn::Status => {
                                                            ui.horizontal_centered(|ui| {
                                                                ui.spacing_mut().item_spacing.x =
                                                                    0.0;
                                                                ui.add_space(2.0);
                                                                paint_status_bar(
                                                                    ui,
                                                                    t.progress,
                                                                    t.status,
                                                                    is_selected,
                                                                    dark,
                                                                );
                                                            });
                                                        }
                                                        TorrentColumn::Seeds => {
                                                            theme::table_cell_right(
                                                                ui,
                                                                &format_swarm_count(
                                                                    conn_seeds,
                                                                    swarm_seeds,
                                                                ),
                                                                is_selected,
                                                            );
                                                        }
                                                        TorrentColumn::Peers => {
                                                            theme::table_cell_right(
                                                                ui,
                                                                &format_swarm_count(
                                                                    conn_peers,
                                                                    swarm_peers,
                                                                ),
                                                                is_selected,
                                                            );
                                                        }
                                                        TorrentColumn::DownSpeed => {
                                                            theme::table_cell_right(
                                                                ui,
                                                                &format_speed_or_empty(
                                                                    t.download_rate_bps,
                                                                ),
                                                                is_selected,
                                                            );
                                                        }
                                                        TorrentColumn::UpSpeed => {
                                                            theme::table_cell_right(
                                                                ui,
                                                                &format_speed_or_empty(
                                                                    t.upload_rate_bps,
                                                                ),
                                                                is_selected,
                                                            );
                                                        }
                                                        TorrentColumn::Eta => {
                                                            theme::table_cell_right(
                                                                ui,
                                                                &format_eta(
                                                                    remaining,
                                                                    t.download_rate_bps,
                                                                ),
                                                                is_selected,
                                                            );
                                                        }
                                                        TorrentColumn::Ratio => {
                                                            theme::table_cell_right(
                                                                ui,
                                                                &format_ratio(
                                                                    t.uploaded_bytes,
                                                                    t.downloaded_bytes,
                                                                ),
                                                                is_selected,
                                                            );
                                                        }
                                                        TorrentColumn::Downloaded => {
                                                            theme::table_cell_right(
                                                                ui,
                                                                &format_bytes(t.downloaded_bytes),
                                                                is_selected,
                                                            );
                                                        }
                                                        TorrentColumn::Uploaded => {
                                                            theme::table_cell_right(
                                                                ui,
                                                                &format_bytes(t.uploaded_bytes),
                                                                is_selected,
                                                            );
                                                        }
                                                        TorrentColumn::Remaining => {
                                                            theme::table_cell_right(
                                                                ui,
                                                                &format_bytes(remaining),
                                                                is_selected,
                                                            );
                                                        }
                                                        TorrentColumn::Label => {
                                                            theme::table_cell_left(
                                                                ui,
                                                                t.label.as_deref().unwrap_or(""),
                                                                is_selected,
                                                            );
                                                        }
                                                        TorrentColumn::Added => {
                                                            theme::table_cell_right(
                                                                ui,
                                                                &format_timestamp_opt(t.added_at),
                                                                is_selected,
                                                            );
                                                        }
                                                        TorrentColumn::CompletedOn => {
                                                            theme::table_cell_right(
                                                                ui,
                                                                &format_timestamp_opt(
                                                                    t.completed_at,
                                                                ),
                                                                is_selected,
                                                            );
                                                        }
                                                        TorrentColumn::SavePath => {
                                                            let path_str = t
                                                                .save_path
                                                                .to_string_lossy()
                                                                .into_owned();
                                                            theme::table_cell_left(
                                                                ui,
                                                                &path_str,
                                                                is_selected,
                                                            )
                                                            .on_hover_text(path_str);
                                                        }
                                                    }
                                                    if col_idx + 1 == visible_cols.len() {
                                                        let row_clip = ui.clip_rect().with_max_x(
                                                            table_clip_right
                                                                .max(ui.clip_rect().right()),
                                                        );
                                                        tail_ctx = Some((
                                                            ui.painter().with_clip_rect(row_clip),
                                                            ui.spacing().item_spacing,
                                                        ));
                                                    }
                                                });
                                            }

                                            let resp = row.response();
                                            if self.scroll_selected_into_view && is_primary {
                                                resp.scroll_to_me(Some(egui::Align::Center));
                                            }
                                            if let Some((tail_painter, item_spacing)) = tail_ctx {
                                                paint_row_tail_extension(
                                                    &tail_painter,
                                                    resp.rect,
                                                    item_spacing,
                                                    table_clip_right,
                                                    table_row_tail_fill(
                                                        is_selected,
                                                        resp.hovered(),
                                                        row_idx,
                                                        dark,
                                                    ),
                                                );
                                            }
                                            if resp.double_clicked() {
                                                new_selection.select_plain(t.info_hash.0);
                                                row_clicked = true;
                                                open_folder_path =
                                                    Some(t.destination_folder_candidate());
                                            } else if resp.clicked() {
                                                let modifiers = ctx.input(|i| i.modifiers);
                                                if modifiers.shift {
                                                    new_selection.select_range_shift(
                                                        t.info_hash.0,
                                                        &visible_hashes,
                                                    );
                                                } else if modifiers.command || modifiers.ctrl {
                                                    new_selection.toggle_ctrl(t.info_hash.0);
                                                } else {
                                                    new_selection.select_plain(t.info_hash.0);
                                                }
                                                row_clicked = true;
                                            } else if resp.secondary_clicked() {
                                                new_selection.handle_secondary_click(t.info_hash.0);
                                                row_clicked = true;
                                            }
                                            resp.context_menu(|ui| {
                                                // Keep selection intact while interacting with the context menu.
                                                row_clicked = true;
                                                let target_hashes: Vec<InfoHash> =
                                                    if new_selection.contains(t.info_hash)
                                                        && new_selection.len() > 1
                                                    {
                                                        new_selection.ordered_selected_info_hashes(
                                                            &self.ui.snapshot.torrents,
                                                        )
                                                    } else {
                                                        vec![t.info_hash]
                                                    };
                                                let batch_count = target_hashes.len();
                                                let batch_label = |base: &str| {
                                                    if batch_count > 1 {
                                                        format!("{base} ({batch_count})")
                                                    } else {
                                                        base.to_owned()
                                                    }
                                                };
                                                if ui
                                                    .button(batch_label("Start"))
                                                    .on_hover_text(
                                                        "Resume selected torrent(s) (Space toggles Pause / Resume)",
                                                    )
                                                    .clicked()
                                                {
                                                    for &h in &target_hashes {
                                                        action_cmds.push(EngineCommand::Resume(h));
                                                    }
                                                    ui.close_menu();
                                                }
                                                if ui
                                                    .button(batch_label("Pause"))
                                                    .on_hover_text(
                                                        "Pause selected torrent(s) (Space toggles Pause / Resume)",
                                                    )
                                                    .clicked()
                                                {
                                                    for &h in &target_hashes {
                                                        action_cmds.push(EngineCommand::Pause(h));
                                                    }
                                                    ui.close_menu();
                                                }
                                                if ui.button(batch_label("Stop")).clicked() {
                                                    for &h in &target_hashes {
                                                        action_cmds.push(EngineCommand::Stop(h));
                                                    }
                                                    ui.close_menu();
                                                }
                                                ui.separator();
                                                let has_metadata = t.status
                                                    != TorrentStatus::FetchingMetadata
                                                    && t.num_pieces > 0;
                                                let primary_media = if has_metadata {
                                                    primary_media_file_index(&t.files)
                                                } else {
                                                    None
                                                };
                                                let is_queued = self
                                                    .pending_stream_torrents
                                                    .contains_key(&t.info_hash);
                                                if let Some(media_idx) = primary_media {
                                                    if ui
                                                        .button("Stream Primary File")
                                                        .on_hover_text(
                                                            "Stream largest media file in configured media player",
                                                        )
                                                        .clicked()
                                                    {
                                                        stream_req = Some((
                                                            t.info_hash,
                                                            media_idx,
                                                            StreamLaunchMode::OpenPlayer,
                                                        ));
                                                        ui.close_menu();
                                                    }
                                                    if ui.button("Copy Stream URL").clicked() {
                                                        stream_req = Some((
                                                            t.info_hash,
                                                            media_idx,
                                                            StreamLaunchMode::CopyUrl,
                                                        ));
                                                        ui.close_menu();
                                                    }
                                                } else if !has_metadata {
                                                    if ui
                                                        .button("Stream Primary File (Queue)")
                                                        .on_hover_text(
                                                            "Auto-stream primary media file as soon as magnet metadata arrives",
                                                        )
                                                        .clicked()
                                                    {
                                                        queue_stream_req = Some((
                                                            t.clone(),
                                                            StreamLaunchMode::OpenPlayer,
                                                        ));
                                                        ui.close_menu();
                                                    }
                                                    if ui.button("Copy Stream URL (Queue)").clicked()
                                                    {
                                                        queue_stream_req = Some((
                                                            t.clone(),
                                                            StreamLaunchMode::CopyUrl,
                                                        ));
                                                        ui.close_menu();
                                                    }
                                                }
                                                let stop_label = if t.streaming_file_index.is_some() {
                                                    Some("Stop Streaming")
                                                } else if is_queued {
                                                    Some("Cancel Queued Stream")
                                                } else {
                                                    None
                                                };
                                                if let Some(label) = stop_label {
                                                    if ui.button(label).clicked() {
                                                        stop_stream_req = Some(t.info_hash);
                                                        ui.close_menu();
                                                    }
                                                }
                                                if primary_media.is_some()
                                                    || !has_metadata
                                                    || t.streaming_file_index.is_some()
                                                    || is_queued
                                                {
                                                    ui.separator();
                                                }
                                                if ui.button(batch_label("Update Tracker")).clicked()
                                                {
                                                    for &h in &target_hashes {
                                                        action_cmds.push(
                                                            EngineCommand::AnnounceAllTrackers(h),
                                                        );
                                                    }
                                                    ui.close_menu();
                                                }
                                                let any_has_metadata = target_hashes.iter().any(|&h| {
                                                    self.ui
                                                        .snapshot
                                                        .torrents
                                                        .iter()
                                                        .find(|s| s.info_hash == h)
                                                        .is_some_and(|s| {
                                                            s.status
                                                                != TorrentStatus::FetchingMetadata
                                                                && s.num_pieces > 0
                                                        })
                                                });
                                                if ui
                                                    .add_enabled(
                                                        any_has_metadata,
                                                        egui::Button::new(batch_label(
                                                            "Force Recheck",
                                                        )),
                                                    )
                                                    .clicked()
                                                {
                                                    for &h in &target_hashes {
                                                        let ready = self
                                                            .ui
                                                            .snapshot
                                                            .torrents
                                                            .iter()
                                                            .find(|s| s.info_hash == h)
                                                            .is_some_and(|s| {
                                                                s.status
                                                                    != TorrentStatus::FetchingMetadata
                                                                    && s.num_pieces > 0
                                                            });
                                                        if ready {
                                                            action_cmds.push(
                                                                EngineCommand::ForceRecheck(h),
                                                            );
                                                        }
                                                    }
                                                    ui.close_menu();
                                                }
                                                if ui.button("Move Location...").clicked() {
                                                    set_location_for =
                                                        Some((t.info_hash, t.save_dir.clone()));
                                                    ui.close_menu();
                                                }
                                                let mut seq = t.sequential_download;
                                                if ui
                                                    .checkbox(&mut seq, "Sequential download")
                                                    .changed()
                                                {
                                                    for &h in &target_hashes {
                                                        action_cmds.push(
                                                            EngineCommand::SetSequentialDownload {
                                                                info_hash: h,
                                                                enabled: seq,
                                                            },
                                                        );
                                                    }
                                                    ui.close_menu();
                                                }
                                                ui.menu_button(batch_label("Queue"), |ui| {
                                                    if ui.button("Move Up").clicked() {
                                                        queue_move_req =
                                                            Some((target_hashes.clone(), -1));
                                                        ui.close_menu();
                                                    }
                                                    if ui.button("Move Down").clicked() {
                                                        queue_move_req =
                                                            Some((target_hashes.clone(), 1));
                                                        ui.close_menu();
                                                    }
                                                });
                                                ui.separator();
                                                if ui.button("Open Destination Folder").clicked() {
                                                    open_folder_path =
                                                        Some(t.destination_folder_candidate());
                                                    ui.close_menu();
                                                }
                                                if ui.button("Torrent Details").clicked() {
                                                    open_details_for = Some(t.info_hash);
                                                    ui.close_menu();
                                                }
                                                ui.menu_button(batch_label("Priority"), |ui| {
                                                    for prio in [
                                                        TorrentPriority::High,
                                                        TorrentPriority::Normal,
                                                        TorrentPriority::Low,
                                                    ] {
                                                        let selected = t.priority == prio;
                                                        if ui
                                                            .selectable_label(
                                                                selected,
                                                                prio.as_str(),
                                                            )
                                                            .clicked()
                                                        {
                                                            for &h in &target_hashes {
                                                                action_cmds.push(
                                                                    EngineCommand::SetPriority {
                                                                        info_hash: h,
                                                                        priority: prio,
                                                                    },
                                                                );
                                                            }
                                                            ui.close_menu();
                                                        }
                                                    }
                                                });
                                                ui.menu_button(batch_label("Labels"), |ui| {
                                                    let is_none = t.label.is_none();
                                                    if ui
                                                        .selectable_label(is_none, "(None)")
                                                        .clicked()
                                                    {
                                                        for &h in &target_hashes {
                                                            action_cmds.push(
                                                                EngineCommand::SetLabel {
                                                                    info_hash: h,
                                                                    label: None,
                                                                },
                                                            );
                                                        }
                                                        ui.close_menu();
                                                    }
                                                    for lbl in &self.settings.labels {
                                                        let selected = t.label.as_deref()
                                                            == Some(lbl.as_str());
                                                        if ui
                                                            .selectable_label(selected, lbl)
                                                            .clicked()
                                                        {
                                                            for &h in &target_hashes {
                                                                action_cmds.push(
                                                                    EngineCommand::SetLabel {
                                                                        info_hash: h,
                                                                        label: Some(lbl.clone()),
                                                                    },
                                                                );
                                                            }
                                                            ui.close_menu();
                                                        }
                                                    }
                                                });
                                                ui.separator();
                                                let remove_label = if batch_count > 1 {
                                                    format!("Remove... ({batch_count}) (Delete)")
                                                } else {
                                                    "Remove... (Delete)".to_owned()
                                                };
                                                if ui
                                                    .button(remove_label)
                                                    .on_hover_text(
                                                        "Remove selected torrent(s) (Delete)",
                                                    )
                                                    .clicked()
                                                {
                                                    let items = target_hashes
                                                        .iter()
                                                        .map(|&h| {
                                                            let name = self
                                                                .ui
                                                                .snapshot
                                                                .torrents
                                                                .iter()
                                                                .find(|s| s.info_hash == h)
                                                                .map(|s| s.name.clone())
                                                                .unwrap_or_else(|| h.to_hex());
                                                            (h, name)
                                                        })
                                                        .collect();
                                                    request_remove = Some(items);
                                                    ui.close_menu();
                                                }
                                                ui.separator();
                                                if ui.button("Copy magnet link").clicked() {
                                                    copy_magnet_for = Some(t.info_hash);
                                                    ui.close_menu();
                                                }
                                                if ui
                                                    .add_enabled(
                                                        has_metadata,
                                                        egui::Button::new("Save .torrent file..."),
                                                    )
                                                    .clicked()
                                                {
                                                    save_torrent_for =
                                                        Some((t.info_hash, t.name.clone()));
                                                    ui.close_menu();
                                                }
                                                if ui.button("Copy Info-Hash").clicked() {
                                                    copy_hash = Some(t.info_hash.to_hex());
                                                    ui.close_menu();
                                                }
                                                if ui.button("Properties...").clicked() {
                                                    open_properties_for = Some(t.clone());
                                                    ui.close_menu();
                                                }
                                            });
                                        });
                                    }
                                });
                        });
                    });
            });

            self.scroll_selected_into_view = false;

            // Click empty space inside the torrent table area (below rows) to deselect.
            if !row_clicked && clicked_sort.is_none() && !self.has_open_modal() {
                let clicked_empty = ctx.input(|i| {
                    i.pointer.primary_clicked()
                        && i.pointer
                            .interact_pos()
                            .is_some_and(|p| panel_rect.contains(p))
                });
                if clicked_empty {
                    new_selection.clear();
                }
            }

            self.selection = new_selection;
            if let Some(col) = toggle_col {
                self.settings.toggle_column_visible(col);
                self.bridge
                    .send_command(EngineCommand::UpdateSettings(Box::new(
                        self.settings.clone(),
                    )));
            }
            if reset_cols {
                self.settings.reset_visible_columns();
                self.table_reset_nonce = self.table_reset_nonce.wrapping_add(1);
                self.bridge
                    .send_command(EngineCommand::UpdateSettings(Box::new(
                        self.settings.clone(),
                    )));
            }
            if let Some(col) = clicked_sort {
                if self.sort_col == col {
                    self.sort_asc = !self.sort_asc;
                } else {
                    self.sort_col = col;
                    self.sort_asc = true;
                }
            }
            for cmd in action_cmds {
                match &cmd {
                    EngineCommand::Pause(h) => self.stop_player_if_for(*h),
                    EngineCommand::Stop(h) => {
                        self.pending_stream_torrents.remove(h);
                        self.stop_player_if_for(*h);
                    }
                    _ => {}
                }
                self.bridge.send_command(cmd);
            }
            if let Some((hashes, delta)) = queue_move_req {
                self.move_hashes_in_queue(hashes, delta);
            }
            if let Some((hash, file_index, mode)) = stream_req {
                if mode == StreamLaunchMode::OpenPlayer {
                    self.detail_tab = DetailTab::Player;
                    self.show_details = true;
                }
                self.request_start_stream(hash, file_index, mode, ctx);
            }
            if let Some((snap, mode)) = queue_stream_req {
                self.trigger_stream_primary_for(&snap, mode, ctx);
            }
            if let Some(hash) = stop_stream_req {
                self.stop_stream_for(hash);
            }
            if let Some(rem_items) = request_remove {
                self.confirm_remove = Some(RemoveConfirmDialog::new(rem_items));
            }
            if let Some(snap) = open_properties_for {
                self.properties_dialog = Some(PropertiesDialog::from_snapshot(&snap, false));
            }
            if let Some(path) = open_folder_path {
                if let Err(err) = self.bridge.open_in_folder(&path) {
                    self.push_log(
                        self.selection.primary_info_hash(),
                        format!("[error] failed to open folder: {err}"),
                    );
                }
            }
            if let Some((hash, current_dir)) = set_location_for {
                let mut dlg = rfd::FileDialog::new().set_title("Move Torrent Location");
                if !current_dir.as_os_str().is_empty() {
                    dlg = dlg.set_directory(&current_dir);
                }
                if let Some(new_save_dir) = dlg.pick_folder() {
                    self.bridge.send_command(EngineCommand::SetLocation {
                        info_hash: hash,
                        new_save_dir,
                    });
                }
            }
            if let Some(hash) = open_details_for {
                self.selection.handle_secondary_click(hash.0);
                self.detail_tab = DetailTab::Info;
                self.show_details = true;
            }
            if let Some(hash) = copy_hash {
                ctx.copy_text(hash);
            }
            if let Some(hash) = copy_magnet_for {
                if let Some(uri) = self.bridge.torrent_magnet_uri(hash) {
                    ctx.copy_text(uri);
                }
            }
            if let Some((hash, name)) = save_torrent_for {
                if let Some(bytes) = self.bridge.export_torrent_bytes(hash) {
                    let default_file = format!("{}.torrent", sanitize_filename(&name));
                    if let Some(dest) = rfd::FileDialog::new()
                        .set_title("Save .torrent file")
                        .set_file_name(&default_file)
                        .add_filter("BitTorrent files", &["torrent"])
                        .save_file()
                    {
                        match self.bridge.write_file(&dest, &bytes) {
                            Ok(()) => self.push_log(
                                Some(hash),
                                format!("[export] saved .torrent to {}", dest.display()),
                            ),
                            Err(err) => self.push_log(
                                Some(hash),
                                format!("[error] failed to save .torrent: {err}"),
                            ),
                        }
                    }
                }
            }
        });
    }

    fn render_add_torrent_modal(&mut self, ctx: &egui::Context) {
        let Some(mut dialog) = self.add_dialog.take() else {
            return;
        };

        // Poll live BEP 10/9 metadata preview for magnet links.
        if let Some(ref rx) = dialog.metadata_rx {
            match rx.try_recv() {
                Ok(Ok((meta, info_bytes))) => {
                    dialog.files = match &meta.info.mode {
                        FileMode::SingleFile { length } => vec![DialogFileEntry {
                            name: meta.info.name.clone(),
                            path: meta.info.name.clone(),
                            size: *length,
                            selected: true,
                        }],
                        FileMode::MultiFile { files } => files
                            .iter()
                            .map(|f| DialogFileEntry {
                                name: f
                                    .path
                                    .last()
                                    .cloned()
                                    .unwrap_or_else(|| meta.info.name.clone()),
                                path: f.path.join("/"),
                                size: f.length,
                                selected: true,
                            })
                            .collect(),
                    };
                    dialog.total_size = Some(meta.total_length());
                    dialog.name = meta.info.name.clone();
                    dialog.comment = meta.comment.clone().unwrap_or_default();
                    dialog.creation_date = meta.creation_date;
                    dialog.resolved_meta = Some((meta, info_bytes));
                    dialog.metadata_rx = None;
                    dialog.metadata_status = None;
                }
                Ok(Err(err)) => {
                    dialog.metadata_rx = None;
                    dialog.metadata_status = Some(format!(
                        "Metadata preview unavailable ({err}); click OK to retry in background."
                    ));
                }
                Err(mpsc::TryRecvError::Empty) => {
                    ctx.request_repaint_after(Duration::from_millis(250));
                }
                Err(mpsc::TryRecvError::Disconnected) => {
                    dialog.metadata_rx = None;
                }
            }
        }

        let mut confirmed = false;
        let mut cancelled = false;
        let mut existing_action: Option<ExistingFilesAction> = None;
        let has_warning = self.existing_files_warning.is_some();
        let labels_list = self.settings.labels.clone();

        let font_size = clamp_ui_font_size(self.settings.ui_font_size);
        let scale = theme::font_scale(font_size);
        let vp_id = egui::ViewportId::from_hash_of("peercraft_add_torrent_viewport");
        let mut builder = egui::ViewportBuilder::default()
            .with_app_id(crate::APP_ID)
            .with_title("Add New Torrent")
            .with_inner_size(theme::scaled_modal_size(
                [600.0, 480.0],
                font_size,
                [900.0, 700.0],
            ))
            .with_min_inner_size(theme::scaled_modal_size(
                [480.0, 380.0],
                font_size,
                [680.0, 520.0],
            ));
        if let Some(icon) = crate::shared_window_icon() {
            builder = builder.with_icon(icon);
        }

        let dark = self.dark_mode;
        ctx.show_viewport_immediate(vp_id, builder, |vp_ctx, _class| {
            if vp_ctx.input(|i| i.viewport().close_requested())
                || (!has_warning
                    && vp_ctx
                        .input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Escape)))
            {
                cancelled = true;
            }

            egui::TopBottomPanel::bottom("add_torrent_footer")
                .exact_height((theme::table_row_height(font_size) + 16.0).max(40.0))
                .frame(theme::modal_footer_frame(dark))
                .show(vp_ctx, |ui| {
                    theme::paint_top_hairline(ui, dark);
                    ui.add_enabled_ui(!has_warning, |ui| {
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            ui.spacing_mut().item_spacing.x = 6.0;
                            if ui.add(theme::secondary_button("Cancel")).clicked() {
                                cancelled = true;
                            }
                            if ui
                                .add_enabled(
                                    dialog.parse_error.is_none(),
                                    theme::primary_button("OK"),
                                )
                                .clicked()
                            {
                                confirmed = true;
                            }
                        });
                    });
                });

            egui::CentralPanel::default()
                .frame(
                    Frame::NONE
                        .fill(theme::panel_bg(dark))
                        .inner_margin(Margin::same(10)),
                )
                .show(vp_ctx, |ui| {
                    if has_warning {
                        ui.disable();
                    }

                    theme::modal_header_banner(ui, "Add New Torrent", Some(&dialog.name));
                    ui.add_space(8.0);

                    egui::ScrollArea::vertical()
                        .id_salt("add_torrent_body_scroll")
                        .auto_shrink([false, false])
                        .show(ui, |ui| {
                            // Save As card
                            theme::modal_group_frame(dark).show(ui, |ui| {
                                ui.set_width(ui.available_width());
                                theme::modal_section_title(ui, "Save As", dark);
                                egui::Grid::new("add_torrent_save_grid")
                                    .num_columns(2)
                                    .min_col_width((82.0 * scale).round())
                                    .spacing([10.0, 6.0])
                                    .show(ui, |ui| {
                                        ui.label("Location:");
                                        ui.horizontal_wrapped(|ui| {
                                            ui.add(
                                                egui::TextEdit::singleline(&mut dialog.save_as)
                                                    .desired_width(
                                                        (ui.available_width() - 96.0 * scale)
                                                            .max(140.0),
                                                    ),
                                            );
                                            if ui.button("Browse...").clicked() {
                                                if let Some(folder) = rfd::FileDialog::new()
                                                    .set_title("Choose Download Folder")
                                                    .pick_folder()
                                                {
                                                    dialog.save_as =
                                                        folder.to_string_lossy().into_owned();
                                                }
                                            }
                                        });
                                        ui.end_row();

                                        ui.label("Label:");
                                        let selected_lbl = if dialog.label.is_empty() {
                                            "(None)".to_owned()
                                        } else {
                                            dialog.label.clone()
                                        };
                                        egui::ComboBox::from_id_salt("add_torrent_label")
                                            .width((180.0 * scale).min(ui.available_width()))
                                            .selected_text(selected_lbl)
                                            .show_ui(ui, |ui| {
                                                ui.selectable_value(
                                                    &mut dialog.label,
                                                    String::new(),
                                                    "(None)",
                                                );
                                                for lbl in &labels_list {
                                                    ui.selectable_value(
                                                        &mut dialog.label,
                                                        lbl.clone(),
                                                        lbl,
                                                    );
                                                }
                                            });
                                        ui.end_row();
                                    });
                            });

                            ui.add_space(8.0);

                            // Torrent Options card
                            theme::modal_group_frame(dark).show(ui, |ui| {
                                ui.set_width(ui.available_width());
                                ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Wrap);
                                theme::modal_section_title(ui, "Torrent Options", dark);
                                ui.horizontal_wrapped(|ui| {
                                    ui.spacing_mut().item_spacing.x = 14.0;
                                    ui.checkbox(&mut dialog.start_torrent, "Start torrent");
                                    ui.checkbox(&mut dialog.skip_hash_check, "Skip hash check");
                                    ui.checkbox(&mut dialog.add_to_top, "Add to top of queue");
                                });
                            });

                            ui.add_space(8.0);

                            // Torrent Contents card
                            theme::modal_group_frame(dark).show(ui, |ui| {
                                ui.set_width(ui.available_width());
                                theme::modal_section_title(ui, "Torrent Contents", dark);
                                if let Some(ref err) = dialog.parse_error {
                                    ui.colored_label(theme::STATUS_ERROR_FILL, err);
                                    ui.add_space(4.0);
                                }

                                egui::Grid::new("add_torrent_meta_grid")
                                    .num_columns(2)
                                    .min_col_width((82.0 * scale).round())
                                    .spacing([10.0, 4.0])
                                    .show(ui, |ui| {
                                        ui.label("Name:");
                                        ui.add(
                                            egui::Label::new(RichText::new(&dialog.name).strong())
                                                .wrap(),
                                        );
                                        ui.end_row();

                                        ui.label("Comment:");
                                        ui.add(
                                            egui::Label::new(if dialog.comment.is_empty() {
                                                "-"
                                            } else {
                                                &dialog.comment
                                            })
                                            .wrap(),
                                        );
                                        ui.end_row();

                                        ui.label("Size:");
                                        let size_text =
                                            dialog.total_size.map(format_bytes).unwrap_or_else(
                                                || "Unknown (fetching metadata...)".to_owned(),
                                            );
                                        ui.label(size_text);
                                        ui.end_row();

                                        ui.label("Date:");
                                        let date_text = dialog
                                            .creation_date
                                            .map(|ts| format!("Unix {ts}"))
                                            .unwrap_or_else(|| "-".to_owned());
                                        ui.label(date_text);
                                        ui.end_row();
                                    });

                                ui.add_space(4.0);
                                if let Some(ref status) = dialog.metadata_status {
                                    ui.add(
                                        egui::Label::new(
                                            RichText::new(status)
                                                .color(ui.visuals().weak_text_color()),
                                        )
                                        .wrap(),
                                    );
                                }
                                if !dialog.files.is_empty() {
                                    let selected_count =
                                        dialog.files.iter().filter(|f| f.selected).count();
                                    let selected_bytes: u64 = dialog
                                        .files
                                        .iter()
                                        .filter(|f| f.selected)
                                        .map(|f| f.size)
                                        .sum();
                                    ui.add_space(4.0);
                                    ui.label(
                                        RichText::new(format!(
                                            "{selected_count} of {} file{} selected ({})",
                                            dialog.files.len(),
                                            if dialog.files.len() == 1 { "" } else { "s" },
                                            format_bytes(selected_bytes),
                                        ))
                                        .small()
                                        .color(ui.visuals().weak_text_color()),
                                    );
                                    ui.add_space(4.0);
                                    theme::table_surface_frame(dark).show(ui, |ui| {
                                        let outer_avail_w = ui.available_width();
                                        dialog.file_cols.ensure_initialized(outer_avail_w, scale);
                                        let header_h = theme::table_header_height(font_size);
                                        let row_h = theme::table_row_height(font_size);
                                        let content_w =
                                            dialog.file_cols.total_width().max(outer_avail_w);

                                        egui::ScrollArea::horizontal()
                                            .id_salt("add_torrent_files_hscroll")
                                            .auto_shrink([false, true])
                                            .show(ui, |ui| {
                                                ui.spacing_mut().item_spacing.y = 0.0;

                                                // Sticky resizable header row with tri-state select-all checkbox.
                                                let (header_rect, _) = ui.allocate_exact_size(
                                                    Vec2::new(content_w, header_h),
                                                    Sense::hover(),
                                                );
                                                ui.painter().rect_filled(
                                                    header_rect,
                                                    CornerRadius::ZERO,
                                                    theme::panel_bg(dark),
                                                );
                                                ui.painter().hline(
                                                    header_rect.x_range(),
                                                    header_rect
                                                        .bottom()
                                                        .round_to_pixels(ui.pixels_per_point()),
                                                    theme::hairline_stroke(dark),
                                                );

                                                let x0 = header_rect.left();
                                                let x_name = x0 + ADD_FILE_CHECK_COL_W;
                                                let x_path = x_name + dialog.file_cols.name;
                                                let x_size = x_path + dialog.file_cols.path;
                                                let x_end = x_size + dialog.file_cols.size;

                                                // Header cell 0: tri-state select/deselect all checkbox.
                                                let sel_state =
                                                    files_selection_state(&dialog.files);
                                                let mut header_checked =
                                                    matches!(sel_state, FileSelectionState::All);
                                                let is_indeterminate = matches!(
                                                    sel_state,
                                                    FileSelectionState::Partial
                                                );
                                                let check_rect = Rect::from_min_max(
                                                    Pos2::new(x0, header_rect.top()),
                                                    Pos2::new(x_name, header_rect.bottom()),
                                                );
                                                let check_resp = ui
                                                    .scope_builder(
                                                        egui::UiBuilder::new()
                                                            .max_rect(check_rect)
                                                            .layout(Layout::centered_and_justified(
                                                                Direction::LeftToRight,
                                                            )),
                                                        |ui| {
                                                            ui.add(
                                                                egui::Checkbox::without_text(
                                                                    &mut header_checked,
                                                                )
                                                                .indeterminate(is_indeterminate),
                                                            )
                                                            .on_hover_text(
                                                                if matches!(
                                                                    sel_state,
                                                                    FileSelectionState::All
                                                                ) {
                                                                    "Deselect all files"
                                                                } else {
                                                                    "Select all files"
                                                                },
                                                            )
                                                        },
                                                    )
                                                    .inner;
                                                if check_resp.changed() {
                                                    let target = next_select_all_state(sel_state);
                                                    for f in &mut dialog.files {
                                                        f.selected = target;
                                                    }
                                                }

                                                // Static divider after checkbox column.
                                                ui.painter().vline(
                                                    x_name.round_to_pixels(ui.pixels_per_point()),
                                                    header_rect.y_range().shrink(3.0),
                                                    theme::hairline_stroke(dark),
                                                );

                                                // Header labels for Name, Path, Size (strictly clipped).
                                                for (label, left, right, right_align) in [
                                                    ("Name", x_name, x_path, false),
                                                    ("Path", x_path, x_size, false),
                                                    ("Size", x_size, x_end, true),
                                                ] {
                                                    let cell_rect = Rect::from_min_max(
                                                        Pos2::new(left, header_rect.top()),
                                                        Pos2::new(right, header_rect.bottom()),
                                                    );
                                                    let layout = if right_align {
                                                        Layout::right_to_left(Align::Center)
                                                    } else {
                                                        Layout::left_to_right(Align::Center)
                                                    };
                                                    ui.scope_builder(
                                                        egui::UiBuilder::new()
                                                            .max_rect(cell_rect)
                                                            .layout(layout),
                                                        |ui| {
                                                            ui.set_clip_rect(
                                                                cell_rect.intersect(ui.clip_rect()),
                                                            );
                                                            ui.add_space(theme::CELL_PAD_X);
                                                            ui.add(
                                                                egui::Label::new(
                                                                    RichText::new(label).strong(),
                                                                )
                                                                .selectable(false)
                                                                .truncate(),
                                                            );
                                                        },
                                                    );
                                                }

                                                // Draggable column resize handles at Name|Path, Path|Size, and Size right edge.
                                                for (handle_idx, handle_x) in
                                                    [(0usize, x_path), (1usize, x_size), (2usize, x_end)]
                                                {
                                                    let handle_rect = Rect::from_center_size(
                                                        Pos2::new(handle_x, header_rect.center().y),
                                                        Vec2::new(8.0, header_h),
                                                    );
                                                    let handle_id = ui
                                                        .id()
                                                        .with(("add_file_col_resize", handle_idx));
                                                    let resp = ui
                                                        .interact(
                                                            handle_rect,
                                                            handle_id,
                                                            Sense::drag(),
                                                        )
                                                        .on_hover_cursor(
                                                            CursorIcon::ResizeHorizontal,
                                                        );
                                                    let active = resp.dragged() || resp.hovered();
                                                    let stroke = if active {
                                                        Stroke::new(2.0_f32, theme::SELECTION_BG)
                                                    } else {
                                                        theme::hairline_stroke(dark)
                                                    };
                                                    ui.painter().vline(
                                                        handle_x
                                                            .round_to_pixels(ui.pixels_per_point()),
                                                        header_rect.y_range().shrink(2.0),
                                                        stroke,
                                                    );
                                                    if resp.dragged() {
                                                        let dx = resp.drag_delta().x;
                                                        match handle_idx {
                                                            0 => dialog.file_cols.resize_name(dx),
                                                            1 => dialog.file_cols.resize_path(dx),
                                                            _ => dialog.file_cols.resize_size(dx),
                                                        }
                                                    }
                                                }

                                                // Vertically scrollable striped file rows.
                                                egui::ScrollArea::vertical()
                                                    .id_salt("add_torrent_files_vscroll")
                                                    .min_scrolled_height((140.0 * scale).round())
                                                    .max_height((210.0 * scale).round())
                                                    .auto_shrink([false, false])
                                                    .show(ui, |ui| {
                                                        ui.spacing_mut().item_spacing.y = 0.0;
                                                        for (idx, f) in
                                                            dialog.files.iter_mut().enumerate()
                                                        {
                                                            let (row_rect, _) = ui
                                                                .allocate_exact_size(
                                                                    Vec2::new(content_w, row_h),
                                                                    Sense::hover(),
                                                                );
                                                            let hovered =
                                                                ui.rect_contains_pointer(row_rect);
                                                            let bg = if hovered {
                                                                theme::table_hover_bg(dark)
                                                            } else if idx % 2 == 0 {
                                                                theme::table_row_even(dark)
                                                            } else {
                                                                theme::table_row_odd(dark)
                                                            };
                                                            ui.painter().rect_filled(
                                                                row_rect,
                                                                CornerRadius::ZERO,
                                                                bg,
                                                            );

                                                            let rx0 = row_rect.left();
                                                            let rx_name =
                                                                rx0 + ADD_FILE_CHECK_COL_W;
                                                            let rx_path =
                                                                rx_name + dialog.file_cols.name;
                                                            let rx_size =
                                                                rx_path + dialog.file_cols.path;
                                                            let rx_end =
                                                                rx_size + dialog.file_cols.size;

                                                            let row_check_rect = Rect::from_min_max(
                                                                Pos2::new(rx0, row_rect.top()),
                                                                Pos2::new(
                                                                    rx_name,
                                                                    row_rect.bottom(),
                                                                ),
                                                            );
                                                            ui.scope_builder(
                                                                egui::UiBuilder::new()
                                                                    .max_rect(row_check_rect)
                                                                    .layout(
                                                                        Layout::centered_and_justified(
                                                                            Direction::LeftToRight,
                                                                        ),
                                                                    ),
                                                                |ui| {
                                                                    ui.add(
                                                                        egui::Checkbox::without_text(
                                                                            &mut f.selected,
                                                                        ),
                                                                    );
                                                                },
                                                            );

                                                            let name_rect = Rect::from_min_max(
                                                                Pos2::new(rx_name, row_rect.top()),
                                                                Pos2::new(
                                                                    rx_path,
                                                                    row_rect.bottom(),
                                                                ),
                                                            );
                                                            ui.scope_builder(
                                                                egui::UiBuilder::new()
                                                                    .max_rect(name_rect)
                                                                    .layout(Layout::left_to_right(
                                                                        Align::Center,
                                                                    )),
                                                                |ui| {
                                                                    ui.set_clip_rect(
                                                                        name_rect.intersect(
                                                                            ui.clip_rect(),
                                                                        ),
                                                                    );
                                                                    theme::table_cell_left(
                                                                        ui, &f.name, false,
                                                                    )
                                                                    .on_hover_text(&f.name);
                                                                },
                                                            );

                                                            let path_rect = Rect::from_min_max(
                                                                Pos2::new(rx_path, row_rect.top()),
                                                                Pos2::new(
                                                                    rx_size,
                                                                    row_rect.bottom(),
                                                                ),
                                                            );
                                                            ui.scope_builder(
                                                                egui::UiBuilder::new()
                                                                    .max_rect(path_rect)
                                                                    .layout(Layout::left_to_right(
                                                                        Align::Center,
                                                                    )),
                                                                |ui| {
                                                                    ui.set_clip_rect(
                                                                        path_rect.intersect(
                                                                            ui.clip_rect(),
                                                                        ),
                                                                    );
                                                                    theme::table_cell_left(
                                                                        ui, &f.path, false,
                                                                    )
                                                                    .on_hover_text(&f.path);
                                                                },
                                                            );

                                                            let size_rect = Rect::from_min_max(
                                                                Pos2::new(rx_size, row_rect.top()),
                                                                Pos2::new(
                                                                    rx_end,
                                                                    row_rect.bottom(),
                                                                ),
                                                            );
                                                            ui.scope_builder(
                                                                egui::UiBuilder::new()
                                                                    .max_rect(size_rect)
                                                                    .layout(Layout::left_to_right(
                                                                        Align::Center,
                                                                    )),
                                                                |ui| {
                                                                    ui.set_clip_rect(
                                                                        size_rect.intersect(
                                                                            ui.clip_rect(),
                                                                        ),
                                                                    );
                                                                    theme::table_cell_right(
                                                                        ui,
                                                                        &format_bytes(f.size),
                                                                        false,
                                                                    );
                                                                },
                                                            );
                                                        }
                                                        ui.add_space(6.0);
                                                    });
                                            });
                                    });
                                }
                            });
                        });
                });

            if let Some(ref existing_paths) = self.existing_files_warning {
                existing_action = render_existing_files_modal(vp_ctx, existing_paths);
            }
        });

        match existing_action {
            Some(ExistingFilesAction::Continue) => {
                self.existing_files_warning = None;
                self.submit_add_dialog(dialog);
            }
            Some(ExistingFilesAction::GoBack) => {
                self.existing_files_warning = None;
                self.add_dialog = Some(dialog);
            }
            None => {
                if confirmed {
                    let download_dir = PathBuf::from(dialog.save_as.trim());
                    let is_multi_file = match &dialog.resolved_meta {
                        Some((meta, _)) => matches!(meta.info.mode, FileMode::MultiFile { .. }),
                        None => {
                            dialog.files.len() > 1
                                || dialog
                                    .files
                                    .first()
                                    .is_some_and(|f| f.path != dialog.name && f.path.contains('/'))
                        }
                    };
                    let file_checks: Vec<(&str, bool)> = dialog
                        .files
                        .iter()
                        .map(|f| (f.path.as_str(), f.selected))
                        .collect();
                    let existing = find_existing_target_paths(
                        &download_dir,
                        &dialog.name,
                        is_multi_file,
                        &file_checks,
                    );
                    if existing.is_empty() {
                        self.submit_add_dialog(dialog);
                    } else {
                        self.add_dialog = Some(dialog);
                        self.existing_files_warning = Some(existing);
                    }
                } else if !cancelled {
                    self.add_dialog = Some(dialog);
                } else {
                    self.existing_files_warning = None;
                }
            }
        }
    }

    fn submit_add_dialog(&mut self, dialog: AddTorrentDialog) {
        let download_dir = PathBuf::from(dialog.save_as.trim());
        self.ui.default_download_dir = download_dir.clone();
        self.download_dir_input = dialog.save_as.clone();
        if dialog.add_to_top {
            if let Some(h) = dialog.info_hash {
                self.pending_top_hashes.push(h);
            }
        }
        let options = AddTorrentOptions {
            download_dir,
            start_torrent: dialog.start_torrent,
            skip_hash_check: dialog.skip_hash_check,
            add_to_top: dialog.add_to_top,
            label: if dialog.label.is_empty() {
                None
            } else {
                Some(dialog.label)
            },
            priority: TorrentPriority::Normal,
            selected_files: dialog.files.iter().map(|f| f.selected).collect(),
            sequential_download: false,
        };
        match (dialog.source, dialog.resolved_meta) {
            (AddSource::TorrentFile { path }, _) => {
                self.ui.add_torrent_configured(path, options);
            }
            (AddSource::Magnet { .. }, Some((meta, info_bytes))) => {
                // Reuse already-fetched BEP 9 metadata so download starts immediately!
                self.ui.add_resolved_torrent(meta, info_bytes, options);
            }
            (AddSource::Magnet { uri }, None) => {
                self.ui.add_magnet_configured(uri, options);
            }
        }
    }

    fn render_create_torrent_viewport(&mut self, ctx: &egui::Context) {
        let Some(mut dialog) = self.create_torrent_dialog.take() else {
            return;
        };

        // Poll background hashing job completion.
        let mut finished_ok = false;
        if let Some(job) = dialog.active_job.take() {
            match job.rx.try_recv() {
                Ok(Ok(_bytes)) => {
                    self.push_log(
                        None,
                        format!("[create] saved .torrent to {}", job.output_path.display()),
                    );
                    if job.start_seeding {
                        self.bridge
                            .send_command(EngineCommand::AddTorrentConfigured {
                                path: job.output_path,
                                options: AddTorrentOptions {
                                    download_dir: job.source_parent,
                                    start_torrent: true,
                                    skip_hash_check: false,
                                    ..AddTorrentOptions::default()
                                },
                            });
                    }
                    finished_ok = true;
                }
                Ok(Err(err)) => {
                    dialog.error_message = Some(err);
                }
                Err(mpsc::TryRecvError::Empty) => {
                    ctx.request_repaint_after(Duration::from_millis(80));
                    dialog.active_job = Some(job);
                }
                Err(mpsc::TryRecvError::Disconnected) => {
                    dialog.error_message = Some("torrent creation worker exited".to_owned());
                }
            }
        }
        if finished_ok {
            return;
        }

        match render_create_torrent_modal(ctx, &mut dialog) {
            Some(CreateTorrentAction::StartCreate {
                options,
                output_path,
                source_parent,
                start_seeding,
            }) => {
                let bytes_done = Arc::new(AtomicU64::new(0));
                let bytes_total = Arc::new(AtomicU64::new(0));
                let cancel = Arc::new(AtomicBool::new(false));
                let rx = self.bridge.start_create_torrent(
                    *options,
                    output_path.clone(),
                    Arc::clone(&bytes_done),
                    Arc::clone(&bytes_total),
                    Arc::clone(&cancel),
                    ctx.clone(),
                );
                dialog.active_job = Some(CreateTorrentJob {
                    bytes_done,
                    bytes_total,
                    cancel,
                    output_path,
                    source_parent,
                    start_seeding,
                    rx,
                });
                self.create_torrent_dialog = Some(dialog);
            }
            Some(CreateTorrentAction::CancelJob) => {
                if let Some(ref job) = dialog.active_job {
                    job.cancel.store(true, Ordering::Relaxed);
                }
                self.create_torrent_dialog = Some(dialog);
            }
            Some(CreateTorrentAction::Close) => {}
            None => {
                self.create_torrent_dialog = Some(dialog);
            }
        }
    }

    fn render_confirm_remove_modal(&mut self, ctx: &egui::Context) {
        let Some(mut dialog) = self.confirm_remove.take() else {
            return;
        };

        match render_remove_confirm_modal(ctx, &mut dialog) {
            Some(RemoveConfirmAction::Cancel) => {}
            Some(RemoveConfirmAction::Confirm {
                items,
                delete_files,
            }) => {
                for info_hash in items {
                    self.ui.remove_torrent(info_hash, delete_files);
                }
            }
            None => {
                self.confirm_remove = Some(dialog);
            }
        }
    }

    fn render_label_modal(&mut self, ctx: &egui::Context) {
        let Some(mut modal) = self.label_modal.take() else {
            return;
        };
        let title = match modal.mode {
            LabelModalMode::Create => "Add Label",
            LabelModalMode::Rename { .. } => "Rename Label",
        };
        let mut keep_open = true;
        let mut confirmed = false;
        let mut cancelled = false;

        egui::Window::new(title)
            .title_bar(false)
            .anchor(egui::Align2::CENTER_CENTER, Vec2::ZERO)
            .collapsible(false)
            .resizable(false)
            .fixed_size(Vec2::new(340.0, 0.0))
            .open(&mut keep_open)
            .show(ctx, |ui| {
                theme::modal_header_banner(ui, title, None);
                ui.add_space(8.0);
                egui::Grid::new("label_modal_grid")
                    .num_columns(2)
                    .min_col_width(82.0)
                    .spacing([10.0, 6.0])
                    .show(ui, |ui| {
                        ui.label("Label name:");
                        ui.add(
                            egui::TextEdit::singleline(&mut modal.input)
                                .desired_width(f32::INFINITY),
                        );
                        ui.end_row();
                    });
                ui.add_space(10.0);
                ui.separator();
                ui.add_space(4.0);
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    ui.spacing_mut().item_spacing.x = 6.0;
                    if ui.add(theme::secondary_button("Cancel")).clicked() {
                        cancelled = true;
                    }
                    if ui.add(theme::primary_button("OK")).clicked() {
                        confirmed = true;
                    }
                });
            });

        if confirmed {
            let trimmed = modal.input.trim().to_owned();
            if !trimmed.is_empty() {
                match modal.mode {
                    LabelModalMode::Create => {
                        if !self.settings.labels.contains(&trimmed) {
                            self.settings.labels.push(trimmed);
                            self.bridge
                                .send_command(EngineCommand::UpdateSettings(Box::new(
                                    self.settings.clone(),
                                )));
                        }
                    }
                    LabelModalMode::Rename { old_name } => {
                        if let Some(slot) =
                            self.settings.labels.iter_mut().find(|l| **l == old_name)
                        {
                            *slot = trimmed.clone();
                        }
                        if self.selected_label.as_deref() == Some(old_name.as_str()) {
                            self.selected_label = Some(trimmed.clone());
                        }
                        let affected: Vec<InfoHash> = self
                            .ui
                            .snapshot
                            .torrents
                            .iter()
                            .filter(|t| t.label.as_deref() == Some(old_name.as_str()))
                            .map(|t| t.info_hash)
                            .collect();
                        for h in affected {
                            self.bridge.send_command(EngineCommand::SetLabel {
                                info_hash: h,
                                label: Some(trimmed.clone()),
                            });
                        }
                        self.bridge
                            .send_command(EngineCommand::UpdateSettings(Box::new(
                                self.settings.clone(),
                            )));
                    }
                }
            }
        } else if keep_open && !cancelled {
            self.label_modal = Some(modal);
        }
    }

    fn render_modals(&mut self, ctx: &egui::Context) {
        self.render_add_torrent_modal(ctx);
        self.render_create_torrent_viewport(ctx);
        self.render_confirm_remove_modal(ctx);
        self.render_label_modal(ctx);

        if let Some(cmd) = render_properties_modal(ctx, &mut self.properties_dialog) {
            self.bridge.send_command(cmd);
        }

        let prefs_outcome = render_preferences_modal(
            ctx,
            &mut self.show_preferences_modal,
            &mut self.prefs_tab,
            &mut self.settings,
            &self.ui.snapshot,
            &mut self.dark_mode,
            &mut self.download_dir_input,
        );
        if prefs_outcome.theme_changed {
            self.settings.dark_mode = self.dark_mode;
            self.apply_theme(ctx);
        }
        if prefs_outcome.reset_transfer_history {
            self.ui.snapshot.history_downloaded_bytes = 0;
            self.ui.snapshot.history_uploaded_bytes = 0;
            self.bridge
                .send_command(EngineCommand::ResetTransferHistory);
        }
        if prefs_outcome.saved {
            self.settings.transfer_history_days =
                clamp_transfer_history_days(self.settings.transfer_history_days);
            self.settings.ui_font_size = clamp_ui_font_size(self.settings.ui_font_size);
            self.settings.dark_mode = self.dark_mode;
            self.apply_theme(ctx);
            self.ui.default_download_dir = PathBuf::from(self.download_dir_input.trim());
            self.bridge
                .send_command(EngineCommand::UpdateSettings(Box::new(
                    self.settings.clone(),
                )));
        }

        let modal_scale = theme::font_scale(self.settings.ui_font_size);
        let max_modal_w = (ctx.screen_rect().width() - 32.0).max(340.0);

        if self.show_magnet_prompt {
            let mut open = true;
            let mut submit_magnet = false;
            let magnet_w = (480.0 * modal_scale).round().min(680.0).min(max_modal_w);
            egui::Window::new("Add Torrent from URL / Magnet")
                .title_bar(false)
                .anchor(egui::Align2::CENTER_CENTER, Vec2::ZERO)
                .collapsible(false)
                .resizable(false)
                .fixed_size(Vec2::new(magnet_w, 0.0))
                .open(&mut open)
                .show(ctx, |ui| {
                    theme::modal_header_banner(ui, "Add Torrent from URL / Magnet", None);
                    ui.add_space(8.0);
                    let input_id = egui::Id::new("add_magnet_uri_input");
                    egui::Grid::new("add_magnet_grid")
                        .num_columns(2)
                        .min_col_width(82.0)
                        .spacing([10.0, 6.0])
                        .show(ui, |ui| {
                            ui.label("Magnet URI:");
                            let resp = ui.add(
                                egui::TextEdit::singleline(&mut self.ui.magnet_input)
                                    .id(input_id)
                                    .hint_text("magnet:?xt=urn:btih:...")
                                    .desired_width(f32::INFINITY),
                            );
                            if self.focus_magnet_input {
                                resp.request_focus();
                                self.focus_magnet_input = false;
                            }
                            if resp.lost_focus()
                                && ui.input(|i| i.key_pressed(egui::Key::Enter))
                                && !self.ui.magnet_input.trim().is_empty()
                            {
                                submit_magnet = true;
                            }
                            let text_edit_id = resp.id;
                            resp.context_menu(|ui| {
                                let mut state = egui::TextEdit::load_state(ui.ctx(), text_edit_id)
                                    .unwrap_or_default();
                                let mut state_dirty = false;
                                let (sel_start, sel_end) = selected_char_bounds(
                                    &self.ui.magnet_input,
                                    state.cursor.char_range(),
                                );
                                let has_selection = sel_end > sel_start;

                                if ui
                                    .add_enabled(has_selection, egui::Button::new("Cut"))
                                    .clicked()
                                {
                                    let selected =
                                        slice_char_range(&self.ui.magnet_input, sel_start, sel_end);
                                    ui.ctx().copy_text(selected);
                                    let new_pos = splice_char_range(
                                        &mut self.ui.magnet_input,
                                        sel_start,
                                        sel_end,
                                        "",
                                    );
                                    state.cursor.set_char_range(Some(
                                        egui::text::CCursorRange::one(egui::text::CCursor::new(
                                            new_pos,
                                        )),
                                    ));
                                    state_dirty = true;
                                    resp.request_focus();
                                    ui.close_menu();
                                }
                                if ui
                                    .add_enabled(has_selection, egui::Button::new("Copy"))
                                    .clicked()
                                {
                                    let selected =
                                        slice_char_range(&self.ui.magnet_input, sel_start, sel_end);
                                    ui.ctx().copy_text(selected);
                                    resp.request_focus();
                                    ui.close_menu();
                                }
                                if ui.button("Paste").clicked() {
                                    if let Some(clip) = read_system_clipboard_text() {
                                        let sanitized = clip.replace(['\r', '\n'], "");
                                        let new_pos = splice_char_range(
                                            &mut self.ui.magnet_input,
                                            sel_start,
                                            sel_end,
                                            &sanitized,
                                        );
                                        state.cursor.set_char_range(Some(
                                            egui::text::CCursorRange::one(
                                                egui::text::CCursor::new(new_pos),
                                            ),
                                        ));
                                        state_dirty = true;
                                    }
                                    resp.request_focus();
                                    ui.close_menu();
                                }
                                ui.separator();
                                if ui
                                    .add_enabled(
                                        !self.ui.magnet_input.is_empty(),
                                        egui::Button::new("Select All"),
                                    )
                                    .clicked()
                                {
                                    let char_len = self.ui.magnet_input.chars().count();
                                    state.cursor.set_char_range(Some(
                                        egui::text::CCursorRange::two(
                                            egui::text::CCursor::new(0),
                                            egui::text::CCursor::new(char_len),
                                        ),
                                    ));
                                    state_dirty = true;
                                    resp.request_focus();
                                    ui.close_menu();
                                }
                                if state_dirty {
                                    state.store(ui.ctx(), text_edit_id);
                                }
                            });
                            ui.end_row();
                        });
                    ui.add_space(10.0);
                    ui.separator();
                    ui.add_space(4.0);
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        ui.spacing_mut().item_spacing.x = 6.0;
                        if ui.add(theme::secondary_button("Cancel")).clicked() {
                            self.show_magnet_prompt = false;
                            self.focus_magnet_input = false;
                        }
                        let can_submit = !self.ui.magnet_input.trim().is_empty();
                        if ui
                            .add_enabled(can_submit, theme::primary_button("Add"))
                            .clicked()
                        {
                            submit_magnet = true;
                        }
                    });
                });
            if submit_magnet {
                let uri = self.ui.magnet_input.trim().to_owned();
                if !uri.is_empty() {
                    self.ui.magnet_input.clear();
                    self.show_magnet_prompt = false;
                    self.focus_magnet_input = false;
                    self.open_add_dialog_for_magnet(uri);
                }
            }
            if !open {
                self.show_magnet_prompt = false;
                self.focus_magnet_input = false;
            }
        }

        if self.show_about_modal {
            if self.about_icon_texture.is_none() {
                if let Some(color_image) = crate::app_icon_color_image() {
                    let handle = ctx.load_texture(
                        "peercraft_about_icon",
                        color_image,
                        egui::TextureOptions::LINEAR,
                    );
                    self.about_icon_texture = Some(handle);
                }
            }
            if ctx.input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Escape)) {
                self.show_about_modal = false;
            }
        }

        if self.show_about_modal {
            let mut open = true;
            let about_w = (360.0 * modal_scale)
                .round()
                .clamp(340.0, 480.0)
                .min(max_modal_w);
            let icon_sz = (88.0 * modal_scale).round().clamp(80.0, 96.0);
            let about_icon = self.about_icon_texture.as_ref().map(|t| t.id());
            egui::Window::new("About PeerCraft")
                .title_bar(false)
                .anchor(egui::Align2::CENTER_CENTER, Vec2::ZERO)
                .collapsible(false)
                .resizable(false)
                .fixed_size(Vec2::new(about_w, 0.0))
                .open(&mut open)
                .show(ctx, |ui| {
                    ui.set_width(ui.available_width());
                    let body_sz = theme::body_font_size(ui);
                    ui.vertical_centered(|ui| {
                        ui.add_space(10.0);
                        if let Some(tex_id) = about_icon {
                            ui.add(
                                egui::Image::new((tex_id, Vec2::splat(icon_sz)))
                                    .fit_to_exact_size(Vec2::splat(icon_sz)),
                            );
                            ui.add_space(10.0);
                        }
                        ui.label(
                            RichText::new("PeerCraft")
                                .size((body_sz + 7.0).round())
                                .strong(),
                        );
                        ui.add_space(2.0);
                        ui.label(
                            RichText::new(concat!("Version ", env!("CARGO_PKG_VERSION")))
                                .color(ui.visuals().weak_text_color()),
                        );
                        ui.add_space(10.0);
                        ui.add(
                            egui::Label::new("Pure-Rust, engine-first desktop BitTorrent client.")
                                .wrap(),
                        );
                        ui.add_space(6.0);
                        ui.add(
                            egui::Label::new(
                                RichText::new("bt-core · bt-net · bt-storage · bt-engine · bt-ui")
                                    .small()
                                    .color(ui.visuals().weak_text_color()),
                            )
                            .wrap(),
                        );
                        ui.add_space(6.0);
                        ui.add(
                            egui::Label::new(
                                RichText::new("IP Geolocation by DB-IP (db-ip.com)")
                                    .small()
                                    .color(ui.visuals().weak_text_color()),
                            )
                            .wrap(),
                        );
                        ui.add_space(12.0);
                    });
                    ui.separator();
                    ui.add_space(6.0);
                    ui.vertical_centered(|ui| {
                        if ui
                            .add_sized(
                                [92.0, (body_sz + 12.0).round().max(26.0)],
                                theme::primary_button("Close"),
                            )
                            .clicked()
                        {
                            self.show_about_modal = false;
                        }
                    });
                    ui.add_space(2.0);
                });
            if !open {
                self.show_about_modal = false;
            }
        }

        if let Some(notice) = self.stream_player_notice.clone() {
            let mut open = true;
            let mut close_notice = false;
            let mut open_prefs = false;
            let mut copy_url = false;
            let notice_w = (480.0 * modal_scale).round().min(680.0).min(max_modal_w);
            egui::Window::new("Media Player Not Available")
                .title_bar(false)
                .anchor(egui::Align2::CENTER_CENTER, Vec2::ZERO)
                .collapsible(false)
                .resizable(false)
                .fixed_size(Vec2::new(notice_w, 0.0))
                .open(&mut open)
                .show(ctx, |ui| {
                    theme::modal_header_banner(
                        ui,
                        "Media Player Not Available",
                        Some(&notice.filename),
                    );
                    ui.add_space(8.0);
                    ui.label(&notice.message);
                    ui.add_space(8.0);
                    ui.label(RichText::new("Local stream URL:").strong());
                    let mut url_buf = notice.url.clone();
                    ui.add(
                        egui::TextEdit::singleline(&mut url_buf)
                            .font(egui::TextStyle::Monospace)
                            .desired_width(f32::INFINITY)
                            .interactive(true),
                    );
                    ui.add_space(10.0);
                    ui.separator();
                    ui.add_space(4.0);
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        ui.spacing_mut().item_spacing.x = 6.0;
                        if ui.add(theme::secondary_button("Close")).clicked() {
                            close_notice = true;
                        }
                        if ui.add(theme::secondary_button("Preferences...")).clicked() {
                            open_prefs = true;
                            close_notice = true;
                        }
                        if ui.add(theme::primary_button("Copy Stream URL")).clicked() {
                            copy_url = true;
                        }
                    });
                });
            if copy_url {
                ctx.copy_text(notice.url.clone());
                self.push_log(
                    None,
                    format!("[stream] copied stream URL to clipboard: {}", notice.url),
                );
            }
            if open_prefs {
                self.prefs_tab = PrefsTab::General;
                self.open_preferences_modal(ctx);
            }
            if !open || close_notice {
                self.stream_player_notice = None;
            }
        }
    }

    fn has_open_modal(&self) -> bool {
        self.stream_player_notice.is_some()
            || self.existing_files_warning.is_some()
            || self.confirm_remove.is_some()
            || self.label_modal.is_some()
            || self.add_dialog.is_some()
            || self.create_torrent_dialog.is_some()
            || self.properties_dialog.is_some()
            || self.show_magnet_prompt
            || self.show_preferences_modal
            || self.show_about_modal
    }

    /// Closes the topmost open modal or dialog and returns `true` if one was closed.
    fn close_topmost_modal(&mut self) -> bool {
        if self.stream_player_notice.take().is_some() {
            return true;
        }
        if self.existing_files_warning.take().is_some() {
            return true;
        }
        if self.confirm_remove.take().is_some() {
            return true;
        }
        if self.label_modal.take().is_some() {
            return true;
        }
        if self.show_magnet_prompt {
            self.show_magnet_prompt = false;
            self.focus_magnet_input = false;
            return true;
        }
        if self.show_about_modal {
            self.show_about_modal = false;
            return true;
        }
        if self.properties_dialog.take().is_some() {
            return true;
        }
        if self.show_preferences_modal {
            self.show_preferences_modal = false;
            return true;
        }
        if self.add_dialog.take().is_some() {
            return true;
        }
        if let Some(ref mut dialog) = self.create_torrent_dialog {
            if let Some(ref job) = dialog.active_job {
                job.cancel.store(true, Ordering::Relaxed);
                return true;
            }
        }
        self.create_torrent_dialog.take().is_some()
    }

    fn request_remove_selected(&mut self) {
        let items: Vec<(InfoHash, String)> = self
            .selected_info_hashes()
            .into_iter()
            .map(|h| {
                let name = self
                    .ui
                    .snapshot
                    .torrents
                    .iter()
                    .find(|t| t.info_hash == h)
                    .map(|t| t.name.clone())
                    .unwrap_or_else(|| h.to_hex());
                (h, name)
            })
            .collect();
        if !items.is_empty() {
            self.confirm_remove = Some(RemoveConfirmDialog::new(items));
        }
    }

    fn toggle_pause_resume_selected(&mut self) {
        let hashes = self.selected_info_hashes();
        if hashes.is_empty() {
            return;
        }
        let any_active = hashes.iter().any(|&h| {
            self.ui
                .snapshot
                .torrents
                .iter()
                .find(|t| t.info_hash == h)
                .is_some_and(|t| should_pause_on_toggle(t.status))
        });
        for h in hashes {
            if any_active {
                self.stop_player_if_for(h);
                self.ui.pause_torrent(h);
            } else {
                self.ui.resume_torrent(h);
            }
        }
    }

    fn handle_keyboard_shortcuts(&mut self, ctx: &egui::Context) {
        // Escape closes the topmost open modal first; otherwise clears/unfocuses the search filter.
        if self.has_open_modal() {
            if ctx.input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Escape)) {
                self.close_topmost_modal();
            }
            return;
        }

        let search_id = egui::Id::new(SEARCH_FILTER_ID);
        let search_focused = ctx.memory(|m| m.has_focus(search_id));
        if (search_focused || !self.search_query.is_empty())
            && ctx.input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Escape))
        {
            self.search_query.clear();
            if search_focused {
                ctx.memory_mut(|m| m.surrender_focus(search_id));
            }
            return;
        }

        // Command/Ctrl shortcuts when no modal is open.
        if ctx.input_mut(|i| i.consume_key(egui::Modifiers::COMMAND, egui::Key::F)) {
            self.show_toolbar = true;
            self.focus_search_requested = true;
            return;
        }
        if ctx.input_mut(|i| i.consume_key(egui::Modifiers::COMMAND, egui::Key::O)) {
            self.open_torrent_file_dialog();
            return;
        }
        if ctx.input_mut(|i| i.consume_key(egui::Modifiers::COMMAND, egui::Key::M)) {
            self.open_magnet_prompt();
            return;
        }
        if ctx.input_mut(|i| i.consume_key(egui::Modifiers::COMMAND, egui::Key::Comma)) {
            self.open_preferences_modal(ctx);
            return;
        }

        // List selection & bare-key shortcuts are strictly gated when any widget wants keyboard input.
        if ctx.wants_keyboard_input() {
            return;
        }

        if ctx.input_mut(|i| i.consume_key(egui::Modifiers::COMMAND, egui::Key::A)) {
            let visible_hashes: Vec<[u8; 20]> = self
                .filtered_sorted_torrents()
                .iter()
                .map(|t| t.info_hash.0)
                .collect();
            self.selection.select_all(&visible_hashes);
            return;
        }

        if ctx.input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Slash)) {
            // Prevent the accompanying Text("/") event from leaking into the search TextEdit.
            ctx.input_mut(|i| {
                i.events
                    .retain(|ev| !matches!(ev, egui::Event::Text(text) if text == "/"));
            });
            self.show_toolbar = true;
            self.focus_search_requested = true;
            return;
        }

        let nav_action = ctx.input_mut(|i| {
            if i.consume_key(egui::Modifiers::NONE, egui::Key::ArrowDown) {
                Some(SelectionNav::Delta(1))
            } else if i.consume_key(egui::Modifiers::NONE, egui::Key::ArrowUp) {
                Some(SelectionNav::Delta(-1))
            } else if i.consume_key(egui::Modifiers::NONE, egui::Key::Home) {
                Some(SelectionNav::Home)
            } else if i.consume_key(egui::Modifiers::NONE, egui::Key::End) {
                Some(SelectionNav::End)
            } else {
                None
            }
        });
        if let Some(nav) = nav_action {
            let visible_hashes: Vec<InfoHash> = self
                .filtered_sorted_torrents()
                .iter()
                .map(|t| t.info_hash)
                .collect();
            let current_primary = self.selection.primary_info_hash();
            let next = apply_selection_nav(current_primary, &visible_hashes, nav);
            match next {
                Some(h) => {
                    self.selection.select_plain(h.0);
                    self.scroll_selected_into_view = true;
                }
                None => self.selection.clear(),
            }
            return;
        }

        if ctx.input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Space)) {
            self.toggle_pause_resume_selected();
            return;
        }

        if !self.selection.is_empty()
            && ctx.input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Delete))
        {
            self.request_remove_selected();
        }
    }
}

impl eframe::App for PeercraftApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        if let Ok(mut guard) = self.tray_repaint_ctx.lock() {
            *guard = Some(ctx.clone());
        }
        // On pure Wayland (no DISPLAY) where hide_to_tray uses Minimized(true), sync `window_hidden`
        // if the user unminimizes directly from the taskbar.
        if self.window_hidden
            && Self::uses_minimize_for_tray_hide()
            && self
                .hidden_since
                .is_some_and(|t| t.elapsed() >= Duration::from_millis(300))
            && ctx.input(|i| i.viewport().minimized) == Some(false)
        {
            self.window_hidden = false;
            self.hidden_since = None;
            if let Some(ref mut tray) = self.tray {
                tray.set_window_hidden(false);
            }
        }

        if self.applied_font_family != self.settings.ui_font_family
            && theme::try_discovered_system_fonts().is_some()
        {
            self.apply_theme(ctx);
        }

        self.sync_engine();
        self.process_pending_magnet_streams(ctx);
        self.drain_launch_inputs(ctx);
        self.drain_tray_commands(ctx);
        self.drain_stream_requests(ctx);
        self.player_state = self.bridge.player_ipc_state();
        self.sync_mpv_buffering_overlay();
        self.update_tray_tooltip();

        let external_quit = self.external_shutdown.load(Ordering::Acquire);
        if external_quit && !self.quitting {
            self.request_quit(ctx);
        }
        if ctx.input_mut(|i| i.consume_key(egui::Modifiers::COMMAND, egui::Key::Q)) {
            self.request_quit(ctx);
        }
        if ctx.input(|i| i.viewport().close_requested()) {
            let tray_available = self.tray.as_ref().is_some_and(TrayController::is_running);
            if !self.quitting && !external_quit && self.settings.close_to_tray && tray_available {
                ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
                self.hide_to_tray(ctx);
            } else if !self.quitting {
                self.quitting = true;
                self.bridge.stop_player_session();
                if let Some(ref tray) = self.tray {
                    tray.shutdown();
                }
                self.bridge.send_command(EngineCommand::Shutdown);
            }
        }

        self.handle_keyboard_shortcuts(ctx);
        self.render_menu_bar(ctx);
        self.render_toolbar(ctx);
        self.render_status_bar(ctx);
        self.render_detail_pane(ctx);
        self.render_sidebar(ctx);
        self.render_torrent_table(ctx);
        self.render_modals(ctx);
        self.handle_dropped_files(ctx);

        self.flush_commands();
        let repaint_ms = if !self.pending_stream_requests.is_empty() {
            50
        } else if self.is_active_stream_buffering() || self.has_checking_torrents() {
            100
        } else if self
            .player_state
            .as_ref()
            .is_some_and(|p| (p.connected || p.connecting) && !p.exited)
        {
            200
        } else if self.has_active_torrents() {
            500
        } else {
            1000
        };
        ctx.request_repaint_after(Duration::from_millis(repaint_ms));
    }

    fn on_exit(&mut self, _gl: Option<&eframe::glow::Context>) {
        self.bridge.stop_player_session();
        if !self.quitting {
            self.quitting = true;
            if let Some(ref tray) = self.tray {
                tray.shutdown();
            }
            self.bridge.send_command(EngineCommand::Shutdown);
        }
    }
}

/// Multi-selection state for the main torrent list (`Click`, `Ctrl+Click`, `Shift+Click`, `Ctrl+A`).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct TorrentSelection {
    selected_hashes: HashSet<[u8; 20]>,
    primary_selected: Option<[u8; 20]>,
    selection_anchor: Option<[u8; 20]>,
}

impl TorrentSelection {
    fn clear(&mut self) {
        self.selected_hashes.clear();
        self.primary_selected = None;
        self.selection_anchor = None;
    }

    fn is_empty(&self) -> bool {
        self.selected_hashes.is_empty()
    }

    fn len(&self) -> usize {
        self.selected_hashes.len()
    }

    fn contains(&self, hash: InfoHash) -> bool {
        self.selected_hashes.contains(&hash.0)
    }

    fn primary_info_hash(&self) -> Option<InfoHash> {
        self.primary_selected.map(InfoHash::new)
    }

    /// Plain click: clear existing selection and select only `hash`.
    fn select_plain(&mut self, hash: [u8; 20]) {
        self.selected_hashes.clear();
        self.selected_hashes.insert(hash);
        self.primary_selected = Some(hash);
        self.selection_anchor = Some(hash);
    }

    /// `Ctrl+Click` / `Cmd+Click`: toggle `hash` in `selected_hashes` and update primary/anchor.
    fn toggle_ctrl(&mut self, hash: [u8; 20]) {
        if self.selected_hashes.remove(&hash) {
            if self.primary_selected == Some(hash) {
                self.primary_selected = self.selected_hashes.iter().copied().next();
            }
            if self.selection_anchor == Some(hash) {
                self.selection_anchor = self.primary_selected;
            }
        } else {
            self.selected_hashes.insert(hash);
            self.primary_selected = Some(hash);
            self.selection_anchor = Some(hash);
        }
    }

    /// `Shift+Click`: select the contiguous range between `selection_anchor` and `clicked`
    /// in the currently filtered and sorted `visible_order`.
    fn select_range_shift(&mut self, clicked: [u8; 20], visible_order: &[[u8; 20]]) {
        let clicked_idx = visible_order.iter().position(|&h| h == clicked);
        let anchor_idx = self
            .selection_anchor
            .and_then(|anchor| visible_order.iter().position(|&h| h == anchor));
        if let (Some(a), Some(b)) = (anchor_idx, clicked_idx) {
            let (start, end) = if a <= b { (a, b) } else { (b, a) };
            self.selected_hashes.clear();
            for &h in &visible_order[start..=end] {
                self.selected_hashes.insert(h);
            }
            self.primary_selected = Some(clicked);
        } else {
            self.select_plain(clicked);
        }
    }

    /// `Ctrl+A`: select all torrents in `visible_order`.
    fn select_all(&mut self, visible_order: &[[u8; 20]]) {
        self.selected_hashes.clear();
        for &h in visible_order {
            self.selected_hashes.insert(h);
        }
        if visible_order.is_empty() {
            self.primary_selected = None;
            self.selection_anchor = None;
        } else {
            if self
                .primary_selected
                .is_none_or(|h| !self.selected_hashes.contains(&h))
            {
                self.primary_selected = visible_order.first().copied();
            }
            if self
                .selection_anchor
                .is_none_or(|h| !self.selected_hashes.contains(&h))
            {
                self.selection_anchor = visible_order.first().copied();
            }
        }
    }

    /// Right-click: preserve multi-selection if `clicked` is already selected (updating primary);
    /// otherwise switch selection to only `clicked`.
    fn handle_secondary_click(&mut self, clicked: [u8; 20]) {
        if self.selected_hashes.contains(&clicked) {
            self.primary_selected = Some(clicked);
        } else {
            self.select_plain(clicked);
        }
    }

    /// Drops hashes that no longer exist in the engine snapshot and repairs primary/anchor.
    fn prune(&mut self, live: &HashSet<[u8; 20]>) {
        self.selected_hashes.retain(|h| live.contains(h));
        if self
            .primary_selected
            .is_some_and(|h| !self.selected_hashes.contains(&h))
        {
            self.primary_selected = self.selected_hashes.iter().copied().next();
        }
        if self
            .selection_anchor
            .is_some_and(|h| !self.selected_hashes.contains(&h))
        {
            self.selection_anchor = self.primary_selected;
        }
    }

    /// Returns all selected hashes ordered consistently with `torrents`.
    fn ordered_selected_info_hashes(&self, torrents: &[TorrentSnapshot]) -> Vec<InfoHash> {
        if self.selected_hashes.is_empty() {
            return Vec::new();
        }
        torrents
            .iter()
            .filter(|t| self.selected_hashes.contains(&t.info_hash.0))
            .map(|t| t.info_hash)
            .collect()
    }
}

fn char_idx_to_byte_idx(s: &str, char_idx: usize) -> usize {
    s.char_indices()
        .nth(char_idx)
        .map_or(s.len(), |(byte_idx, _)| byte_idx)
}

fn selected_char_bounds(text: &str, range: Option<egui::text::CCursorRange>) -> (usize, usize) {
    let char_len = text.chars().count();
    match range {
        Some(r) => {
            let start = r.primary.index.min(r.secondary.index).min(char_len);
            let end = r.primary.index.max(r.secondary.index).min(char_len);
            (start, end)
        }
        None => (char_len, char_len),
    }
}

fn slice_char_range(text: &str, start_char: usize, end_char: usize) -> String {
    let char_len = text.chars().count();
    let start = start_char.min(char_len);
    let end = end_char.clamp(start, char_len);
    let start_byte = char_idx_to_byte_idx(text, start);
    let end_byte = char_idx_to_byte_idx(text, end);
    text[start_byte..end_byte].to_owned()
}

fn splice_char_range(
    text: &mut String,
    start_char: usize,
    end_char: usize,
    replacement: &str,
) -> usize {
    let char_len = text.chars().count();
    let start = start_char.min(char_len);
    let end = end_char.clamp(start, char_len);
    let start_byte = char_idx_to_byte_idx(text, start);
    let end_byte = char_idx_to_byte_idx(text, end);
    text.replace_range(start_byte..end_byte, replacement);
    start + replacement.chars().count()
}

fn run_clipboard_reader(program: &str, args: &[&str]) -> Option<String> {
    let output = Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    String::from_utf8(output.stdout).ok()
}

/// Reads plain text from the OS clipboard using native platform utilities (no extra dependencies).
fn read_system_clipboard_text() -> Option<String> {
    #[cfg(target_os = "linux")]
    {
        let candidates: &[(&str, &[&str])] = if std::env::var_os("WAYLAND_DISPLAY").is_some() {
            &[
                ("wl-paste", &["--no-newline"]),
                ("xclip", &["-o", "-selection", "clipboard"]),
                ("xsel", &["--clipboard", "--output"]),
            ]
        } else {
            &[
                ("xclip", &["-o", "-selection", "clipboard"]),
                ("xsel", &["--clipboard", "--output"]),
                ("wl-paste", &["--no-newline"]),
            ]
        };
        for &(prog, args) in candidates {
            if let Some(text) = run_clipboard_reader(prog, args) {
                return Some(text);
            }
        }
        None
    }
    #[cfg(target_os = "macos")]
    {
        run_clipboard_reader("pbpaste", &[])
    }
    #[cfg(target_os = "windows")]
    {
        run_clipboard_reader("powershell", &["-NoProfile", "-Command", "Get-Clipboard"])
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        None
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SelectionNav {
    Delta(isize),
    Home,
    End,
}

/// Steps the selected torrent index by `delta` within the currently visible list.
///
/// - Returns `None` when `visible_hashes` is empty.
/// - When `current` is `None` or not present in `visible_hashes`, selects the first
///   item for `delta >= 0` and the last item for `delta < 0`.
/// - Clamps cleanly at the top (`0`) and bottom (`len - 1`) without wrapping or panicking.
fn step_selection(
    current: Option<InfoHash>,
    visible_hashes: &[InfoHash],
    delta: isize,
) -> Option<InfoHash> {
    if visible_hashes.is_empty() {
        return None;
    }
    let last = visible_hashes.len() - 1;
    let idx = match current.and_then(|h| visible_hashes.iter().position(|v| *v == h)) {
        Some(pos) => {
            if delta >= 0 {
                pos.saturating_add(delta as usize).min(last)
            } else {
                pos.saturating_sub(delta.unsigned_abs())
            }
        }
        None => {
            if delta < 0 {
                last
            } else {
                0
            }
        }
    };
    visible_hashes.get(idx).copied()
}

/// Applies keyboard list navigation (`ArrowUp`, `ArrowDown`, `Home`, `End`) over `visible_hashes`.
fn apply_selection_nav(
    current: Option<InfoHash>,
    visible_hashes: &[InfoHash],
    nav: SelectionNav,
) -> Option<InfoHash> {
    match nav {
        SelectionNav::Delta(delta) => step_selection(current, visible_hashes, delta),
        SelectionNav::Home => visible_hashes.first().copied(),
        SelectionNav::End => visible_hashes.last().copied(),
    }
}

/// Returns `true` when toggling a torrent with `Space` should pause it, or `false` to resume.
fn should_pause_on_toggle(status: TorrentStatus) -> bool {
    matches!(
        status,
        TorrentStatus::FetchingMetadata
            | TorrentStatus::Checking
            | TorrentStatus::Queued
            | TorrentStatus::Downloading
            | TorrentStatus::Seeding
    )
}

/// Returns `(connected_seeds, swarm_seeds)` for the main torrent table.
fn torrent_seed_counts(t: &TorrentSnapshot) -> (usize, usize) {
    let connected_seeds = t
        .peers
        .iter()
        .filter(|p| p.progress >= 1.0 - 1e-4)
        .count()
        .min(t.connected_peers);
    let tracker_max = t.trackers.iter().map(|tr| tr.seeds).max().unwrap_or(0);
    let swarm_seeds = t.seeds.max(tracker_max);
    (connected_seeds, swarm_seeds)
}

/// Returns `(connected_leechers, swarm_peers)` for the main torrent table.
fn torrent_peer_counts(t: &TorrentSnapshot) -> (usize, usize) {
    let (connected_seeds, _) = torrent_seed_counts(t);
    let connected_peers = t.connected_peers.saturating_sub(connected_seeds);
    let swarm_peers = t.trackers.iter().map(|tr| tr.peers).max().unwrap_or(0);
    (connected_peers, swarm_peers)
}

fn sanitize_filename(name: &str) -> String {
    let cleaned: String = name
        .trim()
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' | '\0' => '_',
            _ => c,
        })
        .collect();
    if cleaned.is_empty() {
        "torrent".to_owned()
    } else {
        cleaned
    }
}

fn matches_search_query(name: &str, label: Option<&str>, query: &str) -> bool {
    let needle = query.trim();
    if needle.is_empty() {
        return true;
    }
    let needle_lower = needle.to_lowercase();
    if name.to_lowercase().contains(&needle_lower) {
        return true;
    }
    label.is_some_and(|l| l.to_lowercase().contains(&needle_lower))
}

fn matches_category(t: &TorrentSnapshot, cat: SidebarCategory) -> bool {
    match cat {
        SidebarCategory::All => true,
        SidebarCategory::Downloading => {
            matches!(
                t.status,
                TorrentStatus::Downloading
                    | TorrentStatus::FetchingMetadata
                    | TorrentStatus::Checking
            ) || (t.status == TorrentStatus::Queued && t.progress < 1.0)
        }
        SidebarCategory::Seeding => t.status == TorrentStatus::Seeding,
        SidebarCategory::Completed => t.progress >= 1.0 || t.status == TorrentStatus::Seeding,
        SidebarCategory::Active => {
            t.download_rate_bps > 0 || t.upload_rate_bps > 0 || t.connected_peers > 0
        }
        SidebarCategory::Inactive => {
            t.download_rate_bps == 0 && t.upload_rate_bps == 0 && t.connected_peers == 0
        }
    }
}

fn status_label(status: TorrentStatus) -> &'static str {
    match status {
        TorrentStatus::FetchingMetadata => "Metadata",
        TorrentStatus::Checking => "Checking",
        TorrentStatus::Downloading => "Downloading",
        TorrentStatus::Seeding => "Seeding",
        TorrentStatus::Queued => "Queued",
        TorrentStatus::Paused => "Paused",
        TorrentStatus::Stopped => "Stopped",
        TorrentStatus::Error => "Error",
    }
}

fn selected_total_bytes(t: &TorrentSnapshot) -> u64 {
    if t.files.is_empty() {
        t.total_bytes
    } else {
        t.files.iter().filter(|f| f.selected).map(|f| f.size).sum()
    }
}

#[derive(Clone, Copy)]
enum TorrentColAlign {
    Center,
    Left,
    Right,
}

const fn torrent_column_align(col: TorrentColumn) -> TorrentColAlign {
    match col {
        TorrentColumn::Queue => TorrentColAlign::Center,
        TorrentColumn::Name
        | TorrentColumn::Status
        | TorrentColumn::Label
        | TorrentColumn::SavePath => TorrentColAlign::Left,
        TorrentColumn::Size
        | TorrentColumn::Seeds
        | TorrentColumn::Peers
        | TorrentColumn::DownSpeed
        | TorrentColumn::UpSpeed
        | TorrentColumn::Eta
        | TorrentColumn::Ratio
        | TorrentColumn::Downloaded
        | TorrentColumn::Uploaded
        | TorrentColumn::Remaining
        | TorrentColumn::Added
        | TorrentColumn::CompletedOn => TorrentColAlign::Right,
    }
}

fn torrent_table_column_spec(col: TorrentColumn, ui_font_size: u8) -> Column {
    let (status_init, status_min) = theme::status_column_width(ui_font_size);
    let extra = f32::from(clamp_ui_font_size(ui_font_size).saturating_sub(12));
    match col {
        TorrentColumn::Queue => Column::initial(32.0)
            .at_least(28.0)
            .clip(true)
            .resizable(false),
        TorrentColumn::Name => Column::remainder()
            .at_least(180.0)
            .clip(true)
            .resizable(true),
        TorrentColumn::Size => Column::initial(74.0 + extra * 4.0)
            .at_least(58.0)
            .clip(true),
        TorrentColumn::Status => Column::initial(status_init).at_least(status_min).clip(true),
        TorrentColumn::Seeds => Column::initial(64.0 + extra * 3.0)
            .at_least(52.0)
            .clip(true),
        TorrentColumn::Peers => Column::initial(64.0 + extra * 3.0)
            .at_least(52.0)
            .clip(true),
        TorrentColumn::DownSpeed => Column::initial(84.0 + extra * 5.0)
            .at_least(78.0)
            .clip(true),
        TorrentColumn::UpSpeed => Column::initial(78.0 + extra * 5.0)
            .at_least(74.0)
            .clip(true),
        TorrentColumn::Eta => Column::initial(58.0 + extra * 3.0)
            .at_least(54.0)
            .clip(true),
        TorrentColumn::Ratio => Column::initial(56.0 + extra * 3.0)
            .at_least(50.0)
            .clip(true),
        TorrentColumn::Downloaded => Column::initial(86.0 + extra * 5.0)
            .at_least(70.0)
            .clip(true),
        TorrentColumn::Uploaded => Column::initial(80.0 + extra * 5.0)
            .at_least(66.0)
            .clip(true),
        TorrentColumn::Remaining => Column::initial(82.0 + extra * 5.0)
            .at_least(68.0)
            .clip(true),
        TorrentColumn::Label => Column::initial(88.0 + extra * 4.0)
            .at_least(60.0)
            .clip(true),
        TorrentColumn::Added => Column::initial(126.0 + extra * 7.0)
            .at_least(112.0)
            .clip(true),
        TorrentColumn::CompletedOn => Column::initial(126.0 + extra * 7.0)
            .at_least(112.0)
            .clip(true),
        TorrentColumn::SavePath => Column::initial(180.0 + extra * 6.0)
            .at_least(110.0)
            .clip(true),
    }
}

fn table_columns_salt(cols: &[TorrentColumn]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &c in cols {
        h ^= c as u64 + 1;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

fn render_column_visibility_menu(
    ui: &mut egui::Ui,
    visible_cols: &[TorrentColumn],
    toggle_col: &mut Option<TorrentColumn>,
    reset_cols: &mut bool,
) {
    for &col in TorrentColumn::ALL {
        let mut checked = visible_cols.contains(&col);
        ui.add_enabled_ui(!col.is_required(), |ui| {
            if ui.checkbox(&mut checked, col.header_label()).changed() {
                *toggle_col = Some(col);
            }
        });
    }
    ui.separator();
    if ui.button("Reset Columns").clicked() {
        *reset_cols = true;
        ui.close_menu();
    }
}

fn selected_remaining_bytes(t: &TorrentSnapshot) -> u64 {
    if t.remaining_bytes > 0 || t.progress >= 1.0 - 1e-4 {
        t.remaining_bytes
    } else {
        let selected_size = selected_total_bytes(t);
        if selected_size == 0 {
            0
        } else {
            ((selected_size as f64) * (1.0 - f64::from(t.progress.clamp(0.0, 1.0)))).round() as u64
        }
    }
}

fn eta_secs(t: &TorrentSnapshot) -> u64 {
    let rem = selected_remaining_bytes(t);
    if rem == 0 {
        0
    } else {
        rem.checked_div(t.download_rate_bps).unwrap_or(u64::MAX)
    }
}

fn ratio_f64(t: &TorrentSnapshot) -> f64 {
    if t.downloaded_bytes == 0 {
        0.0
    } else {
        t.uploaded_bytes as f64 / t.downloaded_bytes as f64
    }
}

fn downloading_pill_colors(dark: bool) -> (Color32, Color32) {
    if dark {
        (theme::STATUS_DOWNLOAD_TRACK_DARK, Color32::WHITE)
    } else {
        (
            theme::STATUS_DOWNLOAD_TRACK,
            theme::STATUS_DOWNLOAD_TEXT_DARK,
        )
    }
}

/// Formats centered label text for the inline torrent Status progress bar.
fn format_status_bar_text(status: TorrentStatus, progress: f32) -> String {
    let clamped = progress.clamp(0.0, 1.0);
    match status {
        TorrentStatus::Seeding => "Seeding".to_owned(),
        TorrentStatus::Stopped | TorrentStatus::Paused if clamped >= 1.0 - 1e-4 => {
            "Finished".to_owned()
        }
        TorrentStatus::Error => "Error".to_owned(),
        TorrentStatus::FetchingMetadata => "Metadata".to_owned(),
        _ => format!("{} {:.1}%", status_label(status), clamped * 100.0),
    }
}

/// Formats a per-torrent rate limit in kB/s (`0` displays as `∞`).
fn format_rate_limit(kbps: u64) -> String {
    if kbps == 0 {
        "∞".to_owned()
    } else {
        format!("{kbps} kB/s")
    }
}

fn paint_status_bar(
    ui: &mut egui::Ui,
    progress: f32,
    status: TorrentStatus,
    is_selected: bool,
    dark: bool,
) {
    let small_sz = theme::small_font_size(ui);
    let pill_w = (ui.available_width() - 2.0).max(108.0).floor();
    let pill_h = ((small_sz.round() as i32 + 7) & !1).max(18) as f32;
    let desired = Vec2::new(pill_w, pill_h);
    let (rect, _) = ui.allocate_exact_size(desired, Sense::hover());
    let painter = ui.painter();
    let rounding = CornerRadius::same(2);
    let clamped = progress.clamp(0.0, 1.0);
    let font = FontId::proportional(small_sz);
    let text = format_status_bar_text(status, clamped);

    let is_finished =
        matches!(status, TorrentStatus::Stopped | TorrentStatus::Paused) && clamped >= 1.0 - 1e-4;

    if status == TorrentStatus::Seeding {
        painter.rect_filled(rect, rounding, theme::STATUS_SEEDING_FILL);
        theme::paint_centered_galley(painter, rect, &text, font, Color32::WHITE);
    } else if is_finished {
        painter.rect_filled(rect, rounding, theme::STATUS_FINISHED_FILL);
        theme::paint_centered_galley(painter, rect, &text, font, Color32::WHITE);
    } else if status == TorrentStatus::Error {
        painter.rect_filled(rect, rounding, theme::STATUS_ERROR_FILL);
        theme::paint_centered_galley(painter, rect, &text, font, Color32::WHITE);
    } else {
        let (track_bg, fill_color, unfilled_text_color) = match status {
            TorrentStatus::Downloading => {
                let (track, text_col) = downloading_pill_colors(dark);
                (track, theme::STATUS_DOWNLOAD_FILL, text_col)
            }
            TorrentStatus::Checking => {
                let (track, text_col) = downloading_pill_colors(dark);
                (track, theme::STATUS_CHECKING_FILL, text_col)
            }
            TorrentStatus::Paused
            | TorrentStatus::Stopped
            | TorrentStatus::Queued
            | TorrentStatus::FetchingMetadata => {
                let track = if dark {
                    theme::STATUS_INACTIVE_TRACK_DARK
                } else {
                    theme::STATUS_INACTIVE_TRACK_LIGHT
                };
                let text_col = if dark {
                    Color32::WHITE
                } else {
                    theme::STATUS_DOWNLOAD_TEXT_DARK
                };
                (track, theme::STATUS_INACTIVE_PROGRESS_FILL, text_col)
            }
            TorrentStatus::Seeding | TorrentStatus::Error => (
                theme::STATUS_INACTIVE_FILL,
                theme::STATUS_INACTIVE_FILL,
                Color32::WHITE,
            ),
        };

        painter.rect_filled(rect, rounding, track_bg);
        let fill_w = rect.width() * clamped;
        if fill_w > 0.0 {
            let fill_rect = Rect::from_min_size(rect.min, Vec2::new(fill_w, rect.height()));
            painter.rect_filled(fill_rect, rounding, fill_color);
        }
        if dark {
            theme::paint_centered_galley(painter, rect, &text, font, Color32::WHITE);
        } else {
            theme::paint_split_centered_text(
                painter,
                rect,
                rect.min.x + fill_w,
                &text,
                font,
                Color32::WHITE,
                unfilled_text_color,
            );
        }
    }

    let border_color = if is_selected {
        Color32::from_rgba_unmultiplied(255, 255, 255, 125)
    } else if dark {
        Color32::from_rgba_unmultiplied(255, 255, 255, 34)
    } else {
        Color32::from_rgba_unmultiplied(0, 0, 0, 34)
    };
    painter.rect_stroke(
        rect,
        rounding,
        Stroke::new(1.0_f32, border_color),
        StrokeKind::Inside,
    );
}

fn paint_pieces_bar(ui: &mut egui::Ui, t: &TorrentSnapshot, dark: bool) {
    let desired = Vec2::new((ui.available_width() - 52.0).max(140.0), 16.0);
    let (rect, _) = ui.allocate_exact_size(desired, Sense::hover());
    let painter = ui.painter();

    let track_bg = if dark {
        theme::STATUS_DOWNLOAD_TRACK_DARK
    } else {
        theme::STATUS_DOWNLOAD_TRACK
    };
    painter.rect_filled(rect, 2.0, track_bg);

    let total = t.num_pieces;
    if total > 0 {
        let bins = (rect.width() as usize).clamp(1, total);
        let bin_w = rect.width() / bins as f32;
        for b in 0..bins {
            let p_start = b * total / bins;
            let p_end = ((b + 1) * total / bins).max(p_start + 1).min(total);
            let have = (p_start..p_end).filter(|&i| t.pieces.has_piece(i)).count();
            if have > 0 {
                let frac = have as f32 / (p_end - p_start) as f32;
                let color = if frac >= 1.0 {
                    theme::STATUS_DOWNLOAD_FILL
                } else {
                    theme::STATUS_DOWNLOAD_ACCENT
                };
                let x0 = rect.min.x + b as f32 * bin_w;
                let seg = Rect::from_min_size(
                    Pos2::new(x0, rect.min.y),
                    Vec2::new(bin_w.ceil(), rect.height()),
                );
                painter.rect_filled(seg, 0.0, color);
            }
        }
    }

    painter.rect_stroke(rect, 2.0, theme::hairline_stroke(dark), StrokeKind::Inside);
}

fn render_info_tab(ui: &mut egui::Ui, selected: Option<&TorrentSnapshot>, dark: bool) {
    let Some(t) = selected else {
        ui.label(
            RichText::new("Select a torrent to inspect transfer details.")
                .color(ui.visuals().weak_text_color()),
        );
        return;
    };

    ui.horizontal(|ui| {
        ui.label(RichText::new("Downloaded:").color(ui.visuals().weak_text_color()));
        paint_pieces_bar(ui, t, dark);
        ui.label(format!("{:5.1}%", t.progress.clamp(0.0, 1.0) * 100.0));
    });
    ui.add_space(8.0);

    let remaining = selected_remaining_bytes(t);
    let (conn_seeds, swarm_seeds) = torrent_seed_counts(t);
    let (conn_peers, swarm_peers) = torrent_peer_counts(t);
    let label_color = ui.visuals().weak_text_color();

    theme::inspector_section_header(ui, "Transfer", dark);
    ui.add_space(4.0);
    egui::Grid::new("transfer_grid")
        .num_columns(6)
        .min_col_width(104.0)
        .spacing([14.0, 4.0])
        .show(ui, |ui| {
            ui.label(RichText::new("Time Elapsed:").color(label_color));
            ui.label(format_duration(t.elapsed_secs));
            ui.label(RichText::new("Remaining:").color(label_color));
            ui.label(format_eta(remaining, t.download_rate_bps));
            ui.label(RichText::new("Wasted:").color(label_color));
            ui.label(format_bytes(0));
            ui.end_row();

            ui.label(RichText::new("Downloaded:").color(label_color));
            ui.label(format_bytes(t.downloaded_bytes));
            ui.label(RichText::new("Uploaded:").color(label_color));
            ui.label(format_bytes(t.uploaded_bytes));
            ui.label(RichText::new("Seeds:").color(label_color));
            ui.label(format_swarm_count(conn_seeds, swarm_seeds));
            ui.end_row();

            ui.label(RichText::new("Download Speed:").color(label_color));
            ui.label(format_speed(t.download_rate_bps));
            ui.label(RichText::new("Upload Speed:").color(label_color));
            ui.label(format_speed(t.upload_rate_bps));
            ui.label(RichText::new("Peers:").color(label_color));
            ui.label(format_swarm_count(conn_peers, swarm_peers));
            ui.end_row();

            ui.label(RichText::new("Down Limit:").color(label_color));
            ui.label(format_rate_limit(t.properties.max_download_kbps));
            ui.label(RichText::new("Up Limit:").color(label_color));
            ui.label(format_rate_limit(t.properties.max_upload_kbps));
            ui.label(RichText::new("Share Ratio:").color(label_color));
            ui.label(format_ratio(t.uploaded_bytes, t.downloaded_bytes));
            ui.end_row();

            ui.label(RichText::new("Status:").color(label_color));
            ui.label(format!(
                "{} ({})",
                status_label(t.status),
                t.priority.as_str()
            ));
            ui.label("");
            ui.label("");
            ui.label("");
            ui.label("");
            ui.end_row();
        });

    ui.add_space(10.0);
    theme::inspector_section_header(ui, "Torrent", dark);
    ui.add_space(4.0);
    let full_save_path = t.save_path.display().to_string();
    egui::Grid::new("general_grid")
        .num_columns(2)
        .min_col_width(104.0)
        .spacing([14.0, 4.0])
        .show(ui, |ui| {
            ui.label(RichText::new("Save Path:").color(label_color));
            ui.add(egui::Label::new(&full_save_path).wrap())
                .on_hover_text(&full_save_path);
            ui.end_row();

            ui.label(RichText::new("Total Size:").color(label_color));
            ui.label(format_bytes(t.total_bytes));
            ui.end_row();

            ui.label(RichText::new("Pieces:").color(label_color));
            ui.label(format!(
                "{} x {} (have {})",
                t.num_pieces,
                format_bytes(t.piece_length),
                t.completed_pieces
            ));
            ui.end_row();

            ui.label(RichText::new("Hash:").color(label_color));
            ui.monospace(t.info_hash.to_hex());
            ui.end_row();
        });
}

fn render_sortable_header_cell(
    ui: &mut egui::Ui,
    title: &str,
    right_align: bool,
    is_sorted: bool,
    sort_asc: bool,
) -> bool {
    ui.spacing_mut().button_padding.x = 2.0;
    let sort_icon = if sort_asc {
        Icon::SortAsc
    } else {
        Icon::SortDesc
    };
    if right_align {
        let left_pad = 2.0;
        let right_pad = theme::CELL_PAD_X - 2.0;
        let inner_w = (ui.available_width() - left_pad - right_pad).max(0.0);
        ui.horizontal(|ui| {
            ui.spacing_mut().item_spacing.x = 0.0;
            ui.add_space(left_pad);
            ui.allocate_ui_with_layout(
                Vec2::new(inner_w, ui.available_height()),
                Layout::right_to_left(Align::Center),
                |ui| {
                    ui.spacing_mut().item_spacing.x = 3.0;
                    let resp = ui
                        .selectable_label(false, RichText::new(title).strong())
                        .on_hover_cursor(CursorIcon::PointingHand);
                    if is_sorted {
                        icons::inline_icon(ui, sort_icon, 9.0, None);
                    }
                    resp.clicked()
                },
            )
            .inner
        })
        .inner
    } else {
        ui.horizontal(|ui| {
            ui.add_space(theme::CELL_PAD_X - 2.0);
            ui.spacing_mut().item_spacing.x = 3.0;
            let resp = ui
                .selectable_label(false, RichText::new(title).strong())
                .on_hover_cursor(CursorIcon::PointingHand);
            if is_sorted {
                icons::inline_icon(ui, sort_icon, 9.0, None);
            }
            resp.clicked()
        })
        .inner
    }
}

fn sort_trackers(trackers: &mut [&TrackerSnapshot], sort_col: TrackerSortColumn, sort_asc: bool) {
    trackers.sort_by(|a, b| {
        let ord = match sort_col {
            TrackerSortColumn::Name => a.url.to_lowercase().cmp(&b.url.to_lowercase()),
            TrackerSortColumn::Status => a.status.to_lowercase().cmp(&b.status.to_lowercase()),
            TrackerSortColumn::UpdateIn => a.update_in_secs.cmp(&b.update_in_secs),
            TrackerSortColumn::Seeds => a.seeds.cmp(&b.seeds),
            TrackerSortColumn::Peers => a.peers.cmp(&b.peers),
            TrackerSortColumn::Downloaded => a.downloaded.cmp(&b.downloaded),
        }
        .then_with(|| a.url.to_lowercase().cmp(&b.url.to_lowercase()));
        if sort_asc {
            ord
        } else {
            ord.reverse()
        }
    });
}

fn compare_peer_addr(a: &str, b: &str) -> CmpOrdering {
    match (a.parse::<SocketAddr>(), b.parse::<SocketAddr>()) {
        (Ok(sa), Ok(sb)) => sa
            .ip()
            .cmp(&sb.ip())
            .then_with(|| sa.port().cmp(&sb.port())),
        _ => a.cmp(b),
    }
}

fn sort_peers(peers: &mut [&PeerSnapshot], sort_col: PeerSortColumn, sort_asc: bool) {
    peers.sort_by(|a, b| {
        let ord = match sort_col {
            PeerSortColumn::Ip => compare_peer_addr(&a.addr, &b.addr),
            PeerSortColumn::Country => a.country.to_lowercase().cmp(&b.country.to_lowercase()),
            PeerSortColumn::Client => a.client.to_lowercase().cmp(&b.client.to_lowercase()),
            PeerSortColumn::Proto => a.transport.to_lowercase().cmp(&b.transport.to_lowercase()),
            PeerSortColumn::Progress => a.progress.total_cmp(&b.progress),
            PeerSortColumn::DownSpeed => a.download_rate_bps.cmp(&b.download_rate_bps),
            PeerSortColumn::UpSpeed => a.upload_rate_bps.cmp(&b.upload_rate_bps),
        }
        .then_with(|| compare_peer_addr(&a.addr, &b.addr));
        if sort_asc {
            ord
        } else {
            ord.reverse()
        }
    });
}

#[allow(clippy::too_many_arguments)]
fn render_trackers_tab(
    ui: &mut egui::Ui,
    selected: Option<&TorrentSnapshot>,
    selected_tracker_url: &mut Option<String>,
    sort_col: &mut TrackerSortColumn,
    sort_asc: &mut bool,
    tracker_action: &mut Option<EngineCommand>,
    edit_trackers_for: &mut Option<TorrentSnapshot>,
    dark: bool,
) {
    let Some(t) = selected else {
        ui.label("Select a torrent to view trackers.");
        return;
    };
    if t.trackers.is_empty() {
        ui.label("No trackers configured.");
        return;
    }

    let mut trackers: Vec<&TrackerSnapshot> = t.trackers.iter().collect();
    sort_trackers(&mut trackers, *sort_col, *sort_asc);
    let mut clicked_sort: Option<TrackerSortColumn> = None;

    theme::table_surface_frame(dark).show(ui, |ui| {
        ui.set_min_width(ui.available_width());
        ui.scope(|ui| {
            // Remove all per-column vertical divider lines and inner vertical scrollbars;
            // the outer detail pane ScrollArea provides the single global right-edge scrollbar.
            theme::configure_table_visuals(ui, dark);
            let table_clip_right = ui.clip_rect().right();
            let tracker_header_h = theme::table_header_height_for_ui(ui);
            let tracker_row_h = theme::table_row_height_for_ui(ui);
            let tracker_headers = [
                (TrackerSortColumn::Name, "Name", false),
                (TrackerSortColumn::Status, "Status", false),
                (TrackerSortColumn::UpdateIn, "Update In", true),
                (TrackerSortColumn::Seeds, "Seeds", true),
                (TrackerSortColumn::Peers, "Peers", true),
                (TrackerSortColumn::Downloaded, "Downloaded", true),
            ];
            TableBuilder::new(ui)
                .striped(true)
                .resizable(true)
                .vscroll(false)
                .cell_layout(Layout::left_to_right(Align::Center))
                .sense(Sense::click())
                .column(Column::initial(280.0).at_least(150.0).clip(true))
                .column(Column::initial(260.0).at_least(220.0).clip(true))
                .column(Column::initial(92.0).at_least(68.0).clip(true))
                .column(Column::initial(68.0).at_least(52.0).clip(true))
                .column(Column::initial(68.0).at_least(52.0).clip(true))
                .column(Column::initial(92.0).at_least(68.0).clip(true))
                .header(tracker_header_h, |mut header| {
                    for (idx, (col, title, right_align)) in tracker_headers.iter().enumerate() {
                        let col = *col;
                        let title = *title;
                        let right_align = *right_align;
                        header.col(|ui| {
                            if render_sortable_header_cell(
                                ui,
                                title,
                                right_align,
                                *sort_col == col,
                                *sort_asc,
                            ) {
                                clicked_sort = Some(col);
                            }
                            let cell_rect = ui.max_rect();
                            paint_header_cell_bottom_border(
                                ui,
                                cell_rect,
                                idx + 1 == tracker_headers.len(),
                                table_clip_right,
                                dark,
                            );
                            if idx + 1 < tracker_headers.len() {
                                theme::paint_header_column_divider(ui, cell_rect, true, dark);
                            }
                        });
                    }
                })
                .body(|mut body| {
                    for tr in &trackers {
                        let is_sel = selected_tracker_url.as_deref() == Some(tr.url.as_str());

                        body.row(tracker_row_h, |mut row| {
                            let row_idx = row.index();
                            let mut tail_ctx: Option<(egui::Painter, Vec2)> = None;
                            row.set_selected(is_sel);
                            row.col(|ui| {
                                theme::table_cell_left(ui, &tr.url, is_sel).on_hover_text(&tr.url);
                            });
                            row.col(|ui| {
                                let color = if is_sel {
                                    theme::SELECTION_FG
                                } else if tr.is_error {
                                    Color32::from_rgb(205, 65, 65)
                                } else {
                                    ui.visuals().text_color()
                                };
                                let inner_w =
                                    (ui.available_width() - 2.0 * theme::CELL_PAD_X).max(0.0);
                                ui.horizontal(|ui| {
                                    ui.spacing_mut().item_spacing.x = 0.0;
                                    ui.add_space(theme::CELL_PAD_X);
                                    ui.allocate_ui_with_layout(
                                        Vec2::new(inner_w, ui.available_height()),
                                        Layout::left_to_right(Align::Center),
                                        |ui| {
                                            ui.add(
                                                egui::Label::new(
                                                    RichText::new(&tr.status).color(color),
                                                )
                                                .selectable(false)
                                                .truncate(),
                                            )
                                            .on_hover_text(&tr.status);
                                        },
                                    );
                                });
                            });
                            row.col(|ui| {
                                let txt = if tr.update_in_secs == 0 {
                                    String::new()
                                } else {
                                    format_duration(tr.update_in_secs)
                                };
                                theme::table_cell_right(ui, &txt, is_sel);
                            });
                            row.col(|ui| {
                                theme::table_cell_right(ui, &tr.seeds.to_string(), is_sel);
                            });
                            row.col(|ui| {
                                theme::table_cell_right(ui, &tr.peers.to_string(), is_sel);
                            });
                            row.col(|ui| {
                                theme::table_cell_right(ui, &tr.downloaded.to_string(), is_sel);
                                let row_clip = ui
                                    .clip_rect()
                                    .with_max_x(table_clip_right.max(ui.clip_rect().right()));
                                tail_ctx = Some((
                                    ui.painter().with_clip_rect(row_clip),
                                    ui.spacing().item_spacing,
                                ));
                            });

                            let resp = row.response();
                            if let Some((tail_painter, item_spacing)) = tail_ctx {
                                paint_row_tail_extension(
                                    &tail_painter,
                                    resp.rect,
                                    item_spacing,
                                    table_clip_right,
                                    table_row_tail_fill(is_sel, resp.hovered(), row_idx, dark),
                                );
                            }
                            if resp.clicked() || resp.secondary_clicked() {
                                *selected_tracker_url = Some(tr.url.clone());
                            }
                            resp.context_menu(|ui| {
                                if ui
                                    .add_enabled(
                                        !tr.announcing,
                                        egui::Button::new("Update Tracker"),
                                    )
                                    .clicked()
                                {
                                    *tracker_action = Some(EngineCommand::AnnounceTracker {
                                        info_hash: t.info_hash,
                                        url: tr.url.clone(),
                                    });
                                    ui.close_menu();
                                }
                                if ui.button("Remove Tracker").clicked() {
                                    *tracker_action = Some(EngineCommand::RemoveTracker {
                                        info_hash: t.info_hash,
                                        url: tr.url.clone(),
                                    });
                                    ui.close_menu();
                                }
                                ui.separator();
                                if ui.button("Add Tracker...").clicked() {
                                    *edit_trackers_for = Some(t.clone());
                                    ui.close_menu();
                                }
                                let mut use_dht = t.properties.enable_dht;
                                if ui.checkbox(&mut use_dht, "Use DHT").changed() {
                                    let mut props = t.properties.clone();
                                    props.enable_dht = use_dht;
                                    *tracker_action =
                                        Some(EngineCommand::UpdateTorrentProperties {
                                            info_hash: t.info_hash,
                                            properties: Box::new(props),
                                        });
                                    ui.close_menu();
                                }
                                let mut use_lpd = t.properties.enable_lpd;
                                if ui
                                    .checkbox(&mut use_lpd, "Use Local Peer Discovery")
                                    .changed()
                                {
                                    let mut props = t.properties.clone();
                                    props.enable_lpd = use_lpd;
                                    *tracker_action =
                                        Some(EngineCommand::UpdateTorrentProperties {
                                            info_hash: t.info_hash,
                                            properties: Box::new(props),
                                        });
                                    ui.close_menu();
                                }
                                let mut use_pex = t.properties.enable_pex;
                                if ui.checkbox(&mut use_pex, "Use Peer Exchange").changed() {
                                    let mut props = t.properties.clone();
                                    props.enable_pex = use_pex;
                                    *tracker_action =
                                        Some(EngineCommand::UpdateTorrentProperties {
                                            info_hash: t.info_hash,
                                            properties: Box::new(props),
                                        });
                                    ui.close_menu();
                                }
                            });
                        });
                    }
                });
        });
    });

    if let Some(col) = clicked_sort {
        toggle_sort(sort_col, sort_asc, col, col.default_asc());
    }
}

#[allow(clippy::too_many_arguments)]
fn render_peers_tab(
    ui: &mut egui::Ui,
    selected: Option<&TorrentSnapshot>,
    selected_peer_addr: &mut Option<String>,
    sort_col: &mut PeerSortColumn,
    sort_asc: &mut bool,
    peer_action: &mut Option<EngineCommand>,
    copy_peer: &mut Option<String>,
    dark: bool,
) {
    let Some(t) = selected else {
        ui.label("Select a torrent to view connected peers.");
        return;
    };
    if t.peers.is_empty() {
        ui.label("No active peers connected.");
        return;
    }

    let mut peers: Vec<&PeerSnapshot> = t.peers.iter().collect();
    sort_peers(&mut peers, *sort_col, *sort_asc);
    let mut clicked_sort: Option<PeerSortColumn> = None;

    theme::table_surface_frame(dark).show(ui, |ui| {
        ui.set_min_width(ui.available_width());
        ui.scope(|ui| {
            theme::configure_table_visuals(ui, dark);
            let table_clip_right = ui.clip_rect().right();
            let peer_header_h = theme::table_header_height_for_ui(ui);
            let peer_row_h = theme::table_row_height_for_ui(ui);
            let peer_headers = [
                (PeerSortColumn::Ip, "IP", false),
                (PeerSortColumn::Country, "Country", false),
                (PeerSortColumn::Client, "Client", false),
                (PeerSortColumn::Proto, "Proto", false),
                (PeerSortColumn::Progress, "%", true),
                (PeerSortColumn::DownSpeed, "Down Speed", true),
                (PeerSortColumn::UpSpeed, "Up Speed", true),
            ];
            TableBuilder::new(ui)
                .striped(true)
                .resizable(true)
                .vscroll(false)
                .cell_layout(Layout::left_to_right(Align::Center))
                .sense(Sense::click())
                .column(Column::initial(155.0).at_least(105.0).clip(true))
                .column(Column::initial(64.0).at_least(52.0).clip(true))
                .column(Column::initial(155.0).at_least(100.0).clip(true))
                .column(Column::initial(52.0).at_least(44.0).clip(true))
                .column(Column::initial(64.0).at_least(50.0).clip(true))
                .column(Column::initial(104.0).at_least(86.0).clip(true))
                .column(Column::initial(92.0).at_least(80.0).clip(true))
                .header(peer_header_h, |mut header| {
                    for (idx, (col, title, right_align)) in peer_headers.iter().enumerate() {
                        let col = *col;
                        let title = *title;
                        let right_align = *right_align;
                        header.col(|ui| {
                            if render_sortable_header_cell(
                                ui,
                                title,
                                right_align,
                                *sort_col == col,
                                *sort_asc,
                            ) {
                                clicked_sort = Some(col);
                            }
                            let cell_rect = ui.max_rect();
                            paint_header_cell_bottom_border(
                                ui,
                                cell_rect,
                                idx + 1 == peer_headers.len(),
                                table_clip_right,
                                dark,
                            );
                            if idx + 1 < peer_headers.len() {
                                theme::paint_header_column_divider(ui, cell_rect, true, dark);
                            }
                        });
                    }
                })
                .body(|mut body| {
                    for p in &peers {
                        let is_sel = selected_peer_addr.as_deref() == Some(p.addr.as_str());
                        body.row(peer_row_h, |mut row| {
                            let row_idx = row.index();
                            let mut tail_ctx: Option<(egui::Painter, Vec2)> = None;
                            row.set_selected(is_sel);
                            row.col(|ui| {
                                theme::table_cell_left(ui, &p.addr, is_sel);
                            });
                            row.col(|ui| {
                                ui.add_space(theme::CELL_PAD_X);
                                if flags::is_known_country_or_lan(&p.country) {
                                    let full_name = flags::country_name(&p.country);
                                    flags::inline_flag(ui, &p.country).on_hover_text(full_name);
                                } else {
                                    let dim_color = if is_sel {
                                        Color32::WHITE
                                    } else {
                                        ui.visuals().weak_text_color()
                                    };
                                    ui.add(
                                        egui::Label::new(RichText::new("--").color(dim_color))
                                            .selectable(false),
                                    );
                                }
                            });
                            row.col(|ui| {
                                theme::table_cell_left(ui, &p.client, is_sel);
                            });
                            row.col(|ui| {
                                let proto = if p.transport.is_empty() {
                                    "TCP"
                                } else {
                                    p.transport.as_str()
                                };
                                theme::table_cell_left(ui, proto, is_sel);
                            });
                            row.col(|ui| {
                                theme::table_cell_right(
                                    ui,
                                    &format!("{:.1}%", p.progress * 100.0),
                                    is_sel,
                                );
                            });
                            row.col(|ui| {
                                theme::table_cell_right(
                                    ui,
                                    &format_speed_or_empty(p.download_rate_bps),
                                    is_sel,
                                );
                            });
                            row.col(|ui| {
                                theme::table_cell_right(
                                    ui,
                                    &format_speed_or_empty(p.upload_rate_bps),
                                    is_sel,
                                );
                                let row_clip = ui
                                    .clip_rect()
                                    .with_max_x(table_clip_right.max(ui.clip_rect().right()));
                                tail_ctx = Some((
                                    ui.painter().with_clip_rect(row_clip),
                                    ui.spacing().item_spacing,
                                ));
                            });

                            let resp = row.response();
                            if let Some((tail_painter, item_spacing)) = tail_ctx {
                                paint_row_tail_extension(
                                    &tail_painter,
                                    resp.rect,
                                    item_spacing,
                                    table_clip_right,
                                    table_row_tail_fill(is_sel, resp.hovered(), row_idx, dark),
                                );
                            }
                            if resp.clicked() || resp.secondary_clicked() {
                                *selected_peer_addr = Some(p.addr.clone());
                            }
                            resp.context_menu(|ui| {
                                if ui.button("Disconnect Peer").clicked() {
                                    *peer_action = Some(EngineCommand::DisconnectPeer {
                                        info_hash: t.info_hash,
                                        addr: p.addr.clone(),
                                    });
                                    ui.close_menu();
                                }
                                if ui.button("Ignore / Ban IP").clicked() {
                                    *peer_action =
                                        Some(EngineCommand::BanPeerIp { ip: p.addr.clone() });
                                    ui.close_menu();
                                }
                                ui.separator();
                                if ui.button("Copy IP:Port").clicked() {
                                    *copy_peer = Some(p.addr.clone());
                                    ui.close_menu();
                                }
                            });
                        });
                    }
                });
        });
    });

    if let Some(col) = clicked_sort {
        toggle_sort(sort_col, sort_asc, col, col.default_asc());
    }
}

fn render_pieces_tab(ui: &mut egui::Ui, selected: Option<&TorrentSnapshot>) {
    let Some(t) = selected else {
        ui.label("Select a torrent to view piece completion.");
        return;
    };
    ui.label(format!(
        "Completed {} of {} pieces ({} each)",
        t.completed_pieces,
        t.num_pieces,
        format_bytes(t.piece_length)
    ));
    ui.add_space(4.0);
    paint_pieces_bar(ui, t, ui.style().visuals.dark_mode);
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct FilePieceReadiness {
    verified: usize,
    total: usize,
    head_ready: bool,
    tail_ready: bool,
    initial_buffer_verified: usize,
    initial_buffer_total: usize,
    initial_buffer_ready: bool,
    buffer_fraction: f32,
}

fn torrent_file_display_name(t: &TorrentSnapshot, file_index: usize) -> String {
    t.files
        .get(file_index)
        .and_then(|f| f.path.rsplit(['/', '\\']).next())
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| t.name.clone())
}

fn file_piece_readiness_at(
    t: &TorrentSnapshot,
    file_index: usize,
    cursor_fraction: Option<f64>,
) -> FilePieceReadiness {
    let Some(file) = t.files.get(file_index) else {
        return FilePieceReadiness {
            verified: 0,
            total: 0,
            head_ready: false,
            tail_ready: false,
            initial_buffer_verified: 0,
            initial_buffer_total: 0,
            initial_buffer_ready: false,
            buffer_fraction: 0.0,
        };
    };
    if file.size == 0 {
        return FilePieceReadiness {
            verified: 0,
            total: 0,
            head_ready: true,
            tail_ready: true,
            initial_buffer_verified: 0,
            initial_buffer_total: 0,
            initial_buffer_ready: true,
            buffer_fraction: 1.0,
        };
    }
    if t.piece_length == 0 || t.num_pieces == 0 {
        return FilePieceReadiness {
            verified: 0,
            total: 0,
            head_ready: false,
            tail_ready: false,
            initial_buffer_verified: 0,
            initial_buffer_total: 0,
            initial_buffer_ready: false,
            buffer_fraction: 0.0,
        };
    }
    let offset: u64 = t
        .files
        .iter()
        .take(file_index)
        .map(|f| f.size)
        .fold(0u64, u64::saturating_add);
    let end_byte = offset.saturating_add(file.size.saturating_sub(1));
    let first_piece = (offset / t.piece_length) as usize;
    let last_piece = ((end_byte / t.piece_length) as usize).min(t.num_pieces.saturating_sub(1));
    if first_piece > last_piece {
        return FilePieceReadiness {
            verified: 0,
            total: 0,
            head_ready: false,
            tail_ready: false,
            initial_buffer_verified: 0,
            initial_buffer_total: 0,
            initial_buffer_ready: false,
            buffer_fraction: 0.0,
        };
    }
    let total = last_piece - first_piece + 1;
    let verified = (first_piece..=last_piece)
        .filter(|&p| t.pieces.has_piece(p))
        .count();
    let head_ready = t.pieces.has_piece(first_piece);
    let tail_ready = t.pieces.has_piece(last_piece);

    // Initial playback buffer covers head + leading cursor pieces (~4 MiB, 2..=4 pieces)
    // plus the trailing boundary piece(s) so progress reaches 100% smoothly before playback.
    let piece_len = t.piece_length.max(1);
    let cursor_win_len = (((4 * 1024 * 1024) / piece_len).clamp(2, 4) as usize).min(total);
    let tail_count = (((2 * 1024 * 1024) / piece_len).clamp(1, 2) as usize).min(total);
    let head_win_end = first_piece + cursor_win_len - 1;
    let tail_win_start = last_piece.saturating_sub(tail_count - 1).max(first_piece);

    let mut initial_pieces = Vec::with_capacity(cursor_win_len + tail_count);
    for p in first_piece..=head_win_end {
        initial_pieces.push(p);
    }
    for p in tail_win_start..=last_piece {
        if !initial_pieces.contains(&p) {
            initial_pieces.push(p);
        }
    }
    let initial_buffer_total = initial_pieces.len();
    let initial_buffer_verified = initial_pieces
        .iter()
        .filter(|&&p| t.pieces.has_piece(p))
        .count();
    let initial_buffer_ready =
        initial_buffer_total > 0 && initial_buffer_verified == initial_buffer_total;

    let buffer_fraction = if !initial_buffer_ready {
        if initial_buffer_total == 0 {
            0.0
        } else {
            (initial_buffer_verified as f32 / initial_buffer_total as f32).clamp(0.0, 1.0)
        }
    } else if let Some(frac) = cursor_fraction {
        let clamped = frac.clamp(0.0, 1.0);
        let rel = (clamped * (total.saturating_sub(1)) as f64).round() as usize;
        let cursor_piece = (first_piece + rel).min(last_piece);
        let win_end = (cursor_piece + cursor_win_len - 1).min(last_piece);
        let win_total = win_end - cursor_piece + 1;
        let win_verified = (cursor_piece..=win_end)
            .filter(|&p| t.pieces.has_piece(p))
            .count();
        (win_verified as f32 / win_total.max(1) as f32).clamp(0.0, 1.0)
    } else {
        1.0
    };

    FilePieceReadiness {
        verified,
        total,
        head_ready,
        tail_ready,
        initial_buffer_verified,
        initial_buffer_total,
        initial_buffer_ready,
        buffer_fraction,
    }
}

fn format_playback_time(seconds: f64) -> String {
    if !seconds.is_finite() || seconds <= 0.0 {
        return "00:00".to_owned();
    }
    let total = seconds.floor() as u64;
    let h = total / 3600;
    let m = (total % 3600) / 60;
    let s = total % 60;
    if h > 0 {
        format!("{h}:{m:02}:{s:02}")
    } else {
        format!("{m:02}:{s:02}")
    }
}

fn resolve_pending_magnet_streams(
    pending: &mut HashMap<InfoHash, StreamLaunchMode>,
    torrents: &[TorrentSnapshot],
) -> Vec<PendingStreamResolution> {
    let mut keys: Vec<InfoHash> = pending.keys().copied().collect();
    keys.sort_unstable();
    let mut out = Vec::new();
    for info_hash in keys {
        let Some(t) = torrents.iter().find(|t| t.info_hash == info_hash) else {
            pending.remove(&info_hash);
            out.push(PendingStreamResolution::TorrentRemoved { info_hash });
            continue;
        };
        if t.status == TorrentStatus::FetchingMetadata || t.files.is_empty() {
            continue;
        }
        let Some(mode) = pending.remove(&info_hash) else {
            continue;
        };
        if let Some(file_index) = primary_media_file_index(&t.files) {
            out.push(PendingStreamResolution::Ready {
                info_hash,
                file_index,
                mode,
            });
        } else {
            out.push(PendingStreamResolution::NoMediaFound {
                info_hash,
                name: t.name.clone(),
            });
        }
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn render_player_tab(
    ui: &mut egui::Ui,
    selected: Option<&TorrentSnapshot>,
    torrents: &[TorrentSnapshot],
    pending_streams: &HashMap<InfoHash, StreamLaunchMode>,
    player_state: Option<&MpvPlayerState>,
    seek_drag: &mut Option<(InfoHash, f64)>,
    dark: bool,
) -> Option<PlayerTabAction> {
    let mut action: Option<PlayerTabAction> = None;

    // Prefer the selected torrent if it is actively streaming or queued; otherwise fall back to
    // any actively streaming torrent so playback controls stay accessible across selection changes.
    let active_target = selected
        .filter(|t| t.streaming_file_index.is_some() || pending_streams.contains_key(&t.info_hash))
        .or_else(|| torrents.iter().find(|t| t.streaming_file_index.is_some()))
        .or_else(|| {
            torrents
                .iter()
                .find(|t| pending_streams.contains_key(&t.info_hash))
        });

    let Some(t) = active_target else {
        if let Some(sel) = selected {
            let is_pending_magnet =
                sel.status == TorrentStatus::FetchingMetadata || sel.files.is_empty();
            let has_media = !is_pending_magnet && primary_media_file_index(&sel.files).is_some();
            if is_pending_magnet || has_media {
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(&sel.name)
                            .strong()
                            .size(theme::body_font_size(ui)),
                    );
                });
                ui.add_space(6.0);
                let btn_label = if is_pending_magnet {
                    "Queue Stream (starts once metadata arrives)"
                } else {
                    "Stream Primary File"
                };
                if ui.add(theme::primary_button(btn_label)).clicked() {
                    action = Some(PlayerTabAction::StartPrimary(Box::new(sel.clone())));
                }
                ui.add_space(4.0);
                ui.label(
                    RichText::new(
                        "PeerCraft prioritizes the playback window and head/tail atoms so playback starts before the download finishes.",
                    )
                    .small()
                    .weak(),
                );
                return action;
            }
        }
        ui.label(
            "No active torrent stream. Select a media torrent (or pending magnet) and choose File -> Stream Primary File... or right-click a torrent.",
        );
        return action;
    };

    // Pending magnet auto-stream waiting for BEP 9/10 metadata.
    let Some(file_index) = t.streaming_file_index else {
        ui.ctx().request_repaint_after(Duration::from_millis(100));
        ui.horizontal_wrapped(|ui| {
            ui.label(RichText::new(&t.name).strong());
            ui.add_space(8.0);
            ui.add(
                egui::Spinner::new()
                    .size(14.0)
                    .color(theme::STATUS_CHECKING_FILL),
            );
            ui.label(RichText::new("Waiting for metadata...").color(theme::STATUS_CHECKING_FILL));
        });
        ui.add_space(6.0);
        ui.add(
            egui::ProgressBar::new(0.0)
                .desired_height(15.0)
                .fill(theme::STATUS_CHECKING_FILL)
                .animate(true)
                .text(format!(
                    "Fetching magnet metadata (BEP 9/10) • Down: {}",
                    format_speed(t.download_rate_bps)
                )),
        );
        ui.add_space(8.0);
        if ui
            .add(theme::secondary_button("Cancel Queued Stream"))
            .clicked()
        {
            action = Some(PlayerTabAction::StopStream(t.info_hash));
        }
        return action;
    };

    let filename = torrent_file_display_name(t, file_index);
    let stream_url = t.stream_url.clone().unwrap_or_default();
    let mpv = player_state.filter(|p| p.info_hash == t.info_hash);
    let mpv_connected = mpv.is_some_and(|p| p.is_mpv && p.connected && !p.exited);
    let cursor_frac = mpv.and_then(|p| {
        (p.duration.is_finite() && p.duration > 0.0)
            .then(|| (p.time_pos / p.duration).clamp(0.0, 1.0))
    });
    let readiness = file_piece_readiness_at(t, file_index, cursor_frac);
    let playback_state = detect_stream_playback_state(StreamPlaybackInputs {
        metadata_pending: false,
        initial_buffer_ready: readiness.initial_buffer_ready,
        mpv,
    });
    let is_buffering = playback_state.is_buffering();
    if is_buffering {
        ui.ctx().request_repaint_after(Duration::from_millis(100));
    }

    // Header row: filename + live status (+ buffering spinner) + action buttons.
    ui.horizontal_wrapped(|ui| {
        ui.label(RichText::new(&filename).strong());
        ui.add_space(8.0);
        let (status_label, status_color) = match playback_state {
            StreamPlaybackState::WaitingForMetadata => (
                "Waiting for metadata...".to_owned(),
                theme::STATUS_CHECKING_FILL,
            ),
            StreamPlaybackState::Buffering(StreamBufferingReason::PausedForCache) => (
                "Buffering stream...".to_owned(),
                theme::STATUS_CHECKING_FILL,
            ),
            StreamPlaybackState::Buffering(StreamBufferingReason::ConnectingPlayer) => {
                let name = mpv.map_or("mpv", |p| p.player_name.as_str());
                (
                    format!("Connecting to {name} IPC..."),
                    theme::STATUS_DOWNLOAD_FILL,
                )
            }
            StreamPlaybackState::Buffering(
                StreamBufferingReason::InitialBuffer | StreamBufferingReason::LoadingPlayer,
            ) => (
                "Buffering stream...".to_owned(),
                theme::STATUS_CHECKING_FILL,
            ),
            StreamPlaybackState::Playing => {
                let name = mpv.map_or("mpv", |p| p.player_name.as_str());
                (
                    format!("Connected to {name} (Playing)"),
                    theme::STATUS_SEEDING_FILL,
                )
            }
            StreamPlaybackState::Paused => {
                let name = mpv.map_or("mpv", |p| p.player_name.as_str());
                (
                    format!("Connected to {name} (Paused)"),
                    theme::STATUS_SEEDING_FILL,
                )
            }
            StreamPlaybackState::ReadyExternal => match mpv {
                Some(p) if !p.is_mpv && !p.exited => (
                    format!("Playing in {}", p.player_name),
                    theme::STATUS_SEEDING_FILL,
                ),
                Some(p) if p.exited => (
                    format!("{} closed", p.player_name),
                    theme::STATUS_INACTIVE_FILL,
                ),
                _ => (
                    "Local stream server ready".to_owned(),
                    theme::STATUS_DOWNLOAD_FILL,
                ),
            },
        };
        if is_buffering {
            ui.add(egui::Spinner::new().size(14.0).color(status_color));
        }
        ui.label(RichText::new(status_label).color(status_color));

        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            ui.spacing_mut().item_spacing.x = 6.0;
            if ui.add(theme::danger_button("Stop Streaming")).clicked() {
                action = Some(PlayerTabAction::StopStream(t.info_hash));
            }
            if !stream_url.is_empty()
                && ui.add(theme::secondary_button("Copy Stream URL")).clicked()
            {
                action = Some(PlayerTabAction::CopyStreamUrl(stream_url.clone()));
            }
            let open_label = if mpv_connected {
                "Focus Player"
            } else {
                "Open Player"
            };
            if ui
                .add_enabled(
                    mpv_connected || !stream_url.is_empty(),
                    theme::primary_button(open_label),
                )
                .clicked()
            {
                if mpv_connected {
                    action = Some(PlayerTabAction::FocusPlayer);
                } else {
                    action = Some(PlayerTabAction::LaunchPlayer {
                        info_hash: t.info_hash,
                        url: stream_url.clone(),
                        filename: filename.clone(),
                    });
                }
            }
        });
    });

    ui.add_space(6.0);

    // Buffering / piece readiness bar for the streamed file.
    if is_buffering {
        let buf_pct = (readiness.buffer_fraction * 100.0)
            .round()
            .clamp(0.0, 100.0) as u8;
        let bar_text = if !readiness.initial_buffer_ready && readiness.initial_buffer_total > 0 {
            format!(
                "{buf_pct}% initial buffer ready ({} / {} pieces) • {}",
                readiness.initial_buffer_verified,
                readiness.initial_buffer_total,
                format_speed(t.download_rate_bps)
            )
        } else {
            format!(
                "{buf_pct}% buffered • {} ({} / {} file pieces)",
                format_speed(t.download_rate_bps),
                readiness.verified,
                readiness.total
            )
        };
        ui.add(
            egui::ProgressBar::new(readiness.buffer_fraction)
                .desired_height(15.0)
                .fill(theme::STATUS_CHECKING_FILL)
                .animate(true)
                .text(bar_text),
        );
    } else {
        let fraction = if readiness.total == 0 {
            0.0
        } else {
            (readiness.verified as f32 / readiness.total as f32).clamp(0.0, 1.0)
        };
        let bar_fill = if readiness.head_ready && readiness.tail_ready {
            theme::STATUS_SEEDING_FILL
        } else {
            theme::STATUS_DOWNLOAD_FILL
        };
        ui.add(
            egui::ProgressBar::new(fraction)
                .desired_height(15.0)
                .fill(bar_fill)
                .text(format!(
                    "{:.1}% ready ({} / {} file pieces)",
                    fraction * 100.0,
                    readiness.verified,
                    readiness.total
                )),
        );
    }
    ui.add_space(3.0);
    ui.horizontal_wrapped(|ui| {
        let head_txt = if readiness.head_ready {
            "Ready"
        } else {
            "Buffering"
        };
        let tail_txt = if readiness.tail_ready {
            "Ready"
        } else {
            "Buffering"
        };
        ui.label(
            RichText::new(format!(
                "Head: {head_txt}  •  Tail: {tail_txt}  •  Down: {}",
                format_speed(t.download_rate_bps)
            ))
            .small()
            .weak(),
        );
        if !stream_url.is_empty() {
            ui.add_space(10.0);
            ui.label(RichText::new(&stream_url).monospace().small().weak());
        }
    });

    ui.add_space(8.0);
    ui.separator();
    ui.add_space(6.0);

    // Live mpv JSON IPC playback controls.
    if let Some(p) = mpv.filter(|p| p.is_mpv && p.connected && !p.exited) {
        let dur = if p.duration.is_finite() && p.duration > 0.0 {
            p.duration
        } else {
            0.0
        };
        let mut slider_pos = match *seek_drag {
            Some((h, pos)) if h == t.info_hash => pos,
            _ => p.time_pos.max(0.0),
        };
        let slider_max = dur.max(slider_pos).max(1.0);

        ui.horizontal(|ui| {
            ui.spacing_mut().item_spacing.x = 6.0;
            let play_label = if p.paused { "Play" } else { "Pause" };
            if ui.add(theme::primary_button(play_label)).clicked() {
                action = Some(PlayerTabAction::Mpv(MpvCommand::TogglePause));
            }
            if ui.add(theme::secondary_button("-10s")).clicked() {
                action = Some(PlayerTabAction::Mpv(MpvCommand::SeekRelative(-10.0)));
            }
            if ui.add(theme::secondary_button("+10s")).clicked() {
                action = Some(PlayerTabAction::Mpv(MpvCommand::SeekRelative(10.0)));
            }
            ui.add_space(6.0);
            let time_text = format!(
                "{} / {}",
                format_playback_time(slider_pos),
                if dur > 0.0 {
                    format_playback_time(dur)
                } else {
                    "--:--".to_owned()
                }
            );
            let seek_width = (ui.available_width() - 120.0).max(120.0);
            let prev_slider_w = ui.spacing().slider_width;
            ui.spacing_mut().slider_width = seek_width;
            let seek_resp = ui.add_enabled(
                dur > 0.0,
                egui::Slider::new(&mut slider_pos, 0.0..=slider_max).show_value(false),
            );
            ui.spacing_mut().slider_width = prev_slider_w;
            if seek_resp.dragged() {
                *seek_drag = Some((t.info_hash, slider_pos));
            } else if seek_resp.drag_stopped() || (seek_resp.changed() && !seek_resp.dragged()) {
                *seek_drag = None;
                action = Some(PlayerTabAction::Mpv(MpvCommand::SeekAbsolute(slider_pos)));
            }
            ui.label(RichText::new(time_text).monospace());
        });

        ui.add_space(6.0);
        ui.horizontal(|ui| {
            ui.spacing_mut().item_spacing.x = 6.0;
            let mute_label = if p.mute { "Unmute" } else { "Mute" };
            if ui.add(theme::secondary_button(mute_label)).clicked() {
                action = Some(PlayerTabAction::Mpv(MpvCommand::SetMute(!p.mute)));
            }
            ui.label("Volume:");
            let mut vol = p.volume.clamp(0.0, 100.0);
            let prev_slider_w = ui.spacing().slider_width;
            ui.spacing_mut().slider_width = 140.0;
            let vol_resp = ui.add(
                egui::Slider::new(&mut vol, 0.0..=100.0)
                    .fixed_decimals(0)
                    .suffix("%"),
            );
            ui.spacing_mut().slider_width = prev_slider_w;
            if vol_resp.changed() {
                action = Some(PlayerTabAction::Mpv(MpvCommand::SetVolume(vol)));
            }
            if is_buffering {
                ui.add_space(8.0);
                ui.add(
                    egui::Spinner::new()
                        .size(13.0)
                        .color(theme::STATUS_CHECKING_FILL),
                );
                ui.label(
                    RichText::new("Buffering stream data from peers...")
                        .color(theme::STATUS_CHECKING_FILL),
                );
            }
        });
    } else if let Some(p) = mpv.filter(|p| p.is_mpv && p.connecting && !p.exited) {
        let _ = dark;
        ui.label(
            RichText::new(format!(
                "Waiting for {} JSON IPC connection... Playback controls will appear automatically.",
                p.player_name
            ))
            .weak(),
        );
    } else if let Some(p) = mpv.filter(|p| !p.is_mpv && !p.exited) {
        ui.label(
            RichText::new(format!(
                "Playing externally in {}. Select 'mpv' (or Auto with mpv installed) in Options -> Preferences for live in-app Play/Pause, Seek, and Volume controls.",
                p.player_name
            ))
            .weak(),
        );
    } else {
        ui.label(
            RichText::new(
                "Click 'Open Player' to launch your configured media player, or copy the stream URL into mpv / VLC.",
            )
            .weak(),
        );
    }

    action
}

const MIN_SPEED_Y_CEILING_BPS: f32 = 10.0 * 1024.0;

fn speed_plot_y_ceiling(history: &VecDeque<SpeedSample>) -> f32 {
    let peak_bps = history
        .iter()
        .map(|s| {
            s.down_bps
                .max(s.up_bps)
                .max(s.down_incl_overhead_bps)
                .max(s.up_incl_overhead_bps)
        })
        .max()
        .unwrap_or(0) as f32;
    peak_bps.max(MIN_SPEED_Y_CEILING_BPS)
}

fn table_row_tail_fill(is_selected: bool, is_hovered: bool, row_idx: usize, dark: bool) -> Color32 {
    if is_selected {
        theme::SELECTION_BG
    } else if is_hovered {
        theme::table_hover_bg(dark)
    } else if row_idx.is_multiple_of(2) {
        theme::table_row_odd(dark)
    } else {
        theme::table_row_even(dark)
    }
}

fn paint_row_tail_extension(
    tail_painter: &egui::Painter,
    row_rect: Rect,
    item_spacing: Vec2,
    table_clip_right: f32,
    fill: Color32,
) {
    let gapless_row = row_rect.expand2(0.5 * item_spacing).round_ui();
    let full_row_rect = gapless_row.with_max_x(table_clip_right.max(gapless_row.right()));
    if full_row_rect.max.x <= gapless_row.max.x {
        return;
    }
    let tail_rect = Rect::from_min_max(
        Pos2::new(gapless_row.max.x, full_row_rect.min.y),
        full_row_rect.max,
    );
    tail_painter.rect_filled(tail_rect, CornerRadius::ZERO, fill);
}

fn paint_header_cell_bottom_border(
    ui: &egui::Ui,
    cell_rect: Rect,
    is_last_col: bool,
    table_clip_right: f32,
    dark: bool,
) {
    let half_gap = 0.5 * ui.spacing().item_spacing.x;
    let max_x = if is_last_col {
        table_clip_right.max(cell_rect.right() + half_gap)
    } else {
        cell_rect.right() + half_gap
    };
    let extended = Rect::from_min_max(
        Pos2::new(cell_rect.left() - half_gap, cell_rect.top()),
        Pos2::new(max_x, cell_rect.bottom()),
    );
    let clip = ui
        .clip_rect()
        .with_max_x(table_clip_right.max(ui.clip_rect().right()));
    ui.painter().with_clip_rect(clip).hline(
        extended.x_range(),
        extended.bottom(),
        Stroke::new(1.0_f32, theme::table_divider_color(dark)),
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SpeedGraphPalette {
    bg: Color32,
    border: Color32,
    grid: Color32,
    label_text: Color32,
    down: Color32,
    down_overhead: Color32,
    up: Color32,
    up_overhead: Color32,
}

/// Builds a [`SpeedSample`] whose `Download` / `Upload` payload series match
/// the verified per-torrent rates shown in the torrent list, while
/// `Download (incl. overhead)` / `Upload (incl. overhead)` include unverified
/// socket bytes and wire protocol overhead.
fn speed_sample_from_snapshot(snap: &EngineSnapshot) -> SpeedSample {
    let down_bps: u64 = snap
        .torrents
        .iter()
        .map(|t| t.download_rate_bps)
        .fold(0u64, u64::saturating_add);
    let up_bps: u64 = snap
        .torrents
        .iter()
        .map(|t| t.upload_rate_bps)
        .fold(0u64, u64::saturating_add);
    let down_incl_overhead_bps = snap
        .payload_down_rate_bps
        .max(down_bps)
        .saturating_add(snap.overhead_down_rate_bps);
    let up_incl_overhead_bps = snap
        .payload_up_rate_bps
        .max(up_bps)
        .saturating_add(snap.overhead_up_rate_bps);
    SpeedSample {
        down_bps,
        up_bps,
        down_incl_overhead_bps,
        up_incl_overhead_bps,
    }
}

fn speed_graph_palette(dark: bool) -> SpeedGraphPalette {
    if dark {
        SpeedGraphPalette {
            bg: Color32::from_rgb(24, 28, 34),
            border: Color32::from_gray(90),
            grid: Color32::from_gray(55),
            label_text: Color32::from_gray(200),
            down: Color32::from_rgb(76, 175, 80),
            down_overhead: Color32::from_rgba_unmultiplied(76, 175, 80, 110),
            up: Color32::from_rgb(239, 83, 80),
            up_overhead: Color32::from_rgba_unmultiplied(239, 83, 80, 110),
        }
    } else {
        SpeedGraphPalette {
            bg: Color32::from_rgb(248, 250, 252),
            border: Color32::from_rgb(226, 232, 240),
            grid: Color32::from_rgb(235, 239, 245),
            label_text: Color32::from_rgb(71, 85, 105),
            down: Color32::from_rgb(46, 154, 64),
            down_overhead: Color32::from_rgba_unmultiplied(46, 154, 64, 130),
            up: Color32::from_rgb(220, 68, 65),
            up_overhead: Color32::from_rgba_unmultiplied(220, 68, 65, 130),
        }
    }
}

fn render_speed_tab(ui: &mut egui::Ui, history: &VecDeque<SpeedSample>, dark: bool) {
    let desired = Vec2::new(ui.available_width().max(200.0), 130.0);
    let (rect, _) = ui.allocate_exact_size(desired, Sense::hover());
    let painter = ui.painter();
    let palette = speed_graph_palette(dark);

    painter.rect_filled(rect, 3.0, palette.bg);
    painter.rect_stroke(
        rect,
        3.0,
        Stroke::new(1.0_f32, palette.border),
        StrokeKind::Inside,
    );

    let y_ceiling = speed_plot_y_ceiling(history);
    let grid_width = if dark { 0.5_f32 } else { 1.0_f32 };

    for i in 1..4 {
        let y = rect.min.y + rect.height() * (i as f32 / 4.0);
        painter.line_segment(
            [
                Pos2::new(rect.min.x + 1.0, y),
                Pos2::new(rect.max.x - 1.0, y),
            ],
            Stroke::new(grid_width, palette.grid),
        );
    }

    if history.len() >= 2 {
        let step_x = rect.width() / (SPEED_HISTORY_CAPACITY.saturating_sub(1).max(1)) as f32;
        let offset = SPEED_HISTORY_CAPACITY.saturating_sub(history.len());
        let plot_series = |extract: fn(&SpeedSample) -> u64| -> Vec<Pos2> {
            history
                .iter()
                .enumerate()
                .map(|(i, s)| {
                    let x = rect.min.x + (offset + i) as f32 * step_x;
                    let norm = (extract(s) as f32 / y_ceiling).clamp(0.0, 1.0);
                    let y = rect.max.y - norm * (rect.height() - 12.0) - 4.0;
                    Pos2::new(x, y)
                })
                .collect()
        };

        painter.add(egui::Shape::line(
            plot_series(|s| s.down_incl_overhead_bps),
            Stroke::new(1.2_f32, palette.down_overhead),
        ));
        painter.add(egui::Shape::line(
            plot_series(|s| s.up_incl_overhead_bps),
            Stroke::new(1.2_f32, palette.up_overhead),
        ));
        painter.add(egui::Shape::line(
            plot_series(|s| s.down_bps),
            Stroke::new(1.8_f32, palette.down),
        ));
        painter.add(egui::Shape::line(
            plot_series(|s| s.up_bps),
            Stroke::new(1.5_f32, palette.up),
        ));
    }

    let peak_galley = painter.layout_no_wrap(
        format!("Peak: {}", format_speed(y_ceiling.round() as u64)),
        egui::FontId::proportional(theme::small_font_size(ui)),
        palette.label_text,
    );
    painter.galley(
        Pos2::new((rect.min.x + 6.0).round(), (rect.min.y + 4.0).round()),
        peak_galley,
        palette.label_text,
    );
    ui.horizontal(|ui| {
        icons::inline_icon(ui, Icon::Stop, 10.0, Some(palette.down));
        ui.label("Download");
        ui.add_space(8.0);
        icons::inline_icon(ui, Icon::Stop, 10.0, Some(palette.down_overhead));
        ui.label("Download (incl. overhead)");
        ui.add_space(8.0);
        icons::inline_icon(ui, Icon::Stop, 10.0, Some(palette.up));
        ui.label("Upload");
        ui.add_space(8.0);
        icons::inline_icon(ui, Icon::Stop, 10.0, Some(palette.up_overhead));
        ui.label("Upload (incl. overhead)");
    });
}

fn render_logger_tab(
    ui: &mut egui::Ui,
    logs: &VecDeque<LogEntry>,
    selected_hash: Option<InfoHash>,
    filter_selected_only: &mut bool,
) {
    let visible_lines: Vec<&str> = if *filter_selected_only {
        match selected_hash {
            Some(sel) => logs
                .iter()
                .rev()
                .filter(|e| e.torrent_id == Some(sel))
                .map(|e| e.message.as_str())
                .collect(),
            None => Vec::new(),
        }
    } else {
        logs.iter().rev().map(|e| e.message.as_str()).collect()
    };

    ui.horizontal(|ui| {
        ui.checkbox(filter_selected_only, "Selected torrent only");
        ui.add_space(8.0);
        if ui
            .add_enabled(!visible_lines.is_empty(), egui::Button::new("Copy Log"))
            .on_hover_text("Copy all visible log entries to clipboard")
            .clicked()
        {
            ui.ctx().copy_text(visible_lines.join("\n"));
        }
    });
    ui.separator();

    if *filter_selected_only && selected_hash.is_none() {
        ui.label("Select a torrent to filter its log entries.");
        return;
    }

    for line in &visible_lines {
        let resp = ui.add(egui::Label::new(RichText::new(*line).monospace()).selectable(true));
        resp.context_menu(|ui| {
            if ui.button("Copy Line").clicked() {
                ui.ctx().copy_text((*line).to_owned());
                ui.close_menu();
            }
            if ui.button("Copy All Visible").clicked() {
                ui.ctx().copy_text(visible_lines.join("\n"));
                ui.close_menu();
            }
        });
    }
}

fn event_torrent_id(ev: &EngineEvent) -> Option<InfoHash> {
    match ev {
        EngineEvent::TorrentAdded(h)
        | EngineEvent::TorrentRemoved(h)
        | EngineEvent::PieceVerified { info_hash: h, .. }
        | EngineEvent::StatusChanged { info_hash: h, .. }
        | EngineEvent::TorrentCompleted { info_hash: h, .. } => Some(*h),
        EngineEvent::Log { info_hash, .. } | EngineEvent::Error { info_hash, .. } => *info_hash,
    }
}

fn format_event(ev: &EngineEvent) -> String {
    match ev {
        EngineEvent::TorrentAdded(h) => format!("[added] {h}"),
        EngineEvent::PieceVerified {
            info_hash,
            piece_index,
        } => format!("[piece] {info_hash} verified piece #{piece_index}"),
        EngineEvent::StatusChanged { info_hash, status } => {
            format!("[status] {info_hash} -> {status:?}")
        }
        EngineEvent::TorrentCompleted { name, .. } => {
            format!("[completed] '{name}' finished downloading")
        }
        EngineEvent::Log { info_hash, message } => match info_hash {
            Some(h) => format!("{message} ({})", &h.to_hex()[..8]),
            None => message.clone(),
        },
        EngineEvent::TorrentRemoved(h) => format!("[removed] {h}"),
        EngineEvent::Error { info_hash, message } => match info_hash {
            Some(h) => format!("[error] {h}: {message}"),
            None => format!("[error] {message}"),
        },
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashSet, VecDeque};

    use bt_core::{
        Bitfield, EngineSnapshot, InfoHash, PeerSnapshot, TorrentPriority, TorrentProperties,
        TorrentSnapshot, TorrentStatus, TrackerSnapshot,
    };

    use egui::Color32;

    use crate::theme;

    use super::{
        apply_selection_nav, downloading_pill_colors, files_selection_state, format_rate_limit,
        format_status_bar_text, format_swarm_count, matches_search_query, next_select_all_state,
        should_pause_on_toggle, slice_char_range, sort_peers, sort_trackers, speed_graph_palette,
        speed_plot_y_ceiling, speed_sample_from_snapshot, splice_char_range, step_selection,
        table_row_tail_fill, toggle_sort, torrent_peer_counts, torrent_seed_counts,
        AddTorrentFileColumns, DialogFileEntry, FileSelectionState, PeerSortColumn, SelectionNav,
        SpeedSample, TorrentSelection, TrackerSortColumn, ADD_FILE_NAME_MAX, ADD_FILE_NAME_MIN,
        ADD_FILE_PATH_MAX, ADD_FILE_PATH_MIN, ADD_FILE_SIZE_MAX, ADD_FILE_SIZE_MIN,
        MIN_SPEED_Y_CEILING_BPS,
    };

    #[test]
    fn search_filter_matches_name_and_label_case_insensitively() {
        assert!(matches_search_query("Ubuntu-24.04.iso", Some("Linux"), ""));
        assert!(matches_search_query(
            "Ubuntu-24.04.iso",
            Some("Linux"),
            "   "
        ));
        assert!(matches_search_query(
            "Ubuntu-24.04.iso",
            Some("Linux"),
            "UBUNTU"
        ));
        assert!(matches_search_query(
            "Ubuntu-24.04.iso",
            Some("Linux"),
            "24.04"
        ));
        assert!(matches_search_query(
            "Ubuntu-24.04.iso",
            Some("Linux"),
            "lin"
        ));
        assert!(!matches_search_query(
            "Ubuntu-24.04.iso",
            Some("Linux"),
            "fedora"
        ));
        assert!(!matches_search_query("Ubuntu-24.04.iso", None, "linux"));
    }

    #[test]
    fn speed_plot_enforces_ten_kib_minimum_y_ceiling() {
        let mut history = VecDeque::new();
        assert_eq!(speed_plot_y_ceiling(&history), MIN_SPEED_Y_CEILING_BPS);

        // Idle keep-alive/handshake burst under 2 kB/s stays floored at 10 KiB/s
        // so it renders near the bottom baseline (< 20% height).
        history.push_back(SpeedSample {
            down_bps: 0,
            up_bps: 0,
            down_incl_overhead_bps: 1_500,
            up_incl_overhead_bps: 800,
        });
        assert_eq!(speed_plot_y_ceiling(&history), 10.0 * 1024.0);

        // Active transfer above 10 KiB/s expands the Y-axis ceiling to the peak rate.
        history.push_back(SpeedSample {
            down_bps: 256 * 1024,
            up_bps: 12 * 1024,
            down_incl_overhead_bps: 260 * 1024,
            up_incl_overhead_bps: 14 * 1024,
        });
        assert_eq!(speed_plot_y_ceiling(&history), (260 * 1024) as f32);
    }

    #[test]
    fn formats_connected_and_swarm_counts_for_seeds_and_peers() {
        let mut snap = TorrentSnapshot {
            info_hash: InfoHash::new([0xAA; 20]),
            name: "sample.iso".to_owned(),
            status: TorrentStatus::Downloading,
            priority: TorrentPriority::Normal,
            label: None,
            total_bytes: 1024,
            downloaded_bytes: 256,
            uploaded_bytes: 0,
            remaining_bytes: 768,
            download_rate_bps: 0,
            upload_rate_bps: 0,
            connected_peers: 6,
            seeds: 10,
            progress: 0.25,
            save_dir: std::path::PathBuf::from("/tmp"),
            save_path: std::path::PathBuf::from("/tmp/sample.iso"),
            piece_length: 1024,
            num_pieces: 1,
            completed_pieces: 0,
            pieces: Bitfield::new(1),
            elapsed_secs: 10,
            trackers: vec![TrackerSnapshot {
                tier: 0,
                url: "http://tracker.example/announce".to_owned(),
                status: "working".to_owned(),
                update_in_secs: 60,
                seeds: 10,
                peers: 112,
                downloaded: 50,
                announcing: false,
                is_error: false,
            }],
            peers: (0..6)
                .map(|i| PeerSnapshot {
                    addr: format!("198.51.100.{}:6881", i + 1),
                    country: "US".to_owned(),
                    client: "PeerCraft".to_owned(),
                    transport: "uTP".to_owned(),
                    progress: 1.0,
                    download_rate_bps: 0,
                    upload_rate_bps: 0,
                })
                .collect(),
            files: Vec::new(),
            properties: TorrentProperties::default(),
            sequential_download: false,
            queue_position: 1,
            added_at: None,
            completed_at: None,
            streaming_file_index: None,
            stream_url: None,
        };

        let (cs, ss) = torrent_seed_counts(&snap);
        let (cp, sp) = torrent_peer_counts(&snap);
        assert_eq!(format_swarm_count(cs, ss), "6 (10)");
        assert_eq!(format_swarm_count(cp, sp), "0 (112)");

        // Fallback cleanly when swarm counts are 0.
        snap.seeds = 0;
        snap.trackers.clear();
        let (cs2, ss2) = torrent_seed_counts(&snap);
        let (cp2, sp2) = torrent_peer_counts(&snap);
        assert_eq!(format_swarm_count(cs2, ss2), "6");
        assert_eq!(format_swarm_count(cp2, sp2), "0");
    }

    #[test]
    fn torrent_columns_visibility_toggle_reset_and_salt_behave_cleanly() {
        use super::{table_columns_salt, EngineSettings, TorrentColumn};
        let mut settings = EngineSettings::default();
        assert_eq!(settings.visible_columns(), TorrentColumn::DEFAULTS);
        let default_salt = table_columns_salt(&settings.visible_columns());

        // Name cannot be hidden.
        settings.toggle_column_visible(TorrentColumn::Name);
        assert!(settings.is_column_visible(TorrentColumn::Name));

        // Enabling optional columns changes the table salt and preserves canonical order.
        settings.toggle_column_visible(TorrentColumn::Added);
        settings.toggle_column_visible(TorrentColumn::CompletedOn);
        settings.toggle_column_visible(TorrentColumn::SavePath);
        assert!(settings.is_column_visible(TorrentColumn::Added));
        assert!(settings.is_column_visible(TorrentColumn::CompletedOn));
        assert!(settings.is_column_visible(TorrentColumn::SavePath));
        assert_ne!(
            table_columns_salt(&settings.visible_columns()),
            default_salt
        );

        // Reset restores defaults and original salt.
        settings.reset_visible_columns();
        assert_eq!(settings.visible_columns(), TorrentColumn::DEFAULTS);
        assert_eq!(
            table_columns_salt(&settings.visible_columns()),
            default_salt
        );
    }

    #[test]
    fn speed_graph_uses_light_canvas_palette_in_light_mode() {
        let light = speed_graph_palette(false);
        assert_eq!(light.bg, Color32::from_rgb(248, 250, 252));
        assert_eq!(light.border, Color32::from_rgb(226, 232, 240));
        assert_eq!(light.grid, Color32::from_rgb(235, 239, 245));
        assert_eq!(light.label_text, Color32::from_rgb(71, 85, 105));

        let dark = speed_graph_palette(true);
        assert_eq!(dark.bg, Color32::from_rgb(24, 28, 34));
    }

    #[test]
    fn table_row_tail_fill_prioritizes_selection_hover_and_zebra_striping() {
        assert_eq!(
            table_row_tail_fill(true, false, 1, false),
            theme::SELECTION_BG
        );
        assert_eq!(
            table_row_tail_fill(true, true, 0, false),
            theme::SELECTION_BG
        );
        assert_eq!(
            table_row_tail_fill(false, true, 1, false),
            theme::table_hover_bg(false)
        );
        assert_eq!(
            table_row_tail_fill(false, false, 0, false),
            theme::table_row_odd(false)
        );
        assert_eq!(
            table_row_tail_fill(false, false, 1, false),
            theme::table_row_even(false)
        );
        assert_eq!(
            table_row_tail_fill(false, false, 0, true),
            theme::table_row_odd(true)
        );
        assert_eq!(
            table_row_tail_fill(false, false, 1, true),
            theme::table_row_even(true)
        );
    }

    #[test]
    fn downloading_pill_uses_dark_slate_track_and_white_text_in_dark_mode() {
        let (dark_track, dark_text) = downloading_pill_colors(true);
        assert_eq!(dark_track, Color32::from_rgb(43, 50, 60));
        assert_eq!(dark_text, Color32::WHITE);

        let (light_track, light_text) = downloading_pill_colors(false);
        assert_eq!(light_track, theme::STATUS_DOWNLOAD_TRACK);
        assert_eq!(light_text, theme::STATUS_DOWNLOAD_TEXT_DARK);
    }

    #[test]
    fn trackers_sort_orders_all_columns_and_defaults_numeric_descending() {
        let trackers = [
            TrackerSnapshot {
                tier: 0,
                url: "udp://beta.example:6969".to_owned(),
                status: "working".to_owned(),
                update_in_secs: 120,
                seeds: 5,
                peers: 40,
                downloaded: 200,
                announcing: false,
                is_error: false,
            },
            TrackerSnapshot {
                tier: 1,
                url: "http://alpha.example/announce".to_owned(),
                status: "error: timeout".to_owned(),
                update_in_secs: 30,
                seeds: 25,
                peers: 10,
                downloaded: 50,
                announcing: false,
                is_error: true,
            },
            TrackerSnapshot {
                tier: 2,
                url: "udp://gamma.example:6969".to_owned(),
                status: "announcing".to_owned(),
                update_in_secs: 300,
                seeds: 12,
                peers: 80,
                downloaded: 500,
                announcing: true,
                is_error: false,
            },
        ];

        let mut col = TrackerSortColumn::Name;
        let mut asc = true;

        // Clicking a numeric column defaults to descending.
        toggle_sort(
            &mut col,
            &mut asc,
            TrackerSortColumn::Seeds,
            TrackerSortColumn::Seeds.default_asc(),
        );
        assert_eq!(col, TrackerSortColumn::Seeds);
        assert!(!asc);
        let mut refs: Vec<&TrackerSnapshot> = trackers.iter().collect();
        sort_trackers(&mut refs, col, asc);
        assert_eq!(
            refs.iter().map(|t| t.seeds).collect::<Vec<_>>(),
            vec![25, 12, 5]
        );

        // Clicking the same active column toggles to ascending.
        toggle_sort(
            &mut col,
            &mut asc,
            TrackerSortColumn::Seeds,
            TrackerSortColumn::Seeds.default_asc(),
        );
        assert!(asc);
        sort_trackers(&mut refs, col, asc);
        assert_eq!(
            refs.iter().map(|t| t.seeds).collect::<Vec<_>>(),
            vec![5, 12, 25]
        );

        // Text columns default to ascending.
        toggle_sort(
            &mut col,
            &mut asc,
            TrackerSortColumn::Status,
            TrackerSortColumn::Status.default_asc(),
        );
        assert!(asc);
        sort_trackers(&mut refs, col, asc);
        assert_eq!(
            refs.iter().map(|t| t.status.as_str()).collect::<Vec<_>>(),
            vec!["announcing", "error: timeout", "working"]
        );

        // Verify remaining numeric columns sort properly in descending order.
        sort_trackers(&mut refs, TrackerSortColumn::UpdateIn, false);
        assert_eq!(
            refs.iter().map(|t| t.update_in_secs).collect::<Vec<_>>(),
            vec![300, 120, 30]
        );
        sort_trackers(&mut refs, TrackerSortColumn::Peers, false);
        assert_eq!(
            refs.iter().map(|t| t.peers).collect::<Vec<_>>(),
            vec![80, 40, 10]
        );
        sort_trackers(&mut refs, TrackerSortColumn::Downloaded, false);
        assert_eq!(
            refs.iter().map(|t| t.downloaded).collect::<Vec<_>>(),
            vec![500, 200, 50]
        );
    }

    #[test]
    fn peers_sort_orders_all_columns_and_defaults_numeric_descending() {
        let peers = [
            PeerSnapshot {
                addr: "198.51.100.10:6881".to_owned(),
                country: "US".to_owned(),
                client: "qBittorrent 4.6".to_owned(),
                transport: "uTP".to_owned(),
                progress: 0.45,
                download_rate_bps: 120_000,
                upload_rate_bps: 5_000,
            },
            PeerSnapshot {
                addr: "198.51.100.2:51413".to_owned(),
                country: "DE".to_owned(),
                client: "Transmission 4.0".to_owned(),
                transport: "TCP".to_owned(),
                progress: 1.0,
                download_rate_bps: 0,
                upload_rate_bps: 64_000,
            },
            PeerSnapshot {
                addr: "10.0.0.5:6881".to_owned(),
                country: "FR".to_owned(),
                client: "Deluge 2.1".to_owned(),
                transport: "uTP".to_owned(),
                progress: 0.10,
                download_rate_bps: 512_000,
                upload_rate_bps: 12_000,
            },
        ];

        let mut col = PeerSortColumn::Ip;
        let mut asc = true;
        let mut refs: Vec<&PeerSnapshot> = peers.iter().collect();

        // Numeric IP ordering puts 10.0.0.5 < 198.51.100.2 < 198.51.100.10.
        sort_peers(&mut refs, col, asc);
        assert_eq!(
            refs.iter().map(|p| p.addr.as_str()).collect::<Vec<_>>(),
            vec!["10.0.0.5:6881", "198.51.100.2:51413", "198.51.100.10:6881"]
        );

        // Clicking DownSpeed defaults to descending.
        toggle_sort(
            &mut col,
            &mut asc,
            PeerSortColumn::DownSpeed,
            PeerSortColumn::DownSpeed.default_asc(),
        );
        assert_eq!(col, PeerSortColumn::DownSpeed);
        assert!(!asc);
        sort_peers(&mut refs, col, asc);
        assert_eq!(
            refs.iter().map(|p| p.download_rate_bps).collect::<Vec<_>>(),
            vec![512_000, 120_000, 0]
        );

        // Country / Client default to ascending.
        toggle_sort(
            &mut col,
            &mut asc,
            PeerSortColumn::Country,
            PeerSortColumn::Country.default_asc(),
        );
        assert!(asc);
        sort_peers(&mut refs, col, asc);
        assert_eq!(
            refs.iter().map(|p| p.country.as_str()).collect::<Vec<_>>(),
            vec!["DE", "FR", "US"]
        );

        sort_peers(&mut refs, PeerSortColumn::Client, true);
        assert_eq!(
            refs.iter().map(|p| p.client.as_str()).collect::<Vec<_>>(),
            vec!["Deluge 2.1", "qBittorrent 4.6", "Transmission 4.0"]
        );
        sort_peers(&mut refs, PeerSortColumn::Progress, false);
        assert_eq!(
            refs.iter().map(|p| p.progress).collect::<Vec<_>>(),
            vec![1.0, 0.45, 0.10]
        );
        sort_peers(&mut refs, PeerSortColumn::Proto, true);
        assert_eq!(
            refs.iter()
                .map(|p| p.transport.as_str())
                .collect::<Vec<_>>(),
            vec!["TCP", "uTP", "uTP"]
        );
        sort_peers(&mut refs, PeerSortColumn::UpSpeed, false);
        assert_eq!(
            refs.iter().map(|p| p.upload_rate_bps).collect::<Vec<_>>(),
            vec![64_000, 12_000, 5_000]
        );
    }

    #[test]
    fn speed_sample_aligns_payload_with_verified_torrent_rates_and_isolates_overhead() {
        let idle_torrent = TorrentSnapshot {
            info_hash: InfoHash::new([0x11; 20]),
            name: "sample.iso".to_owned(),
            status: TorrentStatus::Downloading,
            priority: TorrentPriority::Normal,
            label: None,
            total_bytes: 1024,
            downloaded_bytes: 0,
            uploaded_bytes: 0,
            remaining_bytes: 1024,
            download_rate_bps: 0,
            upload_rate_bps: 0,
            connected_peers: 2,
            seeds: 1,
            progress: 0.0,
            save_dir: std::path::PathBuf::from("/tmp"),
            save_path: std::path::PathBuf::from("/tmp/sample.iso"),
            piece_length: 1024,
            num_pieces: 1,
            completed_pieces: 0,
            pieces: Bitfield::new(1),
            elapsed_secs: 5,
            trackers: Vec::new(),
            peers: Vec::new(),
            files: Vec::new(),
            properties: TorrentProperties::default(),
            sequential_download: false,
            queue_position: 1,
            added_at: None,
            completed_at: None,
            streaming_file_index: None,
            stream_url: None,
        };

        // Unverified / rejected socket traffic shows up only on overhead, never on payload Download.
        let snap = EngineSnapshot {
            torrents: vec![idle_torrent.clone()],
            payload_down_rate_bps: 0,
            payload_up_rate_bps: 0,
            overhead_down_rate_bps: 480_000,
            overhead_up_rate_bps: 2_400,
            ..EngineSnapshot::default()
        };
        let sample = speed_sample_from_snapshot(&snap);
        assert_eq!(sample.down_bps, 0);
        assert_eq!(sample.up_bps, 0);
        assert_eq!(sample.down_incl_overhead_bps, 480_000);
        assert_eq!(sample.up_incl_overhead_bps, 2_400);

        // Verified download rate appears on both payload Download and incl. overhead.
        let mut active = idle_torrent;
        active.download_rate_bps = 1_500_000;
        active.upload_rate_bps = 80_000;
        let snap_active = EngineSnapshot {
            torrents: vec![active],
            payload_down_rate_bps: 1_500_000,
            payload_up_rate_bps: 80_000,
            overhead_down_rate_bps: 12_000,
            overhead_up_rate_bps: 4_000,
            ..EngineSnapshot::default()
        };
        let sample_active = speed_sample_from_snapshot(&snap_active);
        assert_eq!(sample_active.down_bps, 1_500_000);
        assert_eq!(sample_active.up_bps, 80_000);
        assert_eq!(sample_active.down_incl_overhead_bps, 1_512_000);
        assert_eq!(sample_active.up_incl_overhead_bps, 84_000);
    }

    #[test]
    fn step_selection_handles_empty_and_missing_current() {
        let h0 = InfoHash::new([0x01; 20]);
        let h1 = InfoHash::new([0x02; 20]);
        let h2 = InfoHash::new([0x03; 20]);
        let unknown = InfoHash::new([0xFF; 20]);
        let visible = [h0, h1, h2];

        // Empty list always yields None.
        assert_eq!(step_selection(None, &[], 1), None);
        assert_eq!(step_selection(Some(h0), &[], -1), None);
        assert_eq!(apply_selection_nav(Some(h0), &[], SelectionNav::Home), None);
        assert_eq!(apply_selection_nav(None, &[], SelectionNav::End), None);

        // No current selection: ArrowDown selects first, ArrowUp selects last.
        assert_eq!(step_selection(None, &visible, 1), Some(h0));
        assert_eq!(step_selection(None, &visible, -1), Some(h2));
        assert_eq!(
            apply_selection_nav(None, &visible, SelectionNav::Home),
            Some(h0)
        );
        assert_eq!(
            apply_selection_nav(None, &visible, SelectionNav::End),
            Some(h2)
        );

        // Stale / filtered-out selection recovers cleanly to first or last.
        assert_eq!(step_selection(Some(unknown), &visible, 1), Some(h0));
        assert_eq!(step_selection(Some(unknown), &visible, -1), Some(h2));
    }

    #[test]
    fn step_selection_steps_and_clamps_at_bounds() {
        let h0 = InfoHash::new([0x10; 20]);
        let h1 = InfoHash::new([0x20; 20]);
        let h2 = InfoHash::new([0x30; 20]);
        let visible = [h0, h1, h2];

        // ArrowDown steps forward and clamps at the last item.
        assert_eq!(step_selection(Some(h0), &visible, 1), Some(h1));
        assert_eq!(step_selection(Some(h1), &visible, 1), Some(h2));
        assert_eq!(step_selection(Some(h2), &visible, 1), Some(h2));

        // ArrowUp steps backward and clamps at the first item.
        assert_eq!(step_selection(Some(h2), &visible, -1), Some(h1));
        assert_eq!(step_selection(Some(h1), &visible, -1), Some(h0));
        assert_eq!(step_selection(Some(h0), &visible, -1), Some(h0));

        // Home and End jump directly to the top/bottom bounds.
        assert_eq!(
            apply_selection_nav(Some(h1), &visible, SelectionNav::Home),
            Some(h0)
        );
        assert_eq!(
            apply_selection_nav(Some(h0), &visible, SelectionNav::End),
            Some(h2)
        );

        // Extreme deltas saturate without overflow or panic.
        assert_eq!(step_selection(Some(h1), &visible, isize::MAX), Some(h2));
        assert_eq!(step_selection(Some(h1), &visible, isize::MIN), Some(h0));
    }

    #[test]
    fn should_pause_on_toggle_matches_active_and_inactive_statuses() {
        assert!(should_pause_on_toggle(TorrentStatus::FetchingMetadata));
        assert!(should_pause_on_toggle(TorrentStatus::Checking));
        assert!(should_pause_on_toggle(TorrentStatus::Queued));
        assert!(should_pause_on_toggle(TorrentStatus::Downloading));
        assert!(should_pause_on_toggle(TorrentStatus::Seeding));

        assert!(!should_pause_on_toggle(TorrentStatus::Paused));
        assert!(!should_pause_on_toggle(TorrentStatus::Stopped));
        assert!(!should_pause_on_toggle(TorrentStatus::Error));
    }

    #[test]
    fn status_bar_text_formats_seeding_finished_and_partial_percentages() {
        assert_eq!(
            format_status_bar_text(TorrentStatus::Seeding, 1.0),
            "Seeding"
        );
        assert_eq!(
            format_status_bar_text(TorrentStatus::Stopped, 1.0),
            "Finished"
        );
        assert_eq!(
            format_status_bar_text(TorrentStatus::Paused, 1.0),
            "Finished"
        );
        assert_eq!(
            format_status_bar_text(TorrentStatus::Downloading, 0.777),
            "Downloading 77.7%"
        );
        assert_eq!(
            format_status_bar_text(TorrentStatus::Stopped, 0.264),
            "Stopped 26.4%"
        );
        assert_eq!(
            format_status_bar_text(TorrentStatus::Paused, 0.5),
            "Paused 50.0%"
        );
        assert_eq!(
            format_status_bar_text(TorrentStatus::Checking, 0.42),
            "Checking 42.0%"
        );
        assert_eq!(format_status_bar_text(TorrentStatus::Error, 0.2), "Error");
        assert_eq!(format_rate_limit(0), "∞");
        assert_eq!(format_rate_limit(512), "512 kB/s");
    }

    #[test]
    fn pending_magnet_auto_stream_waits_for_metadata_then_selects_primary_media_file() {
        use super::{
            file_piece_readiness_at, format_playback_time, resolve_pending_magnet_streams,
            PendingStreamResolution, StreamLaunchMode,
        };
        use bt_core::{FilePriority, FileSnapshot};
        use std::collections::HashMap;

        let h_media = InfoHash::new([0x11; 20]);
        let h_nomedia = InfoHash::new([0x22; 20]);
        let h_removed = InfoHash::new([0x33; 20]);

        let make_snap =
            |hash: InfoHash, name: &str, status: TorrentStatus, files: Vec<FileSnapshot>| {
                TorrentSnapshot {
                    info_hash: hash,
                    name: name.to_owned(),
                    status,
                    priority: TorrentPriority::Normal,
                    label: None,
                    total_bytes: files.iter().map(|f| f.size).sum(),
                    downloaded_bytes: 0,
                    uploaded_bytes: 0,
                    remaining_bytes: files.iter().map(|f| f.size).sum(),
                    download_rate_bps: 0,
                    upload_rate_bps: 0,
                    connected_peers: 0,
                    seeds: 0,
                    progress: 0.0,
                    save_dir: std::path::PathBuf::from("/tmp"),
                    save_path: std::path::PathBuf::from("/tmp/sample"),
                    piece_length: 1024,
                    num_pieces: 6,
                    completed_pieces: 0,
                    pieces: Bitfield::new(6),
                    elapsed_secs: 0,
                    trackers: Vec::new(),
                    peers: Vec::new(),
                    files,
                    properties: TorrentProperties::default(),
                    sequential_download: false,
                    queue_position: 1,
                    added_at: None,
                    completed_at: None,
                    streaming_file_index: None,
                    stream_url: None,
                }
            };

        let mut pending = HashMap::new();
        pending.insert(h_media, StreamLaunchMode::OpenPlayer);
        pending.insert(h_nomedia, StreamLaunchMode::CopyUrl);
        pending.insert(h_removed, StreamLaunchMode::OpenPlayer);

        // Step 1: magnet still fetching metadata -> stays queued; removed torrent is cleaned up.
        let mut torrents = vec![
            make_snap(
                h_media,
                "Pending Movie",
                TorrentStatus::FetchingMetadata,
                Vec::new(),
            ),
            make_snap(
                h_nomedia,
                "Pending Docs",
                TorrentStatus::FetchingMetadata,
                Vec::new(),
            ),
        ];
        let step1 = resolve_pending_magnet_streams(&mut pending, &torrents);
        assert_eq!(
            step1,
            vec![PendingStreamResolution::TorrentRemoved {
                info_hash: h_removed,
            }]
        );
        assert!(pending.contains_key(&h_media));
        assert!(pending.contains_key(&h_nomedia));

        // Step 2: metadata arrives -> primary (largest) media file is selected for auto-stream,
        // and non-media torrent reports NoMediaFound.
        torrents[0].status = TorrentStatus::Downloading;
        torrents[0].files = vec![
            FileSnapshot {
                path: "Movie/README.txt".to_owned(),
                size: 512,
                selected: true,
                priority: FilePriority::Normal,
            },
            FileSnapshot {
                path: "Movie/trailer.mp4".to_owned(),
                size: 1024,
                selected: true,
                priority: FilePriority::Normal,
            },
            FileSnapshot {
                path: "Movie/feature.mkv".to_owned(),
                size: 4096,
                selected: true,
                priority: FilePriority::Normal,
            },
        ];
        torrents[1].status = TorrentStatus::Downloading;
        torrents[1].files = vec![FileSnapshot {
            path: "Docs/manual.pdf".to_owned(),
            size: 2048,
            selected: true,
            priority: FilePriority::Normal,
        }];

        let step2 = resolve_pending_magnet_streams(&mut pending, &torrents);
        assert!(pending.is_empty());
        assert_eq!(
            step2,
            vec![
                PendingStreamResolution::Ready {
                    info_hash: h_media,
                    file_index: 2,
                    mode: StreamLaunchMode::OpenPlayer,
                },
                PendingStreamResolution::NoMediaFound {
                    info_hash: h_nomedia,
                    name: "Pending Docs".to_owned(),
                },
            ]
        );

        // Verify piece readiness calculation for file_index 2 (bytes 1536..5632 -> pieces 1..=5).
        torrents[0].pieces.set_piece(1);
        torrents[0].pieces.set_piece(5);
        let r_partial = file_piece_readiness_at(&torrents[0], 2, None);
        assert_eq!(r_partial.verified, 2);
        assert_eq!(r_partial.total, 5);
        assert!(r_partial.head_ready);
        assert!(r_partial.tail_ready);
        assert!(!r_partial.initial_buffer_ready);
        assert_eq!(r_partial.initial_buffer_verified, 2);
        assert_eq!(r_partial.initial_buffer_total, 5);
        assert!((r_partial.buffer_fraction - 0.4).abs() < 1e-5);

        // Once all initial buffer pieces (1..=5) verify, initial_buffer_ready becomes true.
        for p in 2..=4 {
            torrents[0].pieces.set_piece(p);
        }
        let r_ready = file_piece_readiness_at(&torrents[0], 2, None);
        assert!(r_ready.initial_buffer_ready);
        assert!((r_ready.buffer_fraction - 1.0).abs() < 1e-5);

        assert_eq!(format_playback_time(0.0), "00:00");
        assert_eq!(format_playback_time(75.4), "01:15");
        assert_eq!(format_playback_time(3661.9), "1:01:01");
        assert_eq!(format_playback_time(-5.0), "00:00");
    }

    #[test]
    fn multi_selection_plain_click_ctrl_toggle_shift_range_and_select_all() {
        let h0 = [0x01; 20];
        let h1 = [0x02; 20];
        let h2 = [0x03; 20];
        let h3 = [0x04; 20];
        let h4 = [0x05; 20];
        let visible = [h0, h1, h2, h3, h4];

        let mut sel = TorrentSelection::default();
        assert!(sel.is_empty());

        // Plain click selects only the clicked row and sets both primary and anchor.
        sel.select_plain(h1);
        assert_eq!(sel.len(), 1);
        assert!(sel.contains(InfoHash::new(h1)));
        assert_eq!(sel.primary_selected, Some(h1));
        assert_eq!(sel.selection_anchor, Some(h1));

        // Plain click on another row replaces selection.
        sel.select_plain(h2);
        assert_eq!(sel.len(), 1);
        assert!(!sel.contains(InfoHash::new(h1)));
        assert!(sel.contains(InfoHash::new(h2)));
        assert_eq!(sel.primary_selected, Some(h2));
        assert_eq!(sel.selection_anchor, Some(h2));

        // Ctrl+Click adds another row while preserving the existing one.
        sel.toggle_ctrl(h4);
        assert_eq!(sel.len(), 2);
        assert!(sel.contains(InfoHash::new(h2)));
        assert!(sel.contains(InfoHash::new(h4)));
        assert_eq!(sel.primary_selected, Some(h4));
        assert_eq!(sel.selection_anchor, Some(h4));

        // Ctrl+Click on an already selected row toggles it off and updates primary/anchor.
        sel.toggle_ctrl(h4);
        assert_eq!(sel.len(), 1);
        assert!(sel.contains(InfoHash::new(h2)));
        assert!(!sel.contains(InfoHash::new(h4)));
        assert_eq!(sel.primary_selected, Some(h2));
        assert_eq!(sel.selection_anchor, Some(h2));

        // Shift+Click top-to-bottom from anchor h1 to h3 selects h1..=h3.
        sel.select_plain(h1);
        sel.select_range_shift(h3, &visible);
        assert_eq!(sel.len(), 3);
        assert!(!sel.contains(InfoHash::new(h0)));
        assert!(sel.contains(InfoHash::new(h1)));
        assert!(sel.contains(InfoHash::new(h2)));
        assert!(sel.contains(InfoHash::new(h3)));
        assert!(!sel.contains(InfoHash::new(h4)));
        assert_eq!(sel.primary_selected, Some(h3));
        assert_eq!(sel.selection_anchor, Some(h1));

        // Shift+Click bottom-to-top from anchor h3 to h0 selects h0..=h3.
        sel.select_plain(h3);
        sel.select_range_shift(h0, &visible);
        assert_eq!(sel.len(), 4);
        assert!(sel.contains(InfoHash::new(h0)));
        assert!(sel.contains(InfoHash::new(h1)));
        assert!(sel.contains(InfoHash::new(h2)));
        assert!(sel.contains(InfoHash::new(h3)));
        assert!(!sel.contains(InfoHash::new(h4)));
        assert_eq!(sel.primary_selected, Some(h0));
        assert_eq!(sel.selection_anchor, Some(h3));

        // Right-clicking an already selected row preserves multi-selection and updates primary.
        sel.handle_secondary_click(h2);
        assert_eq!(sel.len(), 4);
        assert_eq!(sel.primary_selected, Some(h2));

        // Right-clicking an unselected row switches selection to only that row.
        sel.handle_secondary_click(h4);
        assert_eq!(sel.len(), 1);
        assert!(sel.contains(InfoHash::new(h4)));
        assert_eq!(sel.primary_selected, Some(h4));

        // Ctrl+A selects all currently visible rows.
        let filtered = [h1, h3, h4];
        sel.select_all(&filtered);
        assert_eq!(sel.len(), 3);
        assert!(sel.contains(InfoHash::new(h1)));
        assert!(sel.contains(InfoHash::new(h3)));
        assert!(sel.contains(InfoHash::new(h4)));
        assert!(!sel.contains(InfoHash::new(h0)));

        // Ctrl+A on an empty visible list clears selection cleanly.
        sel.select_all(&[]);
        assert!(sel.is_empty());
        assert_eq!(sel.primary_selected, None);
        assert_eq!(sel.selection_anchor, None);

        // Pruning removes deleted torrents and repairs primary/anchor.
        sel.select_all(&visible);
        let live: HashSet<[u8; 20]> = [h2, h4].into_iter().collect();
        sel.prune(&live);
        assert_eq!(sel.len(), 2);
        assert!(sel.primary_selected.is_some_and(|h| live.contains(&h)));
        assert!(sel.selection_anchor.is_some_and(|h| live.contains(&h)));
    }

    #[test]
    fn text_edit_char_range_splice_handles_unicode_and_selection_replacement() {
        let mut s = "magnet:?dn=café&xt=abc".to_owned();
        // Select "café" (char indices 11..15)
        let selected = slice_char_range(&s, 11, 15);
        assert_eq!(selected, "café");

        // Replace selection with pasted text
        let cursor = splice_char_range(&mut s, 11, 15, "ubuntu");
        assert_eq!(s, "magnet:?dn=ubuntu&xt=abc");
        assert_eq!(cursor, 17);

        // Insert at cursor when selection is empty (collapsed range)
        let cursor2 = splice_char_range(&mut s, cursor, cursor, "-24");
        assert_eq!(s, "magnet:?dn=ubuntu-24&xt=abc");
        assert_eq!(cursor2, 20);

        // Cut removes selected range and returns start index
        let cursor3 = splice_char_range(&mut s, 11, 20, "");
        assert_eq!(s, "magnet:?dn=&xt=abc");
        assert_eq!(cursor3, 11);
    }

    #[test]
    fn add_torrent_file_columns_initialize_and_clamp_resize_bounds() {
        let mut cols = AddTorrentFileColumns::default();
        cols.ensure_initialized(560.0, 1.0);
        assert!(cols.initialized);
        let init_name = cols.name;
        let init_path = cols.path;
        let init_size = cols.size;
        assert!((ADD_FILE_NAME_MIN..=ADD_FILE_NAME_MAX).contains(&init_name));
        assert!((ADD_FILE_PATH_MIN..=ADD_FILE_PATH_MAX).contains(&init_path));
        assert!((ADD_FILE_SIZE_MIN..=ADD_FILE_SIZE_MAX).contains(&init_size));

        // Second call preserves user-resized widths while dialog stays open.
        cols.resize_name(40.0);
        cols.resize_path(-20.0);
        cols.resize_size(16.0);
        let resized = cols;
        cols.ensure_initialized(800.0, 1.2);
        assert_eq!(cols, resized);

        // Extreme drags clamp cleanly to min/max bounds without underflow or overlap.
        cols.resize_name(-10_000.0);
        assert_eq!(cols.name, ADD_FILE_NAME_MIN);
        cols.resize_name(10_000.0);
        assert_eq!(cols.name, ADD_FILE_NAME_MAX);

        cols.resize_path(-10_000.0);
        assert_eq!(cols.path, ADD_FILE_PATH_MIN);
        cols.resize_path(10_000.0);
        assert_eq!(cols.path, ADD_FILE_PATH_MAX);

        cols.resize_size(-10_000.0);
        assert_eq!(cols.size, ADD_FILE_SIZE_MIN);
        cols.resize_size(10_000.0);
        assert_eq!(cols.size, ADD_FILE_SIZE_MAX);
    }

    #[test]
    fn add_torrent_header_tristate_selection_tracks_all_partial_none_and_toggles() {
        let mut files = vec![
            DialogFileEntry {
                name: "a.mkv".to_owned(),
                path: "pack/a.mkv".to_owned(),
                size: 100,
                selected: true,
            },
            DialogFileEntry {
                name: "b.mkv".to_owned(),
                path: "pack/b.mkv".to_owned(),
                size: 200,
                selected: true,
            },
        ];

        assert_eq!(files_selection_state(&files), FileSelectionState::All);
        assert!(!next_select_all_state(FileSelectionState::All));

        files[0].selected = false;
        assert_eq!(files_selection_state(&files), FileSelectionState::Partial);
        assert!(next_select_all_state(FileSelectionState::Partial));

        files[1].selected = false;
        assert_eq!(files_selection_state(&files), FileSelectionState::None);
        assert!(next_select_all_state(FileSelectionState::None));
    }
}
