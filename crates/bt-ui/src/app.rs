//! BitTorrent Classic–style `eframe` / `egui` frontend.
//!
//! Strictly pure UI: depends only on `bt-core`, `eframe`, `egui`, `egui_extras`, and `rfd`.
//! Communicates with the engine and OS file utilities exclusively through [`EngineBridge`].

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use bt_core::{
    AddTorrentOptions, CreateTorrentOptions, EngineCommand, EngineEvent, EngineSettings,
    EngineSnapshot, FileMode, InfoHash, MagnetLink, Metainfo, TorrentPriority, TorrentSnapshot,
    TorrentStatus,
};
use egui::{Align, Color32, Layout, Pos2, Rect, RichText, Sense, Stroke, StrokeKind, Vec2};
use egui_extras::{Column, TableBuilder};

use crate::flags;
use crate::format::{
    format_bytes, format_duration, format_eta, format_ratio, format_speed, format_speed_or_empty,
};
use crate::icons::{self, Icon};
use crate::launch::LaunchInput;
use crate::modals::{
    find_existing_target_paths, render_create_torrent_modal, render_existing_files_modal,
    render_files_tree_tab, render_preferences_modal, render_properties_modal,
    render_remove_confirm_modal, CreateTorrentAction, CreateTorrentDialog, CreateTorrentJob,
    ExistingFilesAction, FilesTabAction, PrefsTab, PropertiesDialog, RemoveConfirmAction,
    RemoveConfirmDialog,
};
use crate::tray::{send_completion_notification, TrayCommand, TrayController};
use crate::PeercraftUi;

const SPEED_HISTORY_CAPACITY: usize = 90;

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
    Speed,
    Logger,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SortColumn {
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
}

struct LogEntry {
    pub torrent_id: Option<InfoHash>,
    pub message: String,
}

#[derive(Debug, Clone, Copy)]
struct SpeedSample {
    down_bps: u64,
    up_bps: u64,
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

    // Navigation & selection
    category: SidebarCategory,
    selected_label: Option<String>,
    selected_hash: Option<InfoHash>,
    selected_peer_addr: Option<String>,
    selected_tracker_url: Option<String>,
    queue_order: Vec<InfoHash>,
    pending_top_hashes: Vec<InfoHash>,
    detail_tab: DetailTab,

    // Sorting & search filter
    sort_col: SortColumn,
    sort_asc: bool,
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
    show_preferences_modal: bool,
    show_about_modal: bool,
    download_dir_input: String,

    // Live telemetry & logger
    speed_history: VecDeque<SpeedSample>,
    last_sample_at: Instant,
    logs: VecDeque<LogEntry>,
    filter_logs_selected: bool,

    // External CLI %U & single-instance IPC inputs
    pending_launch_inputs: VecDeque<LaunchInput>,
    ipc_rx: Option<mpsc::Receiver<LaunchInput>>,

    // System tray & desktop notifications
    tray: Option<TrayController>,
    tray_rx: Option<mpsc::Receiver<TrayCommand>>,
    tray_repaint_ctx: Arc<Mutex<Option<egui::Context>>>,
    notify_err_tx: mpsc::Sender<String>,
    notify_err_rx: mpsc::Receiver<String>,
    window_hidden: bool,
    hidden_since: Option<Instant>,
    quitting: bool,
}

impl PeercraftApp {
    pub fn new(
        cc: &eframe::CreationContext<'_>,
        default_download_dir: PathBuf,
        settings: EngineSettings,
        bridge: Box<dyn EngineBridge>,
    ) -> Self {
        let mut visuals = egui::Visuals::light();
        visuals.selection.bg_fill = Color32::from_rgb(0, 120, 215);
        cc.egui_ctx.set_visuals(visuals);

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
            dark_mode: false,
            category: SidebarCategory::All,
            selected_label: None,
            selected_hash: None,
            selected_peer_addr: None,
            selected_tracker_url: None,
            queue_order: Vec::new(),
            pending_top_hashes: Vec::new(),
            detail_tab: DetailTab::Info,
            sort_col: SortColumn::Queue,
            sort_asc: true,
            search_query: String::new(),
            focus_search_requested: false,
            add_dialog: None,
            existing_files_warning: None,
            create_torrent_dialog: None,
            properties_dialog: None,
            label_modal: None,
            confirm_remove: None,
            show_magnet_prompt: false,
            show_preferences_modal: false,
            show_about_modal: false,
            download_dir_input: dir_str,
            speed_history: VecDeque::with_capacity(SPEED_HISTORY_CAPACITY),
            last_sample_at: Instant::now(),
            logs,
            filter_logs_selected: false,
            pending_launch_inputs: VecDeque::new(),
            ipc_rx: None,
            tray: None,
            tray_rx: None,
            tray_repaint_ctx,
            notify_err_tx,
            notify_err_rx,
            window_hidden: false,
            hidden_since: None,
            quitting: false,
        }
    }

    /// Spawns the native Linux StatusNotifierItem tray icon if supported by the desktop session.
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
        if std::env::var_os("DISPLAY").is_some() {
            ctx.send_viewport_cmd(egui::ViewportCommand::Visible(false));
        } else {
            ctx.send_viewport_cmd(egui::ViewportCommand::Minimized(true));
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
        if std::env::var_os("DISPLAY").is_none() {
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
            painter.text(
                screen.center(),
                egui::Align2::CENTER_CENTER,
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
        if let Some(sel) = self.selected_hash {
            if !snapshot.torrents.iter().any(|t| t.info_hash == sel) {
                self.selected_hash = None;
            }
        }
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
            let (down_bps, up_bps) = self.global_speeds();
            if self.speed_history.len() == SPEED_HISTORY_CAPACITY {
                self.speed_history.pop_front();
            }
            self.speed_history
                .push_back(SpeedSample { down_bps, up_bps });
        }
    }

    fn flush_commands(&mut self) {
        for cmd in self.ui.drain_commands() {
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

    fn move_selected(&mut self, delta: isize) {
        let Some(sel) = self.selected_hash else {
            return;
        };
        self.bridge.send_command(EngineCommand::MoveQueue {
            info_hash: sel,
            delta: delta as i32,
        });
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
                SortColumn::Queue => a
                    .queue_position
                    .cmp(&b.queue_position)
                    .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase())),
                SortColumn::Name => a.name.to_lowercase().cmp(&b.name.to_lowercase()),
                SortColumn::Size => selected_total_bytes(a).cmp(&selected_total_bytes(b)),
                SortColumn::Status => status_label(a.status)
                    .cmp(status_label(b.status))
                    .then_with(|| a.progress.total_cmp(&b.progress)),
                SortColumn::Seeds => a.seeds.cmp(&b.seeds),
                SortColumn::Peers => a.connected_peers.cmp(&b.connected_peers),
                SortColumn::DownSpeed => a.download_rate_bps.cmp(&b.download_rate_bps),
                SortColumn::UpSpeed => a.upload_rate_bps.cmp(&b.upload_rate_bps),
                SortColumn::Eta => eta_secs(a).cmp(&eta_secs(b)),
                SortColumn::Ratio => ratio_f64(a).total_cmp(&ratio_f64(b)),
            };
            if self.sort_asc {
                ord
            } else {
                ord.reverse()
            }
        });
        rows
    }

    fn apply_theme(&self, ctx: &egui::Context) {
        let mut visuals = if self.dark_mode {
            egui::Visuals::dark()
        } else {
            egui::Visuals::light()
        };
        visuals.selection.bg_fill = Color32::from_rgb(0, 120, 215);
        ctx.set_visuals(visuals);
    }

    fn render_menu_bar(&mut self, ctx: &egui::Context) {
        egui::TopBottomPanel::top("menu_bar")
            .exact_height(24.0)
            .show(ctx, |ui| {
                egui::menu::bar(ui, |ui| {
                    ui.menu_button("File", |ui| {
                        if ui.button("Add Torrent...").clicked() {
                            ui.close_menu();
                            self.open_torrent_file_dialog();
                        }
                        if ui.button("Add Torrent from URL...").clicked() {
                            self.show_magnet_prompt = true;
                            ui.close_menu();
                        }
                        if ui.button("Create Torrent...").clicked() {
                            if self.create_torrent_dialog.is_none() {
                                self.create_torrent_dialog = Some(CreateTorrentDialog::default());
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
                        if ui.button("Preferences...").clicked() {
                            self.show_preferences_modal = true;
                            ui.close_menu();
                        }
                        ui.separator();
                        if ui.checkbox(&mut self.dark_mode, "Dark Theme").changed() {
                            self.apply_theme(ctx);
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
        if ctx.input_mut(|i| i.consume_key(egui::Modifiers::COMMAND, egui::Key::F)) {
            self.show_toolbar = true;
            self.focus_search_requested = true;
        }
        if !self.show_toolbar {
            return;
        }
        egui::TopBottomPanel::top("toolbar")
            .exact_height(32.0)
            .show(ctx, |ui| {
                ui.horizontal_centered(|ui| {
                    ui.spacing_mut().item_spacing.x = 4.0;
                    let has_sel = self.selected_hash.is_some();

                    if icons::toolbar_button(ui, Icon::AddTorrent, "Add .torrent", true).clicked() {
                        self.open_torrent_file_dialog();
                    }
                    if icons::toolbar_button(ui, Icon::AddUrl, "Add URL / Magnet", true).clicked() {
                        self.show_magnet_prompt = true;
                    }
                    ui.separator();
                    if icons::toolbar_button(ui, Icon::Remove, "Remove", has_sel).clicked() {
                        if let Some(h) = self.selected_hash {
                            let name = self
                                .ui
                                .snapshot
                                .torrents
                                .iter()
                                .find(|t| t.info_hash == h)
                                .map(|t| t.name.clone())
                                .unwrap_or_else(|| h.to_hex());
                            self.confirm_remove = Some(RemoveConfirmDialog::new(vec![(h, name)]));
                        }
                    }
                    if icons::toolbar_button(ui, Icon::Start, "Start", has_sel).clicked() {
                        if let Some(h) = self.selected_hash {
                            self.ui.resume_torrent(h);
                        }
                    }
                    if icons::toolbar_button(ui, Icon::Pause, "Pause", has_sel).clicked() {
                        if let Some(h) = self.selected_hash {
                            self.ui.pause_torrent(h);
                        }
                    }
                    if icons::toolbar_button(ui, Icon::Stop, "Stop", has_sel).clicked() {
                        if let Some(h) = self.selected_hash {
                            self.ui.stop_torrent(h);
                        }
                    }
                    ui.separator();
                    if icons::toolbar_button(ui, Icon::MoveUp, "Move Up Queue", has_sel).clicked() {
                        self.move_selected(-1);
                    }
                    if icons::toolbar_button(ui, Icon::MoveDown, "Move Down Queue", has_sel)
                        .clicked()
                    {
                        self.move_selected(1);
                    }
                    ui.separator();
                    if icons::toolbar_button(ui, Icon::Preferences, "Preferences", true).clicked() {
                        self.show_preferences_modal = true;
                    }

                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        let theme_icon = if self.dark_mode {
                            Icon::ThemeLight
                        } else {
                            Icon::ThemeDark
                        };
                        if icons::toolbar_button(ui, theme_icon, "Toggle Light / Dark Theme", true)
                            .clicked()
                        {
                            self.dark_mode = !self.dark_mode;
                            self.apply_theme(ctx);
                        }

                        ui.add_space(4.0);
                        ui.push_id("toolbar_search_clear", |ui| {
                            let clear_resp = ui.add_visible(
                                !self.search_query.is_empty(),
                                egui::Button::new("×").min_size(Vec2::new(20.0, 20.0)),
                            );
                            if !self.search_query.is_empty()
                                && clear_resp.on_hover_text("Clear filter (Esc)").clicked()
                            {
                                self.search_query.clear();
                            }
                        });
                        let search_resp = ui.add(
                            egui::TextEdit::singleline(&mut self.search_query)
                                .id(egui::Id::new("toolbar_search_filter"))
                                .hint_text("Filter torrents...")
                                .desired_width(180.0),
                        );
                        if self.focus_search_requested {
                            search_resp.request_focus();
                            self.focus_search_requested = false;
                        }
                        if search_resp.has_focus()
                            && ctx.input_mut(|i| {
                                i.consume_key(egui::Modifiers::NONE, egui::Key::Escape)
                            })
                        {
                            self.search_query.clear();
                            search_resp.surrender_focus();
                        }
                    });
                });
            });
    }

    fn render_sidebar(&mut self, ctx: &egui::Context) {
        if !self.show_sidebar {
            return;
        }
        egui::SidePanel::left("category_sidebar")
            .resizable(true)
            .default_width(180.0)
            .min_width(130.0)
            .max_width(300.0)
            .show(ctx, |ui| {
                ui.add_space(4.0);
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

                for (cat, icon, label) in categories {
                    let count = self.category_count(cat);
                    let selected = self.category == cat && self.selected_label.is_none();
                    let clicked = ui
                        .horizontal(|ui| {
                            icons::inline_icon(ui, icon, 14.0, None);
                            ui.selectable_label(selected, format!("{label} ({count})"))
                                .clicked()
                        })
                        .inner;
                    if clicked {
                        self.category = cat;
                        self.selected_label = None;
                    }
                }

                ui.add_space(6.0);
                ui.separator();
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

                egui::CollapsingHeader::new("Custom Labels")
                    .default_open(true)
                    .show(ui, |ui| {
                        for lbl in &labels_snapshot {
                            let count = self.label_count(lbl);
                            let selected = self.selected_label.as_deref() == Some(lbl.as_str());
                            let resp = ui
                                .horizontal(|ui| {
                                    icons::inline_icon(ui, Icon::CatLabels, 13.0, None);
                                    ui.selectable_label(selected, format!("{lbl} ({count})"))
                                })
                                .inner;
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
                    });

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
        let peers = self.total_connected_peers();
        let dht_nodes = if self.settings.enable_dht {
            self.ui.snapshot.dht_nodes
        } else {
            0
        };
        let active = peers > 0 || down_bps > 0 || up_bps > 0;

        egui::TopBottomPanel::bottom("status_bar")
            .exact_height(22.0)
            .show(ctx, |ui| {
                ui.horizontal_centered(|ui| {
                    let (icon, label) = if active {
                        (Icon::StatusConnected, "Connected")
                    } else {
                        (Icon::StatusIdle, "Idle")
                    };
                    icons::inline_icon(ui, icon, 11.0, None);
                    ui.label(label);
                    ui.separator();
                    ui.label(format!("DHT: {dht_nodes} nodes"));
                    ui.separator();
                    ui.label(format!("Peers: {peers}"));
                    ui.separator();
                    ui.label(format!("D: {}", format_speed(down_bps)));
                    ui.separator();
                    ui.label(format!("U: {}", format_speed(up_bps)));
                });
            });
    }

    fn render_detail_pane(&mut self, ctx: &egui::Context) {
        if !self.show_details {
            return;
        }
        let selected = self
            .selected_hash
            .and_then(|h| self.ui.snapshot.torrents.iter().find(|t| t.info_hash == h))
            .cloned();

        let mut peer_action: Option<EngineCommand> = None;
        let mut copy_peer: Option<String> = None;
        let mut edit_trackers_for: Option<TorrentSnapshot> = None;
        let mut open_file_req: Option<PathBuf> = None;
        let mut open_folder_req: Option<PathBuf> = None;

        egui::TopBottomPanel::bottom("detail_pane")
            .resizable(true)
            .default_height(220.0)
            .min_height(130.0)
            .max_height(500.0)
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    let tabs = [
                        (DetailTab::Info, Icon::TabInfo, "Info"),
                        (DetailTab::Trackers, Icon::TabTrackers, "Trackers"),
                        (DetailTab::Peers, Icon::TabPeers, "Peers"),
                        (DetailTab::Pieces, Icon::TabPieces, "Pieces"),
                        (DetailTab::Files, Icon::TabFiles, "Files"),
                        (DetailTab::Speed, Icon::TabSpeed, "Speed"),
                        (DetailTab::Logger, Icon::TabLogger, "Logger"),
                    ];
                    for (tab, icon, label) in tabs {
                        let is_active = self.detail_tab == tab;
                        let clicked = ui
                            .horizontal(|ui| {
                                ui.spacing_mut().item_spacing.x = 3.0;
                                icons::inline_icon(ui, icon, 13.0, None);
                                ui.selectable_label(is_active, label).clicked()
                            })
                            .inner;
                        if clicked {
                            self.detail_tab = tab;
                        }
                    }
                });
                ui.separator();

                // auto_shrink([false, false]) guarantees switching tabs never collapses or resets panel height.
                egui::ScrollArea::both()
                    .id_salt(("detail_tab_scroll", self.detail_tab as u8))
                    .auto_shrink([false, false])
                    .show(ui, |ui| match self.detail_tab {
                        DetailTab::Info => render_info_tab(ui, selected.as_ref()),
                        DetailTab::Trackers => render_trackers_tab(
                            ui,
                            selected.as_ref(),
                            &mut self.selected_tracker_url,
                            &mut peer_action,
                            &mut edit_trackers_for,
                        ),
                        DetailTab::Peers => render_peers_tab(
                            ui,
                            selected.as_ref(),
                            &mut self.selected_peer_addr,
                            &mut peer_action,
                            &mut copy_peer,
                        ),
                        DetailTab::Pieces => render_pieces_tab(ui, selected.as_ref()),
                        DetailTab::Files => {
                            if let Some(action) = render_files_tree_tab(ui, selected.as_ref()) {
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
                                }
                            }
                        }
                        DetailTab::Speed => render_speed_tab(ui, &self.speed_history),
                        DetailTab::Logger => render_logger_tab(
                            ui,
                            &self.logs,
                            self.selected_hash,
                            &mut self.filter_logs_selected,
                        ),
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
        if let Some(path) = open_file_req {
            if let Err(err) = self.bridge.open_file(&path) {
                self.push_log(self.selected_hash, format!("[files] {err}"));
            }
        }
        if let Some(path) = open_folder_req {
            if let Err(err) = self.bridge.open_in_folder(&path) {
                self.push_log(self.selected_hash, format!("[files] {err}"));
            }
        }
    }

    fn render_torrent_table(&mut self, ctx: &egui::Context) {
        let rows = self.filtered_sorted_torrents();
        let dark = self.dark_mode;

        egui::CentralPanel::default().show(ctx, |ui| {
            let headers = [
                (SortColumn::Queue, "#"),
                (SortColumn::Name, "Name"),
                (SortColumn::Size, "Size"),
                (SortColumn::Status, "Status"),
                (SortColumn::Seeds, "Seeds"),
                (SortColumn::Peers, "Peers"),
                (SortColumn::DownSpeed, "Down Speed"),
                (SortColumn::UpSpeed, "Up Speed"),
                (SortColumn::Eta, "ETA"),
                (SortColumn::Ratio, "Ratio"),
            ];

            let mut clicked_sort: Option<SortColumn> = None;
            let mut action_cmd: Option<EngineCommand> = None;
            let mut open_folder_path: Option<PathBuf> = None;
            let mut set_location_for: Option<(InfoHash, PathBuf)> = None;
            let mut open_details_for: Option<InfoHash> = None;
            let mut open_properties_for: Option<TorrentSnapshot> = None;
            let mut request_remove: Option<(InfoHash, String)> = None;
            let mut copy_hash: Option<String> = None;
            let mut copy_magnet_for: Option<InfoHash> = None;
            let mut save_torrent_for: Option<(InfoHash, String)> = None;
            let mut new_selection = self.selected_hash;
            let mut row_clicked = false;
            let panel_rect = ui.max_rect();
            let divider_color = if dark {
                Color32::from_gray(70)
            } else {
                Color32::from_gray(205)
            };

            // Horizontal scrolling prevents clipping right-side columns on narrow windows.
            egui::ScrollArea::horizontal()
                .id_salt("torrent_table_hscroll")
                .auto_shrink([false, false])
                .show(ui, |ui| {
                    // Suppress vertical column divider strokes on all columns except `#`.
                    ui.scope(|ui| {
                        ui.visuals_mut().widgets.noninteractive.bg_stroke = Stroke::NONE;
                        TableBuilder::new(ui)
                            .striped(true)
                            .resizable(true)
                            .cell_layout(Layout::left_to_right(Align::Center))
                            .sense(Sense::click())
                            .column(Column::initial(30.0).at_least(24.0))
                            .column(Column::initial(220.0).at_least(140.0))
                            .column(Column::initial(78.0).at_least(55.0))
                            .column(Column::initial(145.0).at_least(105.0))
                            .column(Column::initial(48.0).at_least(36.0))
                            .column(Column::initial(48.0).at_least(36.0))
                            .column(Column::initial(84.0).at_least(65.0))
                            .column(Column::initial(80.0).at_least(65.0))
                            .column(Column::initial(64.0).at_least(48.0))
                            .column(Column::initial(54.0).at_least(44.0))
                            .header(22.0, |mut header| {
                                for (idx, (col, title)) in headers.iter().enumerate() {
                                    let col = *col;
                                    let title = *title;
                                    header.col(|ui| {
                                        let clicked = ui
                                            .horizontal(|ui| {
                                                ui.spacing_mut().item_spacing.x = 3.0;
                                                let resp = ui.selectable_label(
                                                    false,
                                                    RichText::new(title).strong(),
                                                );
                                                if self.sort_col == col {
                                                    let sort_icon = if self.sort_asc {
                                                        Icon::SortAsc
                                                    } else {
                                                        Icon::SortDesc
                                                    };
                                                    icons::inline_icon(ui, sort_icon, 9.0, None);
                                                }
                                                resp.clicked()
                                            })
                                            .inner;
                                        if idx == 0 {
                                            let r = ui.max_rect();
                                            ui.painter().vline(
                                                r.right(),
                                                r.y_range(),
                                                Stroke::new(1.0_f32, divider_color),
                                            );
                                        }
                                        if clicked {
                                            clicked_sort = Some(col);
                                        }
                                    });
                                }
                            })
                            .body(|mut body| {
                                for t in &rows {
                                    let is_selected = new_selection == Some(t.info_hash);
                                    let q_num = if t.queue_position > 0 {
                                        t.queue_position
                                    } else {
                                        self.queue_index(t.info_hash)
                                    };
                                    let selected_size = selected_total_bytes(t);
                                    let remaining = selected_remaining_bytes(t);

                                    body.row(22.0, |mut row| {
                                        row.set_selected(is_selected);

                                        // All cell labels use `.selectable(false)` so hovering never shows an I-beam cursor.
                                        row.col(|ui| {
                                            cell_label(ui, &q_num.to_string());
                                            let r = ui.max_rect();
                                            ui.painter().vline(
                                                r.right(),
                                                r.y_range(),
                                                Stroke::new(1.0_f32, divider_color),
                                            );
                                        });
                                        row.col(|ui| {
                                            ui.add(
                                                egui::Label::new(&t.name)
                                                    .selectable(false)
                                                    .truncate(),
                                            );
                                        });
                                        row.col(|ui| {
                                            cell_label(ui, &format_bytes(selected_size));
                                        });
                                        row.col(|ui| {
                                            paint_status_bar(ui, t.progress, t.status, dark);
                                        });
                                        row.col(|ui| {
                                            cell_label(ui, &t.seeds.to_string());
                                        });
                                        row.col(|ui| {
                                            cell_label(ui, &t.connected_peers.to_string());
                                        });
                                        row.col(|ui| {
                                            cell_label(
                                                ui,
                                                &format_speed_or_empty(t.download_rate_bps),
                                            );
                                        });
                                        row.col(|ui| {
                                            cell_label(
                                                ui,
                                                &format_speed_or_empty(t.upload_rate_bps),
                                            );
                                        });
                                        row.col(|ui| {
                                            cell_label(
                                                ui,
                                                &format_eta(remaining, t.download_rate_bps),
                                            );
                                        });
                                        row.col(|ui| {
                                            cell_label(
                                                ui,
                                                &format_ratio(t.uploaded_bytes, t.downloaded_bytes),
                                            );
                                        });

                                        let resp = row.response();
                                        if resp.double_clicked() {
                                            new_selection = Some(t.info_hash);
                                            row_clicked = true;
                                            open_folder_path =
                                                Some(t.destination_folder_candidate());
                                        } else if resp.clicked() || resp.secondary_clicked() {
                                            new_selection = Some(t.info_hash);
                                            row_clicked = true;
                                        }
                                        resp.context_menu(|ui| {
                                            // Keep torrent selected while interacting with its context menu.
                                            row_clicked = true;
                                            if ui.button("Start").clicked() {
                                                action_cmd =
                                                    Some(EngineCommand::Resume(t.info_hash));
                                                ui.close_menu();
                                            }
                                            if ui.button("Pause").clicked() {
                                                action_cmd =
                                                    Some(EngineCommand::Pause(t.info_hash));
                                                ui.close_menu();
                                            }
                                            if ui.button("Stop").clicked() {
                                                action_cmd = Some(EngineCommand::Stop(t.info_hash));
                                                ui.close_menu();
                                            }
                                            ui.separator();
                                            if ui.button("Update Tracker").clicked() {
                                                action_cmd = Some(
                                                    EngineCommand::AnnounceAllTrackers(t.info_hash),
                                                );
                                                ui.close_menu();
                                            }
                                            let has_metadata = t.status
                                                != TorrentStatus::FetchingMetadata
                                                && t.num_pieces > 0;
                                            if ui
                                                .add_enabled(
                                                    has_metadata,
                                                    egui::Button::new("Force Recheck"),
                                                )
                                                .clicked()
                                            {
                                                action_cmd =
                                                    Some(EngineCommand::ForceRecheck(t.info_hash));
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
                                                action_cmd =
                                                    Some(EngineCommand::SetSequentialDownload {
                                                        info_hash: t.info_hash,
                                                        enabled: seq,
                                                    });
                                                ui.close_menu();
                                            }
                                            ui.menu_button("Queue", |ui| {
                                                if ui.button("Move Up").clicked() {
                                                    action_cmd = Some(EngineCommand::MoveQueue {
                                                        info_hash: t.info_hash,
                                                        delta: -1,
                                                    });
                                                    ui.close_menu();
                                                }
                                                if ui.button("Move Down").clicked() {
                                                    action_cmd = Some(EngineCommand::MoveQueue {
                                                        info_hash: t.info_hash,
                                                        delta: 1,
                                                    });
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
                                            ui.menu_button("Priority", |ui| {
                                                for prio in [
                                                    TorrentPriority::High,
                                                    TorrentPriority::Normal,
                                                    TorrentPriority::Low,
                                                ] {
                                                    let selected = t.priority == prio;
                                                    if ui
                                                        .selectable_label(selected, prio.as_str())
                                                        .clicked()
                                                    {
                                                        action_cmd =
                                                            Some(EngineCommand::SetPriority {
                                                                info_hash: t.info_hash,
                                                                priority: prio,
                                                            });
                                                        ui.close_menu();
                                                    }
                                                }
                                            });
                                            ui.menu_button("Labels", |ui| {
                                                let is_none = t.label.is_none();
                                                if ui.selectable_label(is_none, "(None)").clicked()
                                                {
                                                    action_cmd = Some(EngineCommand::SetLabel {
                                                        info_hash: t.info_hash,
                                                        label: None,
                                                    });
                                                    ui.close_menu();
                                                }
                                                for lbl in &self.settings.labels {
                                                    let selected =
                                                        t.label.as_deref() == Some(lbl.as_str());
                                                    if ui.selectable_label(selected, lbl).clicked()
                                                    {
                                                        action_cmd =
                                                            Some(EngineCommand::SetLabel {
                                                                info_hash: t.info_hash,
                                                                label: Some(lbl.clone()),
                                                            });
                                                        ui.close_menu();
                                                    }
                                                }
                                            });
                                            ui.separator();
                                            if ui.button("Remove...").clicked() {
                                                request_remove =
                                                    Some((t.info_hash, t.name.clone()));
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

            // Click empty space inside the torrent table area (below rows) to deselect.
            if !row_clicked
                && clicked_sort.is_none()
                && self.add_dialog.is_none()
                && self.confirm_remove.is_none()
            {
                let clicked_empty = ctx.input(|i| {
                    i.pointer.primary_clicked()
                        && i.pointer
                            .interact_pos()
                            .is_some_and(|p| panel_rect.contains(p))
                });
                if clicked_empty {
                    new_selection = None;
                }
            }

            self.selected_hash = new_selection;
            if let Some(col) = clicked_sort {
                if self.sort_col == col {
                    self.sort_asc = !self.sort_asc;
                } else {
                    self.sort_col = col;
                    self.sort_asc = true;
                }
            }
            if let Some(cmd) = action_cmd {
                self.bridge.send_command(cmd);
            }
            if let Some(rem) = request_remove {
                self.confirm_remove = Some(RemoveConfirmDialog::new(vec![rem]));
            }
            if let Some(snap) = open_properties_for {
                self.properties_dialog = Some(PropertiesDialog::from_snapshot(&snap, false));
            }
            if let Some(path) = open_folder_path {
                if let Err(err) = self.bridge.open_in_folder(&path) {
                    self.push_log(
                        self.selected_hash,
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
                self.selected_hash = Some(hash);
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

        let vp_id = egui::ViewportId::from_hash_of("peercraft_add_torrent_viewport");
        let builder = egui::ViewportBuilder::default()
            .with_app_id(crate::APP_ID)
            .with_title("Add New Torrent")
            .with_inner_size([600.0, 480.0])
            .with_min_inner_size([480.0, 380.0]);

        ctx.show_viewport_immediate(vp_id, builder, |vp_ctx, _class| {
            if vp_ctx.input(|i| i.viewport().close_requested()) {
                cancelled = true;
            }

            egui::TopBottomPanel::bottom("add_torrent_footer")
                .exact_height(38.0)
                .show(vp_ctx, |ui| {
                    ui.add_enabled_ui(!has_warning, |ui| {
                        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                            ui.add_space(6.0);
                            if ui
                                .add_enabled(
                                    dialog.parse_error.is_none(),
                                    egui::Button::new("OK").min_size(Vec2::new(72.0, 24.0)),
                                )
                                .clicked()
                            {
                                confirmed = true;
                            }
                            if ui
                                .add(egui::Button::new("Cancel").min_size(Vec2::new(72.0, 24.0)))
                                .clicked()
                            {
                                cancelled = true;
                            }
                        });
                    });
                });

            egui::CentralPanel::default().show(vp_ctx, |ui| {
                if has_warning {
                    ui.disable();
                }
                // Save As section
                ui.label(RichText::new("Save As").strong());
                ui.horizontal(|ui| {
                    ui.add(
                        egui::TextEdit::singleline(&mut dialog.save_as)
                            .desired_width(ui.available_width() - 84.0),
                    );
                    if ui.button("Browse...").clicked() {
                        if let Some(folder) = rfd::FileDialog::new()
                            .set_title("Choose Download Folder")
                            .pick_folder()
                        {
                            dialog.save_as = folder.to_string_lossy().into_owned();
                        }
                    }
                });

                ui.add_space(6.0);
                ui.separator();

                // Options section
                ui.label(RichText::new("Torrent Options").strong());
                ui.horizontal(|ui| {
                    ui.checkbox(&mut dialog.start_torrent, "Start torrent");
                    ui.checkbox(&mut dialog.skip_hash_check, "Skip hash check");
                    ui.checkbox(&mut dialog.add_to_top, "Add to top of queue");
                });
                ui.horizontal(|ui| {
                    ui.label("Label:");
                    let selected_lbl = if dialog.label.is_empty() {
                        "(None)".to_owned()
                    } else {
                        dialog.label.clone()
                    };
                    egui::ComboBox::from_id_salt("add_torrent_label")
                        .selected_text(selected_lbl)
                        .show_ui(ui, |ui| {
                            ui.selectable_value(&mut dialog.label, String::new(), "(None)");
                            for lbl in &labels_list {
                                ui.selectable_value(&mut dialog.label, lbl.clone(), lbl);
                            }
                        });
                });

                ui.add_space(6.0);
                ui.separator();

                // Torrent Contents section
                ui.label(RichText::new("Torrent Contents").strong());
                if let Some(ref err) = dialog.parse_error {
                    ui.colored_label(Color32::from_rgb(200, 65, 65), err);
                }

                egui::Grid::new("add_torrent_meta_grid")
                    .num_columns(2)
                    .spacing([12.0, 2.0])
                    .show(ui, |ui| {
                        ui.label("Name:");
                        ui.label(&dialog.name);
                        ui.end_row();

                        ui.label("Comment:");
                        ui.label(if dialog.comment.is_empty() {
                            "-"
                        } else {
                            &dialog.comment
                        });
                        ui.end_row();

                        ui.label("Size:");
                        let size_text = dialog
                            .total_size
                            .map(format_bytes)
                            .unwrap_or_else(|| "Unknown (fetching metadata...)".to_owned());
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
                    ui.colored_label(Color32::GRAY, status);
                }
                if !dialog.files.is_empty() {
                    ui.horizontal(|ui| {
                        if ui.button("Select All").clicked() {
                            for f in &mut dialog.files {
                                f.selected = true;
                            }
                        }
                        if ui.button("Select None").clicked() {
                            for f in &mut dialog.files {
                                f.selected = false;
                            }
                        }
                    });
                    ui.add_space(2.0);
                    egui::ScrollArea::vertical()
                        .id_salt("add_torrent_files_scroll")
                        .auto_shrink([false, false])
                        .show(ui, |ui| {
                            egui::Grid::new("add_torrent_files_grid")
                                .striped(true)
                                .num_columns(4)
                                .spacing([10.0, 3.0])
                                .show(ui, |ui| {
                                    ui.strong("");
                                    ui.strong("Name");
                                    ui.strong("Path");
                                    ui.strong("Size");
                                    ui.end_row();
                                    for f in &mut dialog.files {
                                        ui.checkbox(&mut f.selected, "");
                                        ui.add(egui::Label::new(&f.name).selectable(false));
                                        ui.add(egui::Label::new(&f.path).selectable(false));
                                        ui.add(
                                            egui::Label::new(format_bytes(f.size))
                                                .selectable(false),
                                        );
                                        ui.end_row();
                                    }
                                });
                        });
                }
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
            .collapsible(false)
            .resizable(false)
            .open(&mut keep_open)
            .show(ctx, |ui| {
                ui.label("Label name:");
                ui.text_edit_singleline(&mut modal.input);
                ui.horizontal(|ui| {
                    if ui.button("OK").clicked() {
                        confirmed = true;
                    }
                    if ui.button("Cancel").clicked() {
                        cancelled = true;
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

        let (prefs_saved, theme_changed) = render_preferences_modal(
            ctx,
            &mut self.show_preferences_modal,
            &mut self.prefs_tab,
            &mut self.settings,
            &mut self.dark_mode,
            &mut self.download_dir_input,
        );
        if theme_changed {
            self.apply_theme(ctx);
        }
        if prefs_saved {
            self.ui.default_download_dir = PathBuf::from(self.download_dir_input.trim());
            self.bridge
                .send_command(EngineCommand::UpdateSettings(Box::new(
                    self.settings.clone(),
                )));
        }

        if self.show_magnet_prompt {
            let mut open = true;
            egui::Window::new("Add Torrent from URL / Magnet")
                .collapsible(false)
                .resizable(false)
                .open(&mut open)
                .show(ctx, |ui| {
                    ui.label("Enter magnet URI:");
                    ui.add(
                        egui::TextEdit::singleline(&mut self.ui.magnet_input).desired_width(420.0),
                    );
                    ui.horizontal(|ui| {
                        if ui.button("Next...").clicked() {
                            let uri = self.ui.magnet_input.trim().to_owned();
                            if !uri.is_empty() {
                                self.ui.magnet_input.clear();
                                self.show_magnet_prompt = false;
                                self.open_add_dialog_for_magnet(uri);
                            }
                        }
                        if ui.button("Cancel").clicked() {
                            self.show_magnet_prompt = false;
                        }
                    });
                });
            if !open {
                self.show_magnet_prompt = false;
            }
        }

        if self.show_about_modal {
            let mut open = true;
            egui::Window::new("About PeerCraft")
                .collapsible(false)
                .resizable(false)
                .open(&mut open)
                .show(ctx, |ui| {
                    ui.heading("PeerCraft 0.1.0");
                    ui.label("Pure-Rust, engine-first BitTorrent client.");
                    ui.label(
                        "Layered architecture: bt-core / bt-net / bt-storage / bt-engine / bt-ui",
                    );
                });
            if !open {
                self.show_about_modal = false;
            }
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
            && std::env::var_os("DISPLAY").is_none()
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

        self.sync_engine();
        self.drain_launch_inputs(ctx);
        self.drain_tray_commands(ctx);
        self.update_tray_tooltip();

        if ctx.input_mut(|i| i.consume_key(egui::Modifiers::COMMAND, egui::Key::Q)) {
            self.request_quit(ctx);
        }
        if ctx.input(|i| i.viewport().close_requested()) {
            let tray_available = self.tray.as_ref().is_some_and(TrayController::is_running);
            if !self.quitting && self.settings.close_to_tray && tray_available {
                ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
                self.hide_to_tray(ctx);
            } else if !self.quitting {
                self.quitting = true;
                if let Some(ref tray) = self.tray {
                    tray.shutdown();
                }
                self.bridge.send_command(EngineCommand::Shutdown);
            }
        }

        self.render_menu_bar(ctx);
        self.render_toolbar(ctx);
        self.render_status_bar(ctx);
        self.render_detail_pane(ctx);
        self.render_sidebar(ctx);
        self.render_torrent_table(ctx);
        if self.confirm_remove.is_none()
            && self.add_dialog.is_none()
            && self.create_torrent_dialog.is_none()
            && self.properties_dialog.is_none()
            && self.label_modal.is_none()
            && !self.show_magnet_prompt
            && !self.show_preferences_modal
            && !self.show_about_modal
            && !ctx.wants_keyboard_input()
        {
            if let Some(h) = self.selected_hash {
                if ctx.input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Delete)) {
                    let name = self
                        .ui
                        .snapshot
                        .torrents
                        .iter()
                        .find(|t| t.info_hash == h)
                        .map(|t| t.name.clone())
                        .unwrap_or_else(|| h.to_hex());
                    self.confirm_remove = Some(RemoveConfirmDialog::new(vec![(h, name)]));
                }
            }
        }
        self.render_modals(ctx);
        self.handle_dropped_files(ctx);

        self.flush_commands();
        let repaint_ms = if self.has_checking_torrents() {
            100
        } else if self.has_active_torrents() {
            500
        } else {
            1000
        };
        ctx.request_repaint_after(Duration::from_millis(repaint_ms));
    }
}

fn cell_label(ui: &mut egui::Ui, text: &str) {
    ui.add(egui::Label::new(text).selectable(false));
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

fn selected_remaining_bytes(t: &TorrentSnapshot) -> u64 {
    let selected_size = selected_total_bytes(t);
    if t.progress >= 1.0 || selected_size == 0 {
        0
    } else {
        ((selected_size as f64) * (1.0 - f64::from(t.progress.clamp(0.0, 1.0)))).round() as u64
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

fn paint_status_bar(ui: &mut egui::Ui, progress: f32, status: TorrentStatus, dark: bool) {
    let desired = Vec2::new(ui.available_width().max(90.0), 16.0);
    let (rect, _) = ui.allocate_exact_size(desired, Sense::hover());
    let painter = ui.painter();

    let bg = if dark {
        Color32::from_gray(48)
    } else {
        Color32::from_gray(230)
    };
    let fill = match status {
        TorrentStatus::Seeding => Color32::from_rgb(122, 193, 98),
        TorrentStatus::Checking => Color32::from_rgb(230, 175, 55),
        TorrentStatus::Queued => Color32::from_rgb(160, 165, 175),
        TorrentStatus::Paused | TorrentStatus::Stopped => Color32::from_gray(150),
        TorrentStatus::Error => Color32::from_rgb(210, 75, 75),
        _ => Color32::from_rgb(112, 182, 246),
    };

    painter.rect_filled(rect, 2.0, bg);
    let fill_w = rect.width() * progress.clamp(0.0, 1.0);
    let fill_rect = Rect::from_min_size(rect.min, Vec2::new(fill_w, rect.height()));
    painter.rect_filled(fill_rect, 2.0, fill);
    painter.rect_stroke(
        rect,
        2.0,
        Stroke::new(1.0_f32, Color32::from_gray(160)),
        StrokeKind::Inside,
    );

    let text = match status {
        TorrentStatus::Error => "Error".to_owned(),
        TorrentStatus::FetchingMetadata => "Metadata".to_owned(),
        _ => format!("{} {:.1}%", status_label(status), progress * 100.0),
    };
    let text_color = if dark { Color32::WHITE } else { Color32::BLACK };
    painter.text(
        rect.center(),
        egui::Align2::CENTER_CENTER,
        text,
        egui::FontId::proportional(11.0),
        text_color,
    );
}

fn paint_pieces_bar(ui: &mut egui::Ui, t: &TorrentSnapshot) {
    let desired = Vec2::new(ui.available_width().max(120.0), 18.0);
    let (rect, _) = ui.allocate_exact_size(desired, Sense::hover());
    let painter = ui.painter();

    painter.rect_filled(rect, 2.0, Color32::from_gray(232));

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
                    Color32::from_rgb(48, 128, 224)
                } else {
                    Color32::from_rgb(135, 185, 240)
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

    painter.rect_stroke(
        rect,
        2.0,
        Stroke::new(1.0_f32, Color32::from_gray(150)),
        StrokeKind::Inside,
    );
}

fn render_info_tab(ui: &mut egui::Ui, selected: Option<&TorrentSnapshot>) {
    let Some(t) = selected else {
        ui.label("Select a torrent to inspect transfer details.");
        return;
    };

    ui.horizontal(|ui| {
        ui.label("Downloaded:");
        paint_pieces_bar(ui, t);
        ui.label(format!("{:.1}%", t.progress * 100.0));
    });
    ui.add_space(6.0);

    ui.label(RichText::new("Transfer").strong());
    ui.separator();
    egui::Grid::new("transfer_grid")
        .num_columns(6)
        .spacing([14.0, 4.0])
        .show(ui, |ui| {
            ui.label("Time Elapsed:");
            ui.label(format_duration(t.elapsed_secs));
            ui.label("Remaining:");
            ui.label(format_eta(
                t.total_bytes.saturating_sub(t.downloaded_bytes),
                t.download_rate_bps,
            ));
            ui.label("Share Ratio:");
            ui.label(format_ratio(t.uploaded_bytes, t.downloaded_bytes));
            ui.end_row();

            ui.label("Downloaded:");
            ui.label(format_bytes(t.downloaded_bytes));
            ui.label("Uploaded:");
            ui.label(format_bytes(t.uploaded_bytes));
            ui.label("Seeds / Peers:");
            ui.label(format!("{} / {}", t.seeds, t.connected_peers));
            ui.end_row();

            ui.label("Download Speed:");
            ui.label(format_speed(t.download_rate_bps));
            ui.label("Upload Speed:");
            ui.label(format_speed(t.upload_rate_bps));
            ui.label("Status / Priority:");
            ui.label(format!(
                "{} ({})",
                status_label(t.status),
                t.priority.as_str()
            ));
            ui.end_row();
        });

    ui.add_space(8.0);
    ui.label(RichText::new("General").strong());
    ui.separator();
    let full_save_path = t.save_path.display().to_string();
    egui::Grid::new("general_grid")
        .num_columns(2)
        .spacing([14.0, 4.0])
        .show(ui, |ui| {
            ui.label("Save Path:");
            ui.add(egui::Label::new(&full_save_path).wrap())
                .on_hover_text(&full_save_path);
            ui.end_row();

            ui.label("Total Size:");
            ui.label(format_bytes(t.total_bytes));
            ui.end_row();

            ui.label("Pieces:");
            ui.label(format!(
                "{} x {} (have {})",
                t.num_pieces,
                format_bytes(t.piece_length),
                t.completed_pieces
            ));
            ui.end_row();

            ui.label("Hash:");
            ui.monospace(t.info_hash.to_hex());
            ui.end_row();
        });
}

fn render_trackers_tab(
    ui: &mut egui::Ui,
    selected: Option<&TorrentSnapshot>,
    selected_tracker_url: &mut Option<String>,
    tracker_action: &mut Option<EngineCommand>,
    edit_trackers_for: &mut Option<TorrentSnapshot>,
) {
    let Some(t) = selected else {
        ui.label("Select a torrent to view trackers.");
        return;
    };
    if t.trackers.is_empty() {
        ui.label("No trackers configured.");
        return;
    }

    ui.scope(|ui| {
        // Remove all per-column vertical divider lines and inner vertical scrollbars;
        // the outer detail pane ScrollArea provides the single global right-edge scrollbar.
        ui.visuals_mut().widgets.noninteractive.bg_stroke = Stroke::NONE;
        TableBuilder::new(ui)
            .striped(true)
            .resizable(true)
            .vscroll(false)
            .cell_layout(Layout::left_to_right(Align::Center))
            .sense(Sense::click())
            .column(Column::initial(280.0).at_least(150.0))
            .column(Column::initial(150.0).at_least(90.0))
            .column(Column::initial(84.0).at_least(65.0))
            .column(Column::initial(64.0).at_least(48.0))
            .column(Column::initial(64.0).at_least(48.0))
            .column(Column::initial(84.0).at_least(60.0))
            .header(20.0, |mut header| {
                for (title, right_align) in [
                    ("Name", false),
                    ("Status", false),
                    ("Update In", false),
                    ("Seeds", true),
                    ("Peers", true),
                    ("Downloaded", true),
                ] {
                    header.col(|ui| {
                        if right_align {
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                ui.add(
                                    egui::Label::new(RichText::new(title).strong())
                                        .selectable(false),
                                );
                            });
                        } else {
                            ui.add(
                                egui::Label::new(RichText::new(title).strong()).selectable(false),
                            );
                        }
                    });
                }
            })
            .body(|mut body| {
                for tr in &t.trackers {
                    let is_sel = selected_tracker_url.as_deref() == Some(tr.url.as_str());

                    body.row(20.0, |mut row| {
                        row.set_selected(is_sel);
                        row.col(|ui| {
                            ui.add(egui::Label::new(&tr.url).selectable(false).truncate())
                                .on_hover_text(&tr.url);
                        });
                        row.col(|ui| {
                            let color = if tr.is_error {
                                Color32::from_rgb(205, 65, 65)
                            } else {
                                ui.visuals().text_color()
                            };
                            ui.add(
                                egui::Label::new(RichText::new(&tr.status).color(color))
                                    .selectable(false)
                                    .truncate(),
                            )
                            .on_hover_text(&tr.status);
                        });
                        row.col(|ui| {
                            let txt = if tr.update_in_secs == 0 {
                                String::new()
                            } else {
                                format_duration(tr.update_in_secs)
                            };
                            cell_label(ui, &txt);
                        });
                        row.col(|ui| {
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                cell_label(ui, &tr.seeds.to_string());
                            });
                        });
                        row.col(|ui| {
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                cell_label(ui, &tr.peers.to_string());
                            });
                        });
                        row.col(|ui| {
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                cell_label(ui, &tr.downloaded.to_string());
                            });
                        });

                        let resp = row.response();
                        if resp.clicked() || resp.secondary_clicked() {
                            *selected_tracker_url = Some(tr.url.clone());
                        }
                        resp.context_menu(|ui| {
                            if ui
                                .add_enabled(!tr.announcing, egui::Button::new("Update Tracker"))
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
                                *tracker_action = Some(EngineCommand::UpdateTorrentProperties {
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
                                *tracker_action = Some(EngineCommand::UpdateTorrentProperties {
                                    info_hash: t.info_hash,
                                    properties: Box::new(props),
                                });
                                ui.close_menu();
                            }
                            let mut use_pex = t.properties.enable_pex;
                            if ui.checkbox(&mut use_pex, "Use Peer Exchange").changed() {
                                let mut props = t.properties.clone();
                                props.enable_pex = use_pex;
                                *tracker_action = Some(EngineCommand::UpdateTorrentProperties {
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
}

fn render_peers_tab(
    ui: &mut egui::Ui,
    selected: Option<&TorrentSnapshot>,
    selected_peer_addr: &mut Option<String>,
    peer_action: &mut Option<EngineCommand>,
    copy_peer: &mut Option<String>,
) {
    let Some(t) = selected else {
        ui.label("Select a torrent to view connected peers.");
        return;
    };
    if t.peers.is_empty() {
        ui.label("No active peers connected.");
        return;
    }

    TableBuilder::new(ui)
        .striped(true)
        .resizable(true)
        .cell_layout(Layout::left_to_right(Align::Center))
        .sense(Sense::click())
        .column(Column::initial(145.0).at_least(100.0))
        .column(Column::initial(54.0).at_least(40.0))
        .column(Column::initial(160.0).at_least(100.0))
        .column(Column::initial(56.0).at_least(44.0))
        .column(Column::initial(86.0).at_least(65.0))
        .column(Column::initial(86.0).at_least(65.0))
        .header(20.0, |mut header| {
            for title in ["IP", "Country", "Client", "%", "Down Speed", "Up Speed"] {
                header.col(|ui| {
                    ui.add(egui::Label::new(RichText::new(title).strong()).selectable(false));
                });
            }
        })
        .body(|mut body| {
            for p in &t.peers {
                let is_sel = selected_peer_addr.as_deref() == Some(p.addr.as_str());
                body.row(20.0, |mut row| {
                    row.set_selected(is_sel);
                    row.col(|ui| {
                        cell_label(ui, &p.addr);
                    });
                    row.col(|ui| {
                        let full_name = flags::country_name(&p.country);
                        flags::inline_flag(ui, &p.country).on_hover_text(full_name);
                    });
                    row.col(|ui| {
                        ui.add(egui::Label::new(&p.client).selectable(false).truncate());
                    });
                    row.col(|ui| {
                        cell_label(ui, &format!("{:.1}%", p.progress * 100.0));
                    });
                    row.col(|ui| {
                        cell_label(ui, &format_speed_or_empty(p.download_rate_bps));
                    });
                    row.col(|ui| {
                        cell_label(ui, &format_speed_or_empty(p.upload_rate_bps));
                    });

                    let resp = row.response();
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
                            *peer_action = Some(EngineCommand::BanPeerIp { ip: p.addr.clone() });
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
    paint_pieces_bar(ui, t);
}

fn render_speed_tab(ui: &mut egui::Ui, history: &VecDeque<SpeedSample>) {
    let desired = Vec2::new(ui.available_width().max(200.0), 130.0);
    let (rect, _) = ui.allocate_exact_size(desired, Sense::hover());
    let painter = ui.painter();

    painter.rect_filled(rect, 2.0, Color32::from_rgb(24, 28, 34));
    painter.rect_stroke(
        rect,
        2.0,
        Stroke::new(1.0_f32, Color32::from_gray(90)),
        StrokeKind::Inside,
    );

    let max_bps = history
        .iter()
        .map(|s| s.down_bps.max(s.up_bps))
        .max()
        .unwrap_or(0)
        .max(1024);

    for i in 1..4 {
        let y = rect.min.y + rect.height() * (i as f32 / 4.0);
        painter.line_segment(
            [Pos2::new(rect.min.x, y), Pos2::new(rect.max.x, y)],
            Stroke::new(0.5_f32, Color32::from_gray(55)),
        );
    }

    if history.len() >= 2 {
        let step_x = rect.width() / (SPEED_HISTORY_CAPACITY.saturating_sub(1).max(1)) as f32;
        let offset = SPEED_HISTORY_CAPACITY.saturating_sub(history.len());

        let down_pts: Vec<Pos2> = history
            .iter()
            .enumerate()
            .map(|(i, s)| {
                let x = rect.min.x + (offset + i) as f32 * step_x;
                let norm = (s.down_bps as f32 / max_bps as f32).clamp(0.0, 1.0);
                let y = rect.max.y - norm * (rect.height() - 12.0) - 4.0;
                Pos2::new(x, y)
            })
            .collect();
        let up_pts: Vec<Pos2> = history
            .iter()
            .enumerate()
            .map(|(i, s)| {
                let x = rect.min.x + (offset + i) as f32 * step_x;
                let norm = (s.up_bps as f32 / max_bps as f32).clamp(0.0, 1.0);
                let y = rect.max.y - norm * (rect.height() - 12.0) - 4.0;
                Pos2::new(x, y)
            })
            .collect();

        painter.add(egui::Shape::line(
            down_pts,
            Stroke::new(1.8_f32, Color32::from_rgb(76, 175, 80)),
        ));
        painter.add(egui::Shape::line(
            up_pts,
            Stroke::new(1.5_f32, Color32::from_rgb(239, 83, 80)),
        ));
    }

    painter.text(
        Pos2::new(rect.min.x + 6.0, rect.min.y + 4.0),
        egui::Align2::LEFT_TOP,
        format!("Peak: {}", format_speed(max_bps)),
        egui::FontId::proportional(11.0),
        Color32::from_gray(200),
    );
    ui.horizontal(|ui| {
        icons::inline_icon(ui, Icon::Stop, 10.0, Some(Color32::from_rgb(76, 175, 80)));
        ui.label("Download");
        ui.add_space(8.0);
        icons::inline_icon(ui, Icon::Stop, 10.0, Some(Color32::from_rgb(239, 83, 80)));
        ui.label("Upload");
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
    use super::matches_search_query;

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
}
