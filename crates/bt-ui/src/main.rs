mod ipc;

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};

use bt_core::{
    create_torrent_bytes, CreateTorrentOptions, EngineCommand, EngineEvent, EngineSettings,
    EngineSnapshot, Metainfo,
};
use bt_engine::session::{default_session_path, default_settings_path, load_settings};
use bt_engine::{EngineHandle, TorrentEngine};
use bt_ui::app::{EngineBridge, PeercraftApp};
use bt_ui::launch::parse_cli_args;
use tokio::runtime::Runtime;
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::TryRecvError;

struct LiveEngineBridge {
    runtime: Runtime,
    handle: EngineHandle,
    events: broadcast::Receiver<EngineEvent>,
}

impl EngineBridge for LiveEngineBridge {
    fn send_command(&mut self, cmd: EngineCommand) {
        let _ = self.handle.try_send(cmd);
    }

    fn latest_snapshot(&mut self) -> EngineSnapshot {
        self.handle.current_snapshot()
    }

    fn drain_events(&mut self) -> Vec<EngineEvent> {
        let mut out = Vec::new();
        loop {
            match self.events.try_recv() {
                Ok(ev) => out.push(ev),
                Err(TryRecvError::Lagged(_)) => continue,
                Err(TryRecvError::Empty | TryRecvError::Closed) => break,
            }
        }
        out
    }

    fn inspect_torrent(&self, path: &Path) -> Result<Metainfo, String> {
        let bytes =
            fs::read(path).map_err(|e| format!("failed to read {}: {e}", path.display()))?;
        Metainfo::from_bytes(&bytes).map_err(|e| format!("invalid .torrent file: {e}"))
    }

    fn preview_magnet(&self, uri: &str) -> mpsc::Receiver<Result<(Metainfo, Vec<u8>), String>> {
        let (tx, rx) = mpsc::channel();
        let handle = self.handle.clone();
        let uri_owned = uri.to_owned();
        self.runtime.spawn(async move {
            let oneshot_rx = handle.preview_magnet(uri_owned);
            let res = match oneshot_rx.await {
                Ok(r) => r,
                Err(_) => Err("metadata preview cancelled".to_owned()),
            };
            let _ = tx.send(res);
        });
        rx
    }

    fn open_in_folder(&self, path: &Path) -> Result<(), String> {
        let target = if path.is_dir() {
            path.to_path_buf()
        } else {
            path.parent()
                .map(Path::to_path_buf)
                .unwrap_or_else(|| path.to_path_buf())
        };
        if !target.exists() {
            return Err(format!("folder not on disk yet: {}", target.display()));
        }
        let abs = fs::canonicalize(&target).unwrap_or(target);
        open::that_detached(&abs).map_err(|e| format!("{}: {e}", abs.display()))
    }

    fn open_file(&self, path: &Path) -> Result<(), String> {
        if !path.exists() {
            return Err(format!("file not on disk yet: {}", path.display()));
        }
        let abs = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        open::that_detached(&abs).map_err(|e| format!("{}: {e}", abs.display()))
    }

    fn torrent_magnet_uri(&self, info_hash: bt_core::InfoHash) -> Option<String> {
        self.handle.torrent_magnet_uri(info_hash)
    }

    fn export_torrent_bytes(&self, info_hash: bt_core::InfoHash) -> Option<Vec<u8>> {
        self.handle.export_torrent_bytes(info_hash)
    }

    fn write_file(&self, path: &Path, bytes: &[u8]) -> Result<(), String> {
        fs::write(path, bytes).map_err(|e| format!("{}: {e}", path.display()))
    }

    fn start_create_torrent(
        &self,
        options: CreateTorrentOptions,
        output_path: PathBuf,
        bytes_done: Arc<AtomicU64>,
        bytes_total: Arc<AtomicU64>,
        cancel: Arc<AtomicBool>,
        repaint_ctx: egui::Context,
    ) -> mpsc::Receiver<Result<Vec<u8>, String>> {
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let res = create_torrent_bytes(
                &options,
                |done, total| {
                    bytes_done.store(done, Ordering::Relaxed);
                    bytes_total.store(total, Ordering::Relaxed);
                    repaint_ctx.request_repaint();
                },
                &cancel,
            )
            .map_err(|e| e.to_string())
            .and_then(|bytes| {
                fs::write(&output_path, &bytes)
                    .map_err(|e| format!("failed to write {}: {e}", output_path.display()))?;
                Ok(bytes)
            });
            let _ = tx.send(res);
            repaint_ctx.request_repaint();
        });
        rx
    }
}

fn main() -> eframe::Result {
    let initial_inputs = parse_cli_args(std::env::args().skip(1));
    let socket_path = ipc::default_socket_path();
    if ipc::try_forward_to_running(&socket_path, &initial_inputs) {
        return Ok(());
    }

    let (ipc_tx, ipc_rx) = mpsc::channel();
    let repaint_ctx: Arc<Mutex<Option<egui::Context>>> = Arc::new(Mutex::new(None));
    let _ipc_guard = ipc::start_ipc_listener(socket_path, ipc_tx, Arc::clone(&repaint_ctx)).ok();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| eframe::Error::AppCreation(Box::new(e)))?;

    let session_path = default_session_path();
    let initial_settings: EngineSettings = load_settings(&default_settings_path());
    let listen_port = if initial_settings.randomize_port {
        0
    } else {
        initial_settings.listen_port
    };
    let handle = runtime
        .block_on(async { TorrentEngine::spawn_with_session(listen_port, Some(session_path)) });
    let events = handle.subscribe_events();
    let bridge = LiveEngineBridge {
        runtime,
        handle,
        events,
    };

    let default_dir = std::env::current_dir()
        .map(|cwd| cwd.join("downloads"))
        .unwrap_or_else(|_| PathBuf::from("./downloads"));

    let mut viewport = egui::ViewportBuilder::default()
        .with_app_id("peercraft")
        .with_title("Peercraft")
        .with_inner_size([1120.0, 700.0])
        .with_min_inner_size([760.0, 480.0]);
    let mut tray_icon_rgba: Option<(u32, u32, Vec<u8>)> = None;
    if let Ok(icon) =
        eframe::icon_data::from_png_bytes(include_bytes!("../../../assets/icons/peercraft-128.png"))
    {
        tray_icon_rgba = Some((icon.width, icon.height, icon.rgba.clone()));
        viewport = viewport.with_icon(icon);
    }

    let mut options = eframe::NativeOptions {
        viewport,
        ..Default::default()
    };
    #[cfg(target_os = "linux")]
    if std::env::var_os("DISPLAY").is_some() {
        options.event_loop_builder = Some(Box::new(|builder| {
            winit::platform::x11::EventLoopBuilderExtX11::with_x11(builder);
        }));
    }

    eframe::run_native(
        "Peercraft",
        options,
        Box::new(move |cc| {
            if let Ok(mut guard) = repaint_ctx.lock() {
                *guard = Some(cc.egui_ctx.clone());
            }
            Ok(Box::new(
                PeercraftApp::new(cc, default_dir, initial_settings, Box::new(bridge))
                    .with_launch_inputs(initial_inputs, Some(ipc_rx))
                    .with_tray(&cc.egui_ctx, tray_icon_rgba),
            ))
        }),
    )
}
