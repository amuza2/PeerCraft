//! `bt-ui`: Thin UI state controller and BitTorrent Classic `egui` frontend.
//!
//! Strictly follows PeerCraft layering: library modules depend only on `bt-core`
//! (never `bt-net` or `bt-storage`), render read-only [`EngineSnapshot`]s,
//! and dispatch [`EngineCommand`]s to the engine channel.

pub mod app;
pub mod flags;
pub mod format;
pub mod icons;
pub mod launch;
pub mod modals;
pub mod player;
pub mod theme;
pub mod tray;

use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use bt_core::{
    AddTorrentOptions, EngineCommand, EngineSnapshot, InfoHash, Metainfo, TorrentPriority,
};

/// Canonical Linux desktop application ID / X11 `WM_CLASS` matching `StartupWMClass=peercraft`
/// in `assets/peercraft.desktop`.
pub const APP_ID: &str = "peercraft";

/// Embedded 256×256 RGBA PNG icon for crisp HiDPI / Retina window title-bars and taskbars.
pub const ICON_256_PNG: &[u8] = include_bytes!("../../../assets/icons/peercraft-256.png");

/// Embedded 128×128 RGBA PNG icon used as window icon fallback and HiDPI system tray pixmap.
pub const ICON_128_PNG: &[u8] = include_bytes!("../../../assets/icons/peercraft-128.png");

/// Embedded 64×64 RGBA PNG icon used for HiDPI / Retina system tray icons.
pub const ICON_64_PNG: &[u8] = include_bytes!("../../../assets/icons/peercraft-64.png");

/// Embedded 32×32 RGBA PNG icon used for standard-DPI system tray icons.
pub const ICON_32_PNG: &[u8] = include_bytes!("../../../assets/icons/peercraft-32.png");

/// Decodes the first valid PNG icon from `candidates` without panicking.
pub fn decode_png_icon(candidates: &[&[u8]]) -> Option<egui::IconData> {
    candidates
        .iter()
        .find_map(|bytes| eframe::icon_data::from_png_bytes(bytes).ok())
}

/// Returns the cached high-resolution application window icon (`256×256`, falling back to
/// `128×128`) as a cheaply cloneable [`Arc`] for the main window and secondary OS viewports.
pub fn shared_window_icon() -> Option<Arc<egui::IconData>> {
    static WINDOW_ICON: OnceLock<Option<Arc<egui::IconData>>> = OnceLock::new();
    WINDOW_ICON
        .get_or_init(|| decode_png_icon(&[ICON_256_PNG, ICON_128_PNG, ICON_64_PNG]).map(Arc::new))
        .clone()
}

/// Returns RGBA pixel data for the native system tray icon (`64×64` for crisp HiDPI scaling,
/// falling back to `128×128` then `32×32`).
pub fn tray_icon_rgba() -> Option<(u32, u32, Vec<u8>)> {
    decode_png_icon(&[ICON_64_PNG, ICON_128_PNG, ICON_32_PNG])
        .map(|icon| (icon.width, icon.height, icon.rgba))
}

/// Returns the embedded PeerCraft app icon decoded as an [`egui::ColorImage`] (preferring
/// `256×256` with `128×128` fallback) for crisp in-UI rendering such as the About dialog.
pub fn app_icon_color_image() -> Option<egui::ColorImage> {
    let icon = shared_window_icon()?;
    let width = usize::try_from(icon.width).ok()?;
    let height = usize::try_from(icon.height).ok()?;
    let expected_len = width.checked_mul(height)?.checked_mul(4)?;
    if icon.rgba.len() != expected_len {
        return None;
    }
    Some(egui::ColorImage::from_rgba_unmultiplied(
        [width, height],
        &icon.rgba,
    ))
}

/// Returns multi-resolution `(width, height, rgba)` tray pixmaps (`32`, `64`, `128`) so
/// StatusNotifierItem trays on Linux can pick the sharpest native size for any panel scale.
pub fn tray_icon_pixmaps() -> Vec<(u32, u32, Vec<u8>)> {
    [ICON_32_PNG, ICON_64_PNG, ICON_128_PNG]
        .iter()
        .filter_map(|bytes| {
            eframe::icon_data::from_png_bytes(bytes)
                .ok()
                .map(|icon| (icon.width, icon.height, icon.rgba))
        })
        .collect()
}

/// Thin UI controller that queues [`EngineCommand`]s and holds the latest [`EngineSnapshot`].
#[derive(Debug, Default)]
pub struct PeercraftUi {
    pub snapshot: EngineSnapshot,
    pub magnet_input: String,
    pub default_download_dir: PathBuf,
    pending_commands: Vec<EngineCommand>,
}

impl PeercraftUi {
    pub fn new(default_download_dir: PathBuf) -> Self {
        Self {
            snapshot: EngineSnapshot::default(),
            magnet_input: String::new(),
            default_download_dir,
            pending_commands: Vec::new(),
        }
    }

    /// Replaces the latest engine snapshot received from the background engine.
    pub fn apply_snapshot(&mut self, snapshot: EngineSnapshot) {
        self.snapshot = snapshot;
    }

    /// Queues an `AddTorrentFile` command so `bt-engine` loads the `.torrent` from disk.
    pub fn add_torrent_file(&mut self, path: PathBuf) {
        self.pending_commands.push(EngineCommand::AddTorrentFile {
            path,
            download_dir: self.default_download_dir.clone(),
        });
    }

    /// Queues an `AddTorrentConfigured` command with dialog options.
    pub fn add_torrent_configured(&mut self, path: PathBuf, options: AddTorrentOptions) {
        self.pending_commands
            .push(EngineCommand::AddTorrentConfigured { path, options });
    }

    /// Queues an `AddMagnet` command from the current input buffer.
    pub fn submit_magnet(&mut self) {
        let uri = self.magnet_input.trim().to_owned();
        if !uri.is_empty() {
            self.pending_commands.push(EngineCommand::AddMagnet {
                uri,
                download_dir: self.default_download_dir.clone(),
            });
            self.magnet_input.clear();
        }
    }

    /// Queues an `AddMagnetConfigured` command with dialog options.
    pub fn add_magnet_configured(&mut self, uri: String, options: AddTorrentOptions) {
        let trimmed = uri.trim().to_owned();
        if !trimmed.is_empty() {
            self.pending_commands
                .push(EngineCommand::AddMagnetConfigured {
                    uri: trimmed,
                    options,
                });
        }
    }

    /// Queues an `AddResolvedTorrent` command reusing already-fetched BEP 9 metadata.
    pub fn add_resolved_torrent(
        &mut self,
        meta: Metainfo,
        info_bytes: Vec<u8>,
        options: AddTorrentOptions,
    ) {
        self.pending_commands
            .push(EngineCommand::AddResolvedTorrent {
                meta: Box::new(meta),
                info_bytes,
                options,
            });
    }

    /// Queues a `Pause` command for `info_hash`.
    pub fn pause_torrent(&mut self, info_hash: InfoHash) {
        self.pending_commands.push(EngineCommand::Pause(info_hash));
    }

    /// Queues a `Resume` command for `info_hash`.
    pub fn resume_torrent(&mut self, info_hash: InfoHash) {
        self.pending_commands.push(EngineCommand::Resume(info_hash));
    }

    /// Queues a `Stop` command for `info_hash`.
    pub fn stop_torrent(&mut self, info_hash: InfoHash) {
        self.pending_commands.push(EngineCommand::Stop(info_hash));
    }

    /// Queues a `SetPriority` command for `info_hash`.
    pub fn set_priority(&mut self, info_hash: InfoHash, priority: TorrentPriority) {
        self.pending_commands.push(EngineCommand::SetPriority {
            info_hash,
            priority,
        });
    }

    /// Queues a `Remove` command for `info_hash`.
    pub fn remove_torrent(&mut self, info_hash: InfoHash, delete_files: bool) {
        self.pending_commands.push(EngineCommand::Remove {
            info_hash,
            delete_files,
        });
    }

    /// Drains all commands emitted since the last frame so the runner can forward them to the engine.
    pub fn drain_commands(&mut self) -> Vec<EngineCommand> {
        std::mem::take(&mut self.pending_commands)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queues_and_drains_commands() {
        let mut ui = PeercraftUi::new(PathBuf::from("/tmp/downloads"));
        ui.magnet_input = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567".to_owned();
        ui.submit_magnet();
        ui.add_torrent_file(PathBuf::from("/tmp/demo.torrent"));
        let cmds = ui.drain_commands();
        assert_eq!(cmds.len(), 2);
        assert!(matches!(cmds[0], EngineCommand::AddMagnet { .. }));
        assert!(matches!(cmds[1], EngineCommand::AddTorrentFile { .. }));
        assert!(ui.drain_commands().is_empty());
    }

    #[test]
    fn embedded_icon_decodes_as_128x128_rgba_and_app_id_matches_desktop_entry() {
        assert_eq!(APP_ID, "peercraft");
        for (bytes, expected_dim) in [
            (ICON_32_PNG, 32),
            (ICON_64_PNG, 64),
            (ICON_128_PNG, 128),
            (ICON_256_PNG, 256),
        ] {
            let icon = eframe::icon_data::from_png_bytes(bytes)
                .expect("embedded PeerCraft PNG icon must decode cleanly");
            assert_eq!(icon.width, expected_dim);
            assert_eq!(icon.height, expected_dim);
            assert_eq!(icon.rgba.len(), (expected_dim * expected_dim * 4) as usize);
        }

        // High-res cached window icon prefers 256×256.
        let win_icon = shared_window_icon().expect("window icon must load");
        assert_eq!(win_icon.width, 256);
        assert_eq!(win_icon.height, 256);

        // Tray icon helpers load crisp multi-resolution pixmaps.
        let (tw, th, trgba) = tray_icon_rgba().expect("tray icon must load");
        assert_eq!((tw, th), (64, 64));
        assert_eq!(trgba.len(), 64 * 64 * 4);

        let pixmaps = tray_icon_pixmaps();
        let dims: Vec<(u32, u32)> = pixmaps.iter().map(|(w, h, _)| (*w, *h)).collect();
        assert_eq!(dims, vec![(32, 32), (64, 64), (128, 128)]);

        // About modal ColorImage helper decodes the same high-res icon cleanly.
        let color_img = app_icon_color_image().expect("app icon ColorImage must decode");
        assert_eq!(color_img.size, [256, 256]);

        // Fallback skips corrupt bytes without panicking and returns None when all fail.
        let fallback = decode_png_icon(&[b"not-a-png", ICON_128_PNG]).expect("should fall back");
        assert_eq!((fallback.width, fallback.height), (128, 128));
        assert!(decode_png_icon(&[b"corrupt", b""]).is_none());
    }
}
