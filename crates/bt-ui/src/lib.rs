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

use bt_core::{
    AddTorrentOptions, EngineCommand, EngineSnapshot, InfoHash, Metainfo, TorrentPriority,
};

/// Canonical Linux desktop application ID / X11 `WM_CLASS` matching `StartupWMClass=peercraft`
/// in `assets/peercraft.desktop`.
pub const APP_ID: &str = "peercraft";

/// Embedded 128×128 RGBA PNG icon shared by the main window, secondary viewports, and system tray.
pub const ICON_128_PNG: &[u8] = include_bytes!("../../../assets/icons/peercraft-128.png");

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
        let icon = eframe::icon_data::from_png_bytes(ICON_128_PNG)
            .expect("assets/icons/peercraft-128.png must decode as valid PNG");
        assert_eq!(icon.width, 128);
        assert_eq!(icon.height, 128);
        assert_eq!(icon.rgba.len(), 128 * 128 * 4);
    }
}
