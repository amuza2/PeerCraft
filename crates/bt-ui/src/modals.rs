//! Native OS popup viewports for BitTorrent Classic Preferences and Torrent Properties,
//! plus the hierarchical collapsible Files tab with per-file and per-folder checkboxes.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{SystemTime, UNIX_EPOCH};

use bt_core::{
    CreateTorrentOptions, EncryptionMode, EngineCommand, EngineSettings, FilePriority, InfoHash,
    ProxyType, TorrentProperties, TorrentSnapshot, PIECE_SIZE_CHOICES,
};
use egui::{
    Align, Color32, CursorIcon, Frame, Id, Layout, RichText, Sense, Stroke, Vec2, ViewportBuilder,
    ViewportId,
};
use egui_extras::{Column, TableBuilder};

use crate::format::format_bytes;

const ACCENT_BLUE: Color32 = Color32::from_rgb(0, 120, 215);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrefsTab {
    General,
    Connection,
    Bandwidth,
    BitTorrent,
    Queueing,
}

impl PrefsTab {
    const fn title(self) -> &'static str {
        match self {
            Self::General => "General",
            Self::Connection => "Connection",
            Self::Bandwidth => "Bandwidth",
            Self::BitTorrent => "BitTorrent",
            Self::Queueing => "Queueing",
        }
    }
}

/// Renders the BitTorrent Classic Preferences window as a separate native OS viewport
/// (draggable outside the main window). Returns `(saved, theme_changed)`.
pub fn render_preferences_modal(
    ctx: &egui::Context,
    open: &mut bool,
    active_tab: &mut PrefsTab,
    settings: &mut EngineSettings,
    dark_mode: &mut bool,
    download_dir: &mut String,
) -> (bool, bool) {
    if !*open {
        return (false, false);
    }

    let mut saved = false;
    let mut theme_changed = false;
    let mut close_now = false;

    let vp_id = ViewportId::from_hash_of("peercraft_preferences_viewport");
    let builder = ViewportBuilder::default()
        .with_app_id(crate::APP_ID)
        .with_title("Preferences")
        .with_inner_size([660.0, 480.0])
        .with_min_inner_size([560.0, 400.0]);

    ctx.show_viewport_immediate(vp_id, builder, |vp_ctx, _class| {
        if vp_ctx.input(|i| i.viewport().close_requested()) {
            close_now = true;
        }

        // Pinned footer bar with OK / Cancel / Apply
        egui::TopBottomPanel::bottom("prefs_footer")
            .exact_height(38.0)
            .show(vp_ctx, |ui| {
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    ui.add_space(6.0);
                    if ui
                        .add(egui::Button::new("Apply").min_size(Vec2::new(72.0, 24.0)))
                        .clicked()
                    {
                        saved = true;
                    }
                    if ui
                        .add(egui::Button::new("Cancel").min_size(Vec2::new(72.0, 24.0)))
                        .clicked()
                    {
                        close_now = true;
                    }
                    if ui
                        .add(egui::Button::new("OK").min_size(Vec2::new(72.0, 24.0)))
                        .clicked()
                    {
                        saved = true;
                        close_now = true;
                    }
                });
            });

        // Left fixed-width category list (~150px) with solid blue highlight on active item
        egui::SidePanel::left("prefs_categories")
            .exact_width(150.0)
            .resizable(false)
            .show(vp_ctx, |ui| {
                ui.add_space(6.0);
                for tab in [
                    PrefsTab::General,
                    PrefsTab::Connection,
                    PrefsTab::Bandwidth,
                    PrefsTab::BitTorrent,
                    PrefsTab::Queueing,
                ] {
                    let selected = *active_tab == tab;
                    let fill = if selected {
                        ACCENT_BLUE
                    } else {
                        Color32::TRANSPARENT
                    };
                    let text_color = if selected {
                        Color32::WHITE
                    } else {
                        ui.visuals().text_color()
                    };
                    let btn = egui::Button::new(RichText::new(tab.title()).color(text_color))
                        .fill(fill)
                        .frame(false)
                        .min_size(Vec2::new(ui.available_width(), 24.0));
                    if ui.add(btn).clicked() {
                        *active_tab = tab;
                    }
                }
                ui.add_space(12.0);
                ui.separator();
                if ui.checkbox(dark_mode, "Dark Theme").changed() {
                    theme_changed = true;
                }
            });

        // Right panel with full-width blue header banner + aligned framed groups
        egui::CentralPanel::default().show(vp_ctx, |ui| {
            Frame::NONE
                .fill(ACCENT_BLUE)
                .inner_margin(egui::Margin::symmetric(10, 6))
                .show(ui, |ui| {
                    ui.set_width(ui.available_width());
                    ui.label(
                        RichText::new(active_tab.title())
                            .color(Color32::WHITE)
                            .strong()
                            .size(15.0),
                    );
                });
            ui.add_space(8.0);

            egui::ScrollArea::vertical()
                .id_salt(("prefs_page_scroll", *active_tab as u8))
                .auto_shrink([false, false])
                .show(ui, |ui| match *active_tab {
                    PrefsTab::General => render_general_page(ui, settings),
                    PrefsTab::Connection => render_connection_page(ui, settings, download_dir),
                    PrefsTab::Bandwidth => render_bandwidth_page(ui, settings),
                    PrefsTab::BitTorrent => render_bittorrent_page(ui, settings),
                    PrefsTab::Queueing => render_queueing_page(ui, settings),
                });
        });
    });

    if close_now {
        *open = false;
    }
    (saved, theme_changed)
}

fn render_general_page(ui: &mut egui::Ui, settings: &mut EngineSettings) {
    Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.label(RichText::new("Behavior").strong());
        ui.add_space(4.0);
        ui.checkbox(
            &mut settings.close_to_tray,
            "Minimize to system tray when closing window",
        );
        ui.checkbox(
            &mut settings.desktop_notifications,
            "Show desktop notification when a torrent finishes",
        );
    });
}

fn render_connection_page(
    ui: &mut egui::Ui,
    settings: &mut EngineSettings,
    download_dir: &mut String,
) {
    Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.label(RichText::new("Listening Port").strong());
        ui.add_space(4.0);
        ui.horizontal(|ui| {
            ui.label("Port used for incoming connections:");
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                if ui.button("Random port").clicked() {
                    let nanos = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .map(|d| d.subsec_nanos())
                        .unwrap_or(12345);
                    settings.listen_port = 10_000 + (nanos % 50_000) as u16;
                }
                ui.add_sized(
                    [80.0, 20.0],
                    egui::DragValue::new(&mut settings.listen_port).range(1024..=65535),
                );
            });
        });
        ui.checkbox(&mut settings.enable_upnp, "Enable UPnP port mapping");
        ui.checkbox(&mut settings.enable_nat_pmp, "Enable NAT-PMP port mapping");
        ui.checkbox(&mut settings.randomize_port, "Randomize port each start");
    });

    ui.add_space(6.0);
    Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.label(RichText::new("Default Download Folder").strong());
        ui.add_space(4.0);
        ui.horizontal(|ui| {
            ui.add(
                egui::TextEdit::singleline(download_dir).desired_width(ui.available_width() - 84.0),
            );
            if ui.button("Browse...").clicked() {
                if let Some(folder) = rfd::FileDialog::new()
                    .set_title("Choose Default Download Folder")
                    .pick_folder()
                {
                    *download_dir = folder.to_string_lossy().into_owned();
                }
            }
        });
    });

    ui.add_space(6.0);
    Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.label(RichText::new("Proxy Server").strong());
        ui.add_space(4.0);
        egui::Grid::new("proxy_grid")
            .num_columns(2)
            .spacing([12.0, 4.0])
            .show(ui, |ui| {
                ui.label("Type:");
                egui::ComboBox::from_id_salt("proxy_type_combo")
                    .selected_text(settings.proxy_type.as_str())
                    .show_ui(ui, |ui| {
                        for pt in [
                            ProxyType::None,
                            ProxyType::Socks4,
                            ProxyType::Socks5,
                            ProxyType::Http,
                        ] {
                            ui.selectable_value(&mut settings.proxy_type, pt, pt.as_str());
                        }
                    });
                ui.end_row();

                let enabled = settings.proxy_type != ProxyType::None;
                ui.label("Proxy:");
                ui.add_enabled(
                    enabled,
                    egui::TextEdit::singleline(&mut settings.proxy_host).desired_width(220.0),
                );
                ui.end_row();

                ui.label("Port:");
                ui.add_enabled(
                    enabled,
                    egui::DragValue::new(&mut settings.proxy_port).range(1..=65535),
                );
                ui.end_row();

                ui.label("");
                ui.add_enabled(
                    enabled,
                    egui::Checkbox::new(&mut settings.proxy_auth, "Authentication"),
                );
                ui.end_row();

                let auth_on = enabled && settings.proxy_auth;
                ui.label("Username:");
                ui.add_enabled(
                    auth_on,
                    egui::TextEdit::singleline(&mut settings.proxy_username).desired_width(220.0),
                );
                ui.end_row();

                ui.label("Password:");
                ui.add_enabled(
                    auth_on,
                    egui::TextEdit::singleline(&mut settings.proxy_password)
                        .password(true)
                        .desired_width(220.0),
                );
                ui.end_row();
            });
    });
}

fn aligned_u64_row(ui: &mut egui::Ui, label: &str, value: &mut u64, enabled: bool) {
    ui.horizontal(|ui| {
        ui.add_enabled(enabled, egui::Label::new(label));
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            ui.add_enabled(enabled, egui::DragValue::new(value).range(0..=1_000_000));
        });
    });
}

fn aligned_usize_row(ui: &mut egui::Ui, label: &str, value: &mut usize, min: usize, max: usize) {
    ui.horizontal(|ui| {
        ui.label(label);
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            ui.add(egui::DragValue::new(value).range(min..=max));
        });
    });
}

fn render_queueing_page(ui: &mut egui::Ui, settings: &mut EngineSettings) {
    Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.label(RichText::new("Queue Settings").strong());
        ui.add_space(4.0);
        aligned_usize_row(
            ui,
            "Maximum number of active torrents (upload or download): [0: unlimited]",
            &mut settings.max_active_torrents,
            0,
            1000,
        );
        aligned_usize_row(
            ui,
            "Maximum number of active downloads: [0: unlimited]",
            &mut settings.max_active_downloads,
            0,
            1000,
        );
        aligned_usize_row(
            ui,
            "Maximum number of active seeds: [0: unlimited]",
            &mut settings.max_active_seeds,
            0,
            1000,
        );
    });
}

fn render_bandwidth_page(ui: &mut egui::Ui, settings: &mut EngineSettings) {
    Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.label(RichText::new("Global Upload Rate Limiting").strong());
        ui.add_space(4.0);
        aligned_u64_row(
            ui,
            "Maximum upload rate (kB/s): [0: unlimited]",
            &mut settings.max_upload_kbps,
            true,
        );
        ui.horizontal(|ui| {
            ui.checkbox(
                &mut settings.alt_upload_when_not_downloading,
                "Alternate upload rate when not downloading (kB/s):",
            );
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.add_enabled(
                    settings.alt_upload_when_not_downloading,
                    egui::DragValue::new(&mut settings.alt_upload_kbps).range(0..=1_000_000),
                );
            });
        });
    });

    ui.add_space(6.0);
    Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.label(RichText::new("Global Download Rate Limiting").strong());
        ui.add_space(4.0);
        aligned_u64_row(
            ui,
            "Maximum download rate (kB/s): [0: unlimited]",
            &mut settings.max_download_kbps,
            true,
        );
    });

    ui.add_space(6.0);
    Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.label(RichText::new("Number of Connections").strong());
        ui.add_space(4.0);
        aligned_usize_row(
            ui,
            "Global maximum number of connections:",
            &mut settings.max_global_connections,
            1,
            2000,
        );
        aligned_usize_row(
            ui,
            "Maximum number of connected peers per torrent:",
            &mut settings.max_peers_per_torrent,
            1,
            500,
        );
        aligned_usize_row(
            ui,
            "Number of upload slots per torrent:",
            &mut settings.upload_slots_per_torrent,
            1,
            100,
        );
    });
}

fn render_bittorrent_page(ui: &mut egui::Ui, settings: &mut EngineSettings) {
    Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.label(RichText::new("Basic BitTorrent Features").strong());
        ui.add_space(4.0);
        egui::Grid::new("bt_features_grid")
            .num_columns(2)
            .spacing([18.0, 4.0])
            .show(ui, |ui| {
                ui.checkbox(&mut settings.enable_dht, "Enable DHT Network");
                ui.checkbox(
                    &mut settings.enable_dht_new_torrents,
                    "Enable DHT for new torrents",
                );
                ui.end_row();

                ui.checkbox(&mut settings.enable_lpd, "Enable Local Peer Discovery");
                ui.checkbox(
                    &mut settings.enable_utp,
                    "Enable bandwidth management [uTP]",
                );
                ui.end_row();

                ui.checkbox(
                    &mut settings.enable_udp_trackers,
                    "Enable UDP tracker support",
                );
                ui.checkbox(
                    &mut settings.enable_scrape,
                    "Ask tracker for scrape information",
                );
                ui.end_row();

                ui.checkbox(&mut settings.enable_pex, "Enable Peer Exchange");
                ui.checkbox(
                    &mut settings.limit_local_peer_bandwidth,
                    "Limit local peer bandwidth",
                );
                ui.end_row();
            });
    });

    ui.add_space(6.0);
    Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.label(RichText::new("Protocol Encryption").strong());
        ui.add_space(4.0);
        ui.horizontal(|ui| {
            ui.label("Outgoing:");
            egui::ComboBox::from_id_salt("enc_mode_combo")
                .selected_text(settings.encryption_mode.as_str())
                .show_ui(ui, |ui| {
                    for mode in [
                        EncryptionMode::Disabled,
                        EncryptionMode::Enabled,
                        EncryptionMode::Forced,
                    ] {
                        ui.selectable_value(&mut settings.encryption_mode, mode, mode.as_str());
                    }
                });
            ui.add_space(12.0);
            ui.checkbox(
                &mut settings.allow_incoming_legacy,
                "Allow incoming legacy connections",
            );
        });
    });
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PropsTab {
    General,
    Advanced,
}

/// Editable state for the BitTorrent Classic `Torrent Properties` native viewport.
#[derive(Debug, Clone)]
pub struct PropertiesDialog {
    pub info_hash: InfoHash,
    pub torrent_name: String,
    pub save_path: String,
    pub piece_length: u64,
    pub num_pieces: usize,
    pub tab: PropsTab,
    pub trackers_text: String,
    pub focus_trackers: bool,
    pub props: TorrentProperties,
}

impl PropertiesDialog {
    pub fn from_snapshot(t: &TorrentSnapshot, focus_trackers: bool) -> Self {
        Self {
            info_hash: t.info_hash,
            torrent_name: t.name.clone(),
            save_path: t.save_path.display().to_string(),
            piece_length: t.piece_length,
            num_pieces: t.num_pieces,
            tab: PropsTab::General,
            trackers_text: t.properties.trackers_to_text(),
            focus_trackers,
            props: t.properties.clone(),
        }
    }
}

/// Renders the `Torrent Properties` window as a separate native OS viewport.
/// Returns `Some(EngineCommand::UpdateTorrentProperties)` on OK.
pub fn render_properties_modal(
    ctx: &egui::Context,
    dialog_slot: &mut Option<PropertiesDialog>,
) -> Option<EngineCommand> {
    let mut dialog = dialog_slot.take()?;

    let mut confirmed = false;
    let mut cancelled = false;

    let vp_id = ViewportId::from_hash_of(("peercraft_properties_viewport", dialog.info_hash));
    let builder = ViewportBuilder::default()
        .with_app_id(crate::APP_ID)
        .with_title(format!("{} - Properties", dialog.torrent_name))
        .with_inner_size([520.0, 540.0])
        .with_min_inner_size([440.0, 440.0]);

    ctx.show_viewport_immediate(vp_id, builder, |vp_ctx, _class| {
        if vp_ctx.input(|i| i.viewport().close_requested()) {
            cancelled = true;
        }

        // Top General / Advanced tab bar
        egui::TopBottomPanel::top("props_tabs")
            .exact_height(28.0)
            .show(vp_ctx, |ui| {
                ui.horizontal_centered(|ui| {
                    ui.selectable_value(&mut dialog.tab, PropsTab::General, "General");
                    ui.selectable_value(&mut dialog.tab, PropsTab::Advanced, "Advanced");
                });
            });

        // Pinned footer with OK / Cancel
        egui::TopBottomPanel::bottom("props_footer")
            .exact_height(38.0)
            .show(vp_ctx, |ui| {
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    ui.add_space(6.0);
                    if ui
                        .add(egui::Button::new("Cancel").min_size(Vec2::new(72.0, 24.0)))
                        .clicked()
                    {
                        cancelled = true;
                    }
                    if ui
                        .add(egui::Button::new("OK").min_size(Vec2::new(72.0, 24.0)))
                        .clicked()
                    {
                        confirmed = true;
                    }
                });
            });

        egui::CentralPanel::default().show(vp_ctx, |ui| {
            egui::ScrollArea::vertical()
                .auto_shrink([false, false])
                .show(ui, |ui| match dialog.tab {
                    PropsTab::General => render_props_general_tab(ui, &mut dialog),
                    PropsTab::Advanced => render_props_advanced_tab(ui, &dialog),
                });
        });
    });

    if confirmed {
        dialog.props.tracker_tiers = TorrentProperties::parse_trackers_text(&dialog.trackers_text);
        Some(EngineCommand::UpdateTorrentProperties {
            info_hash: dialog.info_hash,
            properties: Box::new(dialog.props),
        })
    } else {
        if !cancelled {
            *dialog_slot = Some(dialog);
        }
        None
    }
}

fn render_props_general_tab(ui: &mut egui::Ui, dialog: &mut PropertiesDialog) {
    // 1. Trackers group
    Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.label(RichText::new("Trackers (separate tiers with an empty line)").strong());
        ui.add_space(4.0);
        egui::ScrollArea::vertical()
            .id_salt("props_trackers_scroll")
            .max_height(110.0)
            .show(ui, |ui| {
                let resp = ui.add(
                    egui::TextEdit::multiline(&mut dialog.trackers_text)
                        .desired_rows(5)
                        .desired_width(f32::INFINITY),
                );
                if dialog.focus_trackers {
                    resp.request_focus();
                    dialog.focus_trackers = false;
                }
            });
    });

    ui.add_space(6.0);

    // 2. Bandwidth Settings group
    Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.label(RichText::new("Bandwidth Settings").strong());
        ui.add_space(4.0);
        aligned_u64_row(
            ui,
            "Maximum upload rate (kB/s): [0: default]",
            &mut dialog.props.max_upload_kbps,
            true,
        );
        aligned_u64_row(
            ui,
            "Maximum download rate (kB/s): [0: default]",
            &mut dialog.props.max_download_kbps,
            true,
        );
        aligned_usize_row(
            ui,
            "Number of upload slots: [0: default]",
            &mut dialog.props.upload_slots,
            0,
            100,
        );
    });

    ui.add_space(6.0);

    // 3. Seeding Goal group
    Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.label(RichText::new("Seeding Goal").strong());
        ui.add_space(4.0);
        ui.checkbox(
            &mut dialog.props.override_seeding_goal,
            "Override default settings",
        );
        let ov = dialog.props.override_seeding_goal;
        ui.horizontal(|ui| {
            ui.add_enabled(ov, egui::Label::new("Minimum ratio (%):"));
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.add_enabled(
                    ov,
                    egui::DragValue::new(&mut dialog.props.min_ratio_pct).range(0..=10_000),
                );
            });
        });
        ui.horizontal(|ui| {
            ui.add_enabled(ov, egui::Label::new("Minimum seeding time (minutes):"));
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.add_enabled(
                    ov,
                    egui::DragValue::new(&mut dialog.props.min_seeding_mins).range(0..=100_000),
                );
            });
        });
        ui.horizontal(|ui| {
            ui.add_enabled(ov, egui::Label::new("Minimum number of available seeds:"));
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.add_enabled(
                    ov,
                    egui::DragValue::new(&mut dialog.props.min_available_seeds).range(0..=1000),
                );
            });
        });
    });

    ui.add_space(6.0);

    // 4. Other Settings group (2-column checkbox grid)
    Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.label(RichText::new("Other Settings").strong());
        ui.add_space(4.0);
        egui::Grid::new("props_other_grid")
            .num_columns(2)
            .spacing([40.0, 4.0])
            .show(ui, |ui| {
                ui.checkbox(&mut dialog.props.initial_seeding, "Initial Seeding");
                ui.checkbox(&mut dialog.props.enable_pex, "Peer Exchange");
                ui.end_row();

                ui.checkbox(&mut dialog.props.enable_dht, "Enable DHT");
                ui.checkbox(&mut dialog.props.enable_lpd, "Local Peer Discovery");
                ui.end_row();
            });
    });
}

fn render_props_advanced_tab(ui: &mut egui::Ui, dialog: &PropertiesDialog) {
    Frame::group(ui.style()).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.label(RichText::new("Torrent Metadata").strong());
        ui.add_space(4.0);
        egui::Grid::new("props_adv_grid")
            .num_columns(2)
            .spacing([12.0, 6.0])
            .show(ui, |ui| {
                ui.label("Info-Hash:");
                ui.monospace(dialog.info_hash.to_hex());
                ui.end_row();

                ui.label("Piece Length:");
                ui.label(format_bytes(dialog.piece_length));
                ui.end_row();

                ui.label("Pieces:");
                ui.label(dialog.num_pieces.to_string());
                ui.end_row();

                ui.label("Save Path:");
                ui.add(egui::Label::new(&dialog.save_path).wrap());
                ui.end_row();
            });
    });
}

/// Action returned by [`render_files_tree_tab`].
pub enum FilesTabAction {
    UpdateSelection(EngineCommand),
    OpenFile(PathBuf),
    OpenContainingFolder(PathBuf),
}

#[derive(Default)]
struct FolderNode {
    subfolders: BTreeMap<String, FolderNode>,
    files: Vec<(usize, String, String, u64, u64)>, // (idx, name, rel_path, size, byte_offset)
}

impl FolderNode {
    fn insert(
        &mut self,
        segments: &[&str],
        file_idx: usize,
        rel_path: &str,
        size: u64,
        byte_offset: u64,
    ) {
        if let Some((&first, rest)) = segments.split_first() {
            if rest.is_empty() {
                self.files.push((
                    file_idx,
                    first.to_owned(),
                    rel_path.to_owned(),
                    size,
                    byte_offset,
                ));
            } else {
                self.subfolders.entry(first.to_owned()).or_default().insert(
                    rest,
                    file_idx,
                    rel_path,
                    size,
                    byte_offset,
                );
            }
        }
    }

    fn collect_file_indices(&self, out: &mut Vec<usize>) {
        for &(idx, _, _, _, _) in &self.files {
            out.push(idx);
        }
        for sub in self.subfolders.values() {
            sub.collect_file_indices(out);
        }
    }

    fn total_size(&self) -> u64 {
        let own: u64 = self.files.iter().map(|(_, _, _, sz, _)| *sz).sum();
        let sub: u64 = self.subfolders.values().map(FolderNode::total_size).sum();
        own + sub
    }
}

enum FlatFileRow {
    Folder {
        depth: usize,
        key: String,
        name: String,
        size: u64,
        child_indices: Vec<usize>,
        expanded: bool,
    },
    File {
        depth: usize,
        idx: usize,
        name: String,
        rel_path: String,
        size: u64,
        done_pct: f32,
    },
}

fn resolve_file_path(t: &TorrentSnapshot, rel_path: &str) -> PathBuf {
    if t.files.len() == 1 && !rel_path.contains('/') && rel_path == t.name {
        t.save_path.clone()
    } else {
        let mut p = t.save_path.clone();
        for seg in rel_path.split('/').filter(|s| !s.is_empty()) {
            p.push(seg);
        }
        p
    }
}

fn file_done_pct(t: &TorrentSnapshot, byte_offset: u64, size: u64) -> f32 {
    if size == 0 {
        return if t.progress >= 1.0 { 100.0 } else { 0.0 };
    }
    if t.piece_length == 0 || t.num_pieces == 0 {
        return t.progress * 100.0;
    }
    let first_piece = (byte_offset / t.piece_length) as usize;
    let last_piece = ((byte_offset + size - 1) / t.piece_length) as usize;
    let end_piece = last_piece.min(t.num_pieces.saturating_sub(1));
    let total = end_piece.saturating_sub(first_piece) + 1;
    let have = (first_piece..=end_piece)
        .filter(|&p| t.pieces.has_piece(p))
        .count();
    (have as f32 / total as f32) * 100.0
}

fn flatten_folder_rows(
    ui: &egui::Ui,
    t: &TorrentSnapshot,
    node: &FolderNode,
    depth: usize,
    prefix: &str,
    out: &mut Vec<FlatFileRow>,
) {
    for (folder_name, sub) in &node.subfolders {
        let key = format!("{prefix}/{folder_name}");
        let state_id = Id::new(("files_folder_open", t.info_hash, &key));
        let expanded = ui.data(|d| d.get_temp::<bool>(state_id)).unwrap_or(true);
        let mut child_indices = Vec::new();
        sub.collect_file_indices(&mut child_indices);
        out.push(FlatFileRow::Folder {
            depth,
            key: key.clone(),
            name: folder_name.clone(),
            size: sub.total_size(),
            child_indices,
            expanded,
        });
        if expanded {
            flatten_folder_rows(ui, t, sub, depth + 1, &key, out);
        }
    }
    for (idx, name, rel_path, size, offset) in &node.files {
        out.push(FlatFileRow::File {
            depth,
            idx: *idx,
            name: name.clone(),
            rel_path: rel_path.clone(),
            size: *size,
            done_pct: file_done_pct(t, *offset, *size),
        });
    }
}

/// Renders the aligned, collapsible **Files** table with checkboxes, clickable filenames
/// to open files in the OS default app, and a right-click context menu.
pub fn render_files_tree_tab(
    ui: &mut egui::Ui,
    selected: Option<&TorrentSnapshot>,
) -> Option<FilesTabAction> {
    let Some(t) = selected else {
        ui.label("Select a torrent to view files.");
        return None;
    };
    if t.files.is_empty() {
        ui.label("No files listed yet (fetching metadata...).");
        return None;
    }

    let mut priorities: Vec<FilePriority> = t.files.iter().map(|f| f.priority).collect();
    let mut updates: Vec<(usize, FilePriority)> = Vec::new();
    let mut open_file_path: Option<PathBuf> = None;
    let mut open_folder_path: Option<PathBuf> = None;

    let mut root = FolderNode::default();
    let mut cursor = 0u64;
    for (idx, f) in t.files.iter().enumerate() {
        let segs: Vec<&str> = f.path.split('/').filter(|s| !s.is_empty()).collect();
        root.insert(&segs, idx, &f.path, f.size, cursor);
        cursor = cursor.saturating_add(f.size);
    }

    ui.horizontal(|ui| {
        if ui.small_button("Select All").clicked() {
            for (idx, slot) in priorities.iter_mut().enumerate() {
                if *slot == FilePriority::Skip {
                    *slot = FilePriority::Normal;
                    updates.push((idx, FilePriority::Normal));
                }
            }
        }
        if ui.small_button("Unselect All").clicked() {
            for (idx, slot) in priorities.iter_mut().enumerate() {
                if *slot != FilePriority::Skip {
                    *slot = FilePriority::Skip;
                    updates.push((idx, FilePriority::Skip));
                }
            }
        }
    });
    ui.separator();

    let mut flat_rows = Vec::new();
    flatten_folder_rows(ui, t, &root, 0, "root", &mut flat_rows);
    let mut toggle_folder: Option<(String, bool)> = None;
    let dim_color = ui.visuals().weak_text_color();

    ui.scope(|ui| {
        ui.visuals_mut().widgets.noninteractive.bg_stroke = Stroke::NONE;
        TableBuilder::new(ui)
            .striped(true)
            .resizable(true)
            .vscroll(false)
            .cell_layout(Layout::left_to_right(Align::Center))
            .sense(Sense::click())
            .column(Column::initial(360.0).at_least(160.0))
            .column(Column::initial(88.0).at_least(65.0))
            .column(Column::initial(110.0).at_least(85.0))
            .column(Column::initial(96.0).at_least(80.0))
            .header(20.0, |mut header| {
                header.col(|ui| {
                    ui.add(egui::Label::new(RichText::new("Name").strong()).selectable(false));
                });
                header.col(|ui| {
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        ui.add(egui::Label::new(RichText::new("Size").strong()).selectable(false));
                    });
                });
                header.col(|ui| {
                    ui.add(egui::Label::new(RichText::new("Progress").strong()).selectable(false));
                });
                header.col(|ui| {
                    ui.add(egui::Label::new(RichText::new("Priority").strong()).selectable(false));
                });
            })
            .body(|mut body| {
                for item in &flat_rows {
                    match item {
                        FlatFileRow::Folder {
                            depth,
                            key,
                            name,
                            size,
                            child_indices,
                            expanded,
                        } => {
                            let all_checked = !child_indices.is_empty()
                                && child_indices.iter().all(|&i| {
                                    priorities
                                        .get(i)
                                        .copied()
                                        .unwrap_or(FilePriority::Normal)
                                        .is_wanted()
                                });
                            let mut folder_checked = all_checked;
                            body.row(22.0, |mut row| {
                                row.col(|ui| {
                                    ui.add_space((*depth as f32) * 16.0);
                                    if ui.checkbox(&mut folder_checked, "").changed() {
                                        let next = if folder_checked {
                                            FilePriority::Normal
                                        } else {
                                            FilePriority::Skip
                                        };
                                        for &idx in child_indices {
                                            if let Some(slot) = priorities.get_mut(idx) {
                                                if (folder_checked && *slot == FilePriority::Skip)
                                                    || (!folder_checked
                                                        && *slot != FilePriority::Skip)
                                                {
                                                    *slot = next;
                                                    updates.push((idx, next));
                                                }
                                            }
                                        }
                                    }
                                    let arrow = if *expanded { "▾" } else { "▸" };
                                    let btn = ui
                                        .add(
                                            egui::Label::new(
                                                RichText::new(format!("{arrow} {name}")).strong(),
                                            )
                                            .selectable(false)
                                            .sense(Sense::click()),
                                        )
                                        .on_hover_cursor(CursorIcon::PointingHand);
                                    if btn.clicked() {
                                        toggle_folder = Some((key.clone(), !expanded));
                                    }
                                });
                                row.col(|ui| {
                                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                        ui.add(
                                            egui::Label::new(format_bytes(*size)).selectable(false),
                                        );
                                    });
                                });
                                row.col(|_ui| {});
                                row.col(|_ui| {});
                            });
                        }
                        FlatFileRow::File {
                            depth,
                            idx,
                            name,
                            rel_path,
                            size,
                            done_pct,
                        } => {
                            let mut prio = priorities
                                .get(*idx)
                                .copied()
                                .unwrap_or(FilePriority::Normal);
                            let is_skipped = prio == FilePriority::Skip;
                            let mut checked = !is_skipped;
                            let full_path = resolve_file_path(t, rel_path);
                            body.row(22.0, |mut row| {
                                row.col(|ui| {
                                    ui.add_space((*depth as f32) * 16.0);
                                    if ui.checkbox(&mut checked, "").changed() {
                                        let next = if checked {
                                            FilePriority::Normal
                                        } else {
                                            FilePriority::Skip
                                        };
                                        prio = next;
                                        if let Some(slot) = priorities.get_mut(*idx) {
                                            *slot = next;
                                        }
                                        updates.push((*idx, next));
                                    }
                                    let is_hovered =
                                        ui.rect_contains_pointer(ui.available_rect_before_wrap());
                                    let mut rt = RichText::new(name);
                                    if is_skipped {
                                        rt = rt.color(dim_color);
                                    }
                                    if is_hovered {
                                        rt = rt.underline();
                                    }
                                    let lbl = ui
                                        .add(
                                            egui::Label::new(rt)
                                                .selectable(false)
                                                .truncate()
                                                .sense(Sense::click()),
                                        )
                                        .on_hover_cursor(CursorIcon::PointingHand)
                                        .on_hover_text(full_path.to_string_lossy());
                                    if lbl.clicked() || lbl.double_clicked() {
                                        open_file_path = Some(full_path.clone());
                                    }
                                    lbl.context_menu(|ui| {
                                        render_file_row_context_menu(
                                            ui,
                                            *idx,
                                            &full_path,
                                            &mut priorities,
                                            &mut updates,
                                            &mut open_file_path,
                                            &mut open_folder_path,
                                        );
                                    });
                                });
                                row.col(|ui| {
                                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                        let mut rt = RichText::new(format_bytes(*size));
                                        if is_skipped {
                                            rt = rt.color(dim_color);
                                        }
                                        ui.add(egui::Label::new(rt).selectable(false));
                                    });
                                });
                                row.col(|ui| {
                                    let bar =
                                        egui::ProgressBar::new((*done_pct / 100.0).clamp(0.0, 1.0))
                                            .text(format!("{done_pct:.1}%"))
                                            .desired_height(14.0);
                                    ui.add_enabled(!is_skipped, bar);
                                });
                                row.col(|ui| {
                                    let prev_prio = prio;
                                    egui::ComboBox::from_id_salt((
                                        "file_prio_combo",
                                        t.info_hash,
                                        *idx,
                                    ))
                                    .width(78.0)
                                    .selected_text(prio.as_str())
                                    .show_ui(ui, |ui| {
                                        for opt in [
                                            FilePriority::Skip,
                                            FilePriority::Normal,
                                            FilePriority::High,
                                        ] {
                                            ui.selectable_value(&mut prio, opt, opt.as_str());
                                        }
                                    });
                                    if prio != prev_prio {
                                        if let Some(slot) = priorities.get_mut(*idx) {
                                            *slot = prio;
                                        }
                                        updates.push((*idx, prio));
                                    }
                                });

                                let resp = row.response();
                                resp.context_menu(|ui| {
                                    render_file_row_context_menu(
                                        ui,
                                        *idx,
                                        &full_path,
                                        &mut priorities,
                                        &mut updates,
                                        &mut open_file_path,
                                        &mut open_folder_path,
                                    );
                                });
                            });
                        }
                    }
                }
            });
    });

    if let Some((key, next_open)) = toggle_folder {
        let state_id = Id::new(("files_folder_open", t.info_hash, key));
        ui.data_mut(|d| d.insert_temp(state_id, next_open));
    }

    if let Some(p) = open_file_path {
        Some(FilesTabAction::OpenFile(p))
    } else if let Some(p) = open_folder_path {
        Some(FilesTabAction::OpenContainingFolder(p))
    } else if !updates.is_empty() {
        Some(FilesTabAction::UpdateSelection(
            EngineCommand::SetFilePriorities {
                info_hash: t.info_hash,
                updates,
            },
        ))
    } else {
        None
    }
}

fn render_file_row_context_menu(
    ui: &mut egui::Ui,
    idx: usize,
    full_path: &Path,
    priorities: &mut [FilePriority],
    updates: &mut Vec<(usize, FilePriority)>,
    open_file_path: &mut Option<PathBuf>,
    open_folder_path: &mut Option<PathBuf>,
) {
    if ui.button("Open").clicked() {
        *open_file_path = Some(full_path.to_path_buf());
        ui.close_menu();
    }
    if ui.button("Open Containing Folder").clicked() {
        *open_folder_path = Some(full_path.to_path_buf());
        ui.close_menu();
    }
    ui.separator();
    let current = priorities.get(idx).copied().unwrap_or(FilePriority::Normal);
    for (label, target) in [
        ("High", FilePriority::High),
        ("Normal", FilePriority::Normal),
        ("Do Not Download (Skip)", FilePriority::Skip),
    ] {
        if ui.selectable_label(current == target, label).clicked() {
            if let Some(slot) = priorities.get_mut(idx) {
                *slot = target;
            }
            updates.push((idx, target));
            ui.close_menu();
        }
    }
    ui.separator();
    if ui.button("Select All").clicked() {
        for (i, slot) in priorities.iter_mut().enumerate() {
            if *slot == FilePriority::Skip {
                *slot = FilePriority::Normal;
                updates.push((i, FilePriority::Normal));
            }
        }
        ui.close_menu();
    }
    if ui.button("Unselect All").clicked() {
        for (i, slot) in priorities.iter_mut().enumerate() {
            if *slot != FilePriority::Skip {
                *slot = FilePriority::Skip;
                updates.push((i, FilePriority::Skip));
            }
        }
        ui.close_menu();
    }
}

/// Inspects resolved destination paths for all checked/selected files (and the top-level
/// `<save_dir>/<torrent_name>` folder for multi-file torrents) and returns any paths that
/// already exist on disk. Unchecked files are ignored.
pub fn find_existing_target_paths(
    save_dir: &Path,
    torrent_name: &str,
    is_multi_file: bool,
    files: &[(&str, bool)],
) -> Vec<PathBuf> {
    let mut existing = Vec::new();
    let mut seen = HashSet::new();
    let trimmed_name = torrent_name.trim();

    if is_multi_file {
        let any_selected = files.is_empty() || files.iter().any(|(_, sel)| *sel);
        let root_dir = if trimmed_name.is_empty() {
            save_dir.to_path_buf()
        } else {
            save_dir.join(trimmed_name)
        };
        if any_selected
            && !trimmed_name.is_empty()
            && root_dir.exists()
            && seen.insert(root_dir.clone())
        {
            existing.push(root_dir.clone());
        }
        for (rel_path, selected) in files {
            if !selected {
                continue;
            }
            let rel = rel_path.trim_start_matches('/');
            if rel.is_empty() {
                continue;
            }
            let full = root_dir.join(rel);
            if full.exists() && seen.insert(full.clone()) {
                existing.push(full);
            }
        }
    } else if files.is_empty() {
        if !trimmed_name.is_empty() {
            let full = save_dir.join(trimmed_name);
            if full.exists() {
                existing.push(full);
            }
        }
    } else {
        for (rel_path, selected) in files {
            if !selected {
                continue;
            }
            let rel = rel_path.trim_start_matches('/');
            let full = if rel.is_empty() {
                save_dir.join(trimmed_name)
            } else {
                save_dir.join(rel)
            };
            if full.exists() && seen.insert(full.clone()) {
                existing.push(full);
            }
        }
    }

    existing
}

/// User action from the "Existing Files" confirmation modal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExistingFilesAction {
    Continue,
    GoBack,
}

/// Active background `.torrent` creation job tracked by [`CreateTorrentDialog`].
pub struct CreateTorrentJob {
    pub bytes_done: Arc<AtomicU64>,
    pub bytes_total: Arc<AtomicU64>,
    pub cancel: Arc<AtomicBool>,
    pub output_path: PathBuf,
    pub source_parent: PathBuf,
    pub start_seeding: bool,
    pub rx: mpsc::Receiver<Result<Vec<u8>, String>>,
}

/// State for the `File -> Create Torrent...` modal viewport.
pub struct CreateTorrentDialog {
    pub source_path: String,
    pub ignore_patterns: String,
    pub trackers_text: String,
    pub web_seeds_text: String,
    pub comment: String,
    /// `None` = Auto detect; `Some(bytes)` = manual power-of-two piece length.
    pub piece_length: Option<u32>,
    pub is_private: bool,
    pub source_tag: String,
    pub start_seeding: bool,
    pub error_message: Option<String>,
    pub active_job: Option<CreateTorrentJob>,
}

impl Default for CreateTorrentDialog {
    fn default() -> Self {
        Self {
            source_path: String::new(),
            ignore_patterns: ".DS_Store, Thumbs.db".to_owned(),
            trackers_text: String::new(),
            web_seeds_text: String::new(),
            comment: String::new(),
            piece_length: None,
            is_private: false,
            source_tag: String::new(),
            start_seeding: true,
            error_message: None,
            active_job: None,
        }
    }
}

/// Action emitted by [`render_create_torrent_modal`].
pub enum CreateTorrentAction {
    StartCreate {
        options: Box<CreateTorrentOptions>,
        output_path: PathBuf,
        source_parent: PathBuf,
        start_seeding: bool,
    },
    CancelJob,
    Close,
}

fn format_piece_size_label(piece_len: Option<u32>) -> String {
    match piece_len {
        None => "Auto detect".to_owned(),
        Some(n) if n >= 1024 * 1024 => format!("{} MiB", n / (1024 * 1024)),
        Some(n) => format!("{} KiB", n / 1024),
    }
}

/// Renders the `Create New Torrent` modal viewport.
pub fn render_create_torrent_modal(
    ctx: &egui::Context,
    dialog: &mut CreateTorrentDialog,
) -> Option<CreateTorrentAction> {
    let mut action: Option<CreateTorrentAction> = None;
    let is_running = dialog.active_job.is_some();

    let vp_id = ViewportId::from_hash_of("peercraft_create_torrent_viewport");
    let builder = ViewportBuilder::default()
        .with_app_id(crate::APP_ID)
        .with_title("Create New Torrent")
        .with_inner_size([560.0, 520.0])
        .with_min_inner_size([460.0, 440.0]);

    ctx.show_viewport_immediate(vp_id, builder, |vp_ctx, _class| {
        if vp_ctx.input(|i| i.viewport().close_requested()) {
            action = Some(if is_running {
                CreateTorrentAction::CancelJob
            } else {
                CreateTorrentAction::Close
            });
        }

        egui::TopBottomPanel::bottom("create_torrent_footer")
            .exact_height(46.0)
            .show(vp_ctx, |ui| {
                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    if let Some(ref job) = dialog.active_job {
                        let done = job.bytes_done.load(Ordering::Relaxed);
                        let total = job.bytes_total.load(Ordering::Relaxed);
                        let frac = if total == 0 {
                            0.0
                        } else {
                            (done as f32 / total as f32).clamp(0.0, 1.0)
                        };
                        ui.add(
                            egui::ProgressBar::new(frac)
                                .desired_width((ui.available_width() - 170.0).max(120.0))
                                .text(format!("Hashing... {:.1}%", frac * 100.0)),
                        );
                    } else if let Some(ref err) = dialog.error_message {
                        ui.label(RichText::new(err).color(Color32::from_rgb(200, 35, 35)));
                    }

                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        let can_create = !is_running && !dialog.source_path.trim().is_empty();
                        if ui
                            .add_enabled(
                                can_create,
                                egui::Button::new("Create").min_size(Vec2::new(76.0, 24.0)),
                            )
                            .clicked()
                        {
                            let src = PathBuf::from(dialog.source_path.trim());
                            let default_name = src
                                .file_name()
                                .and_then(|n| n.to_str())
                                .filter(|n| !n.is_empty())
                                .unwrap_or("new");
                            if let Some(output_path) = rfd::FileDialog::new()
                                .set_title("Save .torrent file")
                                .set_file_name(format!("{default_name}.torrent"))
                                .add_filter("BitTorrent files", &["torrent"])
                                .save_file()
                            {
                                let source_parent = src
                                    .parent()
                                    .map(Path::to_path_buf)
                                    .unwrap_or_else(|| PathBuf::from("."));
                                let tracker_tiers =
                                    TorrentProperties::parse_trackers_text(&dialog.trackers_text);
                                let web_seeds: Vec<String> = dialog
                                    .web_seeds_text
                                    .lines()
                                    .map(|l| l.trim().to_owned())
                                    .filter(|l| !l.is_empty())
                                    .collect();
                                let exclude_patterns: Vec<String> = dialog
                                    .ignore_patterns
                                    .split([',', '\n'])
                                    .map(|s| s.trim().to_owned())
                                    .filter(|s| !s.is_empty())
                                    .collect();
                                let comment = {
                                    let c = dialog.comment.trim();
                                    (!c.is_empty()).then(|| c.to_owned())
                                };
                                let source_tag = {
                                    let s = dialog.source_tag.trim();
                                    (!s.is_empty()).then(|| s.to_owned())
                                };
                                dialog.error_message = None;
                                action = Some(CreateTorrentAction::StartCreate {
                                    options: Box::new(CreateTorrentOptions {
                                        source_path: src,
                                        tracker_tiers,
                                        web_seeds,
                                        comment,
                                        piece_length: dialog.piece_length,
                                        is_private: dialog.is_private,
                                        source_tag,
                                        exclude_patterns,
                                    }),
                                    output_path,
                                    source_parent,
                                    start_seeding: dialog.start_seeding,
                                });
                            }
                        }
                        if ui
                            .add(egui::Button::new("Cancel").min_size(Vec2::new(76.0, 24.0)))
                            .clicked()
                        {
                            action = Some(if is_running {
                                CreateTorrentAction::CancelJob
                            } else {
                                CreateTorrentAction::Close
                            });
                        }
                    });
                });
            });

        egui::CentralPanel::default().show(vp_ctx, |ui| {
            ui.add_enabled_ui(!is_running, |ui| {
                egui::ScrollArea::vertical()
                    .id_salt("create_torrent_body_scroll")
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        // Select Source
                        Frame::group(ui.style()).show(ui, |ui| {
                            ui.set_width(ui.available_width());
                            ui.label(RichText::new("Select Source").strong());
                            ui.add_space(4.0);
                            ui.horizontal(|ui| {
                                ui.add(
                                    egui::TextEdit::singleline(&mut dialog.source_path)
                                        .hint_text("Choose a file or directory...")
                                        .desired_width((ui.available_width() - 180.0).max(160.0)),
                                );
                                if ui.button("Add File").clicked() {
                                    if let Some(file) = rfd::FileDialog::new()
                                        .set_title("Select File to Share")
                                        .pick_file()
                                    {
                                        dialog.source_path = file.to_string_lossy().into_owned();
                                        dialog.error_message = None;
                                    }
                                }
                                if ui.button("Add Directory").clicked() {
                                    if let Some(dir) = rfd::FileDialog::new()
                                        .set_title("Select Directory to Share")
                                        .pick_folder()
                                    {
                                        dialog.source_path = dir.to_string_lossy().into_owned();
                                        dialog.error_message = None;
                                    }
                                }
                            });
                            ui.add_space(4.0);
                            ui.horizontal(|ui| {
                                ui.label("Ignore files:");
                                ui.add(
                                    egui::TextEdit::singleline(&mut dialog.ignore_patterns)
                                        .hint_text(".DS_Store, Thumbs.db")
                                        .desired_width(ui.available_width()),
                                );
                            });
                        });

                        ui.add_space(6.0);

                        // Torrent Properties
                        Frame::group(ui.style()).show(ui, |ui| {
                            ui.set_width(ui.available_width());
                            ui.label(RichText::new("Torrent Properties").strong());
                            ui.add_space(4.0);

                            ui.label("Trackers (one per line; blank line separates tiers):");
                            ui.add(
                                egui::TextEdit::multiline(&mut dialog.trackers_text)
                                    .desired_rows(4)
                                    .desired_width(f32::INFINITY),
                            );
                            ui.add_space(4.0);

                            ui.label("Web Seeds (optional, one URL per line):");
                            ui.add(
                                egui::TextEdit::multiline(&mut dialog.web_seeds_text)
                                    .desired_rows(2)
                                    .desired_width(f32::INFINITY),
                            );
                            ui.add_space(4.0);

                            egui::Grid::new("create_torrent_props_grid")
                                .num_columns(2)
                                .spacing([8.0, 6.0])
                                .show(ui, |ui| {
                                    ui.label("Comment:");
                                    ui.add(
                                        egui::TextEdit::singleline(&mut dialog.comment)
                                            .desired_width(f32::INFINITY),
                                    );
                                    ui.end_row();

                                    ui.label("Piece size:");
                                    egui::ComboBox::from_id_salt("create_torrent_piece_size")
                                        .selected_text(format_piece_size_label(dialog.piece_length))
                                        .show_ui(ui, |ui| {
                                            ui.selectable_value(
                                                &mut dialog.piece_length,
                                                None,
                                                "Auto detect",
                                            );
                                            for &sz in PIECE_SIZE_CHOICES {
                                                ui.selectable_value(
                                                    &mut dialog.piece_length,
                                                    Some(sz),
                                                    format_piece_size_label(Some(sz)),
                                                );
                                            }
                                        });
                                    ui.end_row();
                                });
                        });

                        ui.add_space(6.0);

                        // Options
                        Frame::group(ui.style()).show(ui, |ui| {
                            ui.set_width(ui.available_width());
                            ui.label(RichText::new("Options").strong());
                            ui.add_space(4.0);
                            ui.checkbox(
                                &mut dialog.is_private,
                                "Private torrent (disable DHT & PEX)",
                            );
                            ui.horizontal(|ui| {
                                ui.label("Source:");
                                ui.add(
                                    egui::TextEdit::singleline(&mut dialog.source_tag)
                                        .hint_text("Optional private tracker source tag")
                                        .desired_width(ui.available_width()),
                                );
                            });
                            ui.checkbox(&mut dialog.start_seeding, "Start seeding");
                        });
                    });
            });
        });
    });

    action
}

/// Renders the "Existing Files" confirmation modal inside the Add New Torrent viewport,
/// with a semi-transparent backdrop at `Order::Middle` and the dialog at `Order::Foreground`.
pub fn render_existing_files_modal(
    ctx: &egui::Context,
    existing_paths: &[PathBuf],
) -> Option<ExistingFilesAction> {
    let mut action = None;

    let screen_rect = ctx.screen_rect();
    egui::Area::new(Id::new("existing_files_backdrop"))
        .order(egui::Order::Middle)
        .fixed_pos(screen_rect.min)
        .show(ctx, |ui| {
            let (_id, rect) = ui.allocate_space(screen_rect.size());
            ui.interact(
                rect,
                Id::new("existing_files_backdrop_sense"),
                Sense::click(),
            );
            ui.painter()
                .rect_filled(rect, 0.0, Color32::from_black_alpha(120));
        });

    let screen_rect = ctx.screen_rect();
    egui::Area::new(Id::new("existing_files_backdrop"))
        .order(egui::Order::Middle)
        .fixed_pos(screen_rect.min)
        .show(ctx, |ui| {
            let (_id, rect) = ui.allocate_space(screen_rect.size());
            ui.interact(
                rect,
                Id::new("existing_files_backdrop_sense"),
                Sense::click(),
            );
            ui.painter()
                .rect_filled(rect, 0.0, Color32::from_black_alpha(120));
        });

    egui::Window::new("Existing Files")
        .collapsible(false)
        .resizable(false)
        .fixed_size([460.0, 260.0])
        .anchor(egui::Align2::CENTER_CENTER, Vec2::ZERO)
        .order(egui::Order::Foreground)
        .show(ctx, |ui| {
            ui.horizontal(|ui| {
                ui.label(
                    RichText::new("⚠")
                        .size(22.0)
                        .color(Color32::from_rgb(217, 145, 0)),
                );
                ui.add_space(4.0);
                ui.label(
                    RichText::new("Local Files Already Exist")
                        .strong()
                        .size(15.0),
                );
            });
            ui.add_space(6.0);
            ui.label(
                "The following destination path(s) already exist on disk. \
                 Continuing will hash-check existing pieces to resume or seed.",
            );
            ui.add_space(8.0);

            Frame::group(ui.style()).show(ui, |ui| {
                egui::ScrollArea::vertical()
                    .id_salt("existing_files_scroll")
                    .max_height(150.0)
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        for path in existing_paths {
                            ui.add(
                                egui::Label::new(
                                    RichText::new(path.display().to_string()).monospace(),
                                )
                                .wrap(),
                            );
                        }
                    });
            });

            ui.add_space(10.0);
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                if ui.button("Continue").clicked() {
                    action = Some(ExistingFilesAction::Continue);
                }
                if ui.button("Go Back").clicked() {
                    action = Some(ExistingFilesAction::GoBack);
                }
            });
        });

    action
}

/// State for the Safe Remove Confirmation modal dialog.
pub struct RemoveConfirmDialog {
    pub items: Vec<(InfoHash, String)>,
    pub delete_files: bool,
}

impl RemoveConfirmDialog {
    /// Creates a new confirmation dialog with `delete_files` always defaulting to `false`.
    pub const fn new(items: Vec<(InfoHash, String)>) -> Self {
        Self {
            items,
            delete_files: false,
        }
    }
}

/// Action returned by [`render_remove_confirm_modal`].
pub enum RemoveConfirmAction {
    Cancel,
    Confirm {
        items: Vec<InfoHash>,
        delete_files: bool,
    },
}

/// Renders the modal "Remove Torrent" / "Remove N Torrents" confirmation dialog with a
/// semi-transparent backdrop and a checkbox to optionally delete downloaded files on disk.
pub fn render_remove_confirm_modal(
    ctx: &egui::Context,
    dialog: &mut RemoveConfirmDialog,
) -> Option<RemoveConfirmAction> {
    if dialog.items.is_empty() {
        return Some(RemoveConfirmAction::Cancel);
    }

    let mut action = None;
    if ctx.input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Escape)) {
        return Some(RemoveConfirmAction::Cancel);
    }

    let screen = ctx.screen_rect();
    egui::Area::new(Id::new("remove_confirm_backdrop"))
        .order(egui::Order::Middle)
        .fixed_pos(screen.min)
        .interactable(true)
        .show(ctx, |ui| {
            let (rect, _) = ui.allocate_exact_size(screen.size(), egui::Sense::click());
            ui.painter()
                .rect_filled(rect, 0.0, Color32::from_black_alpha(120));
        });

    let count = dialog.items.len();
    let title = if count == 1 {
        "Remove Torrent".to_owned()
    } else {
        format!("Remove {count} Torrents")
    };

    egui::Window::new(title)
        .id(Id::new("remove_confirm_window"))
        .order(egui::Order::Foreground)
        .anchor(egui::Align2::CENTER_CENTER, Vec2::ZERO)
        .collapsible(false)
        .resizable(false)
        .fixed_size(Vec2::new(400.0, 0.0))
        .show(ctx, |ui| {
            if count == 1 {
                let name = &dialog.items[0].1;
                ui.label("Are you sure you want to remove this torrent?");
                ui.add_space(4.0);
                ui.add(egui::Label::new(RichText::new(name).strong()).wrap());
            } else {
                ui.label(format!(
                    "Are you sure you want to remove {count} selected torrents?"
                ));
                ui.add_space(6.0);
                Frame::group(ui.style()).show(ui, |ui| {
                    egui::ScrollArea::vertical()
                        .id_salt("remove_confirm_list")
                        .max_height(120.0)
                        .auto_shrink([false, false])
                        .show(ui, |ui| {
                            for (_, name) in &dialog.items {
                                ui.add(egui::Label::new(name).wrap());
                            }
                        });
                });
            }

            ui.add_space(10.0);
            ui.checkbox(
                &mut dialog.delete_files,
                "Also delete downloaded files on disk",
            );
            if dialog.delete_files {
                ui.add_space(2.0);
                ui.label(
                    RichText::new(
                        "Downloaded files for the selected torrent(s) will be permanently deleted.",
                    )
                    .small()
                    .color(Color32::from_rgb(200, 70, 70)),
                );
            }

            ui.add_space(12.0);
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                let remove_btn = if dialog.delete_files {
                    egui::Button::new(RichText::new("Remove").color(Color32::WHITE))
                        .fill(Color32::from_rgb(195, 55, 55))
                } else {
                    egui::Button::new("Remove")
                };
                if ui.add(remove_btn.min_size(Vec2::new(76.0, 24.0))).clicked() {
                    action = Some(RemoveConfirmAction::Confirm {
                        items: dialog.items.iter().map(|(h, _)| *h).collect(),
                        delete_files: dialog.delete_files,
                    });
                }
                if ui
                    .add(egui::Button::new("Cancel").min_size(Vec2::new(76.0, 24.0)))
                    .clicked()
                {
                    action = Some(RemoveConfirmAction::Cancel);
                }
            });
        });

    action
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn make_temp_dir(tag: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "peercraft-modals-{tag}-{}-{nanos}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn find_existing_target_paths_handles_single_multi_unchecked_and_clean() {
        let tmp = make_temp_dir("existing");

        // 1. Clean destination returns empty.
        assert!(
            find_existing_target_paths(&tmp, "missing.iso", false, &[("missing.iso", true)],)
                .is_empty()
        );

        // 2. Single-file collision is detected when selected, ignored when unchecked.
        let single_file = tmp.join("distro.iso");
        fs::write(&single_file, b"abc").unwrap();
        assert_eq!(
            find_existing_target_paths(&tmp, "distro.iso", false, &[("distro.iso", true)]),
            vec![single_file.clone()]
        );
        assert!(
            find_existing_target_paths(&tmp, "distro.iso", false, &[("distro.iso", false)],)
                .is_empty()
        );

        // 3. Multi-file torrent detects existing root folder and selected files, ignores unchecked files.
        let album_dir = tmp.join("MyAlbum");
        let sub_dir = album_dir.join("cd1");
        fs::create_dir_all(&sub_dir).unwrap();
        let track1 = sub_dir.join("01.flac");
        let track2 = sub_dir.join("02.flac");
        fs::write(&track1, b"111").unwrap();
        fs::write(&track2, b"222").unwrap();

        let hits = find_existing_target_paths(
            &tmp,
            "MyAlbum",
            true,
            &[
                ("cd1/01.flac", true),
                ("cd1/02.flac", false),
                ("cd1/03.flac", true),
            ],
        );
        assert_eq!(hits, vec![album_dir.clone(), track1]);

        // Unchecking all files in a multi-file torrent ignores the folder and files.
        assert!(find_existing_target_paths(
            &tmp,
            "MyAlbum",
            true,
            &[("cd1/01.flac", false), ("cd1/02.flac", false)],
        )
        .is_empty());

        let _ = fs::remove_dir_all(&tmp);
    }
}
