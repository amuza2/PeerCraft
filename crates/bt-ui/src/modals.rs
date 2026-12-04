//! Native OS popup viewports for BitTorrent Classic Preferences and Torrent Properties,
//! plus the hierarchical collapsible Files tab with per-file and per-folder checkboxes.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{SystemTime, UNIX_EPOCH};

use bt_core::{
    clamp_transfer_history_days, clamp_ui_font_size, CreateTorrentOptions, EncryptionMode,
    EngineCommand, EngineSettings, EngineSnapshot, FilePriority, InfoHash, ProxyType,
    StreamPlayerPreference, TorrentProperties, TorrentSnapshot, TransportMode,
    DEFAULT_UI_FONT_SIZE, PIECE_SIZE_CHOICES, TRANSFER_HISTORY_ALL_TIME,
    TRANSFER_HISTORY_PERIOD_CHOICES,
};
use egui::{
    Align, Color32, CornerRadius, CursorIcon, Frame, Id, Layout, Margin, RichText, Sense, Vec2,
    ViewportBuilder, ViewportId,
};
use egui_extras::{Column, TableBuilder};

use crate::format::format_bytes;
use crate::icons::{self, Icon};
use crate::theme;

const ACCENT_BLUE: Color32 = theme::SELECTION_BG;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrefsTab {
    General,
    Connection,
    Bandwidth,
    TransferHistory,
    BitTorrent,
    Queueing,
    Shortcuts,
}

impl PrefsTab {
    const fn title(self) -> &'static str {
        match self {
            Self::General => "General",
            Self::Connection => "Connection",
            Self::Bandwidth => "Bandwidth",
            Self::TransferHistory => "Transfer History",
            Self::BitTorrent => "BitTorrent",
            Self::Queueing => "Queueing",
            Self::Shortcuts => "Shortcuts",
        }
    }
}

/// Outcome returned from [`render_preferences_modal`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PrefsModalOutcome {
    pub saved: bool,
    pub theme_changed: bool,
    pub reset_transfer_history: bool,
}

/// Renders the BitTorrent Classic Preferences window as a separate native OS viewport
/// (draggable outside the main window).
pub fn render_preferences_modal(
    ctx: &egui::Context,
    open: &mut bool,
    active_tab: &mut PrefsTab,
    settings: &mut EngineSettings,
    snapshot: &EngineSnapshot,
    dark_mode: &mut bool,
    download_dir: &mut String,
) -> PrefsModalOutcome {
    if !*open {
        return PrefsModalOutcome::default();
    }

    let mut saved = false;
    let mut theme_changed = false;
    let mut reset_transfer_history = false;
    let mut close_now = false;
    let dark = *dark_mode;

    let font_size = clamp_ui_font_size(settings.ui_font_size);
    let scale = theme::font_scale(font_size);
    let vp_id = ViewportId::from_hash_of("peercraft_preferences_viewport");
    let mut builder = ViewportBuilder::default()
        .with_app_id(crate::APP_ID)
        .with_title("Preferences")
        .with_inner_size(theme::scaled_modal_size(
            [680.0, 500.0],
            font_size,
            [980.0, 720.0],
        ))
        .with_min_inner_size(theme::scaled_modal_size(
            [560.0, 400.0],
            font_size,
            [760.0, 560.0],
        ));
    if let Some(icon) = crate::shared_window_icon() {
        builder = builder.with_icon(icon);
    }

    ctx.show_viewport_immediate(vp_id, builder, |vp_ctx, _class| {
        // Trigger non-blocking background font scan if not already cached, waking this viewport on completion.
        theme::prefetch_system_fonts(Some(vp_ctx.clone()));

        if vp_ctx.input(|i| i.viewport().close_requested())
            || vp_ctx.input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Escape))
        {
            close_now = true;
        }

        // Pinned 1px-bordered footer bar with OK / Cancel / Apply
        egui::TopBottomPanel::bottom("prefs_footer")
            .exact_height((theme::table_row_height(font_size) + 16.0).max(40.0))
            .frame(theme::modal_footer_frame(dark))
            .show(vp_ctx, |ui| {
                theme::paint_top_hairline(ui, dark);
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    ui.spacing_mut().item_spacing.x = 6.0;
                    if ui.add(theme::secondary_button("Apply")).clicked() {
                        if let Some(focused) = vp_ctx.memory(|m| m.focused()) {
                            vp_ctx.memory_mut(|m| m.surrender_focus(focused));
                        }
                        saved = true;
                    }
                    if ui.add(theme::secondary_button("Cancel")).clicked() {
                        close_now = true;
                    }
                    if ui.add(theme::primary_button("OK")).clicked() {
                        if let Some(focused) = vp_ctx.memory(|m| m.focused()) {
                            vp_ctx.memory_mut(|m| m.surrender_focus(focused));
                        }
                        saved = true;
                        close_now = true;
                    }
                });
            });

        // Left scaled 1px-bordered white/dark category list with solid blue active highlight
        let sidebar_w = (164.0 * scale).round().clamp(164.0, 224.0);
        egui::SidePanel::left("prefs_categories")
            .exact_width(sidebar_w)
            .resizable(false)
            .frame(
                Frame::NONE
                    .fill(theme::panel_bg(dark))
                    .inner_margin(Margin {
                        left: 10,
                        right: 4,
                        top: 10,
                        bottom: 10,
                    }),
            )
            .show(vp_ctx, |ui| {
                let dark_row_h = theme::table_row_height(font_size) + 10.0;
                let list_h = (ui.available_height() - dark_row_h).max(120.0);
                Frame::NONE
                    .fill(theme::surface_bg(dark))
                    .stroke(theme::hairline_stroke(dark))
                    .corner_radius(CornerRadius::same(2))
                    .inner_margin(Margin::same(3))
                    .show(ui, |ui| {
                        ui.set_min_size(Vec2::new(ui.available_width(), list_h));
                        egui::ScrollArea::vertical()
                            .id_salt("prefs_categories_scroll")
                            .max_height(list_h)
                            .auto_shrink([false, true])
                            .show(ui, |ui| {
                                ui.spacing_mut().item_spacing.y = 2.0;
                                for tab in [
                                    PrefsTab::General,
                                    PrefsTab::Connection,
                                    PrefsTab::Bandwidth,
                                    PrefsTab::TransferHistory,
                                    PrefsTab::BitTorrent,
                                    PrefsTab::Queueing,
                                    PrefsTab::Shortcuts,
                                ] {
                                    let selected = *active_tab == tab;
                                    let width = ui.available_width().max(100.0);
                                    let cat_row_h = theme::table_header_height_for_ui(ui);
                                    let (rect, resp) = ui.allocate_exact_size(
                                        Vec2::new(width, cat_row_h),
                                        Sense::click(),
                                    );
                                    if selected {
                                        ui.painter().rect_filled(
                                            rect,
                                            CornerRadius::same(2),
                                            ACCENT_BLUE,
                                        );
                                    } else if resp.hovered() {
                                        let hover = if dark {
                                            theme::SIDEBAR_HOVER_DARK
                                        } else {
                                            theme::SIDEBAR_HOVER_LIGHT
                                        };
                                        ui.painter().rect_filled(
                                            rect,
                                            CornerRadius::same(2),
                                            hover,
                                        );
                                    }
                                    let text_color = if selected {
                                        Color32::WHITE
                                    } else {
                                        ui.visuals().text_color()
                                    };
                                    let text = if selected {
                                        RichText::new(tab.title()).color(text_color).strong()
                                    } else {
                                        RichText::new(tab.title()).color(text_color)
                                    };
                                    let text_rect = rect.shrink2(Vec2::new(8.0, 0.0));
                                    ui.put(
                                        text_rect,
                                        egui::Label::new(text)
                                            .selectable(false)
                                            .halign(Align::LEFT),
                                    );
                                    if resp.clicked() {
                                        *active_tab = tab;
                                    }
                                }
                            });
                    });
                ui.add_space(6.0);
                if ui.checkbox(dark_mode, "Dark Theme").changed() {
                    theme_changed = true;
                }
            });

        // Right panel with colored section header banner + grid-aligned framed settings cards
        egui::CentralPanel::default()
            .frame(
                Frame::NONE
                    .fill(theme::panel_bg(dark))
                    .inner_margin(Margin {
                        left: 6,
                        right: 10,
                        top: 10,
                        bottom: 10,
                    }),
            )
            .show(vp_ctx, |ui| {
                theme::modal_header_banner(ui, active_tab.title(), None);
                ui.add_space(8.0);

                egui::ScrollArea::vertical()
                    .id_salt(("prefs_page_scroll", *active_tab as u8))
                    .auto_shrink([false, false])
                    .show(ui, |ui| match *active_tab {
                        PrefsTab::General => render_general_page(
                            ui,
                            settings,
                            theme::try_discovered_system_fonts(),
                            dark,
                        ),
                        PrefsTab::Connection => {
                            render_connection_page(ui, settings, download_dir, dark)
                        }
                        PrefsTab::Bandwidth => render_bandwidth_page(ui, settings, dark),
                        PrefsTab::TransferHistory => render_transfer_history_page(
                            ui,
                            settings,
                            snapshot,
                            dark,
                            &mut reset_transfer_history,
                        ),
                        PrefsTab::BitTorrent => render_bittorrent_page(ui, settings, dark),
                        PrefsTab::Queueing => render_queueing_page(ui, settings, dark),
                        PrefsTab::Shortcuts => render_shortcuts_page(ui, dark),
                    });
            });
    });

    if saved || reset_transfer_history {
        ctx.request_repaint();
    }
    if close_now {
        *open = false;
    }
    PrefsModalOutcome {
        saved,
        theme_changed,
        reset_transfer_history,
    }
}

fn ui_font_scale(ui: &egui::Ui) -> f32 {
    (theme::body_font_size(ui) / 12.0).max(1.0)
}

fn responsive_input_width(ui: &egui::Ui) -> f32 {
    (84.0 * ui_font_scale(ui)).round().clamp(84.0, 112.0)
}

fn responsive_input_height(ui: &egui::Ui) -> f32 {
    (theme::body_font_size(ui) + 8.0).round().max(22.0)
}

fn responsive_label_width(avail_width: f32, right_col_width: f32, col_spacing: f32) -> f32 {
    (avail_width - right_col_width - col_spacing).max(120.0)
}

fn wrapped_label_cell(ui: &mut egui::Ui, max_width: f32, enabled: bool, text: &str) {
    ui.scope(|ui| {
        ui.set_max_width(max_width);
        ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Wrap);
        ui.add_enabled(enabled, egui::Label::new(text).wrap());
    });
}

fn wrapped_checkbox_cell(
    ui: &mut egui::Ui,
    max_width: f32,
    checked: &mut bool,
    text: &str,
) -> egui::Response {
    ui.scope(|ui| {
        ui.set_max_width(max_width);
        ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Wrap);
        ui.checkbox(checked, text)
    })
    .inner
}

fn fixed_label_cell(ui: &mut egui::Ui, width: f32, enabled: bool, text: &str) {
    ui.scope(|ui| {
        ui.set_min_width(width);
        ui.set_max_width(width);
        ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Wrap);
        ui.add_enabled(enabled, egui::Label::new(text).wrap());
    });
}

fn fixed_checkbox_cell(
    ui: &mut egui::Ui,
    width: f32,
    checked: &mut bool,
    text: &str,
) -> egui::Response {
    ui.scope(|ui| {
        ui.set_min_width(width);
        ui.set_max_width(width);
        ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Wrap);
        ui.checkbox(checked, text)
    })
    .inner
}

fn render_general_page(
    ui: &mut egui::Ui,
    settings: &mut EngineSettings,
    discovered_fonts: Option<&[(String, PathBuf)]>,
    dark: bool,
) {
    let scale = ui_font_scale(ui);

    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Wrap);
        theme::modal_section_title(ui, "Behavior", dark);
        ui.spacing_mut().item_spacing.y = 6.0;
        ui.checkbox(
            &mut settings.close_to_tray,
            "Minimize to system tray when closing window",
        );
        ui.checkbox(
            &mut settings.desktop_notifications,
            "Show desktop notification when a torrent finishes",
        );
    });

    ui.add_space(8.0);

    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        theme::modal_section_title(ui, "Appearance", dark);
        let avail = ui.available_width();
        let label_w = (128.0 * scale).round().min((avail * 0.34).max(96.0));
        let control_w = (avail - label_w - 16.0).max(140.0);
        let selected_font_label = settings
            .ui_font_family
            .clone()
            .unwrap_or_else(|| theme::SYSTEM_DEFAULT_FONT_LABEL.to_owned());

        egui::Grid::new("prefs_appearance_grid")
            .num_columns(2)
            .min_col_width(0.0)
            .spacing([12.0, 6.0])
            .show(ui, |ui| {
                wrapped_label_cell(ui, label_w, true, "UI Font:");
                egui::ComboBox::from_id_salt("prefs_ui_font_combo")
                    .width((240.0 * scale).min(control_w))
                    .height(260.0)
                    .selected_text(&selected_font_label)
                    .show_ui(ui, |ui| {
                        if ui
                            .selectable_label(
                                settings.ui_font_family.is_none(),
                                theme::SYSTEM_DEFAULT_FONT_LABEL,
                            )
                            .clicked()
                        {
                            settings.ui_font_family = None;
                        }
                        match discovered_fonts {
                            Some(discovered) => {
                                for (family, _) in discovered {
                                    let is_selected =
                                        settings.ui_font_family.as_deref() == Some(family.as_str());
                                    if ui.selectable_label(is_selected, family).clicked() {
                                        settings.ui_font_family = Some(family.clone());
                                    }
                                }
                            }
                            None => {
                                ui.add_enabled(
                                    false,
                                    egui::Label::new(
                                        RichText::new("Scanning system fonts...").weak(),
                                    ),
                                );
                            }
                        }
                    });
                ui.end_row();

                wrapped_label_cell(ui, label_w, true, "Font Size:");
                let current_size = clamp_ui_font_size(settings.ui_font_size);
                settings.ui_font_size = current_size;
                ui.horizontal_wrapped(|ui| {
                    egui::ComboBox::from_id_salt("prefs_ui_font_size_combo")
                        .width((96.0 * scale).min(control_w))
                        .selected_text(format!("{current_size} px"))
                        .show_ui(ui, |ui| {
                            for &sz in theme::UI_FONT_SIZE_CHOICES {
                                ui.selectable_value(
                                    &mut settings.ui_font_size,
                                    sz,
                                    format!("{sz} px"),
                                );
                            }
                        });
                    ui.add_space(6.0);
                    let is_default = settings.ui_font_family.is_none()
                        && settings.ui_font_size == DEFAULT_UI_FONT_SIZE;
                    if ui
                        .add_enabled(!is_default, theme::secondary_button("Reset Font"))
                        .clicked()
                    {
                        settings.ui_font_family = None;
                        settings.ui_font_size = DEFAULT_UI_FONT_SIZE;
                    }
                });
                ui.end_row();
            });
    });

    ui.add_space(8.0);

    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Wrap);
        theme::modal_section_title(ui, "Media Player (Streaming)", dark);
        let avail = ui.available_width();
        let label_w = (140.0 * scale).round().min((avail * 0.36).max(100.0));
        let control_w = (avail - label_w - 16.0).max(140.0);
        egui::Grid::new("prefs_stream_player_grid")
            .num_columns(2)
            .min_col_width(0.0)
            .spacing([12.0, 6.0])
            .show(ui, |ui| {
                wrapped_label_cell(ui, label_w, true, "Player:");
                egui::ComboBox::from_id_salt("prefs_stream_player_combo")
                    .width((200.0 * scale).min(control_w))
                    .selected_text(settings.stream_player.display_name())
                    .show_ui(ui, |ui| {
                        for &opt in StreamPlayerPreference::ALL {
                            ui.selectable_value(
                                &mut settings.stream_player,
                                opt,
                                opt.display_name(),
                            );
                        }
                    });
                ui.end_row();

                if settings.stream_player == StreamPlayerPreference::Custom {
                    wrapped_label_cell(ui, label_w, true, "Custom command:");
                    ui.add(
                        egui::TextEdit::singleline(&mut settings.stream_player_custom_cmd)
                            .desired_width((260.0 * scale).min(control_w))
                            .hint_text("mpv --fs {url}"),
                    );
                    ui.end_row();
                }
            });
        ui.add_space(4.0);
        let hint = if settings.stream_player == StreamPlayerPreference::Custom {
            "Use {url} and {title} placeholders (or leave omitted to append the stream URL automatically)."
        } else {
            "Probes native media players directly (never opens stream URLs in a web browser). Using mpv enables live playback controls in the Player tab."
        };
        ui.add(egui::Label::new(RichText::new(hint).small().weak()).wrap());
    });
}

fn render_connection_page(
    ui: &mut egui::Ui,
    settings: &mut EngineSettings,
    download_dir: &mut String,
    dark: bool,
) {
    let scale = ui_font_scale(ui);
    let input_w = responsive_input_width(ui);
    let input_h = responsive_input_height(ui);

    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Wrap);
        theme::modal_section_title(ui, "Listening Port", dark);
        let avail = ui.available_width();
        let right_reserve = (input_w + 116.0 * scale).min(avail * 0.56);
        let label_w = responsive_label_width(avail, right_reserve, 12.0);
        egui::Grid::new("prefs_listen_port_grid")
            .num_columns(2)
            .min_col_width(0.0)
            .spacing([12.0, 6.0])
            .show(ui, |ui| {
                wrapped_label_cell(ui, label_w, true, "Port used for incoming connections:");
                ui.horizontal_wrapped(|ui| {
                    ui.add_sized(
                        [input_w, input_h],
                        egui::DragValue::new(&mut settings.listen_port).range(1024..=65535),
                    );
                    if ui.button("Random port").clicked() {
                        let nanos = SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .map(|d| d.subsec_nanos())
                            .unwrap_or(12345);
                        settings.listen_port = 10_000 + (nanos % 50_000) as u16;
                    }
                });
                ui.end_row();
            });
        ui.add_space(4.0);
        ui.spacing_mut().item_spacing.y = 5.0;
        ui.checkbox(&mut settings.enable_upnp, "Enable UPnP port mapping");
        ui.checkbox(&mut settings.enable_nat_pmp, "Enable NAT-PMP port mapping");
        ui.checkbox(&mut settings.randomize_port, "Randomize port each start");
    });

    ui.add_space(8.0);
    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        theme::modal_section_title(ui, "Default Download Folder", dark);
        let avail = ui.available_width();
        let label_w = (110.0 * scale).round().min((avail * 0.30).max(84.0));
        let browse_reserve = (90.0 * scale).round();
        egui::Grid::new("prefs_download_dir_grid")
            .num_columns(2)
            .min_col_width(0.0)
            .spacing([12.0, 6.0])
            .show(ui, |ui| {
                wrapped_label_cell(ui, label_w, true, "Save location:");
                ui.horizontal_wrapped(|ui| {
                    let edit_w = (avail - label_w - browse_reserve - 24.0).max(120.0);
                    ui.add(egui::TextEdit::singleline(download_dir).desired_width(edit_w));
                    if ui.button("Browse...").clicked() {
                        if let Some(folder) = rfd::FileDialog::new()
                            .set_title("Choose Default Download Folder")
                            .pick_folder()
                        {
                            *download_dir = folder.to_string_lossy().into_owned();
                        }
                    }
                });
                ui.end_row();
            });
    });

    ui.add_space(8.0);
    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Wrap);
        theme::modal_section_title(ui, "Proxy Server", dark);
        let avail = ui.available_width();
        let label_w = (96.0 * scale).round().min((avail * 0.32).max(80.0));
        let control_w = (avail - label_w - 16.0).max(140.0);
        egui::Grid::new("proxy_grid")
            .num_columns(2)
            .min_col_width(0.0)
            .spacing([12.0, 6.0])
            .show(ui, |ui| {
                wrapped_label_cell(ui, label_w, true, "Type:");
                egui::ComboBox::from_id_salt("proxy_type_combo")
                    .width((140.0 * scale).min(control_w))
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
                wrapped_label_cell(ui, label_w, enabled, "Proxy:");
                ui.add_enabled(
                    enabled,
                    egui::TextEdit::singleline(&mut settings.proxy_host)
                        .desired_width((220.0 * scale).min(control_w)),
                );
                ui.end_row();

                wrapped_label_cell(ui, label_w, enabled, "Port:");
                ui.add_enabled_ui(enabled, |ui| {
                    ui.add_sized(
                        [input_w, input_h],
                        egui::DragValue::new(&mut settings.proxy_port).range(1..=65535),
                    );
                });
                ui.end_row();

                ui.label("");
                ui.add_enabled(
                    enabled,
                    egui::Checkbox::new(&mut settings.proxy_auth, "Authentication"),
                );
                ui.end_row();

                let auth_on = enabled && settings.proxy_auth;
                wrapped_label_cell(ui, label_w, auth_on, "Username:");
                ui.add_enabled(
                    auth_on,
                    egui::TextEdit::singleline(&mut settings.proxy_username)
                        .desired_width((220.0 * scale).min(control_w)),
                );
                ui.end_row();

                wrapped_label_cell(ui, label_w, auth_on, "Password:");
                ui.add_enabled(
                    auth_on,
                    egui::TextEdit::singleline(&mut settings.proxy_password)
                        .password(true)
                        .desired_width((220.0 * scale).min(control_w)),
                );
                ui.end_row();
            });
    });
}

fn grid_u64_row(
    ui: &mut egui::Ui,
    label_width: f32,
    input_width: f32,
    label: &str,
    value: &mut u64,
    enabled: bool,
) {
    let input_h = responsive_input_height(ui);
    wrapped_label_cell(ui, label_width, enabled, label);
    ui.add_enabled_ui(enabled, |ui| {
        ui.add_sized(
            [input_width, input_h],
            egui::DragValue::new(value).range(0..=1_000_000),
        );
    });
    ui.end_row();
}

#[allow(clippy::too_many_arguments)]
fn grid_usize_row(
    ui: &mut egui::Ui,
    label_width: f32,
    input_width: f32,
    label: &str,
    value: &mut usize,
    min: usize,
    max: usize,
) {
    let input_h = responsive_input_height(ui);
    wrapped_label_cell(ui, label_width, true, label);
    ui.add_sized(
        [input_width, input_h],
        egui::DragValue::new(value).range(min..=max),
    );
    ui.end_row();
}

fn render_queueing_page(ui: &mut egui::Ui, settings: &mut EngineSettings, dark: bool) {
    let input_w = responsive_input_width(ui);
    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        theme::modal_section_title(ui, "Queue Settings", dark);
        let label_w = responsive_label_width(ui.available_width(), input_w, 12.0);
        egui::Grid::new("prefs_queueing_grid")
            .num_columns(2)
            .min_col_width(0.0)
            .spacing([12.0, 6.0])
            .show(ui, |ui| {
                grid_usize_row(
                    ui,
                    label_w,
                    input_w,
                    "Maximum number of active torrents (upload or download): [0: unlimited]",
                    &mut settings.max_active_torrents,
                    0,
                    1000,
                );
                grid_usize_row(
                    ui,
                    label_w,
                    input_w,
                    "Maximum number of active downloads: [0: unlimited]",
                    &mut settings.max_active_downloads,
                    0,
                    1000,
                );
                grid_usize_row(
                    ui,
                    label_w,
                    input_w,
                    "Maximum number of active seeds: [0: unlimited]",
                    &mut settings.max_active_seeds,
                    0,
                    1000,
                );
            });
    });
}

const BANDWIDTH_GRID_SPACING_X: f32 = 12.0;

fn bandwidth_label_column_width(
    ui: &egui::Ui,
    card_inner_width: f32,
    input_width: f32,
    col_spacing: f32,
) -> f32 {
    let max_label = responsive_label_width(card_inner_width, input_width, col_spacing);
    let font = egui::FontId::proportional(theme::body_font_size(ui));
    let text_color = ui.visuals().text_color();
    let alt_text_w = ui
        .painter()
        .layout_no_wrap(
            "Alternate upload rate when not downloading (kB/s):".to_owned(),
            font.clone(),
            text_color,
        )
        .size()
        .x;
    let checkbox_total_w = ui.spacing().icon_width + ui.spacing().icon_spacing + alt_text_w + 8.0;
    let longest_plain_w = [
        "Maximum upload rate (kB/s): [0: unlimited]",
        "Maximum download rate (kB/s): [0: unlimited]",
        "Maximum number of connected peers per torrent:",
    ]
    .iter()
    .map(|lbl| {
        ui.painter()
            .layout_no_wrap((*lbl).to_owned(), font.clone(), text_color)
            .size()
            .x
            + 8.0
    })
    .fold(0.0_f32, f32::max);
    checkbox_total_w
        .max(longest_plain_w)
        .ceil()
        .min(max_label)
        .max(120.0)
}

fn fixed_grid_u64_row(
    ui: &mut egui::Ui,
    label_width: f32,
    input_width: f32,
    label: &str,
    value: &mut u64,
    enabled: bool,
) -> egui::Response {
    let input_h = responsive_input_height(ui);
    fixed_label_cell(ui, label_width, enabled, label);
    let resp = ui
        .add_enabled_ui(enabled, |ui| {
            ui.add_sized(
                [input_width, input_h],
                egui::DragValue::new(value).range(0..=1_000_000),
            )
        })
        .inner;
    ui.end_row();
    resp
}

#[allow(clippy::too_many_arguments)]
fn fixed_grid_usize_row(
    ui: &mut egui::Ui,
    label_width: f32,
    input_width: f32,
    label: &str,
    value: &mut usize,
    min: usize,
    max: usize,
) -> egui::Response {
    let input_h = responsive_input_height(ui);
    fixed_label_cell(ui, label_width, true, label);
    let resp = ui.add_sized(
        [input_width, input_h],
        egui::DragValue::new(value).range(min..=max),
    );
    ui.end_row();
    resp
}

fn render_bandwidth_page(ui: &mut egui::Ui, settings: &mut EngineSettings, dark: bool) {
    let input_w = responsive_input_width(ui);
    let input_h = responsive_input_height(ui);
    // Compute a single shared label column width across all three cards so every numeric
    // input lines up on the exact same vertical axis.
    let card_inner_w = (ui.available_width() - 20.0).max(200.0);
    let label_w = bandwidth_label_column_width(ui, card_inner_w, input_w, BANDWIDTH_GRID_SPACING_X);

    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        theme::modal_section_title(ui, "Global Upload Rate Limiting", dark);
        egui::Grid::new("prefs_bw_up_grid")
            .num_columns(2)
            .min_col_width(0.0)
            .spacing([BANDWIDTH_GRID_SPACING_X, 6.0])
            .show(ui, |ui| {
                fixed_grid_u64_row(
                    ui,
                    label_w,
                    input_w,
                    "Maximum upload rate (kB/s): [0: unlimited]",
                    &mut settings.max_upload_kbps,
                    true,
                );
                fixed_checkbox_cell(
                    ui,
                    label_w,
                    &mut settings.alt_upload_when_not_downloading,
                    "Alternate upload rate when not downloading (kB/s):",
                );
                ui.add_enabled_ui(settings.alt_upload_when_not_downloading, |ui| {
                    ui.add_sized(
                        [input_w, input_h],
                        egui::DragValue::new(&mut settings.alt_upload_kbps).range(0..=1_000_000),
                    )
                    .on_hover_text("0 = unlimited");
                });
                ui.end_row();
            });
    });

    ui.add_space(8.0);
    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        theme::modal_section_title(ui, "Global Download Rate Limiting", dark);
        egui::Grid::new("prefs_bw_down_grid")
            .num_columns(2)
            .min_col_width(0.0)
            .spacing([BANDWIDTH_GRID_SPACING_X, 6.0])
            .show(ui, |ui| {
                fixed_grid_u64_row(
                    ui,
                    label_w,
                    input_w,
                    "Maximum download rate (kB/s): [0: unlimited]",
                    &mut settings.max_download_kbps,
                    true,
                );
            });
    });

    ui.add_space(8.0);
    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        theme::modal_section_title(ui, "Number of Connections", dark);
        egui::Grid::new("prefs_bw_conn_grid")
            .num_columns(2)
            .min_col_width(0.0)
            .spacing([BANDWIDTH_GRID_SPACING_X, 6.0])
            .show(ui, |ui| {
                fixed_grid_usize_row(
                    ui,
                    label_w,
                    input_w,
                    "Global maximum number of connections:",
                    &mut settings.max_global_connections,
                    1,
                    2000,
                );
                fixed_grid_usize_row(
                    ui,
                    label_w,
                    input_w,
                    "Maximum number of connected peers per torrent:",
                    &mut settings.max_peers_per_torrent,
                    1,
                    500,
                );
                fixed_grid_usize_row(
                    ui,
                    label_w,
                    input_w,
                    "Number of upload slots per torrent:",
                    &mut settings.upload_slots_per_torrent,
                    1,
                    100,
                );
            });
    });
}

fn render_bittorrent_page(ui: &mut egui::Ui, settings: &mut EngineSettings, dark: bool) {
    let scale = ui_font_scale(ui);

    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        theme::modal_section_title(ui, "Basic BitTorrent Features", dark);
        let col_spacing = 12.0;
        let col_w = ((ui.available_width() - col_spacing) / 2.0).max(110.0);
        egui::Grid::new("bt_features_grid")
            .num_columns(2)
            .min_col_width(col_w)
            .max_col_width(col_w)
            .spacing([col_spacing, 6.0])
            .show(ui, |ui| {
                wrapped_checkbox_cell(ui, col_w, &mut settings.enable_dht, "Enable DHT Network");
                wrapped_checkbox_cell(
                    ui,
                    col_w,
                    &mut settings.enable_dht_new_torrents,
                    "Enable DHT for new torrents",
                );
                ui.end_row();

                wrapped_checkbox_cell(
                    ui,
                    col_w,
                    &mut settings.enable_lpd,
                    "Enable Local Peer Discovery",
                );
                if wrapped_checkbox_cell(
                    ui,
                    col_w,
                    &mut settings.enable_utp,
                    "Enable bandwidth management [uTP]",
                )
                .changed()
                {
                    if settings.enable_utp {
                        if settings.transport_mode == TransportMode::TcpOnly {
                            settings.transport_mode = TransportMode::PreferTcp;
                        }
                    } else {
                        settings.transport_mode = TransportMode::TcpOnly;
                    }
                }
                ui.end_row();

                wrapped_checkbox_cell(
                    ui,
                    col_w,
                    &mut settings.enable_udp_trackers,
                    "Enable UDP tracker support",
                );
                wrapped_checkbox_cell(
                    ui,
                    col_w,
                    &mut settings.enable_scrape,
                    "Ask tracker for scrape information",
                );
                ui.end_row();

                wrapped_checkbox_cell(ui, col_w, &mut settings.enable_pex, "Enable Peer Exchange");
                wrapped_checkbox_cell(
                    ui,
                    col_w,
                    &mut settings.limit_local_peer_bandwidth,
                    "Limit local peer bandwidth",
                );
                ui.end_row();
            });
    });

    ui.add_space(8.0);
    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        theme::modal_section_title(ui, "Peer Transport", dark);
        let avail = ui.available_width();
        let label_w = (120.0 * scale).round().min((avail * 0.36).max(96.0));
        let control_w = (avail - label_w - 16.0).max(140.0);
        egui::Grid::new("prefs_transport_grid")
            .num_columns(2)
            .min_col_width(0.0)
            .spacing([12.0, 6.0])
            .show(ui, |ui| {
                wrapped_label_cell(ui, label_w, true, "Transport mode:");
                egui::ComboBox::from_id_salt("peer_transport_mode_combo")
                    .width((200.0 * scale).min(control_w))
                    .selected_text(settings.transport_mode.display_label())
                    .show_ui(ui, |ui| {
                        for mode in [
                            TransportMode::PreferTcp,
                            TransportMode::PreferUtp,
                            TransportMode::TcpOnly,
                            TransportMode::UtpOnly,
                        ] {
                            if ui
                                .selectable_value(
                                    &mut settings.transport_mode,
                                    mode,
                                    mode.display_label(),
                                )
                                .changed()
                            {
                                settings.enable_utp = mode != TransportMode::TcpOnly;
                            }
                        }
                    });
                ui.end_row();
            });
    });

    ui.add_space(8.0);
    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        theme::modal_section_title(ui, "Protocol Encryption", dark);
        let avail = ui.available_width();
        let label_w = (96.0 * scale).round().min((avail * 0.30).max(80.0));
        let right_w = (avail - label_w - 16.0).max(140.0);
        egui::Grid::new("prefs_encryption_grid")
            .num_columns(2)
            .min_col_width(0.0)
            .spacing([12.0, 6.0])
            .show(ui, |ui| {
                wrapped_label_cell(ui, label_w, true, "Outgoing:");
                ui.scope(|ui| {
                    ui.set_max_width(right_w);
                    ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Wrap);
                    ui.horizontal_wrapped(|ui| {
                        egui::ComboBox::from_id_salt("enc_mode_combo")
                            .width((110.0 * scale).min(right_w))
                            .selected_text(settings.encryption_mode.as_str())
                            .show_ui(ui, |ui| {
                                for mode in [
                                    EncryptionMode::Disabled,
                                    EncryptionMode::Enabled,
                                    EncryptionMode::Forced,
                                ] {
                                    ui.selectable_value(
                                        &mut settings.encryption_mode,
                                        mode,
                                        mode.as_str(),
                                    );
                                }
                            });
                        ui.add_space(6.0);
                        ui.checkbox(
                            &mut settings.allow_incoming_legacy,
                            "Allow incoming legacy connections",
                        );
                    });
                });
                ui.end_row();
            });
    });
}

fn format_period_choice(days: u32) -> String {
    match clamp_transfer_history_days(days) {
        TRANSFER_HISTORY_ALL_TIME => "All".to_owned(),
        1 => "1 day".to_owned(),
        d => format!("{d} days"),
    }
}

fn format_history_period_label(days: u32) -> String {
    match clamp_transfer_history_days(days) {
        TRANSFER_HISTORY_ALL_TIME => "All time".to_owned(),
        1 => "Last 1 day".to_owned(),
        d => format!("Last {d} days"),
    }
}

fn render_transfer_history_page(
    ui: &mut egui::Ui,
    settings: &mut EngineSettings,
    snapshot: &EngineSnapshot,
    dark: bool,
    reset_transfer_history: &mut bool,
) {
    let selected_days = clamp_transfer_history_days(settings.transfer_history_days);
    settings.transfer_history_days = selected_days;

    let scale = ui_font_scale(ui);
    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        theme::modal_section_title(ui, "Transfer Cap & History Period", dark);
        let avail = ui.available_width();
        let combo_w = (140.0 * scale).round().min((avail * 0.45).max(110.0));
        let label_w = responsive_label_width(avail, combo_w, 12.0);
        egui::Grid::new("prefs_transfer_history_period_grid")
            .num_columns(2)
            .min_col_width(0.0)
            .spacing([12.0, 6.0])
            .show(ui, |ui| {
                wrapped_label_cell(ui, label_w, true, "Time Period (days):");
                egui::ComboBox::from_id_salt("prefs_transfer_history_days_combo")
                    .width(combo_w)
                    .selected_text(format_period_choice(selected_days))
                    .show_ui(ui, |ui| {
                        for &days in TRANSFER_HISTORY_PERIOD_CHOICES {
                            ui.selectable_value(
                                &mut settings.transfer_history_days,
                                days,
                                format_period_choice(days),
                            );
                        }
                    });
                ui.end_row();
            });
    });

    ui.add_space(8.0);
    let active_days = clamp_transfer_history_days(snapshot.history_period_days);
    let uploaded = snapshot.history_uploaded_bytes;
    let downloaded = snapshot.history_downloaded_bytes;
    let combined = uploaded.saturating_add(downloaded);

    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        theme::modal_section_title(ui, "Usage history for selected period", dark);
        let avail = ui.available_width();
        let val_w = (140.0 * scale).round().min((avail * 0.45).max(110.0));
        let label_w = responsive_label_width(avail, val_w, 12.0);
        egui::Grid::new("prefs_transfer_history_usage_grid")
            .num_columns(2)
            .min_col_width(0.0)
            .spacing([12.0, 6.0])
            .show(ui, |ui| {
                wrapped_label_cell(ui, label_w, true, "Uploaded:");
                ui.label(RichText::new(format_bytes(uploaded)).strong());
                ui.end_row();

                wrapped_label_cell(ui, label_w, true, "Downloaded:");
                ui.label(RichText::new(format_bytes(downloaded)).strong());
                ui.end_row();

                wrapped_label_cell(ui, label_w, true, "Uploaded + Downloaded:");
                ui.label(RichText::new(format_bytes(combined)).strong());
                ui.end_row();

                wrapped_label_cell(ui, label_w, true, "Time period:");
                ui.label(format_history_period_label(active_days));
                ui.end_row();
            });

        if selected_days != active_days {
            ui.add_space(4.0);
            ui.label(
                RichText::new(
                    "Click Apply or OK to recalculate usage totals for the selected period.",
                )
                .small()
                .color(ui.visuals().weak_text_color()),
            );
        }

        ui.add_space(8.0);
        ui.horizontal(|ui| {
            if ui.add(theme::secondary_button("Reset History")).clicked() {
                *reset_transfer_history = true;
            }
        });
    });
}

struct ShortcutSection {
    title: &'static str,
    grid_id: &'static str,
    entries: &'static [(&'static str, &'static [&'static str])],
}

const KEYBOARD_SHORTCUT_SECTIONS: &[ShortcutSection] = &[
    ShortcutSection {
        title: "Torrents & Windows",
        grid_id: "prefs_shortcuts_torrents_grid",
        entries: &[
            ("Add .torrent file", &["Ctrl+O"]),
            ("Add Torrent from URL / Magnet", &["Ctrl+M"]),
            ("Open Preferences", &["Ctrl+,"]),
            ("Quit PeerCraft", &["Ctrl+Q"]),
        ],
    },
    ShortcutSection {
        title: "Search, Selection & Navigation",
        grid_id: "prefs_shortcuts_nav_grid",
        entries: &[
            ("Focus Search / Filter box", &["Ctrl+F", "/"]),
            ("Select all visible torrents", &["Ctrl+A"]),
            ("Toggle torrent in multi-selection", &["Ctrl+Click"]),
            ("Select contiguous range of torrents", &["Shift+Click"]),
            ("Select previous / next torrent", &["Up", "Down"]),
            ("Select first / last torrent", &["Home", "End"]),
            (
                "Close active modal, or clear / unfocus Search filter",
                &["Esc"],
            ),
        ],
    },
    ShortcutSection {
        title: "Torrent Actions",
        grid_id: "prefs_shortcuts_actions_grid",
        entries: &[
            ("Toggle Pause / Resume on selected torrent(s)", &["Space"]),
            ("Remove selected torrent(s)", &["Delete"]),
        ],
    },
];

fn render_keycap_badge(ui: &mut egui::Ui, key: &str, dark: bool) {
    let fill = if dark {
        Color32::from_rgb(52, 56, 66)
    } else {
        Color32::from_rgb(240, 243, 248)
    };
    Frame::NONE
        .fill(fill)
        .stroke(theme::hairline_stroke(dark))
        .corner_radius(CornerRadius::same(3))
        .inner_margin(Margin::symmetric(6, 2))
        .show(ui, |ui| {
            ui.add(
                egui::Label::new(RichText::new(key).monospace().strong().small()).selectable(false),
            );
        });
}

fn render_shortcuts_page(ui: &mut egui::Ui, dark: bool) {
    let scale = ui_font_scale(ui);
    for (idx, section) in KEYBOARD_SHORTCUT_SECTIONS.iter().enumerate() {
        if idx > 0 {
            ui.add_space(8.0);
        }
        theme::modal_group_frame(dark).show(ui, |ui| {
            ui.set_width(ui.available_width());
            theme::modal_section_title(ui, section.title, dark);
            let avail = ui.available_width();
            let shortcut_col_w = (150.0 * scale)
                .round()
                .clamp(130.0, (avail * 0.42).max(130.0));
            let action_col_w = responsive_label_width(avail, shortcut_col_w, 12.0);
            egui::Grid::new(section.grid_id)
                .striped(true)
                .num_columns(2)
                .min_col_width(0.0)
                .spacing([12.0, 6.0])
                .show(ui, |ui| {
                    ui.allocate_ui_with_layout(
                        Vec2::new(action_col_w, 0.0),
                        Layout::left_to_right(Align::Center),
                        |ui| {
                            ui.strong("Action");
                        },
                    );
                    ui.strong("Shortcut");
                    ui.end_row();

                    for &(action, keys) in section.entries {
                        wrapped_label_cell(ui, action_col_w, false, action);
                        ui.horizontal(|ui| {
                            ui.spacing_mut().item_spacing.x = 5.0;
                            for (k_idx, key) in keys.iter().enumerate() {
                                if k_idx > 0 {
                                    ui.add(
                                        egui::Label::new(
                                            RichText::new("/")
                                                .small()
                                                .color(ui.visuals().weak_text_color()),
                                        )
                                        .selectable(false),
                                    );
                                }
                                render_keycap_badge(ui, key, dark);
                            }
                        });
                        ui.end_row();
                    }
                });
        });
    }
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
    let dark = ctx.style().visuals.dark_mode;

    let font_size = theme::font_size_from_ctx(ctx);
    let vp_id = ViewportId::from_hash_of(("peercraft_properties_viewport", dialog.info_hash));
    let mut builder = ViewportBuilder::default()
        .with_app_id(crate::APP_ID)
        .with_title(format!("{} - Properties", dialog.torrent_name))
        .with_inner_size(theme::scaled_modal_size(
            [540.0, 560.0],
            font_size,
            [820.0, 740.0],
        ))
        .with_min_inner_size(theme::scaled_modal_size(
            [460.0, 440.0],
            font_size,
            [660.0, 580.0],
        ));
    if let Some(icon) = crate::shared_window_icon() {
        builder = builder.with_icon(icon);
    }

    ctx.show_viewport_immediate(vp_id, builder, |vp_ctx, _class| {
        if vp_ctx.input(|i| i.viewport().close_requested())
            || vp_ctx.input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Escape))
        {
            cancelled = true;
        }

        // Pinned 1px-bordered footer with OK / Cancel
        egui::TopBottomPanel::bottom("props_footer")
            .exact_height((theme::table_row_height(font_size) + 16.0).max(40.0))
            .frame(theme::modal_footer_frame(dark))
            .show(vp_ctx, |ui| {
                theme::paint_top_hairline(ui, dark);
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    ui.spacing_mut().item_spacing.x = 6.0;
                    if ui.add(theme::secondary_button("Cancel")).clicked() {
                        cancelled = true;
                    }
                    if ui.add(theme::primary_button("OK")).clicked() {
                        if let Some(focused) = vp_ctx.memory(|m| m.focused()) {
                            vp_ctx.memory_mut(|m| m.surrender_focus(focused));
                        }
                        confirmed = true;
                    }
                });
            });

        egui::CentralPanel::default()
            .frame(
                Frame::NONE
                    .fill(theme::panel_bg(dark))
                    .inner_margin(Margin::same(10)),
            )
            .show(vp_ctx, |ui| {
                theme::modal_header_banner(ui, "Torrent Properties", Some(&dialog.torrent_name));
                ui.add_space(6.0);

                ui.horizontal(|ui| {
                    ui.spacing_mut().item_spacing.x = 4.0;
                    for (tab, title) in [
                        (PropsTab::General, "General"),
                        (PropsTab::Advanced, "Advanced"),
                    ] {
                        let active = dialog.tab == tab;
                        let btn = if active {
                            egui::Button::new(RichText::new(title).color(Color32::WHITE).strong())
                                .fill(ACCENT_BLUE)
                                .corner_radius(CornerRadius::same(3))
                                .min_size(Vec2::new(76.0, 22.0))
                        } else {
                            egui::Button::new(title)
                                .corner_radius(CornerRadius::same(3))
                                .min_size(Vec2::new(76.0, 22.0))
                        };
                        if ui.add(btn).clicked() {
                            dialog.tab = tab;
                        }
                    }
                });
                ui.add_space(6.0);

                egui::ScrollArea::vertical()
                    .auto_shrink([false, false])
                    .show(ui, |ui| match dialog.tab {
                        PropsTab::General => render_props_general_tab(ui, &mut dialog, dark),
                        PropsTab::Advanced => render_props_advanced_tab(ui, &dialog, dark),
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

fn render_props_general_tab(ui: &mut egui::Ui, dialog: &mut PropertiesDialog, dark: bool) {
    // 1. Trackers group
    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        theme::modal_section_title(ui, "Trackers (separate tiers with an empty line)", dark);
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

    ui.add_space(8.0);

    let input_w = responsive_input_width(ui);
    let input_h = responsive_input_height(ui);

    // 2. Bandwidth Settings group
    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        theme::modal_section_title(ui, "Bandwidth Settings", dark);
        let label_w = responsive_label_width(ui.available_width(), input_w, 12.0);
        egui::Grid::new("props_bw_grid")
            .num_columns(2)
            .min_col_width(0.0)
            .spacing([12.0, 6.0])
            .show(ui, |ui| {
                grid_u64_row(
                    ui,
                    label_w,
                    input_w,
                    "Maximum upload rate (kB/s): [0: default]",
                    &mut dialog.props.max_upload_kbps,
                    true,
                );
                grid_u64_row(
                    ui,
                    label_w,
                    input_w,
                    "Maximum download rate (kB/s): [0: default]",
                    &mut dialog.props.max_download_kbps,
                    true,
                );
                grid_usize_row(
                    ui,
                    label_w,
                    input_w,
                    "Number of upload slots: [0: default]",
                    &mut dialog.props.upload_slots,
                    0,
                    100,
                );
            });
    });

    ui.add_space(8.0);

    // 3. Seeding Goal group
    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Wrap);
        theme::modal_section_title(ui, "Seeding Goal", dark);
        ui.checkbox(
            &mut dialog.props.override_seeding_goal,
            "Override default settings",
        );
        ui.add_space(4.0);
        let ov = dialog.props.override_seeding_goal;
        let label_w = responsive_label_width(ui.available_width(), input_w, 12.0);
        egui::Grid::new("props_seed_goal_grid")
            .num_columns(2)
            .min_col_width(0.0)
            .spacing([12.0, 6.0])
            .show(ui, |ui| {
                wrapped_label_cell(ui, label_w, ov, "Minimum ratio (%):");
                ui.add_enabled_ui(ov, |ui| {
                    ui.add_sized(
                        [input_w, input_h],
                        egui::DragValue::new(&mut dialog.props.min_ratio_pct).range(0..=10_000),
                    );
                });
                ui.end_row();

                wrapped_label_cell(ui, label_w, ov, "Minimum seeding time (minutes):");
                ui.add_enabled_ui(ov, |ui| {
                    ui.add_sized(
                        [input_w, input_h],
                        egui::DragValue::new(&mut dialog.props.min_seeding_mins).range(0..=100_000),
                    );
                });
                ui.end_row();

                wrapped_label_cell(ui, label_w, ov, "Minimum number of available seeds:");
                ui.add_enabled_ui(ov, |ui| {
                    ui.add_sized(
                        [input_w, input_h],
                        egui::DragValue::new(&mut dialog.props.min_available_seeds).range(0..=1000),
                    );
                });
                ui.end_row();
            });
    });

    ui.add_space(8.0);

    // 4. Other Settings group (responsive 2-column checkbox grid)
    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        theme::modal_section_title(ui, "Other Settings", dark);
        let col_spacing = 12.0;
        let col_w = ((ui.available_width() - col_spacing) / 2.0).max(110.0);
        egui::Grid::new("props_other_grid")
            .num_columns(2)
            .min_col_width(col_w)
            .max_col_width(col_w)
            .spacing([col_spacing, 6.0])
            .show(ui, |ui| {
                wrapped_checkbox_cell(
                    ui,
                    col_w,
                    &mut dialog.props.initial_seeding,
                    "Initial Seeding",
                );
                wrapped_checkbox_cell(ui, col_w, &mut dialog.props.enable_pex, "Peer Exchange");
                ui.end_row();

                wrapped_checkbox_cell(ui, col_w, &mut dialog.props.enable_dht, "Enable DHT");
                wrapped_checkbox_cell(
                    ui,
                    col_w,
                    &mut dialog.props.enable_lpd,
                    "Local Peer Discovery",
                );
                ui.end_row();
            });
    });
}

fn render_props_advanced_tab(ui: &mut egui::Ui, dialog: &PropertiesDialog, dark: bool) {
    theme::modal_group_frame(dark).show(ui, |ui| {
        ui.set_width(ui.available_width());
        theme::modal_section_title(ui, "Torrent Metadata", dark);
        egui::Grid::new("props_adv_grid")
            .num_columns(2)
            .min_col_width(100.0)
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

/// Sortable columns for the **Files** detail tab.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilesSortColumn {
    Name,
    Size,
    Done,
    Progress,
    Priority,
}

impl FilesSortColumn {
    /// Text columns default to ascending; numeric/priority columns default to descending.
    pub const fn default_asc(self) -> bool {
        matches!(self, Self::Name)
    }
}

/// Toggles ascending/descending when clicking the active sort column, or selects
/// the clicked column using its natural default direction.
pub fn toggle_files_sort(
    sort_col: &mut FilesSortColumn,
    sort_asc: &mut bool,
    clicked: FilesSortColumn,
) {
    if *sort_col == clicked {
        *sort_asc = !*sort_asc;
    } else {
        *sort_col = clicked;
        *sort_asc = clicked.default_asc();
    }
}

/// Media file extensions eligible for Watch-Without-Waiting HTTP range streaming.
const STREAMABLE_MEDIA_EXTENSIONS: &[&str] = &[
    "mp4", "mkv", "webm", "avi", "mov", "m4v", "mp3", "flac", "ogg", "wav", "aac",
];

/// Returns `true` when `path` has a supported streamable audio or video extension.
pub fn is_streamable_media_path(path: &str) -> bool {
    let ext = path
        .rsplit('.')
        .next()
        .filter(|_| path.contains('.'))
        .map(str::to_ascii_lowercase);
    ext.as_deref()
        .is_some_and(|e| STREAMABLE_MEDIA_EXTENSIONS.contains(&e))
}

/// Returns the index of the largest non-empty streamable media file in `files`, if any.
pub fn primary_media_file_index(files: &[bt_core::FileSnapshot]) -> Option<usize> {
    files
        .iter()
        .enumerate()
        .filter(|(_, f)| f.size > 0 && is_streamable_media_path(&f.path))
        .max_by_key(|(_, f)| f.size)
        .map(|(idx, _)| idx)
}

/// Action returned by [`render_files_tree_tab`].
pub enum FilesTabAction {
    UpdateSelection(EngineCommand),
    OpenFile(PathBuf),
    OpenContainingFolder(PathBuf),
    StreamInPlayer {
        info_hash: InfoHash,
        file_index: usize,
    },
    CopyStreamUrl {
        info_hash: InfoHash,
        file_index: usize,
    },
    StopStream {
        info_hash: InfoHash,
    },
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

    fn total_done_bytes(&self, t: &TorrentSnapshot) -> u64 {
        let own: u64 = self
            .files
            .iter()
            .map(|(_, _, _, sz, off)| file_done_bytes(t, *off, *sz))
            .sum();
        let sub: u64 = self
            .subfolders
            .values()
            .map(|s| s.total_done_bytes(t))
            .sum();
        own.saturating_add(sub)
    }

    fn max_priority(&self, priorities: &[FilePriority]) -> u8 {
        let own = self
            .files
            .iter()
            .map(|(idx, _, _, _, _)| {
                priorities
                    .get(*idx)
                    .copied()
                    .unwrap_or(FilePriority::Normal)
                    .as_u8()
            })
            .max()
            .unwrap_or(0);
        let sub = self
            .subfolders
            .values()
            .map(|s| s.max_priority(priorities))
            .max()
            .unwrap_or(0);
        own.max(sub)
    }
}

enum FlatFileRow {
    Folder {
        depth: usize,
        key: String,
        name: String,
        size: u64,
        done_bytes: u64,
        done_pct: f32,
        child_indices: Vec<usize>,
        expanded: bool,
    },
    File {
        depth: usize,
        idx: usize,
        name: String,
        rel_path: String,
        size: u64,
        done_bytes: u64,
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

fn file_done_bytes(t: &TorrentSnapshot, byte_offset: u64, size: u64) -> u64 {
    if size == 0 {
        return 0;
    }
    if t.piece_length == 0 || t.num_pieces == 0 {
        return ((size as f64) * f64::from(t.progress.clamp(0.0, 1.0))).round() as u64;
    }
    let file_end = byte_offset.saturating_add(size);
    let first_piece = (byte_offset / t.piece_length) as usize;
    let last_piece = ((file_end - 1) / t.piece_length) as usize;
    let end_piece = last_piece.min(t.num_pieces.saturating_sub(1));
    let mut done = 0u64;
    for p in first_piece..=end_piece {
        if t.pieces.has_piece(p) {
            let p_start = (p as u64).saturating_mul(t.piece_length);
            let p_end = p_start.saturating_add(t.piece_length);
            let ov_start = byte_offset.max(p_start);
            let ov_end = file_end.min(p_end);
            if ov_end > ov_start {
                done = done.saturating_add(ov_end - ov_start);
            }
        }
    }
    done.min(size)
}

fn file_done_pct(t: &TorrentSnapshot, byte_offset: u64, size: u64) -> f32 {
    if size == 0 {
        return if t.progress >= 1.0 { 100.0 } else { 0.0 };
    }
    let done = file_done_bytes(t, byte_offset, size);
    ((done as f64 / size as f64) * 100.0).clamp(0.0, 100.0) as f32
}

fn sorted_file_indices(
    t: &TorrentSnapshot,
    files: &[(usize, String, String, u64, u64)],
    priorities: &[FilePriority],
    sort_col: FilesSortColumn,
    sort_asc: bool,
) -> Vec<usize> {
    let mut order: Vec<usize> = (0..files.len()).collect();
    order.sort_by(|&ai, &bi| {
        let (a_idx, ref a_name, ref a_path, a_size, a_off) = files[ai];
        let (b_idx, ref b_name, ref b_path, b_size, b_off) = files[bi];
        let ord = match sort_col {
            FilesSortColumn::Name => a_path
                .to_lowercase()
                .cmp(&b_path.to_lowercase())
                .then_with(|| a_name.to_lowercase().cmp(&b_name.to_lowercase())),
            FilesSortColumn::Size => a_size.cmp(&b_size),
            FilesSortColumn::Done => {
                file_done_bytes(t, a_off, a_size).cmp(&file_done_bytes(t, b_off, b_size))
            }
            FilesSortColumn::Progress => {
                file_done_pct(t, a_off, a_size).total_cmp(&file_done_pct(t, b_off, b_size))
            }
            FilesSortColumn::Priority => {
                let pa = priorities
                    .get(a_idx)
                    .copied()
                    .unwrap_or(FilePriority::Normal)
                    .as_u8();
                let pb = priorities
                    .get(b_idx)
                    .copied()
                    .unwrap_or(FilePriority::Normal)
                    .as_u8();
                pa.cmp(&pb)
            }
        }
        .then_with(|| a_idx.cmp(&b_idx));
        if sort_asc {
            ord
        } else {
            ord.reverse()
        }
    });
    order
}

#[allow(clippy::too_many_arguments)]
fn flatten_folder_rows(
    ui: &egui::Ui,
    t: &TorrentSnapshot,
    node: &FolderNode,
    priorities: &[FilePriority],
    sort_col: FilesSortColumn,
    sort_asc: bool,
    depth: usize,
    prefix: &str,
    out: &mut Vec<FlatFileRow>,
) {
    let mut subfolders: Vec<(&String, &FolderNode, u64, u64, f32, u8)> = node
        .subfolders
        .iter()
        .map(|(name, sub)| {
            let sz = sub.total_size();
            let done = sub.total_done_bytes(t);
            let pct = if sz == 0 {
                if t.progress >= 1.0 {
                    100.0
                } else {
                    0.0
                }
            } else {
                ((done as f64 / sz as f64) * 100.0).clamp(0.0, 100.0) as f32
            };
            let prio = sub.max_priority(priorities);
            (name, sub, sz, done, pct, prio)
        })
        .collect();
    subfolders.sort_by(|a, b| {
        let ord = match sort_col {
            FilesSortColumn::Name => a.0.to_lowercase().cmp(&b.0.to_lowercase()),
            FilesSortColumn::Size => a.2.cmp(&b.2),
            FilesSortColumn::Done => a.3.cmp(&b.3),
            FilesSortColumn::Progress => a.4.total_cmp(&b.4),
            FilesSortColumn::Priority => a.5.cmp(&b.5),
        }
        .then_with(|| a.0.to_lowercase().cmp(&b.0.to_lowercase()));
        if sort_asc {
            ord
        } else {
            ord.reverse()
        }
    });

    for (folder_name, sub, size, done_bytes, done_pct, _) in subfolders {
        let key = format!("{prefix}/{folder_name}");
        let state_id = Id::new(("files_folder_open", t.info_hash, &key));
        let expanded = ui.data(|d| d.get_temp::<bool>(state_id)).unwrap_or(true);
        let mut child_indices = Vec::new();
        sub.collect_file_indices(&mut child_indices);
        out.push(FlatFileRow::Folder {
            depth,
            key: key.clone(),
            name: folder_name.clone(),
            size,
            done_bytes,
            done_pct,
            child_indices,
            expanded,
        });
        if expanded {
            flatten_folder_rows(
                ui,
                t,
                sub,
                priorities,
                sort_col,
                sort_asc,
                depth + 1,
                &key,
                out,
            );
        }
    }

    for pos in sorted_file_indices(t, &node.files, priorities, sort_col, sort_asc) {
        let (idx, ref name, ref rel_path, size, offset) = node.files[pos];
        let done_bytes = file_done_bytes(t, offset, size);
        let done_pct = if size == 0 {
            if t.progress >= 1.0 {
                100.0
            } else {
                0.0
            }
        } else {
            ((done_bytes as f64 / size as f64) * 100.0).clamp(0.0, 100.0) as f32
        };
        out.push(FlatFileRow::File {
            depth,
            idx,
            name: name.clone(),
            rel_path: rel_path.clone(),
            size,
            done_bytes,
            done_pct,
        });
    }
}

/// Renders the aligned, collapsible **Files** table with interactive column sorting,
/// checkboxes, clickable filenames to open files in the OS default app, and a context menu.
pub fn render_files_tree_tab(
    ui: &mut egui::Ui,
    selected: Option<&TorrentSnapshot>,
    sort_col: &mut FilesSortColumn,
    sort_asc: &mut bool,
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
    let mut stream_action: Option<FilesTabAction> = None;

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
        if let Some(stream_idx) = t.streaming_file_index {
            ui.separator();
            let stream_name = t
                .files
                .get(stream_idx)
                .map(|f| f.path.rsplit('/').next().unwrap_or(&f.path))
                .unwrap_or("file");
            let badge_color = if ui.visuals().dark_mode {
                Color32::from_rgb(138, 240, 206)
            } else {
                Color32::from_rgb(12, 98, 74)
            };
            ui.label(
                RichText::new(format!("Streaming: {stream_name}"))
                    .strong()
                    .color(badge_color),
            );
            if ui
                .small_button("Stop Streaming")
                .on_hover_text("Stop streaming priority window for this torrent")
                .clicked()
            {
                stream_action = Some(FilesTabAction::StopStream {
                    info_hash: t.info_hash,
                });
            }
        }
    });
    ui.separator();

    let mut flat_rows = Vec::new();
    flatten_folder_rows(
        ui,
        t,
        &root,
        &priorities,
        *sort_col,
        *sort_asc,
        0,
        "root",
        &mut flat_rows,
    );
    let mut toggle_folder: Option<(String, bool)> = None;
    let mut clicked_sort: Option<FilesSortColumn> = None;
    let dark = ui.visuals().dark_mode;
    let dim_color = ui.visuals().weak_text_color();
    let sel_id = Id::new(("files_selected_row", t.info_hash));
    let mut selected_row: Option<String> = ui.data_mut(|d| d.get_temp(sel_id));

    let file_headers = [
        (FilesSortColumn::Name, "Name", false),
        (FilesSortColumn::Size, "Size", true),
        (FilesSortColumn::Done, "Done", true),
        (FilesSortColumn::Progress, "%", false),
        (FilesSortColumn::Priority, "Priority", false),
    ];

    theme::table_surface_frame(dark).show(ui, |ui| {
        ui.set_min_width(ui.available_width());
        ui.scope(|ui| {
            theme::configure_table_visuals(ui, dark);
            let table_clip_right = ui.clip_rect().right();
            let file_header_h = theme::table_header_height_for_ui(ui);
            let file_row_h = theme::table_row_height_for_ui(ui);
            TableBuilder::new(ui)
                .striped(true)
                .resizable(true)
                .vscroll(false)
                .cell_layout(Layout::left_to_right(Align::Center))
                .sense(Sense::click())
                .column(Column::initial(320.0).at_least(150.0).clip(true))
                .column(Column::initial(84.0).at_least(64.0).clip(true))
                .column(Column::initial(84.0).at_least(64.0).clip(true))
                .column(Column::initial(104.0).at_least(78.0).clip(true))
                .column(Column::initial(96.0).at_least(80.0).clip(true))
                .header(file_header_h, |mut header| {
                    for (idx, (col, title, right_align)) in file_headers.iter().enumerate() {
                        let col = *col;
                        let title = *title;
                        let right_align = *right_align;
                        header.col(|ui| {
                            ui.spacing_mut().button_padding.x = 2.0;
                            let is_sorted = *sort_col == col;
                            let sort_icon = if *sort_asc {
                                Icon::SortAsc
                            } else {
                                Icon::SortDesc
                            };
                            let clicked = if right_align {
                                let left_pad = 2.0;
                                let right_pad = theme::CELL_PAD_X - 2.0;
                                let inner_w =
                                    (ui.available_width() - left_pad - right_pad).max(0.0);
                                ui.horizontal(|ui| {
                                    ui.spacing_mut().item_spacing.x = 0.0;
                                    ui.add_space(left_pad);
                                    ui.allocate_ui_with_layout(
                                        Vec2::new(inner_w, ui.available_height()),
                                        Layout::right_to_left(Align::Center),
                                        |ui| {
                                            ui.spacing_mut().item_spacing.x = 3.0;
                                            let resp = ui
                                                .selectable_label(
                                                    false,
                                                    RichText::new(title).strong(),
                                                )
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
                            };
                            let cell_rect = ui.max_rect();
                            let mut rect = cell_rect;
                            if idx + 1 == file_headers.len() {
                                rect.max.x = rect.max.x.max(table_clip_right);
                            }
                            theme::paint_header_bottom_border(ui, rect, dark);
                            if idx + 1 < file_headers.len() {
                                theme::paint_header_column_divider(ui, cell_rect, true, dark);
                            }
                            if clicked {
                                clicked_sort = Some(col);
                            }
                        });
                    }
                })
                .body(|mut body| {
                    for item in &flat_rows {
                        match item {
                            FlatFileRow::Folder {
                                depth,
                                key,
                                name,
                                size,
                                done_bytes,
                                done_pct,
                                child_indices,
                                expanded,
                            } => {
                                let row_key = format!("dir:{key}");
                                let is_sel = selected_row.as_deref() == Some(row_key.as_str());
                                let all_checked = !child_indices.is_empty()
                                    && child_indices.iter().all(|&i| {
                                        priorities
                                            .get(i)
                                            .copied()
                                            .unwrap_or(FilePriority::Normal)
                                            .is_wanted()
                                    });
                                let mut folder_checked = all_checked;
                                body.row(file_row_h, |mut row| {
                                    row.set_selected(is_sel);
                                    row.col(|ui| {
                                        ui.add_space(theme::CELL_PAD_X + (*depth as f32) * 16.0);
                                        if ui.checkbox(&mut folder_checked, "").changed() {
                                            let next = if folder_checked {
                                                FilePriority::Normal
                                            } else {
                                                FilePriority::Skip
                                            };
                                            for &idx in child_indices {
                                                if let Some(slot) = priorities.get_mut(idx) {
                                                    if (folder_checked
                                                        && *slot == FilePriority::Skip)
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
                                        let fg = theme::cell_text_color(ui, is_sel);
                                        let btn = ui
                                            .add(
                                                egui::Label::new(
                                                    RichText::new(format!("{arrow} {name}"))
                                                        .color(fg)
                                                        .strong(),
                                                )
                                                .selectable(false)
                                                .truncate()
                                                .sense(Sense::click()),
                                            )
                                            .on_hover_cursor(CursorIcon::PointingHand);
                                        if btn.clicked() {
                                            selected_row = Some(row_key.clone());
                                            toggle_folder = Some((key.clone(), !expanded));
                                        }
                                    });
                                    row.col(|ui| {
                                        theme::table_cell_right(ui, &format_bytes(*size), is_sel);
                                    });
                                    row.col(|ui| {
                                        theme::table_cell_right(
                                            ui,
                                            &format_bytes(*done_bytes),
                                            is_sel,
                                        );
                                    });
                                    row.col(|ui| {
                                        let bar = egui::ProgressBar::new(
                                            (*done_pct / 100.0).clamp(0.0, 1.0),
                                        )
                                        .text(format!("{done_pct:.1}%"))
                                        .desired_height(15.0);
                                        ui.add(bar);
                                    });
                                    row.col(|_ui| {});

                                    let resp = row.response();
                                    if resp.clicked() || resp.secondary_clicked() {
                                        selected_row = Some(row_key.clone());
                                    }
                                });
                            }
                            FlatFileRow::File {
                                depth,
                                idx,
                                name,
                                rel_path,
                                size,
                                done_bytes,
                                done_pct,
                            } => {
                                let row_key = format!("file:{idx}");
                                let is_sel = selected_row.as_deref() == Some(row_key.as_str());
                                let mut prio = priorities
                                    .get(*idx)
                                    .copied()
                                    .unwrap_or(FilePriority::Normal);
                                let is_skipped = prio == FilePriority::Skip;
                                let mut checked = !is_skipped;
                                let full_path = resolve_file_path(t, rel_path);
                                let is_playable = *size > 0 && is_streamable_media_path(rel_path);
                                let is_streaming_this = t.streaming_file_index == Some(*idx);
                                let is_streaming_any = t.streaming_file_index.is_some();
                                body.row(file_row_h, |mut row| {
                                    row.set_selected(is_sel);
                                    row.col(|ui| {
                                        ui.add_space(theme::CELL_PAD_X + (*depth as f32) * 16.0);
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
                                        if is_playable {
                                            if is_streaming_this {
                                                let stop_btn = ui
                                                    .add(
                                                        egui::Button::new(
                                                            RichText::new("■ Stop").small(),
                                                        )
                                                        .min_size(Vec2::new(0.0, 17.0)),
                                                    )
                                                    .on_hover_text("Stop streaming this file");
                                                if stop_btn.clicked() {
                                                    selected_row = Some(row_key.clone());
                                                    stream_action =
                                                        Some(FilesTabAction::StopStream {
                                                            info_hash: t.info_hash,
                                                        });
                                                }
                                            } else {
                                                let play_btn = ui
                                                    .add(
                                                        egui::Button::new(
                                                            RichText::new("▶ Stream").small(),
                                                        )
                                                        .min_size(Vec2::new(0.0, 17.0)),
                                                    )
                                                    .on_hover_text(
                                                        "Stream in default media player without waiting",
                                                    );
                                                if play_btn.clicked() {
                                                    selected_row = Some(row_key.clone());
                                                    stream_action =
                                                        Some(FilesTabAction::StreamInPlayer {
                                                            info_hash: t.info_hash,
                                                            file_index: *idx,
                                                        });
                                                }
                                            }
                                        }
                                        let is_hovered = ui
                                            .rect_contains_pointer(ui.available_rect_before_wrap());
                                        let text_color = if is_sel {
                                            theme::SELECTION_FG
                                        } else if is_skipped {
                                            dim_color
                                        } else {
                                            ui.visuals().text_color()
                                        };
                                        let mut rt = RichText::new(name).color(text_color);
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
                                            selected_row = Some(row_key.clone());
                                            open_file_path = Some(full_path.clone());
                                        }
                                        lbl.context_menu(|ui| {
                                            selected_row = Some(row_key.clone());
                                            render_file_row_context_menu(
                                                ui,
                                                t.info_hash,
                                                *idx,
                                                &full_path,
                                                is_playable,
                                                is_streaming_any,
                                                &mut priorities,
                                                &mut updates,
                                                &mut open_file_path,
                                                &mut open_folder_path,
                                                &mut stream_action,
                                            );
                                        });
                                    });
                                    row.col(|ui| {
                                        let text_color = if is_sel {
                                            theme::SELECTION_FG
                                        } else if is_skipped {
                                            dim_color
                                        } else {
                                            ui.visuals().text_color()
                                        };
                                        let inner_w = (ui.available_width()
                                            - 2.0 * theme::CELL_PAD_X)
                                            .max(0.0);
                                        ui.horizontal(|ui| {
                                            ui.spacing_mut().item_spacing.x = 0.0;
                                            ui.add_space(theme::CELL_PAD_X);
                                            ui.allocate_ui_with_layout(
                                                Vec2::new(inner_w, ui.available_height()),
                                                Layout::right_to_left(Align::Center),
                                                |ui| {
                                                    ui.add(
                                                        egui::Label::new(
                                                            RichText::new(format_bytes(*size))
                                                                .color(text_color),
                                                        )
                                                        .selectable(false),
                                                    );
                                                },
                                            );
                                        });
                                    });
                                    row.col(|ui| {
                                        let text_color = if is_sel {
                                            theme::SELECTION_FG
                                        } else if is_skipped {
                                            dim_color
                                        } else {
                                            ui.visuals().text_color()
                                        };
                                        let inner_w = (ui.available_width()
                                            - 2.0 * theme::CELL_PAD_X)
                                            .max(0.0);
                                        ui.horizontal(|ui| {
                                            ui.spacing_mut().item_spacing.x = 0.0;
                                            ui.add_space(theme::CELL_PAD_X);
                                            ui.allocate_ui_with_layout(
                                                Vec2::new(inner_w, ui.available_height()),
                                                Layout::right_to_left(Align::Center),
                                                |ui| {
                                                    ui.add(
                                                        egui::Label::new(
                                                            RichText::new(format_bytes(
                                                                *done_bytes,
                                                            ))
                                                            .color(text_color),
                                                        )
                                                        .selectable(false),
                                                    );
                                                },
                                            );
                                        });
                                    });
                                    row.col(|ui| {
                                        let bar = egui::ProgressBar::new(
                                            (*done_pct / 100.0).clamp(0.0, 1.0),
                                        )
                                        .text(format!("{done_pct:.1}%"))
                                        .desired_height(15.0);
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
                                        .show_ui(
                                            ui,
                                            |ui| {
                                                for opt in [
                                                    FilePriority::Skip,
                                                    FilePriority::Normal,
                                                    FilePriority::High,
                                                ] {
                                                    ui.selectable_value(
                                                        &mut prio,
                                                        opt,
                                                        opt.as_str(),
                                                    );
                                                }
                                            },
                                        );
                                        if prio != prev_prio {
                                            if let Some(slot) = priorities.get_mut(*idx) {
                                                *slot = prio;
                                            }
                                            updates.push((*idx, prio));
                                        }
                                    });

                                    let resp = row.response();
                                    if resp.clicked() || resp.secondary_clicked() {
                                        selected_row = Some(row_key.clone());
                                    }
                                    resp.context_menu(|ui| {
                                        selected_row = Some(row_key.clone());
                                        render_file_row_context_menu(
                                            ui,
                                            t.info_hash,
                                            *idx,
                                            &full_path,
                                            is_playable,
                                            is_streaming_any,
                                            &mut priorities,
                                            &mut updates,
                                            &mut open_file_path,
                                            &mut open_folder_path,
                                            &mut stream_action,
                                        );
                                    });
                                });
                            }
                        }
                    }
                });
        });
    });

    if let Some(col) = clicked_sort {
        toggle_files_sort(sort_col, sort_asc, col);
    }

    ui.data_mut(|d| {
        if let Some(sel) = selected_row {
            d.insert_temp(sel_id, sel);
        } else {
            d.remove_temp::<String>(sel_id);
        }
    });

    if let Some((key, next_open)) = toggle_folder {
        let state_id = Id::new(("files_folder_open", t.info_hash, key));
        ui.data_mut(|d| d.insert_temp(state_id, next_open));
    }

    if let Some(act) = stream_action {
        Some(act)
    } else if let Some(p) = open_file_path {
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

#[allow(clippy::too_many_arguments)]
fn render_file_row_context_menu(
    ui: &mut egui::Ui,
    info_hash: InfoHash,
    idx: usize,
    full_path: &Path,
    is_playable: bool,
    is_streaming_torrent: bool,
    priorities: &mut [FilePriority],
    updates: &mut Vec<(usize, FilePriority)>,
    open_file_path: &mut Option<PathBuf>,
    open_folder_path: &mut Option<PathBuf>,
    stream_action: &mut Option<FilesTabAction>,
) {
    if is_playable {
        if ui.button("Stream in Default Player").clicked() {
            *stream_action = Some(FilesTabAction::StreamInPlayer {
                info_hash,
                file_index: idx,
            });
            ui.close_menu();
        }
        if ui.button("Copy Stream URL").clicked() {
            *stream_action = Some(FilesTabAction::CopyStreamUrl {
                info_hash,
                file_index: idx,
            });
            ui.close_menu();
        }
    }
    if is_streaming_torrent && ui.button("Stop Streaming").clicked() {
        *stream_action = Some(FilesTabAction::StopStream { info_hash });
        ui.close_menu();
    }
    if is_playable || is_streaming_torrent {
        ui.separator();
    }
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
    let dark = ctx.style().visuals.dark_mode;

    let font_size = theme::font_size_from_ctx(ctx);
    let scale = theme::font_scale(font_size);
    let vp_id = ViewportId::from_hash_of("peercraft_create_torrent_viewport");
    let mut builder = ViewportBuilder::default()
        .with_app_id(crate::APP_ID)
        .with_title("Create New Torrent")
        .with_inner_size(theme::scaled_modal_size(
            [580.0, 540.0],
            font_size,
            [860.0, 740.0],
        ))
        .with_min_inner_size(theme::scaled_modal_size(
            [480.0, 440.0],
            font_size,
            [680.0, 580.0],
        ));
    if let Some(icon) = crate::shared_window_icon() {
        builder = builder.with_icon(icon);
    }

    ctx.show_viewport_immediate(vp_id, builder, |vp_ctx, _class| {
        if vp_ctx.input(|i| i.viewport().close_requested())
            || vp_ctx.input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Escape))
        {
            action = Some(if is_running {
                CreateTorrentAction::CancelJob
            } else {
                CreateTorrentAction::Close
            });
        }

        egui::TopBottomPanel::bottom("create_torrent_footer")
            .exact_height((theme::table_row_height(font_size) + 20.0).max(44.0))
            .frame(theme::modal_footer_frame(dark))
            .show(vp_ctx, |ui| {
                theme::paint_top_hairline(ui, dark);
                ui.horizontal_centered(|ui| {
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
                                .desired_width((ui.available_width() - 176.0).max(120.0))
                                .text(format!("Hashing... {:.1}%", frac * 100.0)),
                        );
                    } else if let Some(ref err) = dialog.error_message {
                        ui.label(RichText::new(err).color(theme::STATUS_ERROR_FILL));
                    }

                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        ui.spacing_mut().item_spacing.x = 6.0;
                        if ui.add(theme::secondary_button("Cancel")).clicked() {
                            action = Some(if is_running {
                                CreateTorrentAction::CancelJob
                            } else {
                                CreateTorrentAction::Close
                            });
                        }
                        let can_create = !is_running && !dialog.source_path.trim().is_empty();
                        if ui
                            .add_enabled(can_create, theme::primary_button("Create"))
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
                theme::modal_header_banner(ui, "Create New Torrent", None);
                ui.add_space(8.0);

                ui.add_enabled_ui(!is_running, |ui| {
                    egui::ScrollArea::vertical()
                        .id_salt("create_torrent_body_scroll")
                        .auto_shrink([false, false])
                        .show(ui, |ui| {
                            // Select Source
                            theme::modal_group_frame(dark).show(ui, |ui| {
                                ui.set_width(ui.available_width());
                                theme::modal_section_title(ui, "Select Source", dark);
                                egui::Grid::new("create_torrent_source_grid")
                                    .num_columns(2)
                                    .min_col_width(88.0)
                                    .spacing([10.0, 6.0])
                                    .show(ui, |ui| {
                                        ui.label("Source path:");
                                        ui.horizontal_wrapped(|ui| {
                                            ui.add(
                                                egui::TextEdit::singleline(&mut dialog.source_path)
                                                    .hint_text("Choose a file or directory...")
                                                    .desired_width(
                                                        (ui.available_width() - 196.0 * scale)
                                                            .max(140.0),
                                                    ),
                                            );
                                            if ui.button("Add File").clicked() {
                                                if let Some(file) = rfd::FileDialog::new()
                                                    .set_title("Select File to Share")
                                                    .pick_file()
                                                {
                                                    dialog.source_path =
                                                        file.to_string_lossy().into_owned();
                                                    dialog.error_message = None;
                                                }
                                            }
                                            if ui.button("Add Directory").clicked() {
                                                if let Some(dir) = rfd::FileDialog::new()
                                                    .set_title("Select Directory to Share")
                                                    .pick_folder()
                                                {
                                                    dialog.source_path =
                                                        dir.to_string_lossy().into_owned();
                                                    dialog.error_message = None;
                                                }
                                            }
                                        });
                                        ui.end_row();

                                        ui.label("Ignore files:");
                                        ui.add(
                                            egui::TextEdit::singleline(&mut dialog.ignore_patterns)
                                                .hint_text(".DS_Store, Thumbs.db")
                                                .desired_width(f32::INFINITY),
                                        );
                                        ui.end_row();
                                    });
                            });

                            ui.add_space(8.0);

                            // Torrent Properties
                            theme::modal_group_frame(dark).show(ui, |ui| {
                                ui.set_width(ui.available_width());
                                theme::modal_section_title(ui, "Torrent Properties", dark);

                                ui.label("Trackers (one per line; blank line separates tiers):");
                                ui.add(
                                    egui::TextEdit::multiline(&mut dialog.trackers_text)
                                        .desired_rows(4)
                                        .desired_width(f32::INFINITY),
                                );
                                ui.add_space(6.0);

                                ui.label("Web Seeds (optional, one URL per line):");
                                ui.add(
                                    egui::TextEdit::multiline(&mut dialog.web_seeds_text)
                                        .desired_rows(2)
                                        .desired_width(f32::INFINITY),
                                );
                                ui.add_space(6.0);

                                egui::Grid::new("create_torrent_props_grid")
                                    .num_columns(2)
                                    .min_col_width(88.0)
                                    .spacing([10.0, 6.0])
                                    .show(ui, |ui| {
                                        ui.label("Comment:");
                                        ui.add(
                                            egui::TextEdit::singleline(&mut dialog.comment)
                                                .desired_width(f32::INFINITY),
                                        );
                                        ui.end_row();

                                        ui.label("Piece size:");
                                        egui::ComboBox::from_id_salt("create_torrent_piece_size")
                                            .width(150.0)
                                            .selected_text(format_piece_size_label(
                                                dialog.piece_length,
                                            ))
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

                            ui.add_space(8.0);

                            // Options
                            theme::modal_group_frame(dark).show(ui, |ui| {
                                ui.set_width(ui.available_width());
                                ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Wrap);
                                theme::modal_section_title(ui, "Options", dark);
                                ui.checkbox(
                                    &mut dialog.is_private,
                                    "Private torrent (disable DHT & PEX)",
                                );
                                ui.add_space(4.0);
                                egui::Grid::new("create_torrent_options_grid")
                                    .num_columns(2)
                                    .min_col_width(88.0)
                                    .spacing([10.0, 6.0])
                                    .show(ui, |ui| {
                                        ui.label("Source:");
                                        ui.add(
                                            egui::TextEdit::singleline(&mut dialog.source_tag)
                                                .hint_text("Optional private tracker source tag")
                                                .desired_width(f32::INFINITY),
                                        );
                                        ui.end_row();
                                    });
                                ui.add_space(4.0);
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
    if ctx.input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Escape)) {
        return Some(ExistingFilesAction::GoBack);
    }

    let mut action = None;
    let dark = ctx.style().visuals.dark_mode;

    let screen_rect = ctx.screen_rect();
    egui::Area::new(Id::new("existing_files_backdrop"))
        .order(egui::Order::Middle)
        .fixed_pos(screen_rect.min)
        .interactable(true)
        .show(ctx, |ui| {
            let (rect, _) = ui.allocate_exact_size(screen_rect.size(), Sense::click());
            ui.painter()
                .rect_filled(rect, 0.0, Color32::from_black_alpha(120));
        });

    egui::Window::new("Existing Files")
        .title_bar(false)
        .collapsible(false)
        .resizable(false)
        .fixed_size([460.0, 276.0])
        .anchor(egui::Align2::CENTER_CENTER, Vec2::ZERO)
        .order(egui::Order::Foreground)
        .show(ctx, |ui| {
            theme::modal_header_banner_colored(
                ui,
                theme::STATUS_CHECKING_FILL,
                "Local Files Already Exist",
                None,
            );
            ui.add_space(8.0);
            ui.label(
                "The following destination path(s) already exist on disk.                  Continuing will hash-check existing pieces to resume or seed.",
            );
            ui.add_space(8.0);

            theme::modal_group_frame(dark).show(ui, |ui| {
                ui.set_width(ui.available_width());
                egui::ScrollArea::vertical()
                    .id_salt("existing_files_scroll")
                    .max_height(136.0)
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        for path in existing_paths {
                            ui.add(
                                egui::Label::new(
                                    RichText::new(path.display().to_string())
                                        .monospace()
                                        .size(11.5),
                                )
                                .wrap(),
                            );
                        }
                    });
            });

            ui.add_space(10.0);
            ui.separator();
            ui.add_space(4.0);
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.spacing_mut().item_spacing.x = 6.0;
                if ui.add(theme::secondary_button("Go Back")).clicked() {
                    action = Some(ExistingFilesAction::GoBack);
                }
                if ui.add(theme::primary_button("Continue")).clicked() {
                    action = Some(ExistingFilesAction::Continue);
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
    let dark = ctx.style().visuals.dark_mode;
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

    egui::Window::new(&title)
        .id(Id::new("remove_confirm_window"))
        .title_bar(false)
        .order(egui::Order::Foreground)
        .anchor(egui::Align2::CENTER_CENTER, Vec2::ZERO)
        .collapsible(false)
        .resizable(false)
        .fixed_size(Vec2::new(420.0, 0.0))
        .show(ctx, |ui| {
            let banner_color = if dialog.delete_files {
                theme::STATUS_ERROR_FILL
            } else {
                ACCENT_BLUE
            };
            theme::modal_header_banner_colored(ui, banner_color, &title, None);
            ui.add_space(8.0);

            if count == 1 {
                let name = &dialog.items[0].1;
                ui.label("Are you sure you want to remove this torrent?");
                ui.add_space(4.0);
                theme::modal_group_frame(dark).show(ui, |ui| {
                    ui.set_width(ui.available_width());
                    ui.add(egui::Label::new(RichText::new(name).strong()).wrap());
                });
            } else {
                ui.label(format!(
                    "Are you sure you want to remove {count} selected torrents?"
                ));
                ui.add_space(6.0);
                theme::modal_group_frame(dark).show(ui, |ui| {
                    ui.set_width(ui.available_width());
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
                    .color(theme::STATUS_ERROR_FILL),
                );
            }

            ui.add_space(10.0);
            ui.separator();
            ui.add_space(4.0);
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.spacing_mut().item_spacing.x = 6.0;
                if ui.add(theme::secondary_button("Cancel")).clicked() {
                    action = Some(RemoveConfirmAction::Cancel);
                }
                let remove_btn = if dialog.delete_files {
                    theme::danger_button("Remove")
                } else {
                    theme::primary_button("Remove")
                };
                if ui.add(remove_btn).clicked() {
                    action = Some(RemoveConfirmAction::Confirm {
                        items: dialog.items.iter().map(|(h, _)| *h).collect(),
                        delete_files: dialog.delete_files,
                    });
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

    #[test]
    fn detects_streamable_media_paths_and_primary_media_file() {
        use bt_core::FileSnapshot;

        for ok in [
            "movie.mp4",
            "Shows/S01E01.MKV",
            "clip.webm",
            "old.avi",
            "camera.mov",
            "video.m4v",
            "song.mp3",
            "lossless.FLAC",
            "audio.ogg",
            "sound.wav",
            "track.aac",
        ] {
            assert!(is_streamable_media_path(ok), "expected streamable: {ok}");
        }
        for bad in [
            "README.txt",
            "archive.zip",
            "ubuntu.iso",
            "subtitles.srt",
            "noext",
        ] {
            assert!(
                !is_streamable_media_path(bad),
                "expected non-streamable: {bad}"
            );
        }

        let files = vec![
            FileSnapshot {
                path: "README.txt".to_owned(),
                size: 500_000_000,
                selected: true,
                priority: FilePriority::Normal,
            },
            FileSnapshot {
                path: "sample.mp4".to_owned(),
                size: 10_000_000,
                selected: true,
                priority: FilePriority::Normal,
            },
            FileSnapshot {
                path: "Feature/Main.mkv".to_owned(),
                size: 1_500_000_000,
                selected: true,
                priority: FilePriority::Normal,
            },
            FileSnapshot {
                path: "empty.mp4".to_owned(),
                size: 0,
                selected: true,
                priority: FilePriority::Normal,
            },
        ];
        assert_eq!(primary_media_file_index(&files), Some(2));
        assert_eq!(primary_media_file_index(&files[..1]), None);
    }

    #[test]
    fn files_sort_orders_all_columns_and_defaults_numeric_descending() {
        use bt_core::{Bitfield, FileSnapshot, TorrentPriority, TorrentStatus};

        let mut bf = Bitfield::new(4);
        bf.set_piece(0); // covers file 0 (1000B) + first 500B of file 1 (2000B)
        bf.set_piece(3); // covers file 2 (500B)

        let snap = TorrentSnapshot {
            info_hash: InfoHash::new([0x11; 20]),
            name: "bundle".to_owned(),
            save_dir: PathBuf::from("/tmp"),
            save_path: PathBuf::from("/tmp/bundle"),
            total_bytes: 3500,
            downloaded_bytes: 2000,
            uploaded_bytes: 0,
            remaining_bytes: 1500,
            download_rate_bps: 0,
            upload_rate_bps: 0,
            connected_peers: 0,
            seeds: 0,
            status: TorrentStatus::Downloading,
            progress: 0.5,
            priority: TorrentPriority::Normal,
            label: None,
            completed_pieces: 2,
            num_pieces: 4,
            piece_length: 1000,
            pieces: bf,
            elapsed_secs: 0,
            trackers: Vec::new(),
            peers: Vec::new(),
            files: vec![
                FileSnapshot {
                    path: "b_file.bin".to_owned(),
                    size: 1000,
                    selected: true,
                    priority: FilePriority::Normal,
                },
                FileSnapshot {
                    path: "a_file.bin".to_owned(),
                    size: 2000,
                    selected: false,
                    priority: FilePriority::Skip,
                },
                FileSnapshot {
                    path: "c_file.bin".to_owned(),
                    size: 500,
                    selected: true,
                    priority: FilePriority::High,
                },
            ],
            properties: TorrentProperties::default(),
            sequential_download: false,
            queue_position: 1,
            added_at: None,
            completed_at: None,
            streaming_file_index: None,
            stream_url: None,
        };

        let files = vec![
            (
                0usize,
                "b_file.bin".to_owned(),
                "b_file.bin".to_owned(),
                1000u64,
                0u64,
            ),
            (
                1usize,
                "a_file.bin".to_owned(),
                "a_file.bin".to_owned(),
                2000u64,
                1000u64,
            ),
            (
                2usize,
                "c_file.bin".to_owned(),
                "c_file.bin".to_owned(),
                500u64,
                3000u64,
            ),
        ];
        let prios = vec![FilePriority::Normal, FilePriority::Skip, FilePriority::High];

        assert_eq!(file_done_bytes(&snap, 0, 1000), 1000);
        assert_eq!(file_done_bytes(&snap, 1000, 2000), 0); // pieces 1,2 not set
        assert_eq!(file_done_bytes(&snap, 3000, 500), 500);

        let mut col = FilesSortColumn::Name;
        let mut asc = true;
        assert_eq!(
            sorted_file_indices(&snap, &files, &prios, col, asc),
            vec![1, 0, 2]
        );

        toggle_files_sort(&mut col, &mut asc, FilesSortColumn::Size);
        assert_eq!((col, asc), (FilesSortColumn::Size, false));
        assert_eq!(
            sorted_file_indices(&snap, &files, &prios, col, asc),
            vec![1, 0, 2]
        );

        toggle_files_sort(&mut col, &mut asc, FilesSortColumn::Size);
        assert_eq!((col, asc), (FilesSortColumn::Size, true));
        assert_eq!(
            sorted_file_indices(&snap, &files, &prios, col, asc),
            vec![2, 0, 1]
        );

        toggle_files_sort(&mut col, &mut asc, FilesSortColumn::Done);
        assert_eq!((col, asc), (FilesSortColumn::Done, false));
        assert_eq!(
            sorted_file_indices(&snap, &files, &prios, col, asc),
            vec![0, 2, 1]
        );

        toggle_files_sort(&mut col, &mut asc, FilesSortColumn::Progress);
        assert_eq!((col, asc), (FilesSortColumn::Progress, false));
        let prog_order = sorted_file_indices(&snap, &files, &prios, col, asc);
        assert_eq!(prog_order[2], 1); // 0% last

        toggle_files_sort(&mut col, &mut asc, FilesSortColumn::Priority);
        assert_eq!((col, asc), (FilesSortColumn::Priority, false));
        assert_eq!(
            sorted_file_indices(&snap, &files, &prios, col, asc),
            vec![2, 0, 1]
        );
    }

    #[test]
    fn transfer_history_period_labels_format_singular_plural_and_all_time() {
        assert_eq!(format_period_choice(TRANSFER_HISTORY_ALL_TIME), "All");
        assert_eq!(format_period_choice(1), "1 day");
        assert_eq!(format_period_choice(31), "31 days");
        assert_eq!(format_period_choice(365), "365 days");
        assert_eq!(format_period_choice(999), "365 days");

        assert_eq!(
            format_history_period_label(TRANSFER_HISTORY_ALL_TIME),
            "All time"
        );
        assert_eq!(format_history_period_label(1), "Last 1 day");
        assert_eq!(format_history_period_label(31), "Last 31 days");
        assert_eq!(format_history_period_label(365), "Last 365 days");
        assert_eq!(
            TRANSFER_HISTORY_PERIOD_CHOICES,
            &[1, 7, 14, 31, 90, 365, TRANSFER_HISTORY_ALL_TIME]
        );
    }

    #[test]
    fn bandwidth_cards_align_numeric_inputs_to_exact_same_column() {
        let ctx = egui::Context::default();
        theme::apply_style(&ctx, false, DEFAULT_UI_FONT_SIZE);
        let mut settings = EngineSettings::default();
        let mut left_xs: Vec<f32> = Vec::new();
        let mut raw = egui::RawInput {
            screen_rect: Some(egui::Rect::from_min_size(
                egui::Pos2::ZERO,
                Vec2::new(620.0, 500.0),
            )),
            ..Default::default()
        };

        // Run two frames so egui Grid caches stabilize.
        for _ in 0..2 {
            left_xs.clear();
            let _ = ctx.run(raw.clone(), |ctx| {
                egui::CentralPanel::default().show(ctx, |ui| {
                    let input_w = responsive_input_width(ui);
                    let card_inner_w = (ui.available_width() - 20.0).max(200.0);
                    let label_w = bandwidth_label_column_width(
                        ui,
                        card_inner_w,
                        input_w,
                        BANDWIDTH_GRID_SPACING_X,
                    );
                    assert!(label_w >= 200.0);

                    for (grid_id, lbl) in [
                        ("bw_test_up", "Maximum upload rate (kB/s): [0: unlimited]"),
                        ("bw_test_dn", "Maximum download rate (kB/s): [0: unlimited]"),
                        ("bw_test_cn", "Number of upload slots per torrent:"),
                    ] {
                        theme::modal_group_frame(false).show(ui, |ui| {
                            ui.set_width(ui.available_width());
                            egui::Grid::new(grid_id)
                                .num_columns(2)
                                .min_col_width(0.0)
                                .spacing([BANDWIDTH_GRID_SPACING_X, 6.0])
                                .show(ui, |ui| {
                                    let resp = fixed_grid_u64_row(
                                        ui,
                                        label_w,
                                        input_w,
                                        lbl,
                                        &mut settings.max_upload_kbps,
                                        true,
                                    );
                                    left_xs.push(resp.rect.left());
                                });
                        });
                    }
                });
            });
            raw.time = Some(0.1);
        }

        assert_eq!(left_xs.len(), 3);
        assert!(
            (left_xs[0] - left_xs[1]).abs() < 0.5,
            "upload vs download input x mismatch: {left_xs:?}"
        );
        assert!(
            (left_xs[0] - left_xs[2]).abs() < 0.5,
            "upload vs connections input x mismatch: {left_xs:?}"
        );
    }
}
