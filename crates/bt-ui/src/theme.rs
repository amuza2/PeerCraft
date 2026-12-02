//! Centralized UI palette, table styling, and polished desktop widget helpers for PeerCraft.

use egui::{
    Align, Align2, Color32, CornerRadius, Direction, FontId, Frame, Layout, Margin, Pos2, Rect,
    Response, RichText, Sense, Stroke, TextWrapMode, Ui, Vec2,
};

use crate::icons::{self, Icon};

/// Primary accent blue for active selections, modal header banners, and primary buttons (`#0078D7`).
pub const SELECTION_BG: Color32 = Color32::from_rgb(0, 120, 215);
/// Secondary / hover accent blue (`#1976D2`).
pub const ACCENT_BLUE_ALT: Color32 = Color32::from_rgb(25, 118, 210);
/// Crisp pure white foreground text on accent-blue surfaces (`#FFFFFF`).
pub const SELECTION_FG: Color32 = Color32::WHITE;

/// Light-mode table hover highlight (`#E8F3FC`).
pub const TABLE_HOVER_LIGHT: Color32 = Color32::from_rgb(232, 243, 252);
/// Dark-mode table hover highlight.
pub const TABLE_HOVER_DARK: Color32 = Color32::from_rgb(38, 54, 72);

/// Light-mode even row background (`#FFFFFF`).
pub const TABLE_ROW_EVEN_LIGHT: Color32 = Color32::WHITE;
/// Light-mode odd row zebra stripe (`#F7F9FB`).
pub const TABLE_ROW_ODD_LIGHT: Color32 = Color32::from_rgb(247, 249, 251);
/// Dark-mode even row background (`#1C1E22`).
pub const TABLE_ROW_EVEN_DARK: Color32 = Color32::from_rgb(28, 30, 34);
/// Dark-mode odd row zebra stripe (`#22262C`).
pub const TABLE_ROW_ODD_DARK: Color32 = Color32::from_rgb(34, 38, 44);

/// Semantic status progress bar colors.
pub const STATUS_SEEDING_FILL: Color32 = Color32::from_rgb(124, 179, 66); // #7CB342
pub const STATUS_FINISHED_FILL: Color32 = Color32::from_rgb(104, 159, 56); // #689F38
pub const STATUS_DOWNLOAD_FILL: Color32 = Color32::from_rgb(2, 136, 209); // #0288D1
pub const STATUS_DOWNLOAD_ACCENT: Color32 = Color32::from_rgb(41, 182, 246); // #29B6F6
pub const STATUS_DOWNLOAD_TRACK: Color32 = Color32::from_rgb(228, 232, 238);
pub const STATUS_DOWNLOAD_TRACK_DARK: Color32 = Color32::from_rgb(43, 50, 60);
pub const STATUS_DOWNLOAD_TEXT_DARK: Color32 = Color32::from_rgb(30, 36, 44);
pub const STATUS_INACTIVE_TRACK_LIGHT: Color32 = Color32::from_rgb(226, 230, 236);
pub const STATUS_INACTIVE_TRACK_DARK: Color32 = Color32::from_rgb(46, 52, 62);
pub const STATUS_INACTIVE_FILL: Color32 = Color32::from_rgb(154, 163, 176);
pub const STATUS_INACTIVE_PROGRESS_FILL: Color32 = Color32::from_rgb(126, 136, 150);
pub const STATUS_CHECKING_FILL: Color32 = Color32::from_rgb(230, 153, 26); // Amber
pub const STATUS_ERROR_FILL: Color32 = Color32::from_rgb(211, 47, 47); // #D32F2F

/// Sidebar & detail tab styling.
pub const SIDEBAR_ACTIVE_BG_LIGHT: Color32 = SELECTION_BG;
pub const SIDEBAR_ACTIVE_FG_LIGHT: Color32 = SELECTION_FG;
pub const SIDEBAR_ACTIVE_BAR_LIGHT: Color32 = ACCENT_BLUE_ALT;
pub const SIDEBAR_HOVER_LIGHT: Color32 = Color32::from_rgb(232, 240, 249);

pub const SIDEBAR_ACTIVE_BG_DARK: Color32 = SELECTION_BG;
pub const SIDEBAR_ACTIVE_FG_DARK: Color32 = SELECTION_FG;
pub const SIDEBAR_ACTIVE_BAR_DARK: Color32 = STATUS_DOWNLOAD_ACCENT;
pub const SIDEBAR_HOVER_DARK: Color32 = Color32::from_rgb(42, 47, 56);

/// Consistent horizontal cell padding in tables (`8px`).
pub const CELL_PAD_X: f32 = 8.0;

/// Panel background fill for secondary chrome and dialog canvas.
pub const fn panel_bg(dark: bool) -> Color32 {
    if dark {
        Color32::from_rgb(30, 33, 38)
    } else {
        Color32::from_rgb(243, 245, 248)
    }
}

/// Flat chrome fill for menu bar, toolbar, tab strip backdrop, and status bar.
pub const fn chrome_bg(dark: bool) -> Color32 {
    if dark {
        Color32::from_rgb(35, 39, 46)
    } else {
        Color32::from_rgb(240, 242, 245)
    }
}

/// Primary content surface fill (tables, sidebar list pane, active inspector pane, text inputs).
pub const fn surface_bg(dark: bool) -> Color32 {
    table_row_even(dark)
}

/// Subtle elevated group card fill inside modals and preferences pages.
pub const fn group_bg(dark: bool) -> Color32 {
    if dark {
        Color32::from_rgb(36, 40, 48)
    } else {
        Color32::from_rgb(250, 251, 253)
    }
}

/// Crisp `1px` hairline border color across panels, splitters, tables, and inputs.
pub const fn hairline_color(dark: bool) -> Color32 {
    if dark {
        Color32::from_rgb(56, 61, 71)
    } else {
        Color32::from_rgb(208, 214, 222)
    }
}

/// Crisp `1px` hairline stroke.
pub fn hairline_stroke(dark: bool) -> Stroke {
    Stroke::new(1.0_f32, hairline_color(dark))
}

/// Builds PeerCraft's global [`egui::Visuals`] with crisp `1px` hairline borders,
/// subtle `2-4px` widget rounding, and high-contrast `#0078D7` selection colors.
pub fn build_visuals(dark: bool) -> egui::Visuals {
    let mut visuals = if dark {
        egui::Visuals::dark()
    } else {
        egui::Visuals::light()
    };

    let border = hairline_color(dark);
    let hover_border = if dark {
        Color32::from_rgb(86, 130, 178)
    } else {
        Color32::from_rgb(148, 178, 210)
    };
    let widget_radius = CornerRadius::same(3);

    visuals.panel_fill = panel_bg(dark);
    visuals.window_fill = panel_bg(dark);
    visuals.extreme_bg_color = surface_bg(dark);
    visuals.faint_bg_color = table_row_odd(dark);

    visuals.window_corner_radius = CornerRadius::same(4);
    visuals.window_stroke = Stroke::new(1.0_f32, border);
    visuals.menu_corner_radius = CornerRadius::same(3);

    visuals.selection.bg_fill = SELECTION_BG;
    visuals.selection.stroke = Stroke::new(1.0_f32, SELECTION_FG);

    visuals.widgets.noninteractive.corner_radius = widget_radius;
    visuals.widgets.noninteractive.bg_stroke = Stroke::new(1.0_f32, border);

    visuals.widgets.inactive.corner_radius = widget_radius;
    visuals.widgets.inactive.bg_stroke = Stroke::new(1.0_f32, border);
    visuals.widgets.inactive.weak_bg_fill = if dark {
        Color32::from_rgb(44, 49, 58)
    } else {
        Color32::from_rgb(236, 239, 244)
    };
    visuals.widgets.inactive.bg_fill = if dark {
        Color32::from_rgb(48, 54, 64)
    } else {
        Color32::from_rgb(232, 236, 241)
    };

    visuals.widgets.hovered.corner_radius = widget_radius;
    visuals.widgets.hovered.bg_stroke = Stroke::new(1.0_f32, hover_border);
    visuals.widgets.hovered.weak_bg_fill = if dark {
        Color32::from_rgb(54, 62, 74)
    } else {
        Color32::from_rgb(224, 234, 246)
    };
    visuals.widgets.hovered.bg_fill = if dark {
        Color32::from_rgb(58, 66, 78)
    } else {
        Color32::from_rgb(218, 230, 245)
    };

    visuals.widgets.active.corner_radius = widget_radius;
    visuals.widgets.active.bg_stroke = Stroke::new(1.0_f32, SELECTION_BG);

    visuals.widgets.open.corner_radius = widget_radius;
    visuals.widgets.open.bg_stroke = Stroke::new(1.0_f32, hover_border);

    visuals
}

/// Applies PeerCraft's full desktop theme (`Visuals` + compact high-density `Spacing`).
pub fn apply_style(ctx: &egui::Context, dark: bool) {
    let mut style = (*ctx.style()).clone();
    style.visuals = build_visuals(dark);
    style.spacing.item_spacing = Vec2::new(6.0, 4.0);
    style.spacing.button_padding = Vec2::new(8.0, 3.0);
    style.spacing.interact_size.y = 20.0;
    style.spacing.window_margin = Margin::same(10);
    ctx.set_style(style);
}

/// Returns the even-row base surface color for tables.
pub const fn table_row_even(dark: bool) -> Color32 {
    if dark {
        TABLE_ROW_EVEN_DARK
    } else {
        TABLE_ROW_EVEN_LIGHT
    }
}

/// Returns the odd-row zebra stripe color for tables.
pub const fn table_row_odd(dark: bool) -> Color32 {
    if dark {
        TABLE_ROW_ODD_DARK
    } else {
        TABLE_ROW_ODD_LIGHT
    }
}

/// Returns the hover highlight background for unselected table rows.
pub const fn table_hover_bg(dark: bool) -> Color32 {
    if dark {
        TABLE_HOVER_DARK
    } else {
        TABLE_HOVER_LIGHT
    }
}

/// Returns the subtle column divider color for headers / `#` divider.
pub const fn table_divider_color(dark: bool) -> Color32 {
    hairline_color(dark)
}

/// Configures scoped `egui::Visuals` for a `TableBuilder` so selected rows render
/// `#0078D7` background + `#FFFFFF` text, unselected hovered rows get crisp light/dark blue tint,
/// and alternating rows use `#FFFFFF` / `#F7F9FB` (with dark-mode equivalents).
pub fn configure_table_visuals(ui: &mut Ui, dark: bool) {
    let visuals = ui.visuals_mut();
    visuals.widgets.noninteractive.bg_stroke = Stroke::NONE;
    visuals.selection.bg_fill = SELECTION_BG;
    visuals.selection.stroke = Stroke::new(1.0_f32, SELECTION_FG);
    visuals.faint_bg_color = table_row_odd(dark);
    visuals.widgets.hovered.bg_fill = table_hover_bg(dark);
    visuals.panel_fill = table_row_even(dark);
    visuals.extreme_bg_color = table_row_even(dark);
}

/// Returns a clean surface [`Frame`] backing a table with even-row fill (`#FFFFFF` in light mode).
pub fn table_surface_frame(dark: bool) -> Frame {
    Frame::NONE
        .fill(table_row_even(dark))
        .corner_radius(CornerRadius::ZERO)
        .inner_margin(Margin::ZERO)
}

/// Flat panel frame (`0px` rounding) for top menu bar and toolbar chrome.
pub fn chrome_bar_frame(dark: bool) -> Frame {
    Frame::NONE
        .fill(chrome_bg(dark))
        .corner_radius(CornerRadius::ZERO)
        .inner_margin(Margin::symmetric(6, 2))
}

/// Flat panel frame (`0px` rounding) for the left sidebar.
pub fn sidebar_panel_frame(dark: bool) -> Frame {
    Frame::NONE
        .fill(panel_bg(dark))
        .corner_radius(CornerRadius::ZERO)
        .inner_margin(Margin::symmetric(6, 4))
}

/// Flat panel frame (`0px` rounding) for the bottom status bar.
pub fn status_bar_frame(dark: bool) -> Frame {
    Frame::NONE
        .fill(chrome_bg(dark))
        .corner_radius(CornerRadius::ZERO)
        .inner_margin(Margin::symmetric(8, 2))
}

/// Flat panel frame (`0px` rounding) for the bottom inspector pane.
pub fn detail_panel_frame(dark: bool) -> Frame {
    Frame::NONE
        .fill(surface_bg(dark))
        .corner_radius(CornerRadius::ZERO)
        .inner_margin(Margin::ZERO)
}

/// Paints a crisp `1px` horizontal hairline at the bottom edge of a panel or bar.
pub fn paint_bottom_hairline(ui: &Ui, dark: bool) {
    let rect = ui.max_rect();
    ui.painter()
        .hline(rect.x_range(), rect.bottom(), hairline_stroke(dark));
}

/// Paints a crisp `1px` horizontal hairline at the top edge of a panel or bar.
pub fn paint_top_hairline(ui: &Ui, dark: bool) {
    let rect = ui.max_rect();
    ui.painter()
        .hline(rect.x_range(), rect.top(), hairline_stroke(dark));
}

/// Paints a crisp `1px` vertical hairline at the right edge of a panel (e.g. sidebar splitter).
pub fn paint_right_hairline(ui: &Ui, dark: bool) {
    let rect = ui.max_rect();
    ui.painter()
        .vline(rect.right(), rect.y_range(), hairline_stroke(dark));
}

/// Renders a crisp `1px` vertical group separator inside the flat toolbar.
pub fn toolbar_divider(ui: &mut Ui, dark: bool) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(7.0, 18.0), Sense::hover());
    ui.painter().vline(
        rect.center().x,
        rect.min.y + 1.0..=rect.max.y - 1.0,
        hairline_stroke(dark),
    );
}

/// Resolves foreground text color for a table cell, forcing `#FFFFFF` when selected.
pub fn cell_text_color(ui: &Ui, is_selected: bool) -> Color32 {
    if is_selected {
        SELECTION_FG
    } else {
        ui.visuals().text_color()
    }
}

/// Renders a left-aligned table cell with `8px` horizontal padding and ellipsis truncation.
pub fn table_cell_left(ui: &mut Ui, text: &str, is_selected: bool) -> Response {
    let color = cell_text_color(ui, is_selected);
    let inner_w = (ui.available_width() - 2.0 * CELL_PAD_X).max(0.0);
    ui.horizontal(|ui| {
        ui.spacing_mut().item_spacing.x = 0.0;
        ui.add_space(CELL_PAD_X);
        ui.allocate_ui_with_layout(
            Vec2::new(inner_w, ui.available_height()),
            Layout::left_to_right(Align::Center),
            |ui| {
                ui.add(
                    egui::Label::new(RichText::new(text).color(color))
                        .selectable(false)
                        .wrap_mode(TextWrapMode::Truncate),
                )
            },
        )
        .inner
    })
    .inner
}

/// Renders a right-aligned tabular/monospaced numeric table cell with `8px` horizontal padding.
pub fn table_cell_right(ui: &mut Ui, text: &str, is_selected: bool) {
    let color = cell_text_color(ui, is_selected);
    let inner_w = (ui.available_width() - 2.0 * CELL_PAD_X).max(0.0);
    ui.horizontal(|ui| {
        ui.spacing_mut().item_spacing.x = 0.0;
        ui.add_space(CELL_PAD_X);
        ui.allocate_ui_with_layout(
            Vec2::new(inner_w, ui.available_height()),
            Layout::right_to_left(Align::Center),
            |ui| {
                ui.add(
                    egui::Label::new(RichText::new(text).monospace().size(11.5).color(color))
                        .selectable(false)
                        .wrap_mode(TextWrapMode::Truncate),
                );
            },
        );
    });
}

/// Renders a horizontally centered tabular/monospaced table cell (e.g. `#` queue index).
pub fn table_cell_center(ui: &mut Ui, text: &str, is_selected: bool) {
    let color = cell_text_color(ui, is_selected);
    ui.with_layout(
        Layout::centered_and_justified(Direction::LeftToRight),
        |ui| {
            ui.add(
                egui::Label::new(RichText::new(text).monospace().size(11.5).color(color))
                    .selectable(false)
                    .wrap_mode(TextWrapMode::Truncate),
            );
        },
    );
}

/// Renders a compact left-sidebar filter row with count badge and crisp `#0078D7` active highlight.
pub fn sidebar_filter_item(
    ui: &mut Ui,
    icon: Icon,
    label: &str,
    count: usize,
    selected: bool,
    dark: bool,
) -> Response {
    let width = ui.available_width().max(80.0);
    let height = 23.0;
    let (rect, response) = ui.allocate_exact_size(Vec2::new(width, height), Sense::click());
    let painter = ui.painter();

    let (active_bg, active_fg, hover_bg) = if dark {
        (
            SIDEBAR_ACTIVE_BG_DARK,
            SIDEBAR_ACTIVE_FG_DARK,
            SIDEBAR_HOVER_DARK,
        )
    } else {
        (
            SIDEBAR_ACTIVE_BG_LIGHT,
            SIDEBAR_ACTIVE_FG_LIGHT,
            SIDEBAR_HOVER_LIGHT,
        )
    };

    if selected {
        painter.rect_filled(rect, CornerRadius::same(3), active_bg);
    } else if response.hovered() {
        painter.rect_filled(rect, CornerRadius::same(3), hover_bg);
    }

    let icon_rect = Rect::from_center_size(
        Pos2::new(rect.min.x + 13.0, rect.center().y),
        Vec2::splat(12.5),
    );
    let icon_color = if selected {
        active_fg
    } else {
        sidebar_icon_color(icon, ui.visuals().text_color())
    };
    icons::paint_icon(painter, icon_rect, icon, icon_color);

    // Compact tabular count badge on the right edge
    let count_text = count.to_string();
    let count_font = FontId::monospace(10.5);
    let count_color = if selected {
        Color32::WHITE
    } else {
        ui.visuals().weak_text_color()
    };
    let count_galley = painter.layout_no_wrap(count_text, count_font, count_color);
    let badge_pad_x = 5.0;
    let badge_w = (count_galley.size().x + badge_pad_x * 2.0).max(18.0);
    let badge_h = 15.0;
    let badge_rect = Rect::from_min_size(
        Pos2::new(rect.max.x - 5.0 - badge_w, rect.center().y - badge_h * 0.5),
        Vec2::new(badge_w, badge_h),
    );
    let badge_bg = if selected {
        Color32::from_rgba_unmultiplied(255, 255, 255, 42)
    } else if dark {
        Color32::from_rgb(44, 49, 58)
    } else {
        Color32::from_rgb(228, 233, 240)
    };
    painter.rect_filled(badge_rect, CornerRadius::same(3), badge_bg);
    let count_pos = Pos2::new(
        badge_rect.center().x - count_galley.size().x * 0.5,
        badge_rect.center().y - count_galley.size().y * 0.5,
    );

    let label_x = rect.min.x + 25.0;
    let label_max_x = (badge_rect.min.x - 6.0).max(label_x);
    let label_clip = Rect::from_min_max(
        Pos2::new(label_x, rect.min.y),
        Pos2::new(label_max_x, rect.max.y),
    )
    .intersect(painter.clip_rect());

    let text_color = if selected {
        active_fg
    } else {
        ui.visuals().text_color()
    };
    let label_font = FontId::proportional(12.0);
    let label_galley = painter.layout_no_wrap(label.to_owned(), label_font.clone(), text_color);
    let label_pos = Pos2::new(label_x, rect.center().y - label_galley.size().y * 0.5);
    let clipped_painter = painter.with_clip_rect(label_clip);
    clipped_painter.galley(label_pos, label_galley, text_color);
    if selected {
        let bold_galley = painter.layout_no_wrap(label.to_owned(), label_font, text_color);
        clipped_painter.galley(
            Pos2::new(label_pos.x + 0.45, label_pos.y),
            bold_galley,
            text_color,
        );
    }

    painter.galley(count_pos, count_galley, count_color);
    response
}

fn sidebar_icon_color(icon: Icon, default: Color32) -> Color32 {
    match icon {
        Icon::CatCompleted => STATUS_FINISHED_FILL,
        Icon::CatDownloading => SELECTION_BG,
        Icon::CatSeeding => STATUS_SEEDING_FILL,
        _ => default,
    }
}

/// Renders a classic desktop bottom inspector tab whose active state merges seamlessly
/// into the content surface below with a crisp `1px` hairline border and `2px` top accent.
pub fn detail_tab_button(
    ui: &mut Ui,
    icon: Icon,
    label: &str,
    active: bool,
    dark: bool,
) -> Response {
    let font = FontId::proportional(12.0);
    let text_color = if active {
        ui.visuals().strong_text_color()
    } else {
        ui.visuals().text_color()
    };
    let text_galley = ui
        .painter()
        .layout_no_wrap(label.to_owned(), font.clone(), text_color);

    let pad_x = 10.0;
    let icon_size = 12.5;
    let gap = 5.0;
    let width = pad_x + icon_size + gap + text_galley.size().x + pad_x;
    let height = 25.0;
    let (rect, response) = ui.allocate_exact_size(Vec2::new(width, height), Sense::click());
    let painter = ui.painter();

    let tab_rounding = CornerRadius {
        nw: 3,
        ne: 3,
        sw: 0,
        se: 0,
    };
    let hover_bg = if dark {
        SIDEBAR_HOVER_DARK
    } else {
        SIDEBAR_HOVER_LIGHT
    };
    let border_stroke = hairline_stroke(dark);

    if active {
        let connected = Rect::from_min_max(rect.min, Pos2::new(rect.max.x, rect.max.y + 1.0));
        painter.rect_filled(connected, tab_rounding, surface_bg(dark));
        // Crisp 1px top/left/right hairline border, leaving bottom open into the pane.
        painter.vline(rect.min.x, rect.min.y..=rect.max.y, border_stroke);
        painter.vline(rect.max.x, rect.min.y..=rect.max.y, border_stroke);
        painter.hline(rect.min.x..=rect.max.x, rect.min.y, border_stroke);
        // Subtle 2px top accent bar in primary blue.
        let accent_rect = Rect::from_min_max(
            Pos2::new(rect.min.x + 1.0, rect.min.y),
            Pos2::new(rect.max.x - 1.0, rect.min.y + 2.0),
        );
        painter.rect_filled(accent_rect, CornerRadius::ZERO, SELECTION_BG);
    } else if response.hovered() {
        painter.rect_filled(rect, tab_rounding, hover_bg);
    }

    let icon_rect = Rect::from_center_size(
        Pos2::new(rect.min.x + pad_x + icon_size * 0.5, rect.center().y),
        Vec2::splat(icon_size),
    );
    let icon_color = if active || matches!(icon, Icon::TabInfo) {
        SELECTION_BG
    } else {
        ui.visuals().text_color()
    };
    icons::paint_icon(painter, icon_rect, icon, icon_color);

    let text_pos = Pos2::new(
        icon_rect.max.x + gap,
        rect.center().y - text_galley.size().y * 0.5,
    );
    painter.galley(text_pos, text_galley, text_color);
    if active {
        let bold_galley = painter.layout_no_wrap(label.to_owned(), font, text_color);
        painter.galley(
            Pos2::new(text_pos.x + 0.4, text_pos.y),
            bold_galley,
            text_color,
        );
    }

    response
}

/// Paints the `1px` bottom baseline beneath the inspector tab strip, breaking cleanly
/// under the active tab so the active tab connects directly to the inspector pane.
pub fn paint_tab_strip_baseline(
    ui: &Ui,
    strip_rect: Rect,
    active_tab_rect: Option<Rect>,
    dark: bool,
) {
    let y = strip_rect.max.y;
    let stroke = hairline_stroke(dark);
    let painter = ui.painter();
    match active_tab_rect {
        Some(active) => {
            if active.min.x > strip_rect.min.x {
                painter.hline(strip_rect.min.x..=active.min.x, y, stroke);
            }
            if active.max.x < strip_rect.max.x {
                painter.hline(active.max.x..=strip_rect.max.x, y, stroke);
            }
        }
        None => {
            painter.hline(strip_rect.min.x..=strip_rect.max.x, y, stroke);
        }
    }
}

/// Renders a bold inspector section header (`Transfer`, `Torrent`) with a thin `1px` rule.
pub fn inspector_section_header(ui: &mut Ui, title: &str, dark: bool) {
    ui.horizontal(|ui| {
        ui.label(
            RichText::new(title)
                .strong()
                .size(12.0)
                .color(ui.visuals().strong_text_color()),
        );
        let avail = ui.available_width().max(8.0);
        let (rect, _) = ui.allocate_exact_size(Vec2::new(avail, 14.0), Sense::hover());
        ui.painter().hline(
            rect.min.x..=rect.max.x,
            rect.center().y,
            hairline_stroke(dark),
        );
    });
}

/// Renders a subtle `|` vertical divider inside the bottom status bar.
pub fn status_bar_divider(ui: &mut Ui, dark: bool) {
    let (rect, _) = ui.allocate_exact_size(Vec2::new(11.0, 14.0), Sense::hover());
    ui.painter()
        .vline(rect.center().x, rect.y_range(), hairline_stroke(dark));
}

/// Paints a subtle horizontal divider stroke below table headers.
pub fn paint_header_bottom_border(ui: &Ui, rect: Rect, dark: bool) {
    ui.painter().hline(
        rect.x_range(),
        rect.bottom(),
        Stroke::new(1.0_f32, table_divider_color(dark)),
    );
}

/// Full-width primary accent blue modal header banner with optional subtitle.
pub fn modal_header_banner(ui: &mut Ui, title: &str, subtitle: Option<&str>) {
    modal_header_banner_colored(ui, SELECTION_BG, title, subtitle);
}

/// Full-width colored modal header banner (e.g. primary blue, warning amber, or danger red).
pub fn modal_header_banner_colored(
    ui: &mut Ui,
    fill: Color32,
    title: &str,
    subtitle: Option<&str>,
) {
    Frame::NONE
        .fill(fill)
        .corner_radius(CornerRadius::same(2))
        .inner_margin(Margin::symmetric(10, 6))
        .show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.horizontal(|ui| {
                ui.label(
                    RichText::new(title)
                        .color(Color32::WHITE)
                        .strong()
                        .size(14.0),
                );
                if let Some(sub) = subtitle {
                    ui.add_space(6.0);
                    ui.add(
                        egui::Label::new(
                            RichText::new(sub)
                                .color(Color32::from_rgba_unmultiplied(255, 255, 255, 210))
                                .size(11.5),
                        )
                        .wrap_mode(TextWrapMode::Truncate),
                    );
                }
            });
        });
}

/// Crisp `1px`-bordered group card frame for Preferences pages and modal sections.
pub fn modal_group_frame(dark: bool) -> Frame {
    Frame::NONE
        .fill(group_bg(dark))
        .stroke(hairline_stroke(dark))
        .corner_radius(CornerRadius::same(3))
        .inner_margin(Margin::same(10))
}

/// Bold section title with thin `1px` hairline rule inside a modal group card.
pub fn modal_section_title(ui: &mut Ui, title: &str, dark: bool) {
    ui.label(
        RichText::new(title)
            .strong()
            .size(12.5)
            .color(ui.visuals().strong_text_color()),
    );
    let (rect, _) = ui.allocate_exact_size(Vec2::new(ui.available_width(), 5.0), Sense::hover());
    ui.painter().hline(
        rect.min.x..=rect.max.x,
        rect.center().y,
        hairline_stroke(dark),
    );
    ui.add_space(4.0);
}

/// Crisp `0px`-rounded modal footer panel frame with `1px` top hairline border.
pub fn modal_footer_frame(dark: bool) -> Frame {
    Frame::NONE
        .fill(chrome_bg(dark))
        .corner_radius(CornerRadius::ZERO)
        .inner_margin(Margin::symmetric(10, 6))
}

/// Primary accent-blue action button (`OK`, `Add`, `Save`, `Create`, `Next...`, `Continue`).
pub fn primary_button(label: &str) -> egui::Button<'_> {
    egui::Button::new(RichText::new(label).color(Color32::WHITE).strong())
        .fill(SELECTION_BG)
        .stroke(Stroke::new(1.0_f32, ACCENT_BLUE_ALT))
        .corner_radius(CornerRadius::same(3))
        .min_size(Vec2::new(76.0, 24.0))
}

/// Secondary neutral action button (`Cancel`, `Apply`, `Close`, `Go Back`).
pub fn secondary_button(label: &str) -> egui::Button<'_> {
    egui::Button::new(label)
        .corner_radius(CornerRadius::same(3))
        .min_size(Vec2::new(76.0, 24.0))
}

/// Destructive red action button (e.g., `Remove` with file deletion checked).
pub fn danger_button(label: &str) -> egui::Button<'_> {
    egui::Button::new(RichText::new(label).color(Color32::WHITE).strong())
        .fill(STATUS_ERROR_FILL)
        .stroke(Stroke::new(1.0_f32, Color32::from_rgb(180, 35, 35)))
        .corner_radius(CornerRadius::same(3))
        .min_size(Vec2::new(76.0, 24.0))
}

/// Helper to align centered dual-color text across a split fill/track rect.
pub fn paint_split_centered_text(
    painter: &egui::Painter,
    pill_rect: Rect,
    fill_x: f32,
    text: &str,
    font: FontId,
    filled_text_color: Color32,
    unfilled_text_color: Color32,
) {
    let base_clip = painter.clip_rect();
    let clamped_x = fill_x.clamp(pill_rect.min.x, pill_rect.max.x);

    if clamped_x > pill_rect.min.x {
        let left_clip = Rect::from_min_max(pill_rect.min, Pos2::new(clamped_x, pill_rect.max.y))
            .intersect(base_clip);
        painter.with_clip_rect(left_clip).text(
            pill_rect.center(),
            Align2::CENTER_CENTER,
            text,
            font.clone(),
            filled_text_color,
        );
    }

    if clamped_x < pill_rect.max.x {
        let right_clip = Rect::from_min_max(Pos2::new(clamped_x, pill_rect.min.y), pill_rect.max)
            .intersect(base_clip);
        painter.with_clip_rect(right_clip).text(
            pill_rect.center(),
            Align2::CENTER_CENTER,
            text,
            font,
            unfilled_text_color,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selection_and_table_palette_use_high_contrast_colors() {
        let light = build_visuals(false);
        assert_eq!(light.selection.bg_fill, Color32::from_rgb(0, 120, 215));
        assert_eq!(light.selection.stroke.color, Color32::WHITE);
        assert_eq!(light.faint_bg_color, TABLE_ROW_ODD_LIGHT);
        assert_eq!(table_row_even(false), Color32::WHITE);
        assert_eq!(table_hover_bg(false), TABLE_HOVER_LIGHT);
        assert_eq!(light.window_stroke, hairline_stroke(false));
        assert_eq!(light.widgets.inactive.corner_radius, CornerRadius::same(3));

        let dark = build_visuals(true);
        assert_eq!(dark.selection.bg_fill, Color32::from_rgb(0, 120, 215));
        assert_eq!(dark.selection.stroke.color, Color32::WHITE);
        assert_eq!(dark.faint_bg_color, TABLE_ROW_ODD_DARK);
        assert_eq!(dark.window_stroke, hairline_stroke(true));
        assert_eq!(dark.widgets.inactive.corner_radius, CornerRadius::same(3));
    }
}
