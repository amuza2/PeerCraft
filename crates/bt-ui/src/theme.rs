//! Centralized UI palette, table styling, and polished desktop widget helpers for PeerCraft.

use egui::{
    Align, Align2, Color32, CornerRadius, Direction, FontId, Frame, Layout, Margin, Pos2, Rect,
    Response, RichText, Sense, Stroke, TextWrapMode, Ui, Vec2,
};

use crate::icons::{self, Icon};

/// Accent blue fill for selected table rows (`#1E88E5`).
pub const SELECTION_BG: Color32 = Color32::from_rgb(30, 136, 229);
/// Crisp pure white foreground text on selected table rows (`#FFFFFF`).
pub const SELECTION_FG: Color32 = Color32::WHITE;

/// Light-mode table hover highlight (`#E8F2FC`).
pub const TABLE_HOVER_LIGHT: Color32 = Color32::from_rgb(232, 242, 252);
/// Dark-mode table hover highlight.
pub const TABLE_HOVER_DARK: Color32 = Color32::from_rgb(42, 58, 76);

/// Light-mode even row background (`#FFFFFF`).
pub const TABLE_ROW_EVEN_LIGHT: Color32 = Color32::WHITE;
/// Light-mode odd row zebra stripe (`#F8F9FB`).
pub const TABLE_ROW_ODD_LIGHT: Color32 = Color32::from_rgb(248, 249, 251);
/// Dark-mode even row background.
pub const TABLE_ROW_EVEN_DARK: Color32 = Color32::from_rgb(28, 30, 34);
/// Dark-mode odd row zebra stripe.
pub const TABLE_ROW_ODD_DARK: Color32 = Color32::from_rgb(34, 37, 42);

/// Status progress pill colors.
pub const STATUS_SEEDING_FILL: Color32 = Color32::from_rgb(104, 176, 48);
pub const STATUS_DOWNLOAD_TRACK: Color32 = Color32::from_rgb(230, 233, 238);
pub const STATUS_DOWNLOAD_FILL: Color32 = Color32::from_rgb(59, 153, 252);
pub const STATUS_DOWNLOAD_TEXT_DARK: Color32 = Color32::from_rgb(30, 36, 44);
pub const STATUS_INACTIVE_FILL: Color32 = Color32::from_rgb(158, 167, 179);
pub const STATUS_INACTIVE_PROGRESS_FILL: Color32 = Color32::from_rgb(132, 142, 156);
pub const STATUS_ERROR_FILL: Color32 = Color32::from_rgb(211, 67, 67);

/// Sidebar & detail tab active styling.
pub const SIDEBAR_ACTIVE_BG_LIGHT: Color32 = Color32::from_rgb(225, 238, 252);
pub const SIDEBAR_ACTIVE_FG_LIGHT: Color32 = Color32::from_rgb(21, 101, 192);
pub const SIDEBAR_ACTIVE_BAR_LIGHT: Color32 = Color32::from_rgb(30, 136, 229);
pub const SIDEBAR_HOVER_LIGHT: Color32 = Color32::from_rgb(238, 243, 249);

pub const SIDEBAR_ACTIVE_BG_DARK: Color32 = Color32::from_rgb(33, 55, 82);
pub const SIDEBAR_ACTIVE_FG_DARK: Color32 = Color32::from_rgb(144, 202, 249);
pub const SIDEBAR_ACTIVE_BAR_DARK: Color32 = Color32::from_rgb(66, 165, 245);
pub const SIDEBAR_HOVER_DARK: Color32 = Color32::from_rgb(42, 46, 54);

/// Consistent horizontal cell padding in tables (`8px`).
pub const CELL_PAD_X: f32 = 8.0;

/// Builds PeerCraft's global [`egui::Visuals`] with crisp selection contrast.
pub fn build_visuals(dark: bool) -> egui::Visuals {
    let mut visuals = if dark {
        egui::Visuals::dark()
    } else {
        egui::Visuals::light()
    };
    visuals.selection.bg_fill = SELECTION_BG;
    visuals.selection.stroke = Stroke::new(1.0_f32, SELECTION_FG);
    visuals.faint_bg_color = table_row_odd(dark);
    visuals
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
    if dark {
        Color32::from_gray(64)
    } else {
        Color32::from_rgb(220, 224, 230)
    }
}

/// Configures scoped `egui::Visuals` for a `TableBuilder` so selected rows render
/// `#1E88E5` background + `#FFFFFF` text, unselected hovered rows get `#E8F2FC`,
/// and alternating rows use `#FFFFFF` / `#F8F9FB` (with dark-mode equivalents).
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
        .inner_margin(Margin::ZERO)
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

/// Renders a right-aligned numeric table cell with `8px` horizontal padding.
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
                    egui::Label::new(RichText::new(text).color(color))
                        .selectable(false)
                        .wrap_mode(TextWrapMode::Truncate),
                );
            },
        );
    });
}

/// Renders a horizontally centered table cell (e.g. `#` queue number).
pub fn table_cell_center(ui: &mut Ui, text: &str, is_selected: bool) {
    let color = cell_text_color(ui, is_selected);
    ui.with_layout(
        Layout::centered_and_justified(Direction::LeftToRight),
        |ui| {
            ui.add(
                egui::Label::new(RichText::new(text).color(color))
                    .selectable(false)
                    .wrap_mode(TextWrapMode::Truncate),
            );
        },
    );
}

/// Renders a polished left-sidebar filter pill with a `3px` left accent bar when active.
pub fn sidebar_filter_item(
    ui: &mut Ui,
    icon: Icon,
    label: &str,
    count: usize,
    selected: bool,
    dark: bool,
) -> Response {
    let width = ui.available_width().max(80.0);
    let height = 24.0;
    let (rect, response) = ui.allocate_exact_size(Vec2::new(width, height), Sense::click());
    let painter = ui.painter();

    let (active_bg, active_fg, accent_bar, hover_bg) = if dark {
        (
            SIDEBAR_ACTIVE_BG_DARK,
            SIDEBAR_ACTIVE_FG_DARK,
            SIDEBAR_ACTIVE_BAR_DARK,
            SIDEBAR_HOVER_DARK,
        )
    } else {
        (
            SIDEBAR_ACTIVE_BG_LIGHT,
            SIDEBAR_ACTIVE_FG_LIGHT,
            SIDEBAR_ACTIVE_BAR_LIGHT,
            SIDEBAR_HOVER_LIGHT,
        )
    };

    if selected {
        painter.rect_filled(rect, CornerRadius::same(4), active_bg);
        let bar_rect = Rect::from_min_size(rect.min, Vec2::new(3.0, rect.height()));
        painter.rect_filled(
            bar_rect,
            CornerRadius {
                nw: 4,
                sw: 4,
                ne: 0,
                se: 0,
            },
            accent_bar,
        );
    } else if response.hovered() {
        painter.rect_filled(rect, CornerRadius::same(4), hover_bg);
    }

    let icon_rect = Rect::from_center_size(
        Pos2::new(rect.min.x + 15.0, rect.center().y),
        Vec2::splat(13.0),
    );
    let icon_color = if selected {
        active_fg
    } else {
        sidebar_icon_color(icon, ui.visuals().text_color())
    };
    icons::paint_icon(painter, icon_rect, icon, icon_color);

    let count_text = format!("({count})");
    let count_font = FontId::proportional(11.5);
    let count_color = if selected {
        active_fg
    } else {
        ui.visuals().weak_text_color()
    };
    let count_galley = painter.layout_no_wrap(count_text, count_font, count_color);
    let count_pos = Pos2::new(
        rect.max.x - 8.0 - count_galley.size().x,
        rect.center().y - count_galley.size().y * 0.5,
    );

    let label_x = rect.min.x + 27.0;
    let label_max_x = (count_pos.x - 6.0).max(label_x);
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
    let label_font = FontId::proportional(12.5);
    let label_galley = painter.layout_no_wrap(label.to_owned(), label_font.clone(), text_color);
    let label_pos = Pos2::new(label_x, rect.center().y - label_galley.size().y * 0.5);
    let clipped_painter = painter.with_clip_rect(label_clip);
    clipped_painter.galley(label_pos, label_galley, text_color);
    if selected {
        // Subtle faux-bold pass for crisp active hierarchy without needing a separate font family.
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
        Icon::CatCompleted => Color32::from_rgb(46, 160, 67),
        Icon::CatDownloading => Color32::from_rgb(38, 128, 224),
        Icon::CatSeeding => Color32::from_rgb(66, 168, 72),
        _ => default,
    }
}

/// Renders a polished bottom inspector tab with an active highlight and `2px` bottom accent bar.
pub fn detail_tab_button(
    ui: &mut Ui,
    icon: Icon,
    label: &str,
    active: bool,
    dark: bool,
) -> Response {
    let font = FontId::proportional(12.5);
    let text_color = if active {
        if dark {
            SIDEBAR_ACTIVE_FG_DARK
        } else {
            SIDEBAR_ACTIVE_FG_LIGHT
        }
    } else {
        ui.visuals().text_color()
    };
    let text_galley = ui
        .painter()
        .layout_no_wrap(label.to_owned(), font.clone(), text_color);

    let pad_x = 10.0;
    let icon_size = 13.0;
    let gap = 5.0;
    let width = pad_x + icon_size + gap + text_galley.size().x + pad_x;
    let height = 24.0;
    let (rect, response) = ui.allocate_exact_size(Vec2::new(width, height), Sense::click());
    let painter = ui.painter();

    let (active_bg, accent_bar, hover_bg) = if dark {
        (
            SIDEBAR_ACTIVE_BG_DARK,
            SIDEBAR_ACTIVE_BAR_DARK,
            SIDEBAR_HOVER_DARK,
        )
    } else {
        (
            SIDEBAR_ACTIVE_BG_LIGHT,
            SIDEBAR_ACTIVE_BAR_LIGHT,
            SIDEBAR_HOVER_LIGHT,
        )
    };

    let tab_rounding = CornerRadius {
        nw: 4,
        ne: 4,
        sw: 0,
        se: 0,
    };
    if active {
        painter.rect_filled(rect, tab_rounding, active_bg);
        let accent_rect = Rect::from_min_max(
            Pos2::new(rect.min.x, rect.max.y - 2.0),
            Pos2::new(rect.max.x, rect.max.y),
        );
        painter.rect_filled(accent_rect, CornerRadius::ZERO, accent_bar);
    } else if response.hovered() {
        painter.rect_filled(rect, tab_rounding, hover_bg);
    }

    let icon_rect = Rect::from_center_size(
        Pos2::new(rect.min.x + pad_x + icon_size * 0.5, rect.center().y),
        Vec2::splat(icon_size),
    );
    let icon_color = if active {
        text_color
    } else if matches!(icon, Icon::TabInfo) {
        Color32::from_rgb(38, 128, 224)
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
            Pos2::new(text_pos.x + 0.45, text_pos.y),
            bold_galley,
            text_color,
        );
    }

    response
}

/// Renders a subtle `|` vertical divider inside the bottom status bar.
pub fn status_bar_divider(ui: &mut Ui, dark: bool) {
    let color = if dark {
        Color32::from_gray(90)
    } else {
        Color32::from_gray(185)
    };
    ui.add_space(4.0);
    ui.add(
        egui::Label::new(RichText::new("|").color(color).size(11.5))
            .selectable(false)
            .wrap_mode(TextWrapMode::Extend),
    );
    ui.add_space(4.0);
}

/// Paints a subtle horizontal divider stroke below table headers.
pub fn paint_header_bottom_border(ui: &Ui, rect: Rect, dark: bool) {
    ui.painter().hline(
        rect.x_range(),
        rect.bottom(),
        Stroke::new(1.0_f32, table_divider_color(dark)),
    );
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
        assert_eq!(light.selection.bg_fill, Color32::from_rgb(30, 136, 229));
        assert_eq!(light.selection.stroke.color, Color32::WHITE);
        assert_eq!(light.faint_bg_color, Color32::from_rgb(248, 249, 251));
        assert_eq!(table_row_even(false), Color32::WHITE);
        assert_eq!(table_hover_bg(false), Color32::from_rgb(232, 242, 252));

        let dark = build_visuals(true);
        assert_eq!(dark.selection.bg_fill, Color32::from_rgb(30, 136, 229));
        assert_eq!(dark.selection.stroke.color, Color32::WHITE);
    }
}
