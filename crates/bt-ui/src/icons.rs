//! Centralized vector icon definitions for `bt-ui`.
//!
//! Every toolbar, sidebar, detail-tab, status-bar, and sort icon is drawn with
//! `egui::Painter` primitives so no missing-glyph `□` boxes appear in `egui`'s
//! default font — and custom SVG/PNG assets can later replace `paint_icon` in
//! one place.

use egui::{Color32, Pos2, Rect, Response, Sense, Shape, Stroke, StrokeKind, Ui, Vec2};

/// All icons used across the Peercraft desktop UI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Icon {
    // Toolbar
    AddTorrent,
    AddUrl,
    CreateTorrent,
    Remove,
    Start,
    Pause,
    Stop,
    MoveUp,
    MoveDown,
    Preferences,
    ThemeLight,
    ThemeDark,

    // Sidebar categories
    CatAll,
    CatDownloading,
    CatSeeding,
    CatCompleted,
    CatActive,
    CatInactive,
    CatLabels,

    // Detail tabs
    TabInfo,
    TabTrackers,
    TabPeers,
    TabPieces,
    TabFiles,
    TabSpeed,
    TabLogger,

    // Status bar & table headers
    StatusConnected,
    StatusIdle,
    SortAsc,
    SortDesc,
}

/// Renders a compact toolbar icon button with a tooltip.
pub fn toolbar_button(ui: &mut Ui, icon: Icon, tooltip: &str, enabled: bool) -> Response {
    let size = Vec2::new(26.0, 22.0);
    let sense = if enabled {
        Sense::click()
    } else {
        Sense::hover()
    };
    let (rect, response) = ui.allocate_exact_size(size, sense);

    let visuals = ui.style().interact(&response);
    let bg = if !enabled {
        Color32::TRANSPARENT
    } else if response.is_pointer_button_down_on() {
        visuals.bg_fill
    } else if response.hovered() {
        visuals.weak_bg_fill
    } else {
        Color32::TRANSPARENT
    };

    if bg != Color32::TRANSPARENT {
        ui.painter().rect_filled(rect, 3.0, bg);
        ui.painter()
            .rect_stroke(rect, 3.0, visuals.bg_stroke, StrokeKind::Inside);
    }

    let color = if enabled {
        icon_accent_color(icon, visuals.text_color())
    } else {
        visuals.text_color().gamma_multiply(0.35)
    };
    let icon_rect = Rect::from_center_size(rect.center(), Vec2::splat(13.0));
    paint_icon(ui.painter(), icon_rect, icon, color);

    response.on_hover_text(tooltip)
}

/// Renders a small inline vector icon (e.g. for sidebar items, tabs, and headers).
pub fn inline_icon(ui: &mut Ui, icon: Icon, size: f32, color: Option<Color32>) {
    let (rect, _) = ui.allocate_exact_size(Vec2::splat(size), Sense::hover());
    let fg = color.unwrap_or_else(|| icon_accent_color(icon, ui.visuals().text_color()));
    paint_icon(ui.painter(), rect, icon, fg);
}

fn icon_accent_color(icon: Icon, default: Color32) -> Color32 {
    match icon {
        Icon::AddTorrent | Icon::Start | Icon::CatCompleted | Icon::StatusConnected => {
            crate::theme::STATUS_FINISHED_FILL
        }
        Icon::Remove | Icon::Stop => crate::theme::STATUS_ERROR_FILL,
        Icon::AddUrl | Icon::CreateTorrent | Icon::CatDownloading | Icon::TabInfo => {
            crate::theme::SELECTION_BG
        }
        Icon::CatSeeding => crate::theme::STATUS_SEEDING_FILL,
        Icon::Pause => crate::theme::STATUS_CHECKING_FILL,
        Icon::StatusIdle => Color32::from_gray(135),
        _ => default,
    }
}

/// Paints `icon` inside `rect` using vector primitives.
pub fn paint_icon(painter: &egui::Painter, rect: Rect, icon: Icon, color: Color32) {
    let c = rect.center();
    let r = rect.width().min(rect.height()) * 0.45;
    let stroke = Stroke::new(1.5_f32, color);
    let thin = Stroke::new(1.2_f32, color);

    match icon {
        Icon::AddTorrent => {
            painter.line_segment([Pos2::new(c.x - r, c.y), Pos2::new(c.x + r, c.y)], stroke);
            painter.line_segment([Pos2::new(c.x, c.y - r), Pos2::new(c.x, c.y + r)], stroke);
        }
        Icon::AddUrl => {
            // Two interlocking chain links
            let left = Rect::from_center_size(
                Pos2::new(c.x - r * 0.35, c.y),
                Vec2::new(r * 1.1, r * 0.75),
            );
            let right = Rect::from_center_size(
                Pos2::new(c.x + r * 0.35, c.y),
                Vec2::new(r * 1.1, r * 0.75),
            );
            painter.rect_stroke(left, 3.0, thin, StrokeKind::Inside);
            painter.rect_stroke(right, 3.0, thin, StrokeKind::Inside);
        }
        Icon::CreateTorrent => {
            // Document outline with small centered plus
            let doc = Rect::from_center_size(c, Vec2::new(r * 1.45, r * 1.75));
            painter.rect_stroke(doc, 1.5, thin, StrokeKind::Inside);
            let pr = r * 0.4;
            painter.line_segment([Pos2::new(c.x - pr, c.y), Pos2::new(c.x + pr, c.y)], thin);
            painter.line_segment([Pos2::new(c.x, c.y - pr), Pos2::new(c.x, c.y + pr)], thin);
        }
        Icon::Remove => {
            let d = r * 0.75;
            painter.line_segment(
                [Pos2::new(c.x - d, c.y - d), Pos2::new(c.x + d, c.y + d)],
                stroke,
            );
            painter.line_segment(
                [Pos2::new(c.x + d, c.y - d), Pos2::new(c.x - d, c.y + d)],
                stroke,
            );
        }
        Icon::Start => {
            let pts = vec![
                Pos2::new(c.x - r * 0.65, c.y - r * 0.85),
                Pos2::new(c.x + r * 0.85, c.y),
                Pos2::new(c.x - r * 0.65, c.y + r * 0.85),
            ];
            painter.add(Shape::convex_polygon(pts, color, Stroke::NONE));
        }
        Icon::Pause => {
            let w = r * 0.45;
            let h = r * 1.6;
            let left = Rect::from_center_size(Pos2::new(c.x - r * 0.42, c.y), Vec2::new(w, h));
            let right = Rect::from_center_size(Pos2::new(c.x + r * 0.42, c.y), Vec2::new(w, h));
            painter.rect_filled(left, 1.0, color);
            painter.rect_filled(right, 1.0, color);
        }
        Icon::Stop => {
            let sq = Rect::from_center_size(c, Vec2::splat(r * 1.45));
            painter.rect_filled(sq, 1.0, color);
        }
        Icon::MoveUp | Icon::SortAsc => {
            let pts = vec![
                Pos2::new(c.x, c.y - r * 0.7),
                Pos2::new(c.x + r * 0.8, c.y + r * 0.55),
                Pos2::new(c.x - r * 0.8, c.y + r * 0.55),
            ];
            painter.add(Shape::convex_polygon(pts, color, Stroke::NONE));
        }
        Icon::MoveDown | Icon::SortDesc => {
            let pts = vec![
                Pos2::new(c.x - r * 0.8, c.y - r * 0.55),
                Pos2::new(c.x + r * 0.8, c.y - r * 0.55),
                Pos2::new(c.x, c.y + r * 0.7),
            ];
            painter.add(Shape::convex_polygon(pts, color, Stroke::NONE));
        }
        Icon::Preferences => {
            painter.circle_stroke(c, r * 0.55, stroke);
            for i in 0..8 {
                let angle = (i as f32) * std::f32::consts::FRAC_PI_4;
                let (sin, cos) = angle.sin_cos();
                let p0 = Pos2::new(c.x + cos * r * 0.62, c.y + sin * r * 0.62);
                let p1 = Pos2::new(c.x + cos * r * 0.98, c.y + sin * r * 0.98);
                painter.line_segment([p0, p1], thin);
            }
        }
        Icon::ThemeLight => {
            painter.circle_filled(c, r * 0.45, color);
            for i in 0..8 {
                let angle = (i as f32) * std::f32::consts::FRAC_PI_4;
                let (sin, cos) = angle.sin_cos();
                let p0 = Pos2::new(c.x + cos * r * 0.68, c.y + sin * r * 0.68);
                let p1 = Pos2::new(c.x + cos * r * 0.98, c.y + sin * r * 0.98);
                painter.line_segment([p0, p1], thin);
            }
        }
        Icon::ThemeDark => {
            painter.circle_stroke(c, r * 0.72, stroke);
            painter.line_segment(
                [
                    Pos2::new(c.x + r * 0.15, c.y - r * 0.65),
                    Pos2::new(c.x + r * 0.15, c.y + r * 0.65),
                ],
                thin,
            );
        }
        Icon::CatAll => {
            // Up & down transfer arrows
            let x_l = c.x - r * 0.35;
            let x_r = c.x + r * 0.35;
            painter.line_segment(
                [Pos2::new(x_l, c.y - r * 0.7), Pos2::new(x_l, c.y + r * 0.7)],
                thin,
            );
            painter.line_segment(
                [
                    Pos2::new(x_l - r * 0.3, c.y + r * 0.3),
                    Pos2::new(x_l, c.y + r * 0.7),
                ],
                thin,
            );
            painter.line_segment(
                [
                    Pos2::new(x_l + r * 0.3, c.y + r * 0.3),
                    Pos2::new(x_l, c.y + r * 0.7),
                ],
                thin,
            );

            painter.line_segment(
                [Pos2::new(x_r, c.y - r * 0.7), Pos2::new(x_r, c.y + r * 0.7)],
                thin,
            );
            painter.line_segment(
                [
                    Pos2::new(x_r - r * 0.3, c.y - r * 0.3),
                    Pos2::new(x_r, c.y - r * 0.7),
                ],
                thin,
            );
            painter.line_segment(
                [
                    Pos2::new(x_r + r * 0.3, c.y - r * 0.3),
                    Pos2::new(x_r, c.y - r * 0.7),
                ],
                thin,
            );
        }
        Icon::CatDownloading => {
            painter.line_segment(
                [Pos2::new(c.x, c.y - r * 0.8), Pos2::new(c.x, c.y + r * 0.6)],
                stroke,
            );
            let head = vec![
                Pos2::new(c.x - r * 0.65, c.y + r * 0.1),
                Pos2::new(c.x + r * 0.65, c.y + r * 0.1),
                Pos2::new(c.x, c.y + r * 0.85),
            ];
            painter.add(Shape::convex_polygon(head, color, Stroke::NONE));
        }
        Icon::CatSeeding => {
            painter.line_segment(
                [Pos2::new(c.x, c.y + r * 0.8), Pos2::new(c.x, c.y - r * 0.6)],
                stroke,
            );
            let head = vec![
                Pos2::new(c.x, c.y - r * 0.85),
                Pos2::new(c.x + r * 0.65, c.y - r * 0.1),
                Pos2::new(c.x - r * 0.65, c.y - r * 0.1),
            ];
            painter.add(Shape::convex_polygon(head, color, Stroke::NONE));
        }
        Icon::CatCompleted => {
            painter.line_segment(
                [
                    Pos2::new(c.x - r * 0.75, c.y + r * 0.05),
                    Pos2::new(c.x - r * 0.15, c.y + r * 0.65),
                ],
                stroke,
            );
            painter.line_segment(
                [
                    Pos2::new(c.x - r * 0.15, c.y + r * 0.65),
                    Pos2::new(c.x + r * 0.8, c.y - r * 0.6),
                ],
                stroke,
            );
        }
        Icon::CatActive => {
            painter.circle_stroke(c, r * 0.72, thin);
            painter.circle_filled(c, r * 0.28, color);
        }
        Icon::CatInactive => {
            painter.circle_stroke(c, r * 0.72, thin);
            let d = r * 0.5;
            painter.line_segment(
                [Pos2::new(c.x - d, c.y - d), Pos2::new(c.x + d, c.y + d)],
                thin,
            );
        }
        Icon::CatLabels => {
            let tag = vec![
                Pos2::new(c.x - r * 0.75, c.y - r * 0.55),
                Pos2::new(c.x + r * 0.15, c.y - r * 0.55),
                Pos2::new(c.x + r * 0.8, c.y),
                Pos2::new(c.x + r * 0.15, c.y + r * 0.55),
                Pos2::new(c.x - r * 0.75, c.y + r * 0.55),
            ];
            painter.add(Shape::closed_line(tag, thin));
            painter.circle_filled(Pos2::new(c.x - r * 0.35, c.y), r * 0.16, color);
        }
        Icon::TabInfo => {
            painter.circle_stroke(c, r * 0.8, thin);
            painter.circle_filled(Pos2::new(c.x, c.y - r * 0.35), r * 0.14, color);
            painter.line_segment(
                [
                    Pos2::new(c.x, c.y - r * 0.05),
                    Pos2::new(c.x, c.y + r * 0.48),
                ],
                stroke,
            );
        }
        Icon::TabTrackers => {
            painter.circle_stroke(c, r * 0.8, thin);
            painter.circle_stroke(c, r * 0.42, thin);
            painter.circle_filled(c, r * 0.15, color);
        }
        Icon::TabPeers => {
            painter.circle_filled(Pos2::new(c.x - r * 0.3, c.y - r * 0.25), r * 0.28, color);
            painter.circle_filled(Pos2::new(c.x + r * 0.35, c.y - r * 0.15), r * 0.24, color);
            painter.line_segment(
                [
                    Pos2::new(c.x - r * 0.75, c.y + r * 0.65),
                    Pos2::new(c.x + r * 0.15, c.y + r * 0.65),
                ],
                stroke,
            );
            painter.line_segment(
                [
                    Pos2::new(c.x, c.y + r * 0.65),
                    Pos2::new(c.x + r * 0.75, c.y + r * 0.65),
                ],
                thin,
            );
        }
        Icon::TabPieces => {
            let box_r = Rect::from_center_size(c, Vec2::splat(r * 1.5));
            painter.rect_stroke(box_r, 1.0, thin, StrokeKind::Inside);
            painter.line_segment(
                [Pos2::new(c.x, box_r.min.y), Pos2::new(c.x, box_r.max.y)],
                thin,
            );
            painter.line_segment(
                [Pos2::new(box_r.min.x, c.y), Pos2::new(box_r.max.x, c.y)],
                thin,
            );
            let q = Rect::from_min_max(box_r.min, c);
            painter.rect_filled(q, 0.0, color);
        }
        Icon::TabFiles => {
            let body = Rect::from_min_max(
                Pos2::new(c.x - r * 0.8, c.y - r * 0.35),
                Pos2::new(c.x + r * 0.8, c.y + r * 0.65),
            );
            let tab = Rect::from_min_max(
                Pos2::new(c.x - r * 0.8, c.y - r * 0.65),
                Pos2::new(c.x - r * 0.05, c.y - r * 0.35),
            );
            painter.rect_stroke(body, 1.0, thin, StrokeKind::Inside);
            painter.rect_filled(tab, 1.0, color);
        }
        Icon::TabSpeed => {
            let pts = vec![
                Pos2::new(c.x - r * 0.8, c.y + r * 0.55),
                Pos2::new(c.x - r * 0.25, c.y),
                Pos2::new(c.x + r * 0.2, c.y + r * 0.3),
                Pos2::new(c.x + r * 0.8, c.y - r * 0.6),
            ];
            painter.add(Shape::line(pts, stroke));
        }
        Icon::TabLogger => {
            let doc = Rect::from_center_size(c, Vec2::new(r * 1.35, r * 1.65));
            painter.rect_stroke(doc, 1.0, thin, StrokeKind::Inside);
            for dy in [-0.35, 0.0, 0.35] {
                let y = c.y + r * dy;
                painter.line_segment(
                    [Pos2::new(c.x - r * 0.4, y), Pos2::new(c.x + r * 0.4, y)],
                    thin,
                );
            }
        }
        Icon::StatusConnected => {
            painter.circle_filled(c, r * 0.65, color);
        }
        Icon::StatusIdle => {
            painter.circle_stroke(c, r * 0.65, stroke);
        }
    }
}
