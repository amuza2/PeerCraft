//! Centralized vector icon definitions for `bt-ui`.
//!
//! Every toolbar, sidebar, detail-tab, status-bar, and sort icon is drawn with
//! `egui::Painter` primitives so no missing-glyph `□` boxes appear in `egui`'s
//! default font — and custom SVG/PNG assets can later replace `paint_icon` in
//! one place.

use egui::epaint::{Vertex, WHITE_UV};
use egui::{Color32, Mesh, Pos2, Rect, Response, Sense, Shape, Stroke, StrokeKind, Ui, Vec2};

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
    TabPlayer,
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
    let icon_rect = Rect::from_center_size(rect.center().round(), Vec2::splat(14.0));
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
    let cx = c.x.round();
    let cy = c.y.round();
    let r = rect.width().min(rect.height()) * 0.45;
    let u = rect.width().min(rect.height()) / 14.0;
    let stroke = Stroke::new(1.5_f32, color);
    let thin = Stroke::new(1.2_f32, color);

    match icon {
        Icon::AddTorrent => {
            let arm = 5.2 * u;
            let plus_stroke = Stroke::new(1.7 * u, color);
            painter.line_segment(
                [Pos2::new(cx - arm, cy), Pos2::new(cx + arm, cy)],
                plus_stroke,
            );
            painter.line_segment(
                [Pos2::new(cx, cy - arm), Pos2::new(cx, cy + arm)],
                plus_stroke,
            );
        }
        Icon::AddUrl => {
            // Crisp upright U-shaped horseshoe magnet with distinct pole tips.
            let leg_x = 3.6 * u;
            let arch_cy = cy + 0.9 * u;
            let leg_top = cy - 1.7 * u;

            let mut u_pts = Vec::with_capacity(15);
            u_pts.push(Pos2::new(cx - leg_x, leg_top));
            const ARC_STEPS: usize = 12;
            for step in 0..=ARC_STEPS {
                let angle = std::f32::consts::PI * (1.0 - (step as f32) / (ARC_STEPS as f32));
                u_pts.push(Pos2::new(
                    cx + angle.cos() * leg_x,
                    arch_cy + angle.sin() * leg_x,
                ));
            }
            u_pts.push(Pos2::new(cx + leg_x, leg_top));
            painter.add(Shape::line(u_pts, Stroke::new(1.8 * u, color)));

            // Pole tips separated by a crisp negative-space gap at the top of both legs.
            let tip_top = cy - 5.2 * u;
            let tip_bot = cy - 3.0 * u;
            let tip_half_w = 1.1 * u;
            let left_tip = Rect::from_min_max(
                Pos2::new(cx - leg_x - tip_half_w, tip_top),
                Pos2::new(cx - leg_x + tip_half_w, tip_bot),
            );
            let right_tip = Rect::from_min_max(
                Pos2::new(cx + leg_x - tip_half_w, tip_top),
                Pos2::new(cx + leg_x + tip_half_w, tip_bot),
            );
            painter.rect_filled(left_tip, 0.5 * u, color);
            painter.rect_filled(right_tip, 0.5 * u, color);
        }
        Icon::CreateTorrent => {
            // Clean document outline with folded top-right corner and bottom-right '+' badge.
            let left = cx - 5.3 * u;
            let right = cx + 2.9 * u;
            let top = cy - 5.5 * u;
            let bottom = cy + 5.0 * u;
            let fold = 2.8 * u;

            let doc_stroke = Stroke::new(1.35 * u, color);
            let crease_stroke = Stroke::new(1.1 * u, color);
            let outline = vec![
                Pos2::new(right, cy - 0.3 * u),
                Pos2::new(right, top + fold),
                Pos2::new(right - fold, top),
                Pos2::new(left, top),
                Pos2::new(left, bottom),
                Pos2::new(cx - 0.6 * u, bottom),
            ];
            painter.add(Shape::line(outline, doc_stroke));

            let crease = vec![
                Pos2::new(right - fold, top),
                Pos2::new(right - fold, top + fold),
                Pos2::new(right, top + fold),
            ];
            painter.add(Shape::line(crease, crease_stroke));

            let px = cx + 3.1 * u;
            let py = cy + 3.3 * u;
            let pr = 2.4 * u;
            let badge_stroke = Stroke::new(1.6 * u, color);
            painter.line_segment(
                [Pos2::new(px - pr, py), Pos2::new(px + pr, py)],
                badge_stroke,
            );
            painter.line_segment(
                [Pos2::new(px, py - pr), Pos2::new(px, py + pr)],
                badge_stroke,
            );
        }
        Icon::Remove => {
            let d = 4.2 * u;
            let x_stroke = Stroke::new(1.7 * u, color);
            painter.line_segment(
                [Pos2::new(cx - d, cy - d), Pos2::new(cx + d, cy + d)],
                x_stroke,
            );
            painter.line_segment(
                [Pos2::new(cx + d, cy - d), Pos2::new(cx - d, cy + d)],
                x_stroke,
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
            paint_gear(painter, Pos2::new(cx, cy), u, color);
        }
        Icon::ThemeLight => {
            paint_sun(painter, Pos2::new(cx, cy), u, color);
        }
        Icon::ThemeDark => {
            paint_crescent_moon(painter, Pos2::new(cx, cy), u, color);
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
        Icon::TabPlayer => {
            painter.circle_stroke(c, r * 0.85, thin);
            let tri = vec![
                Pos2::new(c.x - r * 0.28, c.y - r * 0.42),
                Pos2::new(c.x + r * 0.48, c.y),
                Pos2::new(c.x - r * 0.28, c.y + r * 0.42),
            ];
            painter.add(Shape::convex_polygon(tri, color, Stroke::NONE));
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

/// Paints a chunky 6-tooth mechanical gear with flat-topped trapezoidal teeth and a clean
/// transparent center hole, balanced for the `14×14` toolbar grid.
fn paint_gear(painter: &egui::Painter, center: Pos2, u: f32, color: Color32) {
    // Solid gear body annulus: inner hole r = 2.0u, outer body r = 4.2u.
    painter.circle_stroke(center, 3.1 * u, Stroke::new(2.2 * u, color));

    // Six flat-topped convex trapezoidal teeth overlapping cleanly into the ring.
    const TEETH: usize = 6;
    let r_base = 3.8 * u;
    let r_tip = 5.9 * u;
    let half_base = 14.5_f32.to_radians();
    let half_tip = 9.5_f32.to_radians();

    for i in 0..TEETH {
        let base_angle =
            -std::f32::consts::FRAC_PI_2 + (i as f32) * (std::f32::consts::TAU / TEETH as f32);
        let polar = |radius: f32, angle: f32| {
            let (sin, cos) = angle.sin_cos();
            Pos2::new(center.x + cos * radius, center.y + sin * radius)
        };
        let tooth = vec![
            polar(r_base, base_angle - half_base),
            polar(r_tip, base_angle - half_tip),
            polar(r_tip, base_angle + half_tip),
            polar(r_base, base_angle + half_base),
        ];
        painter.add(Shape::convex_polygon(tooth, color, Stroke::NONE));
    }
}

/// Paints a crisp sun icon (solid center disc + 8 cleanly separated rays) for switching to Light mode.
fn paint_sun(painter: &egui::Painter, center: Pos2, u: f32, color: Color32) {
    painter.circle_filled(center, 2.7 * u, color);
    let ray_stroke = Stroke::new(1.5 * u, color);
    let r_start = 4.1 * u;
    let r_end = 5.9 * u;
    for i in 0..8 {
        let angle = (i as f32) * std::f32::consts::FRAC_PI_4;
        let (sin, cos) = angle.sin_cos();
        let p0 = Pos2::new(center.x + cos * r_start, center.y + sin * r_start);
        let p1 = Pos2::new(center.x + cos * r_end, center.y + sin * r_end);
        painter.line_segment([p0, p1], ray_stroke);
    }
}

/// Paints a crisp, transparent-background crescent moon for switching to Dark mode using a
/// seam-free triangulated strip mesh with an anti-aliased closed contour stroke.
fn paint_crescent_moon(painter: &egui::Painter, center: Pos2, u: f32, color: Color32) {
    let (mesh, outline) = build_crescent_geometry(center, u, color);
    painter.add(Shape::mesh(mesh));
    painter.add(Shape::closed_line(outline, Stroke::new(0.8 * u, color)));
}

fn build_crescent_geometry(center: Pos2, u: f32, color: Color32) -> (Mesh, Vec<Pos2>) {
    const STEPS: usize = 16;
    let r_out = 5.1 * u;
    let r_in = 4.5 * u;
    let offset = 2.0 * u;
    let rot = -35.0_f32.to_radians();
    let (rot_sin, rot_cos) = rot.sin_cos();

    // Shift slightly toward the cutout so the crescent's visual mass sits dead-center.
    let c_out = Pos2::new(center.x + rot_cos * 0.5 * u, center.y + rot_sin * 0.5 * u);
    let c_in = Pos2::new(c_out.x + rot_cos * offset, c_out.y + rot_sin * offset);

    // Exact circle-circle intersection in the unrotated frame along the center-to-center axis.
    let x_int = (r_out * r_out - r_in * r_in + offset * offset) / (2.0 * offset);
    let y_int = (r_out * r_out - x_int * x_int).max(0.0).sqrt();
    let theta_out = y_int.atan2(x_int);
    let theta_in = y_int.atan2(x_int - offset);

    let mut outer_pts = Vec::with_capacity(STEPS + 1);
    let mut inner_pts = Vec::with_capacity(STEPS + 1);
    for i in 0..=STEPS {
        let t = (i as f32) / (STEPS as f32);
        let a_out = rot + theta_out + t * (std::f32::consts::TAU - 2.0 * theta_out);
        let a_in = rot + theta_in + t * (std::f32::consts::TAU - 2.0 * theta_in);
        let (os, oc) = a_out.sin_cos();
        let (is, ic) = a_in.sin_cos();
        outer_pts.push(Pos2::new(c_out.x + oc * r_out, c_out.y + os * r_out));
        inner_pts.push(Pos2::new(c_in.x + ic * r_in, c_in.y + is * r_in));
    }

    let mut mesh = Mesh::default();
    mesh.vertices.reserve((STEPS + 1) * 2);
    for &pos in &outer_pts {
        mesh.vertices.push(Vertex {
            pos,
            uv: WHITE_UV,
            color,
        });
    }
    for &pos in &inner_pts {
        mesh.vertices.push(Vertex {
            pos,
            uv: WHITE_UV,
            color,
        });
    }

    let out_idx = |i: usize| i as u32;
    let in_idx = |i: usize| (STEPS + 1 + i) as u32;
    for i in 0..STEPS {
        if i == 0 {
            mesh.add_triangle(out_idx(0), out_idx(1), in_idx(1));
        } else if i + 1 == STEPS {
            mesh.add_triangle(out_idx(i), out_idx(STEPS), in_idx(i));
        } else {
            mesh.add_triangle(out_idx(i), out_idx(i + 1), in_idx(i + 1));
            mesh.add_triangle(out_idx(i), in_idx(i + 1), in_idx(i));
        }
    }

    let mut outline = Vec::with_capacity(STEPS * 2);
    outline.extend_from_slice(&outer_pts);
    for i in (1..STEPS).rev() {
        outline.push(inner_pts[i]);
    }

    (mesh, outline)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crescent_moon_geometry_is_valid_and_fits_toolbar_bounds() {
        let center = Pos2::new(7.0, 7.0);
        let (mesh, outline) = build_crescent_geometry(center, 1.0, Color32::WHITE);
        assert!(mesh.is_valid());
        assert!(!mesh.indices.is_empty());
        assert!(outline.len() >= 16);

        let bounds = Rect::from_center_size(center, Vec2::splat(14.0));
        for v in &mesh.vertices {
            assert!(
                bounds.contains(v.pos),
                "vertex {:?} outside 14x14 bounds {:?}",
                v.pos,
                bounds
            );
        }
    }

    #[test]
    fn preferences_and_theme_icons_paint_cleanly_in_toolbar_rect() {
        let ctx = egui::Context::default();
        let _ = ctx.run(egui::RawInput::default(), |ctx| {
            egui::CentralPanel::default().show(ctx, |ui| {
                let rect = Rect::from_min_size(Pos2::new(10.0, 10.0), Vec2::splat(14.0));
                paint_icon(ui.painter(), rect, Icon::Preferences, Color32::WHITE);
                paint_icon(ui.painter(), rect, Icon::ThemeLight, Color32::WHITE);
                paint_icon(ui.painter(), rect, Icon::ThemeDark, Color32::WHITE);
            });
        });
    }
}
