//! Crisp 16x11 vector country flags rendered via `egui::Painter` (zero binary assets,
//! zero Unicode emoji dependency).

use egui::{Align2, Color32, FontId, Pos2, Rect, Sense, Shape, Stroke, StrokeKind, Vec2};

const FLAG_W: f32 = 16.0;
const FLAG_H: f32 = 11.0;

/// Maps an ISO 3166-1 alpha-2 country code (or `"LAN"` / `"EU"` / `"AP"`) to a full display name.
pub fn country_name(code: &str) -> &'static str {
    match code {
        "DZ" => "Algeria",
        "US" => "United States",
        "GB" => "United Kingdom",
        "FR" => "France",
        "DE" => "Germany",
        "NL" => "Netherlands",
        "CA" => "Canada",
        "RU" => "Russia",
        "CN" => "China",
        "JP" => "Japan",
        "KR" => "South Korea",
        "BR" => "Brazil",
        "ES" => "Spain",
        "IT" => "Italy",
        "PL" => "Poland",
        "SE" => "Sweden",
        "NO" => "Norway",
        "FI" => "Finland",
        "DK" => "Denmark",
        "UA" => "Ukraine",
        "AU" => "Australia",
        "IN" => "India",
        "TR" => "Turkey",
        "MA" => "Morocco",
        "TN" => "Tunisia",
        "EG" => "Egypt",
        "ZA" => "South Africa",
        "AR" => "Argentina",
        "CH" => "Switzerland",
        "BE" => "Belgium",
        "AT" => "Austria",
        "RO" => "Romania",
        "PT" => "Portugal",
        "IE" => "Ireland",
        "EU" => "Europe",
        "AP" => "Asia-Pacific",
        "LAN" => "Local Network",
        _ => "Unknown",
    }
}

/// Allocates and paints a crisp 16x11 rectangular flag (with a subtle 1px border)
/// for `code`, returning its `egui::Response` for optional hover tooltips.
pub fn inline_flag(ui: &mut egui::Ui, code: &str) -> egui::Response {
    let (rect, resp) = ui.allocate_exact_size(Vec2::new(FLAG_W, FLAG_H), Sense::hover());
    paint_flag(ui.painter(), rect, code);
    resp
}

fn paint_flag(p: &egui::Painter, r: Rect, code: &str) {
    let c = code.trim();
    match c {
        "DZ" => {
            v_stripes(p, r, &[Color32::from_rgb(0, 102, 51), Color32::WHITE]);
            let red = Color32::from_rgb(210, 16, 52);
            let center = r.center();
            p.circle_filled(center, 2.7, red);
            p.circle_filled(Pos2::new(center.x + 1.0, center.y), 2.1, Color32::WHITE);
            p.circle_filled(Pos2::new(center.x + 1.4, center.y), 0.9, red);
        }
        "US" => {
            let red = Color32::from_rgb(178, 34, 52);
            let blue = Color32::from_rgb(60, 59, 110);
            h_stripes(
                p,
                r,
                &[
                    red,
                    Color32::WHITE,
                    red,
                    Color32::WHITE,
                    red,
                    Color32::WHITE,
                    red,
                ],
            );
            let canton = Rect::from_min_size(r.min, Vec2::new(r.width() * 0.45, r.height() * 0.56));
            p.rect_filled(canton, 0.0, blue);
        }
        "GB" => {
            let blue = Color32::from_rgb(1, 33, 105);
            let red = Color32::from_rgb(200, 16, 46);
            p.rect_filled(r, 0.0, blue);
            p.line_segment(
                [r.left_top(), r.right_bottom()],
                Stroke::new(2.2_f32, Color32::WHITE),
            );
            p.line_segment(
                [r.right_top(), r.left_bottom()],
                Stroke::new(2.2_f32, Color32::WHITE),
            );
            p.line_segment([r.left_top(), r.right_bottom()], Stroke::new(1.0_f32, red));
            p.line_segment([r.right_top(), r.left_bottom()], Stroke::new(1.0_f32, red));
            cross(p, r, 3.0, Color32::WHITE);
            cross(p, r, 1.6, red);
        }
        "FR" => v_stripes(
            p,
            r,
            &[
                Color32::from_rgb(0, 85, 164),
                Color32::WHITE,
                Color32::from_rgb(239, 65, 53),
            ],
        ),
        "DE" => h_stripes(
            p,
            r,
            &[
                Color32::from_rgb(20, 20, 20),
                Color32::from_rgb(221, 0, 0),
                Color32::from_rgb(255, 206, 0),
            ],
        ),
        "NL" => h_stripes(
            p,
            r,
            &[
                Color32::from_rgb(174, 28, 40),
                Color32::WHITE,
                Color32::from_rgb(33, 70, 139),
            ],
        ),
        "CA" => {
            let red = Color32::from_rgb(216, 6, 33);
            v_stripes_weighted(p, r, &[(0.25, red), (0.50, Color32::WHITE), (0.25, red)]);
            p.circle_filled(r.center(), 2.0, red);
        }
        "RU" => h_stripes(
            p,
            r,
            &[
                Color32::WHITE,
                Color32::from_rgb(0, 57, 166),
                Color32::from_rgb(213, 43, 30),
            ],
        ),
        "CN" => {
            p.rect_filled(r, 0.0, Color32::from_rgb(222, 41, 16));
            p.circle_filled(
                Pos2::new(r.left() + 3.6, r.top() + 3.4),
                1.6,
                Color32::from_rgb(255, 222, 0),
            );
        }
        "JP" => {
            p.rect_filled(r, 0.0, Color32::WHITE);
            p.circle_filled(r.center(), 2.8, Color32::from_rgb(188, 0, 45));
        }
        "KR" => {
            p.rect_filled(r, 0.0, Color32::WHITE);
            let c = r.center();
            p.circle_filled(
                Pos2::new(c.x, c.y - 0.6),
                2.1,
                Color32::from_rgb(205, 46, 58),
            );
            p.circle_filled(
                Pos2::new(c.x, c.y + 0.8),
                2.0,
                Color32::from_rgb(0, 71, 160),
            );
        }
        "BR" => {
            p.rect_filled(r, 0.0, Color32::from_rgb(0, 155, 58));
            let diamond = vec![
                Pos2::new(r.center().x, r.top() + 1.4),
                Pos2::new(r.right() - 2.0, r.center().y),
                Pos2::new(r.center().x, r.bottom() - 1.4),
                Pos2::new(r.left() + 2.0, r.center().y),
            ];
            p.add(Shape::convex_polygon(
                diamond,
                Color32::from_rgb(254, 223, 0),
                Stroke::NONE,
            ));
            p.circle_filled(r.center(), 2.0, Color32::from_rgb(0, 39, 118));
        }
        "ES" => h_stripes_weighted(
            p,
            r,
            &[
                (0.25, Color32::from_rgb(170, 21, 27)),
                (0.50, Color32::from_rgb(241, 191, 0)),
                (0.25, Color32::from_rgb(170, 21, 27)),
            ],
        ),
        "IT" => v_stripes(
            p,
            r,
            &[
                Color32::from_rgb(0, 146, 70),
                Color32::WHITE,
                Color32::from_rgb(206, 43, 55),
            ],
        ),
        "PL" => h_stripes(p, r, &[Color32::WHITE, Color32::from_rgb(220, 20, 60)]),
        "SE" => {
            p.rect_filled(r, 0.0, Color32::from_rgb(0, 106, 167));
            nordic_cross(p, r, 2.0, Color32::from_rgb(254, 204, 0));
        }
        "NO" => {
            p.rect_filled(r, 0.0, Color32::from_rgb(186, 12, 47));
            nordic_cross(p, r, 2.8, Color32::WHITE);
            nordic_cross(p, r, 1.4, Color32::from_rgb(0, 32, 91));
        }
        "FI" => {
            p.rect_filled(r, 0.0, Color32::WHITE);
            nordic_cross(p, r, 2.2, Color32::from_rgb(0, 53, 128));
        }
        "DK" => {
            p.rect_filled(r, 0.0, Color32::from_rgb(198, 12, 48));
            nordic_cross(p, r, 1.8, Color32::WHITE);
        }
        "UA" => h_stripes(
            p,
            r,
            &[
                Color32::from_rgb(0, 87, 183),
                Color32::from_rgb(255, 215, 0),
            ],
        ),
        "AU" => {
            p.rect_filled(r, 0.0, Color32::from_rgb(0, 0, 139));
            let canton = Rect::from_min_size(r.min, Vec2::new(r.width() * 0.5, r.height() * 0.52));
            cross(p, canton, 1.8, Color32::WHITE);
            cross(p, canton, 1.0, Color32::from_rgb(200, 16, 46));
            p.circle_filled(
                Pos2::new(r.right() - 3.6, r.center().y + 1.2),
                1.0,
                Color32::WHITE,
            );
            p.circle_filled(
                Pos2::new(r.right() - 2.6, r.top() + 3.0),
                0.8,
                Color32::WHITE,
            );
        }
        "IN" => {
            h_stripes(
                p,
                r,
                &[
                    Color32::from_rgb(255, 153, 51),
                    Color32::WHITE,
                    Color32::from_rgb(19, 136, 8),
                ],
            );
            p.circle_stroke(
                r.center(),
                1.5,
                Stroke::new(0.8_f32, Color32::from_rgb(0, 0, 128)),
            );
        }
        "TR" => {
            let red = Color32::from_rgb(227, 10, 23);
            p.rect_filled(r, 0.0, red);
            let c = Pos2::new(r.left() + 6.4, r.center().y);
            p.circle_filled(c, 2.7, Color32::WHITE);
            p.circle_filled(Pos2::new(c.x + 1.0, c.y), 2.1, red);
            p.circle_filled(Pos2::new(c.x + 3.4, c.y), 0.9, Color32::WHITE);
        }
        "MA" => {
            p.rect_filled(r, 0.0, Color32::from_rgb(193, 39, 45));
            p.circle_stroke(
                r.center(),
                2.2,
                Stroke::new(1.0_f32, Color32::from_rgb(0, 98, 51)),
            );
        }
        "TN" => {
            let red = Color32::from_rgb(231, 0, 19);
            p.rect_filled(r, 0.0, red);
            p.circle_filled(r.center(), 3.0, Color32::WHITE);
            p.circle_filled(r.center(), 2.0, red);
            p.circle_filled(
                Pos2::new(r.center().x + 0.7, r.center().y),
                1.6,
                Color32::WHITE,
            );
            p.circle_filled(Pos2::new(r.center().x + 1.0, r.center().y), 0.7, red);
        }
        "EG" => {
            h_stripes(
                p,
                r,
                &[
                    Color32::from_rgb(206, 17, 38),
                    Color32::WHITE,
                    Color32::from_rgb(20, 20, 20),
                ],
            );
            p.circle_filled(r.center(), 1.1, Color32::from_rgb(192, 147, 0));
        }
        "ZA" => {
            h_stripes(
                p,
                r,
                &[
                    Color32::from_rgb(222, 56, 49),
                    Color32::from_rgb(0, 122, 77),
                    Color32::from_rgb(0, 35, 149),
                ],
            );
            let tri = vec![
                r.left_top(),
                Pos2::new(r.left() + 5.5, r.center().y),
                r.left_bottom(),
            ];
            p.add(Shape::convex_polygon(
                tri,
                Color32::from_rgb(20, 20, 20),
                Stroke::new(0.8_f32, Color32::from_rgb(255, 182, 18)),
            ));
        }
        "AR" => {
            h_stripes(
                p,
                r,
                &[
                    Color32::from_rgb(116, 172, 223),
                    Color32::WHITE,
                    Color32::from_rgb(116, 172, 223),
                ],
            );
            p.circle_filled(r.center(), 1.3, Color32::from_rgb(246, 180, 14));
        }
        "CH" => {
            p.rect_filled(r, 0.0, Color32::from_rgb(213, 43, 30));
            let c = r.center();
            p.line_segment(
                [Pos2::new(c.x - 3.0, c.y), Pos2::new(c.x + 3.0, c.y)],
                Stroke::new(2.0_f32, Color32::WHITE),
            );
            p.line_segment(
                [Pos2::new(c.x, c.y - 3.0), Pos2::new(c.x, c.y + 3.0)],
                Stroke::new(2.0_f32, Color32::WHITE),
            );
        }
        "BE" => v_stripes(
            p,
            r,
            &[
                Color32::from_rgb(20, 20, 20),
                Color32::from_rgb(253, 218, 36),
                Color32::from_rgb(239, 51, 64),
            ],
        ),
        "AT" => h_stripes(
            p,
            r,
            &[
                Color32::from_rgb(237, 41, 57),
                Color32::WHITE,
                Color32::from_rgb(237, 41, 57),
            ],
        ),
        "RO" => v_stripes(
            p,
            r,
            &[
                Color32::from_rgb(0, 43, 127),
                Color32::from_rgb(252, 209, 22),
                Color32::from_rgb(206, 17, 38),
            ],
        ),
        "PT" => {
            v_stripes_weighted(
                p,
                r,
                &[
                    (0.4, Color32::from_rgb(0, 102, 0)),
                    (0.6, Color32::from_rgb(255, 0, 0)),
                ],
            );
            p.circle_filled(
                Pos2::new(r.left() + r.width() * 0.4, r.center().y),
                1.8,
                Color32::from_rgb(255, 222, 0),
            );
        }
        "IE" => v_stripes(
            p,
            r,
            &[
                Color32::from_rgb(22, 155, 98),
                Color32::WHITE,
                Color32::from_rgb(255, 136, 62),
            ],
        ),
        "EU" => {
            p.rect_filled(r, 0.0, Color32::from_rgb(0, 51, 153));
            p.circle_stroke(
                r.center(),
                3.0,
                Stroke::new(1.0_f32, Color32::from_rgb(255, 204, 0)),
            );
        }
        _ => {
            // Clean mini badge fallback for LAN / AP / unknown codes
            let bg = if c == "LAN" {
                Color32::from_rgb(76, 118, 168)
            } else {
                Color32::from_gray(115)
            };
            p.rect_filled(r, 1.5, bg);
            let badge_txt = if c.is_empty() {
                "--"
            } else {
                &c[..c.len().min(3)]
            };
            p.text(
                r.center(),
                Align2::CENTER_CENTER,
                badge_txt,
                FontId::proportional(7.0),
                Color32::WHITE,
            );
        }
    }

    // Subtle 1px border so white stripes remain crisp on light themes.
    p.rect_stroke(
        r,
        0.5,
        Stroke::new(1.0_f32, Color32::from_rgba_unmultiplied(120, 120, 120, 160)),
        StrokeKind::Inside,
    );
}

fn h_stripes(p: &egui::Painter, r: Rect, colors: &[Color32]) {
    let h = r.height() / colors.len() as f32;
    for (i, &col) in colors.iter().enumerate() {
        let top = r.top() + h * i as f32;
        let bottom = if i + 1 == colors.len() {
            r.bottom()
        } else {
            top + h
        };
        p.rect_filled(
            Rect::from_min_max(Pos2::new(r.left(), top), Pos2::new(r.right(), bottom)),
            0.0,
            col,
        );
    }
}

fn h_stripes_weighted(p: &egui::Painter, r: Rect, bands: &[(f32, Color32)]) {
    let mut y = r.top();
    for (i, &(frac, col)) in bands.iter().enumerate() {
        let bottom = if i + 1 == bands.len() {
            r.bottom()
        } else {
            y + r.height() * frac
        };
        p.rect_filled(
            Rect::from_min_max(Pos2::new(r.left(), y), Pos2::new(r.right(), bottom)),
            0.0,
            col,
        );
        y = bottom;
    }
}

fn v_stripes(p: &egui::Painter, r: Rect, colors: &[Color32]) {
    let w = r.width() / colors.len() as f32;
    for (i, &col) in colors.iter().enumerate() {
        let left = r.left() + w * i as f32;
        let right = if i + 1 == colors.len() {
            r.right()
        } else {
            left + w
        };
        p.rect_filled(
            Rect::from_min_max(Pos2::new(left, r.top()), Pos2::new(right, r.bottom())),
            0.0,
            col,
        );
    }
}

fn v_stripes_weighted(p: &egui::Painter, r: Rect, bands: &[(f32, Color32)]) {
    let mut x = r.left();
    for (i, &(frac, col)) in bands.iter().enumerate() {
        let right = if i + 1 == bands.len() {
            r.right()
        } else {
            x + r.width() * frac
        };
        p.rect_filled(
            Rect::from_min_max(Pos2::new(x, r.top()), Pos2::new(right, r.bottom())),
            0.0,
            col,
        );
        x = right;
    }
}

fn cross(p: &egui::Painter, r: Rect, thickness: f32, color: Color32) {
    let c = r.center();
    p.line_segment(
        [Pos2::new(r.left(), c.y), Pos2::new(r.right(), c.y)],
        Stroke::new(thickness, color),
    );
    p.line_segment(
        [Pos2::new(c.x, r.top()), Pos2::new(c.x, r.bottom())],
        Stroke::new(thickness, color),
    );
}

fn nordic_cross(p: &egui::Painter, r: Rect, thickness: f32, color: Color32) {
    let cx = r.left() + r.width() * 0.36;
    let cy = r.center().y;
    p.line_segment(
        [Pos2::new(r.left(), cy), Pos2::new(r.right(), cy)],
        Stroke::new(thickness, color),
    );
    p.line_segment(
        [Pos2::new(cx, r.top()), Pos2::new(cx, r.bottom())],
        Stroke::new(thickness, color),
    );
}
