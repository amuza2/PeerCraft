//! Centralized UI palette, font discovery, table styling, and polished desktop widget helpers for PeerCraft.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use bt_core::{clamp_ui_font_size, DEFAULT_UI_FONT_SIZE};
use egui::{
    Color32, CornerRadius, FontData, FontDefinitions, FontFamily, FontId, Frame, Margin, Pos2,
    Rect, Response, RichText, Sense, Stroke, TextStyle, TextWrapMode, Ui, Vec2,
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

/// Display label for the implicit default UI font choice (`ui_font_family == None`).
pub const SYSTEM_DEFAULT_FONT_LABEL: &str = "System Default";

/// Stepped UI font size choices shown in `Preferences -> General -> Appearance`.
pub const UI_FONT_SIZE_CHOICES: &[u8] = &[10, 11, 12, 13, 14, 15, 16, 18];

/// Optional system regular-weight sans-serif TrueType font path candidates.
pub const SYSTEM_SANS_CANDIDATES: &[&str] = &[
    "/usr/share/fonts/inter/Inter-Regular.ttf",
    "/usr/share/fonts/TTF/Inter-Regular.ttf",
    "/usr/share/fonts/truetype/inter/Inter-Regular.ttf",
    "/usr/share/fonts/noto/NotoSans-Regular.ttf",
    "/usr/share/fonts/truetype/noto/NotoSans-Regular.ttf",
    "/usr/share/fonts/roboto/Roboto-Regular.ttf",
    "/usr/share/fonts/TTF/Roboto-Regular.ttf",
    "/usr/share/fonts/truetype/roboto/unhinted/RobotoTTF/Roboto-Regular.ttf",
    "/usr/share/fonts/truetype/roboto/Roboto-Regular.ttf",
    "/usr/share/fonts/TTF/DejaVuSans.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    "/usr/share/fonts/liberation/LiberationSans-Regular.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
    "/System/Library/Fonts/Supplemental/Arial.ttf",
    "C:\\Windows\\Fonts\\segoeui.ttf",
];

/// Optional system regular-weight monospace TrueType font path candidates.
pub const SYSTEM_MONO_CANDIDATES: &[&str] = &[
    "/usr/share/fonts/noto/NotoSansMono-Regular.ttf",
    "/usr/share/fonts/truetype/noto/NotoSansMono-Regular.ttf",
    "/usr/share/fonts/liberation/LiberationMono-Regular.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationMono-Regular.ttf",
    "/usr/share/fonts/TTF/DejaVuSansMono.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf",
    "/System/Library/Fonts/Supplemental/Courier New.ttf",
    "C:\\Windows\\Fonts\\consola.ttf",
];

const CUSTOM_SANS_KEY: &str = "peercraft_sans";
const CUSTOM_MONO_KEY: &str = "peercraft_mono";
const MAX_FONT_SCAN_DEPTH: usize = 5;
const MAX_NAME_TABLE_BYTES: usize = 65_536;

/// Returns `true` if the 4-byte SFNT header begins with a valid single-face TrueType/OpenType tag.
fn is_valid_sfnt_magic(bytes: &[u8]) -> bool {
    bytes.len() >= 4
        && matches!(
            &bytes[..4],
            [0x00, 0x01, 0x00, 0x00] | b"OTTO" | b"true" | b"typ1"
        )
}

fn read_u16_be(buf: &[u8], offset: usize) -> Option<u16> {
    let slice = buf.get(offset..offset.checked_add(2)?)?;
    Some(u16::from_be_bytes([slice[0], slice[1]]))
}

fn read_u32_be(buf: &[u8], offset: usize) -> Option<u32> {
    let slice = buf.get(offset..offset.checked_add(4)?)?;
    Some(u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

/// Validates that an in-memory SFNT font buffer has a valid header, in-bounds table directory,
/// and required outline font tables so `epaint` / `ab_glyph` will never panic when loading it.
fn is_valid_sfnt_font_bytes(bytes: &[u8]) -> bool {
    if bytes.len() < 12 || !is_valid_sfnt_magic(bytes) {
        return false;
    }
    let Some(num_tables) = read_u16_be(bytes, 4) else {
        return false;
    };
    if num_tables == 0 || num_tables > 512 {
        return false;
    }
    let dir_end = 12usize.saturating_add(usize::from(num_tables) * 16);
    if dir_end > bytes.len() {
        return false;
    }

    let mut has_head = false;
    let mut has_hhea = false;
    let mut has_maxp = false;
    let mut has_cmap = false;
    let mut has_hmtx = false;
    let mut has_outline = false;

    for i in 0..usize::from(num_tables) {
        let rec = 12 + i * 16;
        let Some(tag) = bytes.get(rec..rec + 4) else {
            return false;
        };
        let (Some(offset), Some(length)) =
            (read_u32_be(bytes, rec + 8), read_u32_be(bytes, rec + 12))
        else {
            return false;
        };
        let end = (offset as u64).saturating_add(length as u64);
        if end > bytes.len() as u64 {
            return false;
        }
        match tag {
            b"head" => has_head = true,
            b"hhea" => has_hhea = true,
            b"maxp" => has_maxp = true,
            b"cmap" => has_cmap = true,
            b"hmtx" => has_hmtx = true,
            b"glyf" | b"CFF " => has_outline = true,
            _ => {}
        }
    }

    has_head && has_hhea && has_maxp && has_cmap && has_hmtx && has_outline
}

struct ParsedFontMeta {
    family: String,
    subfamily: String,
}

/// Parses the SFNT `name` table bytes to extract `(family, subfamily)`.
fn parse_sfnt_name_table(data: &[u8]) -> Option<ParsedFontMeta> {
    if data.len() < 6 {
        return None;
    }
    let count = usize::from(read_u16_be(data, 2)?);
    let string_offset = usize::from(read_u16_be(data, 4)?);
    if string_offset > data.len() {
        return None;
    }

    let mut best_family: Option<(u8, String)> = None;
    let mut best_subfamily: Option<(u8, String)> = None;

    for i in 0..count {
        let rec = 6 + i * 12;
        if rec + 12 > data.len() {
            break;
        }
        let platform_id = read_u16_be(data, rec)?;
        let encoding_id = read_u16_be(data, rec + 2)?;
        let language_id = read_u16_be(data, rec + 4)?;
        let name_id = read_u16_be(data, rec + 6)?;
        let length = usize::from(read_u16_be(data, rec + 8)?);
        let offset = usize::from(read_u16_be(data, rec + 10)?);

        if !matches!(name_id, 1 | 2 | 16 | 17) || length == 0 {
            continue;
        }
        let start = string_offset.checked_add(offset)?;
        let end = start.checked_add(length)?;
        let Some(raw) = data.get(start..end) else {
            continue;
        };

        let decoded = match (platform_id, encoding_id) {
            (3, 1 | 10) | (0, _) => {
                if !raw.len().is_multiple_of(2) {
                    continue;
                }
                let units: Vec<u16> = raw
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|&c| u16::from_be_bytes(c))
                    .collect();
                String::from_utf16_lossy(&units)
            }
            (1, 0) => {
                if !raw.is_ascii() {
                    continue;
                }
                String::from_utf8_lossy(raw).into_owned()
            }
            _ => continue,
        };
        let cleaned = decoded.trim().trim_matches('\0').to_owned();
        if cleaned.is_empty() {
            continue;
        }

        let lang_rank: u8 = match (platform_id, language_id) {
            (3, 0x0409) => 4,
            (0, _) => 3,
            (3, _) => 2,
            (1, 0) => 1,
            _ => 0,
        };
        let id_bonus: u8 = if matches!(name_id, 16 | 17) { 10 } else { 0 };
        let rank = id_bonus + lang_rank;

        if matches!(name_id, 1 | 16) {
            if best_family.as_ref().is_none_or(|(r, _)| rank > *r) {
                best_family = Some((rank, cleaned));
            }
        } else if best_subfamily.as_ref().is_none_or(|(r, _)| rank > *r) {
            best_subfamily = Some((rank, cleaned));
        }
    }

    let (_, family) = best_family?;
    let subfamily = best_subfamily.map(|(_, s)| s).unwrap_or_default();
    Some(ParsedFontMeta { family, subfamily })
}

/// Validates a font file on disk and reads only its SFNT table directory and `name` table.
fn inspect_sfnt_file(path: &Path) -> Option<ParsedFontMeta> {
    let mut file = File::open(path).ok()?;
    let file_len = file.metadata().ok()?.len();
    if file_len < 12 {
        return None;
    }

    let mut hdr = [0u8; 12];
    file.read_exact(&mut hdr).ok()?;
    if !is_valid_sfnt_magic(&hdr) {
        return None;
    }
    let num_tables = read_u16_be(&hdr, 4)?;
    if num_tables == 0 || num_tables > 512 {
        return None;
    }
    let dir_bytes_len = usize::from(num_tables) * 16;
    if 12 + dir_bytes_len as u64 > file_len {
        return None;
    }

    let mut dir = vec![0u8; dir_bytes_len];
    file.read_exact(&mut dir).ok()?;

    let mut has_head = false;
    let mut has_hhea = false;
    let mut has_maxp = false;
    let mut has_cmap = false;
    let mut has_hmtx = false;
    let mut has_outline = false;
    let mut name_table: Option<(u64, usize)> = None;

    for i in 0..usize::from(num_tables) {
        let rec = i * 16;
        let tag = dir.get(rec..rec + 4)?;
        let offset = u64::from(read_u32_be(&dir, rec + 8)?);
        let length = u64::from(read_u32_be(&dir, rec + 12)?);
        if offset.saturating_add(length) > file_len {
            return None;
        }
        match tag {
            b"head" => has_head = true,
            b"hhea" => has_hhea = true,
            b"maxp" => has_maxp = true,
            b"cmap" => has_cmap = true,
            b"hmtx" => has_hmtx = true,
            b"glyf" | b"CFF " => has_outline = true,
            b"name" => name_table = Some((offset, (length as usize).min(MAX_NAME_TABLE_BYTES))),
            _ => {}
        }
    }

    if !(has_head && has_hhea && has_maxp && has_cmap && has_hmtx && has_outline) {
        return None;
    }

    if let Some((offset, len)) = name_table {
        if len >= 6 && file.seek(SeekFrom::Start(offset)).is_ok() {
            let mut buf = vec![0u8; len];
            if file.read_exact(&mut buf).is_ok() {
                if let Some(meta) = parse_sfnt_name_table(&buf) {
                    return Some(meta);
                }
            }
        }
    }

    let fallback_name = path.file_stem()?.to_string_lossy().trim().to_owned();
    if fallback_name.is_empty() {
        return None;
    }
    Some(ParsedFontMeta {
        family: fallback_name,
        subfamily: String::new(),
    })
}

/// Scores a font face's subfamily so deduplication prefers Regular/Normal upright faces over
/// Bold, Italic, Thin, or Condensed variants within the same family.
fn subfamily_regular_score(subfamily: &str, path: &Path) -> i32 {
    let sub = subfamily.to_ascii_lowercase();
    let stem = path
        .file_stem()
        .map(|s| s.to_string_lossy().to_ascii_lowercase())
        .unwrap_or_default();

    let mut score = 0;
    if sub == "regular" || sub.is_empty() {
        score += 100;
    } else if sub == "normal" || sub == "book" || sub == "roman" {
        score += 80;
    } else if sub == "medium" {
        score += 40;
    } else if sub.contains("regular") {
        score += 50;
    }

    for (needle, penalty) in [
        ("italic", 60),
        ("oblique", 60),
        ("bold", 40),
        ("black", 45),
        ("heavy", 45),
        ("thin", 35),
        ("hairline", 35),
        ("light", 25),
        ("condensed", 25),
        ("narrow", 25),
        ("compressed", 25),
        ("expanded", 20),
    ] {
        if sub.contains(needle) || stem.contains(needle) {
            score -= penalty;
        }
    }

    if stem.contains("regular") {
        score += 10;
    }
    score
}

fn default_system_font_dirs() -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    #[cfg(target_os = "macos")]
    {
        dirs.push(PathBuf::from("/System/Library/Fonts"));
        dirs.push(PathBuf::from("/Library/Fonts"));
        if let Some(home) = std::env::var_os("HOME") {
            dirs.push(PathBuf::from(home).join("Library/Fonts"));
        }
    }
    #[cfg(target_os = "windows")]
    {
        dirs.push(PathBuf::from("C:\\Windows\\Fonts"));
        if let Some(local) = std::env::var_os("LOCALAPPDATA") {
            dirs.push(PathBuf::from(local).join("Microsoft\\Windows\\Fonts"));
        }
    }
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    {
        dirs.push(PathBuf::from("/usr/share/fonts"));
        dirs.push(PathBuf::from("/usr/local/share/fonts"));
        if let Some(home) = std::env::var_os("HOME") {
            let home_path = PathBuf::from(home);
            dirs.push(home_path.join(".local/share/fonts"));
            dirs.push(home_path.join(".fonts"));
        }
    }
    dirs
}

/// Returns `true` if a font family name clearly identifies a monospace/coding typeface that
/// should be excluded from the proportional UI font selector.
fn is_monospace_font_name(family: &str) -> bool {
    let lower = family.to_ascii_lowercase();
    let without_unicode = lower.replace("unicode", "");
    [
        "mono",
        "code",
        "console",
        "consola",
        "terminal",
        "fixed",
        "courier",
        "typewriter",
    ]
    .iter()
    .any(|needle| without_unicode.contains(needle))
}

fn scan_font_dir(dir: &Path, depth: usize, found: &mut HashMap<String, (i32, PathBuf)>) {
    if depth > MAX_FONT_SCAN_DEPTH {
        return;
    }
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = fs::metadata(&path) else {
            continue;
        };
        if meta.is_dir() {
            scan_font_dir(&path, depth + 1, found);
            continue;
        }
        if !meta.is_file() {
            continue;
        }
        let is_font_ext = path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("ttf") || ext.eq_ignore_ascii_case("otf"));
        if !is_font_ext {
            continue;
        }
        let Some(parsed) = inspect_sfnt_file(&path) else {
            continue;
        };
        if is_monospace_font_name(&parsed.family) {
            continue;
        }
        let score = subfamily_regular_score(&parsed.subfamily, &path);
        match found.get_mut(&parsed.family) {
            Some((best_score, best_path)) => {
                if score > *best_score || (score == *best_score && path < *best_path) {
                    *best_score = score;
                    *best_path = path;
                }
            }
            None => {
                found.insert(parsed.family, (score, path));
            }
        }
    }
}

fn discover_fonts_in_dirs(dirs: &[PathBuf]) -> Vec<(String, PathBuf)> {
    let mut found: HashMap<String, (i32, PathBuf)> = HashMap::new();
    for dir in dirs {
        if dir.is_dir() {
            scan_font_dir(dir, 0, &mut found);
        }
    }
    let mut list: Vec<(String, PathBuf)> = found
        .into_iter()
        .map(|(family, (_, path))| (family, path))
        .collect();
    list.sort_by(|a, b| {
        a.0.to_ascii_lowercase()
            .cmp(&b.0.to_ascii_lowercase())
            .then_with(|| a.0.cmp(&b.0))
    });
    list
}

static SYSTEM_FONTS: OnceLock<Vec<(String, PathBuf)>> = OnceLock::new();
static SYSTEM_FONTS_SCAN_STARTED: AtomicBool = AtomicBool::new(false);
static SYSTEM_FONTS_WAITERS: OnceLock<Mutex<Vec<egui::Context>>> = OnceLock::new();

/// Starts a one-time background thread to scan standard OS font directories into the process-wide
/// `OnceLock` cache without ever blocking the UI thread.
///
/// Any `egui::Context` passed in `repaint_ctx` will receive `request_repaint()` as soon as the
/// scan completes so open Preferences windows update immediately.
pub fn prefetch_system_fonts(repaint_ctx: Option<egui::Context>) {
    if SYSTEM_FONTS.get().is_some() {
        return;
    }
    if let Some(ctx) = repaint_ctx {
        let waiters = SYSTEM_FONTS_WAITERS.get_or_init(|| Mutex::new(Vec::new()));
        if let Ok(mut guard) = waiters.lock() {
            if guard.len() < 8 {
                guard.push(ctx);
            }
        }
    }
    if SYSTEM_FONTS_SCAN_STARTED
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return;
    }
    let spawned = std::thread::Builder::new()
        .name("peercraft-font-scan".to_owned())
        .spawn(|| {
            let discovered = discover_fonts_in_dirs(&default_system_font_dirs());
            let _ = SYSTEM_FONTS.set(discovered);
            if let Some(waiters) = SYSTEM_FONTS_WAITERS.get() {
                if let Ok(mut guard) = waiters.lock() {
                    for ctx in guard.drain(..) {
                        ctx.request_repaint();
                    }
                }
            }
        });
    if spawned.is_err() {
        SYSTEM_FONTS_SCAN_STARTED.store(false, Ordering::Release);
    }
}

/// Returns the cached system font list if the background scan has completed, or `None` without
/// blocking the caller.
pub fn try_discovered_system_fonts() -> Option<&'static [(String, PathBuf)]> {
    SYSTEM_FONTS.get().map(Vec::as_slice)
}

/// Non-blocking lookup of a persisted UI font family name against already-discovered system fonts.
pub fn try_resolve_font_path_by_family(family: &str) -> Option<&'static Path> {
    try_discovered_system_fonts()?
        .iter()
        .find(|(name, _)| name == family)
        .map(|(_, path)| path.as_path())
}

/// Scans standard OS font directories once (cached for the process lifetime) and returns a
/// deduplicated, alphabetically sorted list of `(family_name, font_path)` entries for valid
/// `.ttf`/`.otf` outline fonts.
///
/// Prefer [`prefetch_system_fonts`] + [`try_discovered_system_fonts`] on the UI thread to avoid
/// blocking rendering while scanning font directories.
pub fn discover_system_fonts() -> &'static [(String, PathBuf)] {
    SYSTEM_FONTS
        .get_or_init(|| discover_fonts_in_dirs(&default_system_font_dirs()))
        .as_slice()
}

/// Resolves a persisted UI font family name to its discovered system font file path.
pub fn resolve_font_path_by_family(family: &str) -> Option<&'static Path> {
    discover_system_fonts()
        .iter()
        .find(|(name, _)| name == family)
        .map(|(_, path)| path.as_path())
}

/// Proportional scale factor (`>= 1.0`) for sizing modal viewports and form widths relative to
/// PeerCraft's `12px` baseline UI font size.
pub fn font_scale(ui_font_size: u8) -> f32 {
    (clamp_ui_font_size(ui_font_size) as f32 / 12.0).max(1.0)
}

/// Reads the active UI body font size (clamped to valid UI font bounds) from an [`egui::Context`].
pub fn font_size_from_ctx(ctx: &egui::Context) -> u8 {
    let px = ctx
        .style()
        .text_styles
        .get(&TextStyle::Body)
        .map(|f| f.size.round() as u8)
        .unwrap_or(DEFAULT_UI_FONT_SIZE);
    clamp_ui_font_size(px)
}

/// Scales a `[width, height]` modal size proportionally by [`font_scale`] and clamps each axis to
/// a screen-safe maximum.
pub fn scaled_modal_size(base: [f32; 2], ui_font_size: u8, max_size: [f32; 2]) -> [f32; 2] {
    let scale = font_scale(ui_font_size);
    [
        (base[0] * scale).round().min(max_size[0]),
        (base[1] * scale).round().min(max_size[1]),
    ]
}

fn load_valid_font_bytes(path: &Path) -> Option<Vec<u8>> {
    let bytes = fs::read(path).ok()?;
    if is_valid_sfnt_font_bytes(&bytes) {
        Some(bytes)
    } else {
        None
    }
}

/// Builds PeerCraft's [`FontDefinitions`] from optional proportional and monospace font bytes,
/// installing them ahead of `egui`'s bundled fallback fonts for missing glyphs.
fn build_font_definitions_from_bytes(
    proportional_ttf: Option<Vec<u8>>,
    monospace_ttf: Option<Vec<u8>>,
) -> FontDefinitions {
    let mut fonts = FontDefinitions::default();

    let installed_sans = proportional_ttf.filter(|b| is_valid_sfnt_font_bytes(b));
    if let Some(bytes) = installed_sans {
        fonts.font_data.insert(
            CUSTOM_SANS_KEY.to_owned(),
            Arc::new(FontData::from_owned(bytes)),
        );
        fonts
            .families
            .entry(FontFamily::Proportional)
            .or_default()
            .insert(0, CUSTOM_SANS_KEY.to_owned());
    }

    let installed_mono = monospace_ttf.filter(|b| is_valid_sfnt_font_bytes(b));
    if let Some(bytes) = installed_mono {
        fonts.font_data.insert(
            CUSTOM_MONO_KEY.to_owned(),
            Arc::new(FontData::from_owned(bytes)),
        );
        fonts
            .families
            .entry(FontFamily::Monospace)
            .or_default()
            .insert(0, CUSTOM_MONO_KEY.to_owned());
    }

    fonts
}

/// Builds PeerCraft's [`FontDefinitions`]:
/// - `None`: `"System Default"` — uses `egui`'s clean, lightweight proportional sans-serif
///   (`Ubuntu-Light`) and `Hack` monospace at native `1.0` scale.
/// - `Some(path)`: prepends `path` safely as the primary `Proportional` UI font, falling back
///   cleanly to `FontDefinitions::default()` if `path` is missing or invalid.
pub fn build_font_definitions(selected_font_path: Option<&Path>) -> FontDefinitions {
    let custom_proportional = selected_font_path.and_then(load_valid_font_bytes);
    build_font_definitions_from_bytes(custom_proportional, None)
}

/// Installs PeerCraft's font definitions onto an [`egui::Context`].
pub fn apply_fonts(ctx: &egui::Context, selected_font_path: Option<&Path>) {
    ctx.set_fonts(build_font_definitions(selected_font_path));
}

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
/// subtle `2-4px` widget rounding, high-contrast text, and `#0078D7` selection colors.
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
    let text_fg = if dark {
        Color32::from_rgb(230, 237, 243) // #E6EDF3
    } else {
        Color32::from_gray(72) // #484848 — softer dark gray matching classic light theme
    };
    let strong_fg = if dark {
        Color32::WHITE
    } else {
        Color32::from_gray(42) // #2A2A2A — crisp dark charcoal without harsh pure black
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
    visuals.widgets.noninteractive.fg_stroke = Stroke::new(1.0_f32, text_fg);

    visuals.widgets.inactive.corner_radius = widget_radius;
    visuals.widgets.inactive.bg_stroke = Stroke::new(1.0_f32, border);
    visuals.widgets.inactive.fg_stroke = Stroke::new(1.0_f32, text_fg);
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
    visuals.widgets.hovered.fg_stroke = Stroke::new(1.0_f32, strong_fg);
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
    visuals.widgets.active.fg_stroke = Stroke::new(1.0_f32, strong_fg);

    visuals.widgets.open.corner_radius = widget_radius;
    visuals.widgets.open.bg_stroke = Stroke::new(1.0_f32, hover_border);
    visuals.widgets.open.fg_stroke = Stroke::new(1.0_f32, strong_fg);

    visuals
}

/// Applies PeerCraft's full desktop theme (`Visuals`, crisp integer `text_styles`,
/// and compact `Spacing`).
pub fn apply_style(ctx: &egui::Context, dark: bool, ui_font_size: u8) {
    let size = clamp_ui_font_size(ui_font_size);
    let body = f32::from(size);
    let small = f32::from(size.saturating_sub(1).max(9));
    let heading = f32::from(size.saturating_add(4));

    let mut style = (*ctx.style()).clone();
    style.visuals = build_visuals(dark);
    style
        .text_styles
        .insert(TextStyle::Small, FontId::proportional(small));
    style
        .text_styles
        .insert(TextStyle::Body, FontId::proportional(body));
    style
        .text_styles
        .insert(TextStyle::Button, FontId::proportional(body));
    style
        .text_styles
        .insert(TextStyle::Monospace, FontId::monospace(body));
    style
        .text_styles
        .insert(TextStyle::Heading, FontId::proportional(heading));
    style.spacing.item_spacing = Vec2::new(6.0, 4.0);
    style.spacing.button_padding = Vec2::new(8.0, 3.0);
    style.spacing.interact_size.y = ((i32::from(size) + 8) & !1).max(20) as f32;
    style.spacing.window_margin = Margin::same(10);
    ctx.set_style(style);
}

/// Returns the active `Body` font size configured on `ui` (defaults to `DEFAULT_UI_FONT_SIZE`).
pub fn body_font_size(ui: &Ui) -> f32 {
    ui.style()
        .text_styles
        .get(&TextStyle::Body)
        .map_or(f32::from(DEFAULT_UI_FONT_SIZE), |f| f.size)
}

/// Returns the active `Small` font size configured on `ui`.
pub fn small_font_size(ui: &Ui) -> f32 {
    ui.style()
        .text_styles
        .get(&TextStyle::Small)
        .map_or(f32::from(DEFAULT_UI_FONT_SIZE - 1), |f| f.size)
}

/// Computes an even integer row height (`24.0` at `12px`, stepping by `2px` per font size step)
/// so vertically centered text always lands on whole-pixel `y` coordinates.
fn scaled_row_height(body_size: f32) -> f32 {
    let delta = (body_size.round() as i32) - 12;
    (24 + delta * 2).max(20) as f32
}

/// Computes even integer table body row height from `ui_font_size` (`24.0` at `12px`, `26.0` at `13px`).
pub fn table_row_height(ui_font_size: u8) -> f32 {
    scaled_row_height(f32::from(clamp_ui_font_size(ui_font_size)))
}

/// Computes even integer table body row height from the active `Body` font size on `ui`.
pub fn table_row_height_for_ui(ui: &Ui) -> f32 {
    scaled_row_height(body_font_size(ui))
}

/// Computes even integer table header / compact bar height from `ui_font_size` (`24.0` at `12px`).
pub fn table_header_height(ui_font_size: u8) -> f32 {
    table_row_height(ui_font_size)
}

/// Computes even integer table header height from the active `Body` font size on `ui`.
pub fn table_header_height_for_ui(ui: &Ui) -> f32 {
    table_row_height_for_ui(ui)
}

/// Computes even integer sidebar filter row height from `ui_font_size` (`24.0` at `12px`).
pub fn sidebar_row_height(ui_font_size: u8) -> f32 {
    table_row_height(ui_font_size)
}

/// Computes even integer bottom inspector tab height from `ui_font_size` (`26.0` at `12px`).
pub fn detail_tab_height(ui_font_size: u8) -> f32 {
    table_row_height(ui_font_size) + 2.0
}

/// Computes `(initial_width, min_width)` for the torrent table `Status` column, scaled cleanly
/// with `ui_font_size` so `"Downloading 99.9%"` never clips inside the status pill.
pub fn status_column_width(ui_font_size: u8) -> (f32, f32) {
    let extra = f32::from(clamp_ui_font_size(ui_font_size).saturating_sub(12)) * 10.0;
    (144.0 + extra, 124.0 + extra)
}

/// Computes toolbar search filter input width scaled with `ui_font_size` so the shortcut hint
/// (`"Filter... (Ctrl+F)"`) never clips.
pub fn toolbar_search_width(ui_font_size: u8) -> f32 {
    200.0 + f32::from(clamp_ui_font_size(ui_font_size).saturating_sub(12)) * 12.0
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

/// Returns the subtle column divider color for table headers.
pub const fn table_divider_color(dark: bool) -> Color32 {
    hairline_color(dark)
}

/// Configures scoped `egui::Visuals` for a `TableBuilder` so selected rows render
/// `#0078D7` background + `#FFFFFF` text, unselected hovered rows get crisp light/dark blue tint,
/// alternating rows use `#FFFFFF` / `#F7F9FB` (with dark-mode equivalents), and `egui_extras`
/// does not draw full-height vertical column-resize lines down through body rows.
pub fn configure_table_visuals(ui: &mut Ui, dark: bool) {
    let visuals = ui.visuals_mut();
    visuals.widgets.noninteractive.bg_stroke = Stroke::NONE;
    visuals.widgets.hovered.bg_stroke = Stroke::NONE;
    visuals.widgets.active.bg_stroke = Stroke::NONE;
    visuals.selection.bg_fill = SELECTION_BG;
    visuals.selection.stroke = Stroke::new(1.0_f32, SELECTION_FG);
    visuals.faint_bg_color = table_row_odd(dark);
    visuals.widgets.hovered.bg_fill = table_hover_bg(dark);
    visuals.panel_fill = table_row_even(dark);
    visuals.extreme_bg_color = table_row_even(dark);
}

/// Paints a crisp `1px` vertical column divider strictly inside a table header cell's right boundary.
///
/// When `resizable` is `true` and the pointer hovers near the column boundary inside the header
/// row, only this header-row divider highlights in accent blue — body rows stay completely free
/// of vertical resize lines.
pub fn paint_header_column_divider(ui: &Ui, cell_rect: Rect, resizable: bool, dark: bool) {
    let divider_x = (cell_rect.right() + 0.5 * ui.spacing().item_spacing.x).round();
    let grab_radius = ui.style().interaction.resize_grab_radius_side;
    let hovered_in_header = resizable
        && ui.ctx().pointer_latest_pos().is_some_and(|p| {
            (p.x - divider_x).abs() <= grab_radius && cell_rect.y_range().contains(p.y)
        });
    let color = if hovered_in_header {
        SELECTION_BG
    } else {
        table_divider_color(dark)
    };
    let clip = ui
        .clip_rect()
        .with_max_x(ui.clip_rect().right().max(divider_x + 1.0));
    ui.painter().with_clip_rect(clip).vline(
        divider_x,
        (cell_rect.min.y + 3.0)..=(cell_rect.max.y - 3.0),
        Stroke::new(1.0_f32, color),
    );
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
    let (rect, _) = ui.allocate_exact_size(Vec2::new(8.0, 18.0), Sense::hover());
    ui.painter().vline(
        rect.center().x.round(),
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

fn layout_single_line_truncated(
    painter: &egui::Painter,
    text: &str,
    font: FontId,
    color: Color32,
    max_width: f32,
) -> Arc<egui::Galley> {
    let mut job = egui::text::LayoutJob::single_section(
        text.to_owned(),
        egui::TextFormat::simple(font, color),
    );
    job.wrap = egui::text::TextWrapping {
        max_width: max_width.max(0.0),
        max_rows: 1,
        break_anywhere: true,
        overflow_character: Some('…'),
    };
    painter.layout_job(job)
}

/// Renders a left-aligned table cell with `8px` horizontal padding, ellipsis truncation,
/// and whole-pixel `(x, y)` galley snapping.
pub fn table_cell_left(ui: &mut Ui, text: &str, is_selected: bool) -> Response {
    let color = cell_text_color(ui, is_selected);
    let font = FontId::proportional(body_font_size(ui));
    let avail = Vec2::new(
        ui.available_width().max(0.0),
        ui.available_height().max(0.0),
    );
    let (rect, response) = ui.allocate_exact_size(avail, Sense::hover());
    let inner_w = (rect.width() - 2.0 * CELL_PAD_X).max(0.0);
    if inner_w > 0.0 && ui.is_rect_visible(rect) {
        let painter = ui.painter();
        let galley = layout_single_line_truncated(painter, text, font, color, inner_w);
        let pos = Pos2::new(
            (rect.min.x + CELL_PAD_X).round(),
            (rect.center().y - galley.size().y * 0.5).round(),
        );
        let clip = Rect::from_min_max(
            Pos2::new(rect.min.x + CELL_PAD_X, rect.min.y),
            Pos2::new(
                (rect.max.x - CELL_PAD_X).max(rect.min.x + CELL_PAD_X),
                rect.max.y,
            ),
        )
        .intersect(painter.clip_rect());
        painter.with_clip_rect(clip).galley(pos, galley, color);
    }
    response
}

/// Renders a left-aligned proportional table cell with an optional right-pinned status badge
/// (e.g. `"Streaming"`), clipping the label cleanly and snapping all coordinates to whole pixels.
pub fn table_cell_left_with_badge(
    ui: &mut Ui,
    text: &str,
    badge: Option<&str>,
    is_selected: bool,
    dark: bool,
) -> Response {
    let Some(badge_text) = badge else {
        return table_cell_left(ui, text, is_selected);
    };
    let color = cell_text_color(ui, is_selected);
    let body_size = body_font_size(ui);
    let font = FontId::proportional(body_size);
    let badge_font = FontId::proportional((body_size - 1.5).max(9.5));
    let avail = Vec2::new(
        ui.available_width().max(0.0),
        ui.available_height().max(0.0),
    );
    let (rect, response) = ui.allocate_exact_size(avail, Sense::hover());
    let inner_w = (rect.width() - 2.0 * CELL_PAD_X).max(0.0);
    if inner_w > 0.0 && ui.is_rect_visible(rect) {
        let painter = ui.painter();
        let (badge_fill, badge_fg, badge_stroke) = if is_selected {
            (
                Color32::from_rgba_unmultiplied(255, 255, 255, 42),
                SELECTION_FG,
                Color32::from_rgba_unmultiplied(255, 255, 255, 110),
            )
        } else if dark {
            (
                Color32::from_rgb(20, 74, 62),
                Color32::from_rgb(138, 240, 206),
                Color32::from_rgb(38, 128, 106),
            )
        } else {
            (
                Color32::from_rgb(220, 246, 237),
                Color32::from_rgb(12, 98, 74),
                Color32::from_rgb(122, 206, 178),
            )
        };
        let badge_galley = painter.layout_no_wrap(badge_text.to_owned(), badge_font, badge_fg);
        let badge_pad_x = 5.0;
        let badge_w = (badge_galley.size().x + 2.0 * badge_pad_x).ceil();
        let badge_h = (badge_galley.size().y + 3.0)
            .ceil()
            .min((rect.height() - 4.0).max(12.0));
        let gap = 6.0;
        let show_badge = inner_w >= badge_w + gap + 24.0;
        let text_max_w = if show_badge {
            (inner_w - badge_w - gap).max(0.0)
        } else {
            inner_w
        };

        let galley = layout_single_line_truncated(painter, text, font, color, text_max_w);
        let text_pos = Pos2::new(
            (rect.min.x + CELL_PAD_X).round(),
            (rect.center().y - galley.size().y * 0.5).round(),
        );
        let text_clip = Rect::from_min_max(
            Pos2::new(rect.min.x + CELL_PAD_X, rect.min.y),
            Pos2::new(
                (rect.min.x + CELL_PAD_X + text_max_w).max(rect.min.x + CELL_PAD_X),
                rect.max.y,
            ),
        )
        .intersect(painter.clip_rect());
        painter
            .with_clip_rect(text_clip)
            .galley(text_pos, galley, color);

        if show_badge {
            let bx = (rect.max.x - CELL_PAD_X - badge_w).round();
            let by = (rect.center().y - badge_h * 0.5).round();
            let pill = Rect::from_min_size(Pos2::new(bx, by), Vec2::new(badge_w, badge_h));
            painter.rect(
                pill,
                CornerRadius::same(3),
                badge_fill,
                Stroke::new(1.0_f32, badge_stroke),
                egui::StrokeKind::Inside,
            );
            let btext_pos = Pos2::new(
                (pill.min.x + badge_pad_x).round(),
                (pill.center().y - badge_galley.size().y * 0.5).round(),
            );
            painter.galley(btext_pos, badge_galley, badge_fg);
        }
    }
    response
}

/// Renders a right-aligned proportional numeric table cell with `8px` horizontal padding
/// and whole-pixel `(x, y)` galley snapping.
pub fn table_cell_right(ui: &mut Ui, text: &str, is_selected: bool) {
    let color = cell_text_color(ui, is_selected);
    let font = FontId::proportional(body_font_size(ui));
    let avail = Vec2::new(
        ui.available_width().max(0.0),
        ui.available_height().max(0.0),
    );
    let (rect, _) = ui.allocate_exact_size(avail, Sense::hover());
    let inner_w = (rect.width() - 2.0 * CELL_PAD_X).max(0.0);
    if inner_w > 0.0 && ui.is_rect_visible(rect) {
        let painter = ui.painter();
        let galley = layout_single_line_truncated(painter, text, font, color, inner_w);
        let pos = Pos2::new(
            (rect.max.x - CELL_PAD_X - galley.size().x).round(),
            (rect.center().y - galley.size().y * 0.5).round(),
        );
        let clip = Rect::from_min_max(
            Pos2::new(rect.min.x + CELL_PAD_X, rect.min.y),
            Pos2::new(
                (rect.max.x - CELL_PAD_X).max(rect.min.x + CELL_PAD_X),
                rect.max.y,
            ),
        )
        .intersect(painter.clip_rect());
        painter.with_clip_rect(clip).galley(pos, galley, color);
    }
}

/// Renders a horizontally centered proportional table cell (e.g. `#` queue index)
/// with whole-pixel `(x, y)` galley snapping.
pub fn table_cell_center(ui: &mut Ui, text: &str, is_selected: bool) {
    let color = cell_text_color(ui, is_selected);
    let font = FontId::proportional(body_font_size(ui));
    let avail = Vec2::new(
        ui.available_width().max(0.0),
        ui.available_height().max(0.0),
    );
    let (rect, _) = ui.allocate_exact_size(avail, Sense::hover());
    let inner_w = (rect.width() - 4.0).max(0.0);
    if inner_w > 0.0 && ui.is_rect_visible(rect) {
        let painter = ui.painter();
        let galley = layout_single_line_truncated(painter, text, font, color, inner_w);
        let pos = Pos2::new(
            (rect.center().x - galley.size().x * 0.5).round(),
            (rect.center().y - galley.size().y * 0.5).round(),
        );
        let clip = rect.intersect(painter.clip_rect());
        painter.with_clip_rect(clip).galley(pos, galley, color);
    }
}

/// Renders a crisp, pixel-snapped proportional status bar label with no half-pixel vertical drift.
pub fn status_bar_label(ui: &mut Ui, text: &str, font_size: f32) -> Response {
    let color = ui.visuals().text_color();
    let font = FontId::proportional(font_size);
    let galley = ui.painter().layout_no_wrap(text.to_owned(), font, color);
    let width = galley.size().x.ceil();
    let height = ui.available_height().max(galley.size().y.ceil());
    let (rect, response) = ui.allocate_exact_size(Vec2::new(width, height), Sense::hover());
    let pos = Pos2::new(
        rect.min.x.round(),
        (rect.center().y - galley.size().y * 0.5).round(),
    );
    ui.painter().galley(pos, galley, color);
    response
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
    let body_sz = body_font_size(ui);
    let small_sz = small_font_size(ui);
    let width = ui.available_width().max(80.0);
    let height = scaled_row_height(body_sz);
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
        Pos2::new(rect.min.x + 13.0, rect.center().y).round(),
        Vec2::splat(12.0),
    );
    let icon_color = if selected {
        active_fg
    } else {
        sidebar_icon_color(icon, ui.visuals().text_color())
    };
    icons::paint_icon(painter, icon_rect, icon, icon_color);

    // Compact proportional count badge on the right edge
    let count_text = count.to_string();
    let count_font = FontId::proportional(small_sz);
    let count_color = if selected {
        Color32::WHITE
    } else {
        ui.visuals().weak_text_color()
    };
    let count_galley = painter.layout_no_wrap(count_text, count_font, count_color);
    let badge_pad_x = 5.0;
    let badge_w = (count_galley.size().x + badge_pad_x * 2.0).ceil().max(18.0);
    let badge_h = ((small_sz.round() as i32 + 5) & !1).max(16) as f32;
    let badge_rect = Rect::from_min_size(
        Pos2::new(
            (rect.max.x - 5.0 - badge_w).round(),
            (rect.center().y - badge_h * 0.5).round(),
        ),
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
        (badge_rect.center().x - count_galley.size().x * 0.5).round(),
        (badge_rect.center().y - count_galley.size().y * 0.5).round(),
    );

    let label_x = (rect.min.x + 25.0).round();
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
    let label_font = FontId::proportional(body_sz);
    let label_galley = painter.layout_no_wrap(label.to_owned(), label_font, text_color);
    let label_pos = Pos2::new(
        label_x,
        (rect.center().y - label_galley.size().y * 0.5).round(),
    );
    let clipped_painter = painter.with_clip_rect(label_clip);
    clipped_painter.galley(label_pos, label_galley, text_color);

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
    let body_sz = body_font_size(ui);
    let font = FontId::proportional(body_sz);
    let text_color = if active {
        ui.visuals().strong_text_color()
    } else {
        ui.visuals().text_color()
    };
    let text_galley = ui
        .painter()
        .layout_no_wrap(label.to_owned(), font, text_color);

    let pad_x = 10.0;
    let icon_size = 12.0;
    let gap = 5.0;
    let width = (pad_x + icon_size + gap + text_galley.size().x + pad_x).ceil();
    let height = scaled_row_height(body_sz) + 2.0;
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
        Pos2::new(rect.min.x + pad_x + icon_size * 0.5, rect.center().y).round(),
        Vec2::splat(icon_size),
    );
    let icon_color = if active || matches!(icon, Icon::TabInfo) {
        SELECTION_BG
    } else {
        ui.visuals().text_color()
    };
    icons::paint_icon(painter, icon_rect, icon, icon_color);

    let text_pos = Pos2::new(
        (icon_rect.max.x + gap).round(),
        (rect.center().y - text_galley.size().y * 0.5).round(),
    );
    painter.galley(text_pos, text_galley, text_color);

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
    let body_sz = body_font_size(ui);
    ui.horizontal(|ui| {
        ui.label(
            RichText::new(title)
                .strong()
                .size(body_sz)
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
    let (rect, _) = ui.allocate_exact_size(Vec2::new(10.0, 14.0), Sense::hover());
    ui.painter().vline(
        rect.center().x.round(),
        rect.y_range(),
        hairline_stroke(dark),
    );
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
    let body_sz = body_font_size(ui);
    let small_sz = small_font_size(ui);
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
                        .size(body_sz + 2.0),
                );
                if let Some(sub) = subtitle {
                    ui.add_space(6.0);
                    ui.add(
                        egui::Label::new(
                            RichText::new(sub)
                                .color(Color32::from_rgba_unmultiplied(255, 255, 255, 210))
                                .size(small_sz),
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
    let body_sz = body_font_size(ui);
    ui.label(
        RichText::new(title)
            .strong()
            .size(body_sz + 1.0)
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

/// Paints a single-line centered galley snapped to whole integer `(x, y)` pixel coordinates.
pub fn paint_centered_galley(
    painter: &egui::Painter,
    rect: Rect,
    text: &str,
    font: FontId,
    color: Color32,
) {
    let galley = painter.layout_no_wrap(text.to_owned(), font, color);
    let pos = Pos2::new(
        (rect.center().x - galley.size().x * 0.5).round(),
        (rect.center().y - galley.size().y * 0.5).round(),
    );
    let clip = rect.intersect(painter.clip_rect());
    painter.with_clip_rect(clip).galley(pos, galley, color);
}

/// Helper to align centered dual-color text across a split fill/track rect on whole-pixel coordinates.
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
        let galley = painter.layout_no_wrap(text.to_owned(), font.clone(), filled_text_color);
        let pos = Pos2::new(
            (pill_rect.center().x - galley.size().x * 0.5).round(),
            (pill_rect.center().y - galley.size().y * 0.5).round(),
        );
        let left_clip = Rect::from_min_max(pill_rect.min, Pos2::new(clamped_x, pill_rect.max.y))
            .intersect(base_clip);
        painter
            .with_clip_rect(left_clip)
            .galley(pos, galley, filled_text_color);
    }

    if clamped_x < pill_rect.max.x {
        let galley = painter.layout_no_wrap(text.to_owned(), font, unfilled_text_color);
        let pos = Pos2::new(
            (pill_rect.center().x - galley.size().x * 0.5).round(),
            (pill_rect.center().y - galley.size().y * 0.5).round(),
        );
        let right_clip = Rect::from_min_max(Pos2::new(clamped_x, pill_rect.min.y), pill_rect.max)
            .intersect(base_clip);
        painter
            .with_clip_rect(right_clip)
            .galley(pos, galley, unfilled_text_color);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bt_core::{EngineSettings, MAX_UI_FONT_SIZE, MIN_UI_FONT_SIZE};

    /// Builds a minimal valid SFNT container with required table tags and an optional `name` table
    /// for deterministic unit testing of font validation and discovery.
    fn synthetic_sfnt_font(family: &str, subfamily: &str) -> Vec<u8> {
        // Build a minimal UTF-16BE Windows English `name` table (ID 1 = family, ID 2 = subfamily).
        let fam_utf16: Vec<u8> = family.encode_utf16().flat_map(u16::to_be_bytes).collect();
        let sub_utf16: Vec<u8> = subfamily
            .encode_utf16()
            .flat_map(u16::to_be_bytes)
            .collect();

        let string_offset = 6u16 + 2 * 12;
        let mut name_table = Vec::new();
        name_table.extend_from_slice(&0u16.to_be_bytes()); // format
        name_table.extend_from_slice(&2u16.to_be_bytes()); // count
        name_table.extend_from_slice(&string_offset.to_be_bytes());
        // Record 1: family (platform 3, enc 1, lang 0x0409, nameID 1)
        name_table.extend_from_slice(&3u16.to_be_bytes());
        name_table.extend_from_slice(&1u16.to_be_bytes());
        name_table.extend_from_slice(&0x0409u16.to_be_bytes());
        name_table.extend_from_slice(&1u16.to_be_bytes());
        name_table.extend_from_slice(&(fam_utf16.len() as u16).to_be_bytes());
        name_table.extend_from_slice(&0u16.to_be_bytes());
        // Record 2: subfamily (platform 3, enc 1, lang 0x0409, nameID 2)
        name_table.extend_from_slice(&3u16.to_be_bytes());
        name_table.extend_from_slice(&1u16.to_be_bytes());
        name_table.extend_from_slice(&0x0409u16.to_be_bytes());
        name_table.extend_from_slice(&2u16.to_be_bytes());
        name_table.extend_from_slice(&(sub_utf16.len() as u16).to_be_bytes());
        name_table.extend_from_slice(&(fam_utf16.len() as u16).to_be_bytes());
        name_table.extend_from_slice(&fam_utf16);
        name_table.extend_from_slice(&sub_utf16);

        let dummy = [0u8; 4];
        let tables: [(&[u8; 4], &[u8]); 7] = [
            (b"cmap", &dummy),
            (b"glyf", &dummy),
            (b"head", &dummy),
            (b"hhea", &dummy),
            (b"hmtx", &dummy),
            (b"maxp", &dummy),
            (b"name", &name_table),
        ];

        let mut out = Vec::new();
        out.extend_from_slice(&[0x00, 0x01, 0x00, 0x00]);
        out.extend_from_slice(&(tables.len() as u16).to_be_bytes());
        out.extend_from_slice(&[0u8; 6]);

        let mut next_offset = (12 + tables.len() * 16) as u32;
        for (tag, body) in &tables {
            out.extend_from_slice(*tag);
            out.extend_from_slice(&0u32.to_be_bytes());
            out.extend_from_slice(&next_offset.to_be_bytes());
            out.extend_from_slice(&(body.len() as u32).to_be_bytes());
            next_offset += body.len() as u32;
        }
        for (_, body) in &tables {
            out.extend_from_slice(body);
        }
        out
    }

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
        assert_eq!(light.text_color(), Color32::from_gray(72));
        assert_eq!(light.strong_text_color(), Color32::from_gray(42));

        let dark = build_visuals(true);
        assert_eq!(dark.selection.bg_fill, Color32::from_rgb(0, 120, 215));
        assert_eq!(dark.selection.stroke.color, Color32::WHITE);
        assert_eq!(dark.faint_bg_color, TABLE_ROW_ODD_DARK);
        assert_eq!(dark.window_stroke, hairline_stroke(true));
        assert_eq!(dark.widgets.inactive.corner_radius, CornerRadius::same(3));
        assert_eq!(dark.text_color(), Color32::from_rgb(230, 237, 243));
        assert_eq!(dark.strong_text_color(), Color32::WHITE);
    }

    #[test]
    fn ui_font_size_clamps_and_scales_text_styles_and_row_heights() {
        assert_eq!(clamp_ui_font_size(6), MIN_UI_FONT_SIZE);
        assert_eq!(clamp_ui_font_size(10), 10);
        assert_eq!(clamp_ui_font_size(13), DEFAULT_UI_FONT_SIZE);
        assert_eq!(clamp_ui_font_size(18), MAX_UI_FONT_SIZE);
        assert_eq!(clamp_ui_font_size(32), MAX_UI_FONT_SIZE);

        let ctx = egui::Context::default();
        apply_style(&ctx, false, 15);
        let style = ctx.style();
        assert_eq!(
            style.text_styles.get(&TextStyle::Body),
            Some(&FontId::proportional(15.0))
        );
        assert_eq!(
            style.text_styles.get(&TextStyle::Button),
            Some(&FontId::proportional(15.0))
        );
        assert_eq!(
            style.text_styles.get(&TextStyle::Small),
            Some(&FontId::proportional(14.0))
        );
        assert_eq!(
            style.text_styles.get(&TextStyle::Monospace),
            Some(&FontId::monospace(15.0))
        );
        assert_eq!(
            style.text_styles.get(&TextStyle::Heading),
            Some(&FontId::proportional(19.0))
        );

        // Clamping lower bound (e.g. 4 -> 10) keeps Small at 9px and Body at 10px.
        apply_style(&ctx, true, 4);
        let small_style = ctx.style();
        assert_eq!(
            small_style.text_styles.get(&TextStyle::Body),
            Some(&FontId::proportional(10.0))
        );
        assert_eq!(
            small_style.text_styles.get(&TextStyle::Small),
            Some(&FontId::proportional(9.0))
        );

        // Row/header/sidebar/tab heights are strictly even integers (24px at 12px, stepping by 2px)
        // so vertically centered text always lands on whole-pixel coordinates.
        assert_eq!(table_row_height(12), 24.0);
        assert_eq!(table_row_height(13), 26.0);
        assert_eq!(table_header_height(12), 24.0);
        assert_eq!(sidebar_row_height(12), 24.0);
        assert_eq!(detail_tab_height(12), 26.0);
        for sz in MIN_UI_FONT_SIZE..=MAX_UI_FONT_SIZE {
            assert_eq!(table_row_height(sz) % 2.0, 0.0);
            assert_eq!(table_header_height(sz) % 2.0, 0.0);
            assert_eq!(sidebar_row_height(sz) % 2.0, 0.0);
            assert_eq!(detail_tab_height(sz) % 2.0, 0.0);
        }
        assert!(table_row_height(16) > table_row_height(12));
        assert!(table_row_height(18) > table_row_height(16));

        // Status column & search input widths scale cleanly with font size.
        assert_eq!(status_column_width(12), (144.0, 124.0));
        assert!(status_column_width(13).0 > status_column_width(12).0);
        assert!(status_column_width(18).0 > status_column_width(13).0);
        assert_eq!(toolbar_search_width(12), 200.0);
        assert!(toolbar_search_width(13) > toolbar_search_width(12));
    }

    #[test]
    fn build_font_definitions_prepends_valid_sfnt_and_falls_back_on_missing_or_invalid_path() {
        let valid_ttf = synthetic_sfnt_font("Test Sans", "Regular");
        let valid_mono = synthetic_sfnt_font("Test Mono", "Regular");

        let with_custom =
            build_font_definitions_from_bytes(Some(valid_ttf.clone()), Some(valid_mono));
        assert!(with_custom.font_data.contains_key(CUSTOM_SANS_KEY));
        assert!(with_custom.font_data.contains_key(CUSTOM_MONO_KEY));
        assert_eq!(
            with_custom
                .families
                .get(&FontFamily::Proportional)
                .and_then(|v| v.first())
                .map(String::as_str),
            Some(CUSTOM_SANS_KEY)
        );
        assert_eq!(
            with_custom
                .families
                .get(&FontFamily::Monospace)
                .and_then(|v| v.first())
                .map(String::as_str),
            Some(CUSTOM_MONO_KEY)
        );

        // Invalid bytes fall back safely to bundled Ubuntu-Light with default FontTweak (1.0 / 0.0).
        let fallback_bytes = build_font_definitions_from_bytes(Some(b"not-a-font".to_vec()), None);
        assert!(!fallback_bytes.font_data.contains_key(CUSTOM_SANS_KEY));
        let ubuntu_tweak = fallback_bytes
            .font_data
            .get("Ubuntu-Light")
            .map(|d| (d.tweak.scale, d.tweak.y_offset_factor))
            .unwrap_or_default();
        assert!((ubuntu_tweak.0 - 1.0).abs() < f32::EPSILON);
        assert!(ubuntu_tweak.1.abs() < f32::EPSILON);

        // System Default uses egui's clean built-in proportional sans-serif (Ubuntu-Light) and Hack mono.
        let default_defs = build_font_definitions(None);
        assert!(!default_defs.font_data.contains_key(CUSTOM_SANS_KEY));
        assert!(!default_defs.font_data.contains_key(CUSTOM_MONO_KEY));
        assert_eq!(
            default_defs
                .families
                .get(&FontFamily::Proportional)
                .and_then(|v| v.first())
                .map(String::as_str),
            Some("Ubuntu-Light")
        );

        // Missing or invalid custom font path falls back cleanly to System Default without panicking.
        let missing = Path::new("/nonexistent/peercraft_missing_font_file.ttf");
        let fallback_defs = build_font_definitions(Some(missing));
        assert_eq!(
            fallback_defs.families.get(&FontFamily::Proportional),
            default_defs.families.get(&FontFamily::Proportional)
        );

        // Test temp dir discovery & preference for Regular over Bold + invalid file rejection.
        let tmp =
            std::env::temp_dir().join(format!("peercraft_font_scan_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).expect("create temp font dir");
        fs::write(
            tmp.join("Alpha-Bold.ttf"),
            synthetic_sfnt_font("Alpha UI", "Bold"),
        )
        .expect("write bold font");
        fs::write(
            tmp.join("Alpha-Regular.ttf"),
            synthetic_sfnt_font("Alpha UI", "Regular"),
        )
        .expect("write regular font");
        fs::write(
            tmp.join("JetBrainsMono-Regular.ttf"),
            synthetic_sfnt_font("JetBrains Mono", "Regular"),
        )
        .expect("write mono font");
        fs::write(
            tmp.join("FiraCode-Regular.ttf"),
            synthetic_sfnt_font("Fira Code", "Regular"),
        )
        .expect("write code font");
        fs::write(
            tmp.join("ArialUnicode-Regular.ttf"),
            synthetic_sfnt_font("Arial Unicode MS", "Regular"),
        )
        .expect("write unicode proportional font");
        fs::write(tmp.join("Corrupt.ttf"), b"not-an-sfnt").expect("write corrupt font");

        let discovered = discover_fonts_in_dirs(std::slice::from_ref(&tmp));
        assert_eq!(discovered.len(), 2);
        assert_eq!(discovered[0].0, "Alpha UI");
        assert!(discovered[0].1.ends_with("Alpha-Regular.ttf"));
        assert_eq!(discovered[1].0, "Arial Unicode MS");
        assert!(!is_monospace_font_name("Inter"));
        assert!(!is_monospace_font_name("Arial Unicode MS"));
        assert!(is_monospace_font_name("DejaVu Sans Mono"));
        assert!(is_monospace_font_name("Fira Code"));
        assert!(is_monospace_font_name("Courier New"));
        assert!(is_monospace_font_name("Lucida Console"));
        assert!(is_monospace_font_name("Terminus Terminal"));
        assert!(is_monospace_font_name("Fixedsys"));
        assert!(is_monospace_font_name("American Typewriter"));

        // Invalid file path passed to build_font_definitions falls back cleanly.
        let bad_path_defs = build_font_definitions(Some(&tmp.join("Corrupt.ttf")));
        assert_eq!(
            bad_path_defs.families.get(&FontFamily::Proportional),
            default_defs.families.get(&FontFamily::Proportional)
        );

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn configure_table_visuals_clears_vertical_resize_hover_strokes() {
        let ctx = egui::Context::default();
        apply_style(&ctx, false, DEFAULT_UI_FONT_SIZE);
        let _ = ctx.run(egui::RawInput::default(), |ctx| {
            egui::CentralPanel::default().show(ctx, |ui| {
                configure_table_visuals(ui, false);
                let v = ui.visuals();
                assert_eq!(v.widgets.noninteractive.bg_stroke, Stroke::NONE);
                assert_eq!(v.widgets.hovered.bg_stroke, Stroke::NONE);
                assert_eq!(v.widgets.active.bg_stroke, Stroke::NONE);
            });
        });
    }

    #[test]
    fn settings_font_preferences_roundtrip_and_default_cleanly() {
        let default_settings = EngineSettings::default();
        assert_eq!(default_settings.ui_font_family, None);
        assert_eq!(default_settings.ui_font_size, DEFAULT_UI_FONT_SIZE);

        let custom = EngineSettings {
            ui_font_family: Some("DejaVu Sans".to_owned()),
            ui_font_size: 14,
            dark_mode: true,
            ..EngineSettings::default()
        };
        let roundtripped = EngineSettings::decode(&custom.encode());
        assert_eq!(roundtripped.ui_font_family.as_deref(), Some("DejaVu Sans"));
        assert_eq!(roundtripped.ui_font_size, 14);
        assert!(roundtripped.dark_mode);
    }

    #[test]
    fn font_scale_and_scaled_modal_size_scale_proportionally_and_clamp() {
        assert!((font_scale(10) - 1.0).abs() < f32::EPSILON);
        assert!((font_scale(12) - 1.0).abs() < f32::EPSILON);
        assert!((font_scale(15) - 1.25).abs() < f32::EPSILON);
        assert!((font_scale(18) - 1.5).abs() < f32::EPSILON);

        assert_eq!(
            scaled_modal_size([680.0, 500.0], 12, [980.0, 720.0]),
            [680.0, 500.0]
        );
        assert_eq!(
            scaled_modal_size([680.0, 500.0], 14, [980.0, 720.0]),
            [793.0, 583.0]
        );
        // At 18px (1.5x), 680*1.5 = 1020 and 500*1.5 = 750 both clamp cleanly to screen-safe max.
        assert_eq!(
            scaled_modal_size([680.0, 500.0], 18, [980.0, 720.0]),
            [980.0, 720.0]
        );
    }
}
