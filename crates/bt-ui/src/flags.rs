//! Crisp 18x12 vector country flags rendered via `egui::Painter` (zero binary assets,
//! zero Unicode emoji dependency).

use std::borrow::Cow;
use std::f32::consts::TAU;

use egui::{Align2, Color32, FontId, Pos2, Rect, Sense, Shape, Stroke, StrokeKind, Vec2};

const FLAG_W: f32 = 18.0;
const FLAG_H: f32 = 12.0;

// Shared vexillological color palette
const WHITE: Color32 = Color32::WHITE;
const BLACK: Color32 = Color32::from_rgb(20, 20, 20);
const RED: Color32 = Color32::from_rgb(206, 17, 38);
const BRIGHT_RED: Color32 = Color32::from_rgb(227, 10, 23);
const CRIMSON: Color32 = Color32::from_rgb(188, 0, 45);
const DARK_RED: Color32 = Color32::from_rgb(158, 27, 50);
const MAROON: Color32 = Color32::from_rgb(138, 21, 56);
const ORANGE: Color32 = Color32::from_rgb(245, 130, 32);
const SAFFRON: Color32 = Color32::from_rgb(255, 153, 51);
const YELLOW: Color32 = Color32::from_rgb(252, 209, 22);
const GOLD: Color32 = Color32::from_rgb(246, 180, 14);
const GREEN: Color32 = Color32::from_rgb(0, 146, 70);
const DARK_GREEN: Color32 = Color32::from_rgb(0, 102, 51);
const SAUDI_GREEN: Color32 = Color32::from_rgb(0, 108, 53);
const EMERALD: Color32 = Color32::from_rgb(0, 122, 77);
const TEAL: Color32 = Color32::from_rgb(0, 120, 94);
const AQUA: Color32 = Color32::from_rgb(0, 171, 194);
const SKY: Color32 = Color32::from_rgb(108, 172, 228);
const LIGHT_BLUE: Color32 = Color32::from_rgb(0, 149, 218);
const BLUE: Color32 = Color32::from_rgb(0, 71, 160);
const ROYAL_BLUE: Color32 = Color32::from_rgb(0, 56, 168);
const NAVY: Color32 = Color32::from_rgb(1, 33, 105);
const US_BLUE: Color32 = Color32::from_rgb(60, 59, 110);
const BROWN: Color32 = Color32::from_rgb(122, 82, 48);
const GREY: Color32 = Color32::from_rgb(150, 154, 160);

/// Returns `true` if `code` represents a resolved country or `"LAN"` (as opposed to blank / `"--"`).
pub fn is_known_country_or_lan(code: &str) -> bool {
    let trimmed = code.trim();
    if trimmed.is_empty() || trimmed == "--" {
        return false;
    }
    if trimmed.eq_ignore_ascii_case("LAN") {
        return true;
    }
    let bytes = trimmed.as_bytes();
    bytes.len() == 2 && bytes[0].is_ascii_alphabetic() && bytes[1].is_ascii_alphabetic()
}

/// Returns `true` if `code` has a dedicated colored vector flag graphic (rather than falling back
/// to a 2-letter text badge). Case-insensitive and ignores surrounding whitespace.
pub fn has_flag_graphic(code: &str) -> bool {
    flag_pattern(code).is_some()
}

/// Maps an ISO 3166-1 alpha-2 country code (or `"LAN"` / `"EU"` / `"AP"`) to a full display name.
///
/// Any unrecognized valid two-letter ASCII code falls back to the uppercase 2-letter code rather
/// than `"Unknown"`. Blank or `"--"` values return `"Unknown"`.
pub fn country_name(code: &str) -> Cow<'static, str> {
    let trimmed = code.trim();
    if trimmed.is_empty() || trimmed == "--" {
        return Cow::Borrowed("Unknown");
    }
    let upper = trimmed.to_ascii_uppercase();
    if let Some(name) = iso2_country_name(upper.as_str()) {
        return Cow::Borrowed(name);
    }
    let bytes = upper.as_bytes();
    if bytes.len() == 2 && bytes[0].is_ascii_uppercase() && bytes[1].is_ascii_uppercase() {
        Cow::Owned(upper)
    } else {
        Cow::Borrowed("Unknown")
    }
}

fn iso2_country_name(code: &str) -> Option<&'static str> {
    Some(match code {
        "AD" => "Andorra",
        "AE" => "United Arab Emirates",
        "AF" => "Afghanistan",
        "AG" => "Antigua and Barbuda",
        "AI" => "Anguilla",
        "AL" => "Albania",
        "AM" => "Armenia",
        "AO" => "Angola",
        "AQ" => "Antarctica",
        "AR" => "Argentina",
        "AS" => "American Samoa",
        "AT" => "Austria",
        "AU" => "Australia",
        "AW" => "Aruba",
        "AX" => "Aland Islands",
        "AZ" => "Azerbaijan",
        "BA" => "Bosnia and Herzegovina",
        "BB" => "Barbados",
        "BD" => "Bangladesh",
        "BE" => "Belgium",
        "BF" => "Burkina Faso",
        "BG" => "Bulgaria",
        "BH" => "Bahrain",
        "BI" => "Burundi",
        "BJ" => "Benin",
        "BL" => "Saint Barthelemy",
        "BM" => "Bermuda",
        "BN" => "Brunei",
        "BO" => "Bolivia",
        "BQ" => "Caribbean Netherlands",
        "BR" => "Brazil",
        "BS" => "Bahamas",
        "BT" => "Bhutan",
        "BV" => "Bouvet Island",
        "BW" => "Botswana",
        "BY" => "Belarus",
        "BZ" => "Belize",
        "CA" => "Canada",
        "CC" => "Cocos Islands",
        "CD" => "DR Congo",
        "CF" => "Central African Republic",
        "CG" => "Republic of the Congo",
        "CH" => "Switzerland",
        "CI" => "Cote d'Ivoire",
        "CK" => "Cook Islands",
        "CL" => "Chile",
        "CM" => "Cameroon",
        "CN" => "China",
        "CO" => "Colombia",
        "CR" => "Costa Rica",
        "CU" => "Cuba",
        "CV" => "Cabo Verde",
        "CW" => "Curacao",
        "CX" => "Christmas Island",
        "CY" => "Cyprus",
        "CZ" => "Czechia",
        "DE" => "Germany",
        "DJ" => "Djibouti",
        "DK" => "Denmark",
        "DM" => "Dominica",
        "DO" => "Dominican Republic",
        "DZ" => "Algeria",
        "EC" => "Ecuador",
        "EE" => "Estonia",
        "EG" => "Egypt",
        "EH" => "Western Sahara",
        "ER" => "Eritrea",
        "ES" => "Spain",
        "ET" => "Ethiopia",
        "FI" => "Finland",
        "FJ" => "Fiji",
        "FK" => "Falkland Islands",
        "FM" => "Micronesia",
        "FO" => "Faroe Islands",
        "FR" => "France",
        "GA" => "Gabon",
        "GB" => "United Kingdom",
        "GD" => "Grenada",
        "GE" => "Georgia",
        "GF" => "French Guiana",
        "GG" => "Guernsey",
        "GH" => "Ghana",
        "GI" => "Gibraltar",
        "GL" => "Greenland",
        "GM" => "Gambia",
        "GN" => "Guinea",
        "GP" => "Guadeloupe",
        "GQ" => "Equatorial Guinea",
        "GR" => "Greece",
        "GS" => "South Georgia",
        "GT" => "Guatemala",
        "GU" => "Guam",
        "GW" => "Guinea-Bissau",
        "GY" => "Guyana",
        "HK" => "Hong Kong",
        "HM" => "Heard and McDonald Islands",
        "HN" => "Honduras",
        "HR" => "Croatia",
        "HT" => "Haiti",
        "HU" => "Hungary",
        "ID" => "Indonesia",
        "IE" => "Ireland",
        "IL" => "Israel",
        "IM" => "Isle of Man",
        "IN" => "India",
        "IO" => "British Indian Ocean Territory",
        "IQ" => "Iraq",
        "IR" => "Iran",
        "IS" => "Iceland",
        "IT" => "Italy",
        "JE" => "Jersey",
        "JM" => "Jamaica",
        "JO" => "Jordan",
        "JP" => "Japan",
        "KE" => "Kenya",
        "KG" => "Kyrgyzstan",
        "KH" => "Cambodia",
        "KI" => "Kiribati",
        "KM" => "Comoros",
        "KN" => "Saint Kitts and Nevis",
        "KP" => "North Korea",
        "KR" => "South Korea",
        "KW" => "Kuwait",
        "KY" => "Cayman Islands",
        "KZ" => "Kazakhstan",
        "LA" => "Laos",
        "LB" => "Lebanon",
        "LC" => "Saint Lucia",
        "LI" => "Liechtenstein",
        "LK" => "Sri Lanka",
        "LR" => "Liberia",
        "LS" => "Lesotho",
        "LT" => "Lithuania",
        "LU" => "Luxembourg",
        "LV" => "Latvia",
        "LY" => "Libya",
        "MA" => "Morocco",
        "MC" => "Monaco",
        "MD" => "Moldova",
        "ME" => "Montenegro",
        "MF" => "Saint Martin",
        "MG" => "Madagascar",
        "MH" => "Marshall Islands",
        "MK" => "North Macedonia",
        "ML" => "Mali",
        "MM" => "Myanmar",
        "MN" => "Mongolia",
        "MO" => "Macao",
        "MP" => "Northern Mariana Islands",
        "MQ" => "Martinique",
        "MR" => "Mauritania",
        "MS" => "Montserrat",
        "MT" => "Malta",
        "MU" => "Mauritius",
        "MV" => "Maldives",
        "MW" => "Malawi",
        "MX" => "Mexico",
        "MY" => "Malaysia",
        "MZ" => "Mozambique",
        "NA" => "Namibia",
        "NC" => "New Caledonia",
        "NE" => "Niger",
        "NF" => "Norfolk Island",
        "NG" => "Nigeria",
        "NI" => "Nicaragua",
        "NL" => "Netherlands",
        "NO" => "Norway",
        "NP" => "Nepal",
        "NR" => "Nauru",
        "NU" => "Niue",
        "NZ" => "New Zealand",
        "OM" => "Oman",
        "PA" => "Panama",
        "PE" => "Peru",
        "PF" => "French Polynesia",
        "PG" => "Papua New Guinea",
        "PH" => "Philippines",
        "PK" => "Pakistan",
        "PL" => "Poland",
        "PM" => "Saint Pierre and Miquelon",
        "PN" => "Pitcairn Islands",
        "PR" => "Puerto Rico",
        "PS" => "Palestine",
        "PT" => "Portugal",
        "PW" => "Palau",
        "PY" => "Paraguay",
        "QA" => "Qatar",
        "RE" => "Reunion",
        "RO" => "Romania",
        "RS" => "Serbia",
        "RU" => "Russia",
        "RW" => "Rwanda",
        "SA" => "Saudi Arabia",
        "SB" => "Solomon Islands",
        "SC" => "Seychelles",
        "SD" => "Sudan",
        "SE" => "Sweden",
        "SG" => "Singapore",
        "SH" => "Saint Helena",
        "SI" => "Slovenia",
        "SJ" => "Svalbard and Jan Mayen",
        "SK" => "Slovakia",
        "SL" => "Sierra Leone",
        "SM" => "San Marino",
        "SN" => "Senegal",
        "SO" => "Somalia",
        "SR" => "Suriname",
        "SS" => "South Sudan",
        "ST" => "Sao Tome and Principe",
        "SV" => "El Salvador",
        "SX" => "Sint Maarten",
        "SY" => "Syria",
        "SZ" => "Eswatini",
        "TC" => "Turks and Caicos Islands",
        "TD" => "Chad",
        "TF" => "French Southern Territories",
        "TG" => "Togo",
        "TH" => "Thailand",
        "TJ" => "Tajikistan",
        "TK" => "Tokelau",
        "TL" => "Timor-Leste",
        "TM" => "Turkmenistan",
        "TN" => "Tunisia",
        "TO" => "Tonga",
        "TR" => "Turkey",
        "TT" => "Trinidad and Tobago",
        "TV" => "Tuvalu",
        "TW" => "Taiwan",
        "TZ" => "Tanzania",
        "UA" => "Ukraine",
        "UG" => "Uganda",
        "UM" => "U.S. Outlying Islands",
        "US" => "United States",
        "UY" => "Uruguay",
        "UZ" => "Uzbekistan",
        "VA" => "Vatican City",
        "VC" => "Saint Vincent and the Grenadines",
        "VE" => "Venezuela",
        "VG" => "British Virgin Islands",
        "VI" => "U.S. Virgin Islands",
        "VN" => "Vietnam",
        "VU" => "Vanuatu",
        "WF" => "Wallis and Futuna",
        "WS" => "Samoa",
        "XK" => "Kosovo",
        "YE" => "Yemen",
        "YT" => "Mayotte",
        "ZA" => "South Africa",
        "ZM" => "Zambia",
        "ZW" => "Zimbabwe",
        "EU" => "European Union",
        "AP" => "Asia-Pacific",
        "LAN" => "Local Network",
        _ => return None,
    })
}

/// Allocates and paints a crisp 18x12 rectangular flag (with a subtle 1px border)
/// for `code`, returning its `egui::Response` for optional hover tooltips.
pub fn inline_flag(ui: &mut egui::Ui, code: &str) -> egui::Response {
    let (rect, resp) = ui.allocate_exact_size(Vec2::new(FLAG_W, FLAG_H), Sense::hover());
    paint_flag(ui.painter(), rect, code);
    resp
}

#[derive(Clone, Copy)]
enum Emblem {
    None,
    Disc(Color32, f32),
    OffsetDisc(Color32, f32, f32),
    Ring(Color32, f32),
    Star(Color32),
    CantonStar(Color32),
    CantonDots(Color32),
    CantonCrescent(Color32),
    CantonCross(Color32),
    Crescent {
        color: Color32,
        x_frac: f32,
        radius: f32,
    },
    DiscCrescent {
        disc: Color32,
        crescent: Color32,
    },
    HoistStar(Color32),
    HoistCrescent(Color32),
    Crest(Color32),
    HoistCrest(Color32),
    DoubleDot(Color32),
    TripleDot(Color32),
    SaudiScript,
    BrazilDiamond,
    Taegeuk,
    SunRays(Color32),
    BorderedInner {
        inset: Color32,
        center: Color32,
        crescent: bool,
    },
    StLuciaTriangles,
    Crosslets(Color32),
    FlyStars(Color32),
    RisingSun {
        color: Color32,
        y_frac: f32,
        x_frac: f32,
    },
    PanamaStars,
    BurundiDisc,
    KazakhOrnament,
    UzbekTrim,
    MicronesiaStars,
    ArubaStripes,
    CuracaoStripe,
    LowerRedBand,
    CentralRedBar,
    SriLankaPanels,
    VaticanKeys,
    MaltaCross,
    NauruStar,
    MarshallRay,
    GuyanaInner,
    TimorInner,
}

#[derive(Clone, Copy)]
enum SpecialFlag {
    SouthAfrica,
    Seychelles,
    Grenada,
    Nepal,
    Zambia,
    Antigua,
    Bosnia,
    Greenland,
    Uganda,
    Kuwait,
    Qatar,
    Bahrain,
}

#[derive(Clone, Copy)]
enum FlagPattern {
    Solid(Color32, Emblem),
    H2(Color32, Color32, Emblem),
    H2W([(f32, Color32); 2], Emblem),
    H3([Color32; 3], Emblem),
    H3W([(f32, Color32); 3], Emblem),
    H4([Color32; 4], Emblem),
    H5([(f32, Color32); 5], Emblem),
    V2(Color32, Color32, Emblem),
    V2W([(f32, Color32); 2], Emblem),
    V3([Color32; 3], Emblem),
    V3W([(f32, Color32); 3], Emblem),
    NordicCross {
        bg: Color32,
        outer: Option<Color32>,
        inner: Color32,
    },
    SymmetricCross {
        bg: Color32,
        outer: Option<Color32>,
        inner: Color32,
        full: bool,
        emblem: Emblem,
    },
    Quartered {
        tl: Color32,
        tr: Color32,
        bl: Color32,
        br: Color32,
        cross: Option<Color32>,
        emblem: Emblem,
    },
    CantonStripes {
        stripes: [Color32; 2],
        count: u8,
        canton: Color32,
        emblem: Emblem,
    },
    CantonSolid {
        top: Color32,
        bottom: Color32,
        canton: Color32,
        emblem: Emblem,
    },
    UnionJack,
    UnionCanton {
        bg: Color32,
        fly: Emblem,
    },
    HoistBar {
        hoist_frac: f32,
        hoist: Color32,
        bands: &'static [(f32, Color32)],
        emblem: Emblem,
    },
    TriangleLeft {
        bands: &'static [(f32, Color32)],
        tri_outer: Option<Color32>,
        tri: Color32,
        emblem: Emblem,
    },
    Diagonal {
        top_left: Color32,
        bottom_right: Color32,
        band_outer: Option<Color32>,
        band: Option<Color32>,
        rising: bool,
        emblem: Emblem,
    },
    Saltire {
        top_bottom: Color32,
        left_right: Color32,
        cross: Color32,
        emblem: Emblem,
    },
    Special(SpecialFlag),
}

// Reusable band definitions for hoist-bar and hoist-triangle flags
const BANDS_UAE: &[(f32, Color32)] = &[(0.333, DARK_GREEN), (0.334, WHITE), (0.333, BLACK)];
const BANDS_OMAN: &[(f32, Color32)] = &[(0.333, WHITE), (0.334, RED), (0.333, GREEN)];
const BANDS_BENIN: &[(f32, Color32)] = &[(0.5, YELLOW), (0.5, RED)];
const BANDS_MADAGASCAR: &[(f32, Color32)] = &[(0.5, BRIGHT_RED), (0.5, GREEN)];
const BANDS_GW: &[(f32, Color32)] = &[(0.5, YELLOW), (0.5, GREEN)];
const BANDS_BY: &[(f32, Color32)] = &[(0.667, RED), (0.333, GREEN)];
const BANDS_PK: &[(f32, Color32)] = &[(1.0, DARK_GREEN)];
const BANDS_TM: &[(f32, Color32)] = &[(1.0, GREEN)];
const BANDS_CZ: &[(f32, Color32)] = &[(0.5, WHITE), (0.5, RED)];
const BANDS_PH: &[(f32, Color32)] = &[(0.5, ROYAL_BLUE), (0.5, RED)];
const BANDS_DJ: &[(f32, Color32)] = &[(0.5, SKY), (0.5, GREEN)];
const BANDS_BS: &[(f32, Color32)] = &[(0.333, AQUA), (0.334, YELLOW), (0.333, AQUA)];
const BANDS_GQ: &[(f32, Color32)] = &[(0.333, GREEN), (0.334, WHITE), (0.333, RED)];
const BANDS_PS: &[(f32, Color32)] = &[(0.333, BLACK), (0.334, WHITE), (0.333, DARK_GREEN)];
const BANDS_SD: &[(f32, Color32)] = &[(0.333, RED), (0.334, WHITE), (0.333, BLACK)];
const BANDS_CU: &[(f32, Color32)] = &[
    (0.2, ROYAL_BLUE),
    (0.2, WHITE),
    (0.2, ROYAL_BLUE),
    (0.2, WHITE),
    (0.2, ROYAL_BLUE),
];
const BANDS_PR: &[(f32, Color32)] = &[
    (0.2, RED),
    (0.2, WHITE),
    (0.2, RED),
    (0.2, WHITE),
    (0.2, RED),
];
const BANDS_KM: &[(f32, Color32)] = &[(0.25, YELLOW), (0.25, WHITE), (0.25, RED), (0.25, BLUE)];
const BANDS_SS: &[(f32, Color32)] = &[
    (0.28, BLACK),
    (0.06, WHITE),
    (0.32, RED),
    (0.06, WHITE),
    (0.28, DARK_GREEN),
];
const BANDS_MZ: &[(f32, Color32)] = &[
    (0.28, TEAL),
    (0.06, WHITE),
    (0.32, BLACK),
    (0.06, WHITE),
    (0.28, YELLOW),
];
const BANDS_ST: &[(f32, Color32)] = &[(0.28, GREEN), (0.44, YELLOW), (0.28, GREEN)];
const BANDS_VU: &[(f32, Color32)] = &[
    (0.42, RED),
    (0.04, BLACK),
    (0.08, YELLOW),
    (0.04, BLACK),
    (0.42, DARK_GREEN),
];
const BANDS_ZW: &[(f32, Color32)] = &[
    (0.143, GREEN),
    (0.143, YELLOW),
    (0.143, RED),
    (0.142, BLACK),
    (0.143, RED),
    (0.143, YELLOW),
    (0.143, GREEN),
];
const BANDS_ER: &[(f32, Color32)] = &[(0.5, GREEN), (0.5, LIGHT_BLUE)];
const BANDS_RED: &[(f32, Color32)] = &[(1.0, RED)];
const BANDS_GREEN: &[(f32, Color32)] = &[(1.0, GREEN)];

fn normalize_iso2(code: &str) -> Option<[u8; 2]> {
    let bytes = code.trim().as_bytes();
    if bytes.len() == 2 && bytes[0].is_ascii_alphabetic() && bytes[1].is_ascii_alphabetic() {
        Some([bytes[0].to_ascii_uppercase(), bytes[1].to_ascii_uppercase()])
    } else {
        None
    }
}

fn flag_pattern(code: &str) -> Option<FlagPattern> {
    use Emblem as E;
    use FlagPattern as P;
    use SpecialFlag as S;

    let iso = normalize_iso2(code)?;
    Some(match &iso {
        // A
        b"AD" => P::V3([ROYAL_BLUE, YELLOW, RED], E::Crest(GOLD)),
        b"AE" => P::HoistBar {
            hoist_frac: 0.26,
            hoist: RED,
            bands: BANDS_UAE,
            emblem: E::None,
        },
        b"AF" => P::V3([BLACK, RED, DARK_GREEN], E::Crest(WHITE)),
        b"AG" => P::Special(S::Antigua),
        b"AL" => P::Solid(BRIGHT_RED, E::Crest(BLACK)),
        b"AM" => P::H3([RED, ROYAL_BLUE, ORANGE], E::None),
        b"AO" => P::H2(RED, BLACK, E::Crest(YELLOW)),
        b"AQ" => P::Solid(SKY, E::Crest(WHITE)),
        b"AR" => P::H3([SKY, WHITE, SKY], E::Disc(GOLD, 1.4)),
        b"AT" => P::H3([BRIGHT_RED, WHITE, BRIGHT_RED], E::None),
        b"AU" => P::UnionCanton {
            bg: NAVY,
            fly: E::FlyStars(WHITE),
        },
        b"AW" => P::Solid(LIGHT_BLUE, E::ArubaStripes),
        b"AX" => P::NordicCross {
            bg: BLUE,
            outer: Some(YELLOW),
            inner: RED,
        },
        b"AZ" => P::H3(
            [LIGHT_BLUE, RED, GREEN],
            E::Crescent {
                color: WHITE,
                x_frac: 0.48,
                radius: 1.5,
            },
        ),
        // B
        b"BA" => P::Special(S::Bosnia),
        b"BB" => P::V3([NAVY, GOLD, NAVY], E::Crest(BLACK)),
        b"BD" => P::Solid(DARK_GREEN, E::OffsetDisc(CRIMSON, 0.45, 3.0)),
        b"BE" => P::V3([BLACK, YELLOW, BRIGHT_RED], E::None),
        b"BF" => P::H2(RED, GREEN, E::Star(YELLOW)),
        b"BG" => P::H3([WHITE, GREEN, RED], E::None),
        b"BH" => P::Special(S::Bahrain),
        b"BI" => P::Saltire {
            top_bottom: RED,
            left_right: GREEN,
            cross: WHITE,
            emblem: E::BurundiDisc,
        },
        b"BJ" => P::HoistBar {
            hoist_frac: 0.38,
            hoist: GREEN,
            bands: BANDS_BENIN,
            emblem: E::None,
        },
        b"BM" => P::UnionCanton {
            bg: RED,
            fly: E::FlyStars(WHITE),
        },
        b"BN" => P::Diagonal {
            top_left: YELLOW,
            bottom_right: YELLOW,
            band_outer: Some(WHITE),
            band: Some(BLACK),
            rising: false,
            emblem: E::Crest(RED),
        },
        b"BO" => P::H3([RED, YELLOW, GREEN], E::Crest(GOLD)),
        b"BR" => P::Solid(GREEN, E::BrazilDiamond),
        b"BS" => P::TriangleLeft {
            bands: BANDS_BS,
            tri_outer: None,
            tri: BLACK,
            emblem: E::None,
        },
        b"BT" => P::Diagonal {
            top_left: GOLD,
            bottom_right: ORANGE,
            band_outer: None,
            band: None,
            rising: true,
            emblem: E::Crest(WHITE),
        },
        b"BW" => P::H5(
            [
                (0.36, SKY),
                (0.06, WHITE),
                (0.16, BLACK),
                (0.06, WHITE),
                (0.36, SKY),
            ],
            E::None,
        ),
        b"BY" => P::HoistBar {
            hoist_frac: 0.16,
            hoist: WHITE,
            bands: BANDS_BY,
            emblem: E::None,
        },
        b"BZ" => P::H3W(
            [(0.12, RED), (0.76, ROYAL_BLUE), (0.12, RED)],
            E::Disc(WHITE, 2.7),
        ),
        // C
        b"CA" => P::V3W(
            [(0.25, BRIGHT_RED), (0.50, WHITE), (0.25, BRIGHT_RED)],
            E::Disc(BRIGHT_RED, 2.0),
        ),
        b"CD" => P::Diagonal {
            top_left: LIGHT_BLUE,
            bottom_right: LIGHT_BLUE,
            band_outer: Some(YELLOW),
            band: Some(RED),
            rising: true,
            emblem: E::CantonStar(YELLOW),
        },
        b"CF" => P::H4([BLUE, WHITE, GREEN, YELLOW], E::CentralRedBar),
        b"CG" => P::Diagonal {
            top_left: GREEN,
            bottom_right: RED,
            band_outer: None,
            band: Some(YELLOW),
            rising: true,
            emblem: E::None,
        },
        b"CH" => P::SymmetricCross {
            bg: BRIGHT_RED,
            outer: None,
            inner: WHITE,
            full: false,
            emblem: E::None,
        },
        b"CI" => P::V3([ORANGE, WHITE, GREEN], E::None),
        b"CL" => P::CantonSolid {
            top: WHITE,
            bottom: RED,
            canton: ROYAL_BLUE,
            emblem: E::CantonStar(WHITE),
        },
        b"CM" => P::V3([GREEN, RED, YELLOW], E::Star(YELLOW)),
        b"CN" => P::Solid(BRIGHT_RED, E::CantonStar(YELLOW)),
        b"CO" => P::H3W([(0.50, YELLOW), (0.25, ROYAL_BLUE), (0.25, RED)], E::None),
        b"CR" => P::H5(
            [
                (0.167, NAVY),
                (0.167, WHITE),
                (0.332, RED),
                (0.167, WHITE),
                (0.167, NAVY),
            ],
            E::None,
        ),
        b"CU" => P::TriangleLeft {
            bands: BANDS_CU,
            tri_outer: None,
            tri: RED,
            emblem: E::HoistStar(WHITE),
        },
        b"CV" => P::Solid(ROYAL_BLUE, E::LowerRedBand),
        b"CW" => P::Solid(NAVY, E::CuracaoStripe),
        b"CY" => P::Solid(WHITE, E::Crest(ORANGE)),
        b"CZ" => P::TriangleLeft {
            bands: BANDS_CZ,
            tri_outer: None,
            tri: BLUE,
            emblem: E::None,
        },
        // D
        b"DE" => P::H3([BLACK, BRIGHT_RED, YELLOW], E::None),
        b"DJ" => P::TriangleLeft {
            bands: BANDS_DJ,
            tri_outer: None,
            tri: WHITE,
            emblem: E::HoistStar(RED),
        },
        b"DK" => P::NordicCross {
            bg: CRIMSON,
            outer: None,
            inner: WHITE,
        },
        b"DM" => P::SymmetricCross {
            bg: DARK_GREEN,
            outer: Some(YELLOW),
            inner: BLACK,
            full: true,
            emblem: E::Disc(RED, 2.2),
        },
        b"DO" => P::Quartered {
            tl: ROYAL_BLUE,
            tr: RED,
            bl: RED,
            br: ROYAL_BLUE,
            cross: Some(WHITE),
            emblem: E::Crest(GOLD),
        },
        b"DZ" => P::V2(
            DARK_GREEN,
            WHITE,
            E::Crescent {
                color: RED,
                x_frac: 0.48,
                radius: 2.3,
            },
        ),
        // E
        b"EC" => P::H3W(
            [(0.50, YELLOW), (0.25, ROYAL_BLUE), (0.25, RED)],
            E::Crest(BROWN),
        ),
        b"EE" => P::H3([BLUE, BLACK, WHITE], E::None),
        b"EG" => P::H3([RED, WHITE, BLACK], E::Crest(GOLD)),
        b"EH" => P::TriangleLeft {
            bands: BANDS_PS,
            tri_outer: None,
            tri: RED,
            emblem: E::Crescent {
                color: RED,
                x_frac: 0.56,
                radius: 1.5,
            },
        },
        b"ER" => P::TriangleLeft {
            bands: BANDS_ER,
            tri_outer: None,
            tri: RED,
            emblem: E::HoistStar(YELLOW),
        },
        b"ES" => P::H3W(
            [(0.25, DARK_RED), (0.50, YELLOW), (0.25, DARK_RED)],
            E::HoistCrest(RED),
        ),
        b"ET" => P::H3([GREEN, YELLOW, RED], E::Disc(LIGHT_BLUE, 2.1)),
        b"EU" => P::Solid(ROYAL_BLUE, E::Ring(YELLOW, 3.2)),
        // F
        b"FI" => P::NordicCross {
            bg: WHITE,
            outer: None,
            inner: BLUE,
        },
        b"FJ" => P::UnionCanton {
            bg: SKY,
            fly: E::FlyStars(RED),
        },
        b"FM" => P::Solid(SKY, E::MicronesiaStars),
        b"FO" => P::NordicCross {
            bg: WHITE,
            outer: Some(ROYAL_BLUE),
            inner: RED,
        },
        b"FR" => P::V3([BLUE, WHITE, BRIGHT_RED], E::None),
        // G
        b"GA" => P::H3([GREEN, YELLOW, ROYAL_BLUE], E::None),
        b"GB" => P::UnionJack,
        b"GD" => P::Special(S::Grenada),
        b"GE" => P::SymmetricCross {
            bg: WHITE,
            outer: None,
            inner: BRIGHT_RED,
            full: true,
            emblem: E::Crosslets(BRIGHT_RED),
        },
        b"GG" => P::SymmetricCross {
            bg: WHITE,
            outer: Some(BRIGHT_RED),
            inner: GOLD,
            full: true,
            emblem: E::None,
        },
        b"GH" => P::H3([RED, YELLOW, DARK_GREEN], E::Star(BLACK)),
        b"GI" => P::H2W([(0.66, WHITE), (0.34, RED)], E::Crest(RED)),
        b"GL" => P::Special(S::Greenland),
        b"GM" => P::H5(
            [
                (0.32, RED),
                (0.06, WHITE),
                (0.24, ROYAL_BLUE),
                (0.06, WHITE),
                (0.32, GREEN),
            ],
            E::None,
        ),
        b"GN" => P::V3([RED, YELLOW, GREEN], E::None),
        b"GQ" => P::TriangleLeft {
            bands: BANDS_GQ,
            tri_outer: None,
            tri: LIGHT_BLUE,
            emblem: E::Crest(GOLD),
        },
        b"GR" => P::CantonStripes {
            stripes: [BLUE, WHITE],
            count: 9,
            canton: BLUE,
            emblem: E::CantonCross(WHITE),
        },
        b"GT" => P::V3([SKY, WHITE, SKY], E::Crest(GREEN)),
        b"GW" => P::HoistBar {
            hoist_frac: 0.36,
            hoist: RED,
            bands: BANDS_GW,
            emblem: E::HoistStar(BLACK),
        },
        b"GY" => P::TriangleLeft {
            bands: BANDS_GREEN,
            tri_outer: Some(WHITE),
            tri: YELLOW,
            emblem: E::GuyanaInner,
        },
        // H
        b"HK" => P::Solid(RED, E::Star(WHITE)),
        b"HN" => P::H3([LIGHT_BLUE, WHITE, LIGHT_BLUE], E::TripleDot(LIGHT_BLUE)),
        b"HR" => P::H3([RED, WHITE, ROYAL_BLUE], E::Crest(RED)),
        b"HT" => P::H2(ROYAL_BLUE, RED, E::Crest(WHITE)),
        b"HU" => P::H3([RED, WHITE, DARK_GREEN], E::None),
        // I
        b"ID" => P::H2(RED, WHITE, E::None),
        b"IE" => P::V3([GREEN, WHITE, ORANGE], E::None),
        b"IL" => P::H5(
            [
                (0.14, WHITE),
                (0.14, ROYAL_BLUE),
                (0.44, WHITE),
                (0.14, ROYAL_BLUE),
                (0.14, WHITE),
            ],
            E::Ring(ROYAL_BLUE, 1.8),
        ),
        b"IM" => P::Solid(RED, E::Crest(YELLOW)),
        b"IN" => P::H3([SAFFRON, WHITE, GREEN], E::Ring(NAVY, 1.6)),
        b"IQ" => P::H3([RED, WHITE, BLACK], E::Crest(DARK_GREEN)),
        b"IR" => P::H3([GREEN, WHITE, RED], E::Crest(RED)),
        b"IS" => P::NordicCross {
            bg: ROYAL_BLUE,
            outer: Some(WHITE),
            inner: RED,
        },
        b"IT" => P::V3([GREEN, WHITE, RED], E::None),
        // J
        b"JE" => P::Saltire {
            top_bottom: WHITE,
            left_right: WHITE,
            cross: BRIGHT_RED,
            emblem: E::RisingSun {
                color: GOLD,
                x_frac: 0.50,
                y_frac: 0.22,
            },
        },
        b"JM" => P::Saltire {
            top_bottom: GREEN,
            left_right: BLACK,
            cross: GOLD,
            emblem: E::None,
        },
        b"JO" => P::TriangleLeft {
            bands: BANDS_PS,
            tri_outer: None,
            tri: RED,
            emblem: E::HoistStar(WHITE),
        },
        b"JP" => P::Solid(WHITE, E::Disc(CRIMSON, 3.0)),
        // K
        b"KE" => P::H5(
            [
                (0.30, BLACK),
                (0.06, WHITE),
                (0.28, DARK_RED),
                (0.06, WHITE),
                (0.30, DARK_GREEN),
            ],
            E::Crest(RED),
        ),
        b"KG" => P::Solid(BRIGHT_RED, E::Disc(YELLOW, 2.5)),
        b"KH" => P::H3W(
            [(0.25, ROYAL_BLUE), (0.50, RED), (0.25, ROYAL_BLUE)],
            E::Crest(WHITE),
        ),
        b"KI" => P::H2(
            RED,
            ROYAL_BLUE,
            E::RisingSun {
                color: GOLD,
                x_frac: 0.50,
                y_frac: 0.42,
            },
        ),
        b"KM" => P::TriangleLeft {
            bands: BANDS_KM,
            tri_outer: None,
            tri: GREEN,
            emblem: E::HoistCrescent(WHITE),
        },
        b"KN" => P::Diagonal {
            top_left: GREEN,
            bottom_right: RED,
            band_outer: Some(YELLOW),
            band: Some(BLACK),
            rising: true,
            emblem: E::DoubleDot(WHITE),
        },
        b"KP" => P::H5(
            [
                (0.18, ROYAL_BLUE),
                (0.06, WHITE),
                (0.52, RED),
                (0.06, WHITE),
                (0.18, ROYAL_BLUE),
            ],
            E::OffsetDisc(WHITE, 0.34, 2.0),
        ),
        b"KR" => P::Solid(WHITE, E::Taegeuk),
        b"KW" => P::Special(S::Kuwait),
        b"KY" => P::UnionCanton {
            bg: NAVY,
            fly: E::FlyStars(GOLD),
        },
        b"KZ" => P::Solid(LIGHT_BLUE, E::KazakhOrnament),
        // L
        b"LA" => P::H3W(
            [(0.25, RED), (0.50, NAVY), (0.25, RED)],
            E::Disc(WHITE, 2.2),
        ),
        b"LB" => P::H3W(
            [(0.25, BRIGHT_RED), (0.50, WHITE), (0.25, BRIGHT_RED)],
            E::Crest(DARK_GREEN),
        ),
        b"LC" => P::Solid(LIGHT_BLUE, E::StLuciaTriangles),
        b"LI" => P::H2(ROYAL_BLUE, RED, E::CantonStar(GOLD)),
        b"LK" => P::Solid(GOLD, E::SriLankaPanels),
        b"LR" => P::CantonStripes {
            stripes: [RED, WHITE],
            count: 7,
            canton: NAVY,
            emblem: E::CantonStar(WHITE),
        },
        b"LS" => P::H3([ROYAL_BLUE, WHITE, GREEN], E::Crest(BLACK)),
        b"LT" => P::H3([GOLD, DARK_GREEN, RED], E::None),
        b"LU" => P::H3([BRIGHT_RED, WHITE, LIGHT_BLUE], E::None),
        b"LV" => P::H3W([(0.40, DARK_RED), (0.20, WHITE), (0.40, DARK_RED)], E::None),
        b"LY" => P::H3W(
            [(0.25, RED), (0.50, BLACK), (0.25, GREEN)],
            E::Crescent {
                color: WHITE,
                x_frac: 0.48,
                radius: 1.8,
            },
        ),
        // M
        b"MA" => P::Solid(RED, E::Ring(DARK_GREEN, 2.3)),
        b"MC" => P::H2(BRIGHT_RED, WHITE, E::None),
        b"MD" => P::V3([ROYAL_BLUE, YELLOW, RED], E::Crest(BROWN)),
        b"ME" => P::Solid(
            RED,
            E::BorderedInner {
                inset: GOLD,
                center: GOLD,
                crescent: false,
            },
        ),
        b"MG" => P::HoistBar {
            hoist_frac: 0.34,
            hoist: WHITE,
            bands: BANDS_MADAGASCAR,
            emblem: E::None,
        },
        b"MH" => P::Solid(NAVY, E::MarshallRay),
        b"MK" => P::Solid(RED, E::SunRays(YELLOW)),
        b"ML" => P::V3([GREEN, YELLOW, RED], E::None),
        b"MM" => P::H3([YELLOW, GREEN, RED], E::Star(WHITE)),
        b"MN" => P::V3([RED, ROYAL_BLUE, RED], E::HoistCrest(YELLOW)),
        b"MO" => P::Solid(TEAL, E::Crest(WHITE)),
        b"MR" => P::H3W(
            [(0.20, RED), (0.60, DARK_GREEN), (0.20, RED)],
            E::Crescent {
                color: GOLD,
                x_frac: 0.48,
                radius: 2.0,
            },
        ),
        b"MT" => P::V2(WHITE, RED, E::MaltaCross),
        b"MU" => P::H4([RED, ROYAL_BLUE, YELLOW, GREEN], E::None),
        b"MV" => P::Solid(
            RED,
            E::BorderedInner {
                inset: DARK_GREEN,
                center: WHITE,
                crescent: true,
            },
        ),
        b"MW" => P::H3(
            [BLACK, RED, DARK_GREEN],
            E::RisingSun {
                color: RED,
                x_frac: 0.50,
                y_frac: 0.28,
            },
        ),
        b"MX" => P::V3([DARK_GREEN, WHITE, RED], E::Crest(BROWN)),
        b"MY" => P::CantonStripes {
            stripes: [RED, WHITE],
            count: 7,
            canton: NAVY,
            emblem: E::CantonCrescent(YELLOW),
        },
        b"MZ" => P::TriangleLeft {
            bands: BANDS_MZ,
            tri_outer: None,
            tri: RED,
            emblem: E::HoistStar(YELLOW),
        },
        // N
        b"NA" => P::Diagonal {
            top_left: ROYAL_BLUE,
            bottom_right: DARK_GREEN,
            band_outer: Some(WHITE),
            band: Some(RED),
            rising: true,
            emblem: E::CantonStar(YELLOW),
        },
        b"NE" => P::H3([ORANGE, WHITE, GREEN], E::Disc(ORANGE, 1.5)),
        b"NG" => P::V3([DARK_GREEN, WHITE, DARK_GREEN], E::None),
        b"NI" => P::H3([ROYAL_BLUE, WHITE, ROYAL_BLUE], E::Crest(GOLD)),
        b"NL" => P::H3([DARK_RED, WHITE, BLUE], E::None),
        b"NO" => P::NordicCross {
            bg: CRIMSON,
            outer: Some(WHITE),
            inner: NAVY,
        },
        b"NP" => P::Special(S::Nepal),
        b"NR" => P::H3W([(0.44, NAVY), (0.12, YELLOW), (0.44, NAVY)], E::NauruStar),
        b"NZ" => P::UnionCanton {
            bg: NAVY,
            fly: E::FlyStars(BRIGHT_RED),
        },
        // O
        b"OM" => P::HoistBar {
            hoist_frac: 0.28,
            hoist: RED,
            bands: BANDS_OMAN,
            emblem: E::CantonStar(WHITE),
        },
        // P
        b"PA" => P::Quartered {
            tl: WHITE,
            tr: RED,
            bl: ROYAL_BLUE,
            br: WHITE,
            cross: None,
            emblem: E::PanamaStars,
        },
        b"PE" => P::V3([RED, WHITE, RED], E::None),
        b"PG" => P::Diagonal {
            top_left: BLACK,
            bottom_right: RED,
            band_outer: None,
            band: None,
            rising: false,
            emblem: E::FlyStars(GOLD),
        },
        b"PH" => P::TriangleLeft {
            bands: BANDS_PH,
            tri_outer: None,
            tri: WHITE,
            emblem: E::HoistStar(YELLOW),
        },
        b"PK" => P::HoistBar {
            hoist_frac: 0.26,
            hoist: WHITE,
            bands: BANDS_PK,
            emblem: E::Crescent {
                color: WHITE,
                x_frac: 0.62,
                radius: 2.3,
            },
        },
        b"PL" => P::H2(WHITE, CRIMSON, E::None),
        b"PR" => P::TriangleLeft {
            bands: BANDS_PR,
            tri_outer: None,
            tri: ROYAL_BLUE,
            emblem: E::HoistStar(WHITE),
        },
        b"PS" => P::TriangleLeft {
            bands: BANDS_PS,
            tri_outer: None,
            tri: RED,
            emblem: E::None,
        },
        b"PT" => P::V2W(
            [(0.40, DARK_GREEN), (0.60, BRIGHT_RED)],
            E::OffsetDisc(YELLOW, 0.40, 1.9),
        ),
        b"PW" => P::Solid(LIGHT_BLUE, E::OffsetDisc(YELLOW, 0.44, 2.8)),
        b"PY" => P::H3([RED, WHITE, ROYAL_BLUE], E::Crest(GOLD)),
        // Q
        b"QA" => P::Special(S::Qatar),
        // R
        b"RO" => P::V3([ROYAL_BLUE, YELLOW, RED], E::None),
        b"RS" => P::H3([RED, ROYAL_BLUE, WHITE], E::HoistCrest(GOLD)),
        b"RU" => P::H3([WHITE, ROYAL_BLUE, RED], E::None),
        b"RW" => P::H3W(
            [(0.50, LIGHT_BLUE), (0.25, YELLOW), (0.25, GREEN)],
            E::RisingSun {
                color: GOLD,
                x_frac: 0.78,
                y_frac: 0.26,
            },
        ),
        // S
        b"SA" => P::Solid(SAUDI_GREEN, E::SaudiScript),
        b"SB" => P::Diagonal {
            top_left: ROYAL_BLUE,
            bottom_right: DARK_GREEN,
            band_outer: None,
            band: Some(YELLOW),
            rising: true,
            emblem: E::CantonDots(WHITE),
        },
        b"SC" => P::Special(S::Seychelles),
        b"SD" => P::TriangleLeft {
            bands: BANDS_SD,
            tri_outer: None,
            tri: DARK_GREEN,
            emblem: E::None,
        },
        b"SE" => P::NordicCross {
            bg: BLUE,
            outer: None,
            inner: YELLOW,
        },
        b"SG" => P::H2(BRIGHT_RED, WHITE, E::CantonCrescent(WHITE)),
        b"SI" => P::H3([WHITE, ROYAL_BLUE, RED], E::HoistCrest(ROYAL_BLUE)),
        b"SK" => P::H3([WHITE, ROYAL_BLUE, RED], E::HoistCrest(RED)),
        b"SL" => P::H3([GREEN, WHITE, LIGHT_BLUE], E::None),
        b"SM" => P::H2(WHITE, SKY, E::Crest(GOLD)),
        b"SN" => P::V3([GREEN, YELLOW, RED], E::Star(GREEN)),
        b"SO" => P::Solid(LIGHT_BLUE, E::Star(WHITE)),
        b"SR" => P::H5(
            [
                (0.20, DARK_GREEN),
                (0.10, WHITE),
                (0.40, RED),
                (0.10, WHITE),
                (0.20, DARK_GREEN),
            ],
            E::Star(YELLOW),
        ),
        b"SS" => P::TriangleLeft {
            bands: BANDS_SS,
            tri_outer: None,
            tri: ROYAL_BLUE,
            emblem: E::HoistStar(YELLOW),
        },
        b"ST" => P::TriangleLeft {
            bands: BANDS_ST,
            tri_outer: None,
            tri: RED,
            emblem: E::DoubleDot(BLACK),
        },
        b"SV" => P::H3([ROYAL_BLUE, WHITE, ROYAL_BLUE], E::Crest(GOLD)),
        b"SY" => P::H3([GREEN, WHITE, BLACK], E::TripleDot(RED)),
        b"SZ" => P::H5(
            [
                (0.18, ROYAL_BLUE),
                (0.08, YELLOW),
                (0.48, CRIMSON),
                (0.08, YELLOW),
                (0.18, ROYAL_BLUE),
            ],
            E::Crest(WHITE),
        ),
        // T
        b"TD" => P::V3([NAVY, YELLOW, RED], E::None),
        b"TG" => P::CantonStripes {
            stripes: [DARK_GREEN, YELLOW],
            count: 5,
            canton: RED,
            emblem: E::CantonStar(WHITE),
        },
        b"TH" => P::H5(
            [
                (0.167, RED),
                (0.167, WHITE),
                (0.332, NAVY),
                (0.167, WHITE),
                (0.167, RED),
            ],
            E::None,
        ),
        b"TJ" => P::H3W(
            [(0.28, RED), (0.44, WHITE), (0.28, DARK_GREEN)],
            E::Crest(GOLD),
        ),
        b"TL" => P::TriangleLeft {
            bands: BANDS_RED,
            tri_outer: None,
            tri: YELLOW,
            emblem: E::TimorInner,
        },
        b"TM" => P::HoistBar {
            hoist_frac: 0.22,
            hoist: MAROON,
            bands: BANDS_TM,
            emblem: E::Crescent {
                color: WHITE,
                x_frac: 0.44,
                radius: 1.8,
            },
        },
        b"TN" => P::Solid(
            BRIGHT_RED,
            E::DiscCrescent {
                disc: WHITE,
                crescent: BRIGHT_RED,
            },
        ),
        b"TO" => P::CantonSolid {
            top: RED,
            bottom: RED,
            canton: WHITE,
            emblem: E::CantonCross(RED),
        },
        b"TR" => P::Solid(
            BRIGHT_RED,
            E::Crescent {
                color: WHITE,
                x_frac: 0.42,
                radius: 2.5,
            },
        ),
        b"TT" => P::Diagonal {
            top_left: RED,
            bottom_right: RED,
            band_outer: Some(WHITE),
            band: Some(BLACK),
            rising: false,
            emblem: E::None,
        },
        b"TV" => P::UnionCanton {
            bg: SKY,
            fly: E::FlyStars(YELLOW),
        },
        b"TW" => P::CantonSolid {
            top: BRIGHT_RED,
            bottom: BRIGHT_RED,
            canton: NAVY,
            emblem: E::CantonStar(WHITE),
        },
        b"TZ" => P::Diagonal {
            top_left: GREEN,
            bottom_right: LIGHT_BLUE,
            band_outer: Some(YELLOW),
            band: Some(BLACK),
            rising: true,
            emblem: E::None,
        },
        // U
        b"UA" => P::H2(BLUE, YELLOW, E::None),
        b"UG" => P::Special(S::Uganda),
        b"US" => P::CantonStripes {
            stripes: [DARK_RED, WHITE],
            count: 7,
            canton: US_BLUE,
            emblem: E::CantonDots(WHITE),
        },
        b"UY" => P::CantonStripes {
            stripes: [WHITE, ROYAL_BLUE],
            count: 9,
            canton: WHITE,
            emblem: E::CantonStar(GOLD),
        },
        b"UZ" => P::H3([LIGHT_BLUE, WHITE, GREEN], E::UzbekTrim),
        // V
        b"VA" => P::V2(YELLOW, WHITE, E::VaticanKeys),
        b"VC" => P::V3W(
            [(0.25, ROYAL_BLUE), (0.50, YELLOW), (0.25, GREEN)],
            E::TripleDot(GREEN),
        ),
        b"VE" => P::H3([YELLOW, ROYAL_BLUE, RED], E::TripleDot(WHITE)),
        b"VN" => P::Solid(BRIGHT_RED, E::Star(YELLOW)),
        b"VU" => P::TriangleLeft {
            bands: BANDS_VU,
            tri_outer: None,
            tri: BLACK,
            emblem: E::HoistStar(YELLOW),
        },
        // W
        b"WS" => P::CantonSolid {
            top: RED,
            bottom: RED,
            canton: NAVY,
            emblem: E::CantonDots(WHITE),
        },
        // X
        b"XK" => P::Solid(ROYAL_BLUE, E::Crest(GOLD)),
        // Y
        b"YE" => P::H3([RED, WHITE, BLACK], E::None),
        // Z
        b"ZA" => P::Special(S::SouthAfrica),
        b"ZM" => P::Special(S::Zambia),
        b"ZW" => P::TriangleLeft {
            bands: BANDS_ZW,
            tri_outer: None,
            tri: WHITE,
            emblem: E::HoistStar(RED),
        },
        _ => return None,
    })
}

fn paint_flag(p: &egui::Painter, r: Rect, code: &str) {
    let c = code.trim();
    if let Some(pattern) = flag_pattern(c) {
        let cp = p.with_clip_rect(p.clip_rect().intersect(r));
        paint_pattern(&cp, r, pattern);
    } else {
        // Clean mini badge fallback for LAN / AP / rare unmapped territorial codes
        let is_lan = c.eq_ignore_ascii_case("LAN");
        let bg = if is_lan {
            Color32::from_rgb(76, 118, 168)
        } else {
            Color32::from_gray(115)
        };
        p.rect_filled(r, 1.5, bg);
        let badge_txt = if c.is_empty() {
            "--"
        } else if is_lan {
            "LAN"
        } else {
            &c[..c.len().min(3)]
        };
        p.text(
            r.center(),
            Align2::CENTER_CENTER,
            badge_txt,
            FontId::proportional(7.5),
            WHITE,
        );
    }

    // Subtle 1px border so white stripes remain crisp on light themes.
    p.rect_stroke(
        r,
        0.5,
        Stroke::new(1.0_f32, Color32::from_rgba_unmultiplied(120, 120, 120, 160)),
        StrokeKind::Inside,
    );
}

fn paint_pattern(p: &egui::Painter, r: Rect, pattern: FlagPattern) {
    match pattern {
        FlagPattern::Solid(bg, emblem) => {
            p.rect_filled(r, 0.0, bg);
            paint_emblem(p, r, emblem);
        }
        FlagPattern::H2(c0, c1, emblem) => {
            h_stripes(p, r, &[c0, c1]);
            paint_emblem(p, r, emblem);
        }
        FlagPattern::H2W(bands, emblem) => {
            h_stripes_weighted(p, r, &bands);
            paint_emblem(p, r, emblem);
        }
        FlagPattern::H3(cols, emblem) => {
            h_stripes(p, r, &cols);
            paint_emblem(p, r, emblem);
        }
        FlagPattern::H3W(bands, emblem) => {
            h_stripes_weighted(p, r, &bands);
            paint_emblem(p, r, emblem);
        }
        FlagPattern::H4(cols, emblem) => {
            h_stripes(p, r, &cols);
            paint_emblem(p, r, emblem);
        }
        FlagPattern::H5(bands, emblem) => {
            h_stripes_weighted(p, r, &bands);
            paint_emblem(p, r, emblem);
        }
        FlagPattern::V2(c0, c1, emblem) => {
            v_stripes(p, r, &[c0, c1]);
            paint_emblem(p, r, emblem);
        }
        FlagPattern::V2W(bands, emblem) => {
            v_stripes_weighted(p, r, &bands);
            paint_emblem(p, r, emblem);
        }
        FlagPattern::V3(cols, emblem) => {
            v_stripes(p, r, &cols);
            paint_emblem(p, r, emblem);
        }
        FlagPattern::V3W(bands, emblem) => {
            v_stripes_weighted(p, r, &bands);
            paint_emblem(p, r, emblem);
        }
        FlagPattern::NordicCross { bg, outer, inner } => {
            p.rect_filled(r, 0.0, bg);
            if let Some(out) = outer {
                nordic_cross(p, r, 3.0_f32, out);
                nordic_cross(p, r, 1.5_f32, inner);
            } else {
                nordic_cross(p, r, 2.2_f32, inner);
            }
        }
        FlagPattern::SymmetricCross {
            bg,
            outer,
            inner,
            full,
            emblem,
        } => {
            p.rect_filled(r, 0.0, bg);
            if full {
                if let Some(out) = outer {
                    cross(p, r, 3.0_f32, out);
                    cross(p, r, 1.5_f32, inner);
                } else {
                    cross(p, r, 2.2_f32, inner);
                }
            } else {
                let c = r.center();
                let arm = r.height() * 0.28;
                p.line_segment(
                    [Pos2::new(c.x - arm, c.y), Pos2::new(c.x + arm, c.y)],
                    Stroke::new(2.2_f32, inner),
                );
                p.line_segment(
                    [Pos2::new(c.x, c.y - arm), Pos2::new(c.x, c.y + arm)],
                    Stroke::new(2.2_f32, inner),
                );
            }
            paint_emblem(p, r, emblem);
        }
        FlagPattern::Quartered {
            tl,
            tr,
            bl,
            br,
            cross: cross_col,
            emblem,
        } => {
            let mid = r.center();
            p.rect_filled(Rect::from_min_max(r.left_top(), mid), 0.0, tl);
            p.rect_filled(
                Rect::from_min_max(Pos2::new(mid.x, r.top()), Pos2::new(r.right(), mid.y)),
                0.0,
                tr,
            );
            p.rect_filled(
                Rect::from_min_max(Pos2::new(r.left(), mid.y), Pos2::new(mid.x, r.bottom())),
                0.0,
                bl,
            );
            p.rect_filled(Rect::from_min_max(mid, r.right_bottom()), 0.0, br);
            if let Some(col) = cross_col {
                cross(p, r, 2.0_f32, col);
            }
            paint_emblem(p, r, emblem);
        }
        FlagPattern::CantonStripes {
            stripes,
            count,
            canton,
            emblem,
        } => {
            let n = usize::from(count.max(2));
            let h = r.height() / n as f32;
            for i in 0..n {
                let top = r.top() + h * i as f32;
                let bottom = if i + 1 == n { r.bottom() } else { top + h };
                p.rect_filled(
                    Rect::from_min_max(Pos2::new(r.left(), top), Pos2::new(r.right(), bottom)),
                    0.0,
                    stripes[i % 2],
                );
            }
            let c_rect = Rect::from_min_size(r.min, Vec2::new(r.width() * 0.46, r.height() * 0.56));
            p.rect_filled(c_rect, 0.0, canton);
            paint_emblem(p, r, emblem);
        }
        FlagPattern::CantonSolid {
            top,
            bottom,
            canton,
            emblem,
        } => {
            h_stripes(p, r, &[top, bottom]);
            let c_rect = Rect::from_min_size(r.min, Vec2::new(r.width() * 0.46, r.height() * 0.52));
            p.rect_filled(c_rect, 0.0, canton);
            paint_emblem(p, r, emblem);
        }
        FlagPattern::UnionJack => paint_union_jack(p, r),
        FlagPattern::UnionCanton { bg, fly } => {
            p.rect_filled(r, 0.0, bg);
            let canton = Rect::from_min_size(r.min, Vec2::new(r.width() * 0.50, r.height() * 0.52));
            let cp = p.with_clip_rect(p.clip_rect().intersect(canton));
            paint_union_jack(&cp, canton);
            paint_emblem(p, r, fly);
        }
        FlagPattern::HoistBar {
            hoist_frac,
            hoist,
            bands,
            emblem,
        } => {
            let split_x = r.left() + r.width() * hoist_frac;
            let right_rect = Rect::from_min_max(
                Pos2::new(split_x, r.top()),
                Pos2::new(r.right(), r.bottom()),
            );
            h_stripes_weighted(p, right_rect, bands);
            let left_rect =
                Rect::from_min_max(Pos2::new(r.left(), r.top()), Pos2::new(split_x, r.bottom()));
            p.rect_filled(left_rect, 0.0, hoist);
            paint_emblem(p, r, emblem);
        }
        FlagPattern::TriangleLeft {
            bands,
            tri_outer,
            tri,
            emblem,
        } => {
            h_stripes_weighted(p, r, bands);
            let apex_x = r.left() + r.width() * 0.46;
            if let Some(out) = tri_outer {
                let outer_tri = vec![
                    r.left_top(),
                    Pos2::new(apex_x + 2.2, r.center().y),
                    r.left_bottom(),
                ];
                p.add(Shape::convex_polygon(outer_tri, out, Stroke::NONE));
            }
            let inner_tri = vec![
                r.left_top(),
                Pos2::new(apex_x, r.center().y),
                r.left_bottom(),
            ];
            p.add(Shape::convex_polygon(inner_tri, tri, Stroke::NONE));
            paint_emblem(p, r, emblem);
        }
        FlagPattern::Diagonal {
            top_left,
            bottom_right,
            band_outer,
            band,
            rising,
            emblem,
        } => {
            p.rect_filled(r, 0.0, bottom_right);
            let tri = if rising {
                vec![r.left_top(), r.right_top(), r.left_bottom()]
            } else {
                vec![r.left_top(), r.left_bottom(), r.right_bottom()]
            };
            p.add(Shape::convex_polygon(tri, top_left, Stroke::NONE));
            let seg = if rising {
                [r.left_bottom(), r.right_top()]
            } else {
                [r.left_top(), r.right_bottom()]
            };
            if let Some(out) = band_outer {
                p.line_segment(seg, Stroke::new(3.8_f32, out));
            }
            if let Some(mid) = band {
                let w = if band_outer.is_some() {
                    2.2_f32
                } else {
                    2.8_f32
                };
                p.line_segment(seg, Stroke::new(w, mid));
            }
            paint_emblem(p, r, emblem);
        }
        FlagPattern::Saltire {
            top_bottom,
            left_right,
            cross: cross_col,
            emblem,
        } => {
            p.rect_filled(r, 0.0, left_right);
            let c = r.center();
            p.add(Shape::convex_polygon(
                vec![r.left_top(), r.right_top(), c],
                top_bottom,
                Stroke::NONE,
            ));
            p.add(Shape::convex_polygon(
                vec![r.left_bottom(), c, r.right_bottom()],
                top_bottom,
                Stroke::NONE,
            ));
            p.line_segment(
                [r.left_top(), r.right_bottom()],
                Stroke::new(2.0_f32, cross_col),
            );
            p.line_segment(
                [r.right_top(), r.left_bottom()],
                Stroke::new(2.0_f32, cross_col),
            );
            paint_emblem(p, r, emblem);
        }
        FlagPattern::Special(special) => paint_special(p, r, special),
    }
}

fn paint_union_jack(p: &egui::Painter, r: Rect) {
    let scale = (r.height() / FLAG_H).max(0.45);
    p.rect_filled(r, 0.0, NAVY);
    p.line_segment(
        [r.left_top(), r.right_bottom()],
        Stroke::new(2.4_f32 * scale, WHITE),
    );
    p.line_segment(
        [r.right_top(), r.left_bottom()],
        Stroke::new(2.4_f32 * scale, WHITE),
    );
    p.line_segment(
        [r.left_top(), r.right_bottom()],
        Stroke::new(1.0_f32 * scale, RED),
    );
    p.line_segment(
        [r.right_top(), r.left_bottom()],
        Stroke::new(1.0_f32 * scale, RED),
    );
    cross(p, r, 3.2_f32 * scale, WHITE);
    cross(p, r, 1.7_f32 * scale, RED);
}

fn paint_special(p: &egui::Painter, r: Rect, special: SpecialFlag) {
    match special {
        SpecialFlag::SouthAfrica => {
            h_stripes(p, r, &[RED, ROYAL_BLUE]);
            let mid_y = r.center().y;
            let fork_x = r.left() + r.width() * 0.44;
            // White fimbriation of Y-pall
            p.line_segment(
                [r.left_top(), Pos2::new(fork_x, mid_y)],
                Stroke::new(3.8_f32, WHITE),
            );
            p.line_segment(
                [r.left_bottom(), Pos2::new(fork_x, mid_y)],
                Stroke::new(3.8_f32, WHITE),
            );
            p.line_segment(
                [Pos2::new(fork_x, mid_y), Pos2::new(r.right(), mid_y)],
                Stroke::new(3.8_f32, WHITE),
            );
            // Green Y-pall
            p.line_segment(
                [r.left_top(), Pos2::new(fork_x, mid_y)],
                Stroke::new(2.2_f32, EMERALD),
            );
            p.line_segment(
                [r.left_bottom(), Pos2::new(fork_x, mid_y)],
                Stroke::new(2.2_f32, EMERALD),
            );
            p.line_segment(
                [Pos2::new(fork_x, mid_y), Pos2::new(r.right(), mid_y)],
                Stroke::new(2.2_f32, EMERALD),
            );
            // Gold-fimbriated black hoist triangle
            let tri = vec![
                Pos2::new(r.left(), r.top() + 1.5),
                Pos2::new(r.left() + r.width() * 0.30, mid_y),
                Pos2::new(r.left(), r.bottom() - 1.5),
            ];
            p.add(Shape::convex_polygon(
                tri,
                BLACK,
                Stroke::new(0.9_f32, GOLD),
            ));
        }
        SpecialFlag::Seychelles => {
            let bl = r.left_bottom();
            p.rect_filled(r, 0.0, DARK_GREEN);
            p.add(Shape::convex_polygon(
                vec![
                    bl,
                    r.left_top(),
                    Pos2::new(r.left() + r.width() * 0.34, r.top()),
                ],
                ROYAL_BLUE,
                Stroke::NONE,
            ));
            p.add(Shape::convex_polygon(
                vec![
                    bl,
                    Pos2::new(r.left() + r.width() * 0.34, r.top()),
                    Pos2::new(r.left() + r.width() * 0.67, r.top()),
                ],
                YELLOW,
                Stroke::NONE,
            ));
            p.add(Shape::convex_polygon(
                vec![
                    bl,
                    Pos2::new(r.left() + r.width() * 0.67, r.top()),
                    r.right_top(),
                    Pos2::new(r.right(), r.top() + r.height() * 0.36),
                ],
                RED,
                Stroke::NONE,
            ));
            p.add(Shape::convex_polygon(
                vec![
                    bl,
                    Pos2::new(r.right(), r.top() + r.height() * 0.36),
                    Pos2::new(r.right(), r.top() + r.height() * 0.68),
                ],
                WHITE,
                Stroke::NONE,
            ));
        }
        SpecialFlag::Grenada => {
            p.rect_filled(r, 0.0, RED);
            let inner = r.shrink2(Vec2::new(2.2, 1.8));
            let c = inner.center();
            p.rect_filled(inner, 0.0, GREEN);
            p.add(Shape::convex_polygon(
                vec![inner.left_top(), inner.right_top(), c],
                YELLOW,
                Stroke::NONE,
            ));
            p.add(Shape::convex_polygon(
                vec![inner.left_bottom(), c, inner.right_bottom()],
                YELLOW,
                Stroke::NONE,
            ));
            p.circle_filled(c, 2.0, RED);
            p.circle_filled(c, 0.9, YELLOW);
        }
        SpecialFlag::Nepal => {
            p.rect_filled(r, 0.0, Color32::from_rgb(236, 239, 244));
            let upper = vec![
                Pos2::new(r.left() + 1.0, r.top() + 0.8),
                Pos2::new(r.left() + r.width() * 0.68, r.top() + r.height() * 0.48),
                Pos2::new(r.left() + 1.0, r.top() + r.height() * 0.48),
            ];
            let lower = vec![
                Pos2::new(r.left() + 1.0, r.top() + r.height() * 0.44),
                Pos2::new(r.left() + r.width() * 0.78, r.bottom() - 0.8),
                Pos2::new(r.left() + 1.0, r.bottom() - 0.8),
            ];
            let stroke = Stroke::new(1.0_f32, NAVY);
            p.add(Shape::convex_polygon(upper, CRIMSON, stroke));
            p.add(Shape::convex_polygon(lower, CRIMSON, stroke));
            p.circle_filled(Pos2::new(r.left() + 4.0, r.top() + 4.0), 1.0, WHITE);
            p.circle_filled(Pos2::new(r.left() + 4.4, r.bottom() - 3.2), 1.2, WHITE);
        }
        SpecialFlag::Zambia => {
            p.rect_filled(r, 0.0, DARK_GREEN);
            let corner = Rect::from_min_max(
                Pos2::new(r.left() + r.width() * 0.64, r.top() + r.height() * 0.36),
                r.right_bottom(),
            );
            v_stripes(p, corner, &[RED, BLACK, ORANGE]);
            p.line_segment(
                [
                    Pos2::new(r.left() + r.width() * 0.68, r.top() + 2.4),
                    Pos2::new(r.right() - 1.6, r.top() + 2.4),
                ],
                Stroke::new(1.3_f32, ORANGE),
            );
        }
        SpecialFlag::Antigua => {
            p.rect_filled(r, 0.0, RED);
            let apex = Pos2::new(r.center().x, r.bottom());
            let top_tri = vec![r.left_top(), r.right_top(), apex];
            p.add(Shape::convex_polygon(top_tri, BLACK, Stroke::NONE));
            let blue_tri = vec![
                Pos2::new(r.left() + r.width() * 0.19, r.top() + r.height() * 0.38),
                Pos2::new(r.right() - r.width() * 0.19, r.top() + r.height() * 0.38),
                apex,
            ];
            p.add(Shape::convex_polygon(blue_tri, LIGHT_BLUE, Stroke::NONE));
            let white_tri = vec![
                Pos2::new(r.left() + r.width() * 0.32, r.top() + r.height() * 0.64),
                Pos2::new(r.right() - r.width() * 0.32, r.top() + r.height() * 0.64),
                apex,
            ];
            p.add(Shape::convex_polygon(white_tri, WHITE, Stroke::NONE));
            p.circle_filled(
                Pos2::new(r.center().x, r.top() + r.height() * 0.36),
                1.5,
                YELLOW,
            );
        }
        SpecialFlag::Bosnia => {
            p.rect_filled(r, 0.0, ROYAL_BLUE);
            let tri = vec![
                Pos2::new(r.left() + r.width() * 0.24, r.top()),
                Pos2::new(r.left() + r.width() * 0.78, r.top()),
                Pos2::new(r.left() + r.width() * 0.78, r.bottom()),
            ];
            p.add(Shape::convex_polygon(tri, YELLOW, Stroke::NONE));
            for i in 0..4 {
                let t = (i as f32 + 0.5) / 4.0;
                let x = r.left() + r.width() * (0.18 + 0.50 * t);
                let y = r.top() + r.height() * (0.10 + 0.80 * t);
                p.circle_filled(Pos2::new(x, y), 0.75, WHITE);
            }
        }
        SpecialFlag::Greenland => {
            h_stripes(p, r, &[WHITE, RED]);
            let cx = r.left() + r.width() * 0.40;
            let cy = r.center().y;
            let rad = 3.2;
            let top_clip = p.with_clip_rect(
                p.clip_rect()
                    .intersect(Rect::from_min_max(r.min, Pos2::new(r.right(), cy))),
            );
            top_clip.circle_filled(Pos2::new(cx, cy), rad, RED);
            let bot_clip = p.with_clip_rect(
                p.clip_rect()
                    .intersect(Rect::from_min_max(Pos2::new(r.left(), cy), r.max)),
            );
            bot_clip.circle_filled(Pos2::new(cx, cy), rad, WHITE);
        }
        SpecialFlag::Uganda => {
            h_stripes(p, r, &[BLACK, YELLOW, RED, BLACK, YELLOW, RED]);
            p.circle_filled(r.center(), 2.2, WHITE);
            p.circle_filled(r.center(), 1.0, RED);
        }
        SpecialFlag::Kuwait => {
            h_stripes(p, r, &[DARK_GREEN, WHITE, RED]);
            let trap = vec![
                r.left_top(),
                Pos2::new(r.left() + r.width() * 0.28, r.top() + r.height() * 0.33),
                Pos2::new(r.left() + r.width() * 0.28, r.top() + r.height() * 0.67),
                r.left_bottom(),
            ];
            p.add(Shape::convex_polygon(trap, BLACK, Stroke::NONE));
        }
        SpecialFlag::Qatar => paint_serrated_hoist(p, r, 0.32, WHITE, MAROON),
        SpecialFlag::Bahrain => paint_serrated_hoist(p, r, 0.30, WHITE, BRIGHT_RED),
    }
}

fn paint_serrated_hoist(
    p: &egui::Painter,
    r: Rect,
    hoist_frac: f32,
    hoist_col: Color32,
    field_col: Color32,
) {
    p.rect_filled(r, 0.0, field_col);
    let base_x = r.left() + r.width() * hoist_frac;
    p.rect_filled(
        Rect::from_min_max(r.left_top(), Pos2::new(base_x, r.bottom())),
        0.0,
        hoist_col,
    );
    let teeth = 5;
    let step = r.height() / teeth as f32;
    for i in 0..teeth {
        let y0 = r.top() + step * i as f32;
        let y1 = y0 + step;
        let ym = 0.5 * (y0 + y1);
        p.add(Shape::convex_polygon(
            vec![
                Pos2::new(base_x, y0),
                Pos2::new(base_x + 1.8, ym),
                Pos2::new(base_x, y1),
            ],
            hoist_col,
            Stroke::NONE,
        ));
    }
}

fn paint_emblem(p: &egui::Painter, r: Rect, emblem: Emblem) {
    match emblem {
        Emblem::None => {}
        Emblem::Disc(col, rad) => {
            p.circle_filled(r.center(), rad, col);
        }
        Emblem::OffsetDisc(col, x_frac, rad) => {
            p.circle_filled(
                Pos2::new(r.left() + r.width() * x_frac, r.center().y),
                rad,
                col,
            );
        }
        Emblem::Ring(col, rad) => {
            p.circle_stroke(r.center(), rad, Stroke::new(0.95_f32, col));
        }
        Emblem::Star(col) => {
            draw_star(p, r.center(), 2.6, col);
        }
        Emblem::CantonStar(col) => {
            let center = Pos2::new(r.left() + r.width() * 0.23, r.top() + r.height() * 0.28);
            draw_star(p, center, 2.0, col);
        }
        Emblem::CantonDots(col) => {
            let coords = [
                (0.13, 0.16),
                (0.31, 0.16),
                (0.22, 0.28),
                (0.13, 0.40),
                (0.31, 0.40),
            ];
            for (fx, fy) in coords {
                p.circle_filled(
                    Pos2::new(r.left() + r.width() * fx, r.top() + r.height() * fy),
                    0.7,
                    col,
                );
            }
        }
        Emblem::CantonCrescent(col) => {
            let center = Pos2::new(r.left() + r.width() * 0.21, r.top() + r.height() * 0.27);
            draw_crescent(p, center, 1.8, col);
        }
        Emblem::CantonCross(col) => {
            let c = Pos2::new(r.left() + r.width() * 0.23, r.top() + r.height() * 0.27);
            p.line_segment(
                [Pos2::new(c.x - 2.6, c.y), Pos2::new(c.x + 2.6, c.y)],
                Stroke::new(1.3_f32, col),
            );
            p.line_segment(
                [Pos2::new(c.x, c.y - 2.4), Pos2::new(c.x, c.y + 2.4)],
                Stroke::new(1.3_f32, col),
            );
        }
        Emblem::Crescent {
            color,
            x_frac,
            radius,
        } => {
            let center = Pos2::new(r.left() + r.width() * x_frac, r.center().y);
            draw_crescent(p, center, radius, color);
        }
        Emblem::DiscCrescent { disc, crescent } => {
            p.circle_filled(r.center(), 3.2, disc);
            draw_crescent(
                p,
                Pos2::new(r.center().x - 0.3, r.center().y),
                1.9,
                crescent,
            );
        }
        Emblem::HoistStar(col) => {
            let center = Pos2::new(r.left() + r.width() * 0.17, r.center().y);
            draw_star(p, center, 1.7, col);
        }
        Emblem::HoistCrescent(col) => {
            let center = Pos2::new(r.left() + r.width() * 0.16, r.center().y);
            draw_crescent(p, center, 1.7, col);
        }
        Emblem::Crest(col) => {
            p.circle_filled(r.center(), 1.5, col);
        }
        Emblem::HoistCrest(col) => {
            p.circle_filled(
                Pos2::new(r.left() + r.width() * 0.30, r.center().y),
                1.5,
                col,
            );
        }
        Emblem::DoubleDot(col) => {
            let y = r.center().y;
            p.circle_filled(Pos2::new(r.left() + r.width() * 0.56, y), 0.9, col);
            p.circle_filled(Pos2::new(r.left() + r.width() * 0.76, y), 0.9, col);
        }
        Emblem::TripleDot(col) => {
            let y = r.center().y;
            for fx in [0.34, 0.50, 0.66] {
                p.circle_filled(Pos2::new(r.left() + r.width() * fx, y), 0.85, col);
            }
        }
        Emblem::SaudiScript => {
            let y_script = r.top() + r.height() * 0.38;
            let y_sword = r.top() + r.height() * 0.68;
            // Stylized white Arabic shahada calligraphy line
            p.line_segment(
                [
                    Pos2::new(r.left() + 3.2, y_script),
                    Pos2::new(r.right() - 3.2, y_script),
                ],
                Stroke::new(1.5_f32, WHITE),
            );
            // Tiny calligraphic accents above script
            for fx in [0.30, 0.50, 0.70] {
                p.circle_filled(
                    Pos2::new(r.left() + r.width() * fx, y_script - 1.1),
                    0.55,
                    WHITE,
                );
            }
            // Horizontal sword beneath script
            p.line_segment(
                [
                    Pos2::new(r.left() + 4.0, y_sword),
                    Pos2::new(r.right() - 3.6, y_sword),
                ],
                Stroke::new(0.95_f32, WHITE),
            );
            p.line_segment(
                [
                    Pos2::new(r.right() - 4.6, y_sword - 0.9),
                    Pos2::new(r.right() - 4.6, y_sword + 0.9),
                ],
                Stroke::new(0.8_f32, WHITE),
            );
        }
        Emblem::BrazilDiamond => {
            let diamond = vec![
                Pos2::new(r.center().x, r.top() + 1.5),
                Pos2::new(r.right() - 2.2, r.center().y),
                Pos2::new(r.center().x, r.bottom() - 1.5),
                Pos2::new(r.left() + 2.2, r.center().y),
            ];
            p.add(Shape::convex_polygon(diamond, YELLOW, Stroke::NONE));
            p.circle_filled(r.center(), 2.2, NAVY);
        }
        Emblem::Taegeuk => {
            let c = r.center();
            p.circle_filled(Pos2::new(c.x, c.y - 0.5), 2.3, RED);
            p.circle_filled(Pos2::new(c.x, c.y + 0.8), 2.1, BLUE);
            // Four corner trigram strokes
            let s = Stroke::new(0.9_f32, BLACK);
            p.line_segment(
                [
                    Pos2::new(r.left() + 2.2, r.top() + 3.2),
                    Pos2::new(r.left() + 4.4, r.top() + 1.6),
                ],
                s,
            );
            p.line_segment(
                [
                    Pos2::new(r.right() - 4.4, r.top() + 1.6),
                    Pos2::new(r.right() - 2.2, r.top() + 3.2),
                ],
                s,
            );
            p.line_segment(
                [
                    Pos2::new(r.left() + 2.2, r.bottom() - 3.2),
                    Pos2::new(r.left() + 4.4, r.bottom() - 1.6),
                ],
                s,
            );
            p.line_segment(
                [
                    Pos2::new(r.right() - 4.4, r.bottom() - 1.6),
                    Pos2::new(r.right() - 2.2, r.bottom() - 3.2),
                ],
                s,
            );
        }
        Emblem::SunRays(col) => {
            let c = r.center();
            let s = Stroke::new(1.3_f32, col);
            p.line_segment([r.left_top(), r.right_bottom()], s);
            p.line_segment([r.right_top(), r.left_bottom()], s);
            p.line_segment([Pos2::new(r.left(), c.y), Pos2::new(r.right(), c.y)], s);
            p.line_segment([Pos2::new(c.x, r.top()), Pos2::new(c.x, r.bottom())], s);
            p.circle_filled(c, 2.3, col);
        }
        Emblem::BorderedInner {
            inset,
            center,
            crescent,
        } => {
            let inner = r.shrink2(Vec2::new(2.8, 2.2));
            if crescent {
                p.rect_filled(inner, 0.0, inset);
                draw_crescent(p, r.center(), 1.9, center);
            } else {
                p.rect_stroke(
                    r.shrink(1.0),
                    0.0,
                    Stroke::new(1.2_f32, inset),
                    StrokeKind::Inside,
                );
                p.circle_filled(r.center(), 2.0, center);
            }
        }
        Emblem::StLuciaTriangles => {
            let cx = r.center().x;
            p.add(Shape::convex_polygon(
                vec![
                    Pos2::new(cx, r.top() + 1.5),
                    Pos2::new(cx + 3.8, r.bottom() - 1.2),
                    Pos2::new(cx - 3.8, r.bottom() - 1.2),
                ],
                WHITE,
                Stroke::NONE,
            ));
            p.add(Shape::convex_polygon(
                vec![
                    Pos2::new(cx, r.top() + 2.6),
                    Pos2::new(cx + 2.8, r.bottom() - 1.2),
                    Pos2::new(cx - 2.8, r.bottom() - 1.2),
                ],
                BLACK,
                Stroke::NONE,
            ));
            p.add(Shape::convex_polygon(
                vec![
                    Pos2::new(cx, r.center().y),
                    Pos2::new(cx + 3.2, r.bottom() - 1.2),
                    Pos2::new(cx - 3.2, r.bottom() - 1.2),
                ],
                YELLOW,
                Stroke::NONE,
            ));
        }
        Emblem::Crosslets(col) => {
            for (fx, fy) in [(0.24, 0.24), (0.76, 0.24), (0.24, 0.76), (0.76, 0.76)] {
                let c = Pos2::new(r.left() + r.width() * fx, r.top() + r.height() * fy);
                p.line_segment(
                    [Pos2::new(c.x - 1.2, c.y), Pos2::new(c.x + 1.2, c.y)],
                    Stroke::new(0.8_f32, col),
                );
                p.line_segment(
                    [Pos2::new(c.x, c.y - 1.2), Pos2::new(c.x, c.y + 1.2)],
                    Stroke::new(0.8_f32, col),
                );
            }
        }
        Emblem::FlyStars(col) => {
            for (fx, fy, rad) in [(0.74, 0.30, 0.9), (0.84, 0.56, 0.9), (0.72, 0.74, 1.0)] {
                p.circle_filled(
                    Pos2::new(r.left() + r.width() * fx, r.top() + r.height() * fy),
                    rad,
                    col,
                );
            }
        }
        Emblem::RisingSun {
            color,
            x_frac,
            y_frac,
        } => {
            p.circle_filled(
                Pos2::new(r.left() + r.width() * x_frac, r.top() + r.height() * y_frac),
                1.5,
                color,
            );
        }
        Emblem::PanamaStars => {
            draw_star(
                p,
                Pos2::new(r.left() + r.width() * 0.25, r.top() + r.height() * 0.25),
                1.6,
                ROYAL_BLUE,
            );
            draw_star(
                p,
                Pos2::new(r.left() + r.width() * 0.75, r.top() + r.height() * 0.75),
                1.6,
                RED,
            );
        }
        Emblem::BurundiDisc => {
            p.circle_filled(r.center(), 2.8, WHITE);
            p.circle_filled(Pos2::new(r.center().x, r.center().y - 1.0), 0.7, RED);
            p.circle_filled(Pos2::new(r.center().x - 0.9, r.center().y + 0.8), 0.7, RED);
            p.circle_filled(Pos2::new(r.center().x + 0.9, r.center().y + 0.8), 0.7, RED);
        }
        Emblem::KazakhOrnament => {
            p.line_segment(
                [
                    Pos2::new(r.left() + 2.0, r.top() + 1.2),
                    Pos2::new(r.left() + 2.0, r.bottom() - 1.2),
                ],
                Stroke::new(1.2_f32, YELLOW),
            );
            p.circle_filled(Pos2::new(r.center().x + 0.8, r.center().y), 2.2, YELLOW);
        }
        Emblem::UzbekTrim => {
            let y1 = r.top() + r.height() / 3.0;
            let y2 = r.top() + r.height() * 2.0 / 3.0;
            p.line_segment(
                [Pos2::new(r.left(), y1), Pos2::new(r.right(), y1)],
                Stroke::new(0.8_f32, RED),
            );
            p.line_segment(
                [Pos2::new(r.left(), y2), Pos2::new(r.right(), y2)],
                Stroke::new(0.8_f32, RED),
            );
            draw_crescent(p, Pos2::new(r.left() + 3.4, r.top() + 2.2), 1.2, WHITE);
        }
        Emblem::MicronesiaStars => {
            let c = r.center();
            for (dx, dy) in [(0.0, -2.8), (0.0, 2.8), (-3.2, 0.0), (3.2, 0.0)] {
                p.circle_filled(Pos2::new(c.x + dx, c.y + dy), 0.95, WHITE);
            }
        }
        Emblem::ArubaStripes => {
            let y1 = r.top() + r.height() * 0.68;
            let y2 = r.top() + r.height() * 0.82;
            p.line_segment(
                [Pos2::new(r.left(), y1), Pos2::new(r.right(), y1)],
                Stroke::new(1.0_f32, YELLOW),
            );
            p.line_segment(
                [Pos2::new(r.left(), y2), Pos2::new(r.right(), y2)],
                Stroke::new(1.0_f32, YELLOW),
            );
            draw_star(p, Pos2::new(r.left() + 4.0, r.top() + 3.4), 1.6, RED);
        }
        Emblem::CuracaoStripe => {
            let y = r.top() + r.height() * 0.72;
            p.line_segment(
                [Pos2::new(r.left(), y), Pos2::new(r.right(), y)],
                Stroke::new(1.8_f32, YELLOW),
            );
            p.circle_filled(Pos2::new(r.left() + 3.2, r.top() + 2.6), 0.9, WHITE);
            p.circle_filled(Pos2::new(r.left() + 5.4, r.top() + 4.4), 1.2, WHITE);
        }
        Emblem::LowerRedBand => {
            let y = r.top() + r.height() * 0.68;
            p.line_segment(
                [Pos2::new(r.left(), y), Pos2::new(r.right(), y)],
                Stroke::new(2.6_f32, WHITE),
            );
            p.line_segment(
                [Pos2::new(r.left(), y), Pos2::new(r.right(), y)],
                Stroke::new(1.2_f32, RED),
            );
            p.circle_stroke(
                Pos2::new(r.left() + r.width() * 0.36, y),
                2.1,
                Stroke::new(0.8_f32, YELLOW),
            );
        }
        Emblem::CentralRedBar => {
            let w = r.width() * 0.16;
            let mid = r.center().x;
            p.rect_filled(
                Rect::from_min_max(
                    Pos2::new(mid - w * 0.5, r.top()),
                    Pos2::new(mid + w * 0.5, r.bottom()),
                ),
                0.0,
                RED,
            );
            p.circle_filled(Pos2::new(r.left() + 3.2, r.top() + 1.8), 1.0, YELLOW);
        }
        Emblem::SriLankaPanels => {
            let inner = r.shrink(1.2);
            let split = inner.left() + inner.width() * 0.34;
            let left_panel =
                Rect::from_min_max(inner.left_top(), Pos2::new(split - 0.8, inner.bottom()));
            v_stripes(p, left_panel, &[TEAL, ORANGE]);
            let right_panel =
                Rect::from_min_max(Pos2::new(split, inner.top()), inner.right_bottom());
            p.rect_filled(right_panel, 0.0, MAROON);
            p.circle_filled(right_panel.center(), 1.6, GOLD);
        }
        Emblem::VaticanKeys => {
            p.circle_filled(
                Pos2::new(r.left() + r.width() * 0.74, r.center().y),
                1.5,
                GOLD,
            );
        }
        Emblem::MaltaCross => {
            let c = Pos2::new(r.left() + 3.2, r.top() + 3.0);
            p.line_segment(
                [Pos2::new(c.x - 1.5, c.y), Pos2::new(c.x + 1.5, c.y)],
                Stroke::new(0.9_f32, GREY),
            );
            p.line_segment(
                [Pos2::new(c.x, c.y - 1.5), Pos2::new(c.x, c.y + 1.5)],
                Stroke::new(0.9_f32, GREY),
            );
        }
        Emblem::NauruStar => {
            draw_star(
                p,
                Pos2::new(r.left() + r.width() * 0.25, r.top() + r.height() * 0.76),
                1.6,
                WHITE,
            );
        }
        Emblem::MarshallRay => {
            p.add(Shape::convex_polygon(
                vec![
                    r.left_bottom(),
                    Pos2::new(r.right(), r.top()),
                    Pos2::new(r.right(), r.top() + 3.4),
                ],
                ORANGE,
                Stroke::NONE,
            ));
            p.add(Shape::convex_polygon(
                vec![
                    r.left_bottom(),
                    Pos2::new(r.right(), r.top() + 3.4),
                    Pos2::new(r.right(), r.top() + 5.8),
                ],
                WHITE,
                Stroke::NONE,
            ));
            draw_star(p, Pos2::new(r.left() + 4.0, r.top() + 3.4), 1.7, WHITE);
        }
        Emblem::GuyanaInner => {
            let apex = r.left() + r.width() * 0.34;
            p.add(Shape::convex_polygon(
                vec![r.left_top(), Pos2::new(apex, r.center().y), r.left_bottom()],
                RED,
                Stroke::new(0.9_f32, BLACK),
            ));
        }
        Emblem::TimorInner => {
            let apex = r.left() + r.width() * 0.34;
            p.add(Shape::convex_polygon(
                vec![r.left_top(), Pos2::new(apex, r.center().y), r.left_bottom()],
                BLACK,
                Stroke::NONE,
            ));
            draw_star(
                p,
                Pos2::new(r.left() + r.width() * 0.13, r.center().y),
                1.4,
                WHITE,
            );
        }
    }
}

fn draw_crescent(p: &egui::Painter, center: Pos2, radius: f32, color: Color32) {
    // Draw a crisp C-shaped arc opening to the right, plus a small companion star dot.
    // Because it uses an arc stroke rather than a cutout circle, it works cleanly over both
    // solid and multi-color backgrounds (such as Algeria's green/white split).
    let steps = 10_usize;
    let start_deg = 42.0_f32;
    let end_deg = 318.0_f32;
    let mut pts = Vec::with_capacity(steps + 1);
    for i in 0..=steps {
        let deg = start_deg + (end_deg - start_deg) * (i as f32 / steps as f32);
        let rad = deg.to_radians();
        pts.push(Pos2::new(
            center.x + radius * rad.cos(),
            center.y + radius * rad.sin(),
        ));
    }
    let stroke_w = (radius * 0.45).clamp(0.85_f32, 1.25_f32);
    p.add(Shape::line(pts, Stroke::new(stroke_w, color)));
    p.circle_filled(
        Pos2::new(center.x + radius * 0.72, center.y),
        (radius * 0.34).clamp(0.65_f32, 0.95_f32),
        color,
    );
}

fn draw_star(p: &egui::Painter, center: Pos2, outer_r: f32, color: Color32) {
    if outer_r < 1.5 {
        p.circle_filled(center, outer_r * 0.65, color);
        return;
    }
    let inner_r = outer_r * 0.44;
    let mut inner_pts = Vec::with_capacity(5);
    let mut outer_pts = Vec::with_capacity(5);
    for i in 0..5 {
        let base_angle = -TAU / 4.0 + (i as f32) * (TAU / 5.0);
        outer_pts.push(Pos2::new(
            center.x + outer_r * base_angle.cos(),
            center.y + outer_r * base_angle.sin(),
        ));
        let mid_angle = base_angle + TAU / 10.0;
        inner_pts.push(Pos2::new(
            center.x + inner_r * mid_angle.cos(),
            center.y + inner_r * mid_angle.sin(),
        ));
    }
    p.add(Shape::convex_polygon(
        inner_pts.clone(),
        color,
        Stroke::NONE,
    ));
    for i in 0..5 {
        let prev_inner = inner_pts[(i + 4) % 5];
        let tip = outer_pts[i];
        let next_inner = inner_pts[i];
        p.add(Shape::convex_polygon(
            vec![prev_inner, tip, next_inner],
            color,
            Stroke::NONE,
        ));
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    const ALL_UN_SOVEREIGN_ISO2: &[&str] = &[
        "AD", "AE", "AF", "AG", "AL", "AM", "AO", "AR", "AT", "AU", "AZ", "BA", "BB", "BD", "BE",
        "BF", "BG", "BH", "BI", "BJ", "BN", "BO", "BR", "BS", "BT", "BW", "BY", "BZ", "CA", "CD",
        "CF", "CG", "CH", "CI", "CL", "CM", "CN", "CO", "CR", "CU", "CV", "CY", "CZ", "DE", "DJ",
        "DK", "DM", "DO", "DZ", "EC", "EE", "EG", "ER", "ES", "ET", "FI", "FJ", "FM", "FR", "GA",
        "GB", "GD", "GE", "GH", "GM", "GN", "GQ", "GR", "GT", "GW", "GY", "HN", "HR", "HT", "HU",
        "ID", "IE", "IL", "IN", "IQ", "IR", "IS", "IT", "JM", "JO", "JP", "KE", "KG", "KH", "KI",
        "KM", "KN", "KP", "KR", "KW", "KZ", "LA", "LB", "LC", "LI", "LK", "LR", "LS", "LT", "LU",
        "LV", "LY", "MA", "MC", "MD", "ME", "MG", "MH", "MK", "ML", "MM", "MN", "MR", "MT", "MU",
        "MV", "MW", "MX", "MY", "MZ", "NA", "NE", "NG", "NI", "NL", "NO", "NP", "NR", "NZ", "OM",
        "PA", "PE", "PG", "PH", "PK", "PL", "PS", "PT", "PW", "PY", "QA", "RO", "RS", "RU", "RW",
        "SA", "SB", "SC", "SD", "SE", "SG", "SI", "SK", "SL", "SM", "SN", "SO", "SR", "SS", "ST",
        "SV", "SY", "SZ", "TD", "TG", "TH", "TJ", "TL", "TM", "TN", "TO", "TR", "TT", "TV", "TZ",
        "UA", "UG", "US", "UY", "UZ", "VA", "VC", "VE", "VN", "VU", "WS", "YE", "ZA", "ZM", "ZW",
    ];

    const KEY_GEOIP_TERRITORIES: &[&str] = &[
        "TW", "HK", "MO", "XK", "PR", "EU", "GL", "FO", "AX", "JE", "GG", "GI", "IM", "AW", "CW",
        "BM", "KY", "EH", "AQ",
    ];

    #[test]
    fn country_name_covers_iso2_lan_fallback_and_unknown() {
        assert_eq!(country_name("US"), "United States");
        assert_eq!(country_name("dz"), "Algeria");
        assert_eq!(country_name("CZ"), "Czechia");
        assert_eq!(country_name("SG"), "Singapore");
        assert_eq!(country_name("MX"), "Mexico");
        assert_eq!(country_name("NZ"), "New Zealand");
        assert_eq!(country_name("XK"), "Kosovo");
        assert_eq!(country_name("LAN"), "Local Network");

        // Unassigned valid 2-letter ASCII code falls back to uppercase code, not "Unknown".
        assert_eq!(country_name("qz"), "QZ");
        assert_eq!(country_name("XZ"), "XZ");

        // Blank, "--", or invalid tokens return "Unknown".
        assert_eq!(country_name(""), "Unknown");
        assert_eq!(country_name("--"), "Unknown");
        assert_eq!(country_name("123"), "Unknown");

        assert!(is_known_country_or_lan("US"));
        assert!(is_known_country_or_lan("LAN"));
        assert!(is_known_country_or_lan("QZ"));
        assert!(!is_known_country_or_lan("--"));
        assert!(!is_known_country_or_lan(""));
        assert!(!is_known_country_or_lan("   "));
    }

    #[test]
    fn all_sovereign_iso_countries_and_key_territories_have_flag_graphics() {
        assert_eq!(ALL_UN_SOVEREIGN_ISO2.len(), 195);

        for &code in ALL_UN_SOVEREIGN_ISO2 {
            assert!(
                has_flag_graphic(code),
                "expected vector flag graphic for sovereign country {code}"
            );
            assert!(
                has_flag_graphic(&code.to_ascii_lowercase()),
                "expected case-insensitive match for {code}"
            );
        }

        for &code in KEY_GEOIP_TERRITORIES {
            assert!(
                has_flag_graphic(code),
                "expected vector flag graphic for territory/region {code}"
            );
        }

        // Explicitly check highlighted codes
        for code in [
            "SA", "MY", "DZ", "MA", "TN", "EG", "AE", "QA", "KW", "OM", "JO", "LB",
        ] {
            assert!(has_flag_graphic(code), "missing flag for {code}");
        }

        // Non-flag / fallback codes return false
        for non_flag in ["LAN", "lan", "--", "", "   ", "AP", "QZ", "XZ", "USA"] {
            assert!(
                !has_flag_graphic(non_flag),
                "did not expect vector flag graphic for {non_flag:?}"
            );
        }
    }

    #[test]
    fn paint_flag_renders_all_sovereign_flags_and_fallbacks_without_panicking() {
        let ctx = egui::Context::default();
        let _ = ctx.run(egui::RawInput::default(), |ctx| {
            egui::CentralPanel::default().show(ctx, |ui| {
                for &code in ALL_UN_SOVEREIGN_ISO2
                    .iter()
                    .chain(KEY_GEOIP_TERRITORIES.iter())
                    .chain(["LAN", "--", "", "QZ"].iter())
                {
                    let resp = inline_flag(ui, code);
                    assert_eq!(resp.rect.size(), Vec2::new(FLAG_W, FLAG_H));
                }
            });
        });
    }
}
