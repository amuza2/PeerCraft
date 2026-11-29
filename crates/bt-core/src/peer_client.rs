//! Decodes BitTorrent `peer_id` bytes (Azureus-style and Shadow-style) into
//! human-readable client names instead of printing raw binary bytes.

use crate::peer::PeerId;

/// Decodes a 20-byte BEP 3 `peer_id` into a clean client name (e.g. `qBittorrent 4.6.5`).
///
/// Prefer the BEP 10 extended handshake `v` field when available, falling back
/// to this decoder.
pub fn decode_peer_id(peer_id: &PeerId) -> String {
    // 1. Azureus-style: "-XXYYYY-..." where XX is a 2-char client code and YYYY is version.
    if peer_id[0] == b'-' && peer_id[7] == b'-' {
        let code = [peer_id[1], peer_id[2]];
        if let Some(name) = azureus_client_name(code) {
            let ver = format_azureus_version(&peer_id[3..7]);
            if ver.is_empty() {
                return name.to_owned();
            }
            return format!("{name} {ver}");
        }
        // Unknown Azureus-style code: only display if strictly printable ASCII
        if peer_id[1..7].iter().all(|b| b.is_ascii_alphanumeric()) {
            let tag = std::str::from_utf8(&peer_id[1..3]).unwrap_or("??");
            let ver = format_azureus_version(&peer_id[3..7]);
            return if ver.is_empty() {
                format!("Client {tag}")
            } else {
                format!("Client {tag} {ver}")
            };
        }
    }

    // 2. Mainline / Shadow-style: e.g. "M7-2-1--..." or "S58B-----..."
    if peer_id[0] == b'M' && peer_id[2] == b'-' && peer_id[4] == b'-' {
        let major = peer_id[1] as char;
        let minor = peer_id[3] as char;
        let patch = peer_id[5] as char;
        if major.is_ascii_digit() && minor.is_ascii_digit() && patch.is_ascii_digit() {
            return format!("BitTorrent {major}.{minor}.{patch}");
        }
    }

    if let Some(name) = shadow_client_name(peer_id[0]) {
        if peer_id[1..4].iter().all(|b| b.is_ascii_alphanumeric()) {
            let v1 = shadow_ver_char(peer_id[1]);
            let v2 = shadow_ver_char(peer_id[2]);
            let v3 = shadow_ver_char(peer_id[3]);
            return format!("{name} {v1}.{v2}.{v3}");
        }
    }

    // 3. Fallback: recognizable ASCII prefix like "OP" (Opera) or "exbc" (BitComet)
    if peer_id.starts_with(b"exbc") {
        return format!("BitComet {}.{}", peer_id[4], peer_id[5]);
    }
    if peer_id.starts_with(b"-PC") {
        return "PeerCraft".to_owned();
    }

    "Unknown".to_owned()
}

/// Sanitizes a BEP 10 extended handshake `v` client string, returning `None` if empty/garbage.
pub fn sanitize_client_version(v: &str) -> Option<String> {
    let cleaned: String = v
        .chars()
        .filter(|c| !c.is_control())
        .take(48)
        .collect::<String>()
        .trim()
        .to_owned();
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned)
    }
}

fn azureus_client_name(code: [u8; 2]) -> Option<&'static str> {
    match &code {
        b"PC" => Some("PeerCraft"),
        b"qB" => Some("qBittorrent"),
        b"UT" => Some("uTorrent"),
        b"UM" => Some("uTorrent Mac"),
        b"UW" => Some("uTorrent Web"),
        b"BT" => Some("BitTorrent"),
        b"TR" => Some("Transmission"),
        b"DE" => Some("Deluge"),
        b"LT" => Some("libtorrent"),
        b"lt" => Some("libTorrent (rakshasa)"),
        b"AZ" => Some("Azureus / Vuze"),
        b"BI" => Some("BiglyBT"),
        b"BC" => Some("BitComet"),
        b"BS" => Some("BTSlave"),
        b"FD" => Some("Free Download Manager"),
        b"KT" => Some("KTorrent"),
        b"RT" => Some("rTorrent"),
        b"WW" => Some("WebTorrent"),
        b"WD" => Some("WebTorrent Desktop"),
        b"PI" => Some("PicoTorrent"),
        b"TL" => Some("Tribler"),
        b"AR" => Some("Arctic"),
        b"HL" => Some("Halite"),
        b"AG" => Some("Ares"),
        b"A~" => Some("Ares"),
        b"FL" => Some("Flud"),
        b"XL" => Some("Xunlei"),
        b"SD" => Some("Thunder"),
        b"QD" => Some("QQDownload"),
        _ => None,
    }
}

fn shadow_client_name(prefix: u8) -> Option<&'static str> {
    match prefix {
        b'S' => Some("Shadow"),
        b'T' => Some("BitTornado"),
        b'A' => Some("ABC"),
        b'O' => Some("Osprey"),
        b'U' => Some("UPnP NAT BT"),
        _ => None,
    }
}

fn shadow_ver_char(b: u8) -> u8 {
    match b {
        b'0'..=b'9' => b - b'0',
        b'A'..=b'Z' => b - b'A' + 10,
        b'a'..=b'z' => b - b'a' + 36,
        _ => 0,
    }
}

fn format_azureus_version(bytes: &[u8]) -> String {
    if bytes.len() != 4 || !bytes.iter().all(|b| b.is_ascii_alphanumeric()) {
        return String::new();
    }
    let chars: Vec<char> = bytes.iter().map(|&b| b as char).collect();
    if chars[3] == '0' {
        format!("{}.{}.{}", chars[0], chars[1], chars[2])
    } else {
        format!("{}.{}.{}.{}", chars[0], chars[1], chars[2], chars[3])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_azureus_and_handles_binary_garbage() {
        assert_eq!(decode_peer_id(b"-qB4650-xxxxxxxxxxxx"), "qBittorrent 4.6.5");
        assert_eq!(decode_peer_id(b"-UT3550-123456789012"), "uTorrent 3.5.5");
        assert_eq!(
            decode_peer_id(b"-TR4050-abcdef123456"),
            "Transmission 4.0.5"
        );
        assert_eq!(decode_peer_id(b"-PC0001-123456789012"), "PeerCraft 0.0.0.1");
        assert_eq!(decode_peer_id(&[0xFF; 20]), "Unknown");
    }
}
