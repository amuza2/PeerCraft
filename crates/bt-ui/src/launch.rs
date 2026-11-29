//! Pure CLI `%U` launch-argument parsing and IPC payload encoding/decoding
//! for `magnet:` URIs and `.torrent` file paths.

use std::path::PathBuf;

/// Normalized external launch target from CLI `%U` arguments or single-instance IPC.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LaunchInput {
    Magnet(String),
    TorrentFile(PathBuf),
    FocusOnly,
}

/// Parses a single CLI positional argument or IPC line into a [`LaunchInput`].
///
/// Accepts `magnet:?...` URIs, `file://...` URIs (stripping `file://` and percent-decoding),
/// and local `.torrent` paths. Unknown flags (starting with `-`) and unrecognized arguments
/// are ignored gracefully (`None`).
pub fn parse_launch_arg(arg: &str) -> Option<LaunchInput> {
    let trimmed = arg.trim();
    if trimmed.is_empty() || trimmed.starts_with('-') {
        return None;
    }

    if trimmed.len() >= 8 && trimmed[..8].eq_ignore_ascii_case("magnet:?") {
        return Some(LaunchInput::Magnet(trimmed.to_owned()));
    }

    if trimmed.len() >= 7 && trimmed[..7].eq_ignore_ascii_case("file://") {
        let rest = &trimmed[7..];
        let without_host = if rest.len() >= 10 && rest[..10].eq_ignore_ascii_case("localhost/") {
            &rest[9..]
        } else {
            rest
        };
        let decoded = percent_decode(without_host);
        if decoded.is_empty() {
            return None;
        }
        return Some(LaunchInput::TorrentFile(PathBuf::from(decoded)));
    }

    if has_torrent_extension(trimmed) {
        return Some(LaunchInput::TorrentFile(PathBuf::from(trimmed)));
    }

    None
}

/// Parses an iterator of CLI positional arguments (typically `std::env::args().skip(1)`).
pub fn parse_cli_args<I, S>(args: I) -> Vec<LaunchInput>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    args.into_iter()
        .filter_map(|a| parse_launch_arg(a.as_ref()))
        .collect()
}

/// Encodes launch inputs as a newline-delimited UTF-8 IPC message (or `PING\n` when empty).
pub fn encode_ipc_payload(inputs: &[LaunchInput]) -> String {
    let mut lines = Vec::new();
    for item in inputs {
        match item {
            LaunchInput::Magnet(uri) => {
                let clean = uri.replace(['\r', '\n'], "");
                if !clean.is_empty() {
                    lines.push(clean);
                }
            }
            LaunchInput::TorrentFile(path) => {
                let clean = path.to_string_lossy().replace(['\r', '\n'], "");
                if !clean.is_empty() {
                    lines.push(clean);
                }
            }
            LaunchInput::FocusOnly => {}
        }
    }
    if lines.is_empty() {
        "PING\n".to_owned()
    } else {
        let mut out = lines.join("\n");
        out.push('\n');
        out
    }
}

/// Decodes a newline-delimited UTF-8 IPC message into [`LaunchInput`] items.
pub fn decode_ipc_payload(raw: &str) -> Vec<LaunchInput> {
    let mut out = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.eq_ignore_ascii_case("PING") {
            out.push(LaunchInput::FocusOnly);
        } else if let Some(item) = parse_launch_arg(trimmed) {
            out.push(item);
        } else if !trimmed.starts_with('-') {
            // Fallback for file://-decoded paths that may not end in `.torrent`.
            out.push(LaunchInput::TorrentFile(PathBuf::from(trimmed)));
        }
    }
    if out.is_empty() && !raw.trim().is_empty() {
        out.push(LaunchInput::FocusOnly);
    }
    out
}

fn has_torrent_extension(s: &str) -> bool {
    s.len() > 8 && s[s.len() - 8..].eq_ignore_ascii_case(".torrent")
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

const fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_magnet_torrent_and_file_uri_args() {
        let magnet = "magnet:?xt=urn:btih:ed0f013475535f19b5410d68fd20f627e4950b1f&dn=arch.iso";
        let args = [
            "--unknown-flag",
            "-v",
            magnet,
            "/home/user/downloads/ubuntu.torrent",
            "file:///home/user/My%20Downloads/arch%20linux%20%28x64%29.torrent",
            "file://localhost/tmp/test%20file.torrent",
            "not-a-torrent.txt",
        ];

        let parsed = parse_cli_args(args);
        assert_eq!(
            parsed,
            vec![
                LaunchInput::Magnet(magnet.to_owned()),
                LaunchInput::TorrentFile(PathBuf::from("/home/user/downloads/ubuntu.torrent")),
                LaunchInput::TorrentFile(PathBuf::from(
                    "/home/user/My Downloads/arch linux (x64).torrent"
                )),
                LaunchInput::TorrentFile(PathBuf::from("/tmp/test file.torrent")),
            ]
        );
    }

    #[test]
    fn ipc_payload_roundtrip_and_ping() {
        assert_eq!(encode_ipc_payload(&[]), "PING\n");
        assert_eq!(decode_ipc_payload("PING\n"), vec![LaunchInput::FocusOnly]);

        let inputs = vec![
            LaunchInput::Magnet(
                "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567".to_owned(),
            ),
            LaunchInput::TorrentFile(PathBuf::from("/tmp/my file.torrent")),
        ];
        let encoded = encode_ipc_payload(&inputs);
        let decoded = decode_ipc_payload(&encoded);
        assert_eq!(decoded, inputs);
    }
}
