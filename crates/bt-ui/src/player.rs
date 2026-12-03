//! External media player discovery, launch specification, and `mpv` JSON IPC controller.
//!
//! Never delegates `http://` torrent stream URLs to `xdg-open`, `open`, or web browsers so
//! streaming never triggers an unintended browser file download.

use std::fmt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use bt_core::{InfoHash, StreamPlayerPreference};

static IPC_SEQ: AtomicU64 = AtomicU64::new(1);

/// Resolved process invocation for an external media player.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlayerLaunchSpec {
    pub program: String,
    pub args: Vec<String>,
    pub display_name: String,
    pub is_mpv: bool,
    pub ipc_path: Option<String>,
}

/// Typed error returned when no supported media player can be found or spawned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlayerLaunchError {
    NoPlayerFound {
        preference: StreamPlayerPreference,
        searched: Vec<String>,
    },
    CustomCommandEmpty,
    CustomBinaryNotFound {
        program: String,
    },
    SpawnFailed {
        program: String,
        message: String,
    },
}

impl fmt::Display for PlayerLaunchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoPlayerFound {
                preference,
                searched,
            } => {
                let list = if searched.is_empty() {
                    "mpv, vlc".to_owned()
                } else {
                    searched.join(", ")
                };
                write!(
                    f,
                    "No supported media player found for '{}' (checked: {list}). \
                     Install mpv or VLC, configure a custom player in Options -> Preferences, \
                     or copy the stream URL into your media player.",
                    preference.display_name()
                )
            }
            Self::CustomCommandEmpty => write!(
                f,
                "Custom media player command is empty. Set a player command in Options -> Preferences or switch Player to Auto (mpv / VLC)."
            ),
            Self::CustomBinaryNotFound { program } => write!(
                f,
                "Custom media player '{program}' was not found on PATH or at that path. \
                 Update the command in Options -> Preferences or copy the stream URL."
            ),
            Self::SpawnFailed { program, message } => {
                write!(f, "Failed to launch media player '{program}': {message}")
            }
        }
    }
}

/// Commands dispatched from the in-app **Player** tab to a connected `mpv` JSON IPC session.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum MpvCommand {
    TogglePause,
    SetPause(bool),
    SeekAbsolute(f64),
    SeekRelative(f64),
    SetVolume(f64),
    SetMute(bool),
    FocusWindow,
    Quit,
}

/// Live playback state mirrored from `mpv` JSON IPC (or external player lifecycle).
#[derive(Debug, Clone, PartialEq)]
pub struct MpvPlayerState {
    pub info_hash: InfoHash,
    pub player_name: String,
    pub is_mpv: bool,
    pub connected: bool,
    pub connecting: bool,
    pub exited: bool,
    pub paused: bool,
    pub paused_for_cache: bool,
    pub time_pos: f64,
    pub duration: f64,
    pub volume: f64,
    pub mute: bool,
    pub media_title: Option<String>,
    pub last_error: Option<String>,
}

impl MpvPlayerState {
    pub fn new(info_hash: InfoHash, player_name: String, is_mpv: bool) -> Self {
        Self {
            info_hash,
            player_name,
            is_mpv,
            connected: false,
            connecting: is_mpv,
            exited: false,
            paused: false,
            paused_for_cache: false,
            time_pos: 0.0,
            duration: 0.0,
            volume: 100.0,
            mute: false,
            media_title: None,
            last_error: None,
        }
    }
}

/// Returns the ordered list of media player executable candidates for the current OS and preference.
pub fn platform_player_candidates(pref: StreamPlayerPreference) -> &'static [&'static str] {
    #[cfg(target_os = "linux")]
    match pref {
        StreamPlayerPreference::Auto => &["mpv", "vlc", "haruna", "celluloid", "smplayer"],
        StreamPlayerPreference::Mpv => &["mpv"],
        StreamPlayerPreference::Vlc => &["vlc"],
        StreamPlayerPreference::Custom => &[],
    }

    #[cfg(target_os = "macos")]
    match pref {
        StreamPlayerPreference::Auto => &[
            "mpv",
            "/opt/homebrew/bin/mpv",
            "/usr/local/bin/mpv",
            "vlc",
            "/Applications/VLC.app/Contents/MacOS/VLC",
            "iina",
            "/Applications/IINA.app/Contents/MacOS/iina-cli",
            "/Applications/IINA.app/Contents/MacOS/IINA",
        ],
        StreamPlayerPreference::Mpv => &["mpv", "/opt/homebrew/bin/mpv", "/usr/local/bin/mpv"],
        StreamPlayerPreference::Vlc => &["vlc", "/Applications/VLC.app/Contents/MacOS/VLC"],
        StreamPlayerPreference::Custom => &[],
    }

    #[cfg(target_os = "windows")]
    match pref {
        StreamPlayerPreference::Auto => &[
            "mpv.exe",
            "mpv",
            "vlc.exe",
            "vlc",
            r"C:\Program Files\VideoLAN\VLC\vlc.exe",
            r"C:\Program Files (x86)\VideoLAN\VLC\vlc.exe",
        ],
        StreamPlayerPreference::Mpv => &["mpv.exe", "mpv"],
        StreamPlayerPreference::Vlc => &[
            "vlc.exe",
            "vlc",
            r"C:\Program Files\VideoLAN\VLC\vlc.exe",
            r"C:\Program Files (x86)\VideoLAN\VLC\vlc.exe",
        ],
        StreamPlayerPreference::Custom => &[],
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    match pref {
        StreamPlayerPreference::Auto => &["mpv", "vlc"],
        StreamPlayerPreference::Mpv => &["mpv"],
        StreamPlayerPreference::Vlc => &["vlc"],
        StreamPlayerPreference::Custom => &[],
    }
}

/// Allocates a unique per-session `mpv` IPC endpoint path (Unix domain socket on Unix,
/// named pipe on Windows).
pub fn next_mpv_ipc_path() -> String {
    let pid = std::process::id();
    let seq = IPC_SEQ.fetch_add(1, Ordering::Relaxed);
    #[cfg(windows)]
    {
        format!(r"\\.\pipe\peercraft-mpv-{pid}-{seq}")
    }
    #[cfg(not(windows))]
    {
        std::env::temp_dir()
            .join(format!("peercraft-mpv-{pid}-{seq}.sock"))
            .to_string_lossy()
            .into_owned()
    }
}

/// Splits a custom player command string into tokens, respecting single and double quotes.
pub fn split_command_line(input: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        match quote {
            Some(q) => {
                if ch == q {
                    quote = None;
                } else if ch == '\\' && q == '"' {
                    if let Some(&next) = chars.peek() {
                        if next == '"' || next == '\\' {
                            let _ = chars.next();
                            cur.push(next);
                        } else {
                            cur.push(ch);
                        }
                    } else {
                        cur.push(ch);
                    }
                } else {
                    cur.push(ch);
                }
            }
            None => {
                if ch == '\'' || ch == '"' {
                    quote = Some(ch);
                } else if ch.is_whitespace() {
                    if !cur.is_empty() {
                        tokens.push(std::mem::take(&mut cur));
                    }
                } else {
                    cur.push(ch);
                }
            }
        }
    }
    if !cur.is_empty() {
        tokens.push(cur);
    }
    tokens
}

fn executable_stem_lower(program: &str) -> String {
    let base = program
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or(program)
        .to_ascii_lowercase();
    base.strip_suffix(".exe").unwrap_or(&base).to_owned()
}

fn friendly_player_name(program: &str) -> String {
    match executable_stem_lower(program).as_str() {
        "mpv" => "mpv".to_owned(),
        "vlc" => "VLC".to_owned(),
        "haruna" => "Haruna".to_owned(),
        "celluloid" => "Celluloid".to_owned(),
        "smplayer" => "SMPlayer".to_owned(),
        "iina" | "iina-cli" => "IINA".to_owned(),
        other => other.to_owned(),
    }
}

fn is_browser_or_generic_opener(program: &str) -> bool {
    matches!(
        executable_stem_lower(program).as_str(),
        "xdg-open" | "open" | "cmd" | "start" | "gio" | "kde-open" | "kde-open5" | "kioclient"
    )
}

/// Builds a [`PlayerLaunchSpec`] from `pref`, `custom_cmd`, `url`, `filename`, `ipc_path`,
/// `candidates`, and an injectable executable probe callback.
///
/// Guarantees:
/// - `mpv` always receives `--input-ipc-server=<ipc_path>`, `--force-window=immediate`, and
///   `--title=PeerCraft - <filename>`.
/// - Generic URL openers (`xdg-open`, `open`, `cmd`) are never returned automatically.
pub fn build_player_launch_spec<F>(
    pref: StreamPlayerPreference,
    custom_cmd: &str,
    url: &str,
    filename: &str,
    ipc_path: &str,
    candidates: &[&str],
    mut probe: F,
) -> Result<PlayerLaunchSpec, PlayerLaunchError>
where
    F: FnMut(&str) -> Option<String>,
{
    let title = format!("PeerCraft - {filename}");

    if pref == StreamPlayerPreference::Custom {
        let tokens = split_command_line(custom_cmd.trim());
        let Some((raw_program, raw_args)) = tokens.split_first() else {
            return Err(PlayerLaunchError::CustomCommandEmpty);
        };
        let resolved =
            probe(raw_program).ok_or_else(|| PlayerLaunchError::CustomBinaryNotFound {
                program: raw_program.clone(),
            })?;
        let is_mpv = executable_stem_lower(&resolved) == "mpv";
        let mut args = Vec::with_capacity(raw_args.len() + 4);
        let mut has_url = false;
        let mut has_ipc = false;
        let mut has_force_window = false;
        let mut has_title = false;
        for arg in raw_args {
            if arg.contains("{url}") {
                has_url = true;
            }
            if arg.starts_with("--input-ipc-server") {
                has_ipc = true;
            }
            if arg.starts_with("--force-window") {
                has_force_window = true;
            }
            if arg.starts_with("--title") {
                has_title = true;
            }
            let substituted = arg.replace("{url}", url).replace("{title}", &title);
            args.push(substituted);
        }
        let mut ipc_attached = None;
        if is_mpv {
            if !has_ipc {
                args.insert(0, format!("--input-ipc-server={ipc_path}"));
                ipc_attached = Some(ipc_path.to_owned());
            }
            if !has_force_window {
                args.push("--force-window=immediate".to_owned());
            }
            if !has_title {
                args.push(format!("--title={title}"));
            }
        }
        if !has_url {
            args.push(url.to_owned());
        }
        return Ok(PlayerLaunchSpec {
            display_name: friendly_player_name(&resolved),
            program: resolved,
            args,
            is_mpv: is_mpv && ipc_attached.is_some(),
            ipc_path: ipc_attached,
        });
    }

    let mut searched = Vec::new();
    for &candidate in candidates {
        if is_browser_or_generic_opener(candidate) {
            continue;
        }
        searched.push(candidate.to_owned());
        if let Some(resolved) = probe(candidate) {
            if is_browser_or_generic_opener(&resolved) {
                continue;
            }
            let stem = executable_stem_lower(&resolved);
            let is_mpv = stem == "mpv";
            let (args, ipc_attached) = if is_mpv {
                (
                    vec![
                        format!("--input-ipc-server={ipc_path}"),
                        "--force-window=immediate".to_owned(),
                        format!("--title={title}"),
                        url.to_owned(),
                    ],
                    Some(ipc_path.to_owned()),
                )
            } else if stem == "vlc" {
                (vec![format!("--meta-title={title}"), url.to_owned()], None)
            } else {
                (vec![url.to_owned()], None)
            };
            return Ok(PlayerLaunchSpec {
                display_name: friendly_player_name(&resolved),
                program: resolved,
                args,
                is_mpv,
                ipc_path: ipc_attached,
            });
        }
    }

    Err(PlayerLaunchError::NoPlayerFound {
        preference: pref,
        searched,
    })
}

/// Probes the local system (`PATH` or explicit absolute/relative path) for an executable binary.
pub fn find_executable(candidate: &str) -> Option<String> {
    let trimmed = candidate.trim();
    if trimmed.is_empty() {
        return None;
    }
    let candidate_path = Path::new(trimmed);
    if trimmed.contains('/') || trimmed.contains('\\') {
        return is_executable_file(candidate_path).then(|| trimmed.to_owned());
    }
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let full = dir.join(trimmed);
        if is_executable_file(&full) {
            return Some(full.to_string_lossy().into_owned());
        }
        #[cfg(windows)]
        {
            if candidate_path.extension().is_none() {
                for ext in [".exe", ".cmd", ".bat"] {
                    let with_ext = dir.join(format!("{trimmed}{ext}"));
                    if is_executable_file(&with_ext) {
                        return Some(with_ext.to_string_lossy().into_owned());
                    }
                }
            }
        }
    }
    None
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

/// Formats an [`MpvCommand`] into a newline-terminated `mpv` JSON IPC request.
pub fn encode_mpv_command(cmd: MpvCommand) -> String {
    match cmd {
        MpvCommand::TogglePause => "{\"command\":[\"cycle\",\"pause\"]}\n".to_owned(),
        MpvCommand::SetPause(paused) => {
            format!("{{\"command\":[\"set_property\",\"pause\",{paused}]}}\n")
        }
        MpvCommand::SeekAbsolute(secs) => {
            let clamped = if secs.is_finite() { secs.max(0.0) } else { 0.0 };
            format!("{{\"command\":[\"seek\",{clamped:.3},\"absolute\"]}}\n")
        }
        MpvCommand::SeekRelative(delta) => {
            let safe = if delta.is_finite() { delta } else { 0.0 };
            format!("{{\"command\":[\"seek\",{safe:.3},\"relative\"]}}\n")
        }
        MpvCommand::SetVolume(vol) => {
            let clamped = if vol.is_finite() {
                vol.clamp(0.0, 150.0)
            } else {
                100.0
            };
            format!("{{\"command\":[\"set_property\",\"volume\",{clamped:.1}]}}\n")
        }
        MpvCommand::SetMute(mute) => {
            format!("{{\"command\":[\"set_property\",\"mute\",{mute}]}}\n")
        }
        MpvCommand::FocusWindow => {
            "{\"command\":[\"set_property\",\"window-minimized\",false]}\n".to_owned()
        }
        MpvCommand::Quit => "{\"command\":[\"quit\"]}\n".to_owned(),
    }
}

/// Parses a single JSON line emitted by `mpv` IPC and applies any `property-change` event
/// onto `state`. Returns `true` when `state` changed.
pub fn apply_mpv_ipc_line(state: &mut MpvPlayerState, line: &str) -> bool {
    let trimmed = line.trim();
    if !trimmed.starts_with('{') {
        return false;
    }
    if json_string_field(trimmed, "event").as_deref() != Some("property-change") {
        return false;
    }
    let Some(name) = json_string_field(trimmed, "name") else {
        return false;
    };
    let Some(raw_data) = json_raw_field(trimmed, "data") else {
        return false;
    };
    match name.as_str() {
        "pause" => {
            if let Some(b) = parse_json_bool(raw_data) {
                state.paused = b;
                return true;
            }
        }
        "paused-for-cache" => {
            if let Some(b) = parse_json_bool(raw_data) {
                state.paused_for_cache = b;
                return true;
            }
        }
        "mute" => {
            if let Some(b) = parse_json_bool(raw_data) {
                state.mute = b;
                return true;
            }
        }
        "time-pos" => {
            if let Some(v) = parse_json_f64(raw_data) {
                state.time_pos = v.max(0.0);
                return true;
            }
        }
        "duration" => {
            if let Some(v) = parse_json_f64(raw_data) {
                state.duration = v.max(0.0);
                return true;
            }
        }
        "volume" => {
            if let Some(v) = parse_json_f64(raw_data) {
                state.volume = v.clamp(0.0, 150.0);
                return true;
            }
        }
        "media-title" => {
            if let Some(title) = parse_json_string(raw_data) {
                state.media_title = Some(title);
                return true;
            }
        }
        _ => {}
    }
    false
}

fn find_json_key_value_start(json: &str, key: &str) -> Option<usize> {
    let bytes = json.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut depth = 0usize;

    while i < len {
        match bytes[i] {
            b'{' | b'[' => {
                depth += 1;
                i += 1;
            }
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            b'"' => {
                let start = i;
                i += 1;
                while i < len {
                    if bytes[i] == b'\\' {
                        i = (i + 2).min(len);
                    } else if bytes[i] == b'"' {
                        break;
                    } else {
                        i += 1;
                    }
                }
                if i >= len {
                    return None;
                }
                let raw_key = &json[start + 1..i];
                i += 1;
                // Only match top-level object keys (depth == 1).
                if depth == 1 && raw_key == key {
                    while i < len && bytes[i].is_ascii_whitespace() {
                        i += 1;
                    }
                    if i < len && bytes[i] == b':' {
                        i += 1;
                        while i < len && bytes[i].is_ascii_whitespace() {
                            i += 1;
                        }
                        return Some(i);
                    }
                }
            }
            _ => i += 1,
        }
    }
    None
}

fn json_raw_field<'a>(json: &'a str, key: &str) -> Option<&'a str> {
    let start = find_json_key_value_start(json, key)?;
    let bytes = json.as_bytes();
    let len = bytes.len();
    if start >= len {
        return None;
    }
    if bytes[start] == b'"' {
        let mut i = start + 1;
        while i < len {
            if bytes[i] == b'\\' {
                i = (i + 2).min(len);
            } else if bytes[i] == b'"' {
                return Some(&json[start..=i]);
            } else {
                i += 1;
            }
        }
        None
    } else if bytes[start] == b'{' || bytes[start] == b'[' {
        let mut depth = 0usize;
        let mut in_str = false;
        let mut i = start;
        while i < len {
            let b = bytes[i];
            if in_str {
                if b == b'\\' {
                    i = (i + 2).min(len);
                    continue;
                } else if b == b'"' {
                    in_str = false;
                }
            } else {
                match b {
                    b'"' => in_str = true,
                    b'{' | b'[' => depth += 1,
                    b'}' | b']' => {
                        depth = depth.saturating_sub(1);
                        if depth == 0 {
                            return Some(&json[start..=i]);
                        }
                    }
                    _ => {}
                }
            }
            i += 1;
        }
        None
    } else {
        let mut i = start;
        while i < len && !matches!(bytes[i], b',' | b'}' | b']' | b' ' | b'\t' | b'\r' | b'\n') {
            i += 1;
        }
        Some(&json[start..i])
    }
}

fn json_string_field(json: &str, key: &str) -> Option<String> {
    parse_json_string(json_raw_field(json, key)?)
}

fn parse_json_bool(raw: &str) -> Option<bool> {
    match raw.trim() {
        "true" => Some(true),
        "false" => Some(false),
        _ => None,
    }
}

fn parse_json_f64(raw: &str) -> Option<f64> {
    let v: f64 = raw.trim().parse().ok()?;
    v.is_finite().then_some(v)
}

fn parse_json_string(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let inner = trimmed.strip_prefix('"')?.strip_suffix('"')?;
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            match chars.next() {
                Some('"') => out.push('"'),
                Some('\\') => out.push('\\'),
                Some('/') => out.push('/'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('u') => {
                    let mut hex = String::with_capacity(4);
                    for _ in 0..4 {
                        if let Some(h) = chars.next() {
                            hex.push(h);
                        }
                    }
                    if let Ok(code) = u32::from_str_radix(&hex, 16) {
                        if let Some(c) = char::from_u32(code) {
                            out.push(c);
                        }
                    }
                }
                Some(other) => out.push(other),
                None => break,
            }
        } else {
            out.push(ch);
        }
    }
    Some(out)
}

/// Active media player session managed by `LiveEngineBridge` in `main.rs`.
pub struct ActivePlayerSession {
    state: Arc<Mutex<MpvPlayerState>>,
    cmd_tx: Option<mpsc::Sender<MpvCommand>>,
    stop_flag: Arc<AtomicBool>,
    ipc_path: Option<String>,
}

impl ActivePlayerSession {
    /// Probes for a supported media player, spawns it for `(url, filename)`, and attaches
    /// a background `mpv` JSON IPC thread when `mpv` is launched.
    pub fn launch(
        info_hash: InfoHash,
        url: &str,
        filename: &str,
        pref: StreamPlayerPreference,
        custom_cmd: &str,
    ) -> Result<(Self, String), PlayerLaunchError> {
        let ipc_path = next_mpv_ipc_path();
        let candidates = platform_player_candidates(pref);
        let spec = build_player_launch_spec(
            pref,
            custom_cmd,
            url,
            filename,
            &ipc_path,
            candidates,
            find_executable,
        )?;

        #[cfg(unix)]
        if let Some(ref sock) = spec.ipc_path {
            let _ = std::fs::remove_file(sock);
        }

        let child = Command::new(&spec.program)
            .args(&spec.args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|err| PlayerLaunchError::SpawnFailed {
                program: spec.program.clone(),
                message: err.to_string(),
            })?;

        let display_name = spec.display_name.clone();
        let state = Arc::new(Mutex::new(MpvPlayerState::new(
            info_hash,
            display_name.clone(),
            spec.is_mpv,
        )));
        let stop_flag = Arc::new(AtomicBool::new(false));

        let cmd_tx = if let Some(ref sock_path) = spec.ipc_path {
            let (tx, rx) = mpsc::channel();
            let state_bg = Arc::clone(&state);
            let stop_bg = Arc::clone(&stop_flag);
            let sock_bg = sock_path.clone();
            let _ = std::thread::Builder::new()
                .name("peercraft-mpv-ipc".to_owned())
                .spawn(move || {
                    run_mpv_ipc_worker(child, sock_bg, rx, state_bg, stop_bg);
                });
            Some(tx)
        } else {
            // Monitor non-mpv child exit in a tiny background waiter so the UI knows when closed.
            let state_bg = Arc::clone(&state);
            let stop_bg = Arc::clone(&stop_flag);
            let _ = std::thread::Builder::new()
                .name("peercraft-player-wait".to_owned())
                .spawn(move || {
                    monitor_external_player_child(child, state_bg, stop_bg);
                });
            None
        };

        Ok((
            Self {
                state,
                cmd_tx,
                stop_flag,
                ipc_path: spec.ipc_path,
            },
            display_name,
        ))
    }

    pub fn snapshot(&self) -> MpvPlayerState {
        match self.state.lock() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }

    pub fn send_command(&self, cmd: MpvCommand) {
        if let Some(ref tx) = self.cmd_tx {
            let _ = tx.send(cmd);
        }
    }

    /// Gracefully stops the IPC loop and asks `mpv` to quit (if connected).
    pub fn stop_and_quit(&mut self) {
        if let Some(ref tx) = self.cmd_tx {
            let _ = tx.send(MpvCommand::Quit);
        }
        self.stop_flag.store(true, Ordering::Release);
    }
}

impl Drop for ActivePlayerSession {
    fn drop(&mut self) {
        self.stop_flag.store(true, Ordering::Release);
        #[cfg(unix)]
        if let Some(ref sock) = self.ipc_path {
            let _ = std::fs::remove_file(sock);
        }
    }
}

fn lock_player_state(state: &Mutex<MpvPlayerState>) -> std::sync::MutexGuard<'_, MpvPlayerState> {
    match state.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn monitor_external_player_child(
    mut child: Child,
    state: Arc<Mutex<MpvPlayerState>>,
    stop_flag: Arc<AtomicBool>,
) {
    loop {
        if stop_flag.load(Ordering::Acquire) {
            return;
        }
        match child.try_wait() {
            Ok(Some(_)) | Err(_) => {
                let mut st = lock_player_state(&state);
                st.exited = true;
                return;
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(250)),
        }
    }
}

const MPV_OBSERVE_INIT: &str = concat!(
    "{\"command\":[\"observe_property\",1,\"pause\"]}\n",
    "{\"command\":[\"observe_property\",2,\"time-pos\"]}\n",
    "{\"command\":[\"observe_property\",3,\"duration\"]}\n",
    "{\"command\":[\"observe_property\",4,\"volume\"]}\n",
    "{\"command\":[\"observe_property\",5,\"mute\"]}\n",
    "{\"command\":[\"observe_property\",6,\"paused-for-cache\"]}\n",
    "{\"command\":[\"observe_property\",7,\"media-title\"]}\n",
);

#[cfg(unix)]
fn run_mpv_ipc_worker(
    mut child: Child,
    ipc_path: String,
    cmd_rx: mpsc::Receiver<MpvCommand>,
    state: Arc<Mutex<MpvPlayerState>>,
    stop_flag: Arc<AtomicBool>,
) {
    use std::io::{Read, Write};
    use std::os::unix::net::UnixStream;

    let deadline = Instant::now() + Duration::from_secs(8);
    let mut stream = loop {
        if stop_flag.load(Ordering::Acquire) {
            let _ = std::fs::remove_file(&ipc_path);
            return;
        }
        if let Ok(Some(_)) = child.try_wait() {
            let mut st = lock_player_state(&state);
            st.connecting = false;
            st.connected = false;
            st.exited = true;
            let _ = std::fs::remove_file(&ipc_path);
            return;
        }
        match UnixStream::connect(&ipc_path) {
            Ok(s) => break s,
            Err(_) => {
                if Instant::now() >= deadline {
                    let mut st = lock_player_state(&state);
                    st.connecting = false;
                    st.last_error = Some("Timed out connecting to mpv IPC socket".to_owned());
                    return;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    };

    let _ = stream.set_read_timeout(Some(Duration::from_millis(60)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
    if stream.write_all(MPV_OBSERVE_INIT.as_bytes()).is_err() {
        let mut st = lock_player_state(&state);
        st.connecting = false;
        st.exited = true;
        let _ = std::fs::remove_file(&ipc_path);
        return;
    }

    {
        let mut st = lock_player_state(&state);
        st.connecting = false;
        st.connected = true;
        st.last_error = None;
    }

    let mut read_buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 2048];
    loop {
        // Drain any queued UI commands first (including Quit before honoring stop_flag).
        let mut should_quit = false;
        while let Ok(cmd) = cmd_rx.try_recv() {
            let payload = encode_mpv_command(cmd);
            if stream.write_all(payload.as_bytes()).is_err() {
                should_quit = true;
                break;
            }
            if matches!(cmd, MpvCommand::FocusWindow) {
                let _ = stream.write_all(
                    b"{\"command\":[\"set_property\",\"ontop\",true]}\n{\"command\":[\"set_property\",\"ontop\",false]}\n",
                );
            }
            if matches!(cmd, MpvCommand::Quit) {
                should_quit = true;
                break;
            }
        }
        if should_quit || stop_flag.load(Ordering::Acquire) {
            break;
        }

        match stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => {
                read_buf.extend_from_slice(&tmp[..n]);
                while let Some(pos) = read_buf.iter().position(|&b| b == b'\n') {
                    let line_bytes: Vec<u8> = read_buf.drain(..=pos).collect();
                    if let Ok(line) = std::str::from_utf8(&line_bytes) {
                        let mut st = lock_player_state(&state);
                        apply_mpv_ipc_line(&mut st, line);
                    }
                }
            }
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                if let Ok(Some(_)) = child.try_wait() {
                    break;
                }
            }
            Err(_) => break,
        }
    }

    {
        let mut st = lock_player_state(&state);
        st.connected = false;
        st.connecting = false;
        st.exited = true;
    }
    let _ = std::fs::remove_file(&ipc_path);
}

#[cfg(windows)]
fn run_mpv_ipc_worker(
    mut child: Child,
    ipc_path: String,
    cmd_rx: mpsc::Receiver<MpvCommand>,
    state: Arc<Mutex<MpvPlayerState>>,
    stop_flag: Arc<AtomicBool>,
) {
    use std::fs::OpenOptions;
    use std::io::{BufRead, BufReader, Write};

    let deadline = Instant::now() + Duration::from_secs(8);
    let pipe = loop {
        if stop_flag.load(Ordering::Acquire) {
            return;
        }
        if let Ok(Some(_)) = child.try_wait() {
            let mut st = lock_player_state(&state);
            st.connecting = false;
            st.connected = false;
            st.exited = true;
            return;
        }
        match OpenOptions::new().read(true).write(true).open(&ipc_path) {
            Ok(file) => break file,
            Err(_) => {
                if Instant::now() >= deadline {
                    let mut st = lock_player_state(&state);
                    st.connecting = false;
                    st.last_error = Some("Timed out connecting to mpv IPC named pipe".to_owned());
                    return;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    };

    let Ok(mut writer) = pipe.try_clone() else {
        let mut st = lock_player_state(&state);
        st.connecting = false;
        st.exited = true;
        return;
    };

    if writer.write_all(MPV_OBSERVE_INIT.as_bytes()).is_err() {
        let mut st = lock_player_state(&state);
        st.connecting = false;
        st.exited = true;
        return;
    }

    {
        let mut st = lock_player_state(&state);
        st.connecting = false;
        st.connected = true;
        st.last_error = None;
    }

    // Spawn a dedicated reader thread for the Windows named pipe while this thread writes commands.
    let state_reader = Arc::clone(&state);
    let stop_reader = Arc::clone(&stop_flag);
    let _ = std::thread::Builder::new()
        .name("peercraft-mpv-ipc-read".to_owned())
        .spawn(move || {
            let mut reader = BufReader::new(pipe);
            let mut line = String::new();
            loop {
                if stop_reader.load(Ordering::Acquire) {
                    break;
                }
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let mut st = lock_player_state(&state_reader);
                        apply_mpv_ipc_line(&mut st, &line);
                    }
                }
            }
            let mut st = lock_player_state(&state_reader);
            st.connected = false;
            st.exited = true;
        });

    loop {
        if stop_flag.load(Ordering::Acquire) {
            break;
        }
        match cmd_rx.recv_timeout(Duration::from_millis(100)) {
            Ok(cmd) => {
                let payload = encode_mpv_command(cmd);
                if writer.write_all(payload.as_bytes()).is_err() {
                    break;
                }
                if matches!(cmd, MpvCommand::Quit) {
                    break;
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if let Ok(Some(_)) = child.try_wait() {
                    break;
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }

    let mut st = lock_player_state(&state);
    st.connected = false;
    st.connecting = false;
    st.exited = true;
}

#[cfg(not(any(unix, windows)))]
fn run_mpv_ipc_worker(
    child: Child,
    _ipc_path: String,
    _cmd_rx: mpsc::Receiver<MpvCommand>,
    state: Arc<Mutex<MpvPlayerState>>,
    stop_flag: Arc<AtomicBool>,
) {
    {
        let mut st = lock_player_state(&state);
        st.connecting = false;
    }
    monitor_external_player_child(child, state, stop_flag);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mpv_launch_spec_sets_ipc_force_window_and_title_and_never_uses_xdg_open() {
        let url = "http://127.0.0.1:4242/stream/deadbeef/0";
        let spec = build_player_launch_spec(
            StreamPlayerPreference::Auto,
            "",
            url,
            "Episode 01.mkv",
            "/tmp/peercraft-mpv-test.sock",
            &["xdg-open", "mpv", "vlc"],
            |cand| match cand {
                "xdg-open" => Some("/usr/bin/xdg-open".to_owned()),
                "mpv" => Some("/usr/bin/mpv".to_owned()),
                _ => None,
            },
        )
        .expect("mpv should be resolved");

        assert_eq!(spec.program, "/usr/bin/mpv");
        assert_eq!(spec.display_name, "mpv");
        assert!(spec.is_mpv);
        assert_eq!(
            spec.ipc_path.as_deref(),
            Some("/tmp/peercraft-mpv-test.sock")
        );
        assert_eq!(
            spec.args,
            vec![
                "--input-ipc-server=/tmp/peercraft-mpv-test.sock",
                "--force-window=immediate",
                "--title=PeerCraft - Episode 01.mkv",
                url,
            ]
        );
    }

    #[test]
    fn auto_falls_back_to_vlc_and_returns_error_when_no_player_found_never_browser() {
        let url = "http://127.0.0.1:4242/stream/deadbeef/1";

        let vlc = build_player_launch_spec(
            StreamPlayerPreference::Auto,
            "",
            url,
            "movie.mp4",
            "/tmp/test.sock",
            &["mpv", "vlc", "haruna"],
            |cand| (cand == "vlc").then(|| "/usr/bin/vlc".to_owned()),
        )
        .expect("vlc should be resolved when mpv is missing");
        assert_eq!(vlc.program, "/usr/bin/vlc");
        assert_eq!(vlc.display_name, "VLC");
        assert!(!vlc.is_mpv);
        assert_eq!(vlc.ipc_path, None);
        assert_eq!(vlc.args, vec!["--meta-title=PeerCraft - movie.mp4", url]);

        // Even if xdg-open / open exist, Auto must return NoPlayerFound instead of browser download.
        let err = build_player_launch_spec(
            StreamPlayerPreference::Auto,
            "",
            url,
            "movie.mp4",
            "/tmp/test.sock",
            &["mpv", "vlc", "haruna", "celluloid", "smplayer"],
            |cand| (cand == "xdg-open" || cand == "open").then(|| format!("/usr/bin/{cand}")),
        )
        .expect_err("must never fall back to xdg-open/open");
        assert!(matches!(
            err,
            PlayerLaunchError::NoPlayerFound {
                preference: StreamPlayerPreference::Auto,
                ..
            }
        ));
    }

    #[test]
    fn custom_player_command_handles_quotes_placeholders_and_mpv_ipc_injection() {
        let url = "http://127.0.0.1:5000/stream/abcd/0";
        let spec = build_player_launch_spec(
            StreamPlayerPreference::Custom,
            "mpv --fs --volume=80",
            url,
            "concert.mkv",
            "/tmp/custom.sock",
            &[],
            |cand| (cand == "mpv").then(|| "/usr/bin/mpv".to_owned()),
        )
        .expect("custom mpv command should resolve");
        assert!(spec.is_mpv);
        assert_eq!(spec.ipc_path.as_deref(), Some("/tmp/custom.sock"));
        assert!(spec
            .args
            .contains(&"--input-ipc-server=/tmp/custom.sock".to_owned()));
        assert!(spec.args.contains(&"--force-window=immediate".to_owned()));
        assert!(spec.args.contains(&"--fs".to_owned()));
        assert_eq!(spec.args.last().map(String::as_str), Some(url));

        let custom_vlc = build_player_launch_spec(
            StreamPlayerPreference::Custom,
            "\"/opt/My Player/vlc\" --title \"{title}\" {url}",
            url,
            "concert.mkv",
            "/tmp/custom.sock",
            &[],
            |cand| Some(cand.to_owned()),
        )
        .expect("quoted custom command should parse");
        assert_eq!(custom_vlc.program, "/opt/My Player/vlc");
        assert_eq!(
            custom_vlc.args,
            vec!["--title", "PeerCraft - concert.mkv", url]
        );
        assert!(!custom_vlc.is_mpv);

        let empty_err = build_player_launch_spec(
            StreamPlayerPreference::Custom,
            "   ",
            url,
            "concert.mkv",
            "/tmp/custom.sock",
            &[],
            |_| Some("/usr/bin/mpv".to_owned()),
        )
        .expect_err("empty custom command should error");
        assert_eq!(empty_err, PlayerLaunchError::CustomCommandEmpty);
    }

    #[test]
    fn mpv_ipc_codec_encodes_commands_and_parses_property_change_events() {
        assert_eq!(
            encode_mpv_command(MpvCommand::TogglePause),
            "{\"command\":[\"cycle\",\"pause\"]}\n"
        );
        assert_eq!(
            encode_mpv_command(MpvCommand::SeekAbsolute(123.5)),
            "{\"command\":[\"seek\",123.500,\"absolute\"]}\n"
        );
        assert_eq!(
            encode_mpv_command(MpvCommand::SetVolume(75.0)),
            "{\"command\":[\"set_property\",\"volume\",75.0]}\n"
        );
        assert_eq!(
            encode_mpv_command(MpvCommand::SetMute(true)),
            "{\"command\":[\"set_property\",\"mute\",true]}\n"
        );

        let mut st = MpvPlayerState::new(InfoHash::new([0x11; 20]), "mpv".to_owned(), true);
        assert!(apply_mpv_ipc_line(
            &mut st,
            "{\"event\":\"property-change\",\"id\":1,\"name\":\"pause\",\"data\":true}\n"
        ));
        assert!(st.paused);

        assert!(apply_mpv_ipc_line(
            &mut st,
            "{\"event\":\"property-change\",\"id\":2,\"name\":\"time-pos\",\"data\":42.25}\n"
        ));
        assert!((st.time_pos - 42.25).abs() < 1e-6);

        assert!(apply_mpv_ipc_line(
            &mut st,
            "{\"event\":\"property-change\",\"id\":3,\"name\":\"duration\",\"data\":3600.0}\n"
        ));
        assert!((st.duration - 3600.0).abs() < 1e-6);

        assert!(apply_mpv_ipc_line(
            &mut st,
            "{\"event\":\"property-change\",\"id\":4,\"name\":\"volume\",\"data\":64.5}\n"
        ));
        assert!((st.volume - 64.5).abs() < 1e-6);

        assert!(apply_mpv_ipc_line(
            &mut st,
            "{\"event\":\"property-change\",\"id\":5,\"name\":\"mute\",\"data\":true}\n"
        ));
        assert!(st.mute);

        assert!(apply_mpv_ipc_line(
            &mut st,
            "{\"event\":\"property-change\",\"id\":6,\"name\":\"paused-for-cache\",\"data\":true}\n"
        ));
        assert!(st.paused_for_cache);

        assert!(apply_mpv_ipc_line(
            &mut st,
            "{\"event\":\"property-change\",\"id\":7,\"name\":\"media-title\",\"data\":\"PeerCraft - Movie \\\"HD\\\".mkv\"}\n"
        ));
        assert_eq!(
            st.media_title.as_deref(),
            Some("PeerCraft - Movie \"HD\".mkv")
        );

        // Non-property-change or null data lines are ignored cleanly.
        assert!(!apply_mpv_ipc_line(
            &mut st,
            "{\"request_id\":0,\"error\":\"success\"}\n"
        ));
        assert!(!apply_mpv_ipc_line(
            &mut st,
            "{\"event\":\"property-change\",\"id\":2,\"name\":\"time-pos\",\"data\":null}\n"
        ));
    }
}
