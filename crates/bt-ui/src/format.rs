//! Human-readable formatting helpers for sizes, speeds, durations, ETA, and ratios.

/// Formats a byte count using compact desktop units (`B`, `kB`, `MB`, `GB`, `TB`).
pub fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    const TB: f64 = GB * 1024.0;

    let b = bytes as f64;
    if b >= TB {
        format!("{:.2} TB", b / TB)
    } else if b >= GB {
        format!("{:.2} GB", b / GB)
    } else if b >= MB {
        format!("{:.1} MB", b / MB)
    } else if b >= KB {
        format!("{:.1} kB", b / KB)
    } else {
        format!("{bytes} B")
    }
}

/// Formats a transfer rate in bytes/sec (e.g. `0.0 kB/s`, `4.1 MB/s`).
pub fn format_speed(bps: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;

    let v = bps as f64;
    if v >= GB {
        format!("{:.2} GB/s", v / GB)
    } else if v >= MB {
        format!("{:.1} MB/s", v / MB)
    } else {
        format!("{:.1} kB/s", v / KB)
    }
}

/// Formats a transfer rate for table cells, returning an empty string when the
/// rate is zero or rounds to `0.0 kB/s` (`< 0.05 kB/s`).
pub fn format_speed_or_empty(bps: u64) -> String {
    if (bps as f64) / 1024.0 < 0.05 {
        String::new()
    } else {
        format_speed(bps)
    }
}

/// Formats an elapsed duration in seconds (e.g. `47s`, `12m 5s`, `2h 4m`).
pub fn format_duration(secs: u64) -> String {
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m {}s", secs / 60, secs % 60)
    } else {
        format!("{}h {}m", secs / 3600, (secs % 3600) / 60)
    }
}

/// Estimates remaining download time, or returns `∞` when speed is zero.
pub fn format_eta(remaining_bytes: u64, download_rate_bps: u64) -> String {
    if remaining_bytes == 0 {
        return "0s".to_owned();
    }
    match remaining_bytes.checked_div(download_rate_bps) {
        Some(secs) => format_duration(secs),
        None => "∞".to_owned(),
    }
}

/// Computes share ratio (`uploaded / downloaded`).
pub fn format_ratio(uploaded: u64, downloaded: u64) -> String {
    if downloaded == 0 {
        "0.000".to_owned()
    } else {
        format!("{:.3}", uploaded as f64 / downloaded as f64)
    }
}

/// Formats a swarm count column (`Seeds` or `Peers`) as `connected (swarm)` when
/// a non-zero swarm total is known, falling back to `connected` when `swarm == 0`.
pub fn format_swarm_count(connected: usize, swarm: usize) -> String {
    if swarm > 0 {
        format!("{connected} ({swarm})")
    } else {
        connected.to_string()
    }
}

/// Formats an optional Unix timestamp (UTC seconds) as `YYYY-MM-DD HH:MM`, or `"—"` when unset.
pub fn format_timestamp_opt(unix_secs: Option<u64>) -> String {
    let Some(secs) = unix_secs else {
        return "—".to_owned();
    };
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let hour = rem / 3600;
    let min = (rem % 3600) / 60;
    // Howard Hinnant's Gregorian civil_from_days algorithm.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    format!("{year:04}-{m:02}-{d:02} {hour:02}:{min:02}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_sizes_speeds_and_eta() {
        assert_eq!(format_bytes(512), "512 B");
        assert_eq!(format_bytes(1536), "1.5 kB");
        assert_eq!(format_speed(0), "0.0 kB/s");
        assert_eq!(format_speed(2 * 1024 * 1024), "2.0 MB/s");
        assert_eq!(format_speed_or_empty(0), "");
        assert_eq!(format_speed_or_empty(51), "");
        assert_eq!(format_speed_or_empty(52), "0.1 kB/s");
        assert_eq!(format_speed_or_empty(1024), "1.0 kB/s");
        assert_eq!(format_speed_or_empty(2 * 1024 * 1024), "2.0 MB/s");
        assert_eq!(format_duration(47), "47s");
        assert_eq!(format_duration(2283), "38m 3s");
        assert_eq!(format_eta(1000, 0), "∞");
        assert_eq!(format_ratio(500, 1000), "0.500");
        assert_eq!(format_swarm_count(6, 10), "6 (10)");
        assert_eq!(format_swarm_count(0, 112), "0 (112)");
        assert_eq!(format_swarm_count(4, 0), "4");
        assert_eq!(format_swarm_count(0, 0), "0");
        assert_eq!(format_timestamp_opt(None), "—");
        assert_eq!(format_timestamp_opt(Some(0)), "1970-01-01 00:00");
        // 2024-02-29 12:34:00 UTC (leap day)
        assert_eq!(
            format_timestamp_opt(Some(1_709_210_040)),
            "2024-02-29 12:34"
        );
    }
}
