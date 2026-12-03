//! Pure-data rolling daily and all-time transfer usage ledger.
//!
//! Tracks downloaded and uploaded byte totals per UTC calendar day
//! (`unix_timestamp_secs / 86_400`), pruned to at most [`MAX_TRANSFER_HISTORY_DAYS`] days,
//! alongside persistent multi-year all-time counters so cumulative sharing totals survive
//! daily bucket pruning.

use std::collections::BTreeMap;

/// Number of seconds in a UTC day.
pub const SECONDS_PER_DAY: u64 = 86_400;

/// Sentinel value for `EngineSettings::transfer_history_days` representing all-time totals.
pub const TRANSFER_HISTORY_ALL_TIME: u32 = 0;

/// Default rolling transfer history window (in days).
pub const DEFAULT_TRANSFER_HISTORY_DAYS: u32 = 31;

/// Maximum retained rolling daily transfer history window (in days).
pub const MAX_TRANSFER_HISTORY_DAYS: u32 = 365;

/// Standard UI preset period choices (in days), with [`TRANSFER_HISTORY_ALL_TIME`] (`0`) last.
pub const TRANSFER_HISTORY_PERIOD_CHOICES: &[u32] =
    &[1, 7, 14, 31, 90, 365, TRANSFER_HISTORY_ALL_TIME];

/// Clamps a transfer history period (in days): preserves [`TRANSFER_HISTORY_ALL_TIME`] (`0`)
/// and clamps any nonzero value above [`MAX_TRANSFER_HISTORY_DAYS`] to `365`.
pub const fn clamp_transfer_history_days(days: u32) -> u32 {
    if days == TRANSFER_HISTORY_ALL_TIME {
        TRANSFER_HISTORY_ALL_TIME
    } else if days > MAX_TRANSFER_HISTORY_DAYS {
        MAX_TRANSFER_HISTORY_DAYS
    } else {
        days
    }
}

/// Converts a UNIX timestamp in seconds into a UTC day index (`unix_secs / 86_400`).
pub const fn utc_day_index(unix_timestamp_secs: u64) -> u64 {
    unix_timestamp_secs / SECONDS_PER_DAY
}

/// Rolling per-UTC-day + all-time transfer usage ledger mapping
/// `utc_day -> (downloaded_bytes, uploaded_bytes)`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TransferHistory {
    buckets: BTreeMap<u64, (u64, u64)>,
    all_time_downloaded_bytes: u64,
    all_time_uploaded_bytes: u64,
}

impl TransferHistory {
    /// Creates an empty transfer history ledger.
    pub fn new() -> Self {
        Self::default()
    }

    /// Constructs a ledger from persisted daily buckets, seeding all-time totals from their sum.
    pub fn from_buckets(buckets: BTreeMap<u64, (u64, u64)>) -> Self {
        Self::from_parts(buckets, None, None)
    }

    /// Constructs a ledger from persisted daily buckets and optional persisted all-time totals.
    ///
    /// When `all_time_downloaded` or `all_time_uploaded` is `None` (backwards-compatible load
    /// from older `session.bencode` files), that counter is seeded from the sum of `buckets`.
    /// When present, the counter is guaranteed to be at least the sum of `buckets`.
    pub fn from_parts(
        buckets: BTreeMap<u64, (u64, u64)>,
        all_time_downloaded: Option<u64>,
        all_time_uploaded: Option<u64>,
    ) -> Self {
        let mut filtered = BTreeMap::new();
        let mut bucket_down = 0u64;
        let mut bucket_up = 0u64;
        for (day, (down, up)) in buckets {
            if down > 0 || up > 0 {
                bucket_down = bucket_down.saturating_add(down);
                bucket_up = bucket_up.saturating_add(up);
                filtered.insert(day, (down, up));
            }
        }
        Self {
            buckets: filtered,
            all_time_downloaded_bytes: all_time_downloaded
                .map_or(bucket_down, |v| v.max(bucket_down)),
            all_time_uploaded_bytes: all_time_uploaded.map_or(bucket_up, |v| v.max(bucket_up)),
        }
    }

    /// Returns a read-only view of the underlying `utc_day -> (downloaded_bytes, uploaded_bytes)` map.
    pub fn buckets(&self) -> &BTreeMap<u64, (u64, u64)> {
        &self.buckets
    }

    /// Consumes the ledger and returns the underlying daily map.
    pub fn into_buckets(self) -> BTreeMap<u64, (u64, u64)> {
        self.buckets
    }

    /// Returns the cumulative `(all_time_downloaded_bytes, all_time_uploaded_bytes)` counters.
    pub const fn all_time_totals(&self) -> (u64, u64) {
        (self.all_time_downloaded_bytes, self.all_time_uploaded_bytes)
    }

    /// Returns `true` when neither daily buckets nor all-time totals contain any recorded bytes.
    pub fn is_empty(&self) -> bool {
        self.buckets.is_empty()
            && self.all_time_downloaded_bytes == 0
            && self.all_time_uploaded_bytes == 0
    }

    /// Returns the number of recorded daily buckets.
    pub fn len(&self) -> usize {
        self.buckets.len()
    }

    /// Clears all recorded daily buckets and resets all-time counters to `0`.
    pub fn clear(&mut self) {
        self.buckets.clear();
        self.all_time_downloaded_bytes = 0;
        self.all_time_uploaded_bytes = 0;
    }

    /// Adds download and upload byte deltas to both the all-time totals and `utc_day`,
    /// then prunes daily buckets older than 365 days without reducing all-time totals.
    pub fn record(&mut self, utc_day: u64, downloaded_delta: u64, uploaded_delta: u64) {
        if downloaded_delta == 0 && uploaded_delta == 0 {
            return;
        }
        self.all_time_downloaded_bytes = self
            .all_time_downloaded_bytes
            .saturating_add(downloaded_delta);
        self.all_time_uploaded_bytes = self.all_time_uploaded_bytes.saturating_add(uploaded_delta);
        let entry = self.buckets.entry(utc_day).or_insert((0, 0));
        entry.0 = entry.0.saturating_add(downloaded_delta);
        entry.1 = entry.1.saturating_add(uploaded_delta);
        self.prune(utc_day);
    }

    /// Prunes daily buckets older than [`MAX_TRANSFER_HISTORY_DAYS`] days relative to
    /// `current_utc_day` (retaining `[current_utc_day - 364 ..= current_utc_day]`),
    /// leaving all-time totals untouched.
    pub fn prune(&mut self, current_utc_day: u64) {
        let min_day = current_utc_day.saturating_sub(u64::from(MAX_TRANSFER_HISTORY_DAYS - 1));
        self.buckets
            .retain(|&day, &mut (down, up)| day >= min_day && (down > 0 || up > 0));
    }

    /// Sums `(downloaded_bytes, uploaded_bytes)` across the last `period_days` UTC days
    /// inclusive of `current_utc_day`, or returns the all-time counters when
    /// `period_days == TRANSFER_HISTORY_ALL_TIME` (`0`).
    pub fn totals_for_period(&self, current_utc_day: u64, period_days: u32) -> (u64, u64) {
        let clamped_days = clamp_transfer_history_days(period_days);
        if clamped_days == TRANSFER_HISTORY_ALL_TIME {
            return self.all_time_totals();
        }
        let min_day = current_utc_day.saturating_sub(u64::from(clamped_days - 1));
        let mut total_down = 0u64;
        let mut total_up = 0u64;
        for (_, &(down, up)) in self.buckets.range(min_day..=current_utc_day) {
            total_down = total_down.saturating_add(down);
            total_up = total_up.saturating_add(up);
        }
        (total_down, total_up)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn daily_bucket_accumulation_and_utc_day_index() {
        assert_eq!(utc_day_index(0), 0);
        assert_eq!(utc_day_index(SECONDS_PER_DAY - 1), 0);
        assert_eq!(utc_day_index(SECONDS_PER_DAY), 1);

        let mut history = TransferHistory::new();
        history.record(20_000, 0, 0);
        assert!(history.is_empty());

        history.record(20_000, 1_024, 512);
        history.record(20_000, 2_048, 256);
        history.record(20_001, 4_096, 128);

        assert_eq!(history.len(), 2);
        assert_eq!(history.buckets().get(&20_000), Some(&(3_072, 768)));
        assert_eq!(history.buckets().get(&20_001), Some(&(4_096, 128)));
        assert_eq!(history.all_time_totals(), (7_168, 896));
    }

    #[test]
    fn rolling_period_summation_excludes_older_buckets_and_supports_all_time() {
        let today = 20_500;
        let mut history = TransferHistory::new();
        // Today (included in 1d, 7d, 31d)
        history.record(today, 100, 10);
        // 6 days ago (included in 7d & 31d; excluded from 1d)
        history.record(today - 6, 200, 20);
        // 7 days ago (excluded from 7d; included in 31d)
        history.record(today - 7, 400, 40);
        // 30 days ago (included in 31d)
        history.record(today - 30, 800, 80);
        // 31 days ago (excluded from 31d; included in 90d)
        history.record(today - 31, 1_600, 160);

        // 0 selects All time (all recorded bytes)
        assert_eq!(
            history.totals_for_period(today, TRANSFER_HISTORY_ALL_TIME),
            (3_100, 310)
        );
        assert_eq!(history.totals_for_period(today, 1), (100, 10));
        assert_eq!(history.totals_for_period(today, 7), (300, 30));
        assert_eq!(history.totals_for_period(today, 31), (1_500, 150));
        assert_eq!(history.totals_for_period(today, 90), (3_100, 310));
        // >365 clamps to 365
        assert_eq!(history.totals_for_period(today, 999), (3_100, 310));
    }

    #[test]
    fn all_time_totals_survive_multi_year_daily_bucket_pruning() {
        let year_one_day = 20_000;
        let year_three_day = year_one_day + 800;
        let mut history = TransferHistory::new();

        // Record multi-year traffic spanning 800 days apart.
        history.record(year_one_day, 5_000_000, 2_500_000);
        history.record(year_one_day + 400, 3_000_000, 1_500_000);
        history.record(year_three_day, 1_000_000, 500_000);

        // Daily buckets older than 365 days are pruned; only year_three_day remains.
        assert_eq!(history.len(), 1);
        assert!(!history.buckets().contains_key(&year_one_day));
        assert!(!history.buckets().contains_key(&(year_one_day + 400)));
        assert_eq!(
            history.totals_for_period(year_three_day, 365),
            (1_000_000, 500_000)
        );
        // All-time (0) retains the complete multi-year total.
        assert_eq!(
            history.totals_for_period(year_three_day, TRANSFER_HISTORY_ALL_TIME),
            (9_000_000, 4_500_000)
        );

        // Clear zeros both daily buckets and all-time counters.
        history.clear();
        assert!(history.is_empty());
        assert_eq!(
            history.totals_for_period(year_three_day, TRANSFER_HISTORY_ALL_TIME),
            (0, 0)
        );
    }

    #[test]
    fn prune_keeps_at_most_365_days_inclusive_of_today() {
        let today = 25_000;
        let mut history = TransferHistory::new();
        // Record 370 consecutive days ending at `today`.
        for offset in (0..370u64).rev() {
            history.record(today - offset, 10, 5);
        }

        // Only `[today - 364 ..= today]` (365 days) remain in daily buckets...
        assert_eq!(history.len(), 365);
        assert!(!history.buckets().contains_key(&(today - 365)));
        assert!(history.buckets().contains_key(&(today - 364)));
        assert!(history.buckets().contains_key(&today));
        assert_eq!(history.totals_for_period(today, 365), (3_650, 1_825));
        // ...while all-time retains all 370 days of recorded bytes.
        assert_eq!(
            history.totals_for_period(today, TRANSFER_HISTORY_ALL_TIME),
            (3_700, 1_850)
        );

        // Explicit prune advancing the clock drops aged-out days without altering all-time.
        history.prune(today + 10);
        assert_eq!(history.len(), 355);
        assert!(!history.buckets().contains_key(&(today - 355)));
        assert!(history.buckets().contains_key(&(today - 354)));
        assert_eq!(
            history.totals_for_period(today + 10, TRANSFER_HISTORY_ALL_TIME),
            (3_700, 1_850)
        );
    }
}
