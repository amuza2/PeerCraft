//! Startup loader and bounded in-memory cache for PeerCraft's offline GeoIP database.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use bt_core::{resolve_peer_location, GeoIpDb, PeerLocation};

use crate::session::default_session_path;

/// Maximum number of resolved `IpAddr` entries retained in memory.
pub const GEOIP_CACHE_CAPACITY: usize = 4096;

/// Cheaply cloneable engine-wide GeoIP resolver shared across peer workers.
pub type SharedGeoIp = Arc<GeoIpResolver>;

struct GeoIpCache {
    capacity: usize,
    map: HashMap<IpAddr, Option<PeerLocation>>,
    order: VecDeque<IpAddr>,
}

impl GeoIpCache {
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            map: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn get(&self, ip: &IpAddr) -> Option<Option<PeerLocation>> {
        self.map.get(ip).copied()
    }

    fn insert(&mut self, ip: IpAddr, location: Option<PeerLocation>) {
        if let Some(existing) = self.map.get_mut(&ip) {
            *existing = location;
            return;
        }
        while self.map.len() >= self.capacity {
            if let Some(oldest) = self.order.pop_front() {
                self.map.remove(&oldest);
            } else {
                break;
            }
        }
        self.map.insert(ip, location);
        self.order.push_back(ip);
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.map.len()
    }
}

/// Engine-wide offline GeoIP resolver wrapping an optional [`GeoIpDb`] with a bounded
/// [`IpAddr`] lookup cache.
pub struct GeoIpResolver {
    db: Option<Arc<GeoIpDb>>,
    loaded_path: Option<PathBuf>,
    load_warning: Option<String>,
    cache: Mutex<GeoIpCache>,
}

impl GeoIpResolver {
    /// Creates a resolver with no GeoIP database loaded (local IPs still resolve to `"LAN"`,
    /// public IPs resolve cleanly to `None` / `"--"`).
    pub fn empty() -> Self {
        Self::from_db_with_capacity(None, GEOIP_CACHE_CAPACITY)
    }

    /// Creates a resolver backed by an already-parsed [`GeoIpDb`].
    pub fn from_db(db: Option<Arc<GeoIpDb>>) -> Self {
        Self::from_db_with_capacity(db, GEOIP_CACHE_CAPACITY)
    }

    fn from_db_with_capacity(db: Option<Arc<GeoIpDb>>, capacity: usize) -> Self {
        Self {
            db,
            loaded_path: None,
            load_warning: None,
            cache: Mutex::new(GeoIpCache::new(capacity)),
        }
    }

    /// Loads `geoip.bin` from PeerCraft's standard search paths (user config/data directory
    /// first, then executable-relative `assets/geoip/geoip.bin` and `geoip.bin`).
    pub fn load_default(session_path: Option<&Path>) -> Self {
        let candidates = default_geoip_search_paths(session_path);
        Self::load_from_candidates(&candidates)
    }

    /// Loads the first valid `PCGEOIP1` database from `candidates`.
    pub fn load_from_candidates(candidates: &[PathBuf]) -> Self {
        let mut last_warning: Option<String> = None;
        for path in candidates {
            let bytes = match fs::read(path) {
                Ok(b) => b,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => {
                    last_warning = Some(format!("failed to read {}: {err}", path.display()));
                    continue;
                }
            };
            match GeoIpDb::from_bytes(&bytes) {
                Ok(db) => {
                    return Self {
                        db: Some(Arc::new(db)),
                        loaded_path: Some(path.clone()),
                        load_warning: None,
                        cache: Mutex::new(GeoIpCache::new(GEOIP_CACHE_CAPACITY)),
                    };
                }
                Err(err) => {
                    last_warning = Some(format!("ignoring invalid {}: {err}", path.display()));
                }
            }
        }
        Self {
            db: None,
            loaded_path: None,
            load_warning: last_warning,
            cache: Mutex::new(GeoIpCache::new(GEOIP_CACHE_CAPACITY)),
        }
    }

    /// Returns a human-readable startup log line if a database was loaded or a candidate failed.
    pub fn startup_log_message(&self) -> Option<String> {
        if let (Some(db), Some(path)) = (&self.db, &self.loaded_path) {
            return Some(format!(
                "[geoip] loaded {} ({} IPv4, {} IPv6 ranges)",
                path.display(),
                db.ipv4_count(),
                db.ipv6_count()
            ));
        }
        self.load_warning
            .as_ref()
            .map(|warn| format!("[geoip] {warn}"))
    }

    /// Resolves `ip` using the bounded cache and optional offline [`GeoIpDb`].
    pub fn lookup_location(&self, ip: IpAddr) -> Option<PeerLocation> {
        {
            let cache = self
                .cache
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(hit) = cache.get(&ip) {
                return hit;
            }
        }
        let resolved = resolve_peer_location(self.db.as_deref(), ip);
        {
            let mut cache = self
                .cache
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            cache.insert(ip, resolved);
        }
        resolved
    }

    /// Resolves `ip` to PeerCraft's snapshot country string (`"LAN"`, ISO-2 code, or `"--"`).
    pub fn lookup_country_code(&self, ip: IpAddr) -> String {
        match self.lookup_location(ip) {
            Some(loc) => loc.to_code_string(),
            None => "--".to_owned(),
        }
    }
}

/// Builds the ordered list of candidate `geoip.bin` paths checked at engine startup.
pub fn default_geoip_search_paths(session_path: Option<&Path>) -> Vec<PathBuf> {
    let mut paths: Vec<PathBuf> = Vec::new();
    let mut push_unique = |p: PathBuf| {
        if !paths.contains(&p) {
            paths.push(p);
        }
    };

    // 1. User config/data directories
    if let Some(sp) = session_path {
        if let Some(dir) = sp.parent() {
            if !dir.as_os_str().is_empty() {
                push_unique(dir.join("geoip.bin"));
            }
        }
    }
    push_unique(default_session_path().with_file_name("geoip.bin"));

    if let Ok(xdg_data) = std::env::var("XDG_DATA_HOME") {
        if !xdg_data.trim().is_empty() {
            push_unique(PathBuf::from(xdg_data).join("peercraft").join("geoip.bin"));
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        if !home.trim().is_empty() {
            push_unique(
                PathBuf::from(home)
                    .join(".local")
                    .join("share")
                    .join("peercraft")
                    .join("geoip.bin"),
            );
        }
    }

    // 2. Executable-relative locations (portable bundles, AppImage, macOS .app, Windows zip)
    if let Ok(exe) = std::env::current_exe() {
        if let Some(exe_dir) = exe.parent() {
            push_unique(exe_dir.join("assets").join("geoip").join("geoip.bin"));
            push_unique(exe_dir.join("geoip.bin"));
            if let Some(prefix_dir) = exe_dir.parent() {
                push_unique(prefix_dir.join("share").join("peercraft").join("geoip.bin"));
                push_unique(prefix_dir.join("Resources").join("geoip.bin"));
            }
        }
    }

    // 3. Working-directory fallback for `cargo run` development sessions
    push_unique(PathBuf::from("assets").join("geoip").join("geoip.bin"));

    paths
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use bt_core::geoip::GEOIP_MAGIC;

    use super::*;

    fn make_v4_db(entries: &[(Ipv4Addr, Ipv4Addr, [u8; 2])]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(GEOIP_MAGIC);
        out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        for &(s, e, iso2) in entries {
            out.extend_from_slice(&u32::from(s).to_le_bytes());
            out.extend_from_slice(&u32::from(e).to_le_bytes());
            out.extend_from_slice(&iso2);
        }
        out
    }

    #[test]
    fn bounded_cache_evicts_oldest_entries_without_unbounded_growth() {
        let raw = make_v4_db(&[(
            Ipv4Addr::new(8, 8, 0, 0),
            Ipv4Addr::new(8, 8, 255, 255),
            *b"US",
        )]);
        let db = Arc::new(GeoIpDb::from_bytes(&raw).expect("valid db"));
        let resolver = GeoIpResolver::from_db_with_capacity(Some(db), 4);

        for octet in 1u8..=10 {
            let ip = IpAddr::V4(Ipv4Addr::new(8, 8, 8, octet));
            assert_eq!(resolver.lookup_country_code(ip), "US");
        }
        let cache_len = resolver.cache.lock().expect("cache lock").len();
        assert_eq!(cache_len, 4);
    }

    #[test]
    fn load_from_candidates_skips_missing_and_corrupt_files_and_loads_first_valid() {
        let dir =
            std::env::temp_dir().join(format!("peercraft-geoip-loader-{}", std::process::id()));
        let _ = fs::create_dir_all(&dir);

        let missing = dir.join("missing.bin");
        let corrupt = dir.join("corrupt.bin");
        let valid = dir.join("valid.bin");
        fs::write(&corrupt, b"NOT_A_GEOIP_DB").expect("write corrupt");
        fs::write(
            &valid,
            make_v4_db(&[(
                Ipv4Addr::new(1, 1, 1, 0),
                Ipv4Addr::new(1, 1, 1, 255),
                *b"AU",
            )]),
        )
        .expect("write valid");

        let resolver = GeoIpResolver::load_from_candidates(&[missing, corrupt, valid.clone()]);
        assert_eq!(resolver.loaded_path.as_deref(), Some(valid.as_path()));
        assert_eq!(
            resolver.lookup_country_code(IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1))),
            "AU"
        );
        assert_eq!(
            resolver.lookup_country_code(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            "LAN"
        );
        assert_eq!(
            resolver.lookup_country_code(IpAddr::V4(Ipv4Addr::new(9, 9, 9, 9))),
            "--"
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
