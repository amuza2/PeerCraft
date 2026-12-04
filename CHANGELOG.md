# Changelog

All notable changes to **PeerCraft** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.3] - 2026-12-04

### Added
- **Offline Binary-Search GeoIP Resolver (`bt-core`, `bt-engine`, `scripts/build-geoip.py`)**
  - Replaced the coarse `/8` first-octet country heuristic with a pure, zero-I/O `PCGEOIP1` binary-search prefix table (`bt-core/src/geoip.rs`) supporting IPv4, IPv6, and IPv4-mapped IPv6 (`::ffff:a.b.c.d`) addresses, strict binary integrity checks, and special/non-routable IPv4/IPv6 range classification (`LAN` vs. unmapped `--`).
  - Added startup `geoip.bin` loading in `bt-engine` (checking user config dir first, then executable-relative `assets/geoip/geoip.bin` / `geoip.bin`) with a bounded 4096-entry per-IP lookup cache.
  - Added `scripts/build-geoip.py` (Python stdlib only) to convert DB-IP Country Lite `.csv` / `.csv.gz` datasets into merged `PCGEOIP1` `geoip.bin` files, with `"IP Geolocation by DB-IP (db-ip.com)"` attribution in **About** and `LICENSE`.
- **Expanded Vector Country Flags (`bt-ui`)**
  - Replaced the ~35-country flag `match` in `flags.rs` with a data-driven `FlagPattern` renderer covering ~195+ ISO-3166-1 sovereign country codes, full ISO country name tooltips, and clean `"--"` rendering for unmapped IPs.
- **Add New Torrent Table Controls (`bt-ui`)**
  - Added draggable column resize handles to the **Torrent Contents** header and a tri-state header checkbox (checked / indeterminate / unchecked) to select or deselect all files in one click.

### Changed
- **Centered About Window (`bt-ui`)**
  - Redesigned **Help → About** with a centered layout featuring the PeerCraft app icon, bold title, live `env!("CARGO_PKG_VERSION")` (fixing the stale `v0.3.1` display), wrapped crate architecture summary, and DB-IP credit.
- **Bandwidth Preferences Alignment (`bt-ui`)**
  - Standardized label column widths across all three **Preferences → Bandwidth** cards so every numeric input textbox aligns cleanly in a single vertical column.
- **Pirate Parrot Branding (`assets/icons`, `bt-ui`)**
  - Updated PeerCraft's desktop, window, `.ico`, `.icns`, and system tray icons to the transparent-corner engraved pirate parrot squircle artwork.

### Fixed
- **Linux Desktop Icon Refresh (`scripts/install-linux.sh`)**
  - Updated `scripts/install-linux.sh` to resolve icons from both repo (`assets/icons`) and release tarball (`icons/`) layouts, remove stale `peercraft.svg` files, and clear `~/.cache/icon-cache.kcache` alongside `kbuildsycoca6 --noincremental` for immediate KDE Plasma icon updates.

## [0.3.2] - 2026-12-04

### Added
- **Local Media Streaming & `mpv` Player Tab (`bt-engine`, `bt-ui`)**
  - Added a loopback HTTP/1.1 `Range`-request streaming server with sequential head/tail piece prioritization and live buffer readiness telemetry.
  - Added an integrated **Player** tab with `mpv` launch and JSON IPC controls (play/pause, seek `-10s`/`+10s`, volume/mute, **Focus Player**, **Copy Stream URL**, and **Stop Streaming**).
- **Multi-Torrent Selection & Batch Actions (`bt-ui`)**
  - Added `TorrentSelection` supporting `Ctrl+Click` / `Cmd+Click` toggles, `Shift+Click` contiguous range selection over the filtered/sorted view, and `Ctrl+A` select-all.
  - Wired toolbar buttons, keyboard shortcuts (`Space`, `Delete`), and context-menu actions (**Start**, **Pause**, **Stop**, **Update Tracker**, **Force Recheck**, **Queue Up/Down**, **Priority**, **Labels**, **Remove**) to operate on all selected torrents with count indicators.
- **Preferences Shortcuts Reference (`bt-ui`)**
  - Added a **Shortcuts** tab (`PrefsTab::Shortcuts`) in **Preferences** listing all active keyboard and mouse shortcuts in grouped cards with keycap-style badges.
- **Add Magnet Input UX (`bt-ui`)**
  - Auto-focused the **Add Magnet** input field on open (`Enter` to submit) and added a right-click context menu (**Cut**, **Copy**, **Paste**, **Select All**) using UTF-8-safe cursor slicing and native OS clipboard commands.

### Changed
- **Default Peer Transport (`bt-net`, `bt-engine`, `bt-ui`, `bt-cli`)**
  - Changed the default `TransportMode` from `PreferUtp` to `PreferTcp` (`Prefer TCP (TCP > uTP)`) for higher out-of-the-box throughput while keeping uTP fallback and inbound reachability intact.
- **Application & Tray Branding (`bt-ui`)**
  - Updated PeerCraft's desktop application, window, and system tray icons to the new engraved pirate captain squircle artwork.

### Fixed
- **`FetchingMetadata` Magnet Discovery & Tracker Updates (`bt-engine`, `bt-net`)**
  - Replaced the one-time `Option<DhtClient>` snapshot with live `SharedDht` and `SharedSettings` in `magnet.rs`, fixing the startup race where magnets added before DHT finished initializing never ran `get_peers`.
  - Added `MetadataProgress` snapshot reporting and `PeerDisconnectGuard` so tracker rows transition out of `"updating..."` (with live status, `Update In` countdowns, and seed/peer counts) and active metadata peers appear in the **Peers** tab.
  - Switched metadata peer dialing to `dial_peer_with_mode` (supporting both uTP and TCP), replaced permanent `seen_peers` exclusion with a 50-second retry cooldown, deduplicated `&tr=` tracker URLs, enforced `TRACKER_ANNOUNCE_HARD_TIMEOUT` with periodic re-announce backoff, and wired `AnnounceAllTrackers`, `AddTracker`, `RemoveTracker`, and `UpdateTorrentProperties` while metadata is still fetching.
- **Strict `TcpOnly` & `UtpOnly` Enforcement (`bt-net`, `bt-engine`)**
  - Gated inbound TCP and `UtpMux` accepts (sending BEP 29 `ST_RESET` on disallowed `ST_SYN` packets without disrupting KRPC DHT forwarding).
  - Broadcast live `TransportMode` updates over a `watch` channel so switching to `TcpOnly` or `UtpOnly` immediately closes violating active peer sessions without requiring pause/resume.
- **Typography & Modal Layout (`bt-ui`)**
  - Restored clean proportional sans-serif typography across the torrent table, sidebar, and status bar so `Ratio` (`0.000`) and torrent names render without unintended monospace clipping.
  - Added padded framing and bottom scroll clearance (`16px`) to **Add New Torrent** (`Torrent Contents`) so horizontal scrollbars never cover the bottom file row.

## [0.3.1] - 2026-12-03

### Added
- **Cross-Platform System Tray (`bt-ui`)**
  - Added native Windows and macOS system tray support using `tray-icon` and `muda` behind the unified `TrayController` API, while preserving the existing Linux `ksni` StatusNotifierItem implementation.
  - Reuses the embedded 128×128 RGBA application icon with live transfer-speed tooltips, **Show/Hide PeerCraft**, **Resume All**, **Pause All**, and **Quit** menu actions that wake the `egui` event loop immediately.
- **Cross-Platform Desktop Notifications (`bt-ui`)**
  - Enabled `notify-rust` download completion notifications across Linux, Windows, and macOS with off-thread dispatch, clean application/bundle identifiers (`com.dzdevelopers.peercraft` / `PeerCraft`), and graceful fallback on unbundled dev builds or unregistered Windows AUMIDs.
- **Windows & macOS Platform Support (`bt-ui`, `bt-engine`)**
  - Added `#[cfg(windows)]` single-instance IPC over loopback `127.0.0.1` TCP using a per-user port file in `%LOCALAPPDATA%\PeerCraft` to forward `.torrent` paths and `magnet:` URIs into the running instance.
  - Configured `#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]` for console-free Windows release binaries and embedded `assets/icons/peercraft.ico` + file metadata via `winres`.
  - Added Windows `%APPDATA%\PeerCraft` config path support in `default_session_path()` and macOS per-user `TMPDIR` socket path handling for Unix domain socket IPC.
- **Cross-Platform Release Pipeline (`.github/workflows/release.yml`)**
  - Expanded tag-triggered GitHub Releases (`v*`) to build and upload native artifacts for Linux (`x86_64` tarball + AppImage), Windows (`x86_64-pc-windows-msvc` `.zip`), and macOS (`aarch64-apple-darwin` & `x86_64-apple-darwin` `PeerCraft.app` bundles with `Info.plist` `.torrent`/`magnet:` associations and `.icns` icons).

### Fixed
- **Cross-Platform Close-to-Tray (`bt-ui`)**
  - Scoped the pure-Wayland `DISPLAY`-unset minimize fallback strictly to Linux so Windows and macOS cleanly hide to (`ViewportCommand::Visible(false)`) and restore from the system tray.

## [0.3.0] - 2026-12-03

### Added
- **Protocol & Networking (`bt-core`, `bt-net`)**
  - **IPv6 Dual-Stack & Multi-Address Fallback:** Full multi-address DNS resolution (`order_resolved_addrs`, `resolve_tracker_addrs`) with IPv6/IPv4 family interleaving, `IPV6_V6ONLY` UDP announce/scrape fallback, and bounded per-address HTTP/HTTPS tracker dialing fallback for IPv4-only hosts.
  - **Message Stream Encryption (MSE/PE):** RC4 encrypted peer handshakes with automatic plaintext fallback.
  - **Proxy Support:** SOCKS5 and HTTP proxying with leak suppression (direct hostname routing through the proxy without local DNS resolution, plus UDP tracker blocking when proxied).
  - **BEP 55 & Port Mapping:** `ut_holepunch` peer hole-punching support alongside UDP UPnP / NAT-PMP port mapping.
  - **Block-Level Endgame:** Fine-grained block-level endgame request and cancellation handling.
- **Engine (`bt-engine`)**
  - Persistent transfer usage history with daily tracking, configurable rolling day windows, an **All** (all-time) option, and `ResetTransferHistory`.
  - Preferences wiring and torrent `added_at` / `completed_at` timestamps.
  - Coordinator `biased;` `tokio::select!` scheduling with `MissedTickBehavior::Skip`, worker panic reaping, slow-tick (`> 2s`) watchdog diagnostics, and `EngineHandle::shutdown_with_timeout`.
- **Desktop Client (`bt-ui`) & CLI (`bt-cli`)**
  - **Keyboard Navigation & Shortcuts:** `ArrowUp`/`ArrowDown`/`Home`/`End` with auto-scroll, `Space` (Pause/Resume), `Delete` (Remove), `Ctrl+F` / `/` (Search), `Ctrl+O` (Add `.torrent`), `Ctrl+M` (Add Magnet/URL), `Ctrl+,` (Preferences), and `Escape` to close modals/child viewports or clear search.
  - **Typography & Font Picker:** System UI font and font-size selector in **Preferences** with live switching and proportional row scaling.
  - **Customizable Columns:** Right-click table header menu to show/hide torrent columns (with **Reset Columns**), plus a dynamically stretching `Name` column.
  - **Custom Toolbar Icons:** Redesigned vector icons for **Add Magnet/URL**, **Create Torrent**, **Preferences**, and a state-aware **Sun / Crescent Moon** theme toggle.

### Changed
- **Desktop UI Polish (`bt-ui`)**
  - Refined Light and Dark themes with `1px` hairline borders, even `24px` table/sidebar rows, higher-contrast text with pixel-snapped galley alignment, and header-only column resize dividers.
  - Upgraded the **Status** column to inline progress bars (`Seeding`, `Finished`, `Downloading %`, `Paused`/`Stopped`), organized the **Info** tab into a 3-column `egui::Grid`, and standardized all modals (`Preferences`, `Add Torrent`, `Add Magnet`, `Properties`, `Create Torrent`, `Remove`, `Labels`, `About`) with `egui::Grid`-aligned forms.
- **Off-Loop Persistence & Hashing (`bt-engine`)**
  - Moved SHA-1 piece verification, disk writes, `session.bencode` persistence (`SessionPersister`), and data deletion off the coordinator loop onto `spawn_blocking`.
- **Graceful Shutdown (`bt-engine`, `bt-ui`, `bt-cli`)**
  - Replaced the library-level `tokio::signal::ctrl_c()` handler in `bt-engine` with application-level `Ctrl+C` (`SIGINT`) handling and bounded `shutdown_timeout` runtime teardown.

### Fixed
- Eliminated `lock_settings` ↔ `lock_state` and `lock_banned` ↔ `lock_state` AB-BA mutex deadlocks that could freeze the coordinator loop while leaving the UI responsive.
- Fixed `Ctrl+C` (`SIGINT`) and window-close hangs caused by swallowed signals and unbounded `tokio::runtime::Runtime` drops.
- Fixed table column hover dividers painting full-height vertical lines through body rows and removed heavy faux-bolding on active inspector tabs.

## [0.2.0] - 2026-12-01

### Added
- **Protocol & Transport (`bt-net`, `bt-core`, `bt-engine`)**
  - **BEP 29 uTP (Micro Transport Protocol):** 20-byte BEP 29 v1 framing, Selective ACK (SACK) extensions, wrapping `u16` sequence arithmetic, LEDBAT congestion control, fast retransmit / RTO backoff, `UtpStream` (`AsyncRead` + `AsyncWrite`), and `UtpMux` UDP connection multiplexing with KRPC DHT packet discrimination.
  - **Unified `PeerStream` & `TransportMode`:** Upgraded `PeerConnection` to a unified `PeerStream` (TCP / uTP) with non-double-counted wire overhead accounting; added `TransportMode` (`PreferUtp`, `PreferTcp`, `TcpOnly`, `UtpOnly`) with backwards-compatible settings/session persistence, dual-transport inbound acceptance, and automatic 2.5s `PreferUtp` → TCP fallback.
  - **BEP 14 Local Peer Discovery (LSD):** IPv4 multicast (`239.192.152.143:6771`) `BT-SEARCH` framing, parsing, self-cookie filtering, `SO_REUSEPORT` / `SO_REUSEADDR` socket sharing on Unix, and strict `private = 1` isolation.
- **Rate Limiting, Traffic Accounting & Integrity (`bt-core`, `bt-net`, `bt-engine`)**
  - **Continuous Sub-Piece Speed Metering:** Tracked accepted 16 KiB piece blocks via `RollbackSpeedWindow` for smooth download speed telemetry (rolling failed/duplicate pieces back into overhead), plus per-peer verified download speed decay.
  - **Corrupt-Peer Escalation:** Escalated per-IP SHA-1 mismatch penalties (`5m` → `30m` → permanent session ban), attributed failures strictly to block contributors, retained in-memory strike counts across `persist_session`, and persisted bad-peer exponential cooldowns in `session.bencode` with backwards compatibility.
- **Desktop UI/UX (`bt-ui`)**
  - Sortable `Proto` (`uTP` / `TCP`) column in the **Peers** tab and a **Peer Transport** dropdown in **Options → Preferences → BitTorrent**.
  - Clickable column sorting with sort indicators across **Trackers**, **Peers**, and **Files** tabs (numeric/priority default descending, text default ascending).
- **Testing**
  - Added unit, localhost end-to-end, and BEP 29 uTP + cross-transport rate-limiting characterization test suites across `bt-net`, `bt-engine`, and `bt-ui` (156 workspace tests passing).

### Changed
- **Smooth Cross-Transport Rate Limiting (`bt-engine`, `bt-net`):** Clamped token-bucket burst accumulation and dynamically scaled per-peer request pipeline depth for smooth TCP/uTP bandwidth caps with immediate live reconfiguration.
- **Separated Payload vs. Wire Overhead (`bt-core`, `bt-net`, `bt-engine`):** Split verified payload and wire overhead counters so handshakes, trackers, DHT, and unverified or SHA-1-failed blocks appear only in overhead without phantom payload spikes.
- **Speed Graph & Table Polish (`bt-ui`):** Aligned Speed graph payload curves with verified per-torrent throughput with a 10 KiB/s minimum Y-axis floor and light/dark canvas palettes; refined `theme.rs` with high-contrast selection styling, full-width row highlights/striping, dark-mode progress pill track, formatted swarm counts, blank sub-threshold speed cells, and refined column widths.

### Fixed
- **Multi-File Boundary Verification (`bt-storage`):** Fixed multi-file boundary piece SHA-1 verification and `.peercraft.parts` sidecar offset handling when files use `FilePriority::Skip`.
- **Tracker & DHT Scheduling (`bt-engine`):** Fixed excessive tracker and DHT re-announce frequency by enforcing per-tracker scheduling intervals and unified DHT lookup cooldowns.

## [0.1.0] - 2026-11-29

### Added
- **Core Protocol (`bt-core`)**
  - Pure-Rust bencode codec, SHA-1 hashing, `.torrent` metainfo parsing, BEP 53 magnet URI parsing, and `.torrent` creator (`CreateTorrentOptions`).
  - Rarest-first, sequential, and endgame `PiecePicker` with per-file priorities (`Skip`, `Normal`, `High`) and per-peer priority fallback.
  - BEP 10 extended handshake, BEP 11 `ut_pex` (IPv4 + IPv6) codec, peer client ID decoder, and sliding-window transfer speed tracker.
- **Storage (`bt-storage`)**
  - Multi-file offset mapping, sequential piece hash verification, and `.peercraft.parts` sidecar storage so skipped-file boundary pieces verify cleanly without materializing skipped files on disk.
- **Networking (`bt-net`)**
  - BEP 3 HTTP/HTTPS trackers (via `rustls` / `ring`, with redirect and scrape support) and BEP 15 UDP trackers (connect/announce/scrape with retransmission and multi-address fallback).
  - Cancel-safe TCP peer wire transport, BEP 9 `ut_metadata` fetcher, BEP 5 iterative Kademlia Mainline DHT, and UPnP IGD / NAT-PMP port mapping.
- **Engine (`bt-engine`)**
  - Async coordinator behind `EngineCommand` / `EngineSnapshot` / `EngineEvent` channels with streaming tracker discovery, per-torrent failure backoff, adaptive DHT polling, active-download and seeding PEX, strict `private = 1` isolation, tit-for-tat + optimistic unchoke scheduling, bandwidth rate limiting, automatic queue management, corrupt-piece peer cooldowns, and `session.bencode` fast-resume persistence.
- **Desktop Client (`bt-ui`) & CLI (`bt-cli`)**
  - BitTorrent Classic `egui`/`eframe` desktop UI with toolbar search (`Ctrl+F`), native popup windows (**Add Torrent**, **Create Torrent**, **Preferences**, **Torrent Properties**), interactive **Files** priority tree, **Trackers**, **Peers**, **Pieces**, **Speed**, and **Logger** tabs.
  - Linux StatusNotifierItem system tray (`ksni`) with live speed tooltip, Close-to-Tray (`×`), Show/Hide toggle, Resume All / Pause All / Quit, and non-blocking D-Bus download completion notifications (`notify-rust`).
  - Single-instance Unix socket IPC and `%U` CLI argument handling (`peercraft [file.torrent | magnet:?...]`).
  - Standalone `peercraft-cli` (`inspect` and `download` subcommands) and Linux packaging script (`scripts/install-linux.sh`).
