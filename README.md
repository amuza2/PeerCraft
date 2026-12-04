<p align="center">
  <img src="assets/icons/peercraft-128.png" alt="PeerCraft logo" width="128" height="128" />
</p>

# PeerCraft

A fast, lightweight, pure-Rust BitTorrent desktop client and CLI built with [`egui`](https://github.com/emilk/egui) / `eframe` and `tokio`, featuring a classic BitTorrent-style interface and a strict layered Cargo workspace architecture.

<p>
<img width="1250" height="867" alt="image" src="https://github.com/user-attachments/assets/51ec6b88-13d4-46bd-ad76-07fa1b44f5b1" />

</p>


## Features

- **BitTorrent Protocol Support**
  - **BEP 3:** Bencode codec, `.torrent` metainfo parsing and creation, HTTP/HTTPS tracker announces (with redirect and scrape support via `rustls` / `ring`, zero OpenSSL), TCP peer wire protocol, rarest-first / sequential piece picking, endgame mode, and tit-for-tat + optimistic unchoking.
  - **BEP 5 (Mainline DHT):** Iterative Kademlia UDP DHT with automatic public router bootstrapping, persistent routing-table nodes, and trackerless magnet support.
  - **BEP 9 & BEP 10 (`ut_metadata`):** Live magnet metadata preview in the Add Torrent dialog and background metadata fetching/serving.
  - **BEP 11 (PEX / `ut_pex`):** Peer Exchange during downloading and seeding (strictly disabled on `private = 1` torrents).
  - **BEP 12 & BEP 15:** Multitracker `announce-list` and UDP trackers (announce + scrape).
  - **BEP 23 & BEP 53:** Compact peer lists and magnet URIs.
  - **NAT Traversal:** Automatic UPnP IGD and NAT-PMP port mapping.
- **Downloads & Seeding**
  - Multi-peer pipelined downloads with selective per-file priorities (`Skip`, `Normal`, `High`) and `.peercraft.parts` sidecars for skipped-file boundary pieces.
  - Concurrent inbound (`TcpListener`) and outbound seeding with configurable upload slots, queue limits, and bandwidth rate caps.
  - Fast sequential disk hash-checking (**Force Recheck**), **Set Location...**, and fast-resume session persistence (`session.bencode`).
- **Desktop UI (`bt-ui`)**
  - Classic BitTorrent layout with sidebar categories, custom labels, toolbar search (`Ctrl+F`), merged status/progress bars, and native OS popup windows for **Add Torrent**, **Create Torrent**, **Preferences**, and **Torrent Properties**.
  - Detailed bottom inspector tabs: **Info**, **Trackers**, **Peers** (with vector country flags, client decoding, and IP ban/disconnect), **Pieces**, interactive **Files** tree, live **Speed** graph, and filterable **Logger**.
  - Native Linux StatusNotifierItem system tray (`Close to tray`, live speed tooltip, Show/Hide, Resume All / Pause All / Quit), desktop completion notifications, and single-instance `%U` handling for `.torrent` files and `magnet:` links.

## Workspace Architecture

PeerCraft enforces strict crate boundaries:

| Crate | Responsibility |
| --- | --- |
| `crates/bt-core` | Pure-data Rust only (bencode, SHA-1, metainfo, torrent creator, bitfield, wire framing, BEP 9/10/11 codecs, piece picker, speed window, GeoIP, settings). Zero `tokio`, networking, disk I/O, or `egui`. |
| `crates/bt-net` | Async networking only (HTTP/HTTPS & UDP trackers, TCP peer wire, BEP 5 DHT, BEP 9 metadata fetcher, UPnP/NAT-PMP). |
| `crates/bt-storage` | Disk I/O, multi-file offset mapping, `.peercraft.parts` sidecars, and sequential piece verification. |
| `crates/bt-engine` | Async coordinator orchestrating `bt-core`, `bt-net`, and `bt-storage` behind `EngineCommand` / `EngineSnapshot` / `EngineEvent` channels. |
| `crates/bt-ui` | Thin `egui`/`eframe` desktop frontend. Never touches sockets or torrent payload files directly. |
| `crates/bt-cli` | Lightweight CLI (`peercraft-cli`) for inspecting and downloading `.torrent` files. |

## Download & Run (Linux AppImage)

Pre-built portable Linux `x86_64` AppImages (targeting `glibc 2.35`, compatible with Ubuntu 22.04+, Debian 12+, Fedora, and Arch) are published on each GitHub Release:

```bash
# Download PeerCraft-v0.1.0-x86_64.AppImage from the Releases page, then:
chmod +x PeerCraft-*-x86_64.AppImage
./PeerCraft-*-x86_64.AppImage
```

On minimal systems or containers without `libfuse2`, run with:

```bash
./PeerCraft-*-x86_64.AppImage --appimage-extract-and-run
```

For automatic application menu entries, icons, and `.torrent` / `magnet:` desktop integration, you can optionally register the AppImage with [AppImageLauncher](https://github.com/TheAssassin/AppImageLauncher) or [Gear Lever](https://github.com/mijorus/gearlever).

## Linux Build Prerequisites

- Rust toolchain (stable, edition 2021)
- Linux development headers:
  - **Debian / Ubuntu:**
    ```bash
    sudo apt-get install -y pkg-config libdbus-1-dev libx11-dev \
      libxcb-render0-dev libxcb-shape0-dev libxcb-xfixes0-dev \
      libxkbcommon-dev libssl-dev
    ```
  - **Arch / EndeavourOS:**
    ```bash
    sudo pacman -S --needed pkgconf dbus libx11 libxcb libxkbcommon openssl
    ```

## Build & Local Install (Linux)

Build optimized release binaries and install `peercraft`, the 128×128 desktop icon, and the `.desktop` launcher into `~/.local` (or set `PREFIX=/usr/local`):

```bash
cargo build --release -p bt-ui -p bt-cli
./scripts/install-linux.sh
```

To build a portable AppImage locally:

```bash
cargo build --release --workspace
./scripts/build-appimage.sh
```

## Usage

### Desktop Client

```bash
# Launch from Cargo during development
cargo run -p bt-ui

# Launch installed binary (supports .torrent paths, file:// URIs, and magnet:? links)
peercraft
peercraft /path/to/file.torrent
peercraft "magnet:?xt=urn:btih:..."
```

When PeerCraft is already running, invoking `peercraft [file.torrent | magnet:?...]` forwards the target to the existing window over its per-user Unix socket and brings the window to the front.

### Standalone CLI (`peercraft-cli`)

```bash
# Inspect a .torrent file
cargo run -p bt-cli -- inspect path/to/file.torrent

# Download a .torrent file
cargo run -p bt-cli -- download path/to/file.torrent --out ./downloads --port 6881
```

## Development & Verification

```bash
# Check formatting
cargo fmt --all -- --check

# Run Clippy with warnings denied
cargo clippy --workspace --all-targets -- -D warnings

# Run all unit, characterization, and localhost integration tests
cargo test --workspace
```

## Offline GeoIP Database (Optional)

PeerCraft resolves peer country flags locally using a compact binary prefix database (`geoip.bin`, format `PCGEOIP1`). Build it from a [DB-IP Country Lite](https://db-ip.com/db/download/ip-to-country-lite) CSV using the stdlib-only converter:

```bash
python3 scripts/build-geoip.py dbip-country-lite-YYYY-MM.csv.gz assets/geoip/geoip.bin
```

Place `geoip.bin` in `~/.config/peercraft/geoip.bin` (`%APPDATA%\PeerCraft\geoip.bin` on Windows) or alongside the binary under `assets/geoip/geoip.bin`. When no database is present, local peers display `LAN` and public peers display `--`.

## License & Attribution

This project is licensed under the [MIT License](LICENSE).

Optional offline GeoIP data: IP Geolocation by DB-IP ([db-ip.com](https://db-ip.com)), licensed under CC BY 4.0.
