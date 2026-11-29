<p align="center">
  <img src="assets/icons/peercraft-128.png" alt="PeerCraft logo" width="128" height="128" />
</p>

# PeerCraft

A fast, lightweight, pure-Rust BitTorrent desktop client and CLI built with [`egui`](https://github.com/emilk/egui) / `eframe` and `tokio`, featuring a classic BitTorrent-style interface and a strict layered Cargo workspace architecture.

## Features

- **BitTorrent Protocol Support**
  - **BEP 3:** Bencode codec, `.torrent` metainfo parsing, HTTP/HTTPS tracker announces (with redirect support via `rustls` / `ring`, zero OpenSSL), TCP peer wire protocol, rarest-first piece picking, and endgame mode.
  - **BEP 5 (Mainline DHT):** Iterative Kademlia UDP DHT with automatic public router bootstrapping, live routing-table node count, and trackerless magnet support.
  - **BEP 9 & BEP 10 (`ut_metadata`):** Live magnet metadata preview in the Add Torrent dialog and persistent background metadata fetching.
  - **BEP 11 (PEX / `ut_pex`):** Peer Exchange for discovering active peers and leechers directly from connected peers (strictly disabled on `private = 1` torrents).
  - **BEP 12 & BEP 15:** Multitracker `announce-list` and UDP trackers.
  - **BEP 23 & BEP 53:** Compact peer lists and magnet URIs.
  - **NAT Traversal:** Automatic UPnP IGD and NAT-PMP port mapping.
- **Downloads & Seeding**
  - Multi-peer pipelined downloads with selective per-file downloading.
  - Concurrent inbound (`TcpListener`) and outbound seeding with configurable upload slots, bandwidth limits, and idle `KeepAlive`.
  - Fast sequential disk hash-checking (`Force Re-Check`) and fast-resume session persistence (`session.bencode`).
- **Desktop UI (`bt-ui`)**
  - Classic BitTorrent layout with sidebar categories, custom labels, merged status/progress bars, and native OS popup windows for **Add Torrent**, **Preferences**, and **Torrent Properties**.
  - Detailed bottom inspector tabs: **Info**, **Trackers**, **Peers** (with vector country flags, client decoding, and IP ban/disconnect), **Pieces**, collapsible **Files** tree, live **Speed** graph, and filterable **Logger**.

## Workspace Architecture

Peercraft enforces strict crate boundaries:

| Crate | Responsibility |
| --- | --- |
| `crates/bt-core` | Pure-data Rust only (bencode, SHA-1, metainfo, bitfield, wire framing, BEP 9/10/11 codecs, piece picker, speed window, GeoIP, settings). Zero `tokio`, networking, disk I/O, or `egui`. |
| `crates/bt-net` | Async networking only (HTTP/HTTPS & UDP trackers, TCP peer wire, BEP 5 DHT, BEP 9 metadata fetcher, UPnP/NAT-PMP). |
| `crates/bt-storage` | Disk I/O, multi-file offset mapping, sequential piece verification, and fast-resume file fingerprinting. |
| `crates/bt-engine` | Async coordinator orchestrating `bt-core`, `bt-net`, and `bt-storage` behind `EngineCommand` / `EngineSnapshot` / `EngineEvent` channels. |
| `crates/bt-ui` | Thin `egui`/`eframe` desktop frontend. Never touches sockets or torrent payload files directly. |
| `crates/bt-cli` | Lightweight CLI (`peercraft-cli`) for inspecting and downloading `.torrent` files. |

## Quick Start

### Prerequisites
- Rust toolchain (stable, edition 2021)

### Run the Desktop Client
```bash
cargo run -p bt-ui
```

For an optimized release build:
```bash
cargo run --release -p bt-ui
```

### Run the CLI
```bash
# Inspect a .torrent file
cargo run -p bt-cli -- inspect path/to/file.torrent

# Download a .torrent file
cargo run -p bt-cli -- download path/to/file.torrent --output ./downloads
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

## License

This project is licensed under the [MIT License](LICENSE).
