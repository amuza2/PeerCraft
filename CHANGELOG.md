# Changelog

All notable changes to **PeerCraft** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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
