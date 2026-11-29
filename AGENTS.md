# Peercraft Agent Rules

## Crate Boundaries (Strict Layering)
- `bt-core`: Pure-data Rust only. Zero `tokio`, zero networking, zero disk I/O, zero `egui`.
- `bt-net`: Async networking only (HTTP/UDP trackers, TCP/uTP peer wire, DHT). Depends only on `bt-core` (+ async runtime). Never imports `bt-storage` or `bt-ui`.
- `bt-storage`: Disk I/O, file-offset mapping, and piece verification. Depends only on `bt-core`.
- `bt-engine`: Async coordinator orchestrating `bt-core`, `bt-net`, and `bt-storage` behind `EngineCommand` / `EngineSnapshot` / `EngineEvent` channels.
- `bt-ui`: Thin `egui` frontend. Depends only on `bt-core` for UI state/commands (and `bt-engine` only in the app entrypoint to wire channels). Never touches sockets or files directly.

## Error Handling & Style
- **No `.unwrap()` or `.expect()` in non-test library code** (allowed only inside `#[cfg(test)]`).
- Use typed error enums (prefer `thiserror` when adding new error types) and propagate errors with `?`.
- Keep all code formatted with `cargo fmt`.

## Verification (Required After Every Change)
Run and pass all checks with zero warnings before finishing:
1. `cargo fmt --all -- --check`
2. `cargo clippy --workspace --all-targets -- -D warnings`
3. `cargo test --workspace`

## Protocol Scope (Do Not Invent Non-Standard Behavior)
- **Implemented / Active:** BEP 3 (core bencode, `.torrent`, HTTP tracker, peer wire), BEP 12 (multitracker `announce-list`), BEP 15 (UDP trackers), BEP 23 (compact peer lists).
- **Planned Next:** BEP 9/10 (extension protocol & `ut_metadata` for magnet links), BEP 53 (magnet URIs), BEP 5 (DHT).
