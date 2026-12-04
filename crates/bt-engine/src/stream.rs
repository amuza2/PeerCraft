//! Loopback HTTP/1.1 byte-range streaming server for Watch-Without-Waiting playback.
//!
//! Serves verified torrent file slices on `http://127.0.0.1:<port>/stream/<info_hash_hex>/<file_index>`
//! with RFC 9110 `Range` / `206 Partial Content` support, blocking transparently when a requested
//! piece is not yet downloaded while seeking the torrent's [`StreamCursor`] and waking peer workers.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bt_core::{EngineSnapshot, InfoHash, StreamCursor, TorrentStatus};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::timeout;

use crate::{lock_registry, lock_state, SharedDownloadState, SharedRegistry};

const MAX_REQUEST_HEADER_BYTES: usize = 16 * 1024;
const REQUEST_HEADER_TIMEOUT: Duration = Duration::from_secs(10);
const STREAM_CHUNK_BYTES: usize = 64 * 1024;

/// RAII guard marking `piece_idx` as actively blocking an HTTP stream reader so peer workers
/// can race it immediately via mini-endgame, cleaning up automatically on verify or disconnect.
struct BlockedPieceGuard {
    shared: Arc<Mutex<SharedDownloadState>>,
    piece_idx: u32,
}

impl BlockedPieceGuard {
    fn new(shared: Arc<Mutex<SharedDownloadState>>, piece_idx: u32) -> Self {
        {
            let mut st = lock_state(&shared);
            *st.stream_blocked_pieces.entry(piece_idx).or_insert(0) += 1;
            let next_rev = st.priority_tx.borrow().wrapping_add(1);
            let _ = st.priority_tx.send(next_rev);
        }
        Self { shared, piece_idx }
    }
}

impl Drop for BlockedPieceGuard {
    fn drop(&mut self) {
        let mut st = lock_state(&self.shared);
        if let Some(count) = st.stream_blocked_pieces.get_mut(&self.piece_idx) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                st.stream_blocked_pieces.remove(&self.piece_idx);
            }
        }
    }
}

/// Builds the local loopback HTTP streaming URL for `(info_hash, file_index)`.
pub(crate) fn stream_url_for(addr: SocketAddr, info_hash: InfoHash, file_index: usize) -> String {
    format!(
        "http://127.0.0.1:{}/stream/{}/{file_index}",
        addr.port(),
        info_hash.to_hex()
    )
}

/// Infers an appropriate HTTP `Content-Type` from a torrent file name or relative path.
pub(crate) fn content_type_for_filename(name: &str) -> &'static str {
    let ext = name
        .rsplit('.')
        .next()
        .filter(|_| name.contains('.'))
        .map(str::to_ascii_lowercase);
    match ext.as_deref() {
        Some("mp4" | "m4v") => "video/mp4",
        Some("mkv") => "video/x-matroska",
        Some("webm") => "video/webm",
        Some("avi") => "video/x-msvideo",
        Some("mov") => "video/quicktime",
        Some("ts" | "m2ts") => "video/mp2t",
        Some("mp3") => "audio/mpeg",
        Some("flac") => "audio/flac",
        Some("ogg" | "oga" | "ogv") => "audio/ogg",
        Some("wav") => "audio/wav",
        Some("aac") => "audio/aac",
        Some("m4a") => "audio/mp4",
        Some("srt") => "text/plain; charset=utf-8",
        Some("vtt") => "text/vtt; charset=utf-8",
        _ => "application/octet-stream",
    }
}

/// Error returned when an HTTP `Range` header cannot be satisfied for a file's byte length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ByteRangeError {
    Unsatisfiable,
}

/// Parses a single RFC 9110 `Range: bytes=...` header value against `total_len`.
///
/// Supports:
/// - closed range: `bytes=start-end`
/// - open-ended range: `bytes=start-`
/// - suffix range: `bytes=-N`
///
/// Returns inclusive `(start, end)` byte indices (`start <= end < total_len`).
pub(crate) fn parse_byte_range(header: &str, total_len: u64) -> Result<(u64, u64), ByteRangeError> {
    if total_len == 0 {
        return Err(ByteRangeError::Unsatisfiable);
    }
    let trimmed = header.trim();
    let Some(spec) = trimmed
        .strip_prefix("bytes=")
        .or_else(|| trimmed.strip_prefix("BYTES="))
    else {
        return Err(ByteRangeError::Unsatisfiable);
    };
    let spec = spec.trim();
    // Multi-range requests are not supported; reject cleanly with 416.
    if spec.is_empty() || spec.contains(',') {
        return Err(ByteRangeError::Unsatisfiable);
    }
    let Some((start_str, end_str)) = spec.split_once('-') else {
        return Err(ByteRangeError::Unsatisfiable);
    };
    let start_str = start_str.trim();
    let end_str = end_str.trim();

    if start_str.is_empty() {
        // Suffix range: `bytes=-N`
        let suffix_len: u64 = end_str.parse().map_err(|_| ByteRangeError::Unsatisfiable)?;
        if suffix_len == 0 {
            return Err(ByteRangeError::Unsatisfiable);
        }
        let take = suffix_len.min(total_len);
        let start = total_len - take;
        Ok((start, total_len - 1))
    } else if end_str.is_empty() {
        // Open-ended range: `bytes=start-`
        let start: u64 = start_str
            .parse()
            .map_err(|_| ByteRangeError::Unsatisfiable)?;
        if start >= total_len {
            return Err(ByteRangeError::Unsatisfiable);
        }
        Ok((start, total_len - 1))
    } else {
        // Closed range: `bytes=start-end`
        let start: u64 = start_str
            .parse()
            .map_err(|_| ByteRangeError::Unsatisfiable)?;
        let end: u64 = end_str.parse().map_err(|_| ByteRangeError::Unsatisfiable)?;
        if start > end || start >= total_len {
            return Err(ByteRangeError::Unsatisfiable);
        }
        Ok((start, end.min(total_len - 1)))
    }
}

/// Handle to the background loopback HTTP range streaming server.
pub(crate) struct StreamServerHandle {
    addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl StreamServerHandle {
    pub(crate) const fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub(crate) fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        self.task.abort();
    }
}

/// Spawns the loopback HTTP/1.1 range streaming server bound to `127.0.0.1:0`.
pub(crate) fn spawn_stream_server(
    registry: SharedRegistry,
    snapshot_rx: watch::Receiver<EngineSnapshot>,
) -> Option<StreamServerHandle> {
    let std_listener = std::net::TcpListener::bind(("127.0.0.1", 0)).ok()?;
    std_listener.set_nonblocking(true).ok()?;
    let listener = TcpListener::from_std(std_listener).ok()?;
    let addr = listener.local_addr().ok()?;
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

    let task = tokio::spawn(async move {
        let mut conns: JoinSet<()> = JoinSet::new();
        loop {
            tokio::select! {
                biased;
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                _ = conns.join_next(), if !conns.is_empty() => {}
                accept_res = listener.accept() => {
                    match accept_res {
                        Ok((stream, _peer_addr)) => {
                            let _ = stream.set_nodelay(true);
                            let reg = registry.clone();
                            let snap = snapshot_rx.clone();
                            let shut = shutdown_rx.clone();
                            conns.spawn(async move {
                                handle_connection(stream, reg, snap, shut).await;
                            });
                        }
                        Err(_) => {
                            tokio::time::sleep(Duration::from_millis(25)).await;
                        }
                    }
                }
            }
        }
        conns.abort_all();
    });

    Some(StreamServerHandle {
        addr,
        shutdown_tx,
        task,
    })
}

enum HttpMethod {
    Get,
    Head,
    Other,
}

struct ParsedRequest {
    method: HttpMethod,
    target: String,
    range: Option<String>,
}

async fn read_http_request(stream: &mut TcpStream) -> Option<ParsedRequest> {
    let mut buf = Vec::with_capacity(1024);
    let mut tmp = [0u8; 1024];

    let header_end = loop {
        if buf.len() >= MAX_REQUEST_HEADER_BYTES {
            return None;
        }
        let n = match timeout(REQUEST_HEADER_TIMEOUT, stream.read(&mut tmp)).await {
            Ok(Ok(0)) | Ok(Err(_)) | Err(_) => return None,
            Ok(Ok(n)) => n,
        };
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
    };

    let head = std::str::from_utf8(&buf[..header_end]).ok()?;
    let mut lines = head.split("\r\n");
    let req_line = lines.next()?;
    let mut parts = req_line.split_whitespace();
    let method_str = parts.next()?;
    let target = parts.next()?.to_owned();
    let _version = parts.next()?;

    let method = match method_str {
        "GET" => HttpMethod::Get,
        "HEAD" => HttpMethod::Head,
        _ => HttpMethod::Other,
    };

    let mut range = None;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("range") {
                range = Some(value.trim().to_owned());
            }
        }
    }

    Some(ParsedRequest {
        method,
        target,
        range,
    })
}

fn parse_stream_route(target: &str) -> Option<(InfoHash, usize)> {
    let path = target.split('?').next().unwrap_or(target);
    let mut segments = path.split('/').filter(|s| !s.is_empty());
    if segments.next()? != "stream" {
        return None;
    }
    let hex = segments.next()?;
    let idx_str = segments.next()?;
    let info_hash = InfoHash::from_hex(hex).ok()?;
    let file_index = idx_str.parse::<usize>().ok()?;
    Some((info_hash, file_index))
}

async fn write_simple_response(
    stream: &mut TcpStream,
    status: &str,
    extra_headers: &str,
    body: &str,
    is_head: bool,
) {
    let header = format!(
        "HTTP/1.1 {status}\r\n\
         Content-Type: text/plain; charset=utf-8\r\n\
         Content-Length: {}\r\n\
         {extra_headers}\
         Connection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(header.as_bytes()).await;
    if !is_head && !body.is_empty() {
        let _ = stream.write_all(body.as_bytes()).await;
    }
    let _ = stream.flush().await;
}

async fn handle_connection(
    mut stream: TcpStream,
    registry: SharedRegistry,
    snapshot_rx: watch::Receiver<EngineSnapshot>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let Some(req) = read_http_request(&mut stream).await else {
        return;
    };
    let is_head = matches!(req.method, HttpMethod::Head);
    if matches!(req.method, HttpMethod::Other) {
        write_simple_response(
            &mut stream,
            "405 Method Not Allowed",
            "Allow: GET, HEAD\r\n",
            "Method Not Allowed",
            false,
        )
        .await;
        return;
    }

    let Some((info_hash, file_index)) = parse_stream_route(&req.target) else {
        write_simple_response(&mut stream, "404 Not Found", "", "Not Found", is_head).await;
        return;
    };

    let shared = lock_registry(&registry).get(&info_hash).cloned();
    let Some(shared) = shared else {
        let metadata_pending = {
            let snap = snapshot_rx.borrow();
            snap.torrents.iter().any(|t| t.info_hash == info_hash)
        };
        if metadata_pending {
            write_simple_response(
                &mut stream,
                "409 Conflict",
                "",
                "Torrent metadata is not ready yet",
                is_head,
            )
            .await;
        } else {
            write_simple_response(
                &mut stream,
                "404 Not Found",
                "",
                "Torrent not found",
                is_head,
            )
            .await;
        }
        return;
    };

    let file_info = {
        let st = lock_state(&shared);
        st.meta
            .info
            .file_byte_range(file_index)
            .map(|(start, len)| {
                let name = st
                    .meta
                    .info
                    .file_name(file_index)
                    .unwrap_or_else(|| st.meta.info.name.clone());
                (start, len, name, st.meta.info.piece_length.max(1))
            })
    };
    let Some((file_start, file_len, file_name, piece_length)) = file_info else {
        write_simple_response(&mut stream, "404 Not Found", "", "File not found", is_head).await;
        return;
    };

    let mime = content_type_for_filename(&file_name);

    let (status_line, content_range_hdr, range_bounds) = match req.range.as_deref() {
        Some(range_hdr) => match parse_byte_range(range_hdr, file_len) {
            Ok((start, end)) => (
                "206 Partial Content",
                Some(format!("Content-Range: bytes {start}-{end}/{file_len}\r\n")),
                Some((start, end)),
            ),
            Err(ByteRangeError::Unsatisfiable) => {
                let extra =
                    format!("Content-Range: bytes */{file_len}\r\nAccept-Ranges: bytes\r\n");
                write_simple_response(
                    &mut stream,
                    "416 Range Not Satisfiable",
                    &extra,
                    "",
                    is_head,
                )
                .await;
                return;
            }
        },
        None => {
            let bounds = if file_len == 0 {
                None
            } else {
                Some((0, file_len - 1))
            };
            ("200 OK", None, bounds)
        }
    };

    let content_len = range_bounds.map_or(0, |(s, e)| e - s + 1);
    let response_headers = format!(
        "HTTP/1.1 {status_line}\r\n\
         Content-Type: {mime}\r\n\
         Content-Length: {content_len}\r\n\
         {}\
         Accept-Ranges: bytes\r\n\
         Cache-Control: no-store\r\n\
         Connection: close\r\n\r\n",
        content_range_hdr.as_deref().unwrap_or("")
    );

    if stream.write_all(response_headers.as_bytes()).await.is_err() {
        return;
    }
    if is_head {
        let _ = stream.flush().await;
        return;
    }
    let Some((mut offset, range_end)) = range_bounds else {
        let _ = stream.flush().await;
        return;
    };

    while offset <= range_end {
        if *shutdown_rx.borrow() {
            return;
        }
        let remaining = (range_end - offset + 1) as usize;
        let global_offset = file_start.saturating_add(offset);
        let piece_idx = (global_offset / piece_length) as usize;
        let piece_end_global = ((piece_idx as u64) + 1).saturating_mul(piece_length);
        let bytes_in_piece = (piece_end_global.saturating_sub(global_offset)) as usize;
        let chunk_len = remaining.min(STREAM_CHUNK_BYTES).min(bytes_in_piece.max(1));

        // Wait until `piece_idx` is verified (updating the streaming cursor & waking peers if needed).
        let mut blocked_guard: Option<BlockedPieceGuard> = None;
        let store = loop {
            if *shutdown_rx.borrow() {
                return;
            }
            if !lock_registry(&registry).contains_key(&info_hash) {
                return;
            }
            let (ready_store, mut verified_rx) = {
                let mut st_guard = lock_state(&shared);
                let st = &mut *st_guard;
                let mut rx = st.piece_verified_tx.subscribe();
                let _ = rx.borrow_and_update();

                let piece_verified = st.our_bitfield.has_piece(piece_idx);
                let piece_u32 = piece_idx as u32;

                // Keep the streaming cursor aligned with playback and advance smoothly past
                // contiguous verified prefixes so peers never stall waiting for a cache miss.
                // Avoid yanking the cursor to EOF on already-verified container tail probes.
                let cursor_changed = match st.stream_cursor {
                    Some(ref mut cursor) if cursor.file_index == file_index => {
                        let orig_start = cursor.start_piece;
                        let is_verified_tail_probe =
                            piece_verified && cursor.tail_pieces.contains(&piece_u32);
                        if !is_verified_tail_probe {
                            cursor.seek_to_piece(piece_u32);
                        }
                        cursor.advance_past_verified(&st.our_bitfield);
                        cursor.start_piece != orig_start
                    }
                    None => {
                        let win = StreamCursor::default_window_pieces(piece_length);
                        if let Some(mut cursor) =
                            StreamCursor::for_file(&st.meta.info, file_index, win)
                        {
                            cursor.seek_to_piece(piece_u32);
                            cursor.advance_past_verified(&st.our_bitfield);
                            st.stream_cursor = Some(cursor);
                            true
                        } else {
                            false
                        }
                    }
                    Some(_) => false,
                };
                if cursor_changed {
                    let next_rev = st.priority_tx.borrow().wrapping_add(1);
                    let _ = st.priority_tx.send(next_rev);
                }

                if piece_verified {
                    (Some(st.store.clone()), rx)
                } else if st.is_stopped_or_paused() || st.status == TorrentStatus::Error {
                    return;
                } else {
                    (None, rx)
                }
            };

            if let Some(store) = ready_store {
                break store;
            }

            blocked_guard.get_or_insert_with(|| {
                BlockedPieceGuard::new(Arc::clone(&shared), piece_idx as u32)
            });

            tokio::select! {
                biased;
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        return;
                    }
                }
                res = verified_rx.changed() => {
                    if res.is_err() {
                        return;
                    }
                }
            }
        };
        drop(blocked_guard);

        let read_res = tokio::task::spawn_blocking(move || {
            store.read_file_range(file_index, offset, chunk_len)
        })
        .await;

        let bytes = match read_res {
            Ok(Ok(bytes)) => bytes,
            _ => return,
        };

        if stream.write_all(&bytes).await.is_err() {
            return;
        }
        offset = offset.saturating_add(chunk_len as u64);
    }

    let _ = stream.flush().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_closed_open_suffix_and_invalid_byte_ranges() {
        assert_eq!(parse_byte_range("bytes=0-99", 1000), Ok((0, 99)));
        assert_eq!(parse_byte_range("bytes=500-2000", 1000), Ok((500, 999)));
        assert_eq!(parse_byte_range("bytes=250-", 1000), Ok((250, 999)));
        assert_eq!(parse_byte_range("bytes=-100", 1000), Ok((900, 999)));
        assert_eq!(parse_byte_range("bytes=-5000", 1000), Ok((0, 999)));

        // Out-of-bounds / invalid ranges -> Unsatisfiable (416).
        assert_eq!(
            parse_byte_range("bytes=1000-1005", 1000),
            Err(ByteRangeError::Unsatisfiable)
        );
        assert_eq!(
            parse_byte_range("bytes=1000-", 1000),
            Err(ByteRangeError::Unsatisfiable)
        );
        assert_eq!(
            parse_byte_range("bytes=50-20", 1000),
            Err(ByteRangeError::Unsatisfiable)
        );
        assert_eq!(
            parse_byte_range("bytes=-0", 1000),
            Err(ByteRangeError::Unsatisfiable)
        );
        assert_eq!(
            parse_byte_range("bytes=0-10", 0),
            Err(ByteRangeError::Unsatisfiable)
        );
        assert_eq!(
            parse_byte_range("items=0-10", 1000),
            Err(ByteRangeError::Unsatisfiable)
        );
        assert_eq!(
            parse_byte_range("bytes=0-10, 20-30", 1000),
            Err(ByteRangeError::Unsatisfiable)
        );
    }

    #[test]
    fn infers_media_content_types_case_insensitively() {
        assert_eq!(content_type_for_filename("movie.MP4"), "video/mp4");
        assert_eq!(content_type_for_filename("dir/ep1.mkv"), "video/x-matroska");
        assert_eq!(content_type_for_filename("clip.webm"), "video/webm");
        assert_eq!(content_type_for_filename("track.flac"), "audio/flac");
        assert_eq!(
            content_type_for_filename("README"),
            "application/octet-stream"
        );
    }
}
