use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bt_core::{
    sha1, AddTorrentOptions, BencodeValue, Bitfield, EngineCommand, FilePriority, InfoHash,
    Metainfo, PeerMessage, TorrentStatus,
};
use bt_engine::TorrentEngine;
use bt_net::PeerConnection;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::time::timeout;

fn build_multi_file_torrent(
    name: &str,
    files: &[(&str, &[u8])],
    piece_len: usize,
    tracker_url: &str,
) -> Vec<u8> {
    let mut joined = Vec::new();
    let mut file_entries = Vec::new();
    for &(rel_path, data) in files {
        joined.extend_from_slice(data);
        let path_list = rel_path
            .split('/')
            .map(|seg| BencodeValue::Bytes(seg.as_bytes().to_vec()))
            .collect();
        let mut fdict = BTreeMap::new();
        fdict.insert(b"length".to_vec(), BencodeValue::Int(data.len() as i64));
        fdict.insert(b"path".to_vec(), BencodeValue::List(path_list));
        file_entries.push(BencodeValue::Dict(fdict));
    }

    let mut pieces_hashes = Vec::new();
    for chunk in joined.chunks(piece_len) {
        pieces_hashes.extend_from_slice(&sha1(chunk));
    }

    let mut info = BTreeMap::new();
    info.insert(b"files".to_vec(), BencodeValue::List(file_entries));
    info.insert(
        b"name".to_vec(),
        BencodeValue::Bytes(name.as_bytes().to_vec()),
    );
    info.insert(
        b"piece length".to_vec(),
        BencodeValue::Int(piece_len as i64),
    );
    info.insert(b"pieces".to_vec(), BencodeValue::Bytes(pieces_hashes));

    let mut root = BTreeMap::new();
    root.insert(
        b"announce".to_vec(),
        BencodeValue::Bytes(tracker_url.as_bytes().to_vec()),
    );
    root.insert(b"info".to_vec(), BencodeValue::Dict(info));
    BencodeValue::Dict(root).encode()
}

async fn spawn_mock_http_tracker(peer_addr: SocketAddr) -> SocketAddr {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();

    let mut compact_peer = Vec::with_capacity(6);
    if let SocketAddr::V4(v4) = peer_addr {
        compact_peer.extend_from_slice(&v4.ip().octets());
        compact_peer.extend_from_slice(&v4.port().to_be_bytes());
    }

    let mut resp_dict = BTreeMap::new();
    resp_dict.insert(b"interval".to_vec(), BencodeValue::Int(300));
    resp_dict.insert(b"complete".to_vec(), BencodeValue::Int(1));
    resp_dict.insert(b"incomplete".to_vec(), BencodeValue::Int(0));
    resp_dict.insert(b"peers".to_vec(), BencodeValue::Bytes(compact_peer));
    let body = BencodeValue::Dict(resp_dict).encode();

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let body = body.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(header.as_bytes()).await;
                let _ = stream.write_all(&body).await;
                let _ = stream.flush().await;
            });
        }
    });

    addr
}

async fn spawn_gated_seeder(
    info_hash: InfoHash,
    joined_payload: Vec<u8>,
    piece_len: usize,
    release_piece_2: Arc<Notify>,
) -> SocketAddr {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let num_pieces = joined_payload.len().div_ceil(piece_len);

    tokio::spawn(async move {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let Ok(mut conn) =
            PeerConnection::accept(stream, info_hash, *b"-PC0310-STREAMSEED01").await
        else {
            return;
        };

        // Initially advertise all pieces EXCEPT piece 2 so a Range request into piece 2
        // must block until piece 2 is released and verified.
        let mut initial_bf = Bitfield::new(num_pieces);
        for p in 0..num_pieces {
            if p != 2 {
                initial_bf.set_piece(p);
            }
        }
        if conn
            .send(&PeerMessage::Bitfield(initial_bf.as_bytes().to_vec()))
            .await
            .is_err()
        {
            return;
        }
        if conn.send(&PeerMessage::Unchoke).await.is_err() {
            return;
        }

        let mut released = false;
        loop {
            tokio::select! {
                _ = release_piece_2.notified(), if !released => {
                    released = true;
                    if conn.send(&PeerMessage::Have(2)).await.is_err() {
                        break;
                    }
                }
                msg = conn.recv() => {
                    match msg {
                        Ok(PeerMessage::Request { index, begin, length }) => {
                            let start = (index as usize) * piece_len + (begin as usize);
                            let end = (start + length as usize).min(joined_payload.len());
                            if start < end {
                                let block = joined_payload[start..end].to_vec();
                                if conn.send(&PeerMessage::Piece { index, begin, block }).await.is_err() {
                                    break;
                                }
                            }
                        }
                        Ok(_) => {}
                        Err(_) => break,
                    }
                }
            }
        }
    });

    addr
}

struct HttpResponse {
    status_line: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

async fn send_http_request(addr: SocketAddr, request: &str) -> HttpResponse {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();

    let sep = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("HTTP response should contain header/body separator");
    let head = std::str::from_utf8(&raw[..sep]).unwrap();
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap().to_owned();
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    HttpResponse {
        status_line,
        headers,
        body: raw[sep + 4..].to_vec(),
    }
}

#[tokio::test]
async fn stream_http_range_head_416_404_409_and_waits_for_unverified_piece() {
    let piece_len = 32_768usize;
    let readme: Vec<u8> = (0..8_192u32).map(|i| ((i * 13 + 3) % 251) as u8).collect();
    let mp4: Vec<u8> = (0..98_304u32)
        .map(|i| ((i.wrapping_mul(37).wrapping_add(11)) % 251) as u8)
        .collect();
    let mut joined = Vec::with_capacity(readme.len() + mp4.len());
    joined.extend_from_slice(&readme);
    joined.extend_from_slice(&mp4);

    // Precompute info_hash with a placeholder tracker URL first? Info dict is independent of announce!
    let dummy_bytes = build_multi_file_torrent(
        "stream_bundle",
        &[("README.txt", &readme), ("video/sample.mp4", &mp4)],
        piece_len,
        "http://127.0.0.1:1/announce",
    );
    let info_hash = Metainfo::from_bytes(&dummy_bytes).unwrap().info_hash;

    let release_piece_2 = Arc::new(Notify::new());
    let seeder_addr =
        spawn_gated_seeder(info_hash, joined, piece_len, Arc::clone(&release_piece_2)).await;
    let tracker_addr = spawn_mock_http_tracker(seeder_addr).await;
    let tracker_url = format!("http://{tracker_addr}/announce");

    let torrent_bytes = build_multi_file_torrent(
        "stream_bundle",
        &[("README.txt", &readme), ("video/sample.mp4", &mp4)],
        piece_len,
        &tracker_url,
    );
    assert_eq!(
        Metainfo::from_bytes(&torrent_bytes).unwrap().info_hash,
        info_hash
    );

    let tmp_dir = std::env::temp_dir().join(format!("peercraft-stream-{}", info_hash.to_hex()));
    let _ = fs::remove_dir_all(&tmp_dir);
    fs::create_dir_all(&tmp_dir).unwrap();

    let engine = TorrentEngine::spawn_ipv4_only(0);
    let stream_addr = engine
        .stream_addr()
        .expect("engine should bind loopback HTTP stream server");
    let mut snap_rx = engine.snapshots();

    let torrent_path = tmp_dir.join("stream_bundle.torrent");
    fs::write(&torrent_path, &torrent_bytes).unwrap();

    // Add torrent PAUSED with `video/sample.mp4` initially SKIPPED.
    let opts = AddTorrentOptions {
        download_dir: tmp_dir.clone(),
        start_torrent: false,
        skip_hash_check: true,
        selected_files: vec![true, false],
        ..AddTorrentOptions::default()
    };
    engine
        .send(EngineCommand::AddTorrentConfigured {
            path: torrent_path,
            options: opts,
        })
        .await
        .unwrap();

    // Wait until torrent appears as Paused with file 1 skipped.
    timeout(Duration::from_secs(5), async {
        loop {
            let snap = snap_rx.borrow_and_update().clone();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.status == TorrentStatus::Paused
                    && t.files
                        .get(1)
                        .is_some_and(|f| f.priority == FilePriority::Skip)
                {
                    break;
                }
            }
            snap_rx.changed().await.unwrap();
        }
    })
    .await
    .expect("torrent should appear paused with skipped media file");

    // Also add an unresolved magnet to test 409 Conflict when metadata is not ready.
    let stalled_tracker = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let stalled_tracker_addr = stalled_tracker.local_addr().unwrap();
    let magnet_hash = InfoHash::new([0x77; 20]);
    let magnet_uri = format!(
        "magnet:?xt=urn:btih:{}&dn=pending-video&tr=http://{stalled_tracker_addr}/announce",
        magnet_hash.to_hex()
    );
    engine
        .send(EngineCommand::AddMagnet {
            uri: magnet_uri,
            download_dir: tmp_dir.clone(),
        })
        .await
        .unwrap();

    timeout(Duration::from_secs(5), async {
        loop {
            let snap = snap_rx.borrow_and_update().clone();
            if snap
                .torrents
                .iter()
                .any(|t| t.info_hash == magnet_hash && t.status == TorrentStatus::FetchingMetadata)
            {
                break;
            }
            snap_rx.changed().await.unwrap();
        }
    })
    .await
    .expect("magnet should appear in FetchingMetadata");

    // StartStream on skipped file 1 while torrent is Paused:
    // must promote file 1 to High, resume torrent, and expose URL in snapshot.
    let url = engine
        .start_stream(info_hash, 1)
        .await
        .expect("start_stream should succeed");
    let expected_path = format!("/stream/{}/1", info_hash.to_hex());
    assert_eq!(
        url,
        format!("http://127.0.0.1:{}{expected_path}", stream_addr.port())
    );

    timeout(Duration::from_secs(5), async {
        loop {
            let snap = snap_rx.borrow_and_update().clone();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.status == TorrentStatus::Downloading
                    && t.streaming_file_index == Some(1)
                    && t.stream_url.as_deref() == Some(url.as_str())
                    && t.files
                        .get(1)
                        .is_some_and(|f| f.priority == FilePriority::High)
                {
                    break;
                }
            }
            snap_rx.changed().await.unwrap();
        }
    })
    .await
    .expect("StartStream should promote skipped file to High, resume torrent, and update snapshot");

    // 1. HEAD request returns 200 OK with Accept-Ranges, Content-Length, Content-Type, empty body.
    let head_resp = send_http_request(
        stream_addr,
        &format!("HEAD {expected_path} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"),
    )
    .await;
    assert_eq!(head_resp.status_line, "HTTP/1.1 200 OK");
    assert_eq!(
        head_resp.headers.get("accept-ranges").map(String::as_str),
        Some("bytes")
    );
    assert_eq!(
        head_resp.headers.get("content-type").map(String::as_str),
        Some("video/mp4")
    );
    assert_eq!(
        head_resp.headers.get("content-length").map(String::as_str),
        Some("98304")
    );
    assert!(head_resp.body.is_empty());

    // 2. Out-of-bounds Range returns 416 Range Not Satisfiable.
    let oob_resp = send_http_request(
        stream_addr,
        &format!("GET {expected_path} HTTP/1.1\r\nHost: 127.0.0.1\r\nRange: bytes=999999-\r\n\r\n"),
    )
    .await;
    assert_eq!(oob_resp.status_line, "HTTP/1.1 416 Range Not Satisfiable");
    assert_eq!(
        oob_resp.headers.get("content-range").map(String::as_str),
        Some("bytes */98304")
    );

    // 3. Missing torrent returns 404 Not Found.
    let missing_hash = InfoHash::new([0xEE; 20]);
    let missing_resp = send_http_request(
        stream_addr,
        &format!(
            "GET /stream/{}/0 HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
            missing_hash.to_hex()
        ),
    )
    .await;
    assert_eq!(missing_resp.status_line, "HTTP/1.1 404 Not Found");

    // 4. Magnet without metadata returns 409 Conflict.
    let conflict_resp = send_http_request(
        stream_addr,
        &format!(
            "GET /stream/{}/0 HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
            magnet_hash.to_hex()
        ),
    )
    .await;
    assert_eq!(conflict_resp.status_line, "HTTP/1.1 409 Conflict");

    // 5. Issue a Range GET covering piece 2 (global bytes 68_192..=78_192 -> file offsets 60_000..=70_000)
    // BEFORE piece 2 is advertised/verified. It must wait cleanly until piece 2 is verified,
    // then stream the exact matching bytes.
    let range_start = 60_000usize;
    let range_end = 70_000usize;
    let req_str = format!(
        "GET {expected_path} HTTP/1.1\r\nHost: 127.0.0.1\r\nRange: bytes={range_start}-{range_end}\r\n\r\n"
    );
    let mut range_task =
        tokio::spawn(async move { send_http_request(stream_addr, &req_str).await });

    // Confirm the request is still blocked while piece 2 is unavailable.
    assert!(
        timeout(Duration::from_millis(250), &mut range_task)
            .await
            .is_err(),
        "Range GET should block while backing piece 2 is not yet verified"
    );

    // Release piece 2 from the mock seeder -> engine downloads, verifies, and unblocks HTTP stream.
    release_piece_2.notify_one();

    let range_resp = timeout(Duration::from_secs(10), range_task)
        .await
        .expect("Range GET should complete once piece 2 is verified")
        .unwrap();
    assert_eq!(range_resp.status_line, "HTTP/1.1 206 Partial Content");
    assert_eq!(
        range_resp.headers.get("content-range").map(String::as_str),
        Some("bytes 60000-70000/98304")
    );
    assert_eq!(
        range_resp.headers.get("content-length").map(String::as_str),
        Some("10001")
    );
    assert_eq!(range_resp.body, mp4[range_start..=range_end]);

    // 6. Cross-piece boundary Range GET (piece 1 -> piece 2: file offsets 55_000..=66_000)
    // and suffix Range GET (`bytes=-1024`, piece 3).
    let cross_resp = timeout(
        Duration::from_secs(10),
        send_http_request(
            stream_addr,
            &format!(
                "GET {expected_path} HTTP/1.1\r\nHost: 127.0.0.1\r\nRange: bytes=55000-66000\r\n\r\n"
            ),
        ),
    )
    .await
    .expect("cross-piece Range GET should succeed");
    assert_eq!(cross_resp.status_line, "HTTP/1.1 206 Partial Content");
    assert_eq!(cross_resp.body, mp4[55_000..=66_000]);

    let suffix_resp = timeout(
        Duration::from_secs(10),
        send_http_request(
            stream_addr,
            &format!(
                "GET {expected_path} HTTP/1.1\r\nHost: 127.0.0.1\r\nRange: bytes=-1024\r\n\r\n"
            ),
        ),
    )
    .await
    .expect("suffix Range GET should succeed");
    assert_eq!(suffix_resp.status_line, "HTTP/1.1 206 Partial Content");
    assert_eq!(
        suffix_resp.headers.get("content-range").map(String::as_str),
        Some("bytes 97280-98303/98304")
    );
    assert_eq!(suffix_resp.body, mp4[mp4.len() - 1024..]);

    // Full GET without Range header returns 200 OK with the complete verified file bytes.
    let full_resp = timeout(
        Duration::from_secs(10),
        send_http_request(
            stream_addr,
            &format!("GET {expected_path} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"),
        ),
    )
    .await
    .expect("full GET should succeed");
    assert_eq!(full_resp.status_line, "HTTP/1.1 200 OK");
    assert_eq!(
        full_resp.headers.get("content-length").map(String::as_str),
        Some("98304")
    );
    assert_eq!(full_resp.body, mp4);

    // 7. StopStream clears streaming_file_index and stream_url in snapshot.
    engine.stop_stream(info_hash).await.unwrap();
    timeout(Duration::from_secs(5), async {
        loop {
            let snap = snap_rx.borrow_and_update().clone();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.streaming_file_index.is_none() && t.stream_url.is_none() {
                    break;
                }
            }
            snap_rx.changed().await.unwrap();
        }
    })
    .await
    .expect("StopStream should clear streaming snapshot fields");

    // 8. Shutdown stops the loopback HTTP streaming server cleanly.
    assert!(engine.shutdown_with_timeout(Duration::from_secs(5)).await);
    timeout(Duration::from_secs(3), async {
        loop {
            if TcpStream::connect(stream_addr).await.is_err() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("HTTP streaming server should stop listening on Shutdown");

    let _ = fs::remove_dir_all(&tmp_dir);
}
