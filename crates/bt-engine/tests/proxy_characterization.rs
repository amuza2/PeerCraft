use std::collections::BTreeMap;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bt_core::{
    sha1, BencodeValue, Bitfield, EncryptionMode, EngineCommand, EngineEvent, EngineSettings,
    InfoHash, Metainfo, PeerMessage, ProxyType, TorrentStatus, TransportMode,
};
use bt_engine::{EngineHandle, TorrentEngine};
use bt_net::{PeerConnection, UtpMux};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio::time::timeout;

static TEST_DIR_SEQ: AtomicUsize = AtomicUsize::new(1);

fn unique_temp_dir(prefix: &str) -> PathBuf {
    let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let dir = std::env::temp_dir().join(format!("peercraft-{prefix}-{seq}-{nanos}"));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn build_single_file_torrent(
    name: &str,
    payload: &[u8],
    piece_len: usize,
    announce_tiers: &[Vec<String>],
) -> (Vec<u8>, Metainfo) {
    let mut pieces_hashes = Vec::new();
    for chunk in payload.chunks(piece_len) {
        pieces_hashes.extend_from_slice(&sha1(chunk));
    }

    let mut info = BTreeMap::new();
    info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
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
    if let Some(primary) = announce_tiers.first().and_then(|t| t.first()) {
        root.insert(
            b"announce".to_vec(),
            BencodeValue::Bytes(primary.as_bytes().to_vec()),
        );
    }
    if announce_tiers.len() > 1 || announce_tiers.first().is_some_and(|t| t.len() > 1) {
        let tiers_bencode = announce_tiers
            .iter()
            .map(|tier| {
                BencodeValue::List(
                    tier.iter()
                        .map(|u| BencodeValue::Bytes(u.as_bytes().to_vec()))
                        .collect(),
                )
            })
            .collect();
        root.insert(b"announce-list".to_vec(), BencodeValue::List(tiers_bencode));
    }
    root.insert(b"info".to_vec(), BencodeValue::Dict(info));
    let bytes = BencodeValue::Dict(root).encode();
    let meta = Metainfo::from_bytes(&bytes).expect("valid single-file torrent");
    (bytes, meta)
}

async fn apply_settings(
    engine: &EngineHandle,
    events: &mut broadcast::Receiver<EngineEvent>,
    settings: EngineSettings,
) -> Vec<String> {
    let mut logs = Vec::new();
    engine
        .send(EngineCommand::UpdateSettings(Box::new(settings)))
        .await
        .expect("send UpdateSettings");
    timeout(Duration::from_secs(3), async {
        while let Ok(ev) = events.recv().await {
            if let EngineEvent::Log { message, .. } = ev {
                let done = message.contains("[settings] updated");
                logs.push(message);
                if done {
                    break;
                }
            }
        }
    })
    .await
    .expect("UpdateSettings ack");
    logs
}

async fn wait_for_status(
    engine: &EngineHandle,
    info_hash: InfoHash,
    expected: TorrentStatus,
    max_wait: Duration,
) {
    let mut snap_rx = engine.snapshots();
    timeout(max_wait, async {
        loop {
            if snap_rx
                .borrow()
                .torrents
                .iter()
                .any(|t| t.info_hash == info_hash && t.status == expected)
            {
                return;
            }
            if snap_rx.changed().await.is_err() {
                break;
            }
        }
    })
    .await
    .expect("timed out waiting for torrent status");
}

async fn spawn_http_tracker(peers: Vec<SocketAddrV4>) -> (SocketAddr, String, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut compact = Vec::with_capacity(peers.len() * 6);
    for p in peers {
        compact.extend_from_slice(&p.ip().octets());
        compact.extend_from_slice(&p.port().to_be_bytes());
    }
    let mut dict = BTreeMap::new();
    dict.insert(b"complete".to_vec(), BencodeValue::Int(1));
    dict.insert(b"incomplete".to_vec(), BencodeValue::Int(1));
    dict.insert(b"interval".to_vec(), BencodeValue::Int(300));
    dict.insert(b"peers".to_vec(), BencodeValue::Bytes(compact));
    let body = BencodeValue::Dict(dict).encode();

    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let body_clone = body.clone();
            tokio::spawn(async move {
                let mut req_buf = [0u8; 2048];
                let _ = sock.read(&mut req_buf).await;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body_clone.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.write_all(&body_clone).await;
                let _ = sock.shutdown().await;
            });
        }
    });

    (addr, format!("http://{addr}/announce"), handle)
}

async fn spawn_tcp_seeder(
    info_hash: InfoHash,
    payload: Vec<u8>,
    piece_len: usize,
    encryption_mode: EncryptionMode,
    allow_incoming_legacy: bool,
) -> (SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let peer_id = *b"-PC0001-PROXYSEEDER1";

    let handle = tokio::spawn(async move {
        let num_pieces = payload.len().div_ceil(piece_len);
        loop {
            let Ok((stream, _peer_addr)) = listener.accept().await else {
                break;
            };
            let payload_clone = payload.clone();
            tokio::spawn(async move {
                let Ok((mut conn, _)) = PeerConnection::accept_with_policy(
                    stream,
                    &[info_hash],
                    encryption_mode,
                    allow_incoming_legacy,
                    peer_id,
                )
                .await
                else {
                    return;
                };

                let mut bf = Bitfield::new(num_pieces);
                for idx in 0..num_pieces {
                    bf.set_piece(idx);
                }
                if conn
                    .send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
                    .await
                    .is_err()
                {
                    return;
                }
                if conn.send(&PeerMessage::Unchoke).await.is_err() {
                    return;
                }

                while let Ok(msg) = conn.recv().await {
                    if let PeerMessage::Request {
                        index,
                        begin,
                        length,
                    } = msg
                    {
                        let start = (index as usize) * piece_len + (begin as usize);
                        let end = (start + (length as usize)).min(payload_clone.len());
                        if start < end {
                            let block = payload_clone[start..end].to_vec();
                            if conn
                                .send(&PeerMessage::Piece {
                                    index,
                                    begin,
                                    block,
                                })
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    }
                }
            });
        }
    });

    (addr, handle)
}

/// Spawns a real forwarding localhost SOCKS5 proxy (optional RFC 1929 auth),
/// recording every tunneled `target` string in `seen_targets`.
async fn spawn_forwarding_socks5_proxy(
    required_auth: Option<(String, String)>,
) -> (SocketAddr, Arc<Mutex<Vec<String>>>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen_targets: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_bg = Arc::clone(&seen_targets);

    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut client, _)) = listener.accept().await else {
                break;
            };
            let auth = required_auth.clone();
            let seen = Arc::clone(&seen_bg);
            tokio::spawn(async move {
                let mut hdr = [0u8; 2];
                if client.read_exact(&mut hdr).await.is_err() || hdr[0] != 0x05 {
                    return;
                }
                let mut methods = vec![0u8; usize::from(hdr[1])];
                if client.read_exact(&mut methods).await.is_err() {
                    return;
                }
                if let Some((expected_user, expected_pass)) = auth {
                    if !methods.contains(&0x02) {
                        let _ = client.write_all(&[0x05, 0xFF]).await;
                        return;
                    }
                    if client.write_all(&[0x05, 0x02]).await.is_err() {
                        return;
                    }
                    let mut auth_hdr = [0u8; 2];
                    if client.read_exact(&mut auth_hdr).await.is_err() || auth_hdr[0] != 0x01 {
                        return;
                    }
                    let mut user = vec![0u8; usize::from(auth_hdr[1])];
                    if client.read_exact(&mut user).await.is_err() {
                        return;
                    }
                    let mut plen = [0u8; 1];
                    if client.read_exact(&mut plen).await.is_err() {
                        return;
                    }
                    let mut pass = vec![0u8; usize::from(plen[0])];
                    if client.read_exact(&mut pass).await.is_err() {
                        return;
                    }
                    if user != expected_user.as_bytes() || pass != expected_pass.as_bytes() {
                        let _ = client.write_all(&[0x01, 0x01]).await;
                        return;
                    }
                    if client.write_all(&[0x01, 0x00]).await.is_err() {
                        return;
                    }
                } else {
                    if !methods.contains(&0x00) {
                        let _ = client.write_all(&[0x05, 0xFF]).await;
                        return;
                    }
                    if client.write_all(&[0x05, 0x00]).await.is_err() {
                        return;
                    }
                }

                let mut req_head = [0u8; 4];
                if client.read_exact(&mut req_head).await.is_err()
                    || req_head[0] != 0x05
                    || req_head[1] != 0x01
                {
                    return;
                }
                let target_str = match req_head[3] {
                    0x01 => {
                        let mut b = [0u8; 6];
                        if client.read_exact(&mut b).await.is_err() {
                            return;
                        }
                        let ip = Ipv4Addr::new(b[0], b[1], b[2], b[3]);
                        let port = u16::from_be_bytes([b[4], b[5]]);
                        SocketAddr::new(IpAddr::V4(ip), port).to_string()
                    }
                    0x04 => {
                        let mut b = [0u8; 18];
                        if client.read_exact(&mut b).await.is_err() {
                            return;
                        }
                        let mut octets = [0u8; 16];
                        octets.copy_from_slice(&b[..16]);
                        let ip = Ipv6Addr::from(octets);
                        let port = u16::from_be_bytes([b[16], b[17]]);
                        SocketAddr::new(IpAddr::V6(ip), port).to_string()
                    }
                    0x03 => {
                        let mut dlen = [0u8; 1];
                        if client.read_exact(&mut dlen).await.is_err() {
                            return;
                        }
                        let mut b = vec![0u8; usize::from(dlen[0]) + 2];
                        if client.read_exact(&mut b).await.is_err() {
                            return;
                        }
                        let host = String::from_utf8_lossy(&b[..usize::from(dlen[0])]).into_owned();
                        let port = u16::from_be_bytes([
                            b[usize::from(dlen[0])],
                            b[usize::from(dlen[0]) + 1],
                        ]);
                        format!("{host}:{port}")
                    }
                    _ => return,
                };
                seen.lock().unwrap().push(target_str.clone());

                let Ok(mut upstream) = TcpStream::connect(&target_str).await else {
                    let _ = client
                        .write_all(&[0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                        .await;
                    return;
                };
                if client
                    .write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0])
                    .await
                    .is_err()
                {
                    return;
                }
                let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
            });
        }
    });

    (addr, seen_targets, handle)
}

/// Spawns a real forwarding localhost HTTP `CONNECT` proxy (optional expected `Proxy-Authorization` value).
async fn spawn_forwarding_http_connect_proxy(
    expected_auth_header: Option<String>,
) -> (SocketAddr, Arc<Mutex<Vec<String>>>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen_targets: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_bg = Arc::clone(&seen_targets);

    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut client, _)) = listener.accept().await else {
                break;
            };
            let auth_req = expected_auth_header.clone();
            let seen = Arc::clone(&seen_bg);
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(512);
                let mut tmp = [0u8; 512];
                let header_end = loop {
                    let Ok(n) = client.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                };
                let headers = String::from_utf8_lossy(&buf[..header_end]);
                let first_line = headers.lines().next().unwrap_or("");
                let mut parts = first_line.split_whitespace();
                let method = parts.next().unwrap_or("");
                let target = parts.next().unwrap_or("").to_owned();
                if method != "CONNECT" || target.is_empty() {
                    let _ = client
                        .write_all(b"HTTP/1.1 405 Method Not Allowed\r\n\r\n")
                        .await;
                    return;
                }
                if let Some(expected) = auth_req {
                    let expected_line = format!("Proxy-Authorization: {expected}");
                    if !headers
                        .lines()
                        .any(|l| l.eq_ignore_ascii_case(&expected_line))
                    {
                        let _ = client
                            .write_all(b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n")
                            .await;
                        return;
                    }
                }
                seen.lock().unwrap().push(target.clone());
                let Ok(mut upstream) = TcpStream::connect(&target).await else {
                    let _ = client.write_all(b"HTTP/1.1 502 Bad Gateway\r\n\r\n").await;
                    return;
                };
                if client
                    .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                    .await
                    .is_err()
                {
                    return;
                }
                if buf.len() > header_end && upstream.write_all(&buf[header_end..]).await.is_err() {
                    return;
                }
                let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
            });
        }
    });

    (addr, seen_targets, handle)
}

#[tokio::test]
async fn socks5_with_auth_proxies_http_tracker_and_mse_rc4_torrent_download_and_filters_bogus_peers(
) {
    let payload: Vec<u8> = (0..(48 * 1024))
        .map(|i| ((i * 31 + 7) % 251) as u8)
        .collect();
    let piece_len = 16 * 1024;
    let tmp_dir = unique_temp_dir("socks5-mse");

    let (proxy_addr, seen_targets, proxy_task) =
        spawn_forwarding_socks5_proxy(Some(("alice".to_owned(), "secret".to_owned()))).await;

    let (_, meta_stub) = build_single_file_torrent("proxied_mse.bin", &payload, piece_len, &[]);
    let info_hash = meta_stub.info_hash;

    // Seeder requires MSE RC4 (rejects plaintext) so we prove MSE layers cleanly over SOCKS5 TCP.
    let (seeder_addr, seeder_task) = spawn_tcp_seeder(
        info_hash,
        payload.clone(),
        piece_len,
        EncryptionMode::Forced,
        false,
    )
    .await;
    let SocketAddr::V4(seeder_v4) = seeder_addr else {
        unreachable!();
    };

    // Tracker returns bogus peers alongside the real seeder.
    let (tracker_addr, tracker_url, tracker_task) = spawn_http_tracker(vec![
        SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0),
        SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 65535),
        seeder_v4,
    ])
    .await;

    let (torrent_bytes, meta) =
        build_single_file_torrent("proxied_mse.bin", &payload, piece_len, &[vec![tracker_url]]);
    assert_eq!(meta.info_hash, info_hash);

    let engine = TorrentEngine::spawn(0);
    let mut events = engine.subscribe_events();
    let settings = EngineSettings {
        proxy_type: ProxyType::Socks5,
        proxy_host: proxy_addr.ip().to_string(),
        proxy_port: proxy_addr.port(),
        proxy_auth: true,
        proxy_username: "alice".to_owned(),
        proxy_password: "secret".to_owned(),
        encryption_mode: EncryptionMode::Forced,
        enable_utp: true,
        transport_mode: TransportMode::PreferUtp,
        enable_dht: false,
        enable_dht_new_torrents: false,
        enable_lpd: false,
        enable_upnp: false,
        enable_nat_pmp: false,
        enable_scrape: false,
        ..EngineSettings::default()
    };
    let setting_logs = apply_settings(&engine, &mut events, settings).await;
    assert!(
        setting_logs
            .iter()
            .any(|m| m.contains("[proxy] enabled: Socks5")),
        "expected [proxy] enabled log, got: {setting_logs:?}"
    );

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: tmp_dir.clone(),
        })
        .await
        .unwrap();

    wait_for_status(
        &engine,
        info_hash,
        TorrentStatus::Seeding,
        Duration::from_secs(12),
    )
    .await;

    let downloaded = fs::read(tmp_dir.join("proxied_mse.bin")).unwrap();
    assert_eq!(downloaded, payload);

    let targets = seen_targets.lock().unwrap().clone();
    assert!(
        targets.contains(&tracker_addr.to_string()),
        "expected HTTP tracker {tracker_addr} to tunnel through SOCKS5 proxy; saw: {targets:?}"
    );
    assert!(
        targets.contains(&seeder_addr.to_string()),
        "expected MSE seeder {seeder_addr} to tunnel through SOCKS5 proxy; saw: {targets:?}"
    );
    assert!(
        !targets
            .iter()
            .any(|t| t == "0.0.0.0:0" || t == "0.0.0.0:65535"),
        "bogus peers must be filtered before proxy dialing; saw: {targets:?}"
    );

    let _ = engine.send(EngineCommand::Shutdown).await;
    tracker_task.abort();
    seeder_task.abort();
    proxy_task.abort();
    let _ = fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn http_connect_proxy_with_basic_auth_completes_tracker_and_torrent_download() {
    let payload: Vec<u8> = (0..(32 * 1024))
        .map(|i| ((i * 17 + 3) % 251) as u8)
        .collect();
    let piece_len = 16 * 1024;
    let tmp_dir = unique_temp_dir("http-connect");

    let (proxy_addr, seen_targets, proxy_task) =
        spawn_forwarding_http_connect_proxy(Some("Basic YWxpY2U6c2VjcmV0".to_owned())).await;

    let (_, meta_stub) = build_single_file_torrent("proxied_http.bin", &payload, piece_len, &[]);
    let info_hash = meta_stub.info_hash;

    let (seeder_addr, seeder_task) = spawn_tcp_seeder(
        info_hash,
        payload.clone(),
        piece_len,
        EncryptionMode::Disabled,
        true,
    )
    .await;
    let SocketAddr::V4(seeder_v4) = seeder_addr else {
        unreachable!();
    };
    let (tracker_addr, tracker_url, tracker_task) = spawn_http_tracker(vec![seeder_v4]).await;
    let (torrent_bytes, _) = build_single_file_torrent(
        "proxied_http.bin",
        &payload,
        piece_len,
        &[vec![tracker_url]],
    );

    let engine = TorrentEngine::spawn(0);
    let mut events = engine.subscribe_events();
    let settings = EngineSettings {
        proxy_type: ProxyType::Http,
        proxy_host: proxy_addr.ip().to_string(),
        proxy_port: proxy_addr.port(),
        proxy_auth: true,
        proxy_username: "alice".to_owned(),
        proxy_password: "secret".to_owned(),
        encryption_mode: EncryptionMode::Disabled,
        enable_utp: true,
        transport_mode: TransportMode::PreferUtp,
        enable_dht: false,
        enable_dht_new_torrents: false,
        enable_lpd: false,
        enable_upnp: false,
        enable_nat_pmp: false,
        enable_scrape: false,
        ..EngineSettings::default()
    };
    let setting_logs = apply_settings(&engine, &mut events, settings).await;
    assert!(
        setting_logs
            .iter()
            .any(|m| m.contains("[proxy] enabled: HTTP")),
        "expected [proxy] enabled HTTP log, got: {setting_logs:?}"
    );

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: tmp_dir.clone(),
        })
        .await
        .unwrap();

    wait_for_status(
        &engine,
        info_hash,
        TorrentStatus::Seeding,
        Duration::from_secs(12),
    )
    .await;

    let downloaded = fs::read(tmp_dir.join("proxied_http.bin")).unwrap();
    assert_eq!(downloaded, payload);

    let targets = seen_targets.lock().unwrap().clone();
    assert!(
        targets.contains(&tracker_addr.to_string()),
        "expected HTTP tracker {tracker_addr} via HTTP CONNECT proxy; saw: {targets:?}"
    );
    assert!(
        targets.contains(&seeder_addr.to_string()),
        "expected peer {seeder_addr} via HTTP CONNECT proxy; saw: {targets:?}"
    );

    let _ = engine.send(EngineCommand::Shutdown).await;
    tracker_task.abort();
    seeder_task.abort();
    proxy_task.abort();
    let _ = fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn proxy_suppresses_direct_udp_trackers_utp_dht_and_toggles_live_via_update_settings() {
    let payload: Vec<u8> = (0..(16 * 1024))
        .map(|i| ((i * 13 + 5) % 251) as u8)
        .collect();
    let piece_len = 16 * 1024;
    let tmp_dir = unique_temp_dir("proxy-leak");

    let (proxy_addr, seen_targets, proxy_task) = spawn_forwarding_socks5_proxy(None).await;

    // 1. Mock UDP tracker counting every raw UDP datagram it receives.
    let udp_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let udp_tracker_addr = udp_sock.local_addr().unwrap();
    let udp_tracker_url = format!("udp://{udp_tracker_addr}/announce");
    let udp_packets = Arc::new(AtomicUsize::new(0));
    let udp_packets_bg = Arc::clone(&udp_packets);
    let udp_task = tokio::spawn(async move {
        let mut buf = [0u8; 256];
        loop {
            if udp_sock.recv_from(&mut buf).await.is_ok() {
                udp_packets_bg.fetch_add(1, Ordering::Relaxed);
            }
        }
    });

    // 2. Mock uTP peer included in the tracker list to verify the engine never sends a direct uTP ST_SYN.
    let utp_udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let (_utp_mux, mut utp_accept_rx) = UtpMux::from_socket(Arc::new(utp_udp), None, None).unwrap();
    let utp_peer_addr = _utp_mux.local_addr();
    let SocketAddr::V4(utp_peer_v4) = utp_peer_addr else {
        unreachable!();
    };
    let utp_inbound_count = Arc::new(AtomicUsize::new(0));
    let utp_inbound_bg = Arc::clone(&utp_inbound_count);
    let utp_watch_task = tokio::spawn(async move {
        while utp_accept_rx.recv().await.is_some() {
            utp_inbound_bg.fetch_add(1, Ordering::Relaxed);
        }
    });

    let (_, meta_stub) = build_single_file_torrent("leak_check.bin", &payload, piece_len, &[]);
    let info_hash = meta_stub.info_hash;

    let (seeder_addr, seeder_task) = spawn_tcp_seeder(
        info_hash,
        payload.clone(),
        piece_len,
        EncryptionMode::Disabled,
        true,
    )
    .await;
    let SocketAddr::V4(seeder_v4) = seeder_addr else {
        unreachable!();
    };

    let (http_tracker_addr, http_tracker_url, http_tracker_task) =
        spawn_http_tracker(vec![utp_peer_v4, seeder_v4]).await;

    let (torrent_bytes, _) = build_single_file_torrent(
        "leak_check.bin",
        &payload,
        piece_len,
        &[vec![udp_tracker_url.clone()], vec![http_tracker_url]],
    );

    let engine = TorrentEngine::spawn(0);
    let mut events = engine.subscribe_events();

    // Enable SOCKS5 proxy while keeping UDP trackers, uTP (PreferUtp), DHT, and LPD enabled in UI settings.
    let proxied_settings = EngineSettings {
        proxy_type: ProxyType::Socks5,
        proxy_host: proxy_addr.ip().to_string(),
        proxy_port: proxy_addr.port(),
        proxy_auth: false,
        enable_udp_trackers: true,
        enable_utp: true,
        transport_mode: TransportMode::PreferUtp,
        enable_dht: true,
        enable_dht_new_torrents: true,
        enable_lpd: true,
        enable_upnp: false,
        enable_nat_pmp: false,
        enable_scrape: false,
        encryption_mode: EncryptionMode::Disabled,
        ..EngineSettings::default()
    };
    let logs_on = apply_settings(&engine, &mut events, proxied_settings.clone()).await;
    assert!(logs_on
        .iter()
        .any(|m| m.contains("[proxy] enabled: Socks5")));
    assert_eq!(engine.snapshots().borrow().dht_nodes, 0);

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: tmp_dir.clone(),
        })
        .await
        .unwrap();

    wait_for_status(
        &engine,
        info_hash,
        TorrentStatus::Seeding,
        Duration::from_secs(12),
    )
    .await;

    // Verify ZERO direct UDP tracker packets and ZERO direct uTP connections occurred while proxy was active.
    assert_eq!(
        udp_packets.load(Ordering::Relaxed),
        0,
        "UDP tracker received packets while proxy was active"
    );
    assert_eq!(
        utp_inbound_count.load(Ordering::Relaxed),
        0,
        "direct uTP peer received ST_SYN while proxy was active"
    );
    assert_eq!(engine.snapshots().borrow().dht_nodes, 0);
    let snap = engine.snapshots().borrow().clone();
    let torrent_snap = snap
        .torrents
        .iter()
        .find(|t| t.info_hash == info_hash)
        .expect("torrent present");
    let udp_row = torrent_snap
        .trackers
        .iter()
        .find(|t| t.url == udp_tracker_url)
        .expect("udp tracker row present");
    assert_eq!(udp_row.status, "disabled");

    let targets = seen_targets.lock().unwrap().clone();
    assert!(targets.contains(&http_tracker_addr.to_string()));
    assert!(targets.contains(&seeder_addr.to_string()));

    // Toggle proxy OFF live via UpdateSettings and confirm direct UDP tracker works again.
    let direct_settings = EngineSettings {
        proxy_type: ProxyType::None,
        proxy_host: String::new(),
        enable_dht: false, // avoid real public DHT traffic in offline unit tests
        enable_lpd: false,
        ..proxied_settings
    };
    let logs_off = apply_settings(&engine, &mut events, direct_settings).await;
    assert!(
        logs_off.iter().any(|m| m.contains("[proxy] disabled")),
        "expected [proxy] disabled log, got: {logs_off:?}"
    );

    engine
        .send(EngineCommand::AnnounceTracker {
            info_hash,
            url: udp_tracker_url,
        })
        .await
        .unwrap();

    timeout(Duration::from_secs(3), async {
        while udp_packets.load(Ordering::Relaxed) == 0 {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("expected UDP tracker to receive announce once proxy was disabled live");

    let _ = engine.send(EngineCommand::Shutdown).await;
    udp_task.abort();
    utp_watch_task.abort();
    http_tracker_task.abort();
    seeder_task.abort();
    proxy_task.abort();
    let _ = fs::remove_dir_all(&tmp_dir);
}
