use std::collections::BTreeMap;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bt_core::{
    sha1, BencodeValue, Bitfield, EncryptionMode, EngineCommand, EngineEvent, EngineSettings,
    InfoHash, Metainfo, PeerMessage, TorrentStatus, TransportMode,
};
use bt_engine::{EngineHandle, TorrentEngine};
use bt_net::PeerConnection;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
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

fn mse_test_settings(
    transport_mode: TransportMode,
    encryption_mode: EncryptionMode,
    allow_incoming_legacy: bool,
) -> EngineSettings {
    EngineSettings {
        enable_upnp: false,
        enable_nat_pmp: false,
        enable_dht: false,
        enable_dht_new_torrents: false,
        enable_lpd: false,
        enable_utp: transport_mode != TransportMode::TcpOnly,
        transport_mode,
        encryption_mode,
        allow_incoming_legacy,
        max_download_kbps: 0,
        max_upload_kbps: 0,
        limit_local_peer_bandwidth: false,
        ..EngineSettings::default()
    }
}

fn build_single_file_torrent(
    name: &str,
    payload: &[u8],
    piece_len: usize,
    tracker_url: &str,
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
    root.insert(
        b"announce".to_vec(),
        BencodeValue::Bytes(tracker_url.as_bytes().to_vec()),
    );
    root.insert(b"info".to_vec(), BencodeValue::Dict(info));
    let bytes = BencodeValue::Dict(root).encode();
    let meta = Metainfo::from_bytes(&bytes).expect("valid single-file torrent");
    (bytes, meta)
}

async fn apply_settings(
    engine: &EngineHandle,
    events: &mut broadcast::Receiver<EngineEvent>,
    settings: EngineSettings,
) {
    engine
        .send(EngineCommand::UpdateSettings(Box::new(settings)))
        .await
        .expect("send UpdateSettings");
    timeout(Duration::from_secs(3), async {
        while let Ok(ev) = events.recv().await {
            if let EngineEvent::Log { message, .. } = ev {
                if message.contains("[settings] updated") {
                    break;
                }
            }
        }
    })
    .await
    .expect("UpdateSettings ack");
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

async fn spawn_http_tracker(peers: Vec<SocketAddrV4>) -> (String, JoinHandle<()>) {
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
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let body = body.clone();
            tokio::spawn(async move {
                let mut req = [0u8; 2048];
                let _ = stream.read(&mut req).await;
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(header.as_bytes()).await;
                let _ = stream.write_all(&body).await;
                let _ = stream.shutdown().await;
            });
        }
    });
    (format!("http://{addr}/announce"), handle)
}

fn drain_logs(events: &mut broadcast::Receiver<EngineEvent>) -> Vec<String> {
    let mut logs = Vec::new();
    while let Ok(ev) = events.try_recv() {
        if let EngineEvent::Log { message, .. } = ev {
            logs.push(message);
        }
    }
    logs
}

#[tokio::test]
async fn two_engines_with_forced_rc4_complete_download_over_tcp() {
    let seeder_dir = unique_temp_dir("mse-tcp-seed");
    let leecher_dir = unique_temp_dir("mse-tcp-leech");
    let piece_len = 16 * 1024;
    let payload: Vec<u8> = (0usize..piece_len * 4)
        .map(|i| (i.wrapping_mul(29) ^ (i >> 5)) as u8)
        .collect();
    fs::write(seeder_dir.join("encrypted_tcp.bin"), &payload).unwrap();

    let seeder = TorrentEngine::spawn(0);
    let mut seeder_events = seeder.subscribe_events();
    let seeder_addr = seeder.listen_addr().expect("seeder listen addr");
    let seeder_v4 = SocketAddrV4::new(Ipv4Addr::LOCALHOST, seeder_addr.port());
    apply_settings(
        &seeder,
        &mut seeder_events,
        mse_test_settings(TransportMode::TcpOnly, EncryptionMode::Forced, false),
    )
    .await;

    let (tracker_url, tracker_task) = spawn_http_tracker(vec![seeder_v4]).await;
    let (torrent_bytes, meta) =
        build_single_file_torrent("encrypted_tcp.bin", &payload, piece_len, &tracker_url);
    let info_hash = meta.info_hash;

    seeder
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes.clone(),
            download_dir: seeder_dir.clone(),
        })
        .await
        .unwrap();
    wait_for_status(
        &seeder,
        info_hash,
        TorrentStatus::Seeding,
        Duration::from_secs(5),
    )
    .await;

    let leecher = TorrentEngine::spawn(0);
    let mut leecher_events = leecher.subscribe_events();
    apply_settings(
        &leecher,
        &mut leecher_events,
        mse_test_settings(TransportMode::TcpOnly, EncryptionMode::Forced, false),
    )
    .await;

    leecher
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: leecher_dir.clone(),
        })
        .await
        .unwrap();
    wait_for_status(
        &leecher,
        info_hash,
        TorrentStatus::Seeding,
        Duration::from_secs(12),
    )
    .await;

    let downloaded = fs::read(leecher_dir.join("encrypted_tcp.bin")).unwrap();
    assert_eq!(downloaded, payload);

    // Wait briefly so the 1s traffic tick flushes WireCounters into EngineSnapshot.
    tokio::time::sleep(Duration::from_millis(1150)).await;
    let snap = leecher.snapshots().borrow().clone();
    let t = snap
        .torrents
        .iter()
        .find(|t| t.info_hash == info_hash)
        .expect("torrent snapshot");
    assert_eq!(t.downloaded_bytes, payload.len() as u64);
    assert_eq!(snap.payload_down_bytes, payload.len() as u64);
    assert!(
        snap.overhead_down_bytes > 0 && snap.overhead_up_bytes > 0,
        "expected non-zero MSE/protocol overhead tracked in WireCounters: down={}, up={}",
        snap.overhead_down_bytes,
        snap.overhead_up_bytes
    );

    let leecher_logs = drain_logs(&mut leecher_events);
    let seeder_logs = drain_logs(&mut seeder_events);
    assert!(
        leecher_logs.iter().any(|l| l.contains("[mse: RC4]")),
        "expected [mse: RC4] in leecher logs: {leecher_logs:?}"
    );
    assert!(
        seeder_logs.iter().any(|l| l.contains("[mse: RC4]")),
        "expected [mse: RC4] in seeder logs: {seeder_logs:?}"
    );

    let _ = leecher.send(EngineCommand::Shutdown).await;
    let _ = seeder.send(EngineCommand::Shutdown).await;
    tracker_task.abort();
    let _ = fs::remove_dir_all(&seeder_dir);
    let _ = fs::remove_dir_all(&leecher_dir);
}

#[tokio::test]
async fn two_engines_with_forced_rc4_complete_download_over_utp() {
    let seeder_dir = unique_temp_dir("mse-utp-seed");
    let leecher_dir = unique_temp_dir("mse-utp-leech");
    let piece_len = 16 * 1024;
    let payload: Vec<u8> = (0usize..piece_len * 3)
        .map(|i| (i.wrapping_mul(43).wrapping_add(7)) as u8)
        .collect();
    fs::write(seeder_dir.join("encrypted_utp.bin"), &payload).unwrap();

    let seeder = TorrentEngine::spawn(0);
    let mut seeder_events = seeder.subscribe_events();
    apply_settings(
        &seeder,
        &mut seeder_events,
        mse_test_settings(TransportMode::UtpOnly, EncryptionMode::Forced, false),
    )
    .await;
    let seeder_utp_port = seeder
        .utp_listen_addr()
        .expect("seeder uTP listen addr")
        .port();
    let seeder_v4 = SocketAddrV4::new(Ipv4Addr::LOCALHOST, seeder_utp_port);

    let (tracker_url, tracker_task) = spawn_http_tracker(vec![seeder_v4]).await;
    let (torrent_bytes, meta) =
        build_single_file_torrent("encrypted_utp.bin", &payload, piece_len, &tracker_url);
    let info_hash = meta.info_hash;

    seeder
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes.clone(),
            download_dir: seeder_dir.clone(),
        })
        .await
        .unwrap();
    wait_for_status(
        &seeder,
        info_hash,
        TorrentStatus::Seeding,
        Duration::from_secs(5),
    )
    .await;

    let leecher = TorrentEngine::spawn(0);
    let mut leecher_events = leecher.subscribe_events();
    apply_settings(
        &leecher,
        &mut leecher_events,
        mse_test_settings(TransportMode::UtpOnly, EncryptionMode::Forced, false),
    )
    .await;

    leecher
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: leecher_dir.clone(),
        })
        .await
        .unwrap();
    wait_for_status(
        &leecher,
        info_hash,
        TorrentStatus::Seeding,
        Duration::from_secs(15),
    )
    .await;

    let downloaded = fs::read(leecher_dir.join("encrypted_utp.bin")).unwrap();
    assert_eq!(downloaded, payload);

    let leecher_logs = drain_logs(&mut leecher_events);
    let seeder_logs = drain_logs(&mut seeder_events);
    assert!(
        leecher_logs
            .iter()
            .any(|l| l.contains("[utp] connected to") && l.contains("[mse: RC4]")),
        "expected uTP RC4 log on leecher: {leecher_logs:?}"
    );
    assert!(
        seeder_logs
            .iter()
            .any(|l| l.contains("[utp] accepted inbound peer") && l.contains("[mse: RC4]")),
        "expected uTP RC4 log on seeder: {seeder_logs:?}"
    );

    let _ = leecher.send(EngineCommand::Shutdown).await;
    let _ = seeder.send(EngineCommand::Shutdown).await;
    tracker_task.abort();
    let _ = fs::remove_dir_all(&seeder_dir);
    let _ = fs::remove_dir_all(&leecher_dir);
}

#[tokio::test]
async fn forced_engine_rejects_incoming_and_outbound_plaintext_legacy_peers() {
    // Part A: Inbound Forced engine rejects plaintext peer even when allow_incoming_legacy == true.
    let seeder_dir = unique_temp_dir("mse-forced-in");
    let payload = vec![0x6Bu8; 16 * 1024];
    fs::write(seeder_dir.join("forced_only.bin"), &payload).unwrap();

    let seeder = TorrentEngine::spawn(0);
    let mut seeder_events = seeder.subscribe_events();
    let seeder_addr = seeder.listen_addr().expect("seeder listen addr");
    let seeder_loopback = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), seeder_addr.port());
    apply_settings(
        &seeder,
        &mut seeder_events,
        mse_test_settings(TransportMode::TcpOnly, EncryptionMode::Forced, true),
    )
    .await;

    let (torrent_bytes, meta) = build_single_file_torrent(
        "forced_only.bin",
        &payload,
        16 * 1024,
        "http://127.0.0.1:9/announce",
    );
    let info_hash = meta.info_hash;
    seeder
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: seeder_dir.clone(),
        })
        .await
        .unwrap();
    wait_for_status(
        &seeder,
        info_hash,
        TorrentStatus::Seeding,
        Duration::from_secs(5),
    )
    .await;

    let legacy_res =
        PeerConnection::connect(seeder_loopback, info_hash, *b"-PC0001-LEGACY000001").await;
    assert!(
        legacy_res.is_err(),
        "Forced engine must reject incoming plaintext handshake even if allow_incoming_legacy=true"
    );

    // Wait briefly for rejection log.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let seeder_logs = drain_logs(&mut seeder_events);
    assert!(
        seeder_logs
            .iter()
            .any(|l| l.contains("[mse] rejected legacy plaintext peer")),
        "expected inbound MSE rejection log: {seeder_logs:?}"
    );

    // Encrypted RC4 peer is still accepted by the same Forced engine.
    let enc_conn = PeerConnection::connect_encrypted(
        seeder_loopback,
        info_hash,
        *b"-PC0001-ENCCLI000001",
        EncryptionMode::Forced,
    )
    .await
    .expect("Forced engine should accept RC4 MSE peer");
    assert!(enc_conn.is_encrypted());
    drop(enc_conn);

    let _ = seeder.send(EngineCommand::Shutdown).await;
    let _ = fs::remove_dir_all(&seeder_dir);

    // Part B: Outbound Forced engine refuses to fall back against a legacy-only plaintext seeder.
    let leecher_dir = unique_temp_dir("mse-forced-out");
    let legacy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let legacy_addr = legacy_listener.local_addr().unwrap();
    let legacy_v4 = SocketAddrV4::new(Ipv4Addr::LOCALHOST, legacy_addr.port());

    let (tracker_url, tracker_task) = spawn_http_tracker(vec![legacy_v4]).await;
    let (torrent_bytes, meta) =
        build_single_file_torrent("forced_out.bin", &payload, 16 * 1024, &tracker_url);
    let out_hash = meta.info_hash;

    let legacy_attempts = Arc::new(AtomicUsize::new(0));
    let legacy_successes = Arc::new(AtomicUsize::new(0));
    let attempts_bg = Arc::clone(&legacy_attempts);
    let successes_bg = Arc::clone(&legacy_successes);
    let legacy_task = tokio::spawn(async move {
        while let Ok((stream, _)) = legacy_listener.accept().await {
            attempts_bg.fetch_add(1, Ordering::Relaxed);
            if PeerConnection::accept_plaintext(stream, out_hash, *b"-PC0001-PLAINSEED001")
                .await
                .is_ok()
            {
                successes_bg.fetch_add(1, Ordering::Relaxed);
            }
        }
    });

    let leecher = TorrentEngine::spawn(0);
    let mut leecher_events = leecher.subscribe_events();
    apply_settings(
        &leecher,
        &mut leecher_events,
        mse_test_settings(TransportMode::TcpOnly, EncryptionMode::Forced, false),
    )
    .await;

    leecher
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: leecher_dir.clone(),
        })
        .await
        .unwrap();

    // Wait for at least one attempted dial to be rejected without any plaintext fallback.
    timeout(Duration::from_secs(5), async {
        loop {
            if legacy_attempts.load(Ordering::Relaxed) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("leecher should attempt dialing the legacy peer");

    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        legacy_successes.load(Ordering::Relaxed),
        0,
        "Forced engine must never fall back to plaintext against a legacy-only peer"
    );
    let snap = leecher.snapshots().borrow().clone();
    let t = snap
        .torrents
        .iter()
        .find(|t| t.info_hash == out_hash)
        .expect("torrent snapshot");
    assert_eq!(t.downloaded_bytes, 0);

    let _ = leecher.send(EngineCommand::Shutdown).await;
    legacy_task.abort();
    tracker_task.abort();
    let _ = fs::remove_dir_all(&leecher_dir);
}

#[tokio::test]
async fn enabled_prefer_engine_falls_back_to_plaintext_and_honors_allow_incoming_legacy() {
    // Part A: Enabled ("Prefer") engine falls back to plaintext against a legacy-only seeder.
    let leecher_dir = unique_temp_dir("mse-prefer-fallback");
    let piece_len = 16 * 1024;
    let payload: Vec<u8> = (0usize..piece_len * 2)
        .map(|i| (i.wrapping_mul(19).wrapping_add(3)) as u8)
        .collect();

    let legacy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let legacy_addr = legacy_listener.local_addr().unwrap();
    let legacy_v4 = SocketAddrV4::new(Ipv4Addr::LOCALHOST, legacy_addr.port());
    let (tracker_url, tracker_task) = spawn_http_tracker(vec![legacy_v4]).await;
    let (torrent_bytes, meta) =
        build_single_file_torrent("fallback_plain.bin", &payload, piece_len, &tracker_url);
    let info_hash = meta.info_hash;

    let rejected_mse = Arc::new(AtomicUsize::new(0));
    let rejected_mse_bg = Arc::clone(&rejected_mse);
    let payload_bg = payload.clone();
    let legacy_seeder_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = legacy_listener.accept().await else {
                break;
            };
            let payload_conn = payload_bg.clone();
            let rej = Arc::clone(&rejected_mse_bg);
            tokio::spawn(async move {
                let mut conn = match PeerConnection::accept_plaintext(
                    stream,
                    info_hash,
                    *b"-PC0001-LEGACYSEED01",
                )
                .await
                {
                    Ok(c) => c,
                    Err(_) => {
                        rej.fetch_add(1, Ordering::Relaxed);
                        return;
                    }
                };
                let mut bf = Bitfield::new(2);
                bf.set_piece(0);
                bf.set_piece(1);
                let _ = conn
                    .send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
                    .await;
                let _ = conn.send(&PeerMessage::Unchoke).await;
                while let Ok(msg) = conn.recv().await {
                    if let PeerMessage::Request {
                        index,
                        begin,
                        length,
                    } = msg
                    {
                        let start = index as usize * piece_len + begin as usize;
                        let end = (start + length as usize).min(payload_conn.len());
                        let _ = conn
                            .send(&PeerMessage::Piece {
                                index,
                                begin,
                                block: payload_conn[start..end].to_vec(),
                            })
                            .await;
                    }
                }
            });
        }
    });

    let leecher = TorrentEngine::spawn(0);
    let mut leecher_events = leecher.subscribe_events();
    apply_settings(
        &leecher,
        &mut leecher_events,
        mse_test_settings(TransportMode::TcpOnly, EncryptionMode::Enabled, true),
    )
    .await;

    leecher
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: leecher_dir.clone(),
        })
        .await
        .unwrap();

    wait_for_status(
        &leecher,
        info_hash,
        TorrentStatus::Seeding,
        Duration::from_secs(10),
    )
    .await;

    assert_eq!(
        fs::read(leecher_dir.join("fallback_plain.bin")).unwrap(),
        payload
    );
    assert!(
        rejected_mse.load(Ordering::Relaxed) >= 1,
        "Enabled engine should try MSE first before falling back to plaintext"
    );
    let leecher_logs = drain_logs(&mut leecher_events);
    assert!(
        leecher_logs
            .iter()
            .any(|l| l.contains("[mse] fell back to plaintext")),
        "expected plaintext fallback log: {leecher_logs:?}"
    );

    // Part B: Enabled engine with allow_incoming_legacy == false rejects legacy plaintext peers
    // while still accepting MSE peers.
    apply_settings(
        &leecher,
        &mut leecher_events,
        mse_test_settings(TransportMode::TcpOnly, EncryptionMode::Enabled, false),
    )
    .await;
    let listen_port = leecher.listen_addr().expect("listen addr").port();
    let listen_loopback = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), listen_port);

    let plain_res =
        PeerConnection::connect(listen_loopback, info_hash, *b"-PC0001-LEGACY000002").await;
    assert!(
        plain_res.is_err(),
        "Enabled engine with allow_incoming_legacy=false must reject legacy plaintext peers"
    );

    let mse_conn = PeerConnection::connect_encrypted(
        listen_loopback,
        info_hash,
        *b"-PC0001-MSECLI000002",
        EncryptionMode::Enabled,
    )
    .await
    .expect("Enabled engine with allow_incoming_legacy=false should still accept MSE peers");
    assert!(mse_conn.is_encrypted());
    drop(mse_conn);

    let _ = leecher.send(EngineCommand::Shutdown).await;
    legacy_seeder_task.abort();
    tracker_task.abort();
    let _ = fs::remove_dir_all(&leecher_dir);
}
