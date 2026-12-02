use std::collections::BTreeMap;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bt_core::extension::{
    ExtendedHandshake, EXTENDED_HANDSHAKE_ID, LOCAL_UT_HOLEPUNCH_ID, LOCAL_UT_PEX_ID,
};
use bt_core::{
    sha1, BencodeValue, Bitfield, EncryptionMode, EngineCommand, EngineEvent, EngineSettings,
    InfoHash, Metainfo, PeerMessage, ProxyType, TorrentStatus, TransportMode,
};
use bt_engine::{EngineHandle, TorrentEngine};
use bt_net::{
    bind_tcp_v6_addr, bind_udp_v6_addr, HolepunchErrorCode, HolepunchMessage, PeerConnection,
    UtpMux,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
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

async fn spawn_ipv6_http_tracker(
    peers6: Vec<SocketAddrV6>,
) -> (String, Arc<Mutex<Vec<String>>>, JoinHandle<()>) {
    let listener = bind_tcp_v6_addr(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    let mut compact6 = Vec::with_capacity(peers6.len() * 18);
    for p in peers6 {
        compact6.extend_from_slice(&p.ip().octets());
        compact6.extend_from_slice(&p.port().to_be_bytes());
    }
    let mut dict = BTreeMap::new();
    dict.insert(b"complete".to_vec(), BencodeValue::Int(1));
    dict.insert(b"incomplete".to_vec(), BencodeValue::Int(1));
    dict.insert(b"interval".to_vec(), BencodeValue::Int(300));
    dict.insert(b"peers6".to_vec(), BencodeValue::Bytes(compact6));
    let body = BencodeValue::Dict(dict).encode();
    let seen_requests: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_bg = Arc::clone(&seen_requests);

    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let body = body.clone();
            let seen = Arc::clone(&seen_bg);
            tokio::spawn(async move {
                let mut req = [0u8; 2048];
                if let Ok(n) = stream.read(&mut req).await {
                    let req_str = String::from_utf8_lossy(&req[..n]).into_owned();
                    seen.lock().unwrap().push(req_str);
                }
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
    (format!("http://{addr}/announce"), seen_requests, handle)
}

async fn spawn_ipv4_http_tracker_returning_peers6(
    peers6: Vec<SocketAddrV6>,
) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut compact6 = Vec::with_capacity(peers6.len() * 18);
    for p in peers6 {
        compact6.extend_from_slice(&p.ip().octets());
        compact6.extend_from_slice(&p.port().to_be_bytes());
    }
    let mut dict = BTreeMap::new();
    dict.insert(b"complete".to_vec(), BencodeValue::Int(1));
    dict.insert(b"incomplete".to_vec(), BencodeValue::Int(1));
    dict.insert(b"interval".to_vec(), BencodeValue::Int(300));
    dict.insert(b"peers6".to_vec(), BencodeValue::Bytes(compact6));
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

async fn spawn_ipv4_http_tracker(peers: Vec<SocketAddrV4>) -> (String, JoinHandle<()>) {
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

async fn recv_extended_handshake(conn: &mut PeerConnection) -> ExtendedHandshake {
    timeout(Duration::from_secs(4), async {
        loop {
            match conn.recv().await.expect("recv while waiting for ext hs") {
                PeerMessage::Extended {
                    id: EXTENDED_HANDSHAKE_ID,
                    payload,
                } => return ExtendedHandshake::decode(&payload).expect("valid ext hs"),
                _ => continue,
            }
        }
    })
    .await
    .expect("timed out waiting for BEP 10 extended handshake")
}

async fn recv_holepunch_msg(conn: &mut PeerConnection, expected_ext_id: u8) -> HolepunchMessage {
    timeout(Duration::from_secs(4), async {
        loop {
            match conn.recv().await.expect("recv while waiting for holepunch") {
                PeerMessage::Extended { id, payload } if id == expected_ext_id => {
                    return HolepunchMessage::decode(&payload).expect("valid ut_holepunch frame");
                }
                _ => continue,
            }
        }
    })
    .await
    .expect("timed out waiting for ut_holepunch message")
}

#[tokio::test]
async fn two_dual_stack_engines_download_over_ipv6_tcp_with_mse_rc4_and_bep7_peers6() {
    let seed_dir = unique_temp_dir("ipv6-tcp-seed");
    let leech_dir = unique_temp_dir("ipv6-tcp-leech");

    let seeder = TorrentEngine::spawn(0);
    let leecher = TorrentEngine::spawn(0);

    let seeder_v6 = seeder
        .listen_addr_v6()
        .expect("dual-stack engine must bind IPv6 TCP listener on loopback-capable host");
    assert!(
        leecher.listen_addr_v6().is_some(),
        "leecher must bind IPv6 TCP listener"
    );
    assert!(
        seeder.utp_listen_addr_v6().is_some(),
        "seeder must bind IPv6 uTP listener"
    );

    let mut seed_events = seeder.subscribe_events();
    let mut leech_events = leecher.subscribe_events();
    let settings = EngineSettings {
        enable_upnp: false,
        enable_nat_pmp: false,
        enable_dht: false,
        enable_dht_new_torrents: false,
        enable_lpd: false,
        enable_utp: false,
        transport_mode: TransportMode::TcpOnly,
        encryption_mode: EncryptionMode::Forced,
        allow_incoming_legacy: false,
        max_download_kbps: 0,
        max_upload_kbps: 0,
        limit_local_peer_bandwidth: false,
        ..EngineSettings::default()
    };
    apply_settings(&seeder, &mut seed_events, settings.clone()).await;
    apply_settings(&leecher, &mut leech_events, settings).await;

    let payload: Vec<u8> = (0..(96 * 1024))
        .map(|i| ((i * 29 + 11) % 251) as u8)
        .collect();
    fs::write(seed_dir.join("ipv6-tcp.bin"), &payload).unwrap();

    let seeder_target = SocketAddrV6::new(Ipv6Addr::LOCALHOST, seeder_v6.port(), 0, 0);
    let (tracker_url, seen_reqs, tracker_task) = spawn_ipv6_http_tracker(vec![seeder_target]).await;

    let (torrent_bytes, meta) =
        build_single_file_torrent("ipv6-tcp.bin", &payload, 16 * 1024, &[vec![tracker_url]]);
    let info_hash = meta.info_hash;

    seeder
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes.clone(),
            download_dir: seed_dir.clone(),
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

    leecher
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: leech_dir.clone(),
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

    // Verify exact payload written to disk.
    let downloaded = fs::read(leech_dir.join("ipv6-tcp.bin")).unwrap();
    assert_eq!(downloaded, payload);

    // Verify tracker requests came over IPv6 without discouraged `&ipv4=` / `&ipv6=` params.
    let reqs = seen_reqs.lock().unwrap().clone();
    assert!(!reqs.is_empty(), "IPv6 HTTP tracker must receive announce");
    for req in &reqs {
        assert!(!req.contains("ipv4="), "must not send &ipv4=: {req}");
        assert!(!req.contains("ipv6="), "must not send &ipv6=: {req}");
    }

    // Verify PeerSnapshot formats the connected IPv6 peer cleanly as `[::1]:<port>` over TCP.
    let snap = leecher.current_snapshot();
    let t_snap = snap
        .torrents
        .iter()
        .find(|t| t.info_hash == info_hash)
        .expect("torrent present in snapshot");
    let has_v6_tcp_peer = t_snap
        .peers
        .iter()
        .any(|p| p.addr == seeder_target.to_string() && p.transport == "TCP");
    let mut saw_v6_rc4_log = false;
    while let Ok(ev) = leech_events.try_recv() {
        if let EngineEvent::Log { message, .. } = ev {
            if message.contains(&seeder_target.to_string()) && message.contains("[mse: RC4]") {
                saw_v6_rc4_log = true;
            }
        }
    }
    assert!(
        has_v6_tcp_peer || saw_v6_rc4_log,
        "expected IPv6 TCP MSE RC4 connection to {seeder_target}, peers={:?}",
        t_snap.peers
    );
    assert!(
        saw_v6_rc4_log,
        "expected [mse: RC4] IPv6 TCP connection log"
    );

    tracker_task.abort();
    let _ = fs::remove_dir_all(&seed_dir);
    let _ = fs::remove_dir_all(&leech_dir);
}

#[tokio::test]
async fn two_dual_stack_engines_download_over_ipv6_utp_with_mse_rc4() {
    let seed_dir = unique_temp_dir("ipv6-utp-seed");
    let leech_dir = unique_temp_dir("ipv6-utp-leech");

    let seeder = TorrentEngine::spawn(0);
    let leecher = TorrentEngine::spawn(0);

    let seeder_utp_v6 = seeder
        .utp_listen_addr_v6()
        .expect("dual-stack engine must bind IPv6 uTP listener");
    assert!(
        leecher.utp_listen_addr_v6().is_some(),
        "leecher must bind IPv6 uTP listener"
    );

    let mut seed_events = seeder.subscribe_events();
    let mut leech_events = leecher.subscribe_events();
    let settings = EngineSettings {
        enable_upnp: false,
        enable_nat_pmp: false,
        enable_dht: false,
        enable_dht_new_torrents: false,
        enable_lpd: false,
        enable_utp: true,
        transport_mode: TransportMode::UtpOnly,
        encryption_mode: EncryptionMode::Forced,
        allow_incoming_legacy: false,
        max_download_kbps: 0,
        max_upload_kbps: 0,
        limit_local_peer_bandwidth: false,
        ..EngineSettings::default()
    };
    apply_settings(&seeder, &mut seed_events, settings.clone()).await;
    apply_settings(&leecher, &mut leech_events, settings).await;

    let payload: Vec<u8> = (0..(64 * 1024))
        .map(|i| ((i * 41 + 3) % 251) as u8)
        .collect();
    fs::write(seed_dir.join("ipv6-utp.bin"), &payload).unwrap();

    let seeder_target = SocketAddrV6::new(Ipv6Addr::LOCALHOST, seeder_utp_v6.port(), 0, 0);
    let (tracker_url, _seen_reqs, tracker_task) =
        spawn_ipv6_http_tracker(vec![seeder_target]).await;

    let (torrent_bytes, meta) =
        build_single_file_torrent("ipv6-utp.bin", &payload, 16 * 1024, &[vec![tracker_url]]);
    let info_hash = meta.info_hash;

    seeder
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes.clone(),
            download_dir: seed_dir.clone(),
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

    leecher
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: leech_dir.clone(),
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

    let downloaded = fs::read(leech_dir.join("ipv6-utp.bin")).unwrap();
    assert_eq!(downloaded, payload);

    let mut saw_v6_utp_rc4 = false;
    while let Ok(ev) = leech_events.try_recv() {
        if let EngineEvent::Log { message, .. } = ev {
            if message.contains("[utp]")
                && message.contains(&seeder_target.to_string())
                && message.contains("[mse: RC4]")
            {
                saw_v6_utp_rc4 = true;
            }
        }
    }
    assert!(
        saw_v6_utp_rc4,
        "expected IPv6 uTP + MSE RC4 connection log for {seeder_target}"
    );

    tracker_task.abort();
    let _ = fs::remove_dir_all(&seed_dir);
    let _ = fs::remove_dir_all(&leech_dir);
}

#[tokio::test]
async fn bep55_ipv6_holepunch_relays_24_byte_frames_and_connects_ipv6_utp() {
    let dir = unique_temp_dir("ipv6-hp-introducer");
    let payload: Vec<u8> = (0..(32 * 1024))
        .map(|i| ((i * 19 + 5) % 251) as u8)
        .collect();
    let (torrent_bytes, meta) = build_single_file_torrent(
        "ipv6-hp.bin",
        &payload,
        16 * 1024,
        &[vec!["http://[::1]:1/announce".to_owned()]],
    );
    let info_hash = meta.info_hash;
    fs::write(dir.join("ipv6-hp.bin"), &payload).unwrap();

    let introducer = TorrentEngine::spawn(0);
    let mut events = introducer.subscribe_events();
    apply_settings(
        &introducer,
        &mut events,
        EngineSettings {
            enable_upnp: false,
            enable_nat_pmp: false,
            enable_dht: false,
            enable_dht_new_torrents: false,
            enable_lpd: false,
            enable_utp: true,
            transport_mode: TransportMode::PreferUtp,
            encryption_mode: EncryptionMode::Disabled,
            ..EngineSettings::default()
        },
    )
    .await;

    let intro_v6_utp_port = introducer
        .utp_listen_addr_v6()
        .expect("introducer must bind IPv6 uTP")
        .port();
    let intro_v6_utp = SocketAddr::V6(SocketAddrV6::new(
        Ipv6Addr::LOCALHOST,
        intro_v6_utp_port,
        0,
        0,
    ));

    introducer
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: dir.clone(),
        })
        .await
        .unwrap();
    wait_for_status(
        &introducer,
        info_hash,
        TorrentStatus::Seeding,
        Duration::from_secs(5),
    )
    .await;

    // Bind two IPv6 uTP endpoints (Peer A and Peer B) and connect both to the introducer over IPv6 uTP.
    let udp_a =
        Arc::new(bind_udp_v6_addr(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0)).unwrap());
    let (mux_a, _accept_a) = UtpMux::from_dual_sockets(None, Some(udp_a), None, None).unwrap();
    let addr_a = mux_a.local_addr();
    assert!(addr_a.is_ipv6());

    let udp_b =
        Arc::new(bind_udp_v6_addr(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0)).unwrap());
    let (mux_b, mut accept_b) = UtpMux::from_dual_sockets(None, Some(udp_b), None, None).unwrap();
    let addr_b = mux_b.local_addr();
    assert!(addr_b.is_ipv6());

    let mut conn_a = PeerConnection::connect_utp(
        &mux_a,
        intro_v6_utp,
        info_hash,
        *b"-PC0001-IPV6HPA00001",
        Duration::from_secs(3),
    )
    .await
    .expect("Peer A connects to introducer over IPv6 uTP");
    let mut conn_b = PeerConnection::connect_utp(
        &mux_b,
        intro_v6_utp,
        info_hash,
        *b"-PC0001-IPV6HPB00002",
        Duration::from_secs(3),
    )
    .await
    .expect("Peer B connects to introducer over IPv6 uTP");

    let hs_a = recv_extended_handshake(&mut conn_a).await;
    let hs_b = recv_extended_handshake(&mut conn_b).await;
    let intro_hp_id_a = hs_a
        .ut_holepunch
        .expect("introducer must advertise ut_holepunch over IPv6");
    let intro_hp_id_b = hs_b
        .ut_holepunch
        .expect("introducer must advertise ut_holepunch over IPv6");

    let peer_ext_hs = ExtendedHandshake {
        client: Some("PeerCraft-IPv6-HP-Test".to_owned()),
        ut_metadata: None,
        ut_pex: Some(LOCAL_UT_PEX_ID),
        ut_holepunch: Some(LOCAL_UT_HOLEPUNCH_ID),
        metadata_size: None,
        yourip: None,
    };
    conn_a
        .send(&PeerMessage::Extended {
            id: EXTENDED_HANDSHAKE_ID,
            payload: peer_ext_hs.encode(),
        })
        .await
        .unwrap();
    conn_b
        .send(&PeerMessage::Extended {
            id: EXTENDED_HANDSHAKE_ID,
            payload: peer_ext_hs.encode(),
        })
        .await
        .unwrap();
    // Brief yield so introducer processes both extended handshakes.
    tokio::time::sleep(Duration::from_millis(80)).await;

    // 1. Self-rendezvous over IPv6 must return 24-byte `NoSelf` error.
    let self_frame = HolepunchMessage::Rendezvous(addr_a).encode();
    assert_eq!(self_frame.len(), 24, "IPv6 BEP 55 frame must be 24 bytes");
    conn_a
        .send(&PeerMessage::Extended {
            id: intro_hp_id_a,
            payload: self_frame,
        })
        .await
        .unwrap();
    let err_reply = recv_holepunch_msg(&mut conn_a, LOCAL_UT_HOLEPUNCH_ID).await;
    assert_eq!(
        err_reply,
        HolepunchMessage::Error {
            addr: addr_a,
            code: HolepunchErrorCode::NoSelf,
        }
    );

    // 2. Peer A sends 24-byte Rendezvous(addr_b); introducer relays Connect to both A and B.
    let rdv_frame = HolepunchMessage::Rendezvous(addr_b).encode();
    assert_eq!(rdv_frame.len(), 24);
    conn_a
        .send(&PeerMessage::Extended {
            id: intro_hp_id_a,
            payload: rdv_frame,
        })
        .await
        .unwrap();
    let connect_a = recv_holepunch_msg(&mut conn_a, LOCAL_UT_HOLEPUNCH_ID).await;
    let connect_b = recv_holepunch_msg(&mut conn_b, LOCAL_UT_HOLEPUNCH_ID).await;
    assert_eq!(connect_a, HolepunchMessage::Connect(addr_b));
    assert_eq!(connect_b, HolepunchMessage::Connect(addr_a));

    // 3. Peer A dials Peer B directly over IPv6 uTP using the relayed address!
    let _ = intro_hp_id_b;
    let (res_a, res_b) = tokio::join!(
        timeout(
            Duration::from_secs(3),
            mux_a.connect(addr_b, Duration::from_secs(3))
        ),
        timeout(Duration::from_secs(3), accept_b.recv()),
    );
    let mut stream_a = res_a
        .expect("IPv6 uTP connect timeout")
        .expect("IPv6 uTP connect");
    let mut stream_b = res_b
        .expect("IPv6 uTP accept timeout")
        .expect("IPv6 uTP accept");
    assert_eq!(stream_b.peer_addr(), addr_a);
    stream_a.write_all(b"bep55-v6-ok").await.unwrap();
    let mut buf = [0u8; 11];
    timeout(Duration::from_secs(2), stream_b.read_exact(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&buf, b"bep55-v6-ok");

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ipv4_only_fallback_engine_operates_cleanly_without_ipv6_listeners() {
    let seed_dir = unique_temp_dir("ipv4-fallback-seed");
    let leech_dir = unique_temp_dir("ipv4-fallback-leech");

    let seeder = TorrentEngine::spawn_ipv4_only(0);
    let leecher = TorrentEngine::spawn_ipv4_only(0);

    assert!(seeder.listen_addr().is_some());
    assert!(seeder.utp_listen_addr().is_some());
    assert!(seeder.listen_addr_v6().is_none());
    assert!(seeder.utp_listen_addr_v6().is_none());
    assert!(leecher.listen_addr_v6().is_none());
    assert!(leecher.utp_listen_addr_v6().is_none());

    let mut seed_events = seeder.subscribe_events();
    let mut leech_events = leecher.subscribe_events();
    let settings = EngineSettings {
        enable_upnp: false,
        enable_nat_pmp: false,
        enable_dht: false,
        enable_dht_new_torrents: false,
        enable_lpd: false,
        enable_utp: true,
        transport_mode: TransportMode::PreferUtp,
        encryption_mode: EncryptionMode::Disabled,
        ..EngineSettings::default()
    };
    apply_settings(&seeder, &mut seed_events, settings.clone()).await;
    apply_settings(&leecher, &mut leech_events, settings).await;

    let payload: Vec<u8> = (0..(48 * 1024))
        .map(|i| ((i * 7 + 13) % 251) as u8)
        .collect();
    fs::write(seed_dir.join("v4-only.bin"), &payload).unwrap();

    let seeder_port = seeder.listen_addr().unwrap().port();
    let (tracker_url, tracker_task) =
        spawn_ipv4_http_tracker(vec![SocketAddrV4::new(Ipv4Addr::LOCALHOST, seeder_port)]).await;

    let (torrent_bytes, meta) =
        build_single_file_torrent("v4-only.bin", &payload, 16 * 1024, &[vec![tracker_url]]);
    let info_hash = meta.info_hash;

    seeder
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes.clone(),
            download_dir: seed_dir.clone(),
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

    leecher
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: leech_dir.clone(),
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

    let downloaded = fs::read(leech_dir.join("v4-only.bin")).unwrap();
    assert_eq!(downloaded, payload);

    tracker_task.abort();
    let _ = fs::remove_dir_all(&seed_dir);
    let _ = fs::remove_dir_all(&leech_dir);
}

#[tokio::test]
async fn proxy_suppresses_ipv6_udp_and_routes_ipv6_peer_via_socks5_atyp_0x04() {
    let leech_dir = unique_temp_dir("ipv6-proxy-leech");
    let payload: Vec<u8> = (0..(32 * 1024))
        .map(|i| ((i * 37 + 9) % 251) as u8)
        .collect();
    let piece_len = 16 * 1024;

    // 1. Bind an IPv6 TCP seeder on `[::1]:0`.
    let seeder_listener =
        bind_tcp_v6_addr(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0)).unwrap();
    let seeder_addr = seeder_listener.local_addr().unwrap();
    let seeder_v6 = match seeder_addr {
        SocketAddr::V6(v6) => v6,
        SocketAddr::V4(_) => unreachable!(),
    };

    // 2. Bind an IPv6 UDP canary socket (must receive ZERO packets while proxy is active).
    let udp_canary = bind_udp_v6_addr(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0)).unwrap();
    let udp_canary_addr = udp_canary.local_addr().unwrap();
    let udp_leaks = Arc::new(AtomicUsize::new(0));
    let udp_leaks_bg = Arc::clone(&udp_leaks);
    let canary_task = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        while udp_canary.recv_from(&mut buf).await.is_ok() {
            udp_leaks_bg.fetch_add(1, Ordering::Relaxed);
        }
    });

    // 3. Spawn HTTP tracker returning the IPv6 seeder in `peers6`, plus the UDP IPv6 canary tracker.
    let (http_tracker_url, tracker_task) =
        spawn_ipv4_http_tracker_returning_peers6(vec![seeder_v6]).await;
    let udp_tracker_url = format!("udp://{udp_canary_addr}/announce");

    let (torrent_bytes, meta) = build_single_file_torrent(
        "proxied-v6.bin",
        &payload,
        piece_len,
        &[vec![udp_tracker_url, http_tracker_url]],
    );
    let info_hash = meta.info_hash;

    // Spawn the IPv6 seeder loop.
    let payload_seed = payload.clone();
    let seeder_task = tokio::spawn(async move {
        let num_pieces = payload_seed.len().div_ceil(piece_len);
        loop {
            let Ok((stream, _)) = seeder_listener.accept().await else {
                break;
            };
            let data = payload_seed.clone();
            tokio::spawn(async move {
                let Ok((mut conn, _)) = PeerConnection::accept_with_policy(
                    stream,
                    &[info_hash],
                    EncryptionMode::Disabled,
                    true,
                    *b"-PC0001-V6PROXYSEED1",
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
                        let end = (start + length as usize).min(data.len());
                        if conn
                            .send(&PeerMessage::Piece {
                                index,
                                begin,
                                block: data[start..end].to_vec(),
                            })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                }
            });
        }
    });

    // 4. Spawn a minimal SOCKS5 proxy on 127.0.0.1:0 that records ATYP values and forwards IPv4/IPv6.
    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy_listener.local_addr().unwrap();
    let seen_atyps: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_atyps_bg = Arc::clone(&seen_atyps);
    let proxy_task = tokio::spawn(async move {
        loop {
            let Ok((mut client, _)) = proxy_listener.accept().await else {
                break;
            };
            let atyps = Arc::clone(&seen_atyps_bg);
            tokio::spawn(async move {
                let mut hdr = [0u8; 2];
                if client.read_exact(&mut hdr).await.is_err() {
                    return;
                }
                let mut methods = vec![0u8; hdr[1] as usize];
                if client.read_exact(&mut methods).await.is_err() {
                    return;
                }
                if client.write_all(&[0x05, 0x00]).await.is_err() {
                    return;
                }
                let mut req_hdr = [0u8; 4];
                if client.read_exact(&mut req_hdr).await.is_err() {
                    return;
                }
                let atyp = req_hdr[3];
                atyps.lock().unwrap().push(atyp);
                let target: SocketAddr = match atyp {
                    0x01 => {
                        let mut b = [0u8; 6];
                        if client.read_exact(&mut b).await.is_err() {
                            return;
                        }
                        SocketAddr::new(
                            IpAddr::V4(Ipv4Addr::new(b[0], b[1], b[2], b[3])),
                            u16::from_be_bytes([b[4], b[5]]),
                        )
                    }
                    0x04 => {
                        let mut b = [0u8; 18];
                        if client.read_exact(&mut b).await.is_err() {
                            return;
                        }
                        let mut octets = [0u8; 16];
                        octets.copy_from_slice(&b[..16]);
                        SocketAddr::new(
                            IpAddr::V6(Ipv6Addr::from(octets)),
                            u16::from_be_bytes([b[16], b[17]]),
                        )
                    }
                    0x03 => {
                        let mut len = [0u8; 1];
                        if client.read_exact(&mut len).await.is_err() {
                            return;
                        }
                        let mut host = vec![0u8; len[0] as usize];
                        if client.read_exact(&mut host).await.is_err() {
                            return;
                        }
                        let mut port = [0u8; 2];
                        if client.read_exact(&mut port).await.is_err() {
                            return;
                        }
                        let host_s = String::from_utf8_lossy(&host);
                        let p = u16::from_be_bytes(port);
                        let Ok(mut addrs) = tokio::net::lookup_host((host_s.as_ref(), p)).await
                        else {
                            return;
                        };
                        let Some(first) = addrs.next() else {
                            return;
                        };
                        first
                    }
                    _ => return,
                };
                let Ok(mut upstream) = TcpStream::connect(target).await else {
                    return;
                };
                let reply = [0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0];
                if client.write_all(&reply).await.is_err() {
                    return;
                }
                let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
            });
        }
    });

    // 5. Run dual-stack engine with SOCKS5 proxy active.
    let leecher = TorrentEngine::spawn(0);
    let mut events = leecher.subscribe_events();
    apply_settings(
        &leecher,
        &mut events,
        EngineSettings {
            enable_upnp: false,
            enable_nat_pmp: false,
            enable_dht: true,
            enable_dht_new_torrents: true,
            enable_lpd: true,
            enable_utp: true,
            enable_udp_trackers: true,
            transport_mode: TransportMode::PreferUtp,
            encryption_mode: EncryptionMode::Disabled,
            proxy_type: ProxyType::Socks5,
            proxy_host: "127.0.0.1".to_owned(),
            proxy_port: proxy_addr.port(),
            proxy_auth: false,
            ..EngineSettings::default()
        },
    )
    .await;

    leecher
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: leech_dir.clone(),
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

    let downloaded = fs::read(leech_dir.join("proxied-v6.bin")).unwrap();
    assert_eq!(downloaded, payload);

    assert_eq!(
        udp_leaks.load(Ordering::Relaxed),
        0,
        "proxy must suppress direct IPv6 UDP tracker traffic"
    );
    let atyps = seen_atyps.lock().unwrap().clone();
    assert!(
        atyps.contains(&0x04),
        "SOCKS5 proxy must receive ATYP=0x04 for IPv6 peer target; saw {atyps:?}"
    );

    proxy_task.abort();
    seeder_task.abort();
    tracker_task.abort();
    canary_task.abort();
    let _ = fs::remove_dir_all(&leech_dir);
}
