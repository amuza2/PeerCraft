use std::collections::BTreeMap;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bt_core::extension::{
    ExtendedHandshake, PexMessage, EXTENDED_HANDSHAKE_ID, LOCAL_UT_HOLEPUNCH_ID, LOCAL_UT_PEX_ID,
};
use bt_core::{
    sha1, BencodeValue, EngineCommand, EngineEvent, EngineSettings, InfoHash, Metainfo,
    PeerMessage, TorrentStatus, TransportMode,
};
use bt_engine::{EngineHandle, TorrentEngine};
use bt_net::{HolepunchErrorCode, HolepunchMessage, PeerConnection, PeerStream, UtpMux};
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

fn utp_test_settings(mode: TransportMode) -> EngineSettings {
    EngineSettings {
        enable_upnp: false,
        enable_nat_pmp: false,
        enable_dht: false,
        enable_dht_new_torrents: false,
        enable_lpd: false,
        enable_utp: mode != TransportMode::TcpOnly,
        transport_mode: mode,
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
    private: bool,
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
    if private {
        info.insert(b"private".to_vec(), BencodeValue::Int(1));
    }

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
async fn introducer_engine_relays_rendezvous_and_returns_bep55_errors() {
    let dir = unique_temp_dir("hp-introducer");
    let payload: Vec<u8> = (0..(32 * 1024))
        .map(|i| ((i * 13 + 7) % 251) as u8)
        .collect();
    let (torrent_bytes, meta) = build_single_file_torrent(
        "hp-relay.bin",
        &payload,
        16 * 1024,
        "http://127.0.0.1:1/announce",
        false,
    );
    let info_hash = meta.info_hash;

    let introducer = TorrentEngine::spawn(0);
    let mut events = introducer.subscribe_events();
    apply_settings(
        &introducer,
        &mut events,
        utp_test_settings(TransportMode::PreferUtp),
    )
    .await;

    let intro_utp_port = introducer
        .utp_listen_addr()
        .expect("introducer uTP bound")
        .port();
    let intro_utp = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), intro_utp_port);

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
        TorrentStatus::Downloading,
        Duration::from_secs(4),
    )
    .await;

    // Bind 3 separate localhost uTP nodes: Initiator (A), Target (B), and NoSupport (C).
    let (mux_a, mut accept_a) = UtpMux::bind("127.0.0.1:0").await.unwrap();
    let (mux_b, mut accept_b) = UtpMux::bind("127.0.0.1:0").await.unwrap();
    let (mux_c, _accept_c) = UtpMux::bind("127.0.0.1:0").await.unwrap();
    let addr_a = mux_a.local_addr();
    let addr_b = mux_b.local_addr();
    let addr_c = mux_c.local_addr();

    let mut conn_a = PeerConnection::connect_utp(
        &mux_a,
        intro_utp,
        info_hash,
        *b"-PC0200-INITIATOR001",
        Duration::from_secs(3),
    )
    .await
    .unwrap();
    let mut conn_b = PeerConnection::connect_utp(
        &mux_b,
        intro_utp,
        info_hash,
        *b"-PC0200-TARGET000001",
        Duration::from_secs(3),
    )
    .await
    .unwrap();
    let mut conn_c = PeerConnection::connect_utp(
        &mux_c,
        intro_utp,
        info_hash,
        *b"-PC0200-NOSUPPORT001",
        Duration::from_secs(3),
    )
    .await
    .unwrap();

    // Verify Introducer advertises ut_holepunch on public torrent with uTP enabled.
    let intro_hs_a = recv_extended_handshake(&mut conn_a).await;
    let intro_hs_b = recv_extended_handshake(&mut conn_b).await;
    let _intro_hs_c = recv_extended_handshake(&mut conn_c).await;
    let intro_hp_id = intro_hs_a
        .ut_holepunch
        .expect("introducer must advertise ut_holepunch");
    assert_eq!(intro_hp_id, LOCAL_UT_HOLEPUNCH_ID);
    assert_eq!(intro_hs_b.ut_holepunch, Some(LOCAL_UT_HOLEPUNCH_ID));

    // Peer A and Peer B advertise custom remote ut_holepunch IDs (11 and 12); Peer C omits it.
    const PEER_A_HP_ID: u8 = 11;
    const PEER_B_HP_ID: u8 = 12;
    conn_a
        .send(&PeerMessage::Extended {
            id: EXTENDED_HANDSHAKE_ID,
            payload: ExtendedHandshake {
                ut_metadata: Some(1),
                ut_pex: Some(2),
                ut_holepunch: Some(PEER_A_HP_ID),
                metadata_size: None,
                client: Some("Initiator/1.0".to_owned()),
                yourip: None,
            }
            .encode(),
        })
        .await
        .unwrap();
    conn_b
        .send(&PeerMessage::Extended {
            id: EXTENDED_HANDSHAKE_ID,
            payload: ExtendedHandshake {
                ut_metadata: Some(1),
                ut_pex: Some(2),
                ut_holepunch: Some(PEER_B_HP_ID),
                metadata_size: None,
                client: Some("Target/1.0".to_owned()),
                yourip: None,
            }
            .encode(),
        })
        .await
        .unwrap();
    conn_c
        .send(&PeerMessage::Extended {
            id: EXTENDED_HANDSHAKE_ID,
            payload: ExtendedHandshake {
                ut_metadata: Some(1),
                ut_pex: None,
                ut_holepunch: None,
                metadata_size: None,
                client: Some("NoSupport/1.0".to_owned()),
                yourip: None,
            }
            .encode(),
        })
        .await
        .unwrap();

    // Give Introducer a brief moment to process all 3 extended handshakes.
    tokio::time::sleep(Duration::from_millis(80)).await;

    // 1. NoSelf: Initiator asks to rendezvous with itself.
    conn_a
        .send(&PeerMessage::Extended {
            id: intro_hp_id,
            payload: HolepunchMessage::Rendezvous(addr_a).encode(),
        })
        .await
        .unwrap();
    assert_eq!(
        recv_holepunch_msg(&mut conn_a, PEER_A_HP_ID).await,
        HolepunchMessage::Error {
            addr: addr_a,
            code: HolepunchErrorCode::NoSelf,
        }
    );

    // 2. NoSuchPeer: Initiator asks for an unknown endpoint.
    let unknown_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 99)), 55555);
    conn_a
        .send(&PeerMessage::Extended {
            id: intro_hp_id,
            payload: HolepunchMessage::Rendezvous(unknown_addr).encode(),
        })
        .await
        .unwrap();
    assert_eq!(
        recv_holepunch_msg(&mut conn_a, PEER_A_HP_ID).await,
        HolepunchMessage::Error {
            addr: unknown_addr,
            code: HolepunchErrorCode::NoSuchPeer,
        }
    );

    // 3. NoSupport: Peer C is connected to Introducer but did not advertise ut_holepunch.
    conn_a
        .send(&PeerMessage::Extended {
            id: intro_hp_id,
            payload: HolepunchMessage::Rendezvous(addr_c).encode(),
        })
        .await
        .unwrap();
    assert_eq!(
        recv_holepunch_msg(&mut conn_a, PEER_A_HP_ID).await,
        HolepunchMessage::Error {
            addr: addr_c,
            code: HolepunchErrorCode::NoSupport,
        }
    );

    // 4. NotConnected: Drop Peer C so UtpStream sends ST_FIN, then wait for Introducer to unregister it.
    drop(conn_c);
    let mut snap_rx = introducer.snapshots();
    timeout(Duration::from_secs(3), async {
        loop {
            let count = snap_rx
                .borrow()
                .torrents
                .iter()
                .find(|t| t.info_hash == info_hash)
                .map_or(0, |t| t.peers.len());
            if count <= 2 {
                break;
            }
            if snap_rx.changed().await.is_err() {
                break;
            }
        }
    })
    .await
    .expect("introducer should observe Peer C disconnect");
    mux_c.shutdown();

    conn_a
        .send(&PeerMessage::Extended {
            id: intro_hp_id,
            payload: HolepunchMessage::Rendezvous(addr_c).encode(),
        })
        .await
        .unwrap();
    assert_eq!(
        recv_holepunch_msg(&mut conn_a, PEER_A_HP_ID).await,
        HolepunchMessage::Error {
            addr: addr_c,
            code: HolepunchErrorCode::NotConnected,
        }
    );

    // 5. Valid Rendezvous(Peer B) -> Introducer sends Connect(B) to A and Connect(A) to B.
    conn_a
        .send(&PeerMessage::Extended {
            id: intro_hp_id,
            payload: HolepunchMessage::Rendezvous(addr_b).encode(),
        })
        .await
        .unwrap();

    let (msg_for_a, msg_for_b) = tokio::join!(
        recv_holepunch_msg(&mut conn_a, PEER_A_HP_ID),
        recv_holepunch_msg(&mut conn_b, PEER_B_HP_ID),
    );
    assert_eq!(msg_for_a, HolepunchMessage::Connect(addr_b));
    assert_eq!(msg_for_b, HolepunchMessage::Connect(addr_a));

    // 6. Both Initiator and Target trigger simultaneous outbound uTP connects and complete handshake.
    let accept_task_b = tokio::spawn(async move {
        let stream = timeout(Duration::from_secs(3), accept_b.recv())
            .await
            .expect("target accept timeout")
            .expect("target accepted uTP stream");
        PeerConnection::accept_stream(PeerStream::Utp(stream), info_hash, *b"-PC0200-TARGET000001")
            .await
            .expect("target uTP BEP 3 handshake")
    });
    let accept_task_a = tokio::spawn(async move {
        let stream = timeout(Duration::from_secs(3), accept_a.recv())
            .await
            .expect("initiator accept timeout")
            .expect("initiator accepted uTP stream");
        PeerConnection::accept_stream(PeerStream::Utp(stream), info_hash, *b"-PC0200-INITIATOR001")
            .await
            .expect("initiator uTP BEP 3 handshake")
    });

    let (direct_ab, direct_ba) = tokio::join!(
        PeerConnection::connect_utp(
            &mux_a,
            addr_b,
            info_hash,
            *b"-PC0200-INITIATOR001",
            Duration::from_secs(3),
        ),
        PeerConnection::connect_utp(
            &mux_b,
            addr_a,
            info_hash,
            *b"-PC0200-TARGET000001",
            Duration::from_secs(3),
        ),
    );
    let direct_ab = direct_ab.expect("A->B uTP holepunch dial succeeded");
    let direct_ba = direct_ba.expect("B->A uTP holepunch dial succeeded");
    assert_eq!(direct_ab.transport_kind(), "uTP");
    assert_eq!(direct_ba.transport_kind(), "uTP");
    assert_eq!(direct_ab.remote_peer_id(), b"-PC0200-TARGET000001");
    assert_eq!(direct_ba.remote_peer_id(), b"-PC0200-INITIATOR001");
    let _ = accept_task_b.await.unwrap();
    let _ = accept_task_a.await.unwrap();

    drop(conn_a);
    drop(conn_b);
    mux_a.shutdown();
    mux_b.shutdown();
    let _ = introducer.send(EngineCommand::Shutdown).await;
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn initiator_and_target_engines_complete_utp_download_via_holepunch() {
    let target_dir = unique_temp_dir("hp-target");
    let init_dir = unique_temp_dir("hp-init");
    let payload: Vec<u8> = (0..(64 * 1024))
        .map(|i| ((i * 29 + 11) % 251) as u8)
        .collect();
    fs::write(target_dir.join("holepunch-data.bin"), &payload).unwrap();

    // Node 2 (Introducer): localhost uTP peer that accepts Initiator and Target over uTP.
    let (intro_mux, mut intro_accept) = UtpMux::bind("127.0.0.1:0").await.unwrap();
    let intro_addr = match intro_mux.local_addr() {
        SocketAddr::V4(v4) => v4,
        SocketAddr::V6(_) => unreachable!(),
    };

    // Tracker returns ONLY Introducer's uTP endpoint (Initiator never sees Target from tracker!).
    let (tracker_url, tracker_task) = spawn_http_tracker(vec![intro_addr]).await;
    let (torrent_bytes, meta) = build_single_file_torrent(
        "holepunch-data.bin",
        &payload,
        16 * 1024,
        &tracker_url,
        false,
    );
    let info_hash = meta.info_hash;

    // Node 3 (Target): real EngineHandle seeding 100% of the file in UtpOnly mode.
    let target = TorrentEngine::spawn(0);
    let mut target_events = target.subscribe_events();
    apply_settings(
        &target,
        &mut target_events,
        utp_test_settings(TransportMode::UtpOnly),
    )
    .await;
    let target_utp = SocketAddr::new(
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        target.utp_listen_addr().expect("target uTP bound").port(),
    );
    target
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes.clone(),
            download_dir: target_dir.clone(),
        })
        .await
        .unwrap();
    wait_for_status(
        &target,
        info_hash,
        TorrentStatus::Seeding,
        Duration::from_secs(5),
    )
    .await;

    // Node 1 (Initiator): real EngineHandle downloading 0% -> 100% in UtpOnly mode.
    let initiator = TorrentEngine::spawn(0);
    let mut init_events = initiator.subscribe_events();
    apply_settings(
        &initiator,
        &mut init_events,
        utp_test_settings(TransportMode::UtpOnly),
    )
    .await;
    let init_utp = SocketAddr::new(
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        initiator
            .utp_listen_addr()
            .expect("initiator uTP bound")
            .port(),
    );
    initiator
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: init_dir.clone(),
        })
        .await
        .unwrap();

    // Introducer accepts both Target and Initiator over uTP.
    let mut conn_target: Option<(PeerConnection, u8)> = None;
    let mut conn_init: Option<(PeerConnection, u8)> = None;
    const INTRO_HP_ID: u8 = 9;
    const INTRO_PEX_ID: u8 = 8;

    timeout(Duration::from_secs(6), async {
        while conn_target.is_none() || conn_init.is_none() {
            let stream = intro_accept.recv().await.expect("introducer accepted uTP");
            let mut conn = PeerConnection::accept_stream(
                PeerStream::Utp(stream),
                info_hash,
                *b"-PC0200-INTRODUC0001",
            )
            .await
            .expect("introducer uTP handshake");
            let remote = conn.remote_addr();
            conn.send(&PeerMessage::Extended {
                id: EXTENDED_HANDSHAKE_ID,
                payload: ExtendedHandshake {
                    ut_metadata: Some(1),
                    ut_pex: Some(INTRO_PEX_ID),
                    ut_holepunch: Some(INTRO_HP_ID),
                    metadata_size: None,
                    client: Some("Introducer/1.0".to_owned()),
                    yourip: None,
                }
                .encode(),
            })
            .await
            .unwrap();
            let hs = recv_extended_handshake(&mut conn).await;
            let hp_id = hs
                .ut_holepunch
                .expect("both engines must advertise ut_holepunch");
            assert_eq!(hp_id, LOCAL_UT_HOLEPUNCH_ID);
            if remote == target_utp {
                conn_target = Some((conn, hp_id));
            } else if remote == init_utp {
                conn_init = Some((conn, hp_id));
            }
        }
    })
    .await
    .expect("both Initiator and Target should connect to Introducer via uTP");

    let (mut init_conn, init_hp_id) = conn_init.unwrap();
    let (mut target_conn, target_hp_id) = conn_target.unwrap();

    // Verify PEX from a ut_holepunch-capable introducer triggers rate-limited Rendezvous.
    let pex_peer_1 = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 77), 51413);
    let pex_peer_2 = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 77), 51414);
    init_conn
        .send(&PeerMessage::Extended {
            id: LOCAL_UT_PEX_ID,
            payload: PexMessage {
                added: vec![pex_peer_1, pex_peer_2],
                added_flags: vec![0, 0],
                added6: Vec::new(),
                added6_flags: Vec::new(),
                dropped: Vec::new(),
                dropped6: Vec::new(),
            }
            .encode(),
        })
        .await
        .unwrap();
    assert_eq!(
        recv_holepunch_msg(&mut init_conn, INTRO_HP_ID).await,
        HolepunchMessage::Rendezvous(SocketAddr::V4(pex_peer_1))
    );
    // Second peer on the same IP must be rate-limited (no immediate second Rendezvous).
    let second = timeout(Duration::from_millis(250), async {
        loop {
            match init_conn.recv().await {
                Ok(PeerMessage::Extended {
                    id: INTRO_HP_ID,
                    payload,
                }) => return Some(HolepunchMessage::decode(&payload).unwrap()),
                Ok(_) => continue,
                Err(_) => return None,
            }
        }
    })
    .await;
    assert!(
        second.is_err(),
        "second Rendezvous for same target IP should be rate-limited, got {second:?}"
    );

    // Introducer sends mutual Connect messages -> Initiator & Target hole-punch via uTP!
    target_conn
        .send(&PeerMessage::Extended {
            id: target_hp_id,
            payload: HolepunchMessage::Connect(init_utp).encode(),
        })
        .await
        .unwrap();
    init_conn
        .send(&PeerMessage::Extended {
            id: init_hp_id,
            payload: HolepunchMessage::Connect(target_utp).encode(),
        })
        .await
        .unwrap();

    // Initiator must connect to Target over uTP and finish downloading all 64 KiB!
    wait_for_status(
        &initiator,
        info_hash,
        TorrentStatus::Seeding,
        Duration::from_secs(10),
    )
    .await;

    let downloaded = fs::read(init_dir.join("holepunch-data.bin")).unwrap();
    assert_eq!(downloaded, payload, "hole-punched uTP download must match");

    // Verify [holepunch] event was logged on Initiator.
    let mut saw_hp_log = false;
    while let Ok(ev) = init_events.try_recv() {
        if let EngineEvent::Log { message, .. } = ev {
            if message.contains("[holepunch]") {
                saw_hp_log = true;
            }
        }
    }
    assert!(saw_hp_log, "expected [holepunch] event in Initiator logs");

    drop(init_conn);
    drop(target_conn);
    intro_mux.shutdown();
    tracker_task.abort();
    let _ = initiator.send(EngineCommand::Shutdown).await;
    let _ = target.send(EngineCommand::Shutdown).await;
    let _ = fs::remove_dir_all(&target_dir);
    let _ = fs::remove_dir_all(&init_dir);
}

#[tokio::test]
async fn private_torrent_and_tcp_only_never_advertise_relay_or_initiate_holepunch() {
    let dir = unique_temp_dir("hp-private");
    let payload: Vec<u8> = (0..(32 * 1024))
        .map(|i| ((i * 5 + 3) % 251) as u8)
        .collect();
    let (priv_bytes, priv_meta) = build_single_file_torrent(
        "private.bin",
        &payload,
        16 * 1024,
        "http://127.0.0.1:1/announce",
        true,
    );
    let priv_hash = priv_meta.info_hash;

    let (pub_bytes, pub_meta) = build_single_file_torrent(
        "public.bin",
        &payload,
        16 * 1024,
        "http://127.0.0.1:1/announce",
        false,
    );
    let pub_hash = pub_meta.info_hash;

    // 1. Private torrent with PreferUtp must NEVER advertise, relay, or initiate ut_holepunch.
    let engine = TorrentEngine::spawn(0);
    let mut events = engine.subscribe_events();
    apply_settings(
        &engine,
        &mut events,
        utp_test_settings(TransportMode::PreferUtp),
    )
    .await;
    let engine_utp = SocketAddr::new(
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        engine.utp_listen_addr().expect("uTP bound").port(),
    );

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: priv_bytes,
            download_dir: dir.clone(),
        })
        .await
        .unwrap();
    wait_for_status(
        &engine,
        priv_hash,
        TorrentStatus::Downloading,
        Duration::from_secs(4),
    )
    .await;

    let (mux_a, _accept_a) = UtpMux::bind("127.0.0.1:0").await.unwrap();
    let (mux_target, mut accept_target) = UtpMux::bind("127.0.0.1:0").await.unwrap();
    let target_addr = mux_target.local_addr();

    let mut conn_a = PeerConnection::connect_utp(
        &mux_a,
        engine_utp,
        priv_hash,
        *b"-PC0200-PRIVTEST0001",
        Duration::from_secs(3),
    )
    .await
    .unwrap();
    let hs = recv_extended_handshake(&mut conn_a).await;
    assert_eq!(
        hs.ut_holepunch, None,
        "private=1 torrent must never advertise ut_holepunch"
    );
    assert_eq!(
        hs.ut_pex, None,
        "private=1 torrent must never advertise ut_pex"
    );

    // Even if a malicious peer sends Rendezvous and Connect to LOCAL_UT_HOLEPUNCH_ID on a
    // private torrent, engine must neither reply nor dial target_addr.
    const PEER_HP_ID: u8 = 15;
    conn_a
        .send(&PeerMessage::Extended {
            id: EXTENDED_HANDSHAKE_ID,
            payload: ExtendedHandshake {
                ut_metadata: Some(1),
                ut_pex: None,
                ut_holepunch: Some(PEER_HP_ID),
                metadata_size: None,
                client: Some("Probe/1.0".to_owned()),
                yourip: None,
            }
            .encode(),
        })
        .await
        .unwrap();
    conn_a
        .send(&PeerMessage::Extended {
            id: LOCAL_UT_HOLEPUNCH_ID,
            payload: HolepunchMessage::Rendezvous(target_addr).encode(),
        })
        .await
        .unwrap();
    conn_a
        .send(&PeerMessage::Extended {
            id: LOCAL_UT_HOLEPUNCH_ID,
            payload: HolepunchMessage::Connect(target_addr).encode(),
        })
        .await
        .unwrap();

    // Assert zero reply frames and zero outbound uTP ST_SYN dials to target_addr.
    let reply_probe = timeout(Duration::from_millis(400), async {
        loop {
            match conn_a.recv().await {
                Ok(PeerMessage::Extended { id: PEER_HP_ID, .. }) => return true,
                Ok(_) => continue,
                Err(_) => return false,
            }
        }
    })
    .await;
    assert!(
        reply_probe.is_err(),
        "private torrent must not relay or reply to ut_holepunch"
    );
    let dial_probe = timeout(Duration::from_millis(400), accept_target.recv()).await;
    assert!(
        dial_probe.is_err(),
        "private torrent must never initiate outbound uTP dial from ut_holepunch::Connect"
    );

    // 2. Public torrent in TcpOnly mode must NOT advertise ut_holepunch.
    apply_settings(
        &engine,
        &mut events,
        utp_test_settings(TransportMode::TcpOnly),
    )
    .await;
    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: pub_bytes,
            download_dir: dir.clone(),
        })
        .await
        .unwrap();
    wait_for_status(
        &engine,
        pub_hash,
        TorrentStatus::Downloading,
        Duration::from_secs(4),
    )
    .await;
    let tcp_addr = SocketAddr::new(
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        engine.listen_addr().expect("TCP bound").port(),
    );
    let mut tcp_conn = PeerConnection::connect(tcp_addr, pub_hash, *b"-PC0200-TCPONLY00001")
        .await
        .unwrap();
    let tcp_hs = recv_extended_handshake(&mut tcp_conn).await;
    assert_eq!(
        tcp_hs.ut_holepunch, None,
        "TcpOnly mode must not advertise ut_holepunch"
    );

    drop(conn_a);
    drop(tcp_conn);
    mux_a.shutdown();
    mux_target.shutdown();
    let _ = engine.send(EngineCommand::Shutdown).await;
    let _ = fs::remove_dir_all(&dir);
}
