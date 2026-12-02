use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bt_core::{
    sha1, BencodeValue, Bitfield, EngineCommand, EngineEvent, Metainfo, PeerMessage, TorrentStatus,
    DEFAULT_BLOCK_SIZE,
};
use bt_engine::TorrentEngine;
use bt_net::PeerConnection;
use tokio::time::timeout;

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "peercraft-upchar-{prefix}-{}-{nanos}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn build_torrent(name: &str, payload: &[u8], piece_len: usize) -> Vec<u8> {
    let mut pieces = Vec::new();
    for chunk in payload.chunks(piece_len) {
        pieces.extend_from_slice(&sha1(chunk));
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
    info.insert(b"pieces".to_vec(), BencodeValue::Bytes(pieces));

    let mut root = BTreeMap::new();
    root.insert(
        b"announce".to_vec(),
        BencodeValue::Bytes(b"http://127.0.0.1:1/announce".to_vec()),
    );
    root.insert(b"info".to_vec(), BencodeValue::Dict(info));
    BencodeValue::Dict(root).encode()
}

/// Characterizes isolated inbound seeding:
/// - Seeds a local pre-populated fixture on 127.0.0.1:0.
/// - Connects a mock TCP leecher to Peercraft's TcpListener, completes handshake,
///   asserts valid complete Bitfield, sends Interested, asserts Unchoke,
///   sends Request(0, 0, 16384), asserts exact matching Piece bytes,
///   and asserts engine snapshot reports uploaded_bytes == 16384 and upload_rate_bps > 0.
#[tokio::test]
async fn characterize_inbound_seeding_serves_block_and_updates_stats() {
    let piece_len = 32_768usize;
    let payload: Vec<u8> = (0..65_536u32)
        .map(|i| ((i.wrapping_mul(43) + 19) % 251) as u8)
        .collect();
    let torrent_bytes = build_torrent("inbound_fixture.bin", &payload, piece_len);
    let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
    let info_hash = meta.info_hash;

    let tmp = TempDirGuard::new("inbound");
    fs::write(tmp.0.join("inbound_fixture.bin"), &payload).unwrap();

    let engine = TorrentEngine::spawn(0);
    let listen_addr = engine
        .listen_addr()
        .expect("engine should bind inbound TcpListener");
    let mut events = engine.subscribe_events();

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: tmp.0.clone(),
        })
        .await
        .unwrap();

    // Wait for verification to complete and enter Seeding.
    timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(EngineEvent::StatusChanged {
                info_hash: h,
                status: TorrentStatus::Seeding,
            }) = events.recv().await
            {
                if h == info_hash {
                    break;
                }
            }
        }
    })
    .await
    .expect("torrent should enter Seeding after verifying local fixture");

    // Connect mock TCP leecher to 127.0.0.1:<listen_port>.
    let mut leecher = PeerConnection::connect(
        SocketAddr::from(([127, 0, 0, 1], listen_addr.port())),
        info_hash,
        *b"-qB4650-UPCHAR000001",
    )
    .await
    .expect("mock leecher should complete handshake");

    // Assert valid non-empty Bitfield is the very first message (BEP 3).
    let first_msg = timeout(Duration::from_secs(3), leecher.recv())
        .await
        .expect("should receive Bitfield promptly")
        .expect("bitfield recv");
    let PeerMessage::Bitfield(bf_bytes) = first_msg else {
        panic!("expected Bitfield immediately after handshake, got {first_msg:?}");
    };
    let bf = Bitfield::from_bytes(bf_bytes, meta.num_pieces()).expect("valid bitfield");
    assert!(bf.is_complete(), "seeder bitfield must be complete");

    // Send Interested -> assert Unchoke (skipping optional BEP 10 extended handshake).
    leecher.send(&PeerMessage::Interested).await.unwrap();
    let unchoke = timeout(Duration::from_secs(3), async {
        loop {
            match leecher.recv().await.expect("unchoke recv") {
                PeerMessage::Extended { .. } => continue,
                other => break other,
            }
        }
    })
    .await
    .expect("should receive Unchoke promptly");
    assert_eq!(unchoke, PeerMessage::Unchoke);

    // Send Request(0, 0, 16384) -> assert exact matching Piece bytes.
    leecher
        .send(&PeerMessage::Request {
            index: 0,
            begin: 0,
            length: DEFAULT_BLOCK_SIZE,
        })
        .await
        .unwrap();
    let reply = timeout(Duration::from_secs(3), leecher.recv())
        .await
        .expect("should receive Piece promptly")
        .expect("piece recv");
    assert_eq!(
        reply,
        PeerMessage::Piece {
            index: 0,
            begin: 0,
            block: payload[0..DEFAULT_BLOCK_SIZE as usize].to_vec(),
        }
    );

    // Verify snapshot reports uploaded_bytes == 16384 and upload_rate_bps > 0.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let snap = engine.current_snapshot();
    assert_eq!(snap.torrents.len(), 1);
    assert_eq!(
        snap.torrents[0].uploaded_bytes,
        u64::from(DEFAULT_BLOCK_SIZE)
    );
    assert!(
        snap.torrents[0].upload_rate_bps > 0,
        "expected upload_rate_bps > 0, got {}",
        snap.torrents[0].upload_rate_bps
    );

    engine.send(EngineCommand::Shutdown).await.unwrap();
}

/// Verifies BEP 11 (`ut_pex`) advertisement in the BEP 10 extended handshake and that
/// a peer received via `ut_pex` is immediately pushed into `peer_pool` and dialed while Seeding.
#[tokio::test]
async fn characterize_pex_discovers_and_dials_leecher() {
    use std::net::{Ipv4Addr, SocketAddrV4};

    use bt_core::extension::{
        ExtendedHandshake, PexMessage, EXTENDED_HANDSHAKE_ID, LOCAL_UT_PEX_ID,
    };
    use tokio::net::TcpListener;

    let piece_len = 32_768usize;
    let payload: Vec<u8> = (0..65_536u32)
        .map(|i| ((i.wrapping_mul(19) + 5) % 251) as u8)
        .collect();
    let torrent_bytes = build_torrent("pex_fixture.bin", &payload, piece_len);
    let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
    let info_hash = meta.info_hash;

    let tmp = TempDirGuard::new("pex");
    fs::write(tmp.0.join("pex_fixture.bin"), &payload).unwrap();

    // Mock Leecher B listening on 127.0.0.1:0 — unknown to any tracker, only advertised via PEX!
    let leecher_b_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let leecher_b_addr = leecher_b_listener.local_addr().unwrap();
    let SocketAddr::V4(leecher_b_v4) = leecher_b_addr else {
        panic!("expected ipv4");
    };

    let expected_block = payload[0..DEFAULT_BLOCK_SIZE as usize].to_vec();
    let leecher_b_task = tokio::spawn(async move {
        let (stream, _) = timeout(Duration::from_secs(5), leecher_b_listener.accept())
            .await
            .expect("Peercraft should dial PEX-discovered leecher")
            .unwrap();
        let mut conn = PeerConnection::accept(stream, info_hash, *b"-qB4650-PEXLEECH0001")
            .await
            .unwrap();

        assert!(matches!(
            timeout(Duration::from_secs(3), conn.recv())
                .await
                .unwrap()
                .unwrap(),
            PeerMessage::Bitfield(_)
        ));
        conn.send(&PeerMessage::Interested).await.unwrap();
        let unchoke = timeout(Duration::from_secs(3), async {
            loop {
                match conn.recv().await.unwrap() {
                    PeerMessage::Extended { .. } => continue,
                    other => break other,
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(unchoke, PeerMessage::Unchoke);

        conn.send(&PeerMessage::Request {
            index: 0,
            begin: 0,
            length: DEFAULT_BLOCK_SIZE,
        })
        .await
        .unwrap();
        let piece = timeout(Duration::from_secs(3), conn.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            piece,
            PeerMessage::Piece {
                index: 0,
                begin: 0,
                block: expected_block,
            }
        );
    });

    let engine = TorrentEngine::spawn(0);
    let listen_addr = engine
        .listen_addr()
        .expect("engine should bind inbound TcpListener");
    let mut events = engine.subscribe_events();

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: tmp.0.clone(),
        })
        .await
        .unwrap();

    timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(EngineEvent::StatusChanged {
                info_hash: h,
                status: TorrentStatus::Seeding,
            }) = events.recv().await
            {
                if h == info_hash {
                    break;
                }
            }
        }
    })
    .await
    .expect("torrent should enter Seeding");

    // Connect Peer A to Peercraft's inbound listener, verify ut_pex in ExtendedHandshake,
    // and send a PEX message advertising Leecher B.
    let mut peer_a = PeerConnection::connect(
        SocketAddr::from((Ipv4Addr::LOCALHOST, listen_addr.port())),
        info_hash,
        *b"-qB4650-PEXPEER00001",
    )
    .await
    .unwrap();

    assert!(matches!(
        timeout(Duration::from_secs(3), peer_a.recv())
            .await
            .unwrap()
            .unwrap(),
        PeerMessage::Bitfield(_)
    ));
    let ext_msg = timeout(Duration::from_secs(3), peer_a.recv())
        .await
        .unwrap()
        .unwrap();
    let PeerMessage::Extended {
        id: EXTENDED_HANDSHAKE_ID,
        payload: ext_payload,
    } = ext_msg
    else {
        panic!("expected BEP 10 extended handshake, got {ext_msg:?}");
    };
    let hs = ExtendedHandshake::decode(&ext_payload).unwrap();
    let peercraft_pex_id = hs.ut_pex.expect("Peercraft must advertise ut_pex");
    assert_eq!(peercraft_pex_id, LOCAL_UT_PEX_ID);

    let pex = PexMessage {
        added: vec![SocketAddrV4::new(*leecher_b_v4.ip(), leecher_b_v4.port())],
        added_flags: vec![0x00], // leecher (not a seeder)
        added6: Vec::new(),
        added6_flags: Vec::new(),
        dropped: Vec::new(),
        dropped6: Vec::new(),
    };
    peer_a
        .send(&PeerMessage::Extended {
            id: peercraft_pex_id,
            payload: pex.encode(),
        })
        .await
        .unwrap();

    leecher_b_task.await.unwrap();

    tokio::time::sleep(Duration::from_millis(50)).await;
    let snap = engine.current_snapshot();
    assert_eq!(
        snap.torrents[0].uploaded_bytes,
        u64::from(DEFAULT_BLOCK_SIZE)
    );

    engine.send(EngineCommand::Shutdown).await.unwrap();
}

/// Verifies that for a `private = 1` torrent, Peercraft NEVER advertises `ut_pex`
/// in its BEP 10 extended handshake and ignores incoming `ut_pex` messages.
#[tokio::test]
async fn characterize_private_torrent_disables_pex() {
    use std::net::{Ipv4Addr, SocketAddrV4};

    use bt_core::extension::{
        ExtendedHandshake, PexMessage, EXTENDED_HANDSHAKE_ID, LOCAL_UT_PEX_ID,
    };
    use tokio::net::TcpListener;

    let piece_len = 32_768usize;
    let payload: Vec<u8> = (0..32_768u32)
        .map(|i| ((i.wrapping_mul(13) + 3) % 251) as u8)
        .collect();

    // Build a private = 1 single-file torrent.
    let mut info = BTreeMap::new();
    info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
    info.insert(
        b"name".to_vec(),
        BencodeValue::Bytes(b"private_fixture.bin".to_vec()),
    );
    info.insert(
        b"piece length".to_vec(),
        BencodeValue::Int(piece_len as i64),
    );
    info.insert(
        b"pieces".to_vec(),
        BencodeValue::Bytes(sha1(&payload).to_vec()),
    );
    info.insert(b"private".to_vec(), BencodeValue::Int(1));
    let mut root = BTreeMap::new();
    root.insert(
        b"announce".to_vec(),
        BencodeValue::Bytes(b"http://127.0.0.1:1/announce".to_vec()),
    );
    root.insert(b"info".to_vec(), BencodeValue::Dict(info));
    let torrent_bytes = BencodeValue::Dict(root).encode();
    let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
    assert!(meta.info.private);
    let info_hash = meta.info_hash;

    let tmp = TempDirGuard::new("private-pex");
    fs::write(tmp.0.join("private_fixture.bin"), &payload).unwrap();

    let decoy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let SocketAddr::V4(decoy_v4) = decoy_listener.local_addr().unwrap() else {
        panic!("expected ipv4");
    };

    let engine = TorrentEngine::spawn(0);
    let listen_addr = engine.listen_addr().expect("inbound listener");
    let mut events = engine.subscribe_events();

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: tmp.0.clone(),
        })
        .await
        .unwrap();

    timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(EngineEvent::StatusChanged {
                info_hash: h,
                status: TorrentStatus::Seeding,
            }) = events.recv().await
            {
                if h == info_hash {
                    break;
                }
            }
        }
    })
    .await
    .expect("private torrent should enter Seeding");

    let mut peer = PeerConnection::connect(
        SocketAddr::from((Ipv4Addr::LOCALHOST, listen_addr.port())),
        info_hash,
        *b"-qB4650-PRIVTEST0001",
    )
    .await
    .unwrap();

    assert!(matches!(
        timeout(Duration::from_secs(3), peer.recv())
            .await
            .unwrap()
            .unwrap(),
        PeerMessage::Bitfield(_)
    ));
    let ext_msg = timeout(Duration::from_secs(3), peer.recv())
        .await
        .unwrap()
        .unwrap();
    let PeerMessage::Extended {
        id: EXTENDED_HANDSHAKE_ID,
        payload: ext_payload,
    } = ext_msg
    else {
        panic!("expected BEP 10 extended handshake, got {ext_msg:?}");
    };
    let hs = ExtendedHandshake::decode(&ext_payload).unwrap();
    assert_eq!(
        hs.ut_pex, None,
        "private=1 torrent must NOT advertise ut_pex"
    );

    // Sending an unsolicited ut_pex message must be ignored (decoy peer must NOT be dialed).
    let pex = PexMessage {
        added: vec![SocketAddrV4::new(*decoy_v4.ip(), decoy_v4.port())],
        added_flags: vec![0x00],
        added6: Vec::new(),
        added6_flags: Vec::new(),
        dropped: Vec::new(),
        dropped6: Vec::new(),
    };
    peer.send(&PeerMessage::Extended {
        id: LOCAL_UT_PEX_ID,
        payload: pex.encode(),
    })
    .await
    .unwrap();

    let dialed = timeout(Duration::from_millis(250), decoy_listener.accept()).await;
    assert!(
        dialed.is_err(),
        "private=1 torrent must ignore incoming ut_pex peers"
    );

    engine.send(EngineCommand::Shutdown).await.unwrap();
}

/// Verifies that a `private = 1` torrent NEVER sends DHT `get_peers` or `announce_peer`,
/// while a public torrent on the same engine DOES query and announce to DHT.
#[tokio::test]
async fn characterize_private_torrent_blocks_dht() {
    use std::sync::{Arc, Mutex};
    use tokio::net::UdpSocket;

    type QueryLog = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

    let mock_dht = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mock_dht_addr = mock_dht.local_addr().unwrap();
    let seen_queries: QueryLog = Arc::new(Mutex::new(Vec::new()));
    let seen_bg = Arc::clone(&seen_queries);

    let dht_task = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        loop {
            let Ok((n, src)) = mock_dht.recv_from(&mut buf).await else {
                break;
            };
            let Ok(val) = bt_core::bencode::decode(&buf[..n]) else {
                continue;
            };
            let Some(dict) = val.as_dict() else {
                continue;
            };
            let q = dict
                .get(b"q".as_slice())
                .and_then(BencodeValue::as_str)
                .unwrap_or("")
                .to_owned();
            let t = dict
                .get(b"t".as_slice())
                .and_then(BencodeValue::as_bytes)
                .unwrap_or(b"t0")
                .to_vec();
            if q == "get_peers" || q == "announce_peer" {
                if let Some(ih) = dict
                    .get(b"a".as_slice())
                    .and_then(BencodeValue::as_dict)
                    .and_then(|a| a.get(b"info_hash".as_slice()))
                    .and_then(BencodeValue::as_bytes)
                {
                    seen_bg.lock().unwrap().push((q.clone(), ih.to_vec()));
                }
            }
            let mut r = BTreeMap::new();
            r.insert(b"id".to_vec(), BencodeValue::Bytes(vec![0x77; 20]));
            if q == "get_peers" {
                r.insert(b"token".to_vec(), BencodeValue::Bytes(b"tok1".to_vec()));
            }
            r.insert(b"nodes".to_vec(), BencodeValue::Bytes(Vec::new()));
            let mut resp = BTreeMap::new();
            resp.insert(b"r".to_vec(), BencodeValue::Dict(r));
            resp.insert(b"t".to_vec(), BencodeValue::Bytes(t));
            resp.insert(b"y".to_vec(), BencodeValue::Bytes(b"r".to_vec()));
            let _ = mock_dht
                .send_to(&BencodeValue::Dict(resp).encode(), src)
                .await;
        }
    });

    let dht_client =
        bt_net::DhtClient::spawn_with_bootstrap("127.0.0.1:0", vec![mock_dht_addr.to_string()])
            .await
            .unwrap();
    for _ in 0..40 {
        if dht_client.node_count() >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(dht_client.node_count() >= 1);

    let engine = TorrentEngine::spawn(0);
    engine.set_dht_client(Some(dht_client));
    let mut events = engine.subscribe_events();

    // 1. Add a private = 1 torrent.
    let priv_payload = vec![0x55u8; DEFAULT_BLOCK_SIZE as usize];
    let mut priv_info = BTreeMap::new();
    priv_info.insert(
        b"length".to_vec(),
        BencodeValue::Int(priv_payload.len() as i64),
    );
    priv_info.insert(
        b"name".to_vec(),
        BencodeValue::Bytes(b"private_dht.bin".to_vec()),
    );
    priv_info.insert(
        b"piece length".to_vec(),
        BencodeValue::Int(DEFAULT_BLOCK_SIZE as i64),
    );
    priv_info.insert(
        b"pieces".to_vec(),
        BencodeValue::Bytes(sha1(&priv_payload).to_vec()),
    );
    priv_info.insert(b"private".to_vec(), BencodeValue::Int(1));
    let mut priv_root = BTreeMap::new();
    priv_root.insert(b"info".to_vec(), BencodeValue::Dict(priv_info));
    let priv_bytes = BencodeValue::Dict(priv_root).encode();
    let priv_meta = Metainfo::from_bytes(&priv_bytes).unwrap();
    let priv_hash = priv_meta.info_hash;

    let tmp_priv = TempDirGuard::new("private-dht");
    fs::write(tmp_priv.0.join("private_dht.bin"), &priv_payload).unwrap();

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: priv_bytes,
            download_dir: tmp_priv.0.clone(),
        })
        .await
        .unwrap();

    timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(EngineEvent::StatusChanged {
                info_hash: h,
                status: TorrentStatus::Seeding,
            }) = events.recv().await
            {
                if h == priv_hash {
                    break;
                }
            }
        }
    })
    .await
    .expect("private torrent should enter Seeding");

    // Also trigger manual Update Tracker to ensure it doesn't touch DHT.
    engine
        .send(EngineCommand::AnnounceAllTrackers(priv_hash))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(350)).await;

    {
        let qs = seen_queries.lock().unwrap();
        assert!(
            !qs.iter()
                .any(|(_, ih)| ih.as_slice() == priv_hash.as_bytes()),
            "private=1 torrent must NEVER invoke DHT get_peers or announce_peer; saw {qs:?}"
        );
    }

    // 2. Add a public torrent on the same engine and verify it DOES invoke get_peers + announce_peer.
    let pub_payload = vec![0x66u8; DEFAULT_BLOCK_SIZE as usize];
    let pub_bytes = build_torrent("public_dht.bin", &pub_payload, DEFAULT_BLOCK_SIZE as usize);
    let pub_meta = Metainfo::from_bytes(&pub_bytes).unwrap();
    let pub_hash = pub_meta.info_hash;
    let tmp_pub = TempDirGuard::new("public-dht");
    fs::write(tmp_pub.0.join("public_dht.bin"), &pub_payload).unwrap();

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: pub_bytes,
            download_dir: tmp_pub.0.clone(),
        })
        .await
        .unwrap();

    let mut saw_get_peers = false;
    let mut saw_announce = false;
    for _ in 0..80 {
        {
            let qs = seen_queries.lock().unwrap();
            saw_get_peers = qs
                .iter()
                .any(|(q, ih)| q == "get_peers" && ih.as_slice() == pub_hash.as_bytes());
            saw_announce = qs
                .iter()
                .any(|(q, ih)| q == "announce_peer" && ih.as_slice() == pub_hash.as_bytes());
        }
        if saw_get_peers && saw_announce {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(saw_get_peers, "public torrent should invoke DHT get_peers");
    assert!(
        saw_announce,
        "public torrent should invoke DHT announce_peer"
    );

    engine.send(EngineCommand::Shutdown).await.unwrap();
    dht_task.abort();
}

/// Verifies BEP 9 `ut_metadata` serving: requesting all metadata pieces from Peercraft
/// reassembles bytes whose SHA-1 matches `info_hash`, and an out-of-bounds piece returns `Reject`.
#[tokio::test]
async fn characterize_ut_metadata_serving_and_reject() {
    use bt_core::extension::{
        ExtendedHandshake, MetadataAssembler, MetadataMessage, EXTENDED_HANDSHAKE_ID,
        METADATA_PIECE_SIZE,
    };
    use std::net::Ipv4Addr;

    // Create a torrent whose raw `info` dictionary is > 16 KiB (2 BEP 9 metadata pieces).
    let payload = vec![0x77u8; DEFAULT_BLOCK_SIZE as usize];
    let mut info = BTreeMap::new();
    info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
    info.insert(
        b"name".to_vec(),
        BencodeValue::Bytes(b"ut_meta_serve.bin".to_vec()),
    );
    info.insert(
        b"piece length".to_vec(),
        BencodeValue::Int(DEFAULT_BLOCK_SIZE as i64),
    );
    info.insert(
        b"pieces".to_vec(),
        BencodeValue::Bytes(sha1(&payload).to_vec()),
    );
    // Extra bencoded key inside `info` so raw_info > 16 KiB while keeping payload 16 KiB.
    info.insert(
        b"x-padding".to_vec(),
        BencodeValue::Bytes(vec![b'P'; METADATA_PIECE_SIZE + 512]),
    );
    let mut root = BTreeMap::new();
    root.insert(b"info".to_vec(), BencodeValue::Dict(info));
    let torrent_bytes = BencodeValue::Dict(root).encode();
    let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
    let info_hash = meta.info_hash;
    assert!(
        meta.raw_info.len() > METADATA_PIECE_SIZE,
        "fixture raw_info should span multiple 16 KiB metadata pieces"
    );

    let tmp = TempDirGuard::new("ut-metadata-serve");
    fs::write(tmp.0.join("ut_meta_serve.bin"), &payload).unwrap();

    let engine = TorrentEngine::spawn(0);
    let listen_addr = engine.listen_addr().expect("engine must bind TCP listener");
    let mut events = engine.subscribe_events();

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: tmp.0.clone(),
        })
        .await
        .unwrap();

    timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(EngineEvent::StatusChanged {
                info_hash: h,
                status: TorrentStatus::Seeding,
            }) = events.recv().await
            {
                if h == info_hash {
                    break;
                }
            }
        }
    })
    .await
    .expect("torrent should enter Seeding");

    let mut peer = PeerConnection::connect(
        SocketAddr::from((Ipv4Addr::LOCALHOST, listen_addr.port())),
        info_hash,
        *b"-qB4650-METATEST0001",
    )
    .await
    .unwrap();

    // Receive Peercraft's Bitfield and BEP 10 ExtendedHandshake.
    assert!(matches!(
        timeout(Duration::from_secs(3), peer.recv())
            .await
            .unwrap()
            .unwrap(),
        PeerMessage::Bitfield(_)
    ));
    let ext_msg = timeout(Duration::from_secs(3), peer.recv())
        .await
        .unwrap()
        .unwrap();
    let PeerMessage::Extended {
        id: EXTENDED_HANDSHAKE_ID,
        payload: ext_payload,
    } = ext_msg
    else {
        panic!("expected BEP 10 extended handshake, got {ext_msg:?}");
    };
    let hs = ExtendedHandshake::decode(&ext_payload).unwrap();
    let peercraft_meta_id = hs
        .ut_metadata
        .expect("Peercraft must advertise ut_metadata");
    let advertised_size = hs
        .metadata_size
        .expect("Peercraft must advertise metadata_size");
    assert_eq!(advertised_size, meta.raw_info.len());

    // Send our own BEP 10 extended handshake with a custom remote ut_metadata id (7).
    let my_meta_id = 7u8;
    let my_hs = ExtendedHandshake {
        ut_metadata: Some(my_meta_id),
        ut_pex: None,
        ut_holepunch: None,
        metadata_size: None,
        client: Some("TestPeer/1.0".to_owned()),
        yourip: None,
    };
    peer.send(&PeerMessage::Extended {
        id: EXTENDED_HANDSHAKE_ID,
        payload: my_hs.encode(),
    })
    .await
    .unwrap();

    // Request every metadata piece and verify assembly + SHA-1 against info_hash.
    let mut assembler = MetadataAssembler::new(info_hash, advertised_size).unwrap();
    let num_meta_pieces = assembler.num_pieces() as u32;
    assert!(num_meta_pieces >= 2);

    for piece in 0..num_meta_pieces {
        peer.send(&PeerMessage::Extended {
            id: peercraft_meta_id,
            payload: MetadataMessage::Request { piece }.encode(),
        })
        .await
        .unwrap();

        let reply = timeout(Duration::from_secs(3), peer.recv())
            .await
            .unwrap()
            .unwrap();
        let PeerMessage::Extended { id, payload } = reply else {
            panic!("expected Extended ut_metadata data reply, got {reply:?}");
        };
        assert_eq!(id, my_meta_id);
        match MetadataMessage::decode(&payload).unwrap() {
            MetadataMessage::Data {
                piece: got_piece,
                total_size,
                data,
            } => {
                assert_eq!(got_piece, piece);
                assert_eq!(total_size, meta.raw_info.len());
                assembler.insert(got_piece, data).unwrap();
            }
            other => panic!("expected MetadataMessage::Data, got {other:?}"),
        }
    }

    let assembled = assembler.finish().expect("metadata SHA-1 must verify");
    assert_eq!(assembled, meta.raw_info);
    assert_eq!(sha1(&assembled), *info_hash.as_bytes());

    // Out-of-bounds piece index must return Reject (msg_type == 2).
    let oob_piece = num_meta_pieces;
    peer.send(&PeerMessage::Extended {
        id: peercraft_meta_id,
        payload: MetadataMessage::Request { piece: oob_piece }.encode(),
    })
    .await
    .unwrap();

    let reject_reply = timeout(Duration::from_secs(3), peer.recv())
        .await
        .unwrap()
        .unwrap();
    let PeerMessage::Extended { id, payload } = reject_reply else {
        panic!("expected Extended ut_metadata reject reply, got {reject_reply:?}");
    };
    assert_eq!(id, my_meta_id);
    assert_eq!(
        MetadataMessage::decode(&payload).unwrap(),
        MetadataMessage::Reject { piece: oob_piece }
    );

    engine.send(EngineCommand::Shutdown).await.unwrap();
}

/// Verifies `max_global_connections` caps concurrent peer sessions (and releases slots
/// on disconnect via RAII guard) and `enable_udp_trackers = false` skips `udp://` announces
/// while marking the tracker status `"disabled"`.
#[tokio::test]
async fn characterize_max_global_connections_and_udp_tracker_toggle() {
    use std::net::Ipv4Addr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::net::UdpSocket;

    let engine = TorrentEngine::spawn(0);
    let listen_addr = engine.listen_addr().expect("engine must bind TCP listener");
    let mut events = engine.subscribe_events();

    // Configure max_global_connections = 1 and enable_udp_trackers = false.
    let settings = bt_core::EngineSettings {
        max_global_connections: 1,
        enable_udp_trackers: false,
        ..Default::default()
    };
    engine
        .send(EngineCommand::UpdateSettings(Box::new(settings)))
        .await
        .unwrap();

    // Start a mock UDP tracker that counts any incoming packet.
    let udp_tracker = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let udp_addr = udp_tracker.local_addr().unwrap();
    let udp_hits = Arc::new(AtomicUsize::new(0));
    let udp_hits_bg = Arc::clone(&udp_hits);
    let udp_task = tokio::spawn(async move {
        let mut buf = [0u8; 512];
        while udp_tracker.recv_from(&mut buf).await.is_ok() {
            udp_hits_bg.fetch_add(1, Ordering::Relaxed);
        }
    });

    // Build a torrent pointing to the mock UDP tracker and seed it on disk.
    let payload = vec![0x88u8; DEFAULT_BLOCK_SIZE as usize];
    let mut info = BTreeMap::new();
    info.insert(b"length".to_vec(), BencodeValue::Int(payload.len() as i64));
    info.insert(
        b"name".to_vec(),
        BencodeValue::Bytes(b"conn_udp_test.bin".to_vec()),
    );
    info.insert(
        b"piece length".to_vec(),
        BencodeValue::Int(DEFAULT_BLOCK_SIZE as i64),
    );
    info.insert(
        b"pieces".to_vec(),
        BencodeValue::Bytes(sha1(&payload).to_vec()),
    );
    let mut root = BTreeMap::new();
    root.insert(
        b"announce".to_vec(),
        BencodeValue::Bytes(format!("udp://{udp_addr}/announce").into_bytes()),
    );
    root.insert(b"info".to_vec(), BencodeValue::Dict(info));
    let torrent_bytes = BencodeValue::Dict(root).encode();
    let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
    let info_hash = meta.info_hash;

    let tmp = TempDirGuard::new("conn-udp");
    fs::write(tmp.0.join("conn_udp_test.bin"), &payload).unwrap();

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: tmp.0.clone(),
        })
        .await
        .unwrap();

    timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(EngineEvent::StatusChanged {
                info_hash: h,
                status: TorrentStatus::Seeding,
            }) = events.recv().await
            {
                if h == info_hash {
                    break;
                }
            }
        }
    })
    .await
    .expect("torrent should enter Seeding");

    // Trigger manual Update Tracker too — UDP tracker must still be skipped and marked "disabled".
    engine
        .send(EngineCommand::AnnounceAllTrackers(info_hash))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;

    assert_eq!(
        udp_hits.load(Ordering::Relaxed),
        0,
        "enable_udp_trackers=false must skip all udp:// announces and scrapes"
    );
    let snap = engine.current_snapshot();
    let t_snap = snap
        .torrents
        .iter()
        .find(|t| t.info_hash == info_hash)
        .unwrap();
    assert_eq!(t_snap.trackers[0].status, "disabled");
    assert!(!t_snap.trackers[0].is_error);

    // Part B: Verify max_global_connections = 1 allows Peer 1, drops Peer 2, and allows Peer 3 after Peer 1 drops.
    let target = SocketAddr::from((Ipv4Addr::LOCALHOST, listen_addr.port()));
    let mut peer1 = PeerConnection::connect(target, info_hash, *b"-qB4650-CONNTEST0001")
        .await
        .expect("peer 1 should be accepted within max_global_connections=1");
    assert!(matches!(
        timeout(Duration::from_secs(3), peer1.recv())
            .await
            .unwrap()
            .unwrap(),
        PeerMessage::Bitfield(_)
    ));

    // Peer 2 must be rejected cleanly while Peer 1 occupies the only global slot.
    let peer2_res = timeout(
        Duration::from_secs(2),
        PeerConnection::connect(target, info_hash, *b"-qB4650-CONNTEST0002"),
    )
    .await;
    assert!(
        matches!(peer2_res, Ok(Err(_)) | Err(_)),
        "peer 2 must be dropped when max_global_connections=1 is full"
    );

    // Drop Peer 1 so its RAII GlobalConnGuard releases the slot, then verify Peer 3 connects!
    drop(peer1);
    let mut peer3_ok = false;
    for _ in 0..20 {
        if let Ok(mut p3) =
            PeerConnection::connect(target, info_hash, *b"-qB4650-CONNTEST0003").await
        {
            if let Ok(Ok(PeerMessage::Bitfield(_))) =
                timeout(Duration::from_secs(2), p3.recv()).await
            {
                peer3_ok = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        peer3_ok,
        "peer 3 should connect once peer 1 disconnects and releases its GlobalConnGuard"
    );

    engine.send(EngineCommand::Shutdown).await.unwrap();
    udp_task.abort();
}

/// Verifies live BEP 3 upload-slot enforcement and immediate `PeerMessage::Choke`
/// signaling when upload slots are reduced or a higher-ranked peer takes the slot.
#[tokio::test]
async fn characterize_live_choker_enforces_upload_slots_and_signals_choke() {
    use std::net::Ipv4Addr;

    let engine = TorrentEngine::spawn(0);
    let listen_addr = engine.listen_addr().expect("engine must bind TCP listener");
    let mut events = engine.subscribe_events();

    // Limit to 1 upload slot per torrent.
    let settings = bt_core::EngineSettings {
        upload_slots_per_torrent: 1,
        ..Default::default()
    };
    engine
        .send(EngineCommand::UpdateSettings(Box::new(settings)))
        .await
        .unwrap();

    let payload = vec![0xCCu8; DEFAULT_BLOCK_SIZE as usize];
    let torrent_bytes = build_torrent("choker_live.bin", &payload, DEFAULT_BLOCK_SIZE as usize);
    let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
    let info_hash = meta.info_hash;

    let tmp = TempDirGuard::new("choker-live");
    fs::write(tmp.0.join("choker_live.bin"), &payload).unwrap();

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: tmp.0.clone(),
        })
        .await
        .unwrap();

    timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(EngineEvent::StatusChanged {
                info_hash: h,
                status: TorrentStatus::Seeding,
            }) = events.recv().await
            {
                if h == info_hash {
                    break;
                }
            }
        }
    })
    .await
    .expect("torrent should enter Seeding");

    let target = SocketAddr::from((Ipv4Addr::LOCALHOST, listen_addr.port()));
    let mut peer1 = PeerConnection::connect(target, info_hash, *b"-qB4650-CHOKE0000001")
        .await
        .unwrap();
    let mut peer2 = PeerConnection::connect(target, info_hash, *b"-qB4650-CHOKE0000002")
        .await
        .unwrap();

    // Drain initial Bitfield/Extended handshakes and send Interested from Peer 1 first.
    assert!(matches!(
        timeout(Duration::from_secs(3), peer1.recv())
            .await
            .unwrap()
            .unwrap(),
        PeerMessage::Bitfield(_)
    ));
    assert!(matches!(
        timeout(Duration::from_secs(3), peer2.recv())
            .await
            .unwrap()
            .unwrap(),
        PeerMessage::Bitfield(_)
    ));

    peer1.send(&PeerMessage::Interested).await.unwrap();
    let got_unchoke = timeout(Duration::from_secs(3), async {
        loop {
            match peer1.recv().await.unwrap() {
                PeerMessage::Extended { .. } => continue,
                PeerMessage::Unchoke => break true,
                _ => {}
            }
        }
    })
    .await
    .expect("peer 1 should be unchoked immediately");
    assert!(got_unchoke);

    // Peer 2 also sends Interested, but with upload_slots_per_torrent = 1 it stays choked.
    peer2.send(&PeerMessage::Interested).await.unwrap();
    let p2_unchoked = timeout(Duration::from_millis(250), async {
        loop {
            match peer2.recv().await.unwrap() {
                PeerMessage::Extended { .. } => continue,
                PeerMessage::Unchoke => break true,
                _ => {}
            }
        }
    })
    .await;
    assert!(
        p2_unchoked.is_err(),
        "peer 2 must remain choked while upload_slots_per_torrent=1 is held by peer 1"
    );

    // Dynamically set upload_slots_per_torrent = 0 -> Peer 1 must receive PeerMessage::Choke immediately!
    let zero_slots = bt_core::EngineSettings {
        upload_slots_per_torrent: 0,
        ..Default::default()
    };
    engine
        .send(EngineCommand::UpdateSettings(Box::new(zero_slots)))
        .await
        .unwrap();

    let got_choke = timeout(Duration::from_secs(2), async {
        loop {
            match peer1.recv().await.unwrap() {
                PeerMessage::Extended { .. } => continue,
                PeerMessage::Choke => break true,
                _ => {}
            }
        }
    })
    .await
    .expect("peer 1 must receive PeerMessage::Choke immediately when slots drop to 0");
    assert!(got_choke);

    engine.send(EngineCommand::Shutdown).await.unwrap();
}

/// Characterization test verifying that:
/// (a) An active Downloading non-private torrent triggers DHT `get_peers` immediately at startup
///     (without waiting 45s),
/// (b) Receiving a BEP 11 `ut_pex` message from a connected peer on that Downloading torrent
///     injects the PEX peer into `peer_pool` and dials it,
/// (c) A `private = 1` Downloading torrent suppresses both DHT `get_peers` and `ut_pex`.
#[tokio::test]
async fn characterize_download_immediate_dht_and_pex_with_private_suppression() {
    use bt_core::extension::{
        ExtendedHandshake, PexMessage, EXTENDED_HANDSHAKE_ID, LOCAL_UT_PEX_ID,
    };
    use std::net::{SocketAddr, SocketAddrV4};
    use std::sync::{Arc, Mutex};
    use tokio::net::{TcpListener, UdpSocket};

    // 1. Local mock UDP DHT node recording all `get_peers` queries.
    let mock_dht = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mock_dht_addr = mock_dht.local_addr().unwrap();
    let seen_get_peers: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_bg = Arc::clone(&seen_get_peers);

    let dht_task = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        loop {
            let Ok((n, src)) = mock_dht.recv_from(&mut buf).await else {
                break;
            };
            let Ok(val) = bt_core::bencode::decode(&buf[..n]) else {
                continue;
            };
            let Some(dict) = val.as_dict() else {
                continue;
            };
            let q = dict
                .get(b"q".as_slice())
                .and_then(BencodeValue::as_str)
                .unwrap_or("")
                .to_owned();
            let t = dict
                .get(b"t".as_slice())
                .and_then(BencodeValue::as_bytes)
                .unwrap_or(b"t0")
                .to_vec();
            if q == "get_peers" {
                if let Some(ih) = dict
                    .get(b"a".as_slice())
                    .and_then(BencodeValue::as_dict)
                    .and_then(|a| a.get(b"info_hash".as_slice()))
                    .and_then(BencodeValue::as_bytes)
                {
                    seen_bg.lock().unwrap().push(ih.to_vec());
                }
            }
            let mut r = BTreeMap::new();
            r.insert(b"id".to_vec(), BencodeValue::Bytes(vec![0x55; 20]));
            if q == "get_peers" {
                r.insert(b"token".to_vec(), BencodeValue::Bytes(b"tok2".to_vec()));
            }
            r.insert(b"nodes".to_vec(), BencodeValue::Bytes(Vec::new()));
            let mut resp = BTreeMap::new();
            resp.insert(b"r".to_vec(), BencodeValue::Dict(r));
            resp.insert(b"t".to_vec(), BencodeValue::Bytes(t));
            resp.insert(b"y".to_vec(), BencodeValue::Bytes(b"r".to_vec()));
            let _ = mock_dht
                .send_to(&BencodeValue::Dict(resp).encode(), src)
                .await;
        }
    });

    let dht_client =
        bt_net::DhtClient::spawn_with_bootstrap("127.0.0.1:0", vec![mock_dht_addr.to_string()])
            .await
            .unwrap();
    for _ in 0..40 {
        if dht_client.node_count() >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        dht_client.node_count() >= 1,
        "DHT client must warm against local mock node"
    );

    let tmp_pub = TempDirGuard::new("dl-dht-pex-pub");
    let tmp_priv = TempDirGuard::new("dl-dht-pex-priv");

    // Neither torrent has data on disk -> both start in active Downloading state.
    let pub_bytes = build_torrent("pub_dl.bin", &vec![0x33u8; 32 * 1024], 16 * 1024);
    let pub_meta = Metainfo::from_bytes(&pub_bytes).unwrap();

    let priv_payload = vec![0x44u8; 32 * 1024];
    let mut priv_pieces = Vec::new();
    for chunk in priv_payload.chunks(16 * 1024) {
        priv_pieces.extend_from_slice(&sha1(chunk));
    }
    let mut priv_info = BTreeMap::new();
    priv_info.insert(
        b"length".to_vec(),
        BencodeValue::Int(priv_payload.len() as i64),
    );
    priv_info.insert(
        b"name".to_vec(),
        BencodeValue::Bytes(b"priv_dl.bin".to_vec()),
    );
    priv_info.insert(b"piece length".to_vec(), BencodeValue::Int(16 * 1024));
    priv_info.insert(b"pieces".to_vec(), BencodeValue::Bytes(priv_pieces));
    priv_info.insert(b"private".to_vec(), BencodeValue::Int(1));
    let mut priv_root = BTreeMap::new();
    priv_root.insert(b"info".to_vec(), BencodeValue::Dict(priv_info));
    let priv_bytes = BencodeValue::Dict(priv_root).encode();
    let priv_meta = Metainfo::from_bytes(&priv_bytes).unwrap();

    let engine = TorrentEngine::spawn(0);
    engine.set_dht_client(Some(dht_client));

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: pub_bytes,
            download_dir: tmp_pub.0.clone(),
        })
        .await
        .unwrap();
    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: priv_bytes,
            download_dir: tmp_priv.0.clone(),
        })
        .await
        .unwrap();

    // (a) Public Downloading torrent must trigger DHT `get_peers` immediately (< 3s, not 45s).
    let got_public_dht = timeout(Duration::from_secs(3), async {
        loop {
            let found = seen_get_peers
                .lock()
                .unwrap()
                .iter()
                .any(|ih| ih.as_slice() == pub_meta.info_hash.as_bytes());
            if found {
                break true;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("active Downloading public torrent must trigger immediate DHT get_peers");
    assert!(got_public_dht);

    // (b) Connect an inbound peer to the public Downloading torrent, verify `ut_pex` is advertised,
    //     send a `ut_pex` payload with a target peer, and assert Peercraft dials that target peer!
    let pex_target_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let SocketAddr::V4(pex_target_v4) = pex_target_listener.local_addr().unwrap() else {
        panic!("expected IPv4 listener");
    };
    let pub_ih = pub_meta.info_hash;
    let pex_target_task = tokio::spawn(async move {
        let (stream, _) = timeout(Duration::from_secs(3), pex_target_listener.accept())
            .await
            .expect("Peercraft Downloading torrent must dial peer injected via ut_pex")
            .unwrap();
        let _conn = PeerConnection::accept(stream, pub_ih, *b"-PC0001-PEXTARGET001")
            .await
            .expect("handshake with PEX-discovered peer must succeed");
    });

    let listen_addr = engine.listen_addr().expect("engine TCP listener");
    let mut pub_peer =
        PeerConnection::connect(listen_addr, pub_meta.info_hash, *b"-PC0001-PEXSENDER001")
            .await
            .unwrap();
    let ext_msg = timeout(Duration::from_secs(2), async {
        loop {
            let m = pub_peer.recv().await.unwrap();
            if matches!(
                m,
                PeerMessage::Extended {
                    id: EXTENDED_HANDSHAKE_ID,
                    ..
                }
            ) {
                break m;
            }
        }
    })
    .await
    .expect("public Downloading torrent must send BEP 10 extended handshake");
    let PeerMessage::Extended {
        id: EXTENDED_HANDSHAKE_ID,
        payload: pub_ext_payload,
    } = ext_msg
    else {
        unreachable!();
    };
    let pub_hs = ExtendedHandshake::decode(&pub_ext_payload).unwrap();
    let peercraft_pex_id = pub_hs
        .ut_pex
        .expect("public Downloading torrent must advertise ut_pex");
    assert_eq!(peercraft_pex_id, LOCAL_UT_PEX_ID);

    let pex_msg = PexMessage {
        added: vec![SocketAddrV4::new(*pex_target_v4.ip(), pex_target_v4.port())],
        added_flags: vec![0x00],
        added6: Vec::new(),
        added6_flags: Vec::new(),
        dropped: Vec::new(),
        dropped6: Vec::new(),
    };
    pub_peer
        .send(&PeerMessage::Extended {
            id: peercraft_pex_id,
            payload: pex_msg.encode(),
        })
        .await
        .unwrap();
    pex_target_task.await.unwrap();

    // (c) Private Downloading torrent must NEVER advertise `ut_pex`, must ignore unsolicited `ut_pex`,
    //     and must NEVER send DHT `get_peers`.
    let priv_decoy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let SocketAddr::V4(priv_decoy_v4) = priv_decoy_listener.local_addr().unwrap() else {
        panic!("expected IPv4 listener");
    };
    let mut priv_peer =
        PeerConnection::connect(listen_addr, priv_meta.info_hash, *b"-PC0001-PRIVPEER0001")
            .await
            .unwrap();
    let priv_ext_msg = timeout(Duration::from_secs(2), async {
        loop {
            let m = priv_peer.recv().await.unwrap();
            if matches!(
                m,
                PeerMessage::Extended {
                    id: EXTENDED_HANDSHAKE_ID,
                    ..
                }
            ) {
                break m;
            }
        }
    })
    .await
    .expect("private torrent should still send BEP 10 extended handshake (without ut_pex)");
    let PeerMessage::Extended {
        id: EXTENDED_HANDSHAKE_ID,
        payload: priv_ext_payload,
    } = priv_ext_msg
    else {
        unreachable!();
    };
    let priv_hs = ExtendedHandshake::decode(&priv_ext_payload).unwrap();
    assert_eq!(
        priv_hs.ut_pex, None,
        "private=1 Downloading torrent must NOT advertise ut_pex"
    );

    let unsolicited_pex = PexMessage {
        added: vec![SocketAddrV4::new(*priv_decoy_v4.ip(), priv_decoy_v4.port())],
        added_flags: vec![0x00],
        added6: Vec::new(),
        added6_flags: Vec::new(),
        dropped: Vec::new(),
        dropped6: Vec::new(),
    };
    priv_peer
        .send(&PeerMessage::Extended {
            id: LOCAL_UT_PEX_ID,
            payload: unsolicited_pex.encode(),
        })
        .await
        .unwrap();
    let priv_dialed = timeout(Duration::from_millis(250), priv_decoy_listener.accept()).await;
    assert!(
        priv_dialed.is_err(),
        "private=1 Downloading torrent must ignore incoming ut_pex peers"
    );

    let priv_dht_seen = seen_get_peers
        .lock()
        .unwrap()
        .iter()
        .any(|ih| ih.as_slice() == priv_meta.info_hash.as_bytes());
    assert!(
        !priv_dht_seen,
        "private=1 Downloading torrent must NEVER send DHT get_peers"
    );

    dht_task.abort();
    engine.send(EngineCommand::Shutdown).await.unwrap();
}
