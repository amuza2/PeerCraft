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
        dropped: Vec::new(),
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
        dropped: Vec::new(),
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
