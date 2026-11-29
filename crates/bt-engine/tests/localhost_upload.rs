use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::time::Duration;

use bt_core::{
    sha1, BencodeValue, Bitfield, EngineCommand, EngineEvent, Metainfo, PeerMessage, TorrentStatus,
};
use bt_engine::TorrentEngine;
use bt_net::PeerConnection;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::time::timeout;

fn build_single_file_torrent(
    name: &str,
    payload: &[u8],
    piece_len: usize,
    tracker_url: &str,
) -> Vec<u8> {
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
    BencodeValue::Dict(root).encode()
}

/// Tests inbound seeding on 127.0.0.1:0:
/// - Peercraft verifies an already-complete file on disk and enters Seeding.
/// - A mock TCP peer connects to Peercraft's TcpListener, completes handshake,
///   receives a non-empty Bitfield, sends Interested, receives Unchoke,
///   sends Request(0, 0, 16384), receives exact matching Piece bytes,
///   and verifies snapshot reports uploaded_bytes == 16384 and upload_rate_bps > 0.
#[tokio::test]
async fn localhost_inbound_seeding_serves_piece_and_updates_upload_stats() {
    let piece_len = 32_768usize;
    let payload: Vec<u8> = (0..65_536u32).map(|i| ((i * 31 + 7) % 251) as u8).collect();
    let torrent_bytes = build_single_file_torrent(
        "seed_test.bin",
        &payload,
        piece_len,
        "http://127.0.0.1:1/announce",
    );
    let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
    let info_hash = meta.info_hash;

    let tmp_dir = std::env::temp_dir().join(format!("peercraft-upload-in-{}", info_hash.to_hex()));
    let _ = fs::remove_dir_all(&tmp_dir);
    fs::create_dir_all(&tmp_dir).unwrap();
    fs::write(tmp_dir.join("seed_test.bin"), &payload).unwrap();

    let engine = TorrentEngine::spawn(0);
    let listen_addr = engine
        .listen_addr()
        .expect("engine should bind TcpListener");
    let mut events = engine.subscribe_events();

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: tmp_dir.clone(),
        })
        .await
        .unwrap();

    // Wait until Checking finishes and torrent transitions to Seeding.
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
    .expect("torrent should enter Seeding after verifying existing file");

    let mut peer = PeerConnection::connect(
        SocketAddr::from(([127, 0, 0, 1], listen_addr.port())),
        info_hash,
        *b"-qB4650-MOCKPEER0001",
    )
    .await
    .expect("mock peer should complete handshake with Peercraft TcpListener");

    // Expect a non-empty Bitfield (skipping optional BEP 10 extended handshake if sent first).
    let bf_bytes = timeout(Duration::from_secs(3), async {
        loop {
            match peer.recv().await.expect("peer recv") {
                PeerMessage::Extended { .. } => continue,
                PeerMessage::Bitfield(bytes) => break bytes,
                other => panic!("expected Bitfield after handshake, got {other:?}"),
            }
        }
    })
    .await
    .expect("should receive Bitfield promptly");
    let bf = Bitfield::from_bytes(bf_bytes, meta.num_pieces()).expect("valid bitfield");
    assert!(bf.count_ones() > 0, "Bitfield must be non-empty");
    assert!(bf.is_complete(), "Seeder Bitfield must have all pieces");

    // Send Interested -> expect Unchoke (skipping optional BEP 10 extended handshake).
    peer.send(&PeerMessage::Interested).await.unwrap();
    let unchoke = timeout(Duration::from_secs(3), async {
        loop {
            match peer.recv().await.expect("unchoke recv") {
                PeerMessage::Extended { .. } => continue,
                other => break other,
            }
        }
    })
    .await
    .expect("should receive Unchoke promptly");
    assert_eq!(unchoke, PeerMessage::Unchoke);

    // Send Request(0, 0, 16384) -> expect exact matching Piece bytes.
    peer.send(&PeerMessage::Request {
        index: 0,
        begin: 0,
        length: 16_384,
    })
    .await
    .unwrap();
    let piece_msg = timeout(Duration::from_secs(3), peer.recv())
        .await
        .expect("should receive Piece promptly")
        .expect("piece recv");
    assert_eq!(
        piece_msg,
        PeerMessage::Piece {
            index: 0,
            begin: 0,
            block: payload[0..16_384].to_vec(),
        }
    );

    // Verify engine snapshot reports uploaded_bytes == 16384 and upload_rate_bps > 0.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let snap = engine.current_snapshot();
    assert_eq!(snap.torrents.len(), 1);
    assert_eq!(snap.torrents[0].uploaded_bytes, 16_384);
    assert!(
        snap.torrents[0].upload_rate_bps > 0,
        "expected upload_rate_bps > 0, got {}",
        snap.torrents[0].upload_rate_bps
    );

    engine.send(EngineCommand::Shutdown).await.unwrap();
    let _ = fs::remove_dir_all(&tmp_dir);
}

/// Tests that an inbound peer connected while Peercraft is Downloading (0 pieces initially)
/// receives `Have(0)` IMMEDIATELY (well under 2 seconds, not stuck behind a 10s recv timeout!)
/// as soon as piece 0 is downloaded, and can immediately download piece 0 from Peercraft.
#[tokio::test]
async fn localhost_inbound_peer_receives_immediate_have_while_downloading_and_uploads() {
    let piece_len = 16_384usize;
    let payload: Vec<u8> = (0..32_768u32).map(|i| ((i * 17 + 3) % 251) as u8).collect();

    let seeder_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let seeder_addr = seeder_listener.local_addr().unwrap();
    let tracker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tracker_addr = tracker_listener.local_addr().unwrap();

    let torrent_bytes = build_single_file_torrent(
        "live_upload.bin",
        &payload,
        piece_len,
        &format!("http://{tracker_addr}/announce"),
    );
    let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
    let info_hash = meta.info_hash;

    // Mock tracker that delays 200ms so inbound leecher connects while we still have 0 pieces.
    let tracker_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        if let Ok((mut sock, _)) = tracker_listener.accept().await {
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
            let SocketAddr::V4(v4) = seeder_addr else {
                panic!("expected ipv4");
            };
            let mut compact = Vec::with_capacity(6);
            compact.extend_from_slice(&v4.ip().octets());
            compact.extend_from_slice(&v4.port().to_be_bytes());
            let mut dict = BTreeMap::new();
            dict.insert(b"interval".to_vec(), BencodeValue::Int(60));
            dict.insert(b"peers".to_vec(), BencodeValue::Bytes(compact));
            let body = BencodeValue::Dict(dict).encode();
            let resp = format!("HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
            let _ = sock.write_all(resp.as_bytes()).await;
            let _ = sock.write_all(&body).await;
        }
    });

    // Mock seeder that only serves piece 0 (so Peercraft stays in Downloading!)
    let seeder_payload = payload.clone();
    let seeder_task = tokio::spawn(async move {
        let (stream, _) = seeder_listener.accept().await.unwrap();
        let mut conn = PeerConnection::accept(stream, info_hash, *b"-PC0001-SEEDER000002")
            .await
            .unwrap();
        let mut bf = Bitfield::new(2);
        bf.set_piece(0);
        conn.send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
            .await
            .unwrap();
        conn.send(&PeerMessage::Unchoke).await.unwrap();
        while let Ok(msg) = conn.recv().await {
            if let PeerMessage::Request {
                index: 0,
                begin,
                length,
            } = msg
            {
                let start = begin as usize;
                let end = start + (length as usize);
                conn.send(&PeerMessage::Piece {
                    index: 0,
                    begin,
                    block: seeder_payload[start..end].to_vec(),
                })
                .await
                .unwrap();
            }
        }
    });

    let tmp_dir = std::env::temp_dir().join(format!("peercraft-upload-dl-{}", info_hash.to_hex()));
    let _ = fs::remove_dir_all(&tmp_dir);

    let engine = TorrentEngine::spawn(0);
    let listen_addr = engine
        .listen_addr()
        .expect("engine should bind TcpListener");
    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: tmp_dir.clone(),
        })
        .await
        .unwrap();

    // Give coordinator a moment to register the torrent in the registry (still 0 pieces).
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Connect inbound leecher while Peercraft has 0 pieces.
    let mut leecher = PeerConnection::connect(
        SocketAddr::from(([127, 0, 0, 1], listen_addr.port())),
        info_hash,
        *b"-qB4650-LEECH0000002",
    )
    .await
    .unwrap();

    // Must receive Have(0) within 2 seconds (fails before fix because run_seeding_session blocks 10s on conn.recv()!).
    let have_msg = timeout(Duration::from_secs(2), async {
        loop {
            match leecher.recv().await.expect("leecher recv") {
                PeerMessage::Extended { .. } => continue,
                other => break other,
            }
        }
    })
    .await
    .expect("inbound peer must receive Have(0) immediately without 10s stall");
    assert_eq!(have_msg, PeerMessage::Have(0));

    // Request piece 0 while Peercraft is still Downloading!
    leecher.send(&PeerMessage::Interested).await.unwrap();
    assert_eq!(
        timeout(Duration::from_secs(2), leecher.recv())
            .await
            .unwrap()
            .unwrap(),
        PeerMessage::Unchoke
    );
    leecher
        .send(&PeerMessage::Request {
            index: 0,
            begin: 0,
            length: 16_384,
        })
        .await
        .unwrap();
    let piece = timeout(Duration::from_secs(2), leecher.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        piece,
        PeerMessage::Piece {
            index: 0,
            begin: 0,
            block: payload[0..16_384].to_vec(),
        }
    );

    tokio::time::sleep(Duration::from_millis(50)).await;
    let snap = engine.current_snapshot();
    assert_eq!(snap.torrents[0].status, TorrentStatus::Downloading);
    assert_eq!(snap.torrents[0].uploaded_bytes, 16_384);
    assert!(snap.torrents[0].upload_rate_bps > 0);

    engine.send(EngineCommand::Shutdown).await.unwrap();
    tracker_task.abort();
    seeder_task.abort();
    let _ = fs::remove_dir_all(&tmp_dir);
}

/// Tests outbound seeding on 127.0.0.1:0:
/// - Peercraft starts with an already-complete file on disk, enters Seeding,
///   announces to a local mock tracker, dials the returned mock leecher,
///   sends a non-empty Bitfield, unchokes on Interested, serves Request(0, 0, 16384),
///   and reports uploaded_bytes == 16384 and upload_rate_bps > 0.
#[tokio::test]
async fn localhost_outbound_seeding_dials_leecher_and_serves_piece() {
    let piece_len = 32_768usize;
    let payload: Vec<u8> = (0..65_536u32)
        .map(|i| ((i * 29 + 11) % 251) as u8)
        .collect();

    let leecher_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let leecher_addr = leecher_listener.local_addr().unwrap();
    let tracker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tracker_addr = tracker_listener.local_addr().unwrap();

    let torrent_bytes = build_single_file_torrent(
        "outbound_seed.bin",
        &payload,
        piece_len,
        &format!("http://{tracker_addr}/announce"),
    );
    let meta = Metainfo::from_bytes(&torrent_bytes).unwrap();
    let info_hash = meta.info_hash;

    let tracker_task = tokio::spawn(async move {
        if let Ok((mut sock, _)) = tracker_listener.accept().await {
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
            let SocketAddr::V4(v4) = leecher_addr else {
                panic!("expected ipv4");
            };
            let mut compact = Vec::with_capacity(6);
            compact.extend_from_slice(&v4.ip().octets());
            compact.extend_from_slice(&v4.port().to_be_bytes());
            let mut dict = BTreeMap::new();
            dict.insert(b"interval".to_vec(), BencodeValue::Int(60));
            dict.insert(b"peers".to_vec(), BencodeValue::Bytes(compact));
            let body = BencodeValue::Dict(dict).encode();
            let resp = format!("HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
            let _ = sock.write_all(resp.as_bytes()).await;
            let _ = sock.write_all(&body).await;
        }
    });

    let expected_block = payload[0..16_384].to_vec();
    let num_pieces = meta.num_pieces();
    let leecher_task = tokio::spawn(async move {
        let (stream, _) = timeout(Duration::from_secs(5), leecher_listener.accept())
            .await
            .expect("Peercraft should dial leecher while Seeding")
            .unwrap();
        let mut conn = PeerConnection::accept(stream, info_hash, *b"-qB4650-OUTLEECH0001")
            .await
            .unwrap();

        let bf_bytes = timeout(Duration::from_secs(3), async {
            loop {
                match conn.recv().await.expect("leecher recv") {
                    PeerMessage::Extended { .. } => continue,
                    PeerMessage::Bitfield(bytes) => break bytes,
                    other => panic!("expected Bitfield from outbound seeder, got {other:?}"),
                }
            }
        })
        .await
        .expect("should receive Bitfield from outbound seeder");
        let bf = Bitfield::from_bytes(bf_bytes, num_pieces).expect("valid bitfield");
        assert!(bf.is_complete());

        conn.send(&PeerMessage::Interested).await.unwrap();
        let unchoke = timeout(Duration::from_secs(3), async {
            loop {
                match conn.recv().await.expect("unchoke recv") {
                    PeerMessage::Extended { .. } => continue,
                    other => break other,
                }
            }
        })
        .await
        .expect("should receive Unchoke from outbound seeder");
        assert_eq!(unchoke, PeerMessage::Unchoke);
        conn.send(&PeerMessage::Request {
            index: 0,
            begin: 0,
            length: 16_384,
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

    let tmp_dir = std::env::temp_dir().join(format!("peercraft-upload-out-{}", info_hash.to_hex()));
    let _ = fs::remove_dir_all(&tmp_dir);
    fs::create_dir_all(&tmp_dir).unwrap();
    fs::write(tmp_dir.join("outbound_seed.bin"), &payload).unwrap();

    let engine = TorrentEngine::spawn(0);
    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: tmp_dir.clone(),
        })
        .await
        .unwrap();

    leecher_task.await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let snap = engine.current_snapshot();
    assert_eq!(snap.torrents[0].status, TorrentStatus::Seeding);
    assert_eq!(snap.torrents[0].uploaded_bytes, 16_384);
    assert!(snap.torrents[0].upload_rate_bps > 0);

    engine.send(EngineCommand::Shutdown).await.unwrap();
    let _ = tracker_task.await;
    let _ = fs::remove_dir_all(&tmp_dir);
}
