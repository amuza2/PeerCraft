use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bt_core::extension::{
    ExtendedHandshake, MetadataMessage, EXTENDED_HANDSHAKE_ID, LOCAL_UT_METADATA_ID,
    METADATA_PIECE_SIZE,
};
use bt_core::{
    sha1, AddTorrentOptions, BencodeValue, Bitfield, EngineCommand, EngineEvent, EngineSettings,
    FileMode, InfoHash, Metainfo, PeerMessage, TorrentStatus, TransportMode,
};
use bt_engine::TorrentEngine;
use bt_net::PeerConnection;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::timeout;

struct MultiFileFixture {
    root_name: String,
    piece_len: usize,
    files: Vec<(Vec<String>, Vec<u8>)>,
    payload: Vec<u8>,
    info_bytes: Vec<u8>,
    meta: Metainfo,
    info_hash: InfoHash,
}

impl MultiFileFixture {
    fn new(root_name: &str, piece_len: usize, files: Vec<(Vec<&str>, Vec<u8>)>) -> Self {
        let mut payload = Vec::new();
        let mut owned_files = Vec::with_capacity(files.len());
        let mut bencode_files = Vec::with_capacity(files.len());

        for (path_parts, data) in files {
            payload.extend_from_slice(&data);
            let path_vec: Vec<String> = path_parts.iter().map(|s| (*s).to_owned()).collect();
            let mut fdict = BTreeMap::new();
            fdict.insert(b"length".to_vec(), BencodeValue::Int(data.len() as i64));
            fdict.insert(
                b"path".to_vec(),
                BencodeValue::List(
                    path_vec
                        .iter()
                        .map(|seg| BencodeValue::Bytes(seg.as_bytes().to_vec()))
                        .collect(),
                ),
            );
            bencode_files.push(BencodeValue::Dict(fdict));
            owned_files.push((path_vec, data));
        }

        let mut pieces_hashes = Vec::new();
        for chunk in payload.chunks(piece_len) {
            pieces_hashes.extend_from_slice(&sha1(chunk));
        }

        let mut info = BTreeMap::new();
        info.insert(b"files".to_vec(), BencodeValue::List(bencode_files));
        info.insert(
            b"name".to_vec(),
            BencodeValue::Bytes(root_name.as_bytes().to_vec()),
        );
        info.insert(
            b"piece length".to_vec(),
            BencodeValue::Int(piece_len as i64),
        );
        info.insert(b"pieces".to_vec(), BencodeValue::Bytes(pieces_hashes));

        let info_bytes = BencodeValue::Dict(info).encode();
        let meta = Metainfo::from_info_bytes(&info_bytes, &[]).expect("valid fixture info");
        let info_hash = meta.info_hash;

        Self {
            root_name: root_name.to_owned(),
            piece_len,
            files: owned_files,
            payload,
            info_bytes,
            meta,
            info_hash,
        }
    }

    fn torrent_bytes_with_tracker(&self, tracker_url: &str) -> Vec<u8> {
        let mut root = Vec::with_capacity(self.info_bytes.len() + tracker_url.len() + 64);
        root.push(b'd');
        root.extend_from_slice(b"8:announce");
        root.extend_from_slice(format!("{}:{tracker_url}", tracker_url.len()).as_bytes());
        root.extend_from_slice(b"4:info");
        root.extend_from_slice(&self.info_bytes);
        root.push(b'e');
        root
    }

    fn meta_with_tracker(&self, tracker_url: &str) -> Metainfo {
        Metainfo::from_bytes(&self.torrent_bytes_with_tracker(tracker_url)).expect("valid torrent")
    }

    fn num_pieces(&self) -> usize {
        self.meta.num_pieces()
    }
}

struct MockTracker {
    addr: SocketAddr,
    task: JoinHandle<()>,
}

impl MockTracker {
    async fn spawn(peers: Vec<SocketAddr>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let mut compact = Vec::with_capacity(peers.len() * 6);
            for p in &peers {
                let SocketAddr::V4(v4) = p else {
                    panic!("expected ipv4 peer");
                };
                compact.extend_from_slice(&v4.ip().octets());
                compact.extend_from_slice(&v4.port().to_be_bytes());
            }
            let mut dict = BTreeMap::new();
            dict.insert(b"interval".to_vec(), BencodeValue::Int(60));
            dict.insert(b"complete".to_vec(), BencodeValue::Int(peers.len() as i64));
            dict.insert(b"incomplete".to_vec(), BencodeValue::Int(0));
            dict.insert(b"peers".to_vec(), BencodeValue::Bytes(compact));
            let body = BencodeValue::Dict(dict).encode();
            let header = format!("HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());

            while let Ok((mut sock, _)) = listener.accept().await {
                let hdr = header.clone();
                let b = body.clone();
                tokio::spawn(async move {
                    let mut req_buf = [0u8; 2048];
                    let _ = sock.read(&mut req_buf).await;
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(&b).await;
                    let _ = sock.flush().await;
                });
            }
        });
        Self { addr, task }
    }

    fn url(&self) -> String {
        format!("http://{}/announce", self.addr)
    }
}

impl Drop for MockTracker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Clone, Copy)]
enum SeederMode {
    Fast,
    Stalled,
}

struct MockSeeder {
    addr: SocketAddr,
    metadata_requests: Arc<AtomicUsize>,
    requested_pieces: Arc<Mutex<Vec<u32>>>,
    task: JoinHandle<()>,
}

impl MockSeeder {
    async fn spawn(fixture: &MultiFileFixture, peer_id: [u8; 20], mode: SeederMode) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let info_hash = fixture.info_hash;
        let info_bytes = Arc::new(fixture.info_bytes.clone());
        let payload = Arc::new(fixture.payload.clone());
        let piece_len = fixture.piece_len;
        let num_pieces = fixture.num_pieces();
        let metadata_requests = Arc::new(AtomicUsize::new(0));
        let requested_pieces = Arc::new(Mutex::new(Vec::new()));

        let meta_reqs_bg = Arc::clone(&metadata_requests);
        let req_pieces_bg = Arc::clone(&requested_pieces);

        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let info_bytes = Arc::clone(&info_bytes);
                let payload = Arc::clone(&payload);
                let meta_reqs = Arc::clone(&meta_reqs_bg);
                let req_pieces = Arc::clone(&req_pieces_bg);

                tokio::spawn(async move {
                    let Ok(mut conn) = PeerConnection::accept(stream, info_hash, peer_id).await
                    else {
                        return;
                    };

                    // Send full Bitfield first (BEP 3), then BEP 10 extended handshake.
                    let mut bf = Bitfield::new(num_pieces);
                    for i in 0..num_pieces {
                        bf.set_piece(i);
                    }
                    if conn
                        .send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
                        .await
                        .is_err()
                    {
                        return;
                    }
                    let mut remote_ut_metadata_id = LOCAL_UT_METADATA_ID;
                    if conn.remote_supports_extensions() {
                        let ext = ExtendedHandshake::local(Some(info_bytes.len()));
                        let _ = conn
                            .send(&PeerMessage::Extended {
                                id: EXTENDED_HANDSHAKE_ID,
                                payload: ext.encode(),
                            })
                            .await;
                    }

                    while let Ok(msg) = conn.recv().await {
                        match msg {
                            PeerMessage::Extended {
                                id: EXTENDED_HANDSHAKE_ID,
                                payload: ext_payload,
                            } => {
                                if let Ok(hs) = ExtendedHandshake::decode(&ext_payload) {
                                    if let Some(id) = hs.ut_metadata {
                                        remote_ut_metadata_id = id;
                                    }
                                }
                            }
                            PeerMessage::Extended {
                                id,
                                payload: ext_payload,
                            } if id == LOCAL_UT_METADATA_ID => {
                                if let Ok(MetadataMessage::Request { piece }) =
                                    MetadataMessage::decode(&ext_payload)
                                {
                                    meta_reqs.fetch_add(1, Ordering::SeqCst);
                                    let start = (piece as usize) * METADATA_PIECE_SIZE;
                                    let end = (start + METADATA_PIECE_SIZE).min(info_bytes.len());
                                    let reply = if start < info_bytes.len() {
                                        MetadataMessage::Data {
                                            piece,
                                            total_size: info_bytes.len(),
                                            data: info_bytes[start..end].to_vec(),
                                        }
                                    } else {
                                        MetadataMessage::Reject { piece }
                                    };
                                    let _ = conn
                                        .send(&PeerMessage::Extended {
                                            id: remote_ut_metadata_id,
                                            payload: reply.encode(),
                                        })
                                        .await;
                                }
                            }
                            PeerMessage::Interested => {
                                if conn.send(&PeerMessage::Unchoke).await.is_err() {
                                    break;
                                }
                            }
                            PeerMessage::Request {
                                index,
                                begin,
                                length,
                            } => {
                                if let Ok(mut guard) = req_pieces.lock() {
                                    guard.push(index);
                                }
                                if matches!(mode, SeederMode::Stalled) {
                                    // Intentionally never answer Request to simulate a stalled peer.
                                    continue;
                                }
                                let start = (index as usize) * piece_len + (begin as usize);
                                let end = start + (length as usize);
                                if end <= payload.len()
                                    && conn
                                        .send(&PeerMessage::Piece {
                                            index,
                                            begin,
                                            block: payload[start..end].to_vec(),
                                        })
                                        .await
                                        .is_err()
                                {
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                });
            }
        });

        Self {
            addr,
            metadata_requests,
            requested_pieces,
            task,
        }
    }
}

impl Drop for MockSeeder {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "peercraft-char-{prefix}-{}-{nanos}",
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

fn deterministic_bytes(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (((i.wrapping_mul(37)) ^ (seed as usize).wrapping_mul(13)) % 251) as u8)
        .collect()
}

fn percent_encode_tracker(url: &str) -> String {
    url.replace(':', "%3A").replace('/', "%2F")
}

/// 1. Verifies BEP 9/10 metadata resolution from a magnet link + mock peer,
///    checks exact file names/sizes/info-hash, and verifies `AddResolvedTorrent`
///    starts downloading immediately without re-fetching metadata.
#[tokio::test]
async fn characterize_magnet_metadata_fetch_and_resolved_start() {
    let fixture = MultiFileFixture::new(
        "magnet_bundle",
        16_384,
        vec![
            (vec!["docs", "readme.txt"], deterministic_bytes(9_500, 1)),
            (vec!["data", "chunk.bin"], deterministic_bytes(27_000, 2)),
        ],
    );

    let seeder = MockSeeder::spawn(&fixture, *b"-qB4650-META00000001", SeederMode::Fast).await;
    let tracker = MockTracker::spawn(vec![seeder.addr]).await;

    let magnet_uri = format!(
        "magnet:?xt=urn:btih:{}&dn=magnet_bundle&tr={}",
        fixture.info_hash.to_hex(),
        percent_encode_tracker(&tracker.url())
    );

    let tmp = TempDirGuard::new("magnet");
    let engine = TorrentEngine::spawn(0);
    let mut events = engine.subscribe_events();

    // Step A: Preview metadata via BEP 10/9
    let (resolved_meta, resolved_info_bytes) =
        timeout(Duration::from_secs(10), engine.preview_magnet(magnet_uri))
            .await
            .expect("metadata preview timed out")
            .expect("preview channel closed")
            .expect("metadata preview should succeed");

    assert_eq!(resolved_meta.info_hash, fixture.info_hash);
    assert_eq!(resolved_meta.info.name, "magnet_bundle");
    assert_eq!(resolved_info_bytes, fixture.info_bytes);
    match &resolved_meta.info.mode {
        FileMode::MultiFile { files } => {
            assert_eq!(files.len(), 2);
            assert_eq!(files[0].path, vec!["docs", "readme.txt"]);
            assert_eq!(files[0].length, 9_500);
            assert_eq!(files[1].path, vec!["data", "chunk.bin"]);
            assert_eq!(files[1].length, 27_000);
        }
        FileMode::SingleFile { .. } => panic!("expected multi-file metadata"),
    }

    let meta_reqs_after_preview = seeder.metadata_requests.load(Ordering::SeqCst);
    assert!(
        meta_reqs_after_preview > 0,
        "preview_magnet must fetch metadata over BEP 9"
    );

    // Step B: AddResolvedTorrent starts downloading immediately without re-fetching metadata
    engine
        .send(EngineCommand::AddResolvedTorrent {
            meta: Box::new(resolved_meta),
            info_bytes: resolved_info_bytes,
            options: AddTorrentOptions {
                download_dir: tmp.0.clone(),
                skip_hash_check: true,
                ..AddTorrentOptions::default()
            },
        })
        .await
        .unwrap();

    timeout(Duration::from_secs(10), async {
        loop {
            match events.recv().await.unwrap() {
                EngineEvent::StatusChanged {
                    info_hash,
                    status: TorrentStatus::Seeding,
                } if info_hash == fixture.info_hash => break,
                EngineEvent::Error { message, .. } => panic!("unexpected engine error: {message}"),
                _ => {}
            }
        }
    })
    .await
    .expect("resolved torrent should finish downloading promptly");

    // Confirm zero extra BEP 9 metadata requests occurred after AddResolvedTorrent
    assert_eq!(
        seeder.metadata_requests.load(Ordering::SeqCst),
        meta_reqs_after_preview,
        "AddResolvedTorrent must not re-fetch metadata"
    );

    // Confirm downloaded files match byte-for-byte
    for (rel_parts, expected) in &fixture.files {
        let mut p = tmp.0.join(&fixture.root_name);
        for seg in rel_parts {
            p.push(seg);
        }
        let actual = fs::read(&p).expect("downloaded file should exist");
        assert_eq!(&actual, expected);
    }

    engine.send(EngineCommand::Shutdown).await.unwrap();
}

/// 2. Downloads a multi-file, multi-piece fixture from 2 concurrent mock seeders,
///    verifies every file on disk matches exact original bytes, and verifies
///    progress == 100% and down_speed drops to 0 on completion.
#[tokio::test]
async fn characterize_multi_file_download_integrity() {
    let fixture = MultiFileFixture::new(
        "multi_integrity",
        16_384,
        vec![
            (vec!["alpha.bin"], deterministic_bytes(25_000, 10)),
            (vec!["nested", "beta.bin"], deterministic_bytes(41_000, 20)),
            (
                vec!["nested", "deep", "gamma.bin"],
                deterministic_bytes(32_304, 30),
            ),
        ],
    );
    assert_eq!(fixture.num_pieces(), 6);

    let seeder_a = MockSeeder::spawn(&fixture, *b"-qB4650-SEEDA0000001", SeederMode::Fast).await;
    let seeder_b = MockSeeder::spawn(&fixture, *b"-qB4650-SEEDB0000002", SeederMode::Fast).await;
    let tracker = MockTracker::spawn(vec![seeder_a.addr, seeder_b.addr]).await;

    let tmp = TempDirGuard::new("multi-file");
    let engine = TorrentEngine::spawn(0);
    let mut events = engine.subscribe_events();

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: fixture.torrent_bytes_with_tracker(&tracker.url()),
            download_dir: tmp.0.clone(),
        })
        .await
        .unwrap();

    let mut verified = HashSet::new();
    timeout(Duration::from_secs(10), async {
        loop {
            match events.recv().await.unwrap() {
                EngineEvent::PieceVerified {
                    info_hash,
                    piece_index,
                } if info_hash == fixture.info_hash => {
                    verified.insert(piece_index);
                }
                EngineEvent::StatusChanged {
                    info_hash,
                    status: TorrentStatus::Seeding,
                } if info_hash == fixture.info_hash => break,
                EngineEvent::Error { message, .. } => panic!("unexpected engine error: {message}"),
                _ => {}
            }
        }
    })
    .await
    .expect("multi-file download from 2 seeders should complete promptly");

    assert_eq!(verified.len(), fixture.num_pieces());

    for (rel_parts, expected) in &fixture.files {
        let mut p = tmp.0.join(&fixture.root_name);
        for seg in rel_parts {
            p.push(seg);
        }
        let actual = fs::read(&p).expect("file should exist on disk");
        assert_eq!(&actual, expected, "byte mismatch for {}", p.display());
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
    let snap = engine.current_snapshot();
    assert_eq!(snap.torrents.len(), 1);
    let t = &snap.torrents[0];
    assert_eq!(t.status, TorrentStatus::Seeding);
    assert!((t.progress - 1.0).abs() < f32::EPSILON);
    assert_eq!(t.completed_pieces, fixture.num_pieces());
    assert_eq!(
        t.download_rate_bps, 0,
        "down_speed must drop to 0 on completion"
    );

    engine.send(EngineCommand::Shutdown).await.unwrap();
}

/// 3. Marks one file as deselected, verifies selected files download byte-for-byte intact
///    and the torrent completes its wanted pieces without downloading the deselected file's
///    exclusive pieces.
#[tokio::test]
async fn characterize_selective_file_download() {
    // Each file is exactly 2 pieces (32,768 bytes) so file 1 owns exclusive pieces 2 and 3.
    let fixture = MultiFileFixture::new(
        "selective_bundle",
        16_384,
        vec![
            (vec!["keep_a.bin"], deterministic_bytes(32_768, 41)),
            (vec!["skip_me.bin"], deterministic_bytes(32_768, 42)),
            (vec!["keep_b.bin"], deterministic_bytes(32_768, 43)),
        ],
    );
    assert_eq!(fixture.num_pieces(), 6);

    let seeder = MockSeeder::spawn(&fixture, *b"-qB4650-SELECT000001", SeederMode::Fast).await;
    let tracker = MockTracker::spawn(vec![seeder.addr]).await;

    let tmp = TempDirGuard::new("selective");
    let engine = TorrentEngine::spawn(0);
    let mut events = engine.subscribe_events();

    let meta_with_tr = fixture.meta_with_tracker(&tracker.url());
    engine
        .send(EngineCommand::AddResolvedTorrent {
            meta: Box::new(meta_with_tr),
            info_bytes: fixture.info_bytes.clone(),
            options: AddTorrentOptions {
                download_dir: tmp.0.clone(),
                skip_hash_check: true,
                selected_files: vec![true, false, true],
                ..AddTorrentOptions::default()
            },
        })
        .await
        .unwrap();

    let wanted: HashSet<u32> = [0, 1, 4, 5].into_iter().collect();
    let mut verified: HashSet<u32> = HashSet::new();

    timeout(Duration::from_secs(10), async {
        while verified != wanted {
            match events.recv().await.unwrap() {
                EngineEvent::PieceVerified {
                    info_hash,
                    piece_index,
                } if info_hash == fixture.info_hash => {
                    assert!(
                        wanted.contains(&piece_index),
                        "unexpectedly downloaded excluded piece {piece_index}"
                    );
                    verified.insert(piece_index);
                }
                EngineEvent::Error { message, .. } => panic!("unexpected engine error: {message}"),
                _ => {}
            }
        }
    })
    .await
    .expect("wanted pieces should finish promptly");

    // Allow a brief window to confirm excluded pieces are never requested afterwards.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let root = tmp.0.join(&fixture.root_name);
    assert_eq!(
        fs::read(root.join("keep_a.bin")).unwrap(),
        fixture.files[0].1
    );
    assert_eq!(
        fs::read(root.join("keep_b.bin")).unwrap(),
        fixture.files[2].1
    );
    assert!(
        !root.join("skip_me.bin").exists(),
        "deselected file should not be written to disk"
    );

    let snap = engine.current_snapshot();
    let t = &snap.torrents[0];
    for idx in [0usize, 1, 4, 5] {
        assert!(t.pieces.has_piece(idx), "wanted piece {idx} should be set");
    }
    for idx in [2usize, 3] {
        assert!(
            !t.pieces.has_piece(idx),
            "excluded piece {idx} must not be downloaded"
        );
    }
    {
        let reqs = seeder.requested_pieces.lock().unwrap();
        assert!(
            !reqs.contains(&2) && !reqs.contains(&3),
            "seeder should never have received requests for excluded pieces 2 or 3"
        );
    }

    engine.send(EngineCommand::Shutdown).await.unwrap();
}

/// 4. Pairs 1 fast mock seeder with 1 stalled mock peer (that unchokes but never answers Request),
///    verifying the download still finishes cleanly at 100% via endgame/timeout fallback.
#[tokio::test]
async fn characterize_endgame_recovers_from_stalled_peer() {
    let fixture = MultiFileFixture::new(
        "endgame_bundle",
        16_384,
        vec![
            (vec!["part1.bin"], deterministic_bytes(32_768, 71)),
            (vec!["part2.bin"], deterministic_bytes(32_768, 72)),
        ],
    );
    assert_eq!(fixture.num_pieces(), 4);

    // Put the stalled peer first in the tracker list so it is guaranteed to be dialed immediately.
    let stalled_peer =
        MockSeeder::spawn(&fixture, *b"-qB4650-STALL0000001", SeederMode::Stalled).await;
    let fast_seeder = MockSeeder::spawn(&fixture, *b"-qB4650-FAST00000002", SeederMode::Fast).await;
    let tracker = MockTracker::spawn(vec![stalled_peer.addr, fast_seeder.addr]).await;

    let tmp = TempDirGuard::new("endgame");
    let engine = TorrentEngine::spawn(0);
    let mut events = engine.subscribe_events();

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: fixture.torrent_bytes_with_tracker(&tracker.url()),
            download_dir: tmp.0.clone(),
        })
        .await
        .unwrap();

    timeout(Duration::from_secs(25), async {
        loop {
            match events.recv().await.unwrap() {
                EngineEvent::StatusChanged {
                    info_hash,
                    status: TorrentStatus::Seeding,
                } if info_hash == fixture.info_hash => break,
                EngineEvent::Error { message, .. } => panic!("unexpected engine error: {message}"),
                _ => {}
            }
        }
    })
    .await
    .expect("download should recover from stalled peer via endgame/timeout and reach 100%");

    for (rel_parts, expected) in &fixture.files {
        let mut p = tmp.0.join(&fixture.root_name);
        for seg in rel_parts {
            p.push(seg);
        }
        let actual = fs::read(&p).expect("downloaded file should exist");
        assert_eq!(&actual, expected);
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
    let snap = engine.current_snapshot();
    assert_eq!(snap.torrents[0].status, TorrentStatus::Seeding);
    assert!((snap.torrents[0].progress - 1.0).abs() < f32::EPSILON);
    assert_eq!(snap.torrents[0].download_rate_bps, 0);

    engine.send(EngineCommand::Shutdown).await.unwrap();
}

/// 5. Regression test: adds a torrent in Paused state (`start_torrent: false`, `skip_hash_check: false`)
///    alongside an active torrent so its Checking worker runs and exits into Paused, then sends a
///    SINGLE `Resume` (Start) command without any Pause/Stop cycle and asserts it immediately
///    starts downloading and finishes at 100%.
#[tokio::test]
async fn characterize_start_paused_torrent_after_checking_without_pause_cycle() {
    let fixture_active = MultiFileFixture::new(
        "active_neighbor",
        16_384,
        vec![(vec!["neighbor.bin"], deterministic_bytes(32_768, 81))],
    );
    let fixture_paused = MultiFileFixture::new(
        "paused_target",
        16_384,
        vec![(vec!["target.bin"], deterministic_bytes(32_768, 82))],
    );

    let seeder_active =
        MockSeeder::spawn(&fixture_active, *b"-qB4650-NEIGH0000001", SeederMode::Fast).await;
    let seeder_paused =
        MockSeeder::spawn(&fixture_paused, *b"-qB4650-PAUSED000001", SeederMode::Fast).await;
    let tracker_active = MockTracker::spawn(vec![seeder_active.addr]).await;
    let tracker_paused = MockTracker::spawn(vec![seeder_paused.addr]).await;

    let tmp = TempDirGuard::new("resume-paused");
    let engine = TorrentEngine::spawn(0);
    let mut events = engine.subscribe_events();

    // Start an active neighbor torrent first
    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: fixture_active.torrent_bytes_with_tracker(&tracker_active.url()),
            download_dir: tmp.0.clone(),
        })
        .await
        .unwrap();

    // Add target torrent in Paused state with hash-checking enabled (the exact startup-restore path
    // where the checking worker exits into Paused leaving a finished JoinHandle).
    let paused_meta = fixture_paused.meta_with_tracker(&tracker_paused.url());
    engine
        .send(EngineCommand::AddResolvedTorrent {
            meta: Box::new(paused_meta),
            info_bytes: fixture_paused.info_bytes.clone(),
            options: AddTorrentOptions {
                download_dir: tmp.0.clone(),
                start_torrent: false,
                skip_hash_check: false,
                ..AddTorrentOptions::default()
            },
        })
        .await
        .unwrap();

    // Wait until the target torrent finishes Checking and settles in Paused.
    timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(EngineEvent::StatusChanged {
                info_hash,
                status: TorrentStatus::Paused,
            }) = events.recv().await
            {
                if info_hash == fixture_paused.info_hash {
                    break;
                }
            }
        }
    })
    .await
    .expect("target torrent should finish Checking and enter Paused");

    // Send a SINGLE Start/Resume command (no Pause/Stop cycle!) and assert it downloads to 100%.
    engine
        .send(EngineCommand::Resume(fixture_paused.info_hash))
        .await
        .unwrap();

    timeout(Duration::from_secs(10), async {
        loop {
            match events.recv().await.unwrap() {
                EngineEvent::StatusChanged {
                    info_hash,
                    status: TorrentStatus::Seeding,
                } if info_hash == fixture_paused.info_hash => break,
                EngineEvent::Error {
                    info_hash: Some(h),
                    message,
                } if h == fixture_paused.info_hash => {
                    panic!("unexpected error for resumed torrent: {message}")
                }
                _ => {}
            }
        }
    })
    .await
    .expect("single Resume command must start downloading immediately without Pause/Stop cycle");

    let downloaded = fs::read(tmp.0.join("paused_target").join("target.bin"))
        .expect("resumed torrent file should exist on disk");
    assert_eq!(downloaded, fixture_paused.files[0].1);

    engine.send(EngineCommand::Shutdown).await.unwrap();
}

/// 6. True block-level endgame race: a slow peer serves block 0 of a 4-block (64 KiB) final
///    piece and stalls on blocks 1..3; a fast peer connects mid-piece, completes the remaining
///    blocks in endgame mode well below `PIECE_BLOCK_TIMEOUT` (12s), the slow peer receives
///    `PeerMessage::Cancel` for all stalled blocks, and a late duplicate block sent by the slow
///    peer is routed to overhead without inflating verified payload bytes.
#[tokio::test]
async fn characterize_block_level_endgame_mid_piece_cancel_and_duplicate_discard() {
    let piece_len = 65_536usize; // 4 x 16 KiB blocks
    let fixture = MultiFileFixture::new(
        "endgame_block_race",
        piece_len,
        vec![(vec!["final_piece.bin"], deterministic_bytes(piece_len, 99))],
    );
    assert_eq!(fixture.num_pieces(), 1);
    let info_hash = fixture.info_hash;
    let payload = fixture.payload.clone();

    let slow_stalled_notify = Arc::new(Notify::new());
    let slow_cancels: Arc<Mutex<Vec<(u32, u32, u32)>>> = Arc::new(Mutex::new(Vec::new()));
    let fast_requests: Arc<Mutex<Vec<(u32, u32, u32)>>> = Arc::new(Mutex::new(Vec::new()));

    // Slow peer: answers block 0 (begin == 0), stalls on blocks 1..3, records all Cancel
    // messages, and injects a late duplicate Piece for the first cancelled block.
    let slow_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let slow_addr = slow_listener.local_addr().unwrap();
    let slow_payload = payload.clone();
    let slow_notify_bg = Arc::clone(&slow_stalled_notify);
    let slow_cancels_bg = Arc::clone(&slow_cancels);
    let slow_task = tokio::spawn(async move {
        let Ok((stream, _)) = slow_listener.accept().await else {
            return;
        };
        let Ok(mut conn) =
            PeerConnection::accept(stream, info_hash, *b"-qB4650-SLOWEND00001").await
        else {
            return;
        };
        let mut bf = Bitfield::new(1);
        bf.set_piece(0);
        let _ = conn
            .send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
            .await;
        let _ = conn.send(&PeerMessage::Unchoke).await;

        let mut seen_requests = 0usize;
        let mut sent_duplicate = false;
        while let Ok(msg) = conn.recv().await {
            match msg {
                PeerMessage::Request {
                    index,
                    begin,
                    length,
                } => {
                    seen_requests += 1;
                    if index == 0 && begin == 0 {
                        let end = (begin as usize + length as usize).min(slow_payload.len());
                        let _ = conn
                            .send(&PeerMessage::Piece {
                                index,
                                begin,
                                block: slow_payload[begin as usize..end].to_vec(),
                            })
                            .await;
                    }
                    // Once all 4 blocks of piece 0 have been requested and block 0 sent,
                    // wake up the fast peer so it enters mid-piece endgame.
                    if seen_requests == 4 {
                        slow_notify_bg.notify_one();
                    }
                }
                PeerMessage::Cancel {
                    index,
                    begin,
                    length,
                } => {
                    slow_cancels_bg.lock().unwrap().push((index, begin, length));
                    // Simulate a late duplicate block that crossed the Cancel on the wire.
                    if !sent_duplicate {
                        sent_duplicate = true;
                        let end = (begin as usize + length as usize).min(slow_payload.len());
                        let _ = conn
                            .send(&PeerMessage::Piece {
                                index,
                                begin,
                                block: slow_payload[begin as usize..end].to_vec(),
                            })
                            .await;
                    }
                }
                _ => {}
            }
        }
    });

    // Fast peer: connects alongside slow peer, holds Unchoke until slow peer is stalled
    // mid-piece, then unchokes and serves every requested block immediately.
    let fast_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fast_addr = fast_listener.local_addr().unwrap();
    let fast_payload = payload.clone();
    let fast_notify_bg = Arc::clone(&slow_stalled_notify);
    let fast_requests_bg = Arc::clone(&fast_requests);
    let fast_task = tokio::spawn(async move {
        let Ok((stream, _)) = fast_listener.accept().await else {
            return;
        };
        let Ok(mut conn) =
            PeerConnection::accept(stream, info_hash, *b"-qB4650-FASTEND00002").await
        else {
            return;
        };
        let mut bf = Bitfield::new(1);
        bf.set_piece(0);
        let _ = conn
            .send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
            .await;

        // Wait until slow peer is holding piece 0 mid-piece (with block 0 sent & blocks 1..3 stalled).
        fast_notify_bg.notified().await;
        // Brief yield so engine processes slow peer's block 0 before fast peer unchokes.
        tokio::time::sleep(Duration::from_millis(60)).await;
        let _ = conn.send(&PeerMessage::Unchoke).await;

        while let Ok(msg) = conn.recv().await {
            if let PeerMessage::Request {
                index,
                begin,
                length,
            } = msg
            {
                fast_requests_bg
                    .lock()
                    .unwrap()
                    .push((index, begin, length));
                let start = (index as usize) * piece_len + (begin as usize);
                let end = (start + length as usize).min(fast_payload.len());
                if start < end
                    && conn
                        .send(&PeerMessage::Piece {
                            index,
                            begin,
                            block: fast_payload[start..end].to_vec(),
                        })
                        .await
                        .is_err()
                {
                    break;
                }
            }
        }
    });

    let tracker = MockTracker::spawn(vec![slow_addr, fast_addr]).await;
    let tmp = TempDirGuard::new("endgame-block-race");
    let engine = TorrentEngine::spawn(0);
    let mut events = engine.subscribe_events();
    let mut snap_rx = engine.snapshots();

    engine
        .send(EngineCommand::UpdateSettings(Box::new(EngineSettings {
            enable_upnp: false,
            enable_nat_pmp: false,
            enable_dht: false,
            enable_lpd: false,
            enable_utp: false,
            transport_mode: TransportMode::TcpOnly,
            ..EngineSettings::default()
        })))
        .await
        .unwrap();
    timeout(Duration::from_secs(2), async {
        while let Ok(ev) = events.recv().await {
            if let EngineEvent::Log { message, .. } = ev {
                if message.contains("[settings] updated") {
                    break;
                }
            }
        }
    })
    .await
    .expect("settings update should be logged");

    let started = Instant::now();
    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: fixture.torrent_bytes_with_tracker(&tracker.url()),
            download_dir: tmp.0.clone(),
        })
        .await
        .unwrap();

    // Must complete well below `PIECE_BLOCK_TIMEOUT` (12s), proving endgame completed
    // without waiting for the stalled peer to time out.
    timeout(Duration::from_secs(4), async {
        loop {
            match events.recv().await.unwrap() {
                EngineEvent::StatusChanged {
                    info_hash: ih,
                    status: TorrentStatus::Seeding,
                } if ih == info_hash => break,
                EngineEvent::Error { message, .. } => panic!("unexpected engine error: {message}"),
                _ => {}
            }
        }
    })
    .await
    .expect("endgame race must finish well before the 12s PIECE_BLOCK_TIMEOUT");

    assert!(
        started.elapsed() < Duration::from_secs(4),
        "expected rapid endgame completion, took {:?}",
        started.elapsed()
    );

    // Poll until slow peer has received Cancel for all 3 stalled blocks (16 KiB, 32 KiB, 48 KiB).
    let expected_stalled_begins = [16_384u32, 32_768u32, 49_152u32];
    timeout(Duration::from_secs(3), async {
        loop {
            let got: HashSet<u32> = slow_cancels
                .lock()
                .unwrap()
                .iter()
                .filter(|&&(idx, _, len)| idx == 0 && len == 16_384)
                .map(|&(_, begin, _)| begin)
                .collect();
            if expected_stalled_begins.iter().all(|b| got.contains(b)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("slow peer must receive PeerMessage::Cancel for every stalled block");

    // Fast peer must have requested all 3 remaining stalled blocks (and skipped block 0).
    let fast_begins: HashSet<u32> = fast_requests
        .lock()
        .unwrap()
        .iter()
        .filter(|&&(idx, _, len)| idx == 0 && len == 16_384)
        .map(|&(_, begin, _)| begin)
        .collect();
    for b in expected_stalled_begins {
        assert!(
            fast_begins.contains(&b),
            "fast peer should have requested stalled block at begin={b}, got {fast_begins:?}"
        );
    }

    // Verify 100% file integrity on disk.
    let actual = fs::read(tmp.0.join(&fixture.root_name).join("final_piece.bin"))
        .expect("downloaded file should exist");
    assert_eq!(actual, payload);

    // Wait for the metrics snapshot tick to account for the discarded late duplicate block
    // and verify it was routed to overhead without inflating verified payload bytes.
    let final_snap = timeout(Duration::from_secs(3), async {
        loop {
            let s = snap_rx.borrow().clone();
            if s.overhead_down_bytes >= 16_384 && s.payload_down_bytes == piece_len as u64 {
                return s;
            }
            snap_rx.changed().await.expect("snapshot channel open");
        }
    })
    .await
    .expect(
        "discarded late duplicate block should be credited to overhead while payload stays exact",
    );

    assert_eq!(final_snap.torrents[0].status, TorrentStatus::Seeding);
    assert_eq!(final_snap.torrents[0].downloaded_bytes, piece_len as u64);
    assert_eq!(final_snap.payload_down_bytes, piece_len as u64);
    assert!(final_snap.overhead_down_bytes >= 16_384);

    slow_task.abort();
    fast_task.abort();
    engine.send(EngineCommand::Shutdown).await.unwrap();
}
