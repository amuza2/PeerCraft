use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bt_core::{
    sha1, BencodeValue, Bitfield, EngineCommand, EngineEvent, EngineSettings, InfoHash, Metainfo,
    PeerMessage, TorrentStatus, TransportMode,
};
use bt_engine::{EngineHandle, TorrentEngine};
use bt_net::{PeerConnection, PeerStream, UtpMux};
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

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn test_settings(mode: TransportMode, down_kbps: u64, up_kbps: u64) -> EngineSettings {
    EngineSettings {
        enable_upnp: false,
        enable_nat_pmp: false,
        enable_dht: false,
        enable_dht_new_torrents: false,
        enable_lpd: false,
        enable_utp: mode != TransportMode::TcpOnly,
        transport_mode: mode,
        max_download_kbps: down_kbps,
        max_upload_kbps: up_kbps,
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
    let expected_down = if settings.max_download_kbps == 0 {
        "down: unlimited".to_owned()
    } else {
        format!("down: {} kB/s", settings.max_download_kbps)
    };
    let expected_up = if settings.max_upload_kbps == 0 {
        "up: unlimited".to_owned()
    } else {
        format!("up: {} kB/s", settings.max_upload_kbps)
    };
    engine
        .send(EngineCommand::UpdateSettings(Box::new(settings)))
        .await
        .expect("send UpdateSettings");
    timeout(Duration::from_secs(3), async {
        while let Ok(ev) = events.recv().await {
            if let EngineEvent::Log { message, .. } = ev {
                if message.contains("[settings] updated")
                    && message.contains(&expected_down)
                    && message.contains(&expected_up)
                {
                    break;
                }
            }
        }
    })
    .await
    .expect("UpdateSettings should be confirmed via EngineEvent::Log");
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
enum ListenKind {
    DualStack,
    TcpOnly,
    UtpOnly,
}

#[derive(Clone, Copy, Default)]
struct SeederBehavior {
    block_delay: Option<Duration>,
    corrupt_blocks: bool,
}

struct MockSeeder {
    addr: SocketAddr,
    tcp_accepts: Arc<AtomicUsize>,
    utp_accepts: Arc<AtomicUsize>,
    utp_mux: Option<UtpMux>,
    tasks: Vec<JoinHandle<()>>,
}

impl MockSeeder {
    async fn spawn(
        kind: ListenKind,
        info_hash: InfoHash,
        payload: Vec<u8>,
        piece_len: usize,
        peer_id: [u8; 20],
        behavior: SeederBehavior,
    ) -> Self {
        let (addr, tcp_listener, utp_pair) = match kind {
            ListenKind::TcpOnly => {
                let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let a = l.local_addr().unwrap();
                (a, Some(l), None)
            }
            ListenKind::UtpOnly => {
                let (mux, rx) = UtpMux::bind("127.0.0.1:0").await.unwrap();
                let a = mux.local_addr();
                (a, None, Some((mux, rx)))
            }
            ListenKind::DualStack => {
                // Bind TCP + uTP on the exact same localhost port so transport preference is tested cleanly.
                let mut bound = None;
                for _ in 0..32 {
                    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let a = l.local_addr().unwrap();
                    if let Ok((mux, rx)) = UtpMux::bind(a).await {
                        bound = Some((a, l, mux, rx));
                        break;
                    }
                }
                let (a, l, mux, rx) = bound.expect("bind dual-stack TCP+uTP localhost port");
                (a, Some(l), Some((mux, rx)))
            }
        };

        let payload = Arc::new(payload);
        let num_pieces = payload.len().div_ceil(piece_len);
        let tcp_accepts = Arc::new(AtomicUsize::new(0));
        let utp_accepts = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();

        if let Some(listener) = tcp_listener {
            let payload_bg = Arc::clone(&payload);
            let accepts_bg = Arc::clone(&tcp_accepts);
            tasks.push(tokio::spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    let payload_c = Arc::clone(&payload_bg);
                    let accepts_c = Arc::clone(&accepts_bg);
                    tokio::spawn(async move {
                        let Ok(conn) = PeerConnection::accept_stream(
                            PeerStream::Tcp(stream),
                            info_hash,
                            peer_id,
                        )
                        .await
                        else {
                            return;
                        };
                        accepts_c.fetch_add(1, Ordering::Relaxed);
                        serve_seeder_conn(conn, payload_c, piece_len, num_pieces, behavior).await;
                    });
                }
            }));
        }

        let utp_mux = if let Some((mux, mut accept_rx)) = utp_pair {
            let payload_bg = Arc::clone(&payload);
            let accepts_bg = Arc::clone(&utp_accepts);
            tasks.push(tokio::spawn(async move {
                while let Some(stream) = accept_rx.recv().await {
                    let payload_c = Arc::clone(&payload_bg);
                    let accepts_c = Arc::clone(&accepts_bg);
                    tokio::spawn(async move {
                        let Ok(conn) = PeerConnection::accept_stream(
                            PeerStream::Utp(stream),
                            info_hash,
                            peer_id,
                        )
                        .await
                        else {
                            return;
                        };
                        accepts_c.fetch_add(1, Ordering::Relaxed);
                        serve_seeder_conn(conn, payload_c, piece_len, num_pieces, behavior).await;
                    });
                }
            }));
            Some(mux)
        } else {
            None
        };

        Self {
            addr,
            tcp_accepts,
            utp_accepts,
            utp_mux,
            tasks,
        }
    }
}

impl Drop for MockSeeder {
    fn drop(&mut self) {
        for t in &self.tasks {
            t.abort();
        }
        if let Some(ref mux) = self.utp_mux {
            mux.shutdown();
        }
    }
}

async fn serve_seeder_conn(
    mut conn: PeerConnection,
    payload: Arc<Vec<u8>>,
    piece_len: usize,
    num_pieces: usize,
    behavior: SeederBehavior,
) {
    let mut bf = Bitfield::new(num_pieces);
    for p in 0..num_pieces {
        bf.set_piece(p);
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
            if let Some(delay) = behavior.block_delay {
                tokio::time::sleep(delay).await;
            }
            let start = (index as usize) * piece_len + (begin as usize);
            let end = (start + (length as usize)).min(payload.len());
            if start < end {
                let mut block = payload[start..end].to_vec();
                if behavior.corrupt_blocks && !block.is_empty() {
                    block[0] ^= 0xFF;
                }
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
}

/// Runs a download to completion while recording the observed `PeerSnapshot.transport` label.
async fn run_download_observing_transport(
    mode: TransportMode,
    seeder_kind: ListenKind,
    file_name: &str,
) -> (Option<String>, usize, usize) {
    let piece_len = 65_536usize;
    let payload: Vec<u8> = (0..(piece_len * 4))
        .map(|i| ((i * 29 + 11) % 251) as u8)
        .collect();

    // First build with dummy URL to get info_hash, then bind tracker with real peer address.
    let (_, probe_meta) = build_single_file_torrent(
        file_name,
        &payload,
        piece_len,
        "http://127.0.0.1:1/announce",
    );
    let info_hash = probe_meta.info_hash;

    let seeder = MockSeeder::spawn(
        seeder_kind,
        info_hash,
        payload.clone(),
        piece_len,
        *b"-PC0001-CHARMODE0001",
        SeederBehavior {
            block_delay: Some(Duration::from_millis(15)),
            corrupt_blocks: false,
        },
    )
    .await;
    let tracker = MockTracker::spawn(vec![seeder.addr]).await;
    let (torrent_bytes, meta) =
        build_single_file_torrent(file_name, &payload, piece_len, &tracker.url());
    assert_eq!(meta.info_hash, info_hash);

    let tmp_dir = unique_temp_dir("transport-mode");
    let engine = TorrentEngine::spawn(0);
    let mut events = engine.subscribe_events();
    let mut snap_rx = engine.snapshots();

    apply_settings(&engine, &mut events, test_settings(mode, 0, 0)).await;

    let observed_transport = Arc::new(std::sync::Mutex::new(None::<String>));
    let obs_bg = Arc::clone(&observed_transport);
    let watcher = tokio::spawn(async move {
        while snap_rx.changed().await.is_ok() {
            let snap = snap_rx.borrow().clone();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if let Some(p) = t.peers.first() {
                    if !p.transport.is_empty() {
                        *obs_bg.lock().unwrap() = Some(p.transport.clone());
                    }
                }
            }
        }
    });

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: tmp_dir.clone(),
        })
        .await
        .unwrap();

    timeout(Duration::from_secs(10), async {
        while let Ok(ev) = events.recv().await {
            if let EngineEvent::StatusChanged {
                info_hash: ih,
                status: TorrentStatus::Seeding,
            } = ev
            {
                if ih == info_hash {
                    break;
                }
            }
        }
    })
    .await
    .expect("torrent should finish downloading and enter Seeding");

    watcher.abort();
    assert_eq!(fs::read(tmp_dir.join(file_name)).unwrap(), payload);

    let transport = observed_transport.lock().unwrap().clone();
    let tcp_accepts = seeder.tcp_accepts.load(Ordering::Relaxed);
    let utp_accepts = seeder.utp_accepts.load(Ordering::Relaxed);

    engine.send(EngineCommand::Shutdown).await.unwrap();
    let _ = fs::remove_dir_all(&tmp_dir);
    (transport, tcp_accepts, utp_accepts)
}

#[tokio::test]
async fn transport_mode_prefer_utp_uses_utp_and_falls_back_to_tcp() {
    // 1. Dual-stack peer -> PreferUtp must connect directly over uTP.
    let (transport, tcp_accepts, utp_accepts) = run_download_observing_transport(
        TransportMode::PreferUtp,
        ListenKind::DualStack,
        "prefer_utp_dual.bin",
    )
    .await;
    assert_eq!(transport.as_deref(), Some("uTP"));
    assert_eq!(utp_accepts, 1, "PreferUtp must use uTP on dual-stack peer");
    assert_eq!(
        tcp_accepts, 0,
        "PreferUtp must not fall back to TCP when uTP succeeds"
    );

    // 2. TCP-only peer -> PreferUtp must automatically fall back to TCP.
    let (transport, tcp_accepts, utp_accepts) = run_download_observing_transport(
        TransportMode::PreferUtp,
        ListenKind::TcpOnly,
        "prefer_utp_tcp_fallback.bin",
    )
    .await;
    assert_eq!(transport.as_deref(), Some("TCP"));
    assert_eq!(
        tcp_accepts, 1,
        "PreferUtp must fall back to TCP when peer speaks only TCP"
    );
    assert_eq!(utp_accepts, 0);
}

#[tokio::test]
async fn transport_mode_prefer_tcp_uses_tcp_and_falls_back_to_utp() {
    // 1. Dual-stack peer -> PreferTcp must connect directly over TCP.
    let (transport, tcp_accepts, utp_accepts) = run_download_observing_transport(
        TransportMode::PreferTcp,
        ListenKind::DualStack,
        "prefer_tcp_dual.bin",
    )
    .await;
    assert_eq!(transport.as_deref(), Some("TCP"));
    assert_eq!(tcp_accepts, 1, "PreferTcp must use TCP on dual-stack peer");
    assert_eq!(
        utp_accepts, 0,
        "PreferTcp must not fall back to uTP when TCP succeeds"
    );

    // 2. uTP-only peer -> PreferTcp must automatically fall back to uTP.
    let (transport, tcp_accepts, utp_accepts) = run_download_observing_transport(
        TransportMode::PreferTcp,
        ListenKind::UtpOnly,
        "prefer_tcp_utp_fallback.bin",
    )
    .await;
    assert_eq!(transport.as_deref(), Some("uTP"));
    assert_eq!(
        utp_accepts, 1,
        "PreferTcp must fall back to uTP when peer speaks only uTP"
    );
    assert_eq!(tcp_accepts, 0);
}

#[tokio::test]
async fn transport_mode_tcp_only_and_utp_only_strictly_enforce_selected_transport() {
    let piece_len = 65_536usize;
    let payload: Vec<u8> = (0..(piece_len * 2))
        .map(|i| ((i * 13 + 5) % 251) as u8)
        .collect();

    // 1. TcpOnly pointed at a uTP-only peer must NOT fall back to uTP.
    {
        let (_, probe) = build_single_file_torrent(
            "tcp_only.bin",
            &payload,
            piece_len,
            "http://127.0.0.1:1/announce",
        );
        let info_hash = probe.info_hash;
        let utp_seeder = MockSeeder::spawn(
            ListenKind::UtpOnly,
            info_hash,
            payload.clone(),
            piece_len,
            *b"-PC0001-UTPONLY00001",
            SeederBehavior::default(),
        )
        .await;
        let tracker = MockTracker::spawn(vec![utp_seeder.addr]).await;
        let (torrent_bytes, _) =
            build_single_file_torrent("tcp_only.bin", &payload, piece_len, &tracker.url());

        let tmp_dir = unique_temp_dir("tcp-only-strict");
        let engine = TorrentEngine::spawn(0);
        let mut events = engine.subscribe_events();
        apply_settings(
            &engine,
            &mut events,
            test_settings(TransportMode::TcpOnly, 0, 0),
        )
        .await;

        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(1_200)).await;
        assert_eq!(
            utp_seeder.utp_accepts.load(Ordering::Relaxed),
            0,
            "TcpOnly must never dial or fall back to uTP"
        );
        let snap = engine.current_snapshot();
        assert_eq!(snap.torrents[0].downloaded_bytes, 0);

        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    // 2. UtpOnly pointed at a TCP-only peer must NOT fall back to TCP (even past 2.5s uTP timeout).
    {
        let (_, probe) = build_single_file_torrent(
            "utp_only.bin",
            &payload,
            piece_len,
            "http://127.0.0.1:1/announce",
        );
        let info_hash = probe.info_hash;
        let tcp_seeder = MockSeeder::spawn(
            ListenKind::TcpOnly,
            info_hash,
            payload.clone(),
            piece_len,
            *b"-PC0001-TCPONLY00001",
            SeederBehavior::default(),
        )
        .await;
        let tracker = MockTracker::spawn(vec![tcp_seeder.addr]).await;
        let (torrent_bytes, _) =
            build_single_file_torrent("utp_only.bin", &payload, piece_len, &tracker.url());

        let tmp_dir = unique_temp_dir("utp-only-strict");
        let engine = TorrentEngine::spawn(0);
        let mut events = engine.subscribe_events();
        apply_settings(
            &engine,
            &mut events,
            test_settings(TransportMode::UtpOnly, 0, 0),
        )
        .await;

        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(3_100)).await;
        assert_eq!(
            tcp_seeder.tcp_accepts.load(Ordering::Relaxed),
            0,
            "UtpOnly must never fall back to TCP even after uTP connect timeout"
        );
        let snap = engine.current_snapshot();
        assert_eq!(snap.torrents[0].downloaded_bytes, 0);

        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }
}

/// Shared verifier for 1 MiB download at 200 KiB/s over either TCP or uTP.
async fn assert_download_200kbps_accuracy_and_smooth_telemetry(
    mode: TransportMode,
    seeder_kind: ListenKind,
    expected_transport: &str,
    file_name: &str,
) {
    let piece_len = 65_536usize;
    let num_pieces = 16usize; // 1 MiB across 64 * 16 KiB blocks
    let payload: Vec<u8> = (0..(piece_len * num_pieces))
        .map(|i| ((i * 37 + 19) % 251) as u8)
        .collect();

    let (_, probe) = build_single_file_torrent(
        file_name,
        &payload,
        piece_len,
        "http://127.0.0.1:1/announce",
    );
    let info_hash = probe.info_hash;

    let seeder = MockSeeder::spawn(
        seeder_kind,
        info_hash,
        payload.clone(),
        piece_len,
        *b"-PC0001-DL200K000001",
        SeederBehavior::default(),
    )
    .await;
    let tracker = MockTracker::spawn(vec![seeder.addr]).await;
    let (torrent_bytes, _) =
        build_single_file_torrent(file_name, &payload, piece_len, &tracker.url());

    let tmp_dir = unique_temp_dir("dl-200kbps");
    let engine = TorrentEngine::spawn(0);
    let mut events = engine.subscribe_events();
    apply_settings(&engine, &mut events, test_settings(mode, 200, 0)).await;

    // Periodically sample snapshot telemetry during transfer to confirm smooth sub-piece metering
    // (no multi-megabyte burst spikes) and verify peer transport label.
    let snap_engine = engine.clone();
    let samples = Arc::new(std::sync::Mutex::new(Vec::<u64>::new()));
    let observed_transport = Arc::new(std::sync::Mutex::new(None::<String>));
    let samples_bg = Arc::clone(&samples);
    let trans_bg = Arc::clone(&observed_transport);
    let sampler = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(100));
        loop {
            interval.tick().await;
            let snap = snap_engine.current_snapshot();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.download_rate_bps > 0 {
                    samples_bg.lock().unwrap().push(t.download_rate_bps);
                }
                if let Some(p) = t.peers.first() {
                    if !p.transport.is_empty() {
                        *trans_bg.lock().unwrap() = Some(p.transport.clone());
                    }
                }
            }
        }
    });

    let started_at = Instant::now();
    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: tmp_dir.clone(),
        })
        .await
        .unwrap();

    // Measure steady-state throughput between piece 2 (128 KiB, after 50 KiB burst)
    // and piece 12 (768 KiB) => 640 KiB at 200 KiB/s (~3.2s).
    let mut verified = 0usize;
    let mut t_piece2: Option<Instant> = None;
    let mut t_piece12: Option<Instant> = None;
    timeout(Duration::from_secs(12), async {
        while let Ok(ev) = events.recv().await {
            match ev {
                EngineEvent::PieceVerified { info_hash: ih, .. } if ih == info_hash => {
                    verified += 1;
                    if verified == 2 {
                        t_piece2 = Some(Instant::now());
                    } else if verified == 12 {
                        t_piece12 = Some(Instant::now());
                    }
                }
                EngineEvent::StatusChanged {
                    info_hash: ih,
                    status: TorrentStatus::Seeding,
                } if ih == info_hash => {
                    break;
                }
                _ => {}
            }
        }
    })
    .await
    .expect("1 MiB throttled transfer should complete within 12s");

    sampler.abort();

    let t2 = t_piece2.expect("piece 2 verified timestamp");
    let t12 = t_piece12.expect("piece 12 verified timestamp");
    let steady_secs = t12.saturating_duration_since(t2).as_secs_f64();
    let steady_kbps = ((10 * piece_len) as f64 / steady_secs) / 1024.0;
    assert!(
        (150.0..=250.0).contains(&steady_kbps),
        "{expected_transport}: expected sustained download within +/-25% of 200 KiB/s, got {steady_kbps:.1} KiB/s ({steady_secs:.3}s for 640 KiB)"
    );

    // Total 1 MiB at 200 KiB/s (with <=50 KiB burst) must take at least ~4.0s (no huge burst overshoot).
    let total_secs = started_at.elapsed().as_secs_f64();
    assert!(
        total_secs >= 3.8,
        "{expected_transport}: 1 MiB finished in {total_secs:.2}s, indicating burst overshoot"
    );

    // Verify smooth sub-piece telemetry samples (continuous non-zero samples, zero multi-MiB spikes).
    let rate_samples = samples.lock().unwrap().clone();
    assert!(
        rate_samples.len() >= 10,
        "{expected_transport}: expected continuous sub-piece speed samples, got {}",
        rate_samples.len()
    );
    let max_sample_kbps = rate_samples.iter().copied().max().unwrap_or(0) as f64 / 1024.0;
    assert!(
        max_sample_kbps <= 400.0,
        "{expected_transport}: peak snapshot download_rate_bps spiked to {max_sample_kbps:.1} KiB/s under 200 KiB/s cap"
    );

    assert_eq!(
        observed_transport.lock().unwrap().as_deref(),
        Some(expected_transport)
    );
    assert_eq!(fs::read(tmp_dir.join(file_name)).unwrap(), payload);

    engine.send(EngineCommand::Shutdown).await.unwrap();
    let _ = fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn download_rate_limit_200kbps_accuracy_and_smooth_telemetry_over_tcp() {
    assert_download_200kbps_accuracy_and_smooth_telemetry(
        TransportMode::TcpOnly,
        ListenKind::TcpOnly,
        "TCP",
        "dl_200kbps_tcp.bin",
    )
    .await;
}

#[tokio::test]
async fn download_rate_limit_200kbps_accuracy_and_smooth_telemetry_over_utp() {
    assert_download_200kbps_accuracy_and_smooth_telemetry(
        TransportMode::UtpOnly,
        ListenKind::UtpOnly,
        "uTP",
        "dl_200kbps_utp.bin",
    )
    .await;
}

#[tokio::test]
async fn live_download_rate_reconfiguration_throttles_and_unthrottles_without_disconnect() {
    let piece_len = 65_536usize;
    let num_pieces = 40usize; // 2.5 MiB total
    let payload: Vec<u8> = (0..(piece_len * num_pieces))
        .map(|i| ((i * 41 + 3) % 251) as u8)
        .collect();

    let (_, probe) = build_single_file_torrent(
        "live_reconfig.bin",
        &payload,
        piece_len,
        "http://127.0.0.1:1/announce",
    );
    let info_hash = probe.info_hash;

    // Seeder paces blocks at 6 ms (~2.6 MiB/s ceiling) so uncapped phase is fast (>600 KiB/s)
    // yet leaves plenty of pieces in flight for mid-transfer 0 -> 150 KiB/s -> 0 reconfiguration.
    let seeder = MockSeeder::spawn(
        ListenKind::TcpOnly,
        info_hash,
        payload.clone(),
        piece_len,
        *b"-PC0001-LIVERECONF01",
        SeederBehavior {
            block_delay: Some(Duration::from_millis(6)),
            corrupt_blocks: false,
        },
    )
    .await;
    let tracker = MockTracker::spawn(vec![seeder.addr]).await;
    let (torrent_bytes, _) =
        build_single_file_torrent("live_reconfig.bin", &payload, piece_len, &tracker.url());

    let tmp_dir = unique_temp_dir("live-reconfig");
    let engine = TorrentEngine::spawn(0);
    let mut events = engine.subscribe_events();

    // Phase 1: Start uncapped (0).
    apply_settings(
        &engine,
        &mut events,
        test_settings(TransportMode::TcpOnly, 0, 0),
    )
    .await;

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: tmp_dir.clone(),
        })
        .await
        .unwrap();

    let mut verified = 0usize;
    let mut phase1_start: Option<Instant> = None;
    timeout(Duration::from_secs(5), async {
        while let Ok(ev) = events.recv().await {
            if let EngineEvent::PieceVerified { info_hash: ih, .. } = ev {
                if ih == info_hash {
                    verified += 1;
                    if verified == 1 {
                        phase1_start = Some(Instant::now());
                    } else if verified == 7 {
                        break;
                    }
                }
            }
        }
    })
    .await
    .expect("phase 1 uncapped pieces should verify quickly");

    let phase1_secs = phase1_start.expect("phase 1 start").elapsed().as_secs_f64();
    let phase1_kbps = ((6 * piece_len) as f64 / phase1_secs) / 1024.0;
    assert!(
        phase1_kbps > 500.0,
        "phase 1 uncapped download should run fast (>500 KiB/s), got {phase1_kbps:.1} KiB/s"
    );

    // Phase 2: Apply 150 KiB/s cap mid-transfer -> must throttle within 1.5s without disconnecting peer.
    let throttle_applied_at = Instant::now();
    apply_settings(
        &engine,
        &mut events,
        test_settings(TransportMode::TcpOnly, 150, 0),
    )
    .await;

    // Wait for 2 settling pieces (well within 1.5s) then measure the next 6 pieces (384 KiB).
    let settle_target = verified + 2;
    let measure_target = settle_target + 6;
    let mut settle_at: Option<Instant> = None;
    let mut measure_done_at: Option<Instant> = None;
    timeout(Duration::from_secs(12), async {
        while let Ok(ev) = events.recv().await {
            if let EngineEvent::PieceVerified { info_hash: ih, .. } = ev {
                if ih == info_hash {
                    verified += 1;
                    if verified == settle_target {
                        settle_at = Some(Instant::now());
                    } else if verified == measure_target {
                        measure_done_at = Some(Instant::now());
                        break;
                    }
                }
            }
        }
    })
    .await
    .expect("phase 2 throttled pieces should verify under 150 KiB/s cap");

    let t_settle = settle_at.expect("settle timestamp");
    let t_done = measure_done_at.expect("phase 2 done timestamp");
    assert!(
        t_settle.saturating_duration_since(throttle_applied_at) < Duration::from_millis(1_500),
        "throttle settling took too long: {:?}",
        t_settle.saturating_duration_since(throttle_applied_at)
    );
    let throttled_secs = t_done.saturating_duration_since(t_settle).as_secs_f64();
    let throttled_kbps = ((6 * piece_len) as f64 / throttled_secs) / 1024.0;
    assert!(
        (112.5..=187.5).contains(&throttled_kbps),
        "phase 2 expected within +/-25% of 150 KiB/s, got {throttled_kbps:.1} KiB/s ({throttled_secs:.3}s)"
    );
    assert_eq!(
        seeder.tcp_accepts.load(Ordering::Relaxed),
        1,
        "mid-transfer throttling must not disconnect or reconnect the peer"
    );

    // Phase 3: Reset download limit to 0 -> must immediately unthrottle without disconnecting.
    let remaining_pieces = num_pieces.saturating_sub(verified);
    assert!(
        remaining_pieces >= 12,
        "expected >=12 remaining pieces for unthrottled phase, got {remaining_pieces}"
    );
    let unthrottle_at = Instant::now();
    apply_settings(
        &engine,
        &mut events,
        test_settings(TransportMode::TcpOnly, 0, 0),
    )
    .await;

    timeout(Duration::from_secs(6), async {
        while let Ok(ev) = events.recv().await {
            if let EngineEvent::StatusChanged {
                info_hash: ih,
                status: TorrentStatus::Seeding,
            } = ev
            {
                if ih == info_hash {
                    break;
                }
            }
        }
    })
    .await
    .expect("phase 3 remaining pieces should complete rapidly after unthrottling");

    let phase3_secs = unthrottle_at.elapsed().as_secs_f64();
    let phase3_kbps = ((remaining_pieces * piece_len) as f64 / phase3_secs) / 1024.0;
    assert!(
        phase3_kbps > 500.0,
        "phase 3 unthrottled download should rebound immediately (>500 KiB/s), got {phase3_kbps:.1} KiB/s"
    );
    assert_eq!(
        seeder.tcp_accepts.load(Ordering::Relaxed),
        1,
        "unthrottling must not disconnect or reconnect the peer"
    );
    assert_eq!(
        fs::read(tmp_dir.join("live_reconfig.bin")).unwrap(),
        payload
    );

    engine.send(EngineCommand::Shutdown).await.unwrap();
    let _ = fs::remove_dir_all(&tmp_dir);
}

/// Pipelined block pull helper for testing engine upload rate limits over TCP or uTP.
async fn pull_blocks_pipelined(
    conn: &mut PeerConnection,
    start_block_idx: usize,
    count: usize,
    piece_len: usize,
    payload: &[u8],
) {
    let block_size = 16_384usize;
    let blocks_per_piece = piece_len / block_size;
    let pipeline = 4usize;

    let mut sent = 0usize;
    let mut recvd = 0usize;
    while recvd < count {
        while sent < count && sent - recvd < pipeline {
            let global_blk = start_block_idx + sent;
            let piece_idx = (global_blk / blocks_per_piece) as u32;
            let begin = ((global_blk % blocks_per_piece) * block_size) as u32;
            conn.send(&PeerMessage::Request {
                index: piece_idx,
                begin,
                length: block_size as u32,
            })
            .await
            .expect("send Request");
            sent += 1;
        }
        match timeout(Duration::from_secs(5), conn.recv())
            .await
            .expect("recv Piece timed out")
            .expect("recv Piece ok")
        {
            PeerMessage::Piece {
                index,
                begin,
                block,
            } => {
                let offset = (index as usize) * piece_len + (begin as usize);
                assert_eq!(block, &payload[offset..offset + block_size]);
                recvd += 1;
            }
            PeerMessage::Extended { .. }
            | PeerMessage::Have(_)
            | PeerMessage::Bitfield(_)
            | PeerMessage::Unchoke
            | PeerMessage::KeepAlive => {}
            other => panic!("unexpected peer message while pulling upload blocks: {other:?}"),
        }
    }
}

async fn wait_for_unchoke(conn: &mut PeerConnection) {
    conn.send(&PeerMessage::Interested)
        .await
        .expect("send Interested");
    timeout(Duration::from_secs(4), async {
        loop {
            match conn.recv().await.expect("recv while awaiting Unchoke") {
                PeerMessage::Unchoke => break,
                PeerMessage::Bitfield(_)
                | PeerMessage::Extended { .. }
                | PeerMessage::Have(_)
                | PeerMessage::KeepAlive => continue,
                other => panic!("unexpected message before Unchoke: {other:?}"),
            }
        }
    })
    .await
    .expect("seeder should unchoke interested leecher");
}

#[tokio::test]
async fn upload_rate_limit_enforced_over_tcp_and_utp_with_live_reconfiguration() {
    let piece_len = 65_536usize;
    let num_pieces = 24usize; // 1.5 MiB = 96 blocks of 16 KiB
    let payload: Vec<u8> = (0..(piece_len * num_pieces))
        .map(|i| ((i * 53 + 7) % 251) as u8)
        .collect();

    let (torrent_bytes, meta) = build_single_file_torrent(
        "upload_cap.bin",
        &payload,
        piece_len,
        "http://127.0.0.1:1/announce",
    );
    let info_hash = meta.info_hash;

    let tmp_dir = unique_temp_dir("upload-cap");
    fs::write(tmp_dir.join("upload_cap.bin"), &payload).unwrap();

    let engine = TorrentEngine::spawn(0);
    let tcp_listen = engine.listen_addr().expect("TCP listen addr");
    let utp_listen = engine.utp_listen_addr().expect("uTP listen addr");
    let mut events = engine.subscribe_events();

    apply_settings(
        &engine,
        &mut events,
        test_settings(TransportMode::PreferUtp, 0, 200),
    )
    .await;

    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: torrent_bytes,
            download_dir: tmp_dir.clone(),
        })
        .await
        .unwrap();

    timeout(Duration::from_secs(5), async {
        while let Ok(ev) = events.recv().await {
            if let EngineEvent::StatusChanged {
                info_hash: ih,
                status: TorrentStatus::Seeding,
            } = ev
            {
                if ih == info_hash {
                    break;
                }
            }
        }
    })
    .await
    .expect("pre-seeded torrent should verify and enter Seeding");

    // 1. Upload cap over TCP (200 KiB/s +/-25%), then live update to unlimited (0).
    {
        let mut tcp_leecher = PeerConnection::connect(
            SocketAddr::from(([127, 0, 0, 1], tcp_listen.port())),
            info_hash,
            *b"-PC0001-TCPLEECH0001",
        )
        .await
        .expect("TCP leecher connect");
        assert_eq!(tcp_leecher.transport_kind(), "TCP");
        wait_for_unchoke(&mut tcp_leecher).await;

        // Warm-up 8 blocks (128 KiB) to drain initial burst tokens, then measure 24 blocks (384 KiB).
        pull_blocks_pipelined(&mut tcp_leecher, 0, 8, piece_len, &payload).await;
        let t0 = Instant::now();
        pull_blocks_pipelined(&mut tcp_leecher, 8, 24, piece_len, &payload).await;
        let tcp_throttled_kbps = ((24 * 16_384) as f64 / t0.elapsed().as_secs_f64()) / 1024.0;
        assert!(
            (150.0..=250.0).contains(&tcp_throttled_kbps),
            "TCP upload expected within +/-25% of 200 KiB/s, got {tcp_throttled_kbps:.1} KiB/s"
        );

        // Live-update upload limit to 0 -> must unthrottle immediately.
        apply_settings(
            &engine,
            &mut events,
            test_settings(TransportMode::PreferUtp, 0, 0),
        )
        .await;
        let t1 = Instant::now();
        pull_blocks_pipelined(&mut tcp_leecher, 32, 24, piece_len, &payload).await;
        let tcp_unthrottled_secs = t1.elapsed().as_secs_f64();
        let tcp_unthrottled_kbps = ((24 * 16_384) as f64 / tcp_unthrottled_secs) / 1024.0;
        assert!(
            tcp_unthrottled_kbps > 500.0,
            "TCP upload should unthrottle immediately (>500 KiB/s), got {tcp_unthrottled_kbps:.1} KiB/s"
        );
    }

    // 2. Re-enable 200 KiB/s upload cap and verify identical enforcement over uTP + live unthrottle.
    apply_settings(
        &engine,
        &mut events,
        test_settings(TransportMode::PreferUtp, 0, 200),
    )
    .await;

    {
        let (leecher_mux, _accept_rx) = UtpMux::bind("127.0.0.1:0").await.unwrap();
        let mut utp_leecher = PeerConnection::connect_utp(
            &leecher_mux,
            SocketAddr::from(([127, 0, 0, 1], utp_listen.port())),
            info_hash,
            *b"-PC0001-UTPLEECH0001",
            Duration::from_secs(3),
        )
        .await
        .expect("uTP leecher connect");
        assert_eq!(utp_leecher.transport_kind(), "uTP");
        wait_for_unchoke(&mut utp_leecher).await;

        pull_blocks_pipelined(&mut utp_leecher, 0, 8, piece_len, &payload).await;
        let t0 = Instant::now();
        pull_blocks_pipelined(&mut utp_leecher, 8, 24, piece_len, &payload).await;
        let utp_throttled_kbps = ((24 * 16_384) as f64 / t0.elapsed().as_secs_f64()) / 1024.0;
        assert!(
            (150.0..=250.0).contains(&utp_throttled_kbps),
            "uTP upload expected within +/-25% of 200 KiB/s, got {utp_throttled_kbps:.1} KiB/s"
        );

        apply_settings(
            &engine,
            &mut events,
            test_settings(TransportMode::PreferUtp, 0, 0),
        )
        .await;
        let t1 = Instant::now();
        pull_blocks_pipelined(&mut utp_leecher, 32, 24, piece_len, &payload).await;
        let utp_unthrottled_secs = t1.elapsed().as_secs_f64();
        let utp_unthrottled_kbps = ((24 * 16_384) as f64 / utp_unthrottled_secs) / 1024.0;
        assert!(
            utp_unthrottled_kbps > 400.0,
            "uTP upload should unthrottle immediately (>400 KiB/s), got {utp_unthrottled_kbps:.1} KiB/s"
        );
        leecher_mux.shutdown();
    }

    engine.send(EngineCommand::Shutdown).await.unwrap();
    let _ = fs::remove_dir_all(&tmp_dir);
}

fn write_seeded_session(session_dir: &Path, prior_strikes: u32, expires_in_secs: u64) -> PathBuf {
    let settings = test_settings(TransportMode::TcpOnly, 0, 0);
    fs::write(session_dir.join("settings.bencode"), settings.encode()).unwrap();

    let until = now_unix_secs().saturating_add(expires_in_secs);
    let mut root = BTreeMap::new();
    root.insert(b"version".to_vec(), BencodeValue::Int(2));
    root.insert(b"torrents".to_vec(), BencodeValue::List(Vec::new()));
    if prior_strikes > 0 {
        root.insert(
            b"bad_peer_cooldowns".to_vec(),
            BencodeValue::List(vec![BencodeValue::List(vec![
                BencodeValue::Bytes(b"127.0.0.1".to_vec()),
                BencodeValue::Int(i64::from(prior_strikes)),
                BencodeValue::Int(until as i64),
            ])]),
        );
    }
    let session_path = session_dir.join("session.bencode");
    fs::write(&session_path, BencodeValue::Dict(root).encode()).unwrap();
    session_path
}

#[tokio::test]
async fn corrupt_peer_escalating_cooldowns_session_ban_and_throughput_rollback() {
    let piece_len = 32_768usize;
    let payload: Vec<u8> = (0..(piece_len * 4))
        .map(|i| ((i * 19 + 1) % 251) as u8)
        .collect();

    let (_, probe) = build_single_file_torrent(
        "corrupt_test.bin",
        &payload,
        piece_len,
        "http://127.0.0.1:1/announce",
    );
    let info_hash = probe.info_hash;

    // Mock peer that corrupts the first byte of every Piece block it serves.
    let bad_seeder = MockSeeder::spawn(
        ListenKind::TcpOnly,
        info_hash,
        payload.clone(),
        piece_len,
        *b"-PC0001-CORRUPT00001",
        SeederBehavior {
            block_delay: None,
            corrupt_blocks: true,
        },
    )
    .await;
    let tracker = MockTracker::spawn(vec![bad_seeder.addr]).await;
    let (torrent_bytes, _) =
        build_single_file_torrent("corrupt_test.bin", &payload, piece_len, &tracker.url());

    // Stage 1: Fresh engine (0 prior strikes) -> 3 corrupt pieces => 5m (300s) cooldown (NOT 60s),
    // rejected bytes rolled back out of verified payload throughput into overhead, no reconnect.
    {
        let tmp_dir = unique_temp_dir("corrupt-stage1");
        let engine = TorrentEngine::spawn(0);
        let mut events = engine.subscribe_events();
        apply_settings(
            &engine,
            &mut events,
            test_settings(TransportMode::TcpOnly, 0, 0),
        )
        .await;

        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes.clone(),
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        let disconnect_log = timeout(Duration::from_secs(5), async {
            while let Ok(ev) = events.recv().await {
                if let EngineEvent::Log { message, .. } = ev {
                    if message.contains("[peer] disconnecting")
                        && message.contains("corrupt pieces")
                    {
                        return message;
                    }
                }
            }
            panic!("event channel closed before corrupt peer disconnect");
        })
        .await
        .expect("1st corrupt peer disconnect should be logged");

        assert!(
            disconnect_log.contains("after 3 corrupt pieces (300s cooldown)"),
            "1st strike must impose 5m (300s) cooldown, got: {disconnect_log}"
        );

        // Wait for the coordinator's 1s metrics snapshot tick and verify rejected corrupt piece
        // bytes were rolled back from verified payload throughput and credited to overhead.
        let mut snap_rx = engine.snapshots();
        let snap = timeout(Duration::from_secs(3), async {
            loop {
                let s = snap_rx.borrow().clone();
                if s.overhead_down_bytes >= (3 * piece_len) as u64 {
                    return s;
                }
                snap_rx
                    .changed()
                    .await
                    .expect("snapshot watch channel open");
            }
        })
        .await
        .expect("metrics snapshot should report rejected corrupt piece bytes as overhead");
        assert_eq!(snap.torrents[0].downloaded_bytes, 0);
        assert_eq!(snap.torrents[0].download_rate_bps, 0);
        assert_eq!(snap.payload_down_bytes, 0);
        assert_eq!(snap.payload_down_rate_bps, 0);
        assert!(snap.overhead_down_bytes >= (3 * piece_len) as u64);

        // Cooldown prevents reconnecting on AddPeer attempts.
        let accepts_before = bad_seeder.tcp_accepts.load(Ordering::Relaxed);
        engine
            .send(EngineCommand::AnnounceAllTrackers(info_hash))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(350)).await;
        assert_eq!(
            bad_seeder.tcp_accepts.load(Ordering::Relaxed),
            accepts_before,
            "peer on 300s cooldown must not be re-dialed"
        );

        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    // Stage 2: Session seeded with 1 prior strike whose cooldown expires in 1s ->
    // next 3 corrupt pieces escalate to 30m (1800s) cooldown.
    {
        let tmp_dir = unique_temp_dir("corrupt-stage2");
        let session_path = write_seeded_session(&tmp_dir, 1, 2);
        let engine = TorrentEngine::spawn_with_session(0, Some(session_path));
        let mut events = engine.subscribe_events();

        // Wait for the 1s seeded cooldown to expire while keeping the strike count in memory.
        tokio::time::sleep(Duration::from_millis(2_200)).await;

        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes.clone(),
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        let disconnect_log = timeout(Duration::from_secs(5), async {
            while let Ok(ev) = events.recv().await {
                if let EngineEvent::Log { message, .. } = ev {
                    if message.contains("[peer] disconnecting")
                        && message.contains("corrupt pieces")
                    {
                        return message;
                    }
                }
            }
            panic!("event channel closed before 2nd strike disconnect");
        })
        .await
        .expect("2nd corrupt peer disconnect should be logged");

        assert!(
            disconnect_log.contains("after 3 corrupt pieces (1800s cooldown)"),
            "2nd strike must escalate to 30m (1800s) cooldown, got: {disconnect_log}"
        );

        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    // Stage 3: Session seeded with 2 prior strikes whose cooldown expires in 1s ->
    // next 3 corrupt pieces trigger permanent session ban for 127.0.0.1.
    {
        let tmp_dir = unique_temp_dir("corrupt-stage3");
        let session_path = write_seeded_session(&tmp_dir, 2, 2);
        let engine = TorrentEngine::spawn_with_session(0, Some(session_path));
        let mut events = engine.subscribe_events();

        tokio::time::sleep(Duration::from_millis(2_200)).await;

        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        let ban_log = timeout(Duration::from_secs(5), async {
            while let Ok(ev) = events.recv().await {
                if let EngineEvent::Log { message, .. } = ev {
                    if message.contains("[peer] banning 127.0.0.1 after repeated corrupt pieces") {
                        return message;
                    }
                }
            }
            panic!("event channel closed before session ban log");
        })
        .await
        .expect("3rd strike should log permanent session ban");

        assert!(ban_log.contains("[peer] banning 127.0.0.1 after repeated corrupt pieces"));

        let accepts_before = bad_seeder.tcp_accepts.load(Ordering::Relaxed);
        engine
            .send(EngineCommand::AnnounceAllTrackers(info_hash))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(350)).await;
        assert_eq!(
            bad_seeder.tcp_accepts.load(Ordering::Relaxed),
            accepts_before,
            "session-banned IP must remain permanently blocked from reconnecting"
        );

        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }
}
