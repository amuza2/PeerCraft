use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bt_core::{
    sha1, BencodeValue, Bitfield, EngineCommand, EngineEvent, EngineSettings, InfoHash, Metainfo,
    PeerMessage, TorrentProperties, TorrentStatus, TransportMode,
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
        limit_local_peer_bandwidth: true,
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

fn build_single_file_torrent_with_private(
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

#[tokio::test]
async fn alt_upload_when_not_downloading_switches_between_downloading_seeding_and_settings_updates()
{
    let piece_len = 65_536usize;
    let seed_payload: Vec<u8> = (0..(piece_len * 2))
        .map(|i| ((i * 17 + 3) % 251) as u8)
        .collect();
    let dl_payload: Vec<u8> = (0..(piece_len * 2))
        .map(|i| ((i * 29 + 11) % 251) as u8)
        .collect();

    let dead_tracker = "http://127.0.0.1:1/announce";
    let (seed_bytes, seed_meta) =
        build_single_file_torrent("alt_seed.bin", &seed_payload, piece_len, dead_tracker);
    let (dl_bytes, dl_meta) =
        build_single_file_torrent("alt_dl.bin", &dl_payload, piece_len, dead_tracker);

    let tmp_dir = unique_temp_dir("alt-upload-switch");
    // Pre-populate seed file on disk so torrent 1 enters Seeding immediately.
    fs::write(tmp_dir.join("alt_seed.bin"), &seed_payload).unwrap();

    let engine = TorrentEngine::spawn(0);
    let mut events = engine.subscribe_events();

    let mut settings = test_settings(TransportMode::TcpOnly, 0, 100);
    settings.alt_upload_when_not_downloading = true;
    settings.alt_upload_kbps = 500;
    apply_settings(&engine, &mut events, settings.clone()).await;

    // With zero active downloads, effective upload cap must use `alt_upload_kbps` (500 KiB/s).
    assert_eq!(engine.effective_upload_rate_limit_bps(), 500 * 1024);

    // Add pre-seeded torrent -> transitions to Seeding (still zero active downloads).
    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: seed_bytes,
            download_dir: tmp_dir.clone(),
        })
        .await
        .unwrap();
    timeout(Duration::from_secs(5), async {
        while let Ok(ev) = events.recv().await {
            if let EngineEvent::StatusChanged {
                info_hash,
                status: TorrentStatus::Seeding,
            } = ev
            {
                if info_hash == seed_meta.info_hash {
                    break;
                }
            }
        }
    })
    .await
    .expect("pre-seeded torrent should enter Seeding");
    assert_eq!(
        engine.effective_upload_rate_limit_bps(),
        500 * 1024,
        "seed-only engine must remain on alt_upload_kbps"
    );

    // Add an incomplete torrent -> transitions to Downloading -> must switch back to `max_upload_kbps` (100 KiB/s).
    let mut snap_rx = engine.snapshots();
    engine
        .send(EngineCommand::AddTorrentBytes {
            bytes: dl_bytes,
            download_dir: tmp_dir.clone(),
        })
        .await
        .unwrap();
    timeout(Duration::from_secs(5), async {
        loop {
            if snap_rx
                .borrow()
                .torrents
                .iter()
                .any(|t| t.info_hash == dl_meta.info_hash && t.status == TorrentStatus::Downloading)
            {
                break;
            }
            let _ = snap_rx.changed().await;
        }
    })
    .await
    .expect("incomplete torrent should enter Downloading");
    timeout(Duration::from_secs(3), async {
        loop {
            if engine.effective_upload_rate_limit_bps() == 100 * 1024 {
                break;
            }
            let _ = snap_rx.changed().await;
        }
    })
    .await
    .expect("starting a download must switch upload cap to max_upload_kbps");

    // Pause the downloading torrent -> zero active downloads -> immediately switches back to `alt_upload_kbps`.
    engine
        .send(EngineCommand::Pause(dl_meta.info_hash))
        .await
        .unwrap();
    timeout(Duration::from_secs(3), async {
        loop {
            if engine.effective_upload_rate_limit_bps() == 500 * 1024 {
                break;
            }
            let _ = snap_rx.changed().await;
        }
    })
    .await
    .expect("pausing the only download must switch back to alt_upload_kbps");

    // Resume the downloading torrent -> switches back to `max_upload_kbps`.
    engine
        .send(EngineCommand::Resume(dl_meta.info_hash))
        .await
        .unwrap();
    timeout(Duration::from_secs(3), async {
        loop {
            if engine.effective_upload_rate_limit_bps() == 100 * 1024 {
                break;
            }
            let _ = snap_rx.changed().await;
        }
    })
    .await
    .expect("resuming download must switch back to max_upload_kbps");

    // UpdateSettings while downloading: changing `max_upload_kbps` updates live cap immediately.
    settings.max_upload_kbps = 220;
    apply_settings(&engine, &mut events, settings.clone()).await;
    assert_eq!(engine.effective_upload_rate_limit_bps(), 220 * 1024);

    // Remove downloading torrent -> seed-only again -> switches to `alt_upload_kbps` (500 KiB/s).
    engine
        .remove_torrent_with_files(dl_meta.info_hash, false)
        .await
        .unwrap();
    timeout(Duration::from_secs(3), async {
        loop {
            if engine.effective_upload_rate_limit_bps() == 500 * 1024 {
                break;
            }
            let _ = snap_rx.changed().await;
        }
    })
    .await
    .expect("removing last active download must switch back to alt_upload_kbps");

    // UpdateSettings while idle/seeding: `alt_upload_kbps = 0` switches to unlimited (0 B/s).
    settings.alt_upload_kbps = 0;
    apply_settings(&engine, &mut events, settings.clone()).await;
    assert_eq!(
        engine.effective_upload_rate_limit_bps(),
        0,
        "alt_upload_kbps = 0 must mean unlimited when not downloading"
    );

    // Adding a magnet (FetchingMetadata) counts as actively downloading -> switches back to `max_upload_kbps`.
    let magnet_uri =
        "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=alt_mag&tr=http%3A%2F%2F127.0.0.1%3A1%2Fannounce";
    engine
        .send(EngineCommand::AddMagnet {
            uri: magnet_uri.to_owned(),
            download_dir: tmp_dir.clone(),
        })
        .await
        .unwrap();
    timeout(Duration::from_secs(3), async {
        loop {
            if engine.effective_upload_rate_limit_bps() == 220 * 1024 {
                break;
            }
            let _ = snap_rx.changed().await;
        }
    })
    .await
    .expect("FetchingMetadata magnet must count as active download and use max_upload_kbps");

    // Disabling `alt_upload_when_not_downloading` keeps `max_upload_kbps` even after magnet is removed.
    let mag_hash = InfoHash::from_hex("0123456789abcdef0123456789abcdef01234567").unwrap();
    engine
        .remove_torrent_with_files(mag_hash, false)
        .await
        .unwrap();
    timeout(Duration::from_secs(3), async {
        loop {
            if engine.effective_upload_rate_limit_bps() == 0 {
                break;
            }
            let _ = snap_rx.changed().await;
        }
    })
    .await
    .expect("removing magnet should return to alt_upload_kbps = 0");

    settings.alt_upload_when_not_downloading = false;
    apply_settings(&engine, &mut events, settings).await;
    assert_eq!(
        engine.effective_upload_rate_limit_bps(),
        220 * 1024,
        "disabling alt_upload_when_not_downloading must restore max_upload_kbps immediately"
    );

    engine.send(EngineCommand::Shutdown).await.unwrap();
    let _ = fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn enable_dht_new_torrents_controls_new_torrents_preserves_session_and_isolates_private() {
    let piece_len = 65_536usize;
    let payload_a = vec![0x11u8; piece_len];
    let payload_b = vec![0x22u8; piece_len];
    let payload_c = vec![0x33u8; piece_len];
    let payload_d = vec![0x44u8; piece_len];
    let payload_e = vec![0x55u8; piece_len];
    let dead_tracker = "http://127.0.0.1:1/announce";

    let (bytes_a, meta_a) = build_single_file_torrent_with_private(
        "pub_a.bin",
        &payload_a,
        piece_len,
        dead_tracker,
        false,
    );
    let (bytes_b, meta_b) = build_single_file_torrent_with_private(
        "pub_b.bin",
        &payload_b,
        piece_len,
        dead_tracker,
        false,
    );
    let (bytes_c, meta_c) = build_single_file_torrent_with_private(
        "priv_c.bin",
        &payload_c,
        piece_len,
        dead_tracker,
        true,
    );
    let (bytes_d, meta_d) = build_single_file_torrent_with_private(
        "pub_d.bin",
        &payload_d,
        piece_len,
        dead_tracker,
        false,
    );
    let (bytes_e, meta_e) = build_single_file_torrent_with_private(
        "priv_e.bin",
        &payload_e,
        piece_len,
        dead_tracker,
        true,
    );
    let magnet_uri =
        "magnet:?xt=urn:btih:fedcba9876543210fedcba9876543210fedcba98&dn=dht_mag&tr=http%3A%2F%2F127.0.0.1%3A1%2Fannounce";
    let mag_hash = InfoHash::from_hex("fedcba9876543210fedcba9876543210fedcba98").unwrap();

    let tmp_dir = unique_temp_dir("enable-dht-new-torrents");
    let session_path = tmp_dir.join("session.bencode");
    let settings_path = tmp_dir.join("settings.bencode");

    // Seed initial settings with `enable_dht_new_torrents = true` (network DHT kept off for offline test).
    let mut initial_settings = test_settings(TransportMode::TcpOnly, 0, 0);
    initial_settings.enable_dht_new_torrents = true;
    bt_engine::session::save_settings(&settings_path, &initial_settings).unwrap();

    // Session 1: Add public A (gets enable_dht = true) and private C (must stay enable_dht = false),
    // then flip `enable_dht_new_torrents = false` and add public B + magnet M (both get enable_dht = false).
    {
        let engine = TorrentEngine::spawn_with_session(0, Some(session_path.clone()));
        let mut events = engine.subscribe_events();
        let mut snap_rx = engine.snapshots();

        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: bytes_a,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();
        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: bytes_c,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        let snap = timeout(Duration::from_secs(3), async {
            loop {
                let s = snap_rx.borrow().clone();
                if s.torrents.iter().any(|t| t.info_hash == meta_a.info_hash)
                    && s.torrents.iter().any(|t| t.info_hash == meta_c.info_hash)
                {
                    return s;
                }
                snap_rx.changed().await.unwrap();
            }
        })
        .await
        .expect("torrents A and C should appear in snapshot");

        let ta = snap
            .torrents
            .iter()
            .find(|t| t.info_hash == meta_a.info_hash)
            .unwrap();
        let tc = snap
            .torrents
            .iter()
            .find(|t| t.info_hash == meta_c.info_hash)
            .unwrap();
        assert!(
            ta.properties.enable_dht,
            "new public torrent must inherit enable_dht_new_torrents = true"
        );
        assert!(
            !tc.properties.enable_dht,
            "private = 1 torrent must NEVER enable DHT even when enable_dht_new_torrents = true"
        );

        // Attempting to force enable_dht = true on a private torrent via UpdateTorrentProperties must stay blocked.
        let mut forced_props = TorrentProperties {
            enable_dht: true,
            ..tc.properties.clone()
        };
        forced_props.tracker_tiers = vec![vec![dead_tracker.to_owned()]];
        engine
            .send(EngineCommand::UpdateTorrentProperties {
                info_hash: meta_c.info_hash,
                properties: Box::new(forced_props),
            })
            .await
            .unwrap();

        // Flip `enable_dht_new_torrents = false` and add public B and magnet M.
        let mut disabled_new = initial_settings.clone();
        disabled_new.enable_dht_new_torrents = false;
        apply_settings(&engine, &mut events, disabled_new).await;

        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: bytes_b,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();
        engine
            .send(EngineCommand::AddMagnet {
                uri: magnet_uri.to_owned(),
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        let snap2 = timeout(Duration::from_secs(3), async {
            loop {
                let s = snap_rx.borrow().clone();
                if s.torrents.iter().any(|t| t.info_hash == meta_b.info_hash)
                    && s.torrents.iter().any(|t| t.info_hash == mag_hash)
                {
                    return s;
                }
                snap_rx.changed().await.unwrap();
            }
        })
        .await
        .expect("torrent B and magnet M should appear in snapshot");

        assert!(
            snap2
                .torrents
                .iter()
                .find(|t| t.info_hash == meta_a.info_hash)
                .unwrap()
                .properties
                .enable_dht,
            "existing torrent A must keep enable_dht = true"
        );
        assert!(
            !snap2
                .torrents
                .iter()
                .find(|t| t.info_hash == meta_b.info_hash)
                .unwrap()
                .properties
                .enable_dht,
            "new public torrent B must have enable_dht = false when enable_dht_new_torrents = false"
        );
        assert!(
            !snap2
                .torrents
                .iter()
                .find(|t| t.info_hash == mag_hash)
                .unwrap()
                .properties
                .enable_dht,
            "new magnet M must have enable_dht = false when enable_dht_new_torrents = false"
        );
        assert!(
            !snap2
                .torrents
                .iter()
                .find(|t| t.info_hash == meta_c.info_hash)
                .unwrap()
                .properties
                .enable_dht,
            "private torrent C must remain enable_dht = false even after UpdateTorrentProperties"
        );

        engine.send(EngineCommand::Shutdown).await.unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    // Session 2: Reload from `session.bencode` while `enable_dht_new_torrents = false` ->
    // restored A must stay `true`, restored B & M & C must stay `false`, new public D gets `false`,
    // and flipping back to `true` still keeps new private E at `false`.
    {
        let engine = TorrentEngine::spawn_with_session(0, Some(session_path.clone()));
        let mut events = engine.subscribe_events();
        let mut snap_rx = engine.snapshots();

        let restored = timeout(Duration::from_secs(3), async {
            loop {
                let s = snap_rx.borrow().clone();
                if s.torrents.len() == 4 {
                    return s;
                }
                snap_rx.changed().await.unwrap();
            }
        })
        .await
        .expect("all 4 persisted torrents should restore from session.bencode");

        assert!(
            restored
                .torrents
                .iter()
                .find(|t| t.info_hash == meta_a.info_hash)
                .unwrap()
                .properties
                .enable_dht,
            "restored public torrent A must preserve its persisted enable_dht = true despite enable_dht_new_torrents = false"
        );
        assert!(
            !restored
                .torrents
                .iter()
                .find(|t| t.info_hash == meta_b.info_hash)
                .unwrap()
                .properties
                .enable_dht,
            "restored public torrent B must preserve its persisted enable_dht = false"
        );
        assert!(
            !restored
                .torrents
                .iter()
                .find(|t| t.info_hash == mag_hash)
                .unwrap()
                .properties
                .enable_dht,
            "restored magnet M must preserve its persisted enable_dht = false"
        );
        assert!(
            !restored
                .torrents
                .iter()
                .find(|t| t.info_hash == meta_c.info_hash)
                .unwrap()
                .properties
                .enable_dht,
            "restored private torrent C must remain enable_dht = false"
        );

        // Add new public torrent D while `enable_dht_new_torrents = false` -> disabled.
        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: bytes_d,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();
        let with_d = timeout(Duration::from_secs(3), async {
            loop {
                let s = snap_rx.borrow().clone();
                if s.torrents.iter().any(|t| t.info_hash == meta_d.info_hash) {
                    return s;
                }
                snap_rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        assert!(
            !with_d
                .torrents
                .iter()
                .find(|t| t.info_hash == meta_d.info_hash)
                .unwrap()
                .properties
                .enable_dht
        );

        // Flip `enable_dht_new_torrents = true` and add new private torrent E -> must stay blocked.
        let mut enabled_new = initial_settings;
        enabled_new.enable_dht_new_torrents = true;
        apply_settings(&engine, &mut events, enabled_new).await;

        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: bytes_e,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();
        let with_e = timeout(Duration::from_secs(3), async {
            loop {
                let s = snap_rx.borrow().clone();
                if s.torrents.iter().any(|t| t.info_hash == meta_e.info_hash) {
                    return s;
                }
                snap_rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        assert!(
            !with_e
                .torrents
                .iter()
                .find(|t| t.info_hash == meta_e.info_hash)
                .unwrap()
                .properties
                .enable_dht,
            "private = 1 torrent E must remain DHT-blocked when enable_dht_new_torrents = true"
        );

        engine.send(EngineCommand::Shutdown).await.unwrap();
    }

    let _ = fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn limit_local_peer_bandwidth_bypasses_or_enforces_200kbps_cap_on_loopback() {
    let piece_len = 65_536usize;
    let num_pieces = 16usize; // 1 MiB
    let payload: Vec<u8> = (0..(piece_len * num_pieces))
        .map(|i| ((i * 53 + 13) % 251) as u8)
        .collect();

    // 1. Download on 127.0.0.1 with 200 KiB/s global cap and `limit_local_peer_bandwidth = false`:
    //    must bypass the 200 KiB/s cap and finish rapidly while accurately accounting payload + overhead.
    {
        let (_, probe) = build_single_file_torrent(
            "local_bypass.bin",
            &payload,
            piece_len,
            "http://127.0.0.1:1/announce",
        );
        let info_hash = probe.info_hash;
        let seeder = MockSeeder::spawn(
            ListenKind::TcpOnly,
            info_hash,
            payload.clone(),
            piece_len,
            *b"-PC0001-LOCALBYP0001",
            SeederBehavior::default(),
        )
        .await;
        let tracker = MockTracker::spawn(vec![seeder.addr]).await;
        let (torrent_bytes, _) =
            build_single_file_torrent("local_bypass.bin", &payload, piece_len, &tracker.url());

        let tmp_dir = unique_temp_dir("local-bw-bypass");
        let engine = TorrentEngine::spawn(0);
        let mut events = engine.subscribe_events();
        let mut settings = test_settings(TransportMode::TcpOnly, 200, 0);
        settings.limit_local_peer_bandwidth = false;
        apply_settings(&engine, &mut events, settings).await;

        let started_at = Instant::now();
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
        .expect("bypassed 1 MiB loopback download should finish quickly");

        let elapsed = started_at.elapsed();
        let throughput_kbps = (payload.len() as f64 / elapsed.as_secs_f64()) / 1024.0;
        assert!(
            elapsed < Duration::from_millis(2_000) && throughput_kbps > 500.0,
            "limit_local_peer_bandwidth = false must bypass 200 KiB/s global cap on 127.0.0.1, got {throughput_kbps:.1} KiB/s in {elapsed:?}"
        );

        // Wait for 1s metrics snapshot tick and confirm verified payload & wire overhead counters.
        let mut snap_rx = engine.snapshots();
        let snap = timeout(Duration::from_secs(3), async {
            loop {
                let s = snap_rx.borrow().clone();
                if s.payload_down_bytes == payload.len() as u64 && s.overhead_down_bytes > 0 {
                    return s;
                }
                snap_rx.changed().await.unwrap();
            }
        })
        .await
        .expect("payload and overhead counters must still be recorded when bypassing global cap");
        assert_eq!(snap.torrents[0].downloaded_bytes, payload.len() as u64);
        assert_eq!(fs::read(tmp_dir.join("local_bypass.bin")).unwrap(), payload);

        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    // 2. Download on 127.0.0.1 with 200 KiB/s global cap and `limit_local_peer_bandwidth = true`:
    //    must throttle sustained throughput to ~200 KiB/s.
    {
        let (_, probe) = build_single_file_torrent(
            "local_throttled.bin",
            &payload,
            piece_len,
            "http://127.0.0.1:1/announce",
        );
        let info_hash = probe.info_hash;
        let seeder = MockSeeder::spawn(
            ListenKind::TcpOnly,
            info_hash,
            payload.clone(),
            piece_len,
            *b"-PC0001-LOCALTHR0001",
            SeederBehavior::default(),
        )
        .await;
        let tracker = MockTracker::spawn(vec![seeder.addr]).await;
        let (torrent_bytes, _) =
            build_single_file_torrent("local_throttled.bin", &payload, piece_len, &tracker.url());

        let tmp_dir = unique_temp_dir("local-bw-throttled");
        let engine = TorrentEngine::spawn(0);
        let mut events = engine.subscribe_events();
        let mut settings = test_settings(TransportMode::TcpOnly, 200, 0);
        settings.limit_local_peer_bandwidth = true;
        apply_settings(&engine, &mut events, settings).await;

        let started_at = Instant::now();
        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        let mut verified = 0usize;
        let mut t2: Option<Instant> = None;
        let mut t12: Option<Instant> = None;
        timeout(Duration::from_secs(12), async {
            while let Ok(ev) = events.recv().await {
                match ev {
                    EngineEvent::PieceVerified { info_hash: ih, .. } if ih == info_hash => {
                        verified += 1;
                        if verified == 2 {
                            t2 = Some(Instant::now());
                        } else if verified == 12 {
                            t12 = Some(Instant::now());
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
        .expect("throttled 1 MiB loopback download should finish within 12s");

        let steady_secs = t12
            .unwrap()
            .saturating_duration_since(t2.unwrap())
            .as_secs_f64();
        let steady_kbps = ((10 * piece_len) as f64 / steady_secs) / 1024.0;
        assert!(
            (150.0..=250.0).contains(&steady_kbps),
            "limit_local_peer_bandwidth = true must throttle 127.0.0.1 to ~200 KiB/s, got {steady_kbps:.1} KiB/s"
        );
        assert!(started_at.elapsed().as_secs_f64() >= 3.8);
        assert_eq!(
            fs::read(tmp_dir.join("local_throttled.bin")).unwrap(),
            payload
        );

        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    // 3. Live `UpdateSettings` toggle (`limit_local_peer_bandwidth`: true -> false) mid-upload
    //    on 127.0.0.1 without reconnecting the peer.
    {
        let tmp_dir = unique_temp_dir("local-bw-live-upload");
        let file_name = "local_live_up.bin";
        fs::write(tmp_dir.join(file_name), &payload).unwrap();
        let (torrent_bytes, meta) = build_single_file_torrent(
            file_name,
            &payload,
            piece_len,
            "http://127.0.0.1:1/announce",
        );
        let info_hash = meta.info_hash;

        let engine = TorrentEngine::spawn(0);
        let mut events = engine.subscribe_events();
        let mut settings = test_settings(TransportMode::TcpOnly, 0, 200);
        settings.limit_local_peer_bandwidth = true;
        apply_settings(&engine, &mut events, settings.clone()).await;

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
        .expect("seeder should enter Seeding");

        let listen_addr = engine.listen_addr().expect("TCP listen addr");
        let mut conn = PeerConnection::connect(listen_addr, info_hash, *b"-PC0001-LOCALUP00001")
            .await
            .expect("connect TCP leecher");
        conn.send(&PeerMessage::Interested).await.unwrap();
        timeout(Duration::from_secs(5), async {
            loop {
                if matches!(conn.recv().await.unwrap(), PeerMessage::Unchoke) {
                    break;
                }
            }
        })
        .await
        .expect("seeder must unchoke leecher");

        // Drain initial 50 KiB burst (4 blocks), then pull 20 blocks (320 KiB) under 200 KiB/s cap.
        pull_blocks_pipelined(&mut conn, 0, 4, piece_len, &payload).await;
        let t_throttled = Instant::now();
        pull_blocks_pipelined(&mut conn, 4, 20, piece_len, &payload).await;
        let throttled_secs = t_throttled.elapsed().as_secs_f64();
        let throttled_kbps = ((20 * 16_384) as f64 / throttled_secs) / 1024.0;
        assert!(
            (140.0..=260.0).contains(&throttled_kbps),
            "phase 1 upload with limit_local_peer_bandwidth = true should throttle near 200 KiB/s, got {throttled_kbps:.1} KiB/s"
        );

        // Live toggle `limit_local_peer_bandwidth = false` while keeping `max_upload_kbps = 200`.
        settings.limit_local_peer_bandwidth = false;
        apply_settings(&engine, &mut events, settings).await;

        // Pull remaining 40 blocks (640 KiB) on the EXACT SAME connection -> must unthrottle immediately!
        let t_unthrottled = Instant::now();
        pull_blocks_pipelined(&mut conn, 24, 40, piece_len, &payload).await;
        let unthrottled_secs = t_unthrottled.elapsed().as_secs_f64();
        let unthrottled_kbps = ((40 * 16_384) as f64 / unthrottled_secs) / 1024.0;
        assert!(
            unthrottled_kbps > 500.0,
            "live toggle to limit_local_peer_bandwidth = false must unthrottle active upload without reconnecting, got {unthrottled_kbps:.1} KiB/s"
        );

        let mut snap_rx = engine.snapshots();
        let snap = timeout(Duration::from_secs(3), async {
            loop {
                let s = snap_rx.borrow().clone();
                if s.payload_up_bytes >= (64 * 16_384) as u64 {
                    return s;
                }
                snap_rx.changed().await.unwrap();
            }
        })
        .await
        .expect("uploaded payload bytes must still be counted accurately after local bypass");
        assert!(snap.overhead_up_bytes > 0);

        drop(conn);
        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }
}

#[tokio::test]
async fn inbound_transport_mode_strictly_rejects_disallowed_protocol() {
    let piece_len = 65_536usize;
    let payload: Vec<u8> = (0..(piece_len * 2))
        .map(|i| ((i * 29 + 7) % 251) as u8)
        .collect();
    let file_name = "inbound_transport_gate.bin";
    let (torrent_bytes, meta) = build_single_file_torrent(
        file_name,
        &payload,
        piece_len,
        "http://127.0.0.1:1/announce",
    );
    let info_hash = meta.info_hash;

    let tmp_dir = unique_temp_dir("inbound-transport-gate");
    fs::write(tmp_dir.join(file_name), &payload).unwrap();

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
    .expect("seeder should enter Seeding");

    let tcp_addr = SocketAddr::from((
        [127, 0, 0, 1],
        engine.listen_addr().expect("TCP listen addr").port(),
    ));
    let utp_addr = SocketAddr::from((
        [127, 0, 0, 1],
        engine.utp_listen_addr().expect("uTP listen addr").port(),
    ));
    let (client_mux, _client_rx) = UtpMux::bind("127.0.0.1:0").await.unwrap();

    // 1. Under TcpOnly, inbound uTP must be rejected while inbound TCP succeeds.
    let utp_attempt = PeerConnection::connect_utp(
        &client_mux,
        utp_addr,
        info_hash,
        *b"-PC0001-INUTPBLK0001",
        Duration::from_secs(2),
    )
    .await;
    assert!(
        utp_attempt.is_err(),
        "inbound uTP connection must be rejected under TransportMode::TcpOnly"
    );

    let tcp_conn = PeerConnection::connect(tcp_addr, info_hash, *b"-PC0001-INTCPOK00001")
        .await
        .expect("inbound TCP connection must succeed under TransportMode::TcpOnly");

    let mut snap_rx = engine.snapshots();
    timeout(Duration::from_secs(3), async {
        loop {
            let snap = snap_rx.borrow().clone();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.peers.len() == 1 && t.peers[0].transport == "TCP" {
                    break;
                }
            }
            snap_rx.changed().await.unwrap();
        }
    })
    .await
    .expect("inbound TCP peer should appear in snapshot under TcpOnly");

    drop(tcp_conn);
    timeout(Duration::from_secs(3), async {
        loop {
            let snap = snap_rx.borrow().clone();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.peers.is_empty() {
                    break;
                }
            }
            snap_rx.changed().await.unwrap();
        }
    })
    .await
    .expect("dropped TCP peer should clear from snapshot");

    // 2. Under UtpOnly, inbound TCP must be rejected while inbound uTP succeeds.
    apply_settings(
        &engine,
        &mut events,
        test_settings(TransportMode::UtpOnly, 0, 0),
    )
    .await;

    let tcp_attempt = timeout(
        Duration::from_secs(2),
        PeerConnection::connect(tcp_addr, info_hash, *b"-PC0001-INTCPBLK0001"),
    )
    .await;
    assert!(
        !matches!(tcp_attempt, Ok(Ok(_))),
        "inbound TCP connection must be rejected under TransportMode::UtpOnly"
    );

    let utp_conn = PeerConnection::connect_utp(
        &client_mux,
        utp_addr,
        info_hash,
        *b"-PC0001-INUTPOK00001",
        Duration::from_secs(3),
    )
    .await
    .expect("inbound uTP connection must succeed under TransportMode::UtpOnly");

    timeout(Duration::from_secs(3), async {
        loop {
            let snap = snap_rx.borrow().clone();
            if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                if t.peers.len() == 1 && t.peers[0].transport == "uTP" {
                    break;
                }
            }
            snap_rx.changed().await.unwrap();
        }
    })
    .await
    .expect("inbound uTP peer should appear in snapshot under UtpOnly");

    drop(utp_conn);
    client_mux.shutdown();
    engine.send(EngineCommand::Shutdown).await.unwrap();
    let _ = fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn live_transport_mode_update_immediately_closes_violating_inbound_and_outbound_peers() {
    let piece_len = 65_536usize;
    let payload: Vec<u8> = (0..(piece_len * 2))
        .map(|i| ((i * 41 + 3) % 251) as u8)
        .collect();

    // Part A: Active inbound TCP + uTP peers on a seeding torrent.
    {
        let file_name = "live_inbound_switch.bin";
        let (torrent_bytes, meta) = build_single_file_torrent(
            file_name,
            &payload,
            piece_len,
            "http://127.0.0.1:1/announce",
        );
        let info_hash = meta.info_hash;
        let tmp_dir = unique_temp_dir("live-inbound-switch");
        fs::write(tmp_dir.join(file_name), &payload).unwrap();

        let engine = TorrentEngine::spawn(0);
        let mut events = engine.subscribe_events();
        apply_settings(
            &engine,
            &mut events,
            test_settings(TransportMode::PreferUtp, 0, 0),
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
        .expect("seeder should enter Seeding");

        let tcp_addr = SocketAddr::from((
            [127, 0, 0, 1],
            engine.listen_addr().expect("TCP listen addr").port(),
        ));
        let utp_addr = SocketAddr::from((
            [127, 0, 0, 1],
            engine.utp_listen_addr().expect("uTP listen addr").port(),
        ));
        let (client_mux, _client_rx) = UtpMux::bind("127.0.0.1:0").await.unwrap();

        let mut tcp_peer = PeerConnection::connect(tcp_addr, info_hash, *b"-PC0001-LIVETCP00001")
            .await
            .expect("connect inbound TCP peer");
        let mut utp_peer = PeerConnection::connect_utp(
            &client_mux,
            utp_addr,
            info_hash,
            *b"-PC0001-LIVEUTP00001",
            Duration::from_secs(3),
        )
        .await
        .expect("connect inbound uTP peer");

        // Drain initial bitfields so subsequent `recv()` observes disconnect promptly.
        let _ = timeout(Duration::from_secs(2), tcp_peer.recv()).await;
        let _ = timeout(Duration::from_secs(2), utp_peer.recv()).await;

        let mut snap_rx = engine.snapshots();
        timeout(Duration::from_secs(3), async {
            loop {
                let snap = snap_rx.borrow().clone();
                if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                    let has_tcp = t.peers.iter().any(|p| p.transport == "TCP");
                    let has_utp = t.peers.iter().any(|p| p.transport == "uTP");
                    if has_tcp && has_utp {
                        break;
                    }
                }
                snap_rx.changed().await.unwrap();
            }
        })
        .await
        .expect("both inbound TCP and uTP peers should be registered");

        // Switch live to TcpOnly: active uTP peer must close immediately while TCP remains.
        apply_settings(
            &engine,
            &mut events,
            test_settings(TransportMode::TcpOnly, 0, 0),
        )
        .await;

        timeout(Duration::from_secs(2), async {
            loop {
                let snap = snap_rx.borrow().clone();
                if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                    if t.peers.len() == 1 && t.peers[0].transport == "TCP" {
                        break;
                    }
                }
                snap_rx.changed().await.unwrap();
            }
        })
        .await
        .expect("uTP peer must be dropped immediately on live switch to TcpOnly");

        let utp_closed = timeout(Duration::from_secs(2), async {
            loop {
                if utp_peer.recv().await.is_err() {
                    break;
                }
            }
        })
        .await;
        assert!(
            utp_closed.is_ok(),
            "remote uTP peer must observe connection close on switch to TcpOnly"
        );
        drop(utp_peer);

        // Switch to PreferUtp, reconnect uTP peer, then switch live to UtpOnly:
        // active TCP peer must close immediately while uTP remains.
        apply_settings(
            &engine,
            &mut events,
            test_settings(TransportMode::PreferUtp, 0, 0),
        )
        .await;
        let mut utp_peer2 = PeerConnection::connect_utp(
            &client_mux,
            utp_addr,
            info_hash,
            *b"-PC0001-LIVEUTP00002",
            Duration::from_secs(3),
        )
        .await
        .expect("reconnect inbound uTP peer");
        let _ = timeout(Duration::from_secs(2), utp_peer2.recv()).await;

        timeout(Duration::from_secs(3), async {
            loop {
                let snap = snap_rx.borrow().clone();
                if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                    let has_tcp = t.peers.iter().any(|p| p.transport == "TCP");
                    let has_utp = t.peers.iter().any(|p| p.transport == "uTP");
                    if has_tcp && has_utp {
                        break;
                    }
                }
                snap_rx.changed().await.unwrap();
            }
        })
        .await
        .expect("both inbound TCP and uTP peers should be registered again");

        apply_settings(
            &engine,
            &mut events,
            test_settings(TransportMode::UtpOnly, 0, 0),
        )
        .await;

        timeout(Duration::from_secs(2), async {
            loop {
                let snap = snap_rx.borrow().clone();
                if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                    if t.peers.len() == 1 && t.peers[0].transport == "uTP" {
                        break;
                    }
                }
                snap_rx.changed().await.unwrap();
            }
        })
        .await
        .expect("TCP peer must be dropped immediately on live switch to UtpOnly");

        let tcp_closed = timeout(Duration::from_secs(2), async {
            loop {
                if tcp_peer.recv().await.is_err() {
                    break;
                }
            }
        })
        .await;
        assert!(
            tcp_closed.is_ok(),
            "remote TCP peer must observe connection close on switch to UtpOnly"
        );

        drop(tcp_peer);
        drop(utp_peer2);
        client_mux.shutdown();
        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }

    // Part B: Active outbound TCP + uTP peers on a downloading torrent.
    {
        let file_name = "live_outbound_switch.bin";
        let (_, probe) = build_single_file_torrent(
            file_name,
            &payload,
            piece_len,
            "http://127.0.0.1:1/announce",
        );
        let info_hash = probe.info_hash;

        // Spawn a TCP-only peer and a uTP-only peer that hold connections open (choked).
        let tcp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tcp_peer_addr = tcp_listener.local_addr().unwrap();
        let tcp_closed_flag = Arc::new(AtomicUsize::new(0));
        let tcp_closed_bg = Arc::clone(&tcp_closed_flag);
        let tcp_peer_task = tokio::spawn(async move {
            if let Ok((stream, _)) = tcp_listener.accept().await {
                if let Ok(mut conn) =
                    PeerConnection::accept(stream, info_hash, *b"-PC0001-OUTTCP000001").await
                {
                    let mut bf = Bitfield::new(2);
                    bf.set_piece(0);
                    bf.set_piece(1);
                    let _ = conn
                        .send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
                        .await;
                    while conn.recv().await.is_ok() {}
                    tcp_closed_bg.fetch_add(1, Ordering::Relaxed);
                }
            }
        });

        let (utp_mux, mut utp_accept_rx) = UtpMux::bind("127.0.0.1:0").await.unwrap();
        let utp_peer_addr = utp_mux.local_addr();
        let utp_closed_flag = Arc::new(AtomicUsize::new(0));
        let utp_closed_bg = Arc::clone(&utp_closed_flag);
        let utp_peer_task = tokio::spawn(async move {
            if let Some(stream) = utp_accept_rx.recv().await {
                if let Ok(mut conn) = PeerConnection::accept_stream(
                    PeerStream::Utp(stream),
                    info_hash,
                    *b"-PC0001-OUTUTP000001",
                )
                .await
                {
                    let mut bf = Bitfield::new(2);
                    bf.set_piece(0);
                    bf.set_piece(1);
                    let _ = conn
                        .send(&PeerMessage::Bitfield(bf.as_bytes().to_vec()))
                        .await;
                    while conn.recv().await.is_ok() {}
                    utp_closed_bg.fetch_add(1, Ordering::Relaxed);
                }
            }
        });

        let tracker = MockTracker::spawn(vec![tcp_peer_addr, utp_peer_addr]).await;
        let (torrent_bytes, _) =
            build_single_file_torrent(file_name, &payload, piece_len, &tracker.url());
        let tmp_dir = unique_temp_dir("live-outbound-switch");

        let engine = TorrentEngine::spawn(0);
        let mut events = engine.subscribe_events();
        apply_settings(
            &engine,
            &mut events,
            test_settings(TransportMode::PreferUtp, 0, 0),
        )
        .await;

        engine
            .send(EngineCommand::AddTorrentBytes {
                bytes: torrent_bytes,
                download_dir: tmp_dir.clone(),
            })
            .await
            .unwrap();

        let mut snap_rx = engine.snapshots();
        timeout(Duration::from_secs(6), async {
            loop {
                let snap = snap_rx.borrow().clone();
                if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                    let has_tcp = t.peers.iter().any(|p| p.transport == "TCP");
                    let has_utp = t.peers.iter().any(|p| p.transport == "uTP");
                    if has_tcp && has_utp {
                        break;
                    }
                }
                snap_rx.changed().await.unwrap();
            }
        })
        .await
        .expect("engine should connect outbound to both TCP-only and uTP-only peers");

        // Switch live to TcpOnly: outbound uTP peer must close immediately while TCP stays up.
        apply_settings(
            &engine,
            &mut events,
            test_settings(TransportMode::TcpOnly, 0, 0),
        )
        .await;

        timeout(Duration::from_secs(2), async {
            loop {
                let snap = snap_rx.borrow().clone();
                if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                    if t.peers.len() == 1 && t.peers[0].transport == "TCP" {
                        break;
                    }
                }
                snap_rx.changed().await.unwrap();
            }
        })
        .await
        .expect("outbound uTP peer must close immediately on live switch to TcpOnly");

        timeout(Duration::from_secs(2), utp_peer_task)
            .await
            .expect("remote uTP peer task should observe disconnect")
            .unwrap();
        assert_eq!(utp_closed_flag.load(Ordering::Relaxed), 1);

        // Switch live to UtpOnly: remaining outbound TCP peer must close immediately too.
        apply_settings(
            &engine,
            &mut events,
            test_settings(TransportMode::UtpOnly, 0, 0),
        )
        .await;

        timeout(Duration::from_secs(2), async {
            loop {
                let snap = snap_rx.borrow().clone();
                if let Some(t) = snap.torrents.iter().find(|t| t.info_hash == info_hash) {
                    if t.peers.is_empty() {
                        break;
                    }
                }
                snap_rx.changed().await.unwrap();
            }
        })
        .await
        .expect("outbound TCP peer must close immediately on live switch to UtpOnly");

        timeout(Duration::from_secs(2), tcp_peer_task)
            .await
            .expect("remote TCP peer task should observe disconnect")
            .unwrap();
        assert_eq!(tcp_closed_flag.load(Ordering::Relaxed), 1);

        utp_mux.shutdown();
        engine.send(EngineCommand::Shutdown).await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }
}
