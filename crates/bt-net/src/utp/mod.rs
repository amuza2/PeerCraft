//! BEP 29 (uTP — Micro Transport Protocol) UDP multiplexer and connection manager.
//!
//! Demultiplexes incoming uTP datagrams by `(SocketAddr, connection_id)` over a shared
//! `Arc<tokio::net::UdpSocket>`, optionally forwarding non-uTP packets (such as KRPC DHT)
//! on the same UDP port.

pub mod conn;
pub mod packet;

use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::net::{ToSocketAddrs, UdpSocket};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::timeout;

pub use conn::{UtpStream, CCONTROL_TARGET_US, MAX_PAYLOAD_SIZE, MAX_RECV_WINDOW};
pub use packet::{
    build_sack_mask, is_utp_packet, sack_acked_seqs, sack_contains, seq_diff, seq_gt, seq_le,
    seq_lt, PacketType, UtpHeader, UtpPacket, UtpPacketError, EXT_NONE, EXT_SELECTIVE_ACK,
    HEADER_LEN, UTP_VERSION,
};

use crate::WireCounters;
use conn::{spawn_inbound, spawn_outbound, ConnInit, RouteMap};

const CONN_RX_CAPACITY: usize = 256;
const ACCEPT_QUEUE_CAPACITY: usize = 128;

static ID_COUNTER: AtomicU64 = AtomicU64::new(1);

fn random_u16() -> u16 {
    let mut hasher = RandomState::new().build_hasher();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    hasher.write_u128(nanos);
    hasher.write_u64(ID_COUNTER.fetch_add(1, Ordering::Relaxed));
    (hasher.finish() & 0xFFFF) as u16
}

struct UtpMuxInner {
    socket: Arc<UdpSocket>,
    local_addr: SocketAddr,
    routes: RouteMap,
    wire: Option<Arc<WireCounters>>,
    epoch: Instant,
    demux_task: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for UtpMuxInner {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.demux_task.lock() {
            if let Some(handle) = guard.take() {
                handle.abort();
            }
        }
    }
}

/// Shared BEP 29 UDP multiplexer capable of accepting inbound uTP streams, initiating
/// outbound uTP connections, and optionally forwarding non-uTP KRPC DHT datagrams.
#[derive(Clone)]
pub struct UtpMux {
    inner: Arc<UtpMuxInner>,
}

impl UtpMux {
    /// Binds a new UDP socket on `addr` and starts the background BEP 29 demultiplexer.
    pub async fn bind<A: ToSocketAddrs>(addr: A) -> io::Result<(Self, mpsc::Receiver<UtpStream>)> {
        Self::bind_with_options(addr, None, None).await
    }

    /// Binds a new UDP socket on `addr` with optional [`WireCounters`] and an optional
    /// channel receiving non-uTP packets (e.g. KRPC DHT) arriving on the same UDP port.
    pub async fn bind_with_options<A: ToSocketAddrs>(
        addr: A,
        wire: Option<Arc<WireCounters>>,
        dht_forward_tx: Option<mpsc::Sender<(Vec<u8>, SocketAddr)>>,
    ) -> io::Result<(Self, mpsc::Receiver<UtpStream>)> {
        let socket = Arc::new(UdpSocket::bind(addr).await?);
        Self::from_socket(socket, wire, dht_forward_tx)
    }

    /// Wraps an already-bound `Arc<UdpSocket>` in a BEP 29 demultiplexer.
    pub fn from_socket(
        socket: Arc<UdpSocket>,
        wire: Option<Arc<WireCounters>>,
        dht_forward_tx: Option<mpsc::Sender<(Vec<u8>, SocketAddr)>>,
    ) -> io::Result<(Self, mpsc::Receiver<UtpStream>)> {
        let local_addr = socket.local_addr()?;
        let routes: RouteMap = Arc::new(Mutex::new(HashMap::new()));
        let epoch = Instant::now();
        let (accept_tx, accept_rx) = mpsc::channel(ACCEPT_QUEUE_CAPACITY);

        let task = tokio::spawn(run_demux_loop(
            Arc::clone(&socket),
            Arc::clone(&routes),
            wire.clone(),
            dht_forward_tx,
            accept_tx,
            epoch,
        ));

        let inner = Arc::new(UtpMuxInner {
            socket,
            local_addr,
            routes,
            wire,
            epoch,
            demux_task: Mutex::new(Some(task)),
        });
        Ok((Self { inner }, accept_rx))
    }

    /// Returns the local UDP socket address bound by this multiplexer.
    pub fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr
    }

    /// Returns a handle to the underlying shared UDP socket (e.g. for sending KRPC DHT replies).
    pub fn socket(&self) -> Arc<UdpSocket> {
        Arc::clone(&self.inner.socket)
    }

    /// Aborts the background demultiplexer task and clears active routes.
    pub fn shutdown(&self) {
        if let Ok(mut guard) = self.inner.demux_task.lock() {
            if let Some(handle) = guard.take() {
                handle.abort();
            }
        }
        if let Ok(mut routes) = self.inner.routes.lock() {
            routes.clear();
        }
    }

    /// Initiates an outbound BEP 29 uTP connection to `remote_addr` within `connect_timeout`.
    pub async fn connect(
        &self,
        remote_addr: SocketAddr,
        connect_timeout: Duration,
    ) -> io::Result<UtpStream> {
        let (tx, rx) = mpsc::channel(CONN_RX_CAPACITY);
        let recv_id = {
            let mut routes = self
                .inner
                .routes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut candidate = random_u16();
            for _ in 0..64 {
                if !routes.contains_key(&(remote_addr, candidate)) {
                    break;
                }
                candidate = candidate.wrapping_add(2);
            }
            if routes.contains_key(&(remote_addr, candidate)) {
                return Err(io::Error::new(
                    ErrorKind::AddrInUse,
                    "no free uTP connection_id for peer",
                ));
            }
            routes.insert((remote_addr, candidate), tx);
            candidate
        };
        let send_id = recv_id.wrapping_add(1);

        let init = ConnInit {
            remote_addr,
            recv_id,
            send_id,
            socket: Arc::clone(&self.inner.socket),
            routes: Arc::clone(&self.inner.routes),
            rx,
            wire: self.inner.wire.clone(),
            epoch: self.inner.epoch,
        };
        let (stream, connect_rx, handle) = spawn_outbound(init);

        match timeout(connect_timeout, connect_rx).await {
            Ok(Ok(Ok(()))) => Ok(stream),
            Ok(Ok(Err(err))) => {
                handle.abort();
                self.remove_route(remote_addr, recv_id);
                Err(err)
            }
            Ok(Err(_)) => {
                handle.abort();
                self.remove_route(remote_addr, recv_id);
                Err(io::Error::new(
                    ErrorKind::ConnectionAborted,
                    "uTP connection aborted during handshake",
                ))
            }
            Err(_) => {
                handle.abort();
                self.remove_route(remote_addr, recv_id);
                Err(io::Error::new(
                    ErrorKind::TimedOut,
                    "uTP ST_SYN handshake timed out",
                ))
            }
        }
    }

    fn remove_route(&self, remote_addr: SocketAddr, recv_id: u16) {
        if let Ok(mut routes) = self.inner.routes.lock() {
            routes.remove(&(remote_addr, recv_id));
        }
    }
}

async fn run_demux_loop(
    socket: Arc<UdpSocket>,
    routes: RouteMap,
    wire: Option<Arc<WireCounters>>,
    dht_forward_tx: Option<mpsc::Sender<(Vec<u8>, SocketAddr)>>,
    accept_tx: mpsc::Sender<UtpStream>,
    epoch: Instant,
) {
    let mut buf = [0u8; 4096];
    loop {
        let Ok((len, src)) = socket.recv_from(&mut buf).await else {
            continue;
        };
        let datagram = &buf[..len];

        // Fast-path demultiplexing: non-uTP datagrams (e.g. bencoded KRPC DHT) never touch uTP.
        if !is_utp_packet(datagram) {
            if let Some(ref tx) = dht_forward_tx {
                let _ = tx.try_send((datagram.to_vec(), src));
            }
            continue;
        }

        let Ok(pkt) = UtpPacket::decode(datagram) else {
            continue;
        };

        if let Some(ref counters) = wire {
            let overhead = if pkt.header.packet_type == PacketType::Data {
                pkt.header_and_ext_len() as u64
            } else {
                len as u64
            };
            counters.record_rx(overhead);
        }

        let conn_id = pkt.header.connection_id;

        if pkt.header.packet_type == PacketType::Syn {
            let send_id = conn_id;
            let recv_id = conn_id.wrapping_add(1);

            // Duplicate SYN for an already-accepted connection -> forward to existing driver.
            let existing = {
                let guard = routes
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.get(&(src, recv_id)).cloned()
            };
            if let Some(tx) = existing {
                let _ = tx.try_send(pkt);
                continue;
            }

            let (tx, rx) = mpsc::channel(CONN_RX_CAPACITY);
            {
                let mut guard = routes
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.insert((src, recv_id), tx);
            }
            let init = ConnInit {
                remote_addr: src,
                recv_id,
                send_id,
                socket: Arc::clone(&socket),
                routes: Arc::clone(&routes),
                rx,
                wire: wire.clone(),
                epoch,
            };
            let stream = spawn_inbound(init, pkt, random_u16().max(1));
            if accept_tx.try_send(stream).is_err() {
                if let Ok(mut guard) = routes.lock() {
                    guard.remove(&(src, recv_id));
                }
            }
            continue;
        }

        let target = {
            let guard = routes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.get(&(src, conn_id)).cloned()
        };
        if let Some(tx) = target {
            let _ = tx.try_send(pkt);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UdpSocket;
    use tokio::sync::mpsc;
    use tokio::time::timeout;

    use super::*;

    #[tokio::test]
    async fn localhost_utp_handshake_bidirectional_transfer_and_graceful_fin() {
        let (server_mux, mut accept_rx) = UtpMux::bind("127.0.0.1:0").await.expect("bind server");
        let server_addr = server_mux.local_addr();
        let (client_mux, _client_accept) = UtpMux::bind("127.0.0.1:0").await.expect("bind client");

        // Multi-chunk payload spanning ~35 MTU-sized uTP packets.
        let client_payload: Vec<u8> = (0..48 * 1024).map(|i| (i % 251) as u8).collect();
        let server_payload: Vec<u8> = (0..32 * 1024).map(|i| ((i * 7 + 3) % 253) as u8).collect();

        let expected_from_client = client_payload.clone();
        let to_send_from_server = server_payload.clone();

        let server_task = tokio::spawn(async move {
            let mut stream = timeout(Duration::from_secs(3), accept_rx.recv())
                .await
                .expect("accept timeout")
                .expect("accepted stream");

            let mut received = vec![0u8; expected_from_client.len()];
            timeout(Duration::from_secs(5), stream.read_exact(&mut received))
                .await
                .expect("server read timeout")
                .expect("server read ok");
            assert_eq!(received, expected_from_client);

            timeout(
                Duration::from_secs(5),
                stream.write_all(&to_send_from_server),
            )
            .await
            .expect("server write timeout")
            .expect("server write ok");
            stream.shutdown().await.expect("server shutdown");

            // Wait for graceful client ST_FIN -> EOF.
            let mut eof_buf = [0u8; 8];
            let n = timeout(Duration::from_secs(3), stream.read(&mut eof_buf))
                .await
                .expect("eof timeout")
                .expect("eof read ok");
            assert_eq!(n, 0, "expected clean EOF after ST_FIN");
        });

        let mut client_stream = client_mux
            .connect(server_addr, Duration::from_secs(3))
            .await
            .expect("utp connect ok");
        assert_eq!(client_stream.peer_addr(), server_addr);

        timeout(
            Duration::from_secs(5),
            client_stream.write_all(&client_payload),
        )
        .await
        .expect("client write timeout")
        .expect("client write ok");
        client_stream.shutdown().await.expect("client shutdown");

        let mut received = Vec::new();
        timeout(
            Duration::from_secs(5),
            client_stream.read_to_end(&mut received),
        )
        .await
        .expect("client read timeout")
        .expect("client read ok");
        assert_eq!(received, server_payload);

        server_task.await.expect("server task ok");
        client_mux.shutdown();
        server_mux.shutdown();
    }

    #[tokio::test]
    async fn recovers_out_of_order_packets_via_selective_ack() {
        let (server_mux, mut accept_rx) = UtpMux::bind("127.0.0.1:0").await.expect("bind server");
        let server_addr = server_mux.local_addr();

        // Craft raw BEP 29 packets from a raw UDP socket to deliver packets 3, 4 before packet 2.
        let raw_client = UdpSocket::bind("127.0.0.1:0").await.expect("bind raw");
        let recv_id: u16 = 0x4242;
        let send_id: u16 = recv_id.wrapping_add(1);

        let syn = UtpPacket::new(
            UtpHeader {
                packet_type: PacketType::Syn,
                extension: EXT_NONE,
                connection_id: recv_id,
                timestamp_us: 100,
                timestamp_diff_us: 0,
                wnd_size: MAX_RECV_WINDOW,
                seq_nr: 1,
                ack_nr: 0,
            },
            Vec::new(),
        );
        raw_client
            .send_to(&syn.encode(), server_addr)
            .await
            .expect("send syn");

        // Receive server ST_STATE acknowledging SYN.
        let mut buf = [0u8; 2048];
        let (n, _) = timeout(Duration::from_secs(2), raw_client.recv_from(&mut buf))
            .await
            .expect("state timeout")
            .expect("recv state");
        let st = UtpPacket::decode(&buf[..n]).expect("decode state");
        assert_eq!(st.header.packet_type, PacketType::State);
        assert_eq!(st.header.connection_id, recv_id);
        assert_eq!(st.header.ack_nr, 1);

        let mut server_stream = timeout(Duration::from_secs(2), accept_rx.recv())
            .await
            .expect("accept timeout")
            .expect("stream");

        // Send seq 3 ("WORLD") and seq 4 ("!") BEFORE seq 2 ("HELLO ").
        for (seq, chunk) in [(3u16, b"WORLD".as_slice()), (4u16, b"!".as_slice())] {
            let pkt = UtpPacket::new(
                UtpHeader {
                    packet_type: PacketType::Data,
                    extension: EXT_NONE,
                    connection_id: send_id,
                    timestamp_us: 200 + u32::from(seq),
                    timestamp_diff_us: 50,
                    wnd_size: MAX_RECV_WINDOW,
                    seq_nr: seq,
                    ack_nr: st.header.seq_nr.wrapping_sub(1),
                },
                chunk.to_vec(),
            );
            raw_client
                .send_to(&pkt.encode(), server_addr)
                .await
                .expect("send ooo");
        }

        // Server must emit ST_STATE with ack_nr=1 and Selective ACK marking seq 3 (bit 0) and seq 4 (bit 1).
        let mut saw_sack = false;
        for _ in 0..2 {
            let (n, _) = timeout(Duration::from_secs(2), raw_client.recv_from(&mut buf))
                .await
                .expect("sack timeout")
                .expect("recv sack");
            let ack = UtpPacket::decode(&buf[..n]).expect("decode ack");
            assert_eq!(ack.header.ack_nr, 1);
            if let Some(mask) = ack.selective_ack.as_deref() {
                if sack_contains(mask, 1, 3) && sack_contains(mask, 1, 4) {
                    saw_sack = true;
                }
            }
        }
        assert!(saw_sack, "expected Selective ACK covering seq 3 and seq 4");

        // Now deliver missing seq 2 ("HELLO ") followed by ST_FIN (seq 5).
        let pkt2 = UtpPacket::new(
            UtpHeader {
                packet_type: PacketType::Data,
                extension: EXT_NONE,
                connection_id: send_id,
                timestamp_us: 300,
                timestamp_diff_us: 50,
                wnd_size: MAX_RECV_WINDOW,
                seq_nr: 2,
                ack_nr: st.header.seq_nr.wrapping_sub(1),
            },
            b"HELLO ".to_vec(),
        );
        raw_client
            .send_to(&pkt2.encode(), server_addr)
            .await
            .expect("send seq 2");

        let fin = UtpPacket::new(
            UtpHeader {
                packet_type: PacketType::Fin,
                extension: EXT_NONE,
                connection_id: send_id,
                timestamp_us: 310,
                timestamp_diff_us: 50,
                wnd_size: MAX_RECV_WINDOW,
                seq_nr: 5,
                ack_nr: st.header.seq_nr.wrapping_sub(1),
            },
            Vec::new(),
        );
        raw_client
            .send_to(&fin.encode(), server_addr)
            .await
            .expect("send fin");

        let mut reassembled = Vec::new();
        timeout(
            Duration::from_secs(2),
            server_stream.read_to_end(&mut reassembled),
        )
        .await
        .expect("read timeout")
        .expect("read ok");
        assert_eq!(reassembled, b"HELLO WORLD!");

        server_mux.shutdown();
    }

    #[tokio::test]
    async fn forwards_non_utp_krpc_dht_packets_to_dht_channel() {
        let (dht_tx, mut dht_rx) = mpsc::channel(8);
        let (mux, _accept_rx) = UtpMux::bind_with_options("127.0.0.1:0", None, Some(dht_tx))
            .await
            .expect("bind mux");
        let mux_addr = mux.local_addr();

        let sender = UdpSocket::bind("127.0.0.1:0").await.expect("bind sender");
        let krpc_ping = b"d1:ad2:id20:01234567890123456789e1:q4:ping1:t2:aa1:y1:qe";
        sender
            .send_to(krpc_ping, mux_addr)
            .await
            .expect("send krpc");

        let (forwarded, src) = timeout(Duration::from_secs(2), dht_rx.recv())
            .await
            .expect("dht forward timeout")
            .expect("dht packet");
        assert_eq!(forwarded, krpc_ping);
        assert_eq!(src, sender.local_addr().expect("sender addr"));

        mux.shutdown();
    }
}
