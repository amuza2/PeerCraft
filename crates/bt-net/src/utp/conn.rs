//! BEP 29 (uTP) connection state machine, LEDBAT delay-based congestion control,
//! Selective ACK out-of-order reassembly, and `tokio::io::{AsyncRead, AsyncWrite}` stream.

use std::collections::{HashMap, VecDeque};
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot, Notify};

use super::packet::{
    build_sack_mask, sack_contains, seq_diff, seq_gt, seq_le, seq_lt, PacketType, UtpHeader,
    UtpPacket, EXT_NONE,
};
use crate::WireCounters;

/// MTU-safe uTP data payload cap (`1380` bytes avoids IPv4/UDP fragmentation on 1500-byte links).
pub const MAX_PAYLOAD_SIZE: usize = 1380;

/// LEDBAT target one-way queueing delay per BEP 29 (`100 ms` = `100_000` µs).
pub const CCONTROL_TARGET_US: i64 = 100_000;

/// Maximum cwnd increase per RTT per BEP 29 (`3000` bytes).
const MAX_CWND_INCREASE_BYTES_PER_RTT: f64 = 3000.0;

/// Minimum congestion window (`2 * MAX_PAYLOAD_SIZE` prevents stalls while staying friendly).
const MIN_CWND: u32 = (MAX_PAYLOAD_SIZE * 2) as u32;

/// Initial congestion window (`4 * MAX_PAYLOAD_SIZE`).
const INITIAL_CWND: u32 = (MAX_PAYLOAD_SIZE * 4) as u32;

/// Maximum congestion window (`2 MiB`).
const MAX_CWND: u32 = 2 * 1024 * 1024;

/// Maximum advertised receive buffer window (`256 KiB`).
pub const MAX_RECV_WINDOW: u32 = 256 * 1024;

/// Local write queue capacity before `AsyncWrite` applies backpressure (`256 KiB`).
const MAX_WRITE_BUF: usize = 256 * 1024;

/// Rolling window length for LEDBAT minimum base delay (`2 minutes`).
const BASE_DELAY_WINDOW: Duration = Duration::from_secs(120);

/// Number of 10-second buckets spanning the 2-minute LEDBAT base-delay window.
const BASE_DELAY_BUCKETS: usize = 12;
const BASE_DELAY_BUCKET_SPAN: Duration = Duration::from_secs(10);

/// Initial retransmission timeout (`500 ms` per BEP 29).
const INITIAL_RTO_MS: u64 = 500;

/// Maximum retransmission timeout cap (`10 s`).
const MAX_RTO_MS: u64 = 10_000;

/// Maximum consecutive retransmission timeouts before closing the connection.
const MAX_RETRIES: u32 = 8;

/// Maximum buffered out-of-order receive packets per connection.
const MAX_OOO_PACKETS: usize = 256;

/// Keepalive / idle probe interval (`30 s`) so NAT bindings stay warm.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// Route map shared with [`super::UtpMux`] so closed connections clean up their routing slot.
pub(super) type RouteMap = Arc<Mutex<HashMap<(SocketAddr, u16), mpsc::Sender<UtpPacket>>>>;

/// Rolling 2-minute minimum base-delay estimator for LEDBAT congestion control.
#[derive(Debug, Clone)]
pub(super) struct LedbatController {
    buckets: [Option<(Instant, u32)>; BASE_DELAY_BUCKETS],
    bucket_idx: usize,
    bucket_started: Instant,
    cwnd: u32,
    srtt_ms: f64,
    rtt_var_ms: f64,
    rto_ms: u64,
    has_rtt_sample: bool,
    last_cwnd_reduction: Option<Instant>,
}

impl LedbatController {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            buckets: [None; BASE_DELAY_BUCKETS],
            bucket_idx: 0,
            bucket_started: now,
            cwnd: INITIAL_CWND,
            srtt_ms: 100.0,
            rtt_var_ms: 50.0,
            rto_ms: INITIAL_RTO_MS,
            has_rtt_sample: false,
            last_cwnd_reduction: None,
        }
    }

    pub(super) const fn cwnd(&self) -> u32 {
        self.cwnd
    }

    pub(super) const fn rto(&self) -> Duration {
        Duration::from_millis(self.rto_ms)
    }

    /// Updates rolling 2-minute minimum base delay and returns current queueing delay in µs.
    fn record_delay(&mut self, now: Instant, ts_diff_us: u32) -> i64 {
        let elapsed = now.saturating_duration_since(self.bucket_started);
        if elapsed >= BASE_DELAY_BUCKET_SPAN {
            let steps = (elapsed.as_secs() / BASE_DELAY_BUCKET_SPAN.as_secs()) as usize;
            let clear_count = steps.min(BASE_DELAY_BUCKETS);
            for _ in 0..clear_count {
                self.bucket_idx = (self.bucket_idx + 1) % BASE_DELAY_BUCKETS;
                self.buckets[self.bucket_idx] = None;
            }
            self.bucket_started = now;
        }

        // Expire any stale bucket older than 2 minutes.
        for slot in &mut self.buckets {
            if let Some((ts, _)) = *slot {
                if now.saturating_duration_since(ts) > BASE_DELAY_WINDOW {
                    *slot = None;
                }
            }
        }

        // Record minimum delay in current bucket (using modular signed diff for 32-bit wrap).
        let entry = &mut self.buckets[self.bucket_idx];
        match *entry {
            Some((_, cur_min)) => {
                if (ts_diff_us.wrapping_sub(cur_min) as i32) < 0 {
                    *entry = Some((now, ts_diff_us));
                }
            }
            None => *entry = Some((now, ts_diff_us)),
        }

        // Find minimum across all active buckets in the 2-minute window.
        let mut base = ts_diff_us;
        for (_, val) in self.buckets.iter().flatten() {
            if (val.wrapping_sub(base) as i32) < 0 {
                base = *val;
            }
        }

        i64::from(ts_diff_us.wrapping_sub(base) as i32).max(0)
    }

    /// Adjusts `cwnd` toward `CCONTROL_TARGET_US` (100 ms) per BEP 29 LEDBAT rules.
    pub(super) fn on_ack(&mut self, now: Instant, acked_bytes: u32, ts_diff_us: u32) {
        if acked_bytes == 0 || ts_diff_us == 0 {
            return;
        }
        let our_delay = self.record_delay(now, ts_diff_us);
        let off_target = (CCONTROL_TARGET_US - our_delay) as f64 / CCONTROL_TARGET_US as f64;
        let window_factor = f64::from(acked_bytes) / f64::from(self.cwnd.max(1));
        let scaled_gain = MAX_CWND_INCREASE_BYTES_PER_RTT * off_target * window_factor;
        let updated = (f64::from(self.cwnd) + scaled_gain)
            .clamp(f64::from(MIN_CWND), f64::from(MAX_CWND)) as u32;
        self.cwnd = updated;
    }

    /// Updates smoothed RTT and RTO from a non-retransmitted packet's round-trip time.
    pub(super) fn on_rtt_sample(&mut self, rtt: Duration) {
        let sample_ms = rtt.as_secs_f64() * 1000.0;
        if !self.has_rtt_sample {
            self.srtt_ms = sample_ms;
            self.rtt_var_ms = sample_ms / 2.0;
            self.has_rtt_sample = true;
        } else {
            let delta = (self.srtt_ms - sample_ms).abs();
            self.rtt_var_ms = 0.75 * self.rtt_var_ms + 0.25 * delta;
            self.srtt_ms = 0.875 * self.srtt_ms + 0.125 * sample_ms;
        }
        let computed = (self.srtt_ms + 4.0 * self.rtt_var_ms).round() as u64;
        self.rto_ms = computed.clamp(INITIAL_RTO_MS, MAX_RTO_MS);
    }

    /// Halves `cwnd` (at most once per RTT) on fast retransmit / packet loss.
    pub(super) fn on_packet_loss(&mut self, now: Instant) {
        let rtt = Duration::from_millis(self.srtt_ms.max(50.0) as u64);
        if let Some(prev) = self.last_cwnd_reduction {
            if now.saturating_duration_since(prev) < rtt {
                return;
            }
        }
        self.cwnd = (self.cwnd / 2).max(MIN_CWND);
        self.last_cwnd_reduction = Some(now);
    }

    /// Backs off exponentially on RTO timeout and shrinks `cwnd` to `MIN_CWND`.
    pub(super) fn on_timeout(&mut self, now: Instant) {
        self.cwnd = MIN_CWND;
        self.rto_ms = (self.rto_ms.saturating_mul(2)).clamp(INITIAL_RTO_MS, MAX_RTO_MS);
        self.last_cwnd_reduction = Some(now);
    }
}

struct StreamIo {
    read_buf: VecDeque<u8>,
    read_eof: bool,
    read_err: Option<ErrorKind>,
    read_waker: Option<Waker>,
    write_buf: VecDeque<u8>,
    write_closed: bool,
    write_err: Option<ErrorKind>,
    write_waker: Option<Waker>,
    stream_dropped: bool,
}

impl StreamIo {
    fn new() -> Self {
        Self {
            read_buf: VecDeque::with_capacity(64 * 1024),
            read_eof: false,
            read_err: None,
            read_waker: None,
            write_buf: VecDeque::with_capacity(64 * 1024),
            write_closed: false,
            write_err: None,
            write_waker: None,
            stream_dropped: false,
        }
    }

    fn advertised_wnd(&self) -> u32 {
        (MAX_RECV_WINDOW as usize).saturating_sub(self.read_buf.len()) as u32
    }

    fn fail(&mut self, kind: ErrorKind) {
        if self.read_err.is_none() {
            self.read_err = Some(kind);
        }
        if self.write_err.is_none() {
            self.write_err = Some(kind);
        }
        if let Some(w) = self.read_waker.take() {
            w.wake();
        }
        if let Some(w) = self.write_waker.take() {
            w.wake();
        }
    }
}

fn lock_io(io: &Arc<Mutex<StreamIo>>) -> std::sync::MutexGuard<'_, StreamIo> {
    io.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Reliable, congestion-controlled BEP 29 uTP stream implementing
/// [`tokio::io::AsyncRead`] + [`tokio::io::AsyncWrite`].
pub struct UtpStream {
    remote_addr: SocketAddr,
    io: Arc<Mutex<StreamIo>>,
    io_notify: Arc<Notify>,
}

impl UtpStream {
    /// Returns the remote UDP peer address of this uTP stream.
    pub const fn peer_addr(&self) -> SocketAddr {
        self.remote_addr
    }
}

impl Drop for UtpStream {
    fn drop(&mut self) {
        {
            let mut st = lock_io(&self.io);
            st.write_closed = true;
            st.stream_dropped = true;
        }
        self.io_notify.notify_one();
    }
}

impl AsyncRead for UtpStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut st = lock_io(&self.io);
        if !st.read_buf.is_empty() {
            let want = buf.remaining().min(st.read_buf.len());
            let (s1, s2) = st.read_buf.as_slices();
            let take1 = want.min(s1.len());
            buf.put_slice(&s1[..take1]);
            let take2 = want - take1;
            if take2 > 0 {
                buf.put_slice(&s2[..take2]);
            }
            st.read_buf.drain(..want);
            drop(st);
            self.io_notify.notify_one();
            return Poll::Ready(Ok(()));
        }
        if let Some(kind) = st.read_err {
            return Poll::Ready(Err(io::Error::from(kind)));
        }
        if st.read_eof {
            return Poll::Ready(Ok(()));
        }
        st.read_waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl AsyncWrite for UtpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let mut st = lock_io(&self.io);
        if let Some(kind) = st.write_err {
            return Poll::Ready(Err(io::Error::from(kind)));
        }
        if st.write_closed {
            return Poll::Ready(Err(io::Error::from(ErrorKind::BrokenPipe)));
        }
        let avail = MAX_WRITE_BUF.saturating_sub(st.write_buf.len());
        if avail == 0 {
            st.write_waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let to_copy = avail.min(data.len());
        st.write_buf.extend(&data[..to_copy]);
        drop(st);
        self.io_notify.notify_one();
        Poll::Ready(Ok(to_copy))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let st = lock_io(&self.io);
        if let Some(kind) = st.write_err {
            return Poll::Ready(Err(io::Error::from(kind)));
        }
        drop(st);
        self.io_notify.notify_one();
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        {
            let mut st = lock_io(&self.io);
            if let Some(kind) = st.write_err {
                return Poll::Ready(Err(io::Error::from(kind)));
            }
            st.write_closed = true;
        }
        self.io_notify.notify_one();
        Poll::Ready(Ok(()))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnState {
    SynSent,
    Connected,
    Closed,
}

struct InFlightPacket {
    seq_nr: u16,
    packet_type: PacketType,
    payload: Vec<u8>,
    sent_at: Instant,
    retransmits: u32,
    dup_acks: u32,
    sacked: bool,
}

impl InFlightPacket {
    fn payload_bytes(&self) -> u32 {
        self.payload.len() as u32
    }
}

pub(super) struct ConnInit {
    pub remote_addr: SocketAddr,
    pub recv_id: u16,
    pub send_id: u16,
    pub socket: Arc<UdpSocket>,
    pub routes: RouteMap,
    pub rx: mpsc::Receiver<UtpPacket>,
    pub wire: Option<Arc<WireCounters>>,
    pub epoch: Instant,
}

/// Spawns an outbound BEP 29 initiator connection (`ST_SYN` -> `ST_STATE`).
pub(super) fn spawn_outbound(
    init: ConnInit,
) -> (
    UtpStream,
    oneshot::Receiver<io::Result<()>>,
    tokio::task::JoinHandle<()>,
) {
    let io = Arc::new(Mutex::new(StreamIo::new()));
    let io_notify = Arc::new(Notify::new());
    let (connect_tx, connect_rx) = oneshot::channel();
    let stream = UtpStream {
        remote_addr: init.remote_addr,
        io: Arc::clone(&io),
        io_notify: Arc::clone(&io_notify),
    };
    let handle = tokio::spawn(run_connection(init, io, io_notify, None, Some(connect_tx)));
    (stream, connect_rx, handle)
}

/// Spawns an inbound BEP 29 acceptor connection initialized from a received `ST_SYN`.
pub(super) fn spawn_inbound(init: ConnInit, syn_pkt: UtpPacket, initial_seq: u16) -> UtpStream {
    let io = Arc::new(Mutex::new(StreamIo::new()));
    let io_notify = Arc::new(Notify::new());
    let stream = UtpStream {
        remote_addr: init.remote_addr,
        io: Arc::clone(&io),
        io_notify: Arc::clone(&io_notify),
    };
    tokio::spawn(run_connection(
        init,
        io,
        io_notify,
        Some((syn_pkt, initial_seq)),
        None,
    ));
    stream
}

#[inline]
fn now_us(epoch: Instant) -> u32 {
    (epoch.elapsed().as_micros() & 0xFFFF_FFFF) as u32
}

struct Driver {
    remote_addr: SocketAddr,
    recv_id: u16,
    send_id: u16,
    socket: Arc<UdpSocket>,
    routes: RouteMap,
    wire: Option<Arc<WireCounters>>,
    epoch: Instant,
    io: Arc<Mutex<StreamIo>>,
    state: ConnState,
    next_seq: u16,
    ack_nr: u16,
    remote_wnd: u32,
    last_remote_ts_diff_us: u32,
    ledbat: LedbatController,
    in_flight: VecDeque<InFlightPacket>,
    in_flight_bytes: u32,
    ooo_buf: HashMap<u16, Vec<u8>>,
    fin_sent: bool,
    remote_fin_seq: Option<u16>,
    remote_fin_delivered: bool,
    last_ack_nr_from_peer: Option<u16>,
    last_activity: Instant,
    connect_tx: Option<oneshot::Sender<io::Result<()>>>,
}

impl Driver {
    fn build_header(&self, pkt_type: PacketType, seq_nr: u16) -> UtpHeader {
        let conn_id = if pkt_type == PacketType::Syn {
            self.recv_id
        } else {
            self.send_id
        };
        let wnd_size = lock_io(&self.io).advertised_wnd();
        UtpHeader {
            packet_type: pkt_type,
            extension: EXT_NONE,
            connection_id: conn_id,
            timestamp_us: now_us(self.epoch),
            timestamp_diff_us: self.last_remote_ts_diff_us,
            wnd_size,
            seq_nr,
            ack_nr: self.ack_nr,
        }
    }

    fn current_sack(&self) -> Option<Vec<u8>> {
        if self.ooo_buf.is_empty() {
            None
        } else {
            build_sack_mask(self.ack_nr, self.ooo_buf.keys().copied())
        }
    }

    async fn send_packet(&mut self, pkt: &UtpPacket, is_retransmit: bool) -> io::Result<()> {
        let wire_bytes = pkt.encode();
        let sent = self.socket.send_to(&wire_bytes, self.remote_addr).await?;
        if let Some(ref counters) = self.wire {
            let overhead = if pkt.header.packet_type == PacketType::Data && !is_retransmit {
                pkt.header_and_ext_len() as u64
            } else {
                sent as u64
            };
            counters.record_tx(overhead);
        }
        self.last_activity = Instant::now();
        Ok(())
    }

    async fn send_state_ack(&mut self) -> io::Result<()> {
        // Per BEP 29, ST_STATE does NOT advance `next_seq`.
        let hdr = self.build_header(PacketType::State, self.next_seq);
        let pkt = UtpPacket::with_sack(hdr, self.current_sack(), Vec::new());
        self.send_packet(&pkt, false).await
    }

    async fn send_syn(&mut self) -> io::Result<()> {
        let hdr = self.build_header(PacketType::Syn, 1);
        let pkt = UtpPacket::new(hdr, Vec::new());
        self.send_packet(&pkt, false).await?;
        self.in_flight.push_back(InFlightPacket {
            seq_nr: 1,
            packet_type: PacketType::Syn,
            payload: Vec::new(),
            sent_at: Instant::now(),
            retransmits: 0,
            dup_acks: 0,
            sacked: false,
        });
        Ok(())
    }

    async fn flush_send_window(&mut self) -> io::Result<()> {
        if self.state != ConnState::Connected {
            return Ok(());
        }
        let eff_wnd = self.ledbat.cwnd().min(self.remote_wnd);

        loop {
            let avail_wnd = eff_wnd.saturating_sub(self.in_flight_bytes) as usize;
            if avail_wnd == 0 {
                break;
            }
            let chunk = {
                let mut st = lock_io(&self.io);
                if st.write_buf.is_empty() {
                    None
                } else {
                    let take = st.write_buf.len().min(MAX_PAYLOAD_SIZE).min(avail_wnd);
                    let data: Vec<u8> = st.write_buf.drain(..take).collect();
                    if let Some(w) = st.write_waker.take() {
                        w.wake();
                    }
                    Some(data)
                }
            };
            let Some(payload) = chunk else {
                break;
            };
            let seq = self.next_seq;
            self.next_seq = self.next_seq.wrapping_add(1);
            let hdr = self.build_header(PacketType::Data, seq);
            let pkt = UtpPacket::with_sack(hdr, self.current_sack(), payload.clone());
            self.send_packet(&pkt, false).await?;
            let plen = payload.len() as u32;
            self.in_flight_bytes = self.in_flight_bytes.saturating_add(plen);
            self.in_flight.push_back(InFlightPacket {
                seq_nr: seq,
                packet_type: PacketType::Data,
                payload,
                sent_at: Instant::now(),
                retransmits: 0,
                dup_acks: 0,
                sacked: false,
            });
        }

        // Send ST_FIN once caller has closed/dropped the write half and all buffered bytes are sent.
        if !self.fin_sent {
            let should_fin = {
                let st = lock_io(&self.io);
                st.write_closed && st.write_buf.is_empty()
            };
            if should_fin {
                let seq = self.next_seq;
                self.next_seq = self.next_seq.wrapping_add(1);
                let hdr = self.build_header(PacketType::Fin, seq);
                let pkt = UtpPacket::new(hdr, Vec::new());
                self.send_packet(&pkt, false).await?;
                self.in_flight.push_back(InFlightPacket {
                    seq_nr: seq,
                    packet_type: PacketType::Fin,
                    payload: Vec::new(),
                    sent_at: Instant::now(),
                    retransmits: 0,
                    dup_acks: 0,
                    sacked: false,
                });
                self.fin_sent = true;
            }
        }
        Ok(())
    }

    async fn handle_incoming(&mut self, pkt: UtpPacket) -> io::Result<()> {
        let now = Instant::now();
        self.last_activity = now;
        let rx_now_us = now_us(self.epoch);
        let diff = rx_now_us.wrapping_sub(pkt.header.timestamp_us);
        self.last_remote_ts_diff_us = if diff == 0 { 1 } else { diff };
        self.remote_wnd = pkt.header.wnd_size;

        if pkt.header.packet_type == PacketType::Reset {
            self.fail_and_close(ErrorKind::ConnectionReset);
            return Ok(());
        }

        if self.state == ConnState::SynSent {
            if matches!(pkt.header.packet_type, PacketType::State | PacketType::Data)
                && pkt.header.ack_nr == 1
            {
                // Pop SYN from in-flight and sample initial RTT.
                if let Some(syn) = self.in_flight.pop_front() {
                    if syn.retransmits == 0 {
                        self.ledbat
                            .on_rtt_sample(now.saturating_duration_since(syn.sent_at));
                    }
                }
                self.ack_nr = pkt.header.seq_nr.wrapping_sub(1);
                self.state = ConnState::Connected;
                if let Some(tx) = self.connect_tx.take() {
                    let _ = tx.send(Ok(()));
                }
                if pkt.header.packet_type == PacketType::Data {
                    self.handle_data_or_fin(pkt).await?;
                }
            }
            return Ok(());
        }

        if pkt.header.packet_type == PacketType::Syn {
            // Duplicate SYN from initiator (our initial ST_STATE was probably lost): re-ACK.
            self.send_state_ack().await?;
            return Ok(());
        }

        // Process cumulative ACK and Selective ACK from peer.
        self.process_acks(
            now,
            pkt.header.ack_nr,
            pkt.header.timestamp_diff_us,
            pkt.selective_ack.as_deref(),
        )
        .await?;

        match pkt.header.packet_type {
            PacketType::Data | PacketType::Fin => {
                self.handle_data_or_fin(pkt).await?;
            }
            PacketType::State | PacketType::Syn | PacketType::Reset => {}
        }

        self.flush_send_window().await?;
        Ok(())
    }

    async fn process_acks(
        &mut self,
        now: Instant,
        peer_ack: u16,
        ts_diff_us: u32,
        sack: Option<&[u8]>,
    ) -> io::Result<()> {
        let mut newly_acked_bytes = 0u32;

        while let Some(front) = self.in_flight.front() {
            if seq_le(front.seq_nr, peer_ack) {
                if let Some(acked) = self.in_flight.pop_front() {
                    let plen = acked.payload_bytes();
                    self.in_flight_bytes = self.in_flight_bytes.saturating_sub(plen);
                    newly_acked_bytes = newly_acked_bytes.saturating_add(plen);
                    if acked.retransmits == 0 {
                        self.ledbat
                            .on_rtt_sample(now.saturating_duration_since(acked.sent_at));
                    }
                }
            } else {
                break;
            }
        }

        let is_dup_ack = newly_acked_bytes == 0
            && !self.in_flight.is_empty()
            && self.last_ack_nr_from_peer == Some(peer_ack);
        self.last_ack_nr_from_peer = Some(peer_ack);

        // Apply Selective ACK marks and track gaps for fast retransmit.
        let mut highest_sacked: Option<u16> = None;
        if let Some(mask) = sack {
            for pkt in &mut self.in_flight {
                if sack_contains(mask, peer_ack, pkt.seq_nr) {
                    if !pkt.sacked {
                        pkt.sacked = true;
                        newly_acked_bytes = newly_acked_bytes.saturating_add(pkt.payload_bytes());
                    }
                    highest_sacked = Some(match highest_sacked {
                        Some(h) if seq_gt(h, pkt.seq_nr) => h,
                        _ => pkt.seq_nr,
                    });
                }
            }
        }

        if newly_acked_bytes > 0 {
            self.ledbat.on_ack(now, newly_acked_bytes, ts_diff_us);
        }

        // Fast retransmit on 3 duplicate ACKs or SACK holes past an unacked packet.
        let mut to_retransmit: Vec<usize> = Vec::new();
        for (idx, pkt) in self.in_flight.iter_mut().enumerate() {
            if pkt.sacked {
                continue;
            }
            let skipped_by_sack = highest_sacked.is_some_and(|h| seq_lt(pkt.seq_nr, h));
            if (is_dup_ack && idx == 0) || skipped_by_sack {
                pkt.dup_acks = pkt.dup_acks.saturating_add(1);
            }
            if pkt.dup_acks >= 3 {
                pkt.dup_acks = 0;
                to_retransmit.push(idx);
            }
        }

        if !to_retransmit.is_empty() {
            self.ledbat.on_packet_loss(now);
            for idx in to_retransmit {
                self.retransmit_at(idx, now).await?;
            }
        }
        Ok(())
    }

    async fn handle_data_or_fin(&mut self, pkt: UtpPacket) -> io::Result<()> {
        let seq = pkt.header.seq_nr;
        let expected = self.ack_nr.wrapping_add(1);

        if pkt.header.packet_type == PacketType::Fin {
            self.remote_fin_seq = Some(seq);
        }

        if seq == expected {
            if pkt.header.packet_type == PacketType::Data {
                {
                    let mut st = lock_io(&self.io);
                    st.read_buf.extend(&pkt.payload);
                    if let Some(w) = st.read_waker.take() {
                        w.wake();
                    }
                }
                self.ack_nr = seq;
            } else if pkt.header.packet_type == PacketType::Fin {
                self.ack_nr = seq;
                self.deliver_remote_fin();
            }

            // Drain any contiguous out-of-order buffered packets.
            loop {
                let next_expected = self.ack_nr.wrapping_add(1);
                if let Some(data) = self.ooo_buf.remove(&next_expected) {
                    {
                        let mut st = lock_io(&self.io);
                        st.read_buf.extend(&data);
                        if let Some(w) = st.read_waker.take() {
                            w.wake();
                        }
                    }
                    self.ack_nr = next_expected;
                } else if self.remote_fin_seq == Some(next_expected) {
                    self.ack_nr = next_expected;
                    self.deliver_remote_fin();
                    break;
                } else {
                    break;
                }
            }
        } else if seq_gt(seq, expected) {
            // Buffer out-of-order data packet within bounded window.
            if pkt.header.packet_type == PacketType::Data
                && self.ooo_buf.len() < MAX_OOO_PACKETS
                && seq_diff(seq, expected) < MAX_OOO_PACKETS as i16
            {
                self.ooo_buf.entry(seq).or_insert(pkt.payload);
            }
        }
        // Always send ST_STATE (including Selective ACK if out-of-order packets exist).
        self.send_state_ack().await
    }

    fn deliver_remote_fin(&mut self) {
        if !self.remote_fin_delivered {
            self.remote_fin_delivered = true;
            let mut st = lock_io(&self.io);
            st.read_eof = true;
            if let Some(w) = st.read_waker.take() {
                w.wake();
            }
        }
    }

    async fn retransmit_at(&mut self, idx: usize, now: Instant) -> io::Result<()> {
        let Some(entry) = self.in_flight.get_mut(idx) else {
            return Ok(());
        };
        entry.retransmits = entry.retransmits.saturating_add(1);
        entry.sent_at = now;
        let seq = entry.seq_nr;
        let ptype = entry.packet_type;
        let payload = entry.payload.clone();

        let hdr = self.build_header(ptype, seq);
        let pkt = if ptype == PacketType::Data {
            UtpPacket::with_sack(hdr, self.current_sack(), payload)
        } else {
            UtpPacket::new(hdr, payload)
        };
        self.send_packet(&pkt, true).await
    }

    async fn on_timer(&mut self) -> io::Result<()> {
        let now = Instant::now();
        let rto = self.ledbat.rto();

        if let Some(front) = self.in_flight.front() {
            if now.saturating_duration_since(front.sent_at) >= rto {
                if front.retransmits >= MAX_RETRIES {
                    self.fail_and_close(ErrorKind::TimedOut);
                    return Ok(());
                }
                self.ledbat.on_timeout(now);
                self.retransmit_at(0, now).await?;
            }
        } else if self.state == ConnState::Connected {
            // Zero-window probe if caller has data queued while peer advertised wnd == 0,
            // or periodic keepalive if idle.
            let has_queued = !lock_io(&self.io).write_buf.is_empty();
            if (has_queued
                && self.remote_wnd == 0
                && now.saturating_duration_since(self.last_activity) >= rto)
                || now.saturating_duration_since(self.last_activity) >= KEEPALIVE_INTERVAL
            {
                self.send_state_ack().await?;
            }
        }
        Ok(())
    }

    fn next_deadline(&self) -> tokio::time::Instant {
        let rto = self.ledbat.rto();
        if let Some(front) = self.in_flight.front() {
            tokio::time::Instant::from_std(front.sent_at + rto)
        } else {
            let has_queued = !lock_io(&self.io).write_buf.is_empty();
            if has_queued && self.remote_wnd == 0 {
                tokio::time::Instant::from_std(self.last_activity + rto)
            } else {
                tokio::time::Instant::from_std(self.last_activity + KEEPALIVE_INTERVAL)
            }
        }
    }

    fn is_done(&self) -> bool {
        if self.state == ConnState::Closed {
            return true;
        }
        if self.fin_sent && self.in_flight.is_empty() {
            let dropped = lock_io(&self.io).stream_dropped;
            if dropped || self.remote_fin_delivered {
                return true;
            }
        }
        false
    }

    fn fail_and_close(&mut self, kind: ErrorKind) {
        self.state = ConnState::Closed;
        lock_io(&self.io).fail(kind);
        if let Some(tx) = self.connect_tx.take() {
            let _ = tx.send(Err(io::Error::from(kind)));
        }
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.routes.lock() {
            guard.remove(&(self.remote_addr, self.recv_id));
        }
    }
}

async fn run_connection(
    mut init: ConnInit,
    io: Arc<Mutex<StreamIo>>,
    io_notify: Arc<Notify>,
    inbound_syn: Option<(UtpPacket, u16)>,
    connect_tx: Option<oneshot::Sender<io::Result<()>>>,
) {
    let now = Instant::now();
    let (state, next_seq, ack_nr, remote_wnd) = match &inbound_syn {
        Some((syn, start_seq)) => (
            ConnState::Connected,
            (*start_seq).max(1),
            syn.header.seq_nr,
            syn.header.wnd_size.max(MAX_PAYLOAD_SIZE as u32),
        ),
        None => (ConnState::SynSent, 2, 0, MAX_RECV_WINDOW),
    };

    let mut driver = Driver {
        remote_addr: init.remote_addr,
        recv_id: init.recv_id,
        send_id: init.send_id,
        socket: init.socket,
        routes: init.routes,
        wire: init.wire,
        epoch: init.epoch,
        io,
        state,
        next_seq,
        ack_nr,
        remote_wnd,
        last_remote_ts_diff_us: 0,
        ledbat: LedbatController::new(now),
        in_flight: VecDeque::new(),
        in_flight_bytes: 0,
        ooo_buf: HashMap::new(),
        fin_sent: false,
        remote_fin_seq: None,
        remote_fin_delivered: false,
        last_ack_nr_from_peer: None,
        last_activity: now,
        connect_tx,
    };

    if let Some((syn, _)) = inbound_syn {
        let rx_now = now_us(driver.epoch);
        let diff = rx_now.wrapping_sub(syn.header.timestamp_us);
        driver.last_remote_ts_diff_us = if diff == 0 { 1 } else { diff };
        if driver.send_state_ack().await.is_err() {
            driver.fail_and_close(ErrorKind::BrokenPipe);
            return;
        }
    } else if driver.send_syn().await.is_err() {
        driver.fail_and_close(ErrorKind::BrokenPipe);
        return;
    }

    while !driver.is_done() {
        let deadline = driver.next_deadline();
        tokio::select! {
            maybe_pkt = init.rx.recv() => {
                let Some(pkt) = maybe_pkt else {
                    driver.fail_and_close(ErrorKind::ConnectionAborted);
                    break;
                };
                if driver.handle_incoming(pkt).await.is_err() {
                    driver.fail_and_close(ErrorKind::BrokenPipe);
                    break;
                }
            }
            () = io_notify.notified() => {
                if driver.flush_send_window().await.is_err() {
                    driver.fail_and_close(ErrorKind::BrokenPipe);
                    break;
                }
            }
            () = tokio::time::sleep_until(deadline) => {
                if driver.on_timer().await.is_err() {
                    driver.fail_and_close(ErrorKind::BrokenPipe);
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::{LedbatController, CCONTROL_TARGET_US, INITIAL_CWND, MIN_CWND};

    #[test]
    fn ledbat_grows_cwnd_under_target_delay_and_shrinks_above_target() {
        let start = Instant::now();
        let mut cc = LedbatController::new(start);
        assert_eq!(cc.cwnd(), INITIAL_CWND);
        assert!(cc.rto() >= Duration::from_millis(500));

        // Base delay = 20 ms -> queueing delay = 0 ms < 100 ms target -> cwnd increases.
        cc.on_ack(start + Duration::from_millis(10), 1380, 20_000);
        let after_low = cc.cwnd();
        assert!(after_low > INITIAL_CWND);

        // Spike one-way delay to 250 ms -> queueing delay = 230 ms > 100 ms target -> cwnd decreases.
        cc.on_ack(
            start + Duration::from_millis(50),
            1380,
            20_000 + (CCONTROL_TARGET_US as u32) * 2 + 30_000,
        );
        assert!(cc.cwnd() < after_low);

        // Exponential RTO backoff on timeout.
        let rto0 = cc.rto();
        cc.on_timeout(start + Duration::from_secs(1));
        assert_eq!(cc.cwnd(), MIN_CWND);
        assert_eq!(cc.rto(), rto0 * 2);
    }
}
