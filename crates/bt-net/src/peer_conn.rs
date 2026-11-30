//! Async peer wire connection over TCP or BEP 29 uTP (BEP 3 handshake + framed messages).

use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bt_core::{peer::HANDSHAKE_LEN, Handshake, InfoHash, PeerId, PeerMessage, PeerWireError};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::utp::{UtpMux, UtpStream};
use crate::WireCounters;

/// Unified async byte stream abstracting TCP and BEP 29 uTP transports.
pub enum PeerStream {
    Tcp(TcpStream),
    Utp(UtpStream),
}

impl PeerStream {
    /// Returns the short transport identifier (`"TCP"` or `"uTP"`).
    pub const fn transport_kind(&self) -> &'static str {
        match self {
            Self::Tcp(_) => "TCP",
            Self::Utp(_) => "uTP",
        }
    }

    /// Returns the remote peer's socket address.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Self::Tcp(s) => s.peer_addr(),
            Self::Utp(s) => Ok(s.peer_addr()),
        }
    }
}

impl AsyncRead for PeerStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => Pin::new(s).poll_read(cx, buf),
            Self::Utp(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for PeerStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(s) => Pin::new(s).poll_write(cx, data),
            Self::Utp(s) => Pin::new(s).poll_write(cx, data),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => Pin::new(s).poll_flush(cx),
            Self::Utp(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(s) => Pin::new(s).poll_shutdown(cx),
            Self::Utp(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

const MAX_FRAME_LEN: usize = 2 * 1024 * 1024; // 2 MiB safety cap
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Errors returned by [`PeerConnection`].
#[derive(Debug)]
pub enum PeerConnError {
    Io(io::Error),
    Wire(PeerWireError),
    Timeout,
    InfoHashMismatch {
        expected: InfoHash,
        actual: InfoHash,
    },
    UnknownInfoHash(InfoHash),
    FrameTooLarge(usize),
    ConnectionClosed,
}

impl fmt::Display for PeerConnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "peer I/O error: {e}"),
            Self::Wire(e) => write!(f, "peer wire protocol error: {e}"),
            Self::Timeout => write!(f, "peer handshake timed out"),
            Self::InfoHashMismatch { expected, actual } => {
                write!(
                    f,
                    "peer info-hash mismatch: expected {expected}, got {actual}"
                )
            }
            Self::UnknownInfoHash(hash) => write!(f, "peer requested unknown info-hash: {hash}"),
            Self::FrameTooLarge(n) => write!(f, "peer frame too large: {n} bytes"),
            Self::ConnectionClosed => write!(f, "peer closed connection"),
        }
    }
}

impl std::error::Error for PeerConnError {}

impl From<io::Error> for PeerConnError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<PeerWireError> for PeerConnError {
    fn from(value: PeerWireError) -> Self {
        Self::Wire(value)
    }
}

/// An established BEP 3 peer wire connection running over TCP or BEP 29 uTP.
pub struct PeerConnection {
    stream: PeerStream,
    read_buf: Vec<u8>,
    remote_peer_id: PeerId,
    remote_supports_extensions: bool,
    remote_addr: SocketAddr,
    wire_counters: Option<Arc<WireCounters>>,
    pending_overhead_rx: u64,
    pending_overhead_tx: u64,
}

impl PeerConnection {
    /// Connects over TCP to `addr` and performs the BEP 3 client-side handshake.
    pub async fn connect(
        addr: SocketAddr,
        info_hash: InfoHash,
        our_peer_id: PeerId,
    ) -> Result<Self, PeerConnError> {
        let stream = timeout(CONNECT_TIMEOUT, TcpStream::connect(addr))
            .await
            .map_err(|_| PeerConnError::Timeout)??;
        Self::connect_stream(PeerStream::Tcp(stream), addr, info_hash, our_peer_id).await
    }

    /// Connects over BEP 29 uTP via `mux` and performs the BEP 3 client-side handshake.
    pub async fn connect_utp(
        mux: &UtpMux,
        addr: SocketAddr,
        info_hash: InfoHash,
        our_peer_id: PeerId,
        connect_timeout: Duration,
    ) -> Result<Self, PeerConnError> {
        let stream = mux.connect(addr, connect_timeout).await.map_err(|e| {
            if e.kind() == io::ErrorKind::TimedOut {
                PeerConnError::Timeout
            } else {
                PeerConnError::Io(e)
            }
        })?;
        Self::connect_stream(PeerStream::Utp(stream), addr, info_hash, our_peer_id).await
    }

    /// Performs the BEP 3 client-side handshake over an already-established [`PeerStream`].
    pub async fn connect_stream(
        mut stream: PeerStream,
        remote_addr: SocketAddr,
        info_hash: InfoHash,
        our_peer_id: PeerId,
    ) -> Result<Self, PeerConnError> {
        let hs = Handshake::new(info_hash, our_peer_id);
        timeout(HANDSHAKE_TIMEOUT, async {
            stream.write_all(&hs.encode()).await?;
            stream.flush().await
        })
        .await
        .map_err(|_| PeerConnError::Timeout)??;

        let mut resp_buf = [0u8; HANDSHAKE_LEN];
        timeout(HANDSHAKE_TIMEOUT, stream.read_exact(&mut resp_buf))
            .await
            .map_err(|_| PeerConnError::Timeout)??;

        let remote_hs = Handshake::decode(&resp_buf)?;
        if remote_hs.info_hash != info_hash {
            return Err(PeerConnError::InfoHashMismatch {
                expected: info_hash,
                actual: remote_hs.info_hash,
            });
        }

        Ok(Self {
            stream,
            read_buf: Vec::with_capacity(32 * 1024),
            remote_peer_id: remote_hs.peer_id,
            remote_supports_extensions: remote_hs.supports_extensions(),
            remote_addr,
            wire_counters: None,
            pending_overhead_rx: HANDSHAKE_LEN as u64,
            pending_overhead_tx: HANDSHAKE_LEN as u64,
        })
    }

    /// Accepts an inbound TCP stream and performs the BEP 3 server-side handshake.
    pub async fn accept(
        stream: TcpStream,
        expected_info_hash: InfoHash,
        our_peer_id: PeerId,
    ) -> Result<Self, PeerConnError> {
        Self::accept_stream(PeerStream::Tcp(stream), expected_info_hash, our_peer_id).await
    }

    /// Accepts an inbound [`PeerStream`] (TCP or uTP) and performs the BEP 3 server-side handshake.
    pub async fn accept_stream(
        mut stream: PeerStream,
        expected_info_hash: InfoHash,
        our_peer_id: PeerId,
    ) -> Result<Self, PeerConnError> {
        let remote_addr = stream.peer_addr()?;
        let mut req_buf = [0u8; HANDSHAKE_LEN];
        timeout(HANDSHAKE_TIMEOUT, stream.read_exact(&mut req_buf))
            .await
            .map_err(|_| PeerConnError::Timeout)??;

        let remote_hs = Handshake::decode(&req_buf)?;
        if remote_hs.info_hash != expected_info_hash {
            return Err(PeerConnError::InfoHashMismatch {
                expected: expected_info_hash,
                actual: remote_hs.info_hash,
            });
        }

        let hs = Handshake::new(expected_info_hash, our_peer_id);
        timeout(HANDSHAKE_TIMEOUT, async {
            stream.write_all(&hs.encode()).await?;
            stream.flush().await
        })
        .await
        .map_err(|_| PeerConnError::Timeout)??;

        Ok(Self {
            stream,
            read_buf: Vec::with_capacity(32 * 1024),
            remote_peer_id: remote_hs.peer_id,
            remote_supports_extensions: remote_hs.supports_extensions(),
            remote_addr,
            wire_counters: None,
            pending_overhead_rx: HANDSHAKE_LEN as u64,
            pending_overhead_tx: HANDSHAKE_LEN as u64,
        })
    }

    /// Accepts an inbound TCP stream for any active torrent recognized by `has_torrent`.
    pub async fn accept_with_lookup<F>(
        stream: TcpStream,
        has_torrent: F,
        our_peer_id: PeerId,
    ) -> Result<(Self, InfoHash), PeerConnError>
    where
        F: FnOnce(InfoHash) -> bool,
    {
        Self::accept_stream_with_lookup(PeerStream::Tcp(stream), has_torrent, our_peer_id).await
    }

    /// Accepts an inbound [`PeerStream`] (TCP or uTP) for any active torrent recognized by `has_torrent`.
    pub async fn accept_stream_with_lookup<F>(
        mut stream: PeerStream,
        has_torrent: F,
        our_peer_id: PeerId,
    ) -> Result<(Self, InfoHash), PeerConnError>
    where
        F: FnOnce(InfoHash) -> bool,
    {
        let remote_addr = stream.peer_addr()?;
        let mut req_buf = [0u8; HANDSHAKE_LEN];
        timeout(HANDSHAKE_TIMEOUT, stream.read_exact(&mut req_buf))
            .await
            .map_err(|_| PeerConnError::Timeout)??;

        let remote_hs = Handshake::decode(&req_buf)?;
        if !has_torrent(remote_hs.info_hash) {
            return Err(PeerConnError::UnknownInfoHash(remote_hs.info_hash));
        }

        let hs = Handshake::new(remote_hs.info_hash, our_peer_id);
        timeout(HANDSHAKE_TIMEOUT, async {
            stream.write_all(&hs.encode()).await?;
            stream.flush().await
        })
        .await
        .map_err(|_| PeerConnError::Timeout)??;

        Ok((
            Self {
                stream,
                read_buf: Vec::with_capacity(32 * 1024),
                remote_peer_id: remote_hs.peer_id,
                remote_supports_extensions: remote_hs.supports_extensions(),
                remote_addr,
                wire_counters: None,
                pending_overhead_rx: HANDSHAKE_LEN as u64,
                pending_overhead_tx: HANDSHAKE_LEN as u64,
            },
            remote_hs.info_hash,
        ))
    }

    pub const fn remote_peer_id(&self) -> &PeerId {
        &self.remote_peer_id
    }

    pub const fn remote_addr(&self) -> SocketAddr {
        self.remote_addr
    }

    /// Returns the underlying transport name (`"TCP"` or `"uTP"`).
    pub const fn transport_kind(&self) -> &'static str {
        self.stream.transport_kind()
    }

    /// Returns `true` if the remote handshake advertised BEP 10 extension support.
    pub const fn remote_supports_extensions(&self) -> bool {
        self.remote_supports_extensions
    }

    /// Attaches a shared [`WireCounters`] sink to record handshake and protocol overhead bytes.
    pub fn attach_wire_counters(&mut self, counters: Arc<WireCounters>) {
        if self.pending_overhead_rx > 0 {
            counters.record_rx(self.pending_overhead_rx);
            self.pending_overhead_rx = 0;
        }
        if self.pending_overhead_tx > 0 {
            counters.record_tx(self.pending_overhead_tx);
            self.pending_overhead_tx = 0;
        }
        self.wire_counters = Some(counters);
    }

    fn record_overhead_tx(&mut self, bytes: u64) {
        if let Some(ref counters) = self.wire_counters {
            counters.record_tx(bytes);
        } else {
            self.pending_overhead_tx = self.pending_overhead_tx.saturating_add(bytes);
        }
    }

    fn record_overhead_rx(&mut self, bytes: u64) {
        if let Some(ref counters) = self.wire_counters {
            counters.record_rx(bytes);
        } else {
            self.pending_overhead_rx = self.pending_overhead_rx.saturating_add(bytes);
        }
    }

    /// Sends a length-prefixed [`PeerMessage`] over TCP and flushes immediately.
    pub async fn send(&mut self, msg: &PeerMessage) -> Result<(), PeerConnError> {
        let encoded = msg.encode();
        self.stream.write_all(&encoded).await?;
        self.stream.flush().await?;
        self.record_overhead_tx(msg.overhead_len() as u64);
        Ok(())
    }

    /// Reads the next length-prefixed [`PeerMessage`] from TCP.
    ///
    /// Cancel-safe: all bytes already read from the socket are buffered in `self.read_buf`,
    /// so dropping the future mid-frame inside `tokio::select!` or `tokio::time::timeout`
    /// never loses bytes or desynchronizes the wire stream.
    pub async fn recv(&mut self) -> Result<PeerMessage, PeerConnError> {
        loop {
            if self.read_buf.len() >= 4 {
                let frame_len = u32::from_be_bytes([
                    self.read_buf[0],
                    self.read_buf[1],
                    self.read_buf[2],
                    self.read_buf[3],
                ]) as usize;
                if frame_len > MAX_FRAME_LEN {
                    return Err(PeerConnError::FrameTooLarge(frame_len));
                }
                let total_len = 4 + frame_len;
                if self.read_buf.len() >= total_len {
                    let (msg, consumed) = PeerMessage::decode_frame(&self.read_buf[..total_len])?;
                    self.read_buf.drain(..consumed);
                    self.record_overhead_rx(msg.overhead_len() as u64);
                    return Ok(msg);
                }
            }

            let n = self.stream.read_buf(&mut self.read_buf).await?;
            if n == 0 {
                return Err(PeerConnError::ConnectionClosed);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn tcp_handshake_and_message_exchange() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let info_hash = InfoHash::new([0x42; 20]);

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut conn = PeerConnection::accept(stream, info_hash, *b"-PC0001-SERVER000001")
                .await
                .unwrap();
            conn.send(&PeerMessage::Unchoke).await.unwrap();
            let req = conn.recv().await.unwrap();
            assert_eq!(
                req,
                PeerMessage::Request {
                    index: 0,
                    begin: 0,
                    length: 16384
                }
            );
        });

        let mut client = PeerConnection::connect(addr, info_hash, *b"-PC0001-CLIENT000001")
            .await
            .unwrap();
        assert_eq!(client.remote_peer_id(), b"-PC0001-SERVER000001");
        assert_eq!(client.recv().await.unwrap(), PeerMessage::Unchoke);
        client
            .send(&PeerMessage::Request {
                index: 0,
                begin: 0,
                length: 16384,
            })
            .await
            .unwrap();

        server.await.unwrap();
    }

    #[tokio::test]
    async fn recv_is_cancel_safe_across_partial_frames() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let info_hash = InfoHash::new([0x55; 20]);

        let payload = vec![0xAB; 1024];
        let full_frame = PeerMessage::Piece {
            index: 3,
            begin: 0,
            block: payload.clone(),
        }
        .encode();
        let split_at = 11; // mid-frame after 4-byte length + header

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut hs_buf = [0u8; HANDSHAKE_LEN];
            stream.read_exact(&mut hs_buf).await.unwrap();
            let hs = Handshake::new(info_hash, *b"-PC0001-SERVER000002");
            stream.write_all(&hs.encode()).await.unwrap();

            // Send first half of the frame, pause so client cancels recv() mid-frame, then send rest.
            stream.write_all(&full_frame[..split_at]).await.unwrap();
            stream.flush().await.unwrap();
            tokio::time::sleep(Duration::from_millis(80)).await;
            stream.write_all(&full_frame[split_at..]).await.unwrap();
            stream.flush().await.unwrap();
        });

        let mut client = PeerConnection::connect(addr, info_hash, *b"-PC0001-CLIENT000002")
            .await
            .unwrap();

        // Cancel recv() mid-frame via timeout
        let cancelled = timeout(Duration::from_millis(30), client.recv()).await;
        assert!(cancelled.is_err(), "first recv should time out mid-frame");

        // Second recv() must resume cleanly without losing the buffered prefix bytes
        let msg = timeout(Duration::from_secs(2), client.recv())
            .await
            .expect("second recv should succeed")
            .expect("frame should decode cleanly");
        assert_eq!(
            msg,
            PeerMessage::Piece {
                index: 3,
                begin: 0,
                block: payload,
            }
        );

        server.await.unwrap();
    }
}
