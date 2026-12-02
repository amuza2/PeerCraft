//! Async peer wire connection over TCP or BEP 29 uTP (BEP 3 handshake + MSE/PE encryption + framed messages).

use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bt_core::{
    peer::HANDSHAKE_LEN, EncryptionMode, Handshake, InfoHash, PeerId, PeerMessage, PeerWireError,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::mse::{
    accept_mse, initiate_mse, MseCrypto, MseError, MseStream, BT_PROTOCOL_HEADER, CRYPTO_PLAINTEXT,
    CRYPTO_RC4,
};
use crate::proxy::{connect_via_proxy, ProxyConfig, ProxyTarget};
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

    /// Returns the remote peer's normalized socket address (`::ffff:a.b.c.d` -> `a.b.c.d`).
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        let addr = match self {
            Self::Tcp(s) => s.peer_addr()?,
            Self::Utp(s) => s.peer_addr(),
        };
        Ok(bt_core::normalize_socket_addr(addr))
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
const PROXY_CONNECT_TIMEOUT: Duration = Duration::from_secs(8);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Errors returned by [`PeerConnection`].
#[derive(Debug)]
pub enum PeerConnError {
    Io(io::Error),
    Wire(PeerWireError),
    Mse(MseError),
    EncryptionRequired,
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
            Self::Mse(e) => write!(f, "peer MSE error: {e}"),
            Self::EncryptionRequired => {
                write!(
                    f,
                    "peer sent legacy plaintext handshake but encryption is required"
                )
            }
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

impl From<MseError> for PeerConnError {
    fn from(value: MseError) -> Self {
        Self::Mse(value)
    }
}

/// An established BEP 3 peer wire connection running over TCP or BEP 29 uTP,
/// optionally wrapped in MSE / PE RC4 stream encryption.
pub struct PeerConnection {
    stream: MseStream<PeerStream>,
    read_buf: Vec<u8>,
    remote_peer_id: PeerId,
    remote_supports_extensions: bool,
    remote_addr: SocketAddr,
    wire_counters: Option<Arc<WireCounters>>,
    pending_overhead_rx: u64,
    pending_overhead_tx: u64,
    used_mse: bool,
}

impl PeerConnection {
    async fn open_tcp_stream(
        addr: SocketAddr,
        proxy: Option<&ProxyConfig>,
    ) -> Result<TcpStream, PeerConnError> {
        if let Some(proxy_cfg) = proxy {
            connect_via_proxy(ProxyTarget::Socket(addr), proxy_cfg, PROXY_CONNECT_TIMEOUT)
                .await
                .map_err(|e| {
                    if e.kind() == io::ErrorKind::TimedOut {
                        PeerConnError::Timeout
                    } else {
                        PeerConnError::Io(e)
                    }
                })
        } else {
            Ok(timeout(CONNECT_TIMEOUT, TcpStream::connect(addr))
                .await
                .map_err(|_| PeerConnError::Timeout)??)
        }
    }

    /// Connects over TCP to `addr` and performs the plaintext BEP 3 client-side handshake.
    pub async fn connect(
        addr: SocketAddr,
        info_hash: InfoHash,
        our_peer_id: PeerId,
    ) -> Result<Self, PeerConnError> {
        Self::connect_with_proxy(addr, info_hash, our_peer_id, None).await
    }

    /// Connects over TCP to `addr` (directly or through `proxy`) and performs the plaintext BEP 3 handshake.
    pub async fn connect_with_proxy(
        addr: SocketAddr,
        info_hash: InfoHash,
        our_peer_id: PeerId,
        proxy: Option<&ProxyConfig>,
    ) -> Result<Self, PeerConnError> {
        let stream = Self::open_tcp_stream(addr, proxy).await?;
        Self::connect_stream(PeerStream::Tcp(stream), addr, info_hash, our_peer_id).await
    }

    /// Connects over TCP to `addr` using the requested [`EncryptionMode`] policy.
    ///
    /// - [`EncryptionMode::Disabled`]: plaintext BEP 3 handshake only.
    /// - [`EncryptionMode::Enabled`]: attempts MSE (`0x02 | 0x01`) handshake (caller may fall back on `PeerConnError::Mse`).
    /// - [`EncryptionMode::Forced`]: requires MSE with RC4 (`0x02`) only.
    pub async fn connect_encrypted(
        addr: SocketAddr,
        info_hash: InfoHash,
        our_peer_id: PeerId,
        mode: EncryptionMode,
    ) -> Result<Self, PeerConnError> {
        Self::connect_encrypted_with_proxy(addr, info_hash, our_peer_id, mode, None).await
    }

    /// Connects over TCP to `addr` (directly or through `proxy`) using the requested [`EncryptionMode`] policy.
    pub async fn connect_encrypted_with_proxy(
        addr: SocketAddr,
        info_hash: InfoHash,
        our_peer_id: PeerId,
        mode: EncryptionMode,
        proxy: Option<&ProxyConfig>,
    ) -> Result<Self, PeerConnError> {
        let stream = Self::open_tcp_stream(addr, proxy).await?;
        Self::connect_stream_encrypted(PeerStream::Tcp(stream), addr, info_hash, our_peer_id, mode)
            .await
    }

    /// Connects over BEP 29 uTP via `mux` and performs the plaintext BEP 3 client-side handshake.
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

    /// Connects over BEP 29 uTP via `mux` using the requested [`EncryptionMode`] policy.
    pub async fn connect_utp_encrypted(
        mux: &UtpMux,
        addr: SocketAddr,
        info_hash: InfoHash,
        our_peer_id: PeerId,
        connect_timeout: Duration,
        mode: EncryptionMode,
    ) -> Result<Self, PeerConnError> {
        let stream = mux.connect(addr, connect_timeout).await.map_err(|e| {
            if e.kind() == io::ErrorKind::TimedOut {
                PeerConnError::Timeout
            } else {
                PeerConnError::Io(e)
            }
        })?;
        Self::connect_stream_encrypted(PeerStream::Utp(stream), addr, info_hash, our_peer_id, mode)
            .await
    }

    /// Performs the plaintext BEP 3 client-side handshake over an already-established [`PeerStream`].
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
            stream: MseStream::plaintext(stream),
            read_buf: Vec::with_capacity(32 * 1024),
            remote_peer_id: remote_hs.peer_id,
            remote_supports_extensions: remote_hs.supports_extensions(),
            remote_addr: bt_core::normalize_socket_addr(remote_addr),
            wire_counters: None,
            pending_overhead_rx: HANDSHAKE_LEN as u64,
            pending_overhead_tx: HANDSHAKE_LEN as u64,
            used_mse: false,
        })
    }

    /// Performs an MSE / PE + BEP 3 client-side handshake over an already-established [`PeerStream`].
    pub async fn connect_stream_encrypted(
        stream: PeerStream,
        remote_addr: SocketAddr,
        info_hash: InfoHash,
        our_peer_id: PeerId,
        mode: EncryptionMode,
    ) -> Result<Self, PeerConnError> {
        let crypto_provide = match mode {
            EncryptionMode::Disabled => {
                return Self::connect_stream(stream, remote_addr, info_hash, our_peer_id).await;
            }
            EncryptionMode::Enabled => CRYPTO_RC4 | CRYPTO_PLAINTEXT,
            EncryptionMode::Forced => CRYPTO_RC4,
        };

        let hs = Handshake::new(info_hash, our_peer_id);
        let hs_bytes = hs.encode();
        let mut mse_res = timeout(
            HANDSHAKE_TIMEOUT,
            initiate_mse(stream, info_hash, crypto_provide, &hs_bytes),
        )
        .await
        .map_err(|_| {
            PeerConnError::Mse(MseError::Io(io::Error::new(
                io::ErrorKind::TimedOut,
                "MSE handshake timed out",
            )))
        })??;

        let mut resp_buf = [0u8; HANDSHAKE_LEN];
        timeout(HANDSHAKE_TIMEOUT, mse_res.stream.read_exact(&mut resp_buf))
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
            stream: mse_res.stream,
            read_buf: Vec::with_capacity(32 * 1024),
            remote_peer_id: remote_hs.peer_id,
            remote_supports_extensions: remote_hs.supports_extensions(),
            remote_addr: bt_core::normalize_socket_addr(remote_addr),
            wire_counters: None,
            pending_overhead_rx: mse_res.wire_rx.saturating_add(HANDSHAKE_LEN as u64),
            pending_overhead_tx: mse_res.wire_tx.saturating_add(HANDSHAKE_LEN as u64),
            used_mse: true,
        })
    }

    /// Accepts an inbound TCP stream (auto-detecting plaintext BEP 3 or MSE / PE).
    pub async fn accept(
        stream: TcpStream,
        expected_info_hash: InfoHash,
        our_peer_id: PeerId,
    ) -> Result<Self, PeerConnError> {
        Self::accept_stream(PeerStream::Tcp(stream), expected_info_hash, our_peer_id).await
    }

    /// Accepts an inbound [`PeerStream`] (TCP or uTP), auto-detecting plaintext BEP 3 or MSE / PE.
    pub async fn accept_stream(
        stream: PeerStream,
        expected_info_hash: InfoHash,
        our_peer_id: PeerId,
    ) -> Result<Self, PeerConnError> {
        match Self::accept_stream_with_policy(
            stream,
            &[expected_info_hash],
            EncryptionMode::Enabled,
            true,
            our_peer_id,
        )
        .await
        {
            Ok((conn, _)) => Ok(conn),
            Err(PeerConnError::UnknownInfoHash(actual)) => Err(PeerConnError::InfoHashMismatch {
                expected: expected_info_hash,
                actual,
            }),
            Err(e) => Err(e),
        }
    }

    /// Accepts an inbound TCP stream strictly as legacy plaintext BEP 3 (rejecting MSE).
    pub async fn accept_plaintext(
        stream: TcpStream,
        expected_info_hash: InfoHash,
        our_peer_id: PeerId,
    ) -> Result<Self, PeerConnError> {
        Self::accept_stream_plaintext(PeerStream::Tcp(stream), expected_info_hash, our_peer_id)
            .await
    }

    /// Accepts an inbound [`PeerStream`] strictly as legacy plaintext BEP 3 (rejecting MSE).
    pub async fn accept_stream_plaintext(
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
            stream: MseStream::plaintext(stream),
            read_buf: Vec::with_capacity(32 * 1024),
            remote_peer_id: remote_hs.peer_id,
            remote_supports_extensions: remote_hs.supports_extensions(),
            remote_addr: bt_core::normalize_socket_addr(remote_addr),
            wire_counters: None,
            pending_overhead_rx: HANDSHAKE_LEN as u64,
            pending_overhead_tx: HANDSHAKE_LEN as u64,
            used_mse: false,
        })
    }

    /// Accepts an inbound TCP stream according to `mode` and `allow_incoming_legacy`,
    /// inspecting the first 20 bytes to route legacy plaintext vs. MSE / PE.
    pub async fn accept_with_policy(
        stream: TcpStream,
        active_info_hashes: &[InfoHash],
        mode: EncryptionMode,
        allow_incoming_legacy: bool,
        our_peer_id: PeerId,
    ) -> Result<(Self, InfoHash), PeerConnError> {
        Self::accept_stream_with_policy(
            PeerStream::Tcp(stream),
            active_info_hashes,
            mode,
            allow_incoming_legacy,
            our_peer_id,
        )
        .await
    }

    /// Accepts an inbound [`PeerStream`] (TCP or uTP) according to `mode` and
    /// `allow_incoming_legacy`, inspecting the first 20 bytes to route legacy plaintext vs. MSE / PE.
    pub async fn accept_stream_with_policy(
        mut stream: PeerStream,
        active_info_hashes: &[InfoHash],
        mode: EncryptionMode,
        allow_incoming_legacy: bool,
        our_peer_id: PeerId,
    ) -> Result<(Self, InfoHash), PeerConnError> {
        let remote_addr = stream.peer_addr()?;
        let mut prefix = [0u8; 20];
        timeout(HANDSHAKE_TIMEOUT, stream.read_exact(&mut prefix))
            .await
            .map_err(|_| PeerConnError::Timeout)??;

        if prefix == *BT_PROTOCOL_HEADER {
            if mode == EncryptionMode::Forced || !allow_incoming_legacy {
                return Err(PeerConnError::EncryptionRequired);
            }

            let mut req_buf = [0u8; HANDSHAKE_LEN];
            req_buf[..20].copy_from_slice(&prefix);
            timeout(HANDSHAKE_TIMEOUT, stream.read_exact(&mut req_buf[20..]))
                .await
                .map_err(|_| PeerConnError::Timeout)??;

            let remote_hs = Handshake::decode(&req_buf)?;
            if !active_info_hashes.contains(&remote_hs.info_hash) {
                return Err(PeerConnError::UnknownInfoHash(remote_hs.info_hash));
            }

            let hs = Handshake::new(remote_hs.info_hash, our_peer_id);
            timeout(HANDSHAKE_TIMEOUT, async {
                stream.write_all(&hs.encode()).await?;
                stream.flush().await
            })
            .await
            .map_err(|_| PeerConnError::Timeout)??;

            return Ok((
                Self {
                    stream: MseStream::plaintext(stream),
                    read_buf: Vec::with_capacity(32 * 1024),
                    remote_peer_id: remote_hs.peer_id,
                    remote_supports_extensions: remote_hs.supports_extensions(),
                    remote_addr,
                    wire_counters: None,
                    pending_overhead_rx: HANDSHAKE_LEN as u64,
                    pending_overhead_tx: HANDSHAKE_LEN as u64,
                    used_mse: false,
                },
                remote_hs.info_hash,
            ));
        }

        if mode == EncryptionMode::Disabled {
            return Err(PeerConnError::Mse(MseError::Disabled));
        }

        let mut mse_res = timeout(
            HANDSHAKE_TIMEOUT,
            accept_mse(stream, prefix, active_info_hashes, mode),
        )
        .await
        .map_err(|_| {
            PeerConnError::Mse(MseError::Io(io::Error::new(
                io::ErrorKind::TimedOut,
                "MSE handshake timed out",
            )))
        })??;

        let mut req_buf = [0u8; HANDSHAKE_LEN];
        timeout(HANDSHAKE_TIMEOUT, mse_res.stream.read_exact(&mut req_buf))
            .await
            .map_err(|_| PeerConnError::Timeout)??;

        let remote_hs = Handshake::decode(&req_buf)?;
        if remote_hs.info_hash != mse_res.info_hash {
            return Err(PeerConnError::InfoHashMismatch {
                expected: mse_res.info_hash,
                actual: remote_hs.info_hash,
            });
        }

        let hs = Handshake::new(mse_res.info_hash, our_peer_id);
        timeout(HANDSHAKE_TIMEOUT, async {
            mse_res.stream.write_all(&hs.encode()).await?;
            mse_res.stream.flush().await
        })
        .await
        .map_err(|_| PeerConnError::Timeout)??;

        Ok((
            Self {
                stream: mse_res.stream,
                read_buf: Vec::with_capacity(32 * 1024),
                remote_peer_id: remote_hs.peer_id,
                remote_supports_extensions: remote_hs.supports_extensions(),
                remote_addr,
                wire_counters: None,
                pending_overhead_rx: mse_res.wire_rx.saturating_add(HANDSHAKE_LEN as u64),
                pending_overhead_tx: mse_res.wire_tx.saturating_add(HANDSHAKE_LEN as u64),
                used_mse: true,
            },
            mse_res.info_hash,
        ))
    }

    /// Accepts an inbound TCP stream for any active torrent recognized by `has_torrent` (plaintext BEP 3).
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

    /// Accepts an inbound [`PeerStream`] (TCP or uTP) for any active torrent recognized by `has_torrent` (plaintext BEP 3).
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
                stream: MseStream::plaintext(stream),
                read_buf: Vec::with_capacity(32 * 1024),
                remote_peer_id: remote_hs.peer_id,
                remote_supports_extensions: remote_hs.supports_extensions(),
                remote_addr,
                wire_counters: None,
                pending_overhead_rx: HANDSHAKE_LEN as u64,
                pending_overhead_tx: HANDSHAKE_LEN as u64,
                used_mse: false,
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
        self.stream.inner_ref().transport_kind()
    }

    /// Returns `true` if the connection uses RC4 stream encryption after the MSE handshake.
    pub const fn is_encrypted(&self) -> bool {
        self.stream.is_encrypted()
    }

    /// Returns the negotiated stream crypto mode (`Plaintext` or `Rc4`).
    pub const fn mse_crypto(&self) -> MseCrypto {
        self.stream.crypto()
    }

    /// Returns `true` if this connection negotiated via the MSE / PE handshake.
    pub const fn used_mse(&self) -> bool {
        self.used_mse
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

    /// Sends a length-prefixed [`PeerMessage`] and flushes immediately.
    pub async fn send(&mut self, msg: &PeerMessage) -> Result<(), PeerConnError> {
        let encoded = msg.encode();
        self.stream.write_all(&encoded).await?;
        self.stream.flush().await?;
        self.record_overhead_tx(msg.overhead_len() as u64);
        Ok(())
    }

    /// Reads the next length-prefixed [`PeerMessage`].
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
            assert!(!conn.is_encrypted());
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
        assert!(!client.is_encrypted());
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
    async fn tcp_mse_forced_handshake_and_message_exchange() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let info_hash = InfoHash::new([0x77; 20]);

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (mut conn, matched) = PeerConnection::accept_with_policy(
                stream,
                &[info_hash],
                EncryptionMode::Forced,
                true,
                *b"-PC0001-MSESRV000001",
            )
            .await
            .unwrap();
            assert_eq!(matched, info_hash);
            assert!(conn.is_encrypted());
            assert!(conn.used_mse());
            conn.send(&PeerMessage::Unchoke).await.unwrap();
            let req = conn.recv().await.unwrap();
            assert_eq!(
                req,
                PeerMessage::Request {
                    index: 2,
                    begin: 0,
                    length: 16384
                }
            );
        });

        let mut client = PeerConnection::connect_encrypted(
            addr,
            info_hash,
            *b"-PC0001-MSECLI000001",
            EncryptionMode::Forced,
        )
        .await
        .unwrap();
        assert!(client.is_encrypted());
        assert!(client.used_mse());
        assert_eq!(client.remote_peer_id(), b"-PC0001-MSESRV000001");
        assert_eq!(client.recv().await.unwrap(), PeerMessage::Unchoke);
        client
            .send(&PeerMessage::Request {
                index: 2,
                begin: 0,
                length: 16384,
            })
            .await
            .unwrap();

        server.await.unwrap();
    }

    #[tokio::test]
    async fn forced_policy_rejects_incoming_legacy_plaintext() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let info_hash = InfoHash::new([0x88; 20]);

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            PeerConnection::accept_with_policy(
                stream,
                &[info_hash],
                EncryptionMode::Forced,
                true,
                *b"-PC0001-MSESRV000002",
            )
            .await
        });

        let client_res = PeerConnection::connect(addr, info_hash, *b"-PC0001-LEGACY000001").await;
        assert!(client_res.is_err());

        let server_res = server.await.unwrap();
        assert!(matches!(server_res, Err(PeerConnError::EncryptionRequired)));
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
