//! BEP 3 HTTP and BEP 15 UDP tracker announce clients.

use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bt_core::{bencode, normalize_socket_addr, BencodeError, BencodeValue, InfoHash, PeerId};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpStream, UdpSocket};
use tokio::time::timeout;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tokio_rustls::TlsConnector;

use crate::proxy::{connect_via_proxy, ProxyConfig, ProxyTarget};
use crate::WireCounters;

/// BEP 15 UDP tracker protocol magic constant.
const UDP_PROTOCOL_ID: u64 = 0x417_2710_1980;
const UDP_ACTION_CONNECT: u32 = 0;
const UDP_ACTION_ANNOUNCE: u32 = 1;
const UDP_ACTION_SCRAPE: u32 = 2;
const UDP_ACTION_ERROR: u32 = 3;

const TRACKER_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP_PER_ADDR_CONNECT_TIMEOUT: Duration = Duration::from_secs(4);
const UDP_RETRANSMIT_INTERVAL: Duration = Duration::from_millis(1500);
const UDP_PER_ADDR_TIMEOUT: Duration = Duration::from_millis(3500);
const FALLBACK_LISTEN_PORT: u16 = 6881;
const MAX_HTTP_REDIRECTS: usize = 3;

/// Tracker announce event (BEP 3 / BEP 15).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnnounceEvent {
    Started,
    Stopped,
    Completed,
}

impl AnnounceEvent {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Stopped => "stopped",
            Self::Completed => "completed",
        }
    }

    pub const fn as_udp_code(event: Option<Self>) -> u32 {
        match event {
            None => 0,
            Some(Self::Completed) => 1,
            Some(Self::Started) => 2,
            Some(Self::Stopped) => 3,
        }
    }
}

/// Parameters for an HTTP or UDP tracker announce request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnnounceRequest {
    pub info_hash: InfoHash,
    pub peer_id: PeerId,
    pub port: u16,
    pub uploaded: u64,
    pub downloaded: u64,
    pub left: u64,
    pub compact: bool,
    pub event: Option<AnnounceEvent>,
}

impl AnnounceRequest {
    /// Builds a BEP 3 HTTP GET query URL for `tracker_url`.
    pub fn build_http_url(&self, tracker_url: &str) -> String {
        let sep = if tracker_url.contains('?') { '&' } else { '?' };
        let peer_id_enc = percent_encode_bytes(&self.peer_id);
        let mut url = format!(
            "{tracker_url}{sep}info_hash={}&peer_id={peer_id_enc}&port={}&uploaded={}&downloaded={}&left={}&compact={}&numwant=50",
            self.info_hash.to_url_encoded(),
            self.port,
            self.uploaded,
            self.downloaded,
            self.left,
            u8::from(self.compact),
        );
        if let Some(ev) = self.event {
            url.push_str("&event=");
            url.push_str(ev.as_str());
        }
        url
    }
}

/// Decoded tracker announce response (BEP 3 / BEP 15 / BEP 23).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnnounceResponse {
    pub interval: u64,
    /// Optional `min interval` (de-facto tracker extension): the shortest time a client
    /// should wait between regular announces.
    pub min_interval: Option<u64>,
    pub complete: Option<u64>,
    pub incomplete: Option<u64>,
    pub peers: Vec<SocketAddr>,
}

/// Errors returned by HTTP or UDP tracker clients.
#[derive(Debug)]
pub enum TrackerError {
    Bencode(BencodeError),
    Io(io::Error),
    Timeout,
    UnsupportedScheme(String),
    InvalidUrl(String),
    HttpStatus(u16),
    InvalidHttpResponse,
    NotADict,
    FailureReason(String),
    MissingField(&'static str),
    InvalidCompactPeersLength(usize),
    InvalidCompactPeers6Length(usize),
    InvalidUdpResponse(&'static str),
    Tls(String),
}

impl fmt::Display for TrackerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bencode(e) => write!(f, "tracker bencode error: {e}"),
            Self::Io(e) => write!(f, "tracker I/O error: {e}"),
            Self::Timeout => write!(f, "tracker request timed out"),
            Self::UnsupportedScheme(u) => write!(f, "unsupported tracker URL scheme: {u}"),
            Self::InvalidUrl(u) => write!(f, "invalid tracker URL: {u}"),
            Self::HttpStatus(code) => write!(f, "tracker returned HTTP status {code}"),
            Self::InvalidHttpResponse => write!(f, "malformed HTTP response from tracker"),
            Self::NotADict => write!(f, "tracker response is not a bencode dictionary"),
            Self::FailureReason(msg) => write!(f, "tracker returned failure: {msg}"),
            Self::MissingField(name) => write!(f, "tracker response missing '{name}'"),
            Self::InvalidCompactPeersLength(n) => {
                write!(f, "compact peers length ({n}) is not a multiple of 6")
            }
            Self::InvalidCompactPeers6Length(n) => {
                write!(f, "compact peers6 length ({n}) is not a multiple of 18")
            }
            Self::InvalidUdpResponse(reason) => write!(f, "invalid UDP tracker response: {reason}"),
            Self::Tls(reason) => write!(f, "tracker TLS error: {reason}"),
        }
    }
}

impl std::error::Error for TrackerError {}

impl From<BencodeError> for TrackerError {
    fn from(value: BencodeError) -> Self {
        Self::Bencode(value)
    }
}

impl From<io::Error> for TrackerError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

impl AnnounceResponse {
    /// Parses a bencoded HTTP tracker response (supports BEP 23 compact peer lists).
    pub fn from_bencode(bytes: &[u8]) -> Result<Self, TrackerError> {
        let val = bencode::decode(bytes)?;
        let dict = val.as_dict().ok_or(TrackerError::NotADict)?;

        if let Some(reason) = dict
            .get(b"failure reason".as_slice())
            .and_then(BencodeValue::as_str)
        {
            return Err(TrackerError::FailureReason(reason.to_owned()));
        }

        let interval = dict
            .get(b"interval".as_slice())
            .and_then(BencodeValue::as_int)
            .ok_or(TrackerError::MissingField("interval"))?
            .max(0) as u64;

        let min_interval = dict
            .get(b"min interval".as_slice())
            .and_then(BencodeValue::as_int)
            .map(|n| n.max(0) as u64);

        let complete = dict
            .get(b"complete".as_slice())
            .and_then(BencodeValue::as_int)
            .map(|n| n.max(0) as u64);
        let incomplete = dict
            .get(b"incomplete".as_slice())
            .and_then(BencodeValue::as_int)
            .map(|n| n.max(0) as u64);

        let peers_val = dict.get(b"peers".as_slice());
        let peers6_val = dict.get(b"peers6".as_slice());
        if peers_val.is_none() && peers6_val.is_none() {
            return Err(TrackerError::MissingField("peers"));
        }

        let mut peers = Vec::new();
        if let Some(val) = peers_val {
            if let Some(compact_bytes) = val.as_bytes() {
                for addr in parse_compact_peers(compact_bytes)? {
                    if !peers.contains(&addr) {
                        peers.push(addr);
                    }
                }
            } else if let Some(list) = val.as_list() {
                for item in list {
                    if let Some(d) = item.as_dict() {
                        if let (Some(ip_str), Some(port_i64)) = (
                            d.get(b"ip".as_slice()).and_then(BencodeValue::as_str),
                            d.get(b"port".as_slice()).and_then(BencodeValue::as_int),
                        ) {
                            if let (Ok(ip), Ok(port)) =
                                (ip_str.parse::<IpAddr>(), u16::try_from(port_i64))
                            {
                                let addr = normalize_socket_addr(SocketAddr::new(ip, port));
                                if !peers.contains(&addr) {
                                    peers.push(addr);
                                }
                            }
                        }
                    }
                }
            }
        }
        if let Some(compact6) = peers6_val.and_then(BencodeValue::as_bytes) {
            for addr in parse_compact_peers_v6(compact6)? {
                if !peers.contains(&addr) {
                    peers.push(addr);
                }
            }
        }

        Ok(Self {
            interval,
            min_interval,
            complete,
            incomplete,
            peers,
        })
    }
}

/// Parsed `http://` or `https://` tracker URL components.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedHttpUrl<'a> {
    use_tls: bool,
    authority: &'a str,
    host: &'a str,
    port: u16,
    path: &'a str,
}

fn parse_http_tracker_url(url: &str) -> Result<ParsedHttpUrl<'_>, TrackerError> {
    let (use_tls, default_port, rest) = if let Some(r) = url.strip_prefix("https://") {
        (true, 443u16, r)
    } else if let Some(r) = url.strip_prefix("http://") {
        (false, 80u16, r)
    } else {
        return Err(TrackerError::UnsupportedScheme(url.to_owned()));
    };

    let (authority, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    let (host, port) = split_host_port(authority, default_port)?;
    Ok(ParsedHttpUrl {
        use_tls,
        authority,
        host,
        port,
        path,
    })
}

fn shared_tls_config() -> Result<Arc<ClientConfig>, TrackerError> {
    static CONFIG: OnceLock<Result<Arc<ClientConfig>, String>> = OnceLock::new();
    let res = CONFIG.get_or_init(|| {
        let roots = RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        };
        let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
        ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| e.to_string())
            .map(|b| Arc::new(b.with_root_certificates(roots).with_no_client_auth()))
    });
    res.clone().map_err(TrackerError::Tls)
}

async fn exchange_http<S>(
    stream: &mut S,
    http_req: &[u8],
    counters: Option<&WireCounters>,
) -> Result<Vec<u8>, TrackerError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    timeout(TRACKER_TIMEOUT, async {
        stream.write_all(http_req).await?;
        stream.flush().await
    })
    .await
    .map_err(|_| TrackerError::Timeout)??;
    if let Some(c) = counters {
        c.record_tx(http_req.len() as u64);
    }

    let mut raw_resp = Vec::new();
    let res = timeout(TRACKER_TIMEOUT, stream.read_to_end(&mut raw_resp)).await;
    if let Some(c) = counters {
        c.record_rx(raw_resp.len() as u64);
    }
    res.map_err(|_| TrackerError::Timeout)??;
    Ok(raw_resp)
}

fn extract_location_header(headers: &str) -> Option<&str> {
    for line in headers.lines().skip(1) {
        if let Some((name, value)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("location") {
                let loc = value.trim();
                if !loc.is_empty() {
                    return Some(loc);
                }
            }
        }
    }
    None
}

fn resolve_redirect_url(current: &ParsedHttpUrl<'_>, location: &str) -> String {
    if location.starts_with("http://") || location.starts_with("https://") {
        location.to_owned()
    } else {
        let scheme = if current.use_tls { "https" } else { "http" };
        if location.starts_with('/') {
            format!("{scheme}://{}{location}", current.authority)
        } else {
            format!("{scheme}://{}/{location}", current.authority)
        }
    }
}

/// Result of an HTTP/HTTPS or BEP 15 UDP tracker `scrape` request for a single `info_hash`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScrapeResponse {
    pub complete: u64,
    pub incomplete: u64,
    pub downloaded: u64,
}

impl ScrapeResponse {
    /// Parses a bencoded HTTP/HTTPS tracker scrape response for `info_hash`.
    pub fn from_bencode(bytes: &[u8], info_hash: InfoHash) -> Result<Self, TrackerError> {
        let val = bencode::decode(bytes)?;
        let dict = val.as_dict().ok_or(TrackerError::NotADict)?;
        if let Some(reason) = dict
            .get(b"failure reason".as_slice())
            .and_then(BencodeValue::as_str)
        {
            return Err(TrackerError::FailureReason(reason.to_owned()));
        }
        let files = dict
            .get(b"files".as_slice())
            .and_then(BencodeValue::as_dict)
            .ok_or(TrackerError::MissingField("files"))?;
        let entry = files
            .get(info_hash.as_bytes().as_slice())
            .and_then(BencodeValue::as_dict)
            .ok_or(TrackerError::MissingField("files.<info_hash>"))?;
        let complete = entry
            .get(b"complete".as_slice())
            .and_then(BencodeValue::as_int)
            .map(|v| v.max(0) as u64)
            .unwrap_or(0);
        let incomplete = entry
            .get(b"incomplete".as_slice())
            .and_then(BencodeValue::as_int)
            .map(|v| v.max(0) as u64)
            .unwrap_or(0);
        let downloaded = entry
            .get(b"downloaded".as_slice())
            .and_then(BencodeValue::as_int)
            .map(|v| v.max(0) as u64)
            .unwrap_or(0);
        Ok(Self {
            complete,
            incomplete,
            downloaded,
        })
    }
}

/// Derives the standard BitTorrent HTTP/HTTPS scrape URL by replacing the last `/announce`
/// path segment with `/scrape` and appending `info_hash=<percent-encoded>`.
/// Returns `None` if `tracker_url` is not HTTP(S) or does not contain a `/announce` path segment.
pub fn derive_http_scrape_url(tracker_url: &str, info_hash: InfoHash) -> Option<String> {
    let scheme_end = if tracker_url.starts_with("http://") {
        7
    } else if tracker_url.starts_with("https://") {
        8
    } else {
        return None;
    };

    let without_fragment = tracker_url.split('#').next().unwrap_or(tracker_url);
    let (base, query) = match without_fragment.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (without_fragment, None),
    };

    let path_start = base[scheme_end..].find('/').map(|i| scheme_end + i)?;
    let last_slash = base[path_start..].rfind('/').map(|i| path_start + i)?;
    let last_seg = &base[last_slash + 1..];
    let tail = last_seg.strip_prefix("announce")?;

    let mut out = String::with_capacity(without_fragment.len() + 64);
    out.push_str(&base[..=last_slash]);
    out.push_str("scrape");
    out.push_str(tail);
    let encoded_ih = percent_encode_bytes(info_hash.as_bytes());
    match query {
        Some(q) if !q.is_empty() => {
            out.push('?');
            out.push_str(q);
            out.push_str("&info_hash=");
            out.push_str(&encoded_ih);
        }
        _ => {
            out.push_str("?info_hash=");
            out.push_str(&encoded_ih);
        }
    }
    Some(out)
}

/// Scrapes an `http://`, `https://`, or `udp://` tracker for `info_hash`.
pub async fn scrape(
    tracker_url: &str,
    info_hash: InfoHash,
) -> Result<ScrapeResponse, TrackerError> {
    scrape_inner(tracker_url, info_hash, None, None).await
}

/// Same as [`scrape`], routing HTTP/HTTPS requests through `proxy` and blocking UDP when active.
pub async fn scrape_with_proxy(
    tracker_url: &str,
    info_hash: InfoHash,
    proxy: Option<&ProxyConfig>,
) -> Result<ScrapeResponse, TrackerError> {
    scrape_inner(tracker_url, info_hash, None, proxy).await
}

/// Same as [`scrape`], additionally recording raw HTTP/UDP wire bytes into `counters`.
pub async fn scrape_counted(
    tracker_url: &str,
    info_hash: InfoHash,
    counters: &WireCounters,
) -> Result<ScrapeResponse, TrackerError> {
    scrape_inner(tracker_url, info_hash, Some(counters), None).await
}

/// Same as [`scrape_counted`], routing HTTP/HTTPS requests through `proxy` and blocking UDP when active.
pub async fn scrape_counted_with_proxy(
    tracker_url: &str,
    info_hash: InfoHash,
    counters: &WireCounters,
    proxy: Option<&ProxyConfig>,
) -> Result<ScrapeResponse, TrackerError> {
    scrape_inner(tracker_url, info_hash, Some(counters), proxy).await
}

async fn scrape_inner(
    tracker_url: &str,
    info_hash: InfoHash,
    counters: Option<&WireCounters>,
    proxy: Option<&ProxyConfig>,
) -> Result<ScrapeResponse, TrackerError> {
    if tracker_url.starts_with("http://") || tracker_url.starts_with("https://") {
        http_scrape_inner(tracker_url, info_hash, counters, proxy).await
    } else if tracker_url.starts_with("udp://") {
        if proxy.is_some() {
            return Err(TrackerError::FailureReason(
                "UDP trackers are disabled while a proxy is active".to_owned(),
            ));
        }
        udp_scrape_inner(tracker_url, info_hash, counters).await
    } else {
        Err(TrackerError::UnsupportedScheme(tracker_url.to_owned()))
    }
}

/// Performs an HTTP/HTTPS tracker scrape following redirects up to 3 hops.
pub async fn http_scrape(
    tracker_url: &str,
    info_hash: InfoHash,
) -> Result<ScrapeResponse, TrackerError> {
    http_scrape_inner(tracker_url, info_hash, None, None).await
}

async fn http_scrape_inner(
    tracker_url: &str,
    info_hash: InfoHash,
    counters: Option<&WireCounters>,
    proxy: Option<&ProxyConfig>,
) -> Result<ScrapeResponse, TrackerError> {
    let scrape_url = derive_http_scrape_url(tracker_url, info_hash)
        .ok_or_else(|| TrackerError::FailureReason("tracker does not support scrape".to_owned()))?;
    let body = fetch_http_body(&scrape_url, counters, proxy).await?;
    ScrapeResponse::from_bencode(&body, info_hash)
}

/// Encodes a 36-byte BEP 15 UDP scrape request (action = 2) for a single `info_hash`.
pub fn encode_udp_scrape_request(connection_id: u64, tx_id: u32, info_hash: InfoHash) -> [u8; 36] {
    let mut req = [0u8; 36];
    req[0..8].copy_from_slice(&connection_id.to_be_bytes());
    req[8..12].copy_from_slice(&UDP_ACTION_SCRAPE.to_be_bytes());
    req[12..16].copy_from_slice(&tx_id.to_be_bytes());
    req[16..36].copy_from_slice(info_hash.as_bytes());
    req
}

/// Decodes a BEP 15 UDP scrape response (8-byte header + 12-byte `(seeders, completed, leechers)`).
pub fn decode_udp_scrape_response(
    buf: &[u8],
    expected_tx_id: u32,
) -> Result<ScrapeResponse, TrackerError> {
    if buf.len() < 8 {
        return Err(TrackerError::InvalidUdpResponse(
            "scrape response too short",
        ));
    }
    let resp_action = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let resp_tx = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
    if resp_tx != expected_tx_id {
        return Err(TrackerError::InvalidUdpResponse(
            "scrape transaction id mismatch",
        ));
    }
    if resp_action == UDP_ACTION_ERROR {
        let msg = String::from_utf8_lossy(&buf[8..]).into_owned();
        return Err(TrackerError::FailureReason(msg));
    }
    if resp_action != UDP_ACTION_SCRAPE {
        return Err(TrackerError::InvalidUdpResponse("unexpected scrape action"));
    }
    if buf.len() < 20 {
        return Err(TrackerError::InvalidUdpResponse(
            "scrape payload missing 12-byte entry",
        ));
    }
    let seeders = u64::from(u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]));
    let completed = u64::from(u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]));
    let leechers = u64::from(u32::from_be_bytes([buf[16], buf[17], buf[18], buf[19]]));
    Ok(ScrapeResponse {
        complete: seeders,
        incomplete: leechers,
        downloaded: completed,
    })
}

/// DNS lookup timeout for tracker hostnames.
pub const DNS_TIMEOUT: Duration = Duration::from_secs(4);

/// Deduplicates, normalizes, and interleaves IPv4/IPv6 resolved addresses while preserving
/// every resolved `SocketAddr` so unreachable addresses of one family immediately fall back
/// to the other family without dropping any candidates.
fn order_resolved_addrs<I: IntoIterator<Item = SocketAddr>>(resolved: I) -> Vec<SocketAddr> {
    let mut v4: Vec<SocketAddr> = Vec::new();
    let mut v6: Vec<SocketAddr> = Vec::new();
    let mut first_is_v6 = None;
    for raw in resolved {
        let addr = normalize_socket_addr(raw);
        if first_is_v6.is_none() {
            first_is_v6 = Some(addr.is_ipv6());
        }
        if addr.is_ipv4() {
            if !v4.contains(&addr) {
                v4.push(addr);
            }
        } else if !v6.contains(&addr) {
            v6.push(addr);
        }
    }
    let mut combined = Vec::with_capacity(v4.len() + v6.len());
    let (mut primary, mut secondary) = if first_is_v6 == Some(true) {
        (v6.into_iter(), v4.into_iter())
    } else {
        (v4.into_iter(), v6.into_iter())
    };
    loop {
        match (primary.next(), secondary.next()) {
            (None, None) => break,
            (Some(a), Some(b)) => {
                combined.push(a);
                combined.push(b);
            }
            (Some(a), None) => combined.push(a),
            (None, Some(b)) => combined.push(b),
        }
    }
    combined
}

async fn resolve_tracker_addrs(host: &str, port: u16) -> Result<Vec<SocketAddr>, TrackerError> {
    let resolved = timeout(DNS_TIMEOUT, tokio::net::lookup_host((host, port)))
        .await
        .map_err(|_| TrackerError::Timeout)??;
    let combined = order_resolved_addrs(resolved);
    if combined.is_empty() {
        return Err(TrackerError::Io(std::io::Error::new(
            std::io::ErrorKind::AddrNotAvailable,
            format!("no resolved address for {host}:{port}"),
        )));
    }
    Ok(combined)
}

async fn bind_udp_for_target(target: SocketAddr) -> Result<UdpSocket, TrackerError> {
    let socket = if target.is_ipv4() {
        UdpSocket::bind("0.0.0.0:0").await?
    } else {
        crate::bind_udp_v6_only(0)?
    };
    socket.connect(target).await?;
    Ok(socket)
}

async fn connect_tracker_tcp(host: &str, port: u16) -> Result<TcpStream, TrackerError> {
    let addrs = resolve_tracker_addrs(host, port).await?;
    connect_tracker_tcp_addrs(&addrs).await
}

async fn connect_tracker_tcp_addrs(addrs: &[SocketAddr]) -> Result<TcpStream, TrackerError> {
    if addrs.is_empty() {
        return Err(TrackerError::Io(io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            "no resolved tracker address",
        )));
    }
    let per_addr_timeout = if addrs.len() == 1 {
        TRACKER_TIMEOUT
    } else {
        HTTP_PER_ADDR_CONNECT_TIMEOUT
    };
    let mut last_err = TrackerError::Timeout;
    for &target in addrs {
        match timeout(per_addr_timeout, TcpStream::connect(target)).await {
            Ok(Ok(stream)) => return Ok(stream),
            Ok(Err(err)) => last_err = TrackerError::Io(err),
            Err(_) => last_err = TrackerError::Timeout,
        }
    }
    Err(last_err)
}

async fn udp_send_recv_with_retransmit(
    socket: &UdpSocket,
    req: &[u8],
    resp_buf: &mut [u8],
    counters: Option<&WireCounters>,
) -> Result<usize, TrackerError> {
    let sent = socket.send(req).await?;
    if let Some(c) = counters {
        c.record_tx(sent as u64);
    }
    match timeout(UDP_RETRANSMIT_INTERVAL, socket.recv(resp_buf)).await {
        Ok(res) => {
            let n = res?;
            if let Some(c) = counters {
                c.record_rx(n as u64);
            }
            Ok(n)
        }
        Err(_) => {
            let resent = socket.send(req).await?;
            if let Some(c) = counters {
                c.record_tx(resent as u64);
            }
            let n = socket.recv(resp_buf).await?;
            if let Some(c) = counters {
                c.record_rx(n as u64);
            }
            Ok(n)
        }
    }
}

/// Performs a BEP 15 UDP tracker connect + scrape (action = 2) handshake,
/// trying all resolved IPv4/IPv6 addresses with multi-address fallback and 1.5s retransmission.
pub async fn udp_scrape(
    tracker_url: &str,
    info_hash: InfoHash,
) -> Result<ScrapeResponse, TrackerError> {
    udp_scrape_inner(tracker_url, info_hash, None).await
}

async fn udp_scrape_inner(
    tracker_url: &str,
    info_hash: InfoHash,
    counters: Option<&WireCounters>,
) -> Result<ScrapeResponse, TrackerError> {
    let rest = tracker_url
        .strip_prefix("udp://")
        .ok_or_else(|| TrackerError::InvalidUrl(tracker_url.to_owned()))?;
    let authority = rest.split('/').next().unwrap_or(rest);
    let (host, port) = split_host_port(authority, 80)?;

    let addrs = resolve_tracker_addrs(host, port).await?;
    udp_scrape_addrs(&addrs, info_hash, counters).await
}

async fn udp_scrape_addrs(
    addrs: &[SocketAddr],
    info_hash: InfoHash,
    counters: Option<&WireCounters>,
) -> Result<ScrapeResponse, TrackerError> {
    if addrs.is_empty() {
        return Err(TrackerError::Io(io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            "no resolved tracker address",
        )));
    }
    let mut last_err = TrackerError::Timeout;
    for &target in addrs {
        let attempt = timeout(UDP_PER_ADDR_TIMEOUT, async {
            let socket = bind_udp_for_target(target).await?;
            let (connection_id, _tx_connect) = udp_connect(&socket, counters).await?;
            let tx_scrape = next_transaction_id();
            let req = encode_udp_scrape_request(connection_id, tx_scrape, info_hash);
            let mut resp = [0u8; 256];
            let n = udp_send_recv_with_retransmit(&socket, &req, &mut resp, counters).await?;
            decode_udp_scrape_response(&resp[..n], tx_scrape)
        })
        .await;
        match attempt {
            Ok(Ok(scraped)) => return Ok(scraped),
            Ok(Err(err)) => last_err = err,
            Err(_) => last_err = TrackerError::Timeout,
        }
    }
    Err(last_err)
}

/// Announces to an `http://`, `https://`, or `udp://` tracker URL.
pub async fn announce(
    tracker_url: &str,
    req: &AnnounceRequest,
) -> Result<AnnounceResponse, TrackerError> {
    announce_inner(tracker_url, req, None, None).await
}

/// Same as [`announce`], routing HTTP/HTTPS requests through `proxy` and blocking UDP when active.
pub async fn announce_with_proxy(
    tracker_url: &str,
    req: &AnnounceRequest,
    proxy: Option<&ProxyConfig>,
) -> Result<AnnounceResponse, TrackerError> {
    announce_inner(tracker_url, req, None, proxy).await
}

/// Same as [`announce`], additionally recording raw HTTP/UDP wire bytes into `counters`.
pub async fn announce_counted(
    tracker_url: &str,
    req: &AnnounceRequest,
    counters: &WireCounters,
) -> Result<AnnounceResponse, TrackerError> {
    announce_inner(tracker_url, req, Some(counters), None).await
}

/// Same as [`announce_counted`], routing HTTP/HTTPS requests through `proxy` and blocking UDP when active.
pub async fn announce_counted_with_proxy(
    tracker_url: &str,
    req: &AnnounceRequest,
    counters: &WireCounters,
    proxy: Option<&ProxyConfig>,
) -> Result<AnnounceResponse, TrackerError> {
    announce_inner(tracker_url, req, Some(counters), proxy).await
}

async fn announce_inner(
    tracker_url: &str,
    req: &AnnounceRequest,
    counters: Option<&WireCounters>,
    proxy: Option<&ProxyConfig>,
) -> Result<AnnounceResponse, TrackerError> {
    if tracker_url.starts_with("http://") || tracker_url.starts_with("https://") {
        http_announce_inner(tracker_url, req, counters, proxy).await
    } else if tracker_url.starts_with("udp://") {
        if proxy.is_some() {
            return Err(TrackerError::FailureReason(
                "UDP trackers are disabled while a proxy is active".to_owned(),
            ));
        }
        udp_announce_inner(tracker_url, req, counters).await
    } else {
        Err(TrackerError::UnsupportedScheme(tracker_url.to_owned()))
    }
}

/// Performs a BEP 3 HTTP/1.0 GET announce over TCP or TLS (`https://`),
/// following HTTP redirects (301/302/307/308) up to 3 hops.
pub async fn http_announce(
    tracker_url: &str,
    req: &AnnounceRequest,
) -> Result<AnnounceResponse, TrackerError> {
    http_announce_inner(tracker_url, req, None, None).await
}

async fn http_announce_inner(
    tracker_url: &str,
    req: &AnnounceRequest,
    counters: Option<&WireCounters>,
    proxy: Option<&ProxyConfig>,
) -> Result<AnnounceResponse, TrackerError> {
    let url = req.build_http_url(tracker_url);
    let body = fetch_http_body(&url, counters, proxy).await?;
    AnnounceResponse::from_bencode(&body)
}

async fn fetch_http_body(
    initial_url: &str,
    counters: Option<&WireCounters>,
    proxy: Option<&ProxyConfig>,
) -> Result<Vec<u8>, TrackerError> {
    let mut current_url = initial_url.to_owned();

    for hop in 0..=MAX_HTTP_REDIRECTS {
        let parsed = parse_http_tracker_url(&current_url)?;
        let tcp = if let Some(proxy_cfg) = proxy {
            let target = ProxyTarget::from_host_port(parsed.host, parsed.port);
            connect_via_proxy(target, proxy_cfg, TRACKER_TIMEOUT)
                .await
                .map_err(|e| {
                    if e.kind() == std::io::ErrorKind::TimedOut {
                        TrackerError::Timeout
                    } else {
                        TrackerError::Io(e)
                    }
                })?
        } else {
            connect_tracker_tcp(parsed.host, parsed.port).await?
        };

        let http_req = format!(
            "GET {} HTTP/1.0\r\nHost: {}\r\nUser-Agent: PeerCraft/{}\r\nConnection: close\r\n\r\n",
            parsed.path,
            parsed.authority,
            env!("CARGO_PKG_VERSION"),
        );

        let raw_resp = if parsed.use_tls {
            let tls_cfg = shared_tls_config()?;
            let server_name = ServerName::try_from(parsed.host.to_owned()).map_err(|e| {
                TrackerError::Tls(format!("invalid TLS host '{}': {e}", parsed.host))
            })?;
            let connector = TlsConnector::from(tls_cfg);
            let mut tls_stream = timeout(TRACKER_TIMEOUT, connector.connect(server_name, tcp))
                .await
                .map_err(|_| TrackerError::Timeout)?
                .map_err(|e| TrackerError::Tls(e.to_string()))?;
            exchange_http(&mut tls_stream, http_req.as_bytes(), counters).await?
        } else {
            let mut tcp = tcp;
            exchange_http(&mut tcp, http_req.as_bytes(), counters).await?
        };

        let header_end = raw_resp
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .ok_or(TrackerError::InvalidHttpResponse)?;
        let headers = std::str::from_utf8(&raw_resp[..header_end])
            .map_err(|_| TrackerError::InvalidHttpResponse)?;
        let status_line = headers
            .lines()
            .next()
            .ok_or(TrackerError::InvalidHttpResponse)?;
        let status_code: u16 = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .ok_or(TrackerError::InvalidHttpResponse)?;

        if matches!(status_code, 301 | 302 | 307 | 308) && hop < MAX_HTTP_REDIRECTS {
            if let Some(loc) = extract_location_header(headers) {
                current_url = resolve_redirect_url(&parsed, loc);
                continue;
            }
        }

        if status_code != 200 {
            return Err(TrackerError::HttpStatus(status_code));
        }

        return Ok(raw_resp[header_end + 4..].to_vec());
    }

    Err(TrackerError::HttpStatus(310))
}

/// Encodes a 16-byte BEP 15 UDP connect request (action = 0).
pub fn encode_udp_connect_request(tx_id: u32) -> [u8; 16] {
    let mut req = [0u8; 16];
    req[0..8].copy_from_slice(&UDP_PROTOCOL_ID.to_be_bytes());
    req[8..12].copy_from_slice(&UDP_ACTION_CONNECT.to_be_bytes());
    req[12..16].copy_from_slice(&tx_id.to_be_bytes());
    req
}

/// Decodes a BEP 15 UDP connect response (16 bytes), validating `action == 0` and `transaction_id`.
pub fn decode_udp_connect_response(buf: &[u8], expected_tx_id: u32) -> Result<u64, TrackerError> {
    if buf.len() < 16 {
        return Err(TrackerError::InvalidUdpResponse(
            "connect response too short",
        ));
    }
    let resp_action = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let resp_tx = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
    if resp_tx != expected_tx_id {
        return Err(TrackerError::InvalidUdpResponse(
            "connect transaction id mismatch",
        ));
    }
    if resp_action == UDP_ACTION_ERROR {
        let msg = String::from_utf8_lossy(&buf[8..]).into_owned();
        return Err(TrackerError::FailureReason(msg));
    }
    if resp_action != UDP_ACTION_CONNECT {
        return Err(TrackerError::InvalidUdpResponse(
            "unexpected connect action",
        ));
    }
    Ok(u64::from_be_bytes([
        buf[8], buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15],
    ]))
}

/// Encodes a 98-byte BEP 15 UDP announce request (action = 1).
/// Ensures `key` is non-zero and `port` falls back to `6881` if `req.port == 0`.
pub fn encode_udp_announce_request(
    connection_id: u64,
    tx_id: u32,
    key: u32,
    req: &AnnounceRequest,
) -> [u8; 98] {
    let mut ann_req = [0u8; 98];
    ann_req[0..8].copy_from_slice(&connection_id.to_be_bytes());
    ann_req[8..12].copy_from_slice(&UDP_ACTION_ANNOUNCE.to_be_bytes());
    ann_req[12..16].copy_from_slice(&tx_id.to_be_bytes());
    ann_req[16..36].copy_from_slice(req.info_hash.as_bytes());
    ann_req[36..56].copy_from_slice(&req.peer_id);
    ann_req[56..64].copy_from_slice(&req.downloaded.to_be_bytes());
    ann_req[64..72].copy_from_slice(&req.left.to_be_bytes());
    ann_req[72..80].copy_from_slice(&req.uploaded.to_be_bytes());
    ann_req[80..84].copy_from_slice(&AnnounceEvent::as_udp_code(req.event).to_be_bytes());
    // ip = 0 (bytes 84..88)
    let safe_key = if key == 0 { 0x5A5A_A5A5 } else { key };
    ann_req[88..92].copy_from_slice(&safe_key.to_be_bytes());
    ann_req[92..96].copy_from_slice(&50i32.to_be_bytes()); // num_want = 50
    let safe_port = if req.port == 0 {
        FALLBACK_LISTEN_PORT
    } else {
        req.port
    };
    ann_req[96..98].copy_from_slice(&safe_port.to_be_bytes());
    ann_req
}

/// Decodes a BEP 15 UDP announce response (20-byte header + 6-byte compact IPv4 peers).
pub fn decode_udp_announce_response(
    buf: &[u8],
    expected_tx_id: u32,
) -> Result<AnnounceResponse, TrackerError> {
    decode_udp_announce_response_for_family(buf, expected_tx_id, false)
}

/// Decodes a BEP 15 / BEP 7 IPv6 UDP announce response (20-byte header + 18-byte compact IPv6 peers).
pub fn decode_udp_announce_response_v6(
    buf: &[u8],
    expected_tx_id: u32,
) -> Result<AnnounceResponse, TrackerError> {
    decode_udp_announce_response_for_family(buf, expected_tx_id, true)
}

fn decode_udp_announce_response_for_family(
    buf: &[u8],
    expected_tx_id: u32,
    ipv6: bool,
) -> Result<AnnounceResponse, TrackerError> {
    if buf.len() < 8 {
        return Err(TrackerError::InvalidUdpResponse(
            "announce response too short",
        ));
    }
    let action = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let resp_tx = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
    if resp_tx != expected_tx_id {
        return Err(TrackerError::InvalidUdpResponse(
            "announce transaction id mismatch",
        ));
    }
    if action == UDP_ACTION_ERROR {
        let msg = String::from_utf8_lossy(&buf[8..]).into_owned();
        return Err(TrackerError::FailureReason(msg));
    }
    if action != UDP_ACTION_ANNOUNCE || buf.len() < 20 {
        return Err(TrackerError::InvalidUdpResponse(
            "unexpected announce response",
        ));
    }

    let interval = u64::from(u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]));
    let leechers = u64::from(u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]));
    let seeders = u64::from(u32::from_be_bytes([buf[16], buf[17], buf[18], buf[19]]));
    let peers = if ipv6 {
        parse_compact_peers_v6(&buf[20..])?
    } else {
        parse_compact_peers(&buf[20..])?
    };

    Ok(AnnounceResponse {
        interval,
        min_interval: None,
        complete: Some(seeders),
        incomplete: Some(leechers),
        peers,
    })
}

async fn udp_connect(
    socket: &UdpSocket,
    counters: Option<&WireCounters>,
) -> Result<(u64, u32), TrackerError> {
    let tx_connect = next_transaction_id();
    let connect_req = encode_udp_connect_request(tx_connect);
    let mut connect_resp = [0u8; 256];
    let n =
        udp_send_recv_with_retransmit(socket, &connect_req, &mut connect_resp, counters).await?;
    let connection_id = decode_udp_connect_response(&connect_resp[..n], tx_connect)?;
    Ok((connection_id, tx_connect))
}

/// Performs a BEP 15 UDP tracker connect + announce handshake,
/// trying all resolved IPv4/IPv6 addresses with multi-address fallback and 1.5s retransmission.
pub async fn udp_announce(
    tracker_url: &str,
    req: &AnnounceRequest,
) -> Result<AnnounceResponse, TrackerError> {
    udp_announce_inner(tracker_url, req, None).await
}

async fn udp_announce_inner(
    tracker_url: &str,
    req: &AnnounceRequest,
    counters: Option<&WireCounters>,
) -> Result<AnnounceResponse, TrackerError> {
    let rest = tracker_url
        .strip_prefix("udp://")
        .ok_or_else(|| TrackerError::InvalidUrl(tracker_url.to_owned()))?;
    let authority = rest.split('/').next().unwrap_or(rest);
    let (host, port) = split_host_port(authority, 80)?;

    let addrs = resolve_tracker_addrs(host, port).await?;
    udp_announce_addrs(&addrs, req, counters).await
}

async fn udp_announce_addrs(
    addrs: &[SocketAddr],
    req: &AnnounceRequest,
    counters: Option<&WireCounters>,
) -> Result<AnnounceResponse, TrackerError> {
    if addrs.is_empty() {
        return Err(TrackerError::Io(io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            "no resolved tracker address",
        )));
    }
    let mut last_err = TrackerError::Timeout;
    for &target in addrs {
        let attempt = timeout(UDP_PER_ADDR_TIMEOUT, async {
            let socket = bind_udp_for_target(target).await?;
            let (connection_id, _tx_connect) = udp_connect(&socket, counters).await?;
            let tx_announce = next_transaction_id();
            let key = next_transaction_id();
            let ann_req = encode_udp_announce_request(connection_id, tx_announce, key, req);
            let mut ann_resp = vec![0u8; 4096];
            let n =
                udp_send_recv_with_retransmit(&socket, &ann_req, &mut ann_resp, counters).await?;
            decode_udp_announce_response_for_family(&ann_resp[..n], tx_announce, target.is_ipv6())
        })
        .await;
        match attempt {
            Ok(Ok(resp)) => return Ok(resp),
            Ok(Err(err)) => last_err = err,
            Err(_) => last_err = TrackerError::Timeout,
        }
    }
    Err(last_err)
}

fn parse_compact_peers(bytes: &[u8]) -> Result<Vec<SocketAddr>, TrackerError> {
    if !bytes.len().is_multiple_of(6) {
        return Err(TrackerError::InvalidCompactPeersLength(bytes.len()));
    }
    Ok(bytes
        .as_chunks::<6>()
        .0
        .iter()
        .map(|chunk| {
            let ip = Ipv4Addr::new(chunk[0], chunk[1], chunk[2], chunk[3]);
            let port = u16::from_be_bytes([chunk[4], chunk[5]]);
            SocketAddr::V4(SocketAddrV4::new(ip, port))
        })
        .collect())
}

fn parse_compact_peers_v6(bytes: &[u8]) -> Result<Vec<SocketAddr>, TrackerError> {
    if !bytes.len().is_multiple_of(18) {
        return Err(TrackerError::InvalidCompactPeers6Length(bytes.len()));
    }
    Ok(bytes
        .as_chunks::<18>()
        .0
        .iter()
        .map(|chunk| {
            let mut octets = [0u8; 16];
            octets.copy_from_slice(&chunk[..16]);
            let ip = Ipv6Addr::from(octets);
            let port = u16::from_be_bytes([chunk[16], chunk[17]]);
            normalize_socket_addr(SocketAddr::V6(SocketAddrV6::new(ip, port, 0, 0)))
        })
        .collect())
}

fn split_host_port(authority: &str, default_port: u16) -> Result<(&str, u16), TrackerError> {
    if authority.is_empty() {
        return Err(TrackerError::InvalidUrl(authority.to_owned()));
    }
    if let Some(rest) = authority.strip_prefix('[') {
        let Some(close_idx) = rest.find(']') else {
            return Err(TrackerError::InvalidUrl(authority.to_owned()));
        };
        let host = &rest[..close_idx];
        if host.is_empty() {
            return Err(TrackerError::InvalidUrl(authority.to_owned()));
        }
        let after = &rest[close_idx + 1..];
        if after.is_empty() {
            return Ok((host, default_port));
        }
        if let Some(port_str) = after.strip_prefix(':') {
            if port_str.is_empty() {
                return Err(TrackerError::InvalidUrl(authority.to_owned()));
            }
            let port = port_str
                .parse::<u16>()
                .map_err(|_| TrackerError::InvalidUrl(authority.to_owned()))?;
            return Ok((host, port));
        }
        return Err(TrackerError::InvalidUrl(authority.to_owned()));
    }
    if let Some((host, port_str)) = authority.rsplit_once(':') {
        if !host.is_empty() && !port_str.is_empty() && !host.contains(':') {
            let port = port_str
                .parse::<u16>()
                .map_err(|_| TrackerError::InvalidUrl(authority.to_owned()))?;
            return Ok((host, port));
        }
    }
    Ok((authority, default_port))
}

fn next_transaction_id() -> u32 {
    static COUNTER: AtomicU32 = AtomicU32::new(1);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0x1234_5678);
    let mixed = nanos ^ seq.wrapping_mul(0x9E37_79B1) ^ 0xA1B2_C3D4;
    if mixed == 0 {
        0x5A5A_A5A5
    } else {
        mixed
    }
}

fn percent_encode_bytes(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(bytes.len() * 3);
    for &b in bytes {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0F) as usize] as char);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn decodes_optional_min_interval() {
        let mut dict = BTreeMap::new();
        dict.insert(b"interval".to_vec(), BencodeValue::Int(1800));
        dict.insert(b"min interval".to_vec(), BencodeValue::Int(900));
        dict.insert(b"peers".to_vec(), BencodeValue::Bytes(Vec::new()));
        let bytes = BencodeValue::Dict(dict).encode();
        let resp = AnnounceResponse::from_bencode(&bytes).unwrap();
        assert_eq!(resp.interval, 1800);
        assert_eq!(resp.min_interval, Some(900));

        let mut dict = BTreeMap::new();
        dict.insert(b"interval".to_vec(), BencodeValue::Int(1800));
        dict.insert(b"peers".to_vec(), BencodeValue::Bytes(Vec::new()));
        let bytes = BencodeValue::Dict(dict).encode();
        let resp = AnnounceResponse::from_bencode(&bytes).unwrap();
        assert_eq!(resp.min_interval, None);
    }

    #[test]
    fn decodes_compact_tracker_response() {
        let mut dict = BTreeMap::new();
        dict.insert(b"interval".to_vec(), BencodeValue::Int(1800));
        dict.insert(b"complete".to_vec(), BencodeValue::Int(12));
        dict.insert(b"incomplete".to_vec(), BencodeValue::Int(3));
        dict.insert(
            b"peers".to_vec(),
            BencodeValue::Bytes(vec![127, 0, 0, 1, 0x1A, 0xE1]),
        );

        let raw = BencodeValue::Dict(dict).encode();
        let resp = AnnounceResponse::from_bencode(&raw).unwrap();
        assert_eq!(resp.interval, 1800);
        assert_eq!(resp.complete, Some(12));
        assert_eq!(resp.incomplete, Some(3));
        assert_eq!(
            resp.peers,
            vec![SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 6881))]
        );
    }

    #[tokio::test]
    async fn http_announce_against_local_mock_tracker() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await.unwrap();

            let mut dict = BTreeMap::new();
            dict.insert(b"interval".to_vec(), BencodeValue::Int(900));
            dict.insert(
                b"peers".to_vec(),
                BencodeValue::Bytes(vec![127, 0, 0, 1, 0x1A, 0xE1]),
            );
            let body = BencodeValue::Dict(dict).encode();
            let header = format!("HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
            sock.write_all(header.as_bytes()).await.unwrap();
            sock.write_all(&body).await.unwrap();
        });

        let req = AnnounceRequest {
            info_hash: InfoHash::new([0x11; 20]),
            peer_id: *b"-PC0001-123456789012",
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1024,
            compact: true,
            event: Some(AnnounceEvent::Started),
        };
        let url = format!("http://{addr}/announce");
        let resp = announce(&url, &req).await.unwrap();
        assert_eq!(resp.interval, 900);
        assert_eq!(
            resp.peers,
            vec![SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 6881))]
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn udp_announce_against_local_mock_tracker() {
        let server_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server_sock.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let mut buf = [0u8; 256];
            // 1. Connect
            let (n, peer) = server_sock.recv_from(&mut buf).await.unwrap();
            assert_eq!(n, 16);
            let tx_id = &buf[12..16];
            let mut resp = [0u8; 16];
            resp[0..4].copy_from_slice(&UDP_ACTION_CONNECT.to_be_bytes());
            resp[4..8].copy_from_slice(tx_id);
            resp[8..16].copy_from_slice(&0xDEAD_BEEF_CAFE_BABEu64.to_be_bytes());
            server_sock.send_to(&resp, peer).await.unwrap();

            // 2. Announce
            let (n, peer) = server_sock.recv_from(&mut buf).await.unwrap();
            assert_eq!(n, 98);
            let tx_id = &buf[12..16];
            let mut ann = Vec::with_capacity(26);
            ann.extend_from_slice(&UDP_ACTION_ANNOUNCE.to_be_bytes());
            ann.extend_from_slice(tx_id);
            ann.extend_from_slice(&600u32.to_be_bytes()); // interval
            ann.extend_from_slice(&2u32.to_be_bytes()); // leechers
            ann.extend_from_slice(&5u32.to_be_bytes()); // seeders
            ann.extend_from_slice(&[127, 0, 0, 1, 0x1A, 0xE2]); // 127.0.0.1:6882
            server_sock.send_to(&ann, peer).await.unwrap();
        });

        let req = AnnounceRequest {
            info_hash: InfoHash::new([0x22; 20]),
            peer_id: *b"-PC0001-123456789012",
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 2048,
            compact: true,
            event: Some(AnnounceEvent::Started),
        };
        let url = format!("udp://{addr}/announce");
        let resp = announce(&url, &req).await.unwrap();
        assert_eq!(resp.interval, 600);
        assert_eq!(resp.complete, Some(5));
        assert_eq!(resp.incomplete, Some(2));
        assert_eq!(
            resp.peers,
            vec![SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 6882))]
        );
        server.await.unwrap();
    }

    #[test]
    fn parses_https_urls_with_default_443_and_preserves_raw_info_hash() {
        let req = AnnounceRequest {
            info_hash: InfoHash::new([
                0xED, 0x0F, 0x01, 0x34, 0x75, 0x53, 0x5F, 0x19, 0xB5, 0x41, 0x0D, 0x68, 0xFD, 0x20,
                0xF6, 0x27, 0xE4, 0x95, 0x0B, 0x1F,
            ]),
            peer_id: *b"-PC0100-123456789012",
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1024,
            compact: true,
            event: Some(AnnounceEvent::Started),
        };
        let full = req.build_http_url("https://tracker.archlinux.org/announce");
        let parsed = parse_http_tracker_url(&full).unwrap();
        assert!(parsed.use_tls);
        assert_eq!(parsed.host, "tracker.archlinux.org");
        assert_eq!(parsed.port, 443);
        assert!(parsed
            .path
            .starts_with("/announce?info_hash=%ED%0F%014uS_%19%B5A%0Dh%FD%20%F6%27%E4%95%0B%1F"));
        assert!(!parsed.path.contains("%25"), "must not double-encode %");

        let explicit = parse_http_tracker_url("https://tracker.example.com:8443/ann").unwrap();
        assert!(explicit.use_tls);
        assert_eq!(explicit.host, "tracker.example.com");
        assert_eq!(explicit.port, 8443);
        assert_eq!(explicit.path, "/ann");
    }

    #[tokio::test]
    async fn rejects_unsupported_tracker_schemes() {
        let req = AnnounceRequest {
            info_hash: InfoHash::new([0x33; 20]),
            peer_id: *b"-PC0100-123456789012",
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1024,
            compact: true,
            event: None,
        };
        for bad in [
            "wss://tracker.openwebtorrent.com",
            "ftp://tracker.example.com/announce",
        ] {
            let err = announce(bad, &req).await.unwrap_err();
            assert!(
                matches!(err, TrackerError::UnsupportedScheme(_)),
                "expected UnsupportedScheme for {bad}, got {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn http_announce_follows_redirects() {
        let target_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_addr = target_listener.local_addr().unwrap();
        let redir_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redir_addr = redir_listener.local_addr().unwrap();

        let target_task = tokio::spawn(async move {
            let (mut sock, _) = target_listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await.unwrap();
            let mut dict = BTreeMap::new();
            dict.insert(b"interval".to_vec(), BencodeValue::Int(1200));
            dict.insert(
                b"peers".to_vec(),
                BencodeValue::Bytes(vec![127, 0, 0, 1, 0x1A, 0xE3]),
            );
            let body = BencodeValue::Dict(dict).encode();
            let header = format!("HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
            sock.write_all(header.as_bytes()).await.unwrap();
            sock.write_all(&body).await.unwrap();
        });

        let redir_task = tokio::spawn(async move {
            let (mut sock, _) = redir_listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await.unwrap();
            let resp = format!(
                "HTTP/1.0 302 Found\r\nLocation: http://{target_addr}/announce\r\nContent-Length: 0\r\n\r\n"
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
        });

        let req = AnnounceRequest {
            info_hash: InfoHash::new([0x44; 20]),
            peer_id: *b"-PC0100-123456789012",
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1024,
            compact: true,
            event: Some(AnnounceEvent::Started),
        };
        let resp = announce(&format!("http://{redir_addr}/announce"), &req)
            .await
            .unwrap();
        assert_eq!(resp.interval, 1200);
        assert_eq!(
            resp.peers,
            vec![SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 6883))]
        );
        redir_task.await.unwrap();
        target_task.await.unwrap();
    }

    #[test]
    fn derives_http_scrape_url_and_parses_bencode_scrape() {
        let ih = InfoHash::new([0xAB; 20]);
        let enc_ih = percent_encode_bytes(ih.as_bytes());

        assert_eq!(
            derive_http_scrape_url("http://tracker.example.com:6969/announce", ih),
            Some(format!(
                "http://tracker.example.com:6969/scrape?info_hash={enc_ih}"
            ))
        );
        assert_eq!(
            derive_http_scrape_url("https://tracker.example.com/x/announce?passkey=abc", ih),
            Some(format!(
                "https://tracker.example.com/x/scrape?passkey=abc&info_hash={enc_ih}"
            ))
        );
        assert_eq!(
            derive_http_scrape_url("http://tracker.example.com/announce.php?k=1", ih),
            Some(format!(
                "http://tracker.example.com/scrape.php?k=1&info_hash={enc_ih}"
            ))
        );
        assert_eq!(
            derive_http_scrape_url("http://tracker.example.com/stats", ih),
            None
        );
        assert_eq!(
            derive_http_scrape_url("udp://tracker.example.com:6969/announce", ih),
            None
        );

        let mut entry = BTreeMap::new();
        entry.insert(b"complete".to_vec(), BencodeValue::Int(42));
        entry.insert(b"incomplete".to_vec(), BencodeValue::Int(7));
        entry.insert(b"downloaded".to_vec(), BencodeValue::Int(1234));
        let mut files = BTreeMap::new();
        files.insert(ih.as_bytes().to_vec(), BencodeValue::Dict(entry));
        let mut root = BTreeMap::new();
        root.insert(b"files".to_vec(), BencodeValue::Dict(files));

        let parsed = ScrapeResponse::from_bencode(&BencodeValue::Dict(root).encode(), ih).unwrap();
        assert_eq!(
            parsed,
            ScrapeResponse {
                complete: 42,
                incomplete: 7,
                downloaded: 1234,
            }
        );
    }

    #[tokio::test]
    async fn udp_scrape_encode_decode_and_local_mock_roundtrip() {
        let ih = InfoHash::new([0x55; 20]);
        let req_bytes = encode_udp_scrape_request(0x0102_0304_0506_0708, 0xAABB_CCDD, ih);
        assert_eq!(req_bytes.len(), 36);
        assert_eq!(&req_bytes[0..8], &0x0102_0304_0506_0708u64.to_be_bytes());
        assert_eq!(&req_bytes[8..12], &UDP_ACTION_SCRAPE.to_be_bytes());
        assert_eq!(&req_bytes[12..16], &0xAABB_CCDDu32.to_be_bytes());
        assert_eq!(&req_bytes[16..36], ih.as_bytes());

        let mut resp_bytes = [0u8; 20];
        resp_bytes[0..4].copy_from_slice(&UDP_ACTION_SCRAPE.to_be_bytes());
        resp_bytes[4..8].copy_from_slice(&0xAABB_CCDDu32.to_be_bytes());
        resp_bytes[8..12].copy_from_slice(&15u32.to_be_bytes());
        resp_bytes[12..16].copy_from_slice(&900u32.to_be_bytes());
        resp_bytes[16..20].copy_from_slice(&4u32.to_be_bytes());
        let decoded = decode_udp_scrape_response(&resp_bytes, 0xAABB_CCDD).unwrap();
        assert_eq!(
            decoded,
            ScrapeResponse {
                complete: 15,
                downloaded: 900,
                incomplete: 4,
            }
        );
        assert!(decode_udp_scrape_response(&resp_bytes, 0x1111_2222).is_err());

        // End-to-end BEP 15 UDP scrape against local mock UDP tracker.
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let mut buf = [0u8; 128];
            let (n, src) = server.recv_from(&mut buf).await.unwrap();
            assert_eq!(n, 16);
            let tx_c = &buf[12..16];
            let mut c_resp = [0u8; 16];
            c_resp[0..4].copy_from_slice(&UDP_ACTION_CONNECT.to_be_bytes());
            c_resp[4..8].copy_from_slice(tx_c);
            c_resp[8..16].copy_from_slice(&0xDEAD_BEEF_CAFE_BABEu64.to_be_bytes());
            server.send_to(&c_resp, src).await.unwrap();

            let (n2, src2) = server.recv_from(&mut buf).await.unwrap();
            assert_eq!(n2, 36);
            assert_eq!(
                u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]),
                UDP_ACTION_SCRAPE
            );
            let tx_s = &buf[12..16];
            let mut s_resp = [0u8; 20];
            s_resp[0..4].copy_from_slice(&UDP_ACTION_SCRAPE.to_be_bytes());
            s_resp[4..8].copy_from_slice(tx_s);
            s_resp[8..12].copy_from_slice(&88u32.to_be_bytes());
            s_resp[12..16].copy_from_slice(&500u32.to_be_bytes());
            s_resp[16..20].copy_from_slice(&12u32.to_be_bytes());
            server.send_to(&s_resp, src2).await.unwrap();
        });

        let scraped = scrape(&format!("udp://{addr}/announce"), ih).await.unwrap();
        assert_eq!(
            scraped,
            ScrapeResponse {
                complete: 88,
                downloaded: 500,
                incomplete: 12,
            }
        );
        server_task.await.unwrap();
    }

    #[test]
    fn bep15_connect_and_announce_packet_framing_and_validation() {
        let tx_c = 0x1234_5678u32;
        let conn_req = encode_udp_connect_request(tx_c);
        assert_eq!(conn_req.len(), 16);
        assert_eq!(&conn_req[0..8], &0x417_2710_1980u64.to_be_bytes());
        assert_eq!(&conn_req[8..12], &0u32.to_be_bytes());
        assert_eq!(&conn_req[12..16], &tx_c.to_be_bytes());

        // Connect response validation: length, action, transaction_id.
        let mut conn_resp = [0u8; 16];
        conn_resp[0..4].copy_from_slice(&0u32.to_be_bytes());
        conn_resp[4..8].copy_from_slice(&tx_c.to_be_bytes());
        conn_resp[8..16].copy_from_slice(&0xCAFE_BABE_1122_3344u64.to_be_bytes());
        assert_eq!(
            decode_udp_connect_response(&conn_resp, tx_c).unwrap(),
            0xCAFE_BABE_1122_3344
        );
        assert!(decode_udp_connect_response(&conn_resp[..15], tx_c).is_err());
        assert!(decode_udp_connect_response(&conn_resp, 0x9999_9999).is_err());

        // Announce request (98 bytes) with port=0 and key=0 -> enforces non-zero key and fallback port 6881.
        let ih = InfoHash::new([0xAB; 20]);
        let pid = *b"-PC0001-FRAMETEST001";
        let req_zero_port = AnnounceRequest {
            info_hash: ih,
            peer_id: pid,
            port: 0,
            uploaded: 111,
            downloaded: 222,
            left: 333,
            compact: true,
            event: Some(AnnounceEvent::Started),
        };
        let tx_a = 0x8765_4321u32;
        let ann_req = encode_udp_announce_request(0xCAFE_BABE_1122_3344, tx_a, 0, &req_zero_port);
        assert_eq!(ann_req.len(), 98);
        assert_eq!(&ann_req[0..8], &0xCAFE_BABE_1122_3344u64.to_be_bytes());
        assert_eq!(&ann_req[8..12], &1u32.to_be_bytes());
        assert_eq!(&ann_req[12..16], &tx_a.to_be_bytes());
        assert_eq!(&ann_req[16..36], ih.as_bytes());
        assert_eq!(&ann_req[36..56], &pid);
        assert_eq!(&ann_req[56..64], &222u64.to_be_bytes());
        assert_eq!(&ann_req[64..72], &333u64.to_be_bytes());
        assert_eq!(&ann_req[72..80], &111u64.to_be_bytes());
        assert_eq!(&ann_req[80..84], &2u32.to_be_bytes()); // Started == 2
        assert_eq!(&ann_req[84..88], &0u32.to_be_bytes()); // ip == 0
        assert_ne!(
            u32::from_be_bytes([ann_req[88], ann_req[89], ann_req[90], ann_req[91]]),
            0,
            "key must be non-zero"
        );
        assert_eq!(&ann_req[92..96], &50i32.to_be_bytes());
        assert_eq!(
            u16::from_be_bytes([ann_req[96], ann_req[97]]),
            FALLBACK_LISTEN_PORT,
            "port=0 must fall back to 6881"
        );

        // Explicit non-zero port and key are preserved verbatim.
        let mut req_with_port = req_zero_port;
        req_with_port.port = 51413;
        let ann_req2 =
            encode_udp_announce_request(0x1122_3344_5566_7788, tx_a, 0x0F0E_0D0C, &req_with_port);
        assert_eq!(&ann_req2[88..92], &0x0F0E_0D0Cu32.to_be_bytes());
        assert_eq!(&ann_req2[96..98], &51413u16.to_be_bytes());

        // Announce response validation: header + compact peer + tx_id mismatch rejection.
        let mut ann_resp = Vec::new();
        ann_resp.extend_from_slice(&1u32.to_be_bytes());
        ann_resp.extend_from_slice(&tx_a.to_be_bytes());
        ann_resp.extend_from_slice(&900u32.to_be_bytes());
        ann_resp.extend_from_slice(&4u32.to_be_bytes());
        ann_resp.extend_from_slice(&12u32.to_be_bytes());
        ann_resp.extend_from_slice(&[203, 0, 113, 9, 0x1A, 0xE1]); // 203.0.113.9:6881
        let parsed = decode_udp_announce_response(&ann_resp, tx_a).unwrap();
        assert_eq!(parsed.interval, 900);
        assert_eq!(parsed.incomplete, Some(4));
        assert_eq!(parsed.complete, Some(12));
        assert_eq!(
            parsed.peers,
            vec![SocketAddr::V4(SocketAddrV4::new(
                Ipv4Addr::new(203, 0, 113, 9),
                6881
            ))]
        );
        assert!(decode_udp_announce_response(&ann_resp, 0x1111_1111).is_err());
        assert!(decode_udp_announce_response(&ann_resp[..19], tx_a).is_err());
    }

    #[tokio::test]
    async fn udp_announce_recovers_when_first_datagram_is_dropped() {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap();

        let server_task = tokio::spawn(async move {
            let mut buf = [0u8; 256];
            // 1. Receive initial connect packet and DROP it (no reply).
            let (n1, _src1) = server.recv_from(&mut buf).await.unwrap();
            assert_eq!(n1, 16);
            let dropped_tx = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);

            // 2. Receive retransmitted connect packet (~1.5s later) and reply!
            let (n2, src2) = server.recv_from(&mut buf).await.unwrap();
            assert_eq!(n2, 16);
            let retry_tx = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
            assert_eq!(retry_tx, dropped_tx);

            let mut c_resp = [0u8; 16];
            c_resp[0..4].copy_from_slice(&UDP_ACTION_CONNECT.to_be_bytes());
            c_resp[4..8].copy_from_slice(&retry_tx.to_be_bytes());
            c_resp[8..16].copy_from_slice(&0x0102_0304_0506_0708u64.to_be_bytes());
            server.send_to(&c_resp, src2).await.unwrap();

            // 3. Receive announce packet and reply with 1 compact IPv4 peer.
            let (n3, src3) = server.recv_from(&mut buf).await.unwrap();
            assert_eq!(n3, 98);
            let ann_tx = &buf[12..16];
            let mut a_resp = Vec::with_capacity(26);
            a_resp.extend_from_slice(&UDP_ACTION_ANNOUNCE.to_be_bytes());
            a_resp.extend_from_slice(ann_tx);
            a_resp.extend_from_slice(&1200u32.to_be_bytes()); // interval
            a_resp.extend_from_slice(&3u32.to_be_bytes()); // leechers
            a_resp.extend_from_slice(&9u32.to_be_bytes()); // seeders
            a_resp.extend_from_slice(&[198, 51, 100, 42, 0xC8, 0xD5]); // 198.51.100.42:51413
            server.send_to(&a_resp, src3).await.unwrap();
        });

        let req = AnnounceRequest {
            info_hash: InfoHash::new([0x33; 20]),
            peer_id: *b"-PC0001-RETRYTEST001",
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 16_384,
            compact: true,
            event: Some(AnnounceEvent::Started),
        };
        let resp = udp_announce(&format!("udp://{addr}/announce"), &req)
            .await
            .expect("retransmitted UDP connect should recover and return peers");
        assert_eq!(resp.interval, 1200);
        assert_eq!(resp.complete, Some(9));
        assert_eq!(resp.incomplete, Some(3));
        assert_eq!(
            resp.peers,
            vec![SocketAddr::V4(SocketAddrV4::new(
                Ipv4Addr::new(198, 51, 100, 42),
                51413
            ))]
        );
        server_task.await.unwrap();
    }

    #[test]
    fn decodes_bep7_peers6_dictionary_ipv6_and_normalizes_ipv4_mapped() {
        let v4_peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 10), 6881));
        let v6_ip = Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0x42);
        let v6_peer = SocketAddr::V6(SocketAddrV6::new(v6_ip, 51413, 0, 0));
        let mapped_v4 = Ipv4Addr::new(203, 0, 113, 7);
        let mapped_v6 = mapped_v4.to_ipv6_mapped();

        let mut compact6 = Vec::with_capacity(36);
        compact6.extend_from_slice(&v6_ip.octets());
        compact6.extend_from_slice(&51413u16.to_be_bytes());
        compact6.extend_from_slice(&mapped_v6.octets());
        compact6.extend_from_slice(&6889u16.to_be_bytes());

        // Both `peers` and `peers6` present.
        let mut dict = BTreeMap::new();
        dict.insert(b"interval".to_vec(), BencodeValue::Int(1800));
        dict.insert(
            b"peers".to_vec(),
            BencodeValue::Bytes(vec![198, 51, 100, 10, 0x1A, 0xE1]),
        );
        dict.insert(b"peers6".to_vec(), BencodeValue::Bytes(compact6.clone()));
        let resp = AnnounceResponse::from_bencode(&BencodeValue::Dict(dict).encode()).unwrap();
        assert_eq!(
            resp.peers,
            vec![
                v4_peer,
                v6_peer,
                SocketAddr::V4(SocketAddrV4::new(mapped_v4, 6889)),
            ]
        );

        // `peers6`-only response (no `peers` key).
        let mut dict6_only = BTreeMap::new();
        dict6_only.insert(b"interval".to_vec(), BencodeValue::Int(900));
        dict6_only.insert(b"peers6".to_vec(), BencodeValue::Bytes(compact6));
        let resp6 =
            AnnounceResponse::from_bencode(&BencodeValue::Dict(dict6_only).encode()).unwrap();
        assert_eq!(
            resp6.peers,
            vec![v6_peer, SocketAddr::V4(SocketAddrV4::new(mapped_v4, 6889))]
        );

        // Dictionary-format IPv6 peers.
        let mut p_dict = BTreeMap::new();
        p_dict.insert(
            b"ip".to_vec(),
            BencodeValue::Bytes(b"2001:db8::42".to_vec()),
        );
        p_dict.insert(b"port".to_vec(), BencodeValue::Int(51413));
        let mut dict_list = BTreeMap::new();
        dict_list.insert(b"interval".to_vec(), BencodeValue::Int(600));
        dict_list.insert(
            b"peers".to_vec(),
            BencodeValue::List(vec![BencodeValue::Dict(p_dict)]),
        );
        let resp_list =
            AnnounceResponse::from_bencode(&BencodeValue::Dict(dict_list).encode()).unwrap();
        assert_eq!(resp_list.peers, vec![v6_peer]);

        // Malformed `peers6` length (not a multiple of 18) returns error.
        let mut bad = BTreeMap::new();
        bad.insert(b"interval".to_vec(), BencodeValue::Int(600));
        bad.insert(b"peers6".to_vec(), BencodeValue::Bytes(vec![0u8; 17]));
        assert!(matches!(
            AnnounceResponse::from_bencode(&BencodeValue::Dict(bad).encode()),
            Err(TrackerError::InvalidCompactPeers6Length(17))
        ));

        // Verify BEP 7: HTTP announce URL omits discouraged `&ipv4=` / `&ipv6=` query params.
        let req = AnnounceRequest {
            info_hash: InfoHash::new([0x44; 20]),
            peer_id: *b"-PC0001-IPV6URLTEST1",
            port: 51413,
            uploaded: 0,
            downloaded: 0,
            left: 1024,
            compact: true,
            event: Some(AnnounceEvent::Started),
        };
        let url = req.build_http_url("http://[::1]:6969/announce");
        assert!(!url.contains("ipv4="));
        assert!(!url.contains("ipv6="));
        let parsed = parse_http_tracker_url(&url).unwrap();
        assert_eq!(parsed.host, "::1");
        assert_eq!(parsed.port, 6969);
        assert_eq!(parsed.authority, "[::1]:6969");
        let parsed_default = parse_http_tracker_url("https://[2001:db8::1]/announce").unwrap();
        assert!(parsed_default.use_tls);
        assert_eq!(parsed_default.host, "2001:db8::1");
        assert_eq!(parsed_default.port, 443);
        assert_eq!(parsed_default.authority, "[2001:db8::1]");
    }

    #[tokio::test]
    async fn ipv6_http_and_udp_trackers_return_compact_peers6() {
        let tcp_listener =
            match crate::bind_tcp_v6_addr(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0)) {
                Ok(l) => l,
                Err(_) => return, // Skip cleanly on IPv4-only hosts
            };
        let http_addr = tcp_listener.local_addr().unwrap();
        let expected_v6_peer = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 51413, 0, 0));

        let http_server = tokio::spawn(async move {
            let (mut sock, _) = tcp_listener.accept().await.unwrap();
            let mut req_buf = [0u8; 1024];
            let _ = sock.read(&mut req_buf).await.unwrap();
            let mut peers6 = Vec::with_capacity(18);
            peers6.extend_from_slice(&Ipv6Addr::LOCALHOST.octets());
            peers6.extend_from_slice(&51413u16.to_be_bytes());
            let mut dict = BTreeMap::new();
            dict.insert(b"interval".to_vec(), BencodeValue::Int(900));
            dict.insert(b"peers6".to_vec(), BencodeValue::Bytes(peers6));
            let body = BencodeValue::Dict(dict).encode();
            let hdr = format!("HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
            sock.write_all(hdr.as_bytes()).await.unwrap();
            sock.write_all(&body).await.unwrap();
        });

        let req = AnnounceRequest {
            info_hash: InfoHash::new([0x55; 20]),
            peer_id: *b"-PC0001-IPV6TRACKER1",
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1024,
            compact: true,
            event: Some(AnnounceEvent::Started),
        };
        let http_resp = announce(&format!("http://{http_addr}/announce"), &req)
            .await
            .unwrap();
        assert_eq!(http_resp.peers, vec![expected_v6_peer]);
        http_server.await.unwrap();

        // IPv6 BEP 15 UDP tracker returning 18-byte compact IPv6 peer.
        let udp_sock =
            crate::bind_udp_v6_addr(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0)).unwrap();
        let udp_addr = udp_sock.local_addr().unwrap();
        let udp_server = tokio::spawn(async move {
            let mut buf = [0u8; 256];
            let (n, src) = udp_sock.recv_from(&mut buf).await.unwrap();
            assert_eq!(n, 16);
            let mut c_resp = [0u8; 16];
            c_resp[0..4].copy_from_slice(&UDP_ACTION_CONNECT.to_be_bytes());
            c_resp[4..8].copy_from_slice(&buf[12..16]);
            c_resp[8..16].copy_from_slice(&0xCAFE_BABE_1234_5678u64.to_be_bytes());
            udp_sock.send_to(&c_resp, src).await.unwrap();

            let (n, src) = udp_sock.recv_from(&mut buf).await.unwrap();
            assert_eq!(n, 98);
            let mut a_resp = Vec::with_capacity(38);
            a_resp.extend_from_slice(&UDP_ACTION_ANNOUNCE.to_be_bytes());
            a_resp.extend_from_slice(&buf[12..16]);
            a_resp.extend_from_slice(&600u32.to_be_bytes());
            a_resp.extend_from_slice(&1u32.to_be_bytes());
            a_resp.extend_from_slice(&2u32.to_be_bytes());
            a_resp.extend_from_slice(&Ipv6Addr::LOCALHOST.octets());
            a_resp.extend_from_slice(&51413u16.to_be_bytes());
            udp_sock.send_to(&a_resp, src).await.unwrap();
        });

        let udp_resp = announce(&format!("udp://{udp_addr}/announce"), &req)
            .await
            .unwrap();
        assert_eq!(udp_resp.interval, 600);
        assert_eq!(udp_resp.peers, vec![expected_v6_peer]);
        udp_server.await.unwrap();
    }

    #[test]
    fn order_resolved_addrs_preserves_all_and_interleaves_ipv6_and_ipv4() {
        let v6_a: SocketAddr = "[2001:db8::1]:6969".parse().unwrap();
        let v6_b: SocketAddr = "[2001:db8::2]:6969".parse().unwrap();
        let v6_c: SocketAddr = "[2001:db8::3]:6969".parse().unwrap();
        let v4_a: SocketAddr = "198.51.100.10:6969".parse().unwrap();
        let v4_b: SocketAddr = "198.51.100.11:6969".parse().unwrap();
        let mapped_v4_a: SocketAddr = "[::ffff:198.51.100.10]:6969".parse().unwrap();

        // DNS returns 3 AAAA records before 2 A records (+ a duplicate IPv4-mapped entry):
        // all 5 unique addresses are preserved and IPv4 appears immediately after the 1st IPv6.
        let ordered = order_resolved_addrs(vec![v6_a, v6_b, v6_c, v4_a, mapped_v4_a, v4_b]);
        assert_eq!(ordered, vec![v6_a, v4_a, v6_b, v4_b, v6_c]);

        // DNS returns IPv4 first: IPv6 appears immediately after the 1st IPv4.
        let ordered_v4_first = order_resolved_addrs(vec![v4_a, v4_b, v6_a]);
        assert_eq!(ordered_v4_first, vec![v4_a, v6_a, v4_b]);
    }

    #[tokio::test]
    async fn udp_announce_and_scrape_fallback_from_unreachable_ipv6_to_working_ipv4() {
        // Working IPv4 mock UDP tracker handling one announce (connect + announce)
        // followed by one scrape (connect + scrape).
        let server_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let v4_addr = server_sock.local_addr().unwrap();

        let server_task = tokio::spawn(async move {
            let mut buf = [0u8; 256];

            // --- Announce: Connect ---
            let (n, src) = server_sock.recv_from(&mut buf).await.unwrap();
            assert_eq!(n, 16);
            let mut c_resp = [0u8; 16];
            c_resp[0..4].copy_from_slice(&UDP_ACTION_CONNECT.to_be_bytes());
            c_resp[4..8].copy_from_slice(&buf[12..16]);
            c_resp[8..16].copy_from_slice(&0x1122_3344_5566_7788u64.to_be_bytes());
            server_sock.send_to(&c_resp, src).await.unwrap();

            // --- Announce: Request ---
            let (n, src) = server_sock.recv_from(&mut buf).await.unwrap();
            assert_eq!(n, 98);
            let mut a_resp = Vec::with_capacity(26);
            a_resp.extend_from_slice(&UDP_ACTION_ANNOUNCE.to_be_bytes());
            a_resp.extend_from_slice(&buf[12..16]);
            a_resp.extend_from_slice(&900u32.to_be_bytes()); // interval
            a_resp.extend_from_slice(&3u32.to_be_bytes()); // leechers
            a_resp.extend_from_slice(&11u32.to_be_bytes()); // seeders
            a_resp.extend_from_slice(&[198, 51, 100, 77, 0x1A, 0xE1]); // 198.51.100.77:6881
            server_sock.send_to(&a_resp, src).await.unwrap();

            // --- Scrape: Connect ---
            let (n, src) = server_sock.recv_from(&mut buf).await.unwrap();
            assert_eq!(n, 16);
            let mut c_resp2 = [0u8; 16];
            c_resp2[0..4].copy_from_slice(&UDP_ACTION_CONNECT.to_be_bytes());
            c_resp2[4..8].copy_from_slice(&buf[12..16]);
            c_resp2[8..16].copy_from_slice(&0x8877_6655_4433_2211u64.to_be_bytes());
            server_sock.send_to(&c_resp2, src).await.unwrap();

            // --- Scrape: Request ---
            let (n, src) = server_sock.recv_from(&mut buf).await.unwrap();
            assert_eq!(n, 36);
            let mut s_resp = [0u8; 20];
            s_resp[0..4].copy_from_slice(&UDP_ACTION_SCRAPE.to_be_bytes());
            s_resp[4..8].copy_from_slice(&buf[12..16]);
            s_resp[8..12].copy_from_slice(&21u32.to_be_bytes()); // seeders
            s_resp[12..16].copy_from_slice(&400u32.to_be_bytes()); // completed
            s_resp[16..20].copy_from_slice(&6u32.to_be_bytes()); // leechers
            server_sock.send_to(&s_resp, src).await.unwrap();
        });

        // Unreachable IPv6 address (RFC 3849 documentation prefix, or closed loopback port) first,
        // followed by our working localhost IPv4 UDP tracker.
        let unreachable_v6: SocketAddr = "[2001:db8::1]:6969".parse().unwrap();
        let targets = [unreachable_v6, v4_addr];

        let ih = InfoHash::new([0x66; 20]);
        let req = AnnounceRequest {
            info_hash: ih,
            peer_id: *b"-PC0001-FALLBACKTEST",
            port: 51413,
            uploaded: 0,
            downloaded: 0,
            left: 16_384,
            compact: true,
            event: Some(AnnounceEvent::Started),
        };

        let ann = udp_announce_addrs(&targets, &req, None)
            .await
            .expect("UDP announce must fall back from unreachable IPv6 to working IPv4");
        assert_eq!(ann.interval, 900);
        assert_eq!(ann.complete, Some(11));
        assert_eq!(ann.incomplete, Some(3));
        assert_eq!(
            ann.peers,
            vec![SocketAddr::V4(SocketAddrV4::new(
                Ipv4Addr::new(198, 51, 100, 77),
                6881
            ))]
        );

        let scraped = udp_scrape_addrs(&targets, ih, None)
            .await
            .expect("UDP scrape must fall back from unreachable IPv6 to working IPv4");
        assert_eq!(
            scraped,
            ScrapeResponse {
                complete: 21,
                downloaded: 400,
                incomplete: 6,
            }
        );

        server_task.await.unwrap();
    }

    #[tokio::test]
    async fn connect_tracker_tcp_falls_back_from_unreachable_ipv6_to_working_ipv4() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let v4_addr = listener.local_addr().unwrap();
        let accept_task = tokio::spawn(async move {
            let (_stream, _peer) = listener.accept().await.unwrap();
        });

        let unreachable_v6: SocketAddr = "[2001:db8::1]:6969".parse().unwrap();
        let stream = connect_tracker_tcp_addrs(&[unreachable_v6, v4_addr])
            .await
            .expect("TCP tracker dial must fall back from unreachable IPv6 to working IPv4");
        assert_eq!(stream.peer_addr().unwrap(), v4_addr);
        accept_task.await.unwrap();
    }
}
