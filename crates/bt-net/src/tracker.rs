//! BEP 3 HTTP and BEP 15 UDP tracker announce clients.

use std::fmt;
use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bt_core::{bencode, BencodeError, BencodeValue, InfoHash, PeerId};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpStream, UdpSocket};
use tokio::time::timeout;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tokio_rustls::TlsConnector;

/// BEP 15 UDP tracker protocol magic constant.
const UDP_PROTOCOL_ID: u64 = 0x417_2710_1980;
const UDP_ACTION_CONNECT: u32 = 0;
const UDP_ACTION_ANNOUNCE: u32 = 1;
const UDP_ACTION_SCRAPE: u32 = 2;
const UDP_ACTION_ERROR: u32 = 3;

const TRACKER_TIMEOUT: Duration = Duration::from_secs(10);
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

        let complete = dict
            .get(b"complete".as_slice())
            .and_then(BencodeValue::as_int)
            .map(|n| n.max(0) as u64);
        let incomplete = dict
            .get(b"incomplete".as_slice())
            .and_then(BencodeValue::as_int)
            .map(|n| n.max(0) as u64);

        let peers_val = dict
            .get(b"peers".as_slice())
            .ok_or(TrackerError::MissingField("peers"))?;

        let mut peers = Vec::new();
        if let Some(compact_bytes) = peers_val.as_bytes() {
            peers = parse_compact_peers(compact_bytes)?;
        } else if let Some(list) = peers_val.as_list() {
            for item in list {
                if let Some(d) = item.as_dict() {
                    if let (Some(ip_str), Some(port)) = (
                        d.get(b"ip".as_slice()).and_then(BencodeValue::as_str),
                        d.get(b"port".as_slice()).and_then(BencodeValue::as_int),
                    ) {
                        if let Ok(ip) = ip_str.parse() {
                            peers.push(SocketAddr::new(ip, port as u16));
                        }
                    }
                }
            }
        }

        Ok(Self {
            interval,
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

async fn exchange_http<S>(stream: &mut S, http_req: &[u8]) -> Result<Vec<u8>, TrackerError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    timeout(TRACKER_TIMEOUT, async {
        stream.write_all(http_req).await?;
        stream.flush().await
    })
    .await
    .map_err(|_| TrackerError::Timeout)??;

    let mut raw_resp = Vec::new();
    timeout(TRACKER_TIMEOUT, stream.read_to_end(&mut raw_resp))
        .await
        .map_err(|_| TrackerError::Timeout)??;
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
    if tracker_url.starts_with("http://") || tracker_url.starts_with("https://") {
        http_scrape(tracker_url, info_hash).await
    } else if tracker_url.starts_with("udp://") {
        udp_scrape(tracker_url, info_hash).await
    } else {
        Err(TrackerError::UnsupportedScheme(tracker_url.to_owned()))
    }
}

/// Performs an HTTP/HTTPS tracker scrape following redirects up to 3 hops.
pub async fn http_scrape(
    tracker_url: &str,
    info_hash: InfoHash,
) -> Result<ScrapeResponse, TrackerError> {
    let scrape_url = derive_http_scrape_url(tracker_url, info_hash)
        .ok_or_else(|| TrackerError::FailureReason("tracker does not support scrape".to_owned()))?;
    let body = fetch_http_body(&scrape_url).await?;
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

/// Performs a BEP 15 UDP tracker connect + scrape (action = 2) handshake.
pub async fn udp_scrape(
    tracker_url: &str,
    info_hash: InfoHash,
) -> Result<ScrapeResponse, TrackerError> {
    let rest = tracker_url
        .strip_prefix("udp://")
        .ok_or_else(|| TrackerError::InvalidUrl(tracker_url.to_owned()))?;
    let authority = rest.split('/').next().unwrap_or(rest);
    let (host, port) = split_host_port(authority, 80)?;

    let socket = UdpSocket::bind("0.0.0.0:0").await?;
    socket.connect((host, port)).await?;

    let (connection_id, tx_connect) = udp_connect(&socket).await?;
    let tx_scrape = tx_connect.wrapping_add(1);
    let req = encode_udp_scrape_request(connection_id, tx_scrape, info_hash);
    timeout(TRACKER_TIMEOUT, socket.send(&req))
        .await
        .map_err(|_| TrackerError::Timeout)??;

    let mut resp = [0u8; 256];
    let n = timeout(TRACKER_TIMEOUT, socket.recv(&mut resp))
        .await
        .map_err(|_| TrackerError::Timeout)??;
    decode_udp_scrape_response(&resp[..n], tx_scrape)
}

/// Announces to an `http://`, `https://`, or `udp://` tracker URL.
pub async fn announce(
    tracker_url: &str,
    req: &AnnounceRequest,
) -> Result<AnnounceResponse, TrackerError> {
    if tracker_url.starts_with("http://") || tracker_url.starts_with("https://") {
        http_announce(tracker_url, req).await
    } else if tracker_url.starts_with("udp://") {
        udp_announce(tracker_url, req).await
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
    let url = req.build_http_url(tracker_url);
    let body = fetch_http_body(&url).await?;
    AnnounceResponse::from_bencode(&body)
}

async fn fetch_http_body(initial_url: &str) -> Result<Vec<u8>, TrackerError> {
    let mut current_url = initial_url.to_owned();

    for hop in 0..=MAX_HTTP_REDIRECTS {
        let parsed = parse_http_tracker_url(&current_url)?;
        let tcp = timeout(
            TRACKER_TIMEOUT,
            TcpStream::connect((parsed.host, parsed.port)),
        )
        .await
        .map_err(|_| TrackerError::Timeout)??;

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
            exchange_http(&mut tls_stream, http_req.as_bytes()).await?
        } else {
            let mut tcp = tcp;
            exchange_http(&mut tcp, http_req.as_bytes()).await?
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

async fn udp_connect(socket: &UdpSocket) -> Result<(u64, u32), TrackerError> {
    let tx_connect = next_transaction_id();
    let mut connect_req = [0u8; 16];
    connect_req[0..8].copy_from_slice(&UDP_PROTOCOL_ID.to_be_bytes());
    connect_req[8..12].copy_from_slice(&UDP_ACTION_CONNECT.to_be_bytes());
    connect_req[12..16].copy_from_slice(&tx_connect.to_be_bytes());

    timeout(TRACKER_TIMEOUT, socket.send(&connect_req))
        .await
        .map_err(|_| TrackerError::Timeout)??;

    let mut connect_resp = [0u8; 16];
    let n = timeout(TRACKER_TIMEOUT, socket.recv(&mut connect_resp))
        .await
        .map_err(|_| TrackerError::Timeout)??;
    if n < 16 {
        return Err(TrackerError::InvalidUdpResponse(
            "connect response too short",
        ));
    }
    let resp_action = u32::from_be_bytes([
        connect_resp[0],
        connect_resp[1],
        connect_resp[2],
        connect_resp[3],
    ]);
    let resp_tx = u32::from_be_bytes([
        connect_resp[4],
        connect_resp[5],
        connect_resp[6],
        connect_resp[7],
    ]);
    if resp_tx != tx_connect {
        return Err(TrackerError::InvalidUdpResponse(
            "connect transaction id mismatch",
        ));
    }
    if resp_action != UDP_ACTION_CONNECT {
        return Err(TrackerError::InvalidUdpResponse(
            "unexpected connect action",
        ));
    }
    let connection_id = u64::from_be_bytes([
        connect_resp[8],
        connect_resp[9],
        connect_resp[10],
        connect_resp[11],
        connect_resp[12],
        connect_resp[13],
        connect_resp[14],
        connect_resp[15],
    ]);
    Ok((connection_id, tx_connect))
}

/// Performs a BEP 15 UDP tracker connect + announce handshake.
pub async fn udp_announce(
    tracker_url: &str,
    req: &AnnounceRequest,
) -> Result<AnnounceResponse, TrackerError> {
    let rest = tracker_url
        .strip_prefix("udp://")
        .ok_or_else(|| TrackerError::InvalidUrl(tracker_url.to_owned()))?;
    let authority = rest.split('/').next().unwrap_or(rest);
    let (host, port) = split_host_port(authority, 80)?;

    let socket = UdpSocket::bind("0.0.0.0:0").await?;
    socket.connect((host, port)).await?;

    let (connection_id, tx_connect) = udp_connect(&socket).await?;

    // Build 98-byte BEP 15 announce request
    let tx_announce = tx_connect.wrapping_add(1);
    let mut ann_req = [0u8; 98];
    ann_req[0..8].copy_from_slice(&connection_id.to_be_bytes());
    ann_req[8..12].copy_from_slice(&UDP_ACTION_ANNOUNCE.to_be_bytes());
    ann_req[12..16].copy_from_slice(&tx_announce.to_be_bytes());
    ann_req[16..36].copy_from_slice(req.info_hash.as_bytes());
    ann_req[36..56].copy_from_slice(&req.peer_id);
    ann_req[56..64].copy_from_slice(&req.downloaded.to_be_bytes());
    ann_req[64..72].copy_from_slice(&req.left.to_be_bytes());
    ann_req[72..80].copy_from_slice(&req.uploaded.to_be_bytes());
    ann_req[80..84].copy_from_slice(&AnnounceEvent::as_udp_code(req.event).to_be_bytes());
    // ip = 0 (bytes 84..88)
    let key = tx_announce ^ 0x5A5A_A5A5;
    ann_req[88..92].copy_from_slice(&key.to_be_bytes());
    ann_req[92..96].copy_from_slice(&50i32.to_be_bytes()); // num_want = 50
    ann_req[96..98].copy_from_slice(&req.port.to_be_bytes());

    timeout(TRACKER_TIMEOUT, socket.send(&ann_req))
        .await
        .map_err(|_| TrackerError::Timeout)??;

    let mut ann_resp = vec![0u8; 4096];
    let n = timeout(TRACKER_TIMEOUT, socket.recv(&mut ann_resp))
        .await
        .map_err(|_| TrackerError::Timeout)??;
    if n < 8 {
        return Err(TrackerError::InvalidUdpResponse(
            "announce response too short",
        ));
    }
    let action = u32::from_be_bytes([ann_resp[0], ann_resp[1], ann_resp[2], ann_resp[3]]);
    let resp_tx = u32::from_be_bytes([ann_resp[4], ann_resp[5], ann_resp[6], ann_resp[7]]);
    if resp_tx != tx_announce {
        return Err(TrackerError::InvalidUdpResponse(
            "announce transaction id mismatch",
        ));
    }
    if action == UDP_ACTION_ERROR {
        let msg = String::from_utf8_lossy(&ann_resp[8..n]).into_owned();
        return Err(TrackerError::FailureReason(msg));
    }
    if action != UDP_ACTION_ANNOUNCE || n < 20 {
        return Err(TrackerError::InvalidUdpResponse(
            "unexpected announce response",
        ));
    }

    let interval = u64::from(u32::from_be_bytes([
        ann_resp[8],
        ann_resp[9],
        ann_resp[10],
        ann_resp[11],
    ]));
    let leechers = u64::from(u32::from_be_bytes([
        ann_resp[12],
        ann_resp[13],
        ann_resp[14],
        ann_resp[15],
    ]));
    let seeders = u64::from(u32::from_be_bytes([
        ann_resp[16],
        ann_resp[17],
        ann_resp[18],
        ann_resp[19],
    ]));
    let peers = parse_compact_peers(&ann_resp[20..n])?;

    Ok(AnnounceResponse {
        interval,
        complete: Some(seeders),
        incomplete: Some(leechers),
        peers,
    })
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

fn split_host_port(authority: &str, default_port: u16) -> Result<(&str, u16), TrackerError> {
    if let Some((host, port_str)) = authority.rsplit_once(':') {
        if !host.is_empty() && !port_str.is_empty() {
            let port = port_str
                .parse::<u16>()
                .map_err(|_| TrackerError::InvalidUrl(authority.to_owned()))?;
            return Ok((host, port));
        }
    }
    if authority.is_empty() {
        return Err(TrackerError::InvalidUrl(authority.to_owned()));
    }
    Ok((authority, default_port))
}

fn next_transaction_id() -> u32 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0x1234_5678);
    nanos ^ 0xA1B2_C3D4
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
}
