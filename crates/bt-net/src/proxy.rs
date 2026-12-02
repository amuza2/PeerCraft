//! Pure-Rust SOCKS5 (RFC 1928 / RFC 1929) and HTTP `CONNECT` proxy dialer.
//!
//! Operates directly over [`tokio::net::TcpStream`] with zero extra crate dependencies.
//! Supports IPv4, IPv6, and proxy-side hostname resolution (`ATYP = 0x03` / `CONNECT host:port`)
//! to avoid local DNS leaks when routing tracker and peer connections through a proxy.

use std::io;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use bt_core::{EngineSettings, ProxyType};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

/// Safety cap on HTTP `CONNECT` proxy response headers (`16 KiB`).
const MAX_HTTP_CONNECT_HEADER_LEN: usize = 16 * 1024;

/// Optional username/password credentials for SOCKS5 (RFC 1929) or HTTP Basic auth.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyAuth {
    pub username: String,
    pub password: String,
}

/// Active proxy endpoint and authentication settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyConfig {
    pub proxy_type: ProxyType,
    pub host: String,
    pub port: u16,
    pub auth: Option<ProxyAuth>,
}

impl ProxyConfig {
    /// Builds a validated [`ProxyConfig`] from [`EngineSettings`].
    ///
    /// Returns `None` when `proxy_type == ProxyType::None`, `proxy_host` is blank,
    /// or `proxy_port == 0`.
    pub fn from_settings(settings: &EngineSettings) -> Option<Self> {
        if settings.proxy_type == ProxyType::None {
            return None;
        }
        let host = settings.proxy_host.trim();
        if host.is_empty() || settings.proxy_port == 0 {
            return None;
        }
        let auth = if settings.proxy_auth {
            Some(ProxyAuth {
                username: settings.proxy_username.clone(),
                password: settings.proxy_password.clone(),
            })
        } else {
            None
        };
        Some(Self {
            proxy_type: settings.proxy_type,
            host: host.to_owned(),
            port: settings.proxy_port,
            auth,
        })
    }

    /// Returns a human-readable summary suitable for logs (never exposes credentials).
    pub fn summary(&self) -> String {
        let auth_suffix = if self.auth.is_some() { " (auth)" } else { "" };
        format!(
            "{} {}:{}{auth_suffix}",
            self.proxy_type.as_str(),
            self.host,
            self.port
        )
    }
}

/// Destination address to tunnel through a proxy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProxyTarget {
    /// Direct IPv4/IPv6 socket endpoint (used for BitTorrent peers and IP-literal trackers).
    Socket(SocketAddr),
    /// Domain name + port resolved on the proxy side (avoids local DNS leaks).
    Domain(String, u16),
}

impl ProxyTarget {
    /// Parses `host` as an IPv4/IPv6 literal when possible, otherwise keeps it as a domain name
    /// so the proxy performs DNS resolution remotely.
    pub fn from_host_port(host: &str, port: u16) -> Self {
        let unbracketed = host
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(host);
        if let Ok(ip) = unbracketed.parse::<IpAddr>() {
            Self::Socket(SocketAddr::new(ip, port))
        } else {
            Self::Domain(unbracketed.to_owned(), port)
        }
    }

    fn format_http_authority(&self) -> io::Result<String> {
        match self {
            Self::Socket(SocketAddr::V4(v4)) => Ok(format!("{}:{}", v4.ip(), v4.port())),
            Self::Socket(SocketAddr::V6(v6)) => Ok(format!("[{}]:{}", v6.ip(), v6.port())),
            Self::Domain(host, port) => {
                if host.is_empty()
                    || host.contains('\r')
                    || host.contains('\n')
                    || host.contains(char::is_whitespace)
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "invalid proxy target hostname",
                    ));
                }
                Ok(format!("{host}:{port}"))
            }
        }
    }
}

/// Opens a TCP tunnel to `target` via `proxy`, enforcing `connect_timeout` across TCP dial
/// and the proxy protocol handshake.
pub async fn connect_via_proxy(
    target: ProxyTarget,
    proxy: &ProxyConfig,
    connect_timeout: Duration,
) -> io::Result<TcpStream> {
    if proxy.host.trim().is_empty() || proxy.port == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "proxy host and port must be configured",
        ));
    }
    match proxy.proxy_type {
        ProxyType::None => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "proxy_type is None",
        )),
        ProxyType::Socks4 => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "SOCKS4 proxy is not supported; configure SOCKS5 or HTTP",
        )),
        ProxyType::Socks5 => timeout(connect_timeout, connect_socks5(target, proxy))
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "SOCKS5 proxy connect timed out")
            })?,
        ProxyType::Http => timeout(connect_timeout, connect_http(target, proxy))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "HTTP CONNECT proxy timed out"))?,
    }
}

async fn connect_socks5(target: ProxyTarget, proxy: &ProxyConfig) -> io::Result<TcpStream> {
    let mut stream = TcpStream::connect((proxy.host.as_str(), proxy.port)).await?;

    // 1. Greeting & method negotiation (RFC 1928 §3).
    if proxy.auth.is_some() {
        stream.write_all(&[0x05, 0x02, 0x00, 0x02]).await?;
    } else {
        stream.write_all(&[0x05, 0x01, 0x00]).await?;
    }
    stream.flush().await?;

    let mut method_reply = [0u8; 2];
    stream.read_exact(&mut method_reply).await?;
    if method_reply[0] != 0x05 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unexpected SOCKS version 0x{:02x}", method_reply[0]),
        ));
    }

    match method_reply[1] {
        0x00 => {} // No authentication required
        0x02 => {
            let Some(ref creds) = proxy.auth else {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "SOCKS5 proxy requires username/password authentication",
                ));
            };
            socks5_username_password_auth(&mut stream, creds).await?;
        }
        0xFF => {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "SOCKS5 proxy rejected all offered authentication methods",
            ));
        }
        other => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("SOCKS5 proxy selected unsupported auth method 0x{other:02x}"),
            ));
        }
    }

    // 2. CONNECT request (RFC 1928 §4, CMD = 0x01).
    let mut req = Vec::with_capacity(32);
    req.extend_from_slice(&[0x05, 0x01, 0x00]);
    match &target {
        ProxyTarget::Socket(SocketAddr::V4(v4)) => {
            req.push(0x01);
            req.extend_from_slice(&v4.ip().octets());
            req.extend_from_slice(&v4.port().to_be_bytes());
        }
        ProxyTarget::Socket(SocketAddr::V6(v6)) => {
            req.push(0x04);
            req.extend_from_slice(&v6.ip().octets());
            req.extend_from_slice(&v6.port().to_be_bytes());
        }
        ProxyTarget::Domain(host, port) => {
            let host_bytes = host.as_bytes();
            if host_bytes.is_empty() || host_bytes.len() > 255 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "SOCKS5 target hostname must be 1..=255 bytes",
                ));
            }
            req.push(0x03);
            req.push(host_bytes.len() as u8);
            req.extend_from_slice(host_bytes);
            req.extend_from_slice(&port.to_be_bytes());
        }
    }
    stream.write_all(&req).await?;
    stream.flush().await?;

    // 3. CONNECT reply (RFC 1928 §6).
    let mut head = [0u8; 4];
    stream.read_exact(&mut head).await?;
    if head[0] != 0x05 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unexpected SOCKS reply version 0x{:02x}", head[0]),
        ));
    }
    if head[1] != 0x00 {
        return Err(map_socks5_reply_error(head[1]));
    }

    // Drain BND.ADDR + BND.PORT cleanly so subsequent reads start at proxied payload byte 0.
    match head[3] {
        0x01 => {
            let mut rest = [0u8; 6];
            stream.read_exact(&mut rest).await?;
        }
        0x04 => {
            let mut rest = [0u8; 18];
            stream.read_exact(&mut rest).await?;
        }
        0x03 => {
            let mut len_buf = [0u8; 1];
            stream.read_exact(&mut len_buf).await?;
            let mut rest = vec![0u8; usize::from(len_buf[0]) + 2];
            stream.read_exact(&mut rest).await?;
        }
        other => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("SOCKS5 reply contained unknown address type 0x{other:02x}"),
            ));
        }
    }

    Ok(stream)
}

async fn socks5_username_password_auth(
    stream: &mut TcpStream,
    creds: &ProxyAuth,
) -> io::Result<()> {
    let user = creds.username.as_bytes();
    let pass = creds.password.as_bytes();
    if user.len() > 255 || pass.len() > 255 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "SOCKS5 username and password must each be <= 255 bytes",
        ));
    }
    let mut buf = Vec::with_capacity(3 + user.len() + pass.len());
    buf.push(0x01); // RFC 1929 subnegotiation version
    buf.push(user.len() as u8);
    buf.extend_from_slice(user);
    buf.push(pass.len() as u8);
    buf.extend_from_slice(pass);
    stream.write_all(&buf).await?;
    stream.flush().await?;

    let mut reply = [0u8; 2];
    stream.read_exact(&mut reply).await?;
    if reply[0] != 0x01 || reply[1] != 0x00 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "SOCKS5 username/password authentication failed (status 0x{:02x})",
                reply[1]
            ),
        ));
    }
    Ok(())
}

fn map_socks5_reply_error(rep: u8) -> io::Error {
    match rep {
        0x01 => io::Error::other("SOCKS5 general server failure (0x01)"),
        0x02 => io::Error::new(
            io::ErrorKind::PermissionDenied,
            "SOCKS5 connection not allowed by ruleset (0x02)",
        ),
        0x03 => io::Error::other("SOCKS5 network unreachable (0x03)"),
        0x04 => io::Error::other("SOCKS5 host unreachable (0x04)"),
        0x05 => io::Error::new(
            io::ErrorKind::ConnectionRefused,
            "SOCKS5 connection refused (0x05)",
        ),
        0x06 => io::Error::new(io::ErrorKind::TimedOut, "SOCKS5 TTL expired (0x06)"),
        0x07 => io::Error::new(
            io::ErrorKind::Unsupported,
            "SOCKS5 command not supported (0x07)",
        ),
        0x08 => io::Error::new(
            io::ErrorKind::Unsupported,
            "SOCKS5 address type not supported (0x08)",
        ),
        other => io::Error::other(format!("SOCKS5 connect failed (reply 0x{other:02x})")),
    }
}

async fn connect_http(target: ProxyTarget, proxy: &ProxyConfig) -> io::Result<TcpStream> {
    let authority = target.format_http_authority()?;
    let mut stream = TcpStream::connect((proxy.host.as_str(), proxy.port)).await?;

    let mut req = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
    if let Some(ref creds) = proxy.auth {
        let mut raw = Vec::with_capacity(creds.username.len() + 1 + creds.password.len());
        raw.extend_from_slice(creds.username.as_bytes());
        raw.push(b':');
        raw.extend_from_slice(creds.password.as_bytes());
        let encoded = base64_encode(&raw);
        req.push_str("Proxy-Authorization: Basic ");
        req.push_str(&encoded);
        req.push_str("\r\n");
    }
    req.push_str("Proxy-Connection: keep-alive\r\n\r\n");

    stream.write_all(req.as_bytes()).await?;
    stream.flush().await?;

    // Read up to `\r\n\r\n` using `peek` + exact `read_exact` so any bytes that arrive
    // immediately after the 2xx response headers stay untouched in the TcpStream buffer.
    let header_bytes = read_http_connect_headers(&mut stream).await?;
    let header_str = std::str::from_utf8(&header_bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "HTTP CONNECT proxy returned non-UTF-8 headers",
        )
    })?;
    let status_line = header_str.lines().next().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "HTTP CONNECT proxy returned empty response",
        )
    })?;
    let mut parts = status_line.split_whitespace();
    let http_ver = parts.next().unwrap_or("");
    if !http_ver.starts_with("HTTP/") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("HTTP CONNECT proxy returned invalid status line: {status_line}"),
        ));
    }
    let status_code: u16 = parts.next().and_then(|s| s.parse().ok()).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("HTTP CONNECT proxy returned invalid status code: {status_line}"),
        )
    })?;

    if (200..=299).contains(&status_code) {
        Ok(stream)
    } else if status_code == 407 {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "HTTP proxy authentication required (407)",
        ))
    } else if status_code == 403 {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "HTTP proxy rejected CONNECT request (403)",
        ))
    } else {
        Err(io::Error::other(format!(
            "HTTP CONNECT proxy failed with status {status_code}"
        )))
    }
}

/// Reads HTTP response headers up to and including `\r\n\r\n` without consuming any
/// trailing tunnel payload bytes buffered in `stream`.
async fn read_http_connect_headers(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut header_buf = Vec::with_capacity(256);
    let mut tmp = [0u8; 1024];
    loop {
        let n = stream.peek(&mut tmp).await?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "HTTP CONNECT proxy closed connection before sending headers",
            ));
        }

        let prev_len = header_buf.len();
        let search_start = prev_len.saturating_sub(3);
        let mut combined_tail = Vec::with_capacity((prev_len - search_start) + n);
        combined_tail.extend_from_slice(&header_buf[search_start..]);
        combined_tail.extend_from_slice(&tmp[..n]);

        if let Some(rel_pos) = combined_tail.windows(4).position(|w| w == b"\r\n\r\n") {
            let end_in_combined = rel_pos + 4;
            let total_header_len = search_start + end_in_combined;
            if total_header_len > MAX_HTTP_CONNECT_HEADER_LEN {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "HTTP CONNECT proxy response headers exceeded 16 KiB limit",
                ));
            }
            let to_consume = total_header_len - prev_len;
            let mut exact = vec![0u8; to_consume];
            stream.read_exact(&mut exact).await?;
            header_buf.extend_from_slice(&exact);
            return Ok(header_buf);
        }

        if prev_len + n > MAX_HTTP_CONNECT_HEADER_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "HTTP CONNECT proxy response headers exceeded 16 KiB limit",
            ));
        }
        stream.read_exact(&mut tmp[..n]).await?;
        header_buf.extend_from_slice(&tmp[..n]);
    }
}

/// Standard RFC 4648 Base64 encoder (used for HTTP `Proxy-Authorization: Basic`).
pub(crate) fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = if chunk.len() > 1 {
            u32::from(chunk[1])
        } else {
            0
        };
        let b2 = if chunk.len() > 2 {
            u32::from(chunk[2])
        } else {
            0
        };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3F) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[test]
    fn base64_matches_rfc4648_vectors() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"alice:secret"), "YWxpY2U6c2VjcmV0");
    }

    #[test]
    fn proxy_config_validates_settings_fields() {
        let mut s = EngineSettings::default();
        assert!(ProxyConfig::from_settings(&s).is_none());

        s.proxy_type = ProxyType::Socks5;
        s.proxy_host = "   ".to_owned();
        s.proxy_port = 1080;
        assert!(ProxyConfig::from_settings(&s).is_none());

        s.proxy_host = "127.0.0.1".to_owned();
        s.proxy_port = 0;
        assert!(ProxyConfig::from_settings(&s).is_none());

        s.proxy_port = 1080;
        s.proxy_auth = true;
        s.proxy_username = "u".to_owned();
        s.proxy_password = "p".to_owned();
        let cfg = ProxyConfig::from_settings(&s).unwrap();
        assert_eq!(cfg.proxy_type, ProxyType::Socks5);
        assert_eq!(cfg.host, "127.0.0.1");
        assert_eq!(cfg.port, 1080);
        assert_eq!(
            cfg.auth,
            Some(ProxyAuth {
                username: "u".to_owned(),
                password: "p".to_owned(),
            })
        );
        assert!(!cfg.summary().contains('p'));
    }

    #[tokio::test]
    async fn socks5_no_auth_ipv4_and_domain_connect_work() {
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            // Connection 1: IPv4 target (198.51.100.7:6881)
            let (mut s1, _) = proxy_listener.accept().await.unwrap();
            let mut g = [0u8; 3];
            s1.read_exact(&mut g).await.unwrap();
            assert_eq!(g, [0x05, 0x01, 0x00]);
            s1.write_all(&[0x05, 0x00]).await.unwrap();

            let mut req = [0u8; 10];
            s1.read_exact(&mut req).await.unwrap();
            assert_eq!(&req[..4], &[0x05, 0x01, 0x00, 0x01]);
            assert_eq!(&req[4..8], &[198, 51, 100, 7]);
            assert_eq!(u16::from_be_bytes([req[8], req[9]]), 6881);
            s1.write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0x1A, 0xE1])
                .await
                .unwrap();
            s1.write_all(b"V4_OK").await.unwrap();

            // Connection 2: Domain target (ATYP = 0x03)
            let (mut s2, _) = proxy_listener.accept().await.unwrap();
            let mut g2 = [0u8; 3];
            s2.read_exact(&mut g2).await.unwrap();
            assert_eq!(g2, [0x05, 0x01, 0x00]);
            s2.write_all(&[0x05, 0x00]).await.unwrap();

            let mut hdr = [0u8; 5];
            s2.read_exact(&mut hdr).await.unwrap();
            assert_eq!(&hdr[..4], &[0x05, 0x01, 0x00, 0x03]);
            let dlen = usize::from(hdr[4]);
            let mut domain_and_port = vec![0u8; dlen + 2];
            s2.read_exact(&mut domain_and_port).await.unwrap();
            assert_eq!(&domain_and_port[..dlen], b"tracker.example.org");
            assert_eq!(
                u16::from_be_bytes([domain_and_port[dlen], domain_and_port[dlen + 1]]),
                443
            );
            s2.write_all(&[0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                .await
                .unwrap();
            s2.write_all(b"DOM_OK").await.unwrap();
        });

        let proxy = ProxyConfig {
            proxy_type: ProxyType::Socks5,
            host: proxy_addr.ip().to_string(),
            port: proxy_addr.port(),
            auth: None,
        };

        let mut c1 = connect_via_proxy(
            ProxyTarget::Socket("198.51.100.7:6881".parse().unwrap()),
            &proxy,
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        let mut buf1 = [0u8; 5];
        c1.read_exact(&mut buf1).await.unwrap();
        assert_eq!(&buf1, b"V4_OK");

        let mut c2 = connect_via_proxy(
            ProxyTarget::from_host_port("tracker.example.org", 443),
            &proxy,
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        let mut buf2 = [0u8; 6];
        c2.read_exact(&mut buf2).await.unwrap();
        assert_eq!(&buf2, b"DOM_OK");

        server.await.unwrap();
    }

    #[tokio::test]
    async fn socks5_rfc1929_auth_success_failure_and_reply_error_codes() {
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            for attempt in 0..3 {
                let (mut s, _) = proxy_listener.accept().await.unwrap();
                let mut g = [0u8; 4];
                s.read_exact(&mut g).await.unwrap();
                assert_eq!(g, [0x05, 0x02, 0x00, 0x02]);
                s.write_all(&[0x05, 0x02]).await.unwrap();

                let mut v = [0u8; 2];
                s.read_exact(&mut v).await.unwrap();
                assert_eq!(v[0], 0x01);
                let mut user = vec![0u8; usize::from(v[1])];
                s.read_exact(&mut user).await.unwrap();
                let mut plen = [0u8; 1];
                s.read_exact(&mut plen).await.unwrap();
                let mut pass = vec![0u8; usize::from(plen[0])];
                s.read_exact(&mut pass).await.unwrap();

                if user == b"alice" && pass == b"secret" {
                    s.write_all(&[0x01, 0x00]).await.unwrap();
                } else {
                    s.write_all(&[0x01, 0x01]).await.unwrap();
                    continue;
                }

                let mut req = [0u8; 10];
                s.read_exact(&mut req).await.unwrap();
                if attempt == 0 {
                    s.write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 80])
                        .await
                        .unwrap();
                    s.write_all(b"AUTH_OK").await.unwrap();
                } else {
                    // Simulate SOCKS5 reply 0x05 (Connection Refused)
                    s.write_all(&[0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                        .await
                        .unwrap();
                }
            }
        });

        let target = ProxyTarget::Socket("127.0.0.1:9999".parse().unwrap());
        let good_proxy = ProxyConfig {
            proxy_type: ProxyType::Socks5,
            host: proxy_addr.ip().to_string(),
            port: proxy_addr.port(),
            auth: Some(ProxyAuth {
                username: "alice".to_owned(),
                password: "secret".to_owned(),
            }),
        };
        let mut ok_stream = connect_via_proxy(target.clone(), &good_proxy, Duration::from_secs(3))
            .await
            .unwrap();
        let mut out = [0u8; 7];
        ok_stream.read_exact(&mut out).await.unwrap();
        assert_eq!(&out, b"AUTH_OK");

        let bad_proxy = ProxyConfig {
            auth: Some(ProxyAuth {
                username: "alice".to_owned(),
                password: "wrong".to_owned(),
            }),
            ..good_proxy.clone()
        };
        let auth_err = connect_via_proxy(target.clone(), &bad_proxy, Duration::from_secs(3))
            .await
            .unwrap_err();
        assert_eq!(auth_err.kind(), io::ErrorKind::PermissionDenied);

        let refused_err = connect_via_proxy(target, &good_proxy, Duration::from_secs(3))
            .await
            .unwrap_err();
        assert_eq!(refused_err.kind(), io::ErrorKind::ConnectionRefused);

        server.await.unwrap();
    }

    #[tokio::test]
    async fn http_connect_no_auth_basic_auth_407_and_trailing_bytes_preserved() {
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            // 1. No-auth CONNECT + trailing payload coalesced right after \r\n\r\n
            let (mut s1, _) = proxy_listener.accept().await.unwrap();
            let mut req1 = [0u8; 1024];
            let n1 = s1.read(&mut req1).await.unwrap();
            let text1 = std::str::from_utf8(&req1[..n1]).unwrap();
            assert!(text1.starts_with("CONNECT tracker.example.org:443 HTTP/1.1\r\n"));
            assert!(!text1.contains("Proxy-Authorization:"));
            s1.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\nTRAILING_BYTES")
                .await
                .unwrap();

            // 2. Basic auth CONNECT
            let (mut s2, _) = proxy_listener.accept().await.unwrap();
            let mut req2 = [0u8; 1024];
            let n2 = s2.read(&mut req2).await.unwrap();
            let text2 = std::str::from_utf8(&req2[..n2]).unwrap();
            assert!(text2.starts_with("CONNECT 198.51.100.9:51413 HTTP/1.1\r\n"));
            assert!(text2.contains("Proxy-Authorization: Basic YWxpY2U6c2VjcmV0\r\n"));
            s2.write_all(b"HTTP/1.1 200 OK\r\n\r\nTUNNEL_OK")
                .await
                .unwrap();

            // 3. 407 Proxy Authentication Required
            let (mut s3, _) = proxy_listener.accept().await.unwrap();
            let mut req3 = [0u8; 1024];
            let _ = s3.read(&mut req3).await.unwrap();
            s3.write_all(
                b"HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic\r\n\r\n",
            )
            .await
            .unwrap();
        });

        let no_auth = ProxyConfig {
            proxy_type: ProxyType::Http,
            host: proxy_addr.ip().to_string(),
            port: proxy_addr.port(),
            auth: None,
        };
        let mut c1 = connect_via_proxy(
            ProxyTarget::from_host_port("tracker.example.org", 443),
            &no_auth,
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        let mut tail1 = [0u8; 14];
        c1.read_exact(&mut tail1).await.unwrap();
        assert_eq!(&tail1, b"TRAILING_BYTES");

        let with_auth = ProxyConfig {
            auth: Some(ProxyAuth {
                username: "alice".to_owned(),
                password: "secret".to_owned(),
            }),
            ..no_auth.clone()
        };
        let mut c2 = connect_via_proxy(
            ProxyTarget::Socket("198.51.100.9:51413".parse().unwrap()),
            &with_auth,
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        let mut tail2 = [0u8; 9];
        c2.read_exact(&mut tail2).await.unwrap();
        assert_eq!(&tail2, b"TUNNEL_OK");

        let err_407 = connect_via_proxy(
            ProxyTarget::Socket("198.51.100.9:51413".parse().unwrap()),
            &no_auth,
            Duration::from_secs(3),
        )
        .await
        .unwrap_err();
        assert_eq!(err_407.kind(), io::ErrorKind::PermissionDenied);

        server.await.unwrap();
    }
}
