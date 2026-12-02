//! `bt-net`: Async HTTP/UDP tracker clients, TCP/uTP peer wire connections, MSE/PE encryption, SOCKS5/HTTP proxies, BEP 14 LSD, BEP 55 hole-punching, and BEP 9 metadata fetch.
//!
//! Depends only on `bt-core` and `tokio`; never imports `bt-ui` or `bt-storage`.

pub mod dht;
pub mod holepunch;
pub mod lsd;
pub mod metadata;
pub mod mse;
pub mod peer_conn;
pub mod port_map;
pub mod proxy;
pub mod tracker;
pub mod utp;

use std::sync::atomic::{AtomicU64, Ordering};

pub use dht::{DhtClient, DhtTokenNode, GetPeersResult};
pub use holepunch::{
    HolepunchError, HolepunchErrorCode, HolepunchMessage, HOLEPUNCH_IPV4_LEN, HOLEPUNCH_IPV6_LEN,
    LOCAL_UT_HOLEPUNCH_ID,
};
pub use lsd::{
    format_announce as format_lsd_announce, format_announce_multi as format_lsd_announce_multi,
    generate_lsd_cookie, parse_announce as parse_lsd_announce, LsdAnnouncement, LsdError,
    LsdSocket, LSD_ANNOUNCE_INTERVAL, LSD_MIN_SPACING, LSD_MULTICAST_ADDR_V4, LSD_MULTICAST_V4,
    LSD_PORT,
};
pub use metadata::{
    fetch_metadata, fetch_metadata_counted, fetch_metadata_counted_with_encryption,
    fetch_metadata_counted_with_proxy, MetadataFetchError,
};
pub use mse::{
    accept_mse, initiate_mse, MseCrypto, MseError, MseHandshakeResult, MseStream,
    BT_PROTOCOL_HEADER, CRYPTO_PLAINTEXT, CRYPTO_RC4,
};
pub use peer_conn::{PeerConnError, PeerConnection, PeerStream};
pub use port_map::{map_inbound_port, unmap_inbound_port, MappedPort};
pub use proxy::{connect_via_proxy, ProxyAuth, ProxyConfig, ProxyTarget};
pub use tracker::{
    announce, announce_counted, announce_counted_with_proxy, announce_with_proxy,
    derive_http_scrape_url, http_announce, http_scrape, scrape, scrape_counted,
    scrape_counted_with_proxy, scrape_with_proxy, udp_announce, udp_scrape, AnnounceEvent,
    AnnounceRequest, AnnounceResponse, ScrapeResponse, TrackerError,
};
pub use utp::{is_utp_packet, UtpMux, UtpStream};

use bt_core::PeerMessage;

/// Lock-free wire-byte accumulator for tracking raw socket overhead traffic
/// (handshakes, bitfields, Have, PEX, DHT, LSD, uTP headers/control, trackers, and framing headers).
#[derive(Debug, Default)]
pub struct WireCounters {
    rx_bytes: AtomicU64,
    tx_bytes: AtomicU64,
}

impl WireCounters {
    pub const fn new() -> Self {
        Self {
            rx_bytes: AtomicU64::new(0),
            tx_bytes: AtomicU64::new(0),
        }
    }

    pub fn record_rx(&self, bytes: u64) {
        if bytes > 0 {
            self.rx_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    pub fn record_tx(&self, bytes: u64) {
        if bytes > 0 {
            self.tx_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    /// Atomically drains and returns `(rx_bytes, tx_bytes)` recorded since the last call.
    pub fn take(&self) -> (u64, u64) {
        (
            self.rx_bytes.swap(0, Ordering::Relaxed),
            self.tx_bytes.swap(0, Ordering::Relaxed),
        )
    }
}

/// Synchronous peer wire transport abstraction (for testing or custom transports).
pub trait PeerTransport {
    type Error;

    fn send(&mut self, msg: &PeerMessage) -> Result<(), Self::Error>;
    fn recv(&mut self) -> Result<PeerMessage, Self::Error>;
}
