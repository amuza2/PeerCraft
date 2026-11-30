//! `bt-net`: Async HTTP/UDP tracker clients, TCP peer wire connections, and BEP 9 metadata fetch.
//!
//! Depends only on `bt-core` and `tokio`; never imports `bt-ui` or `bt-storage`.

pub mod dht;
pub mod metadata;
pub mod peer_conn;
pub mod port_map;
pub mod tracker;

use std::sync::atomic::{AtomicU64, Ordering};

pub use dht::{DhtClient, DhtTokenNode, GetPeersResult};
pub use metadata::{fetch_metadata, fetch_metadata_counted, MetadataFetchError};
pub use peer_conn::{PeerConnError, PeerConnection};
pub use port_map::{map_inbound_port, MappedPort};
pub use tracker::{
    announce, announce_counted, derive_http_scrape_url, http_announce, http_scrape, scrape,
    scrape_counted, udp_announce, udp_scrape, AnnounceEvent, AnnounceRequest, AnnounceResponse,
    ScrapeResponse, TrackerError,
};

use bt_core::PeerMessage;

/// Lock-free wire-byte accumulator for tracking raw socket overhead traffic
/// (handshakes, bitfields, Have, PEX, DHT, trackers, and framing headers).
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
