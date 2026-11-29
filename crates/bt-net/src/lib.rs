//! `bt-net`: Async HTTP/UDP tracker clients, TCP peer wire connections, and BEP 9 metadata fetch.
//!
//! Depends only on `bt-core` and `tokio`; never imports `bt-ui` or `bt-storage`.

pub mod dht;
pub mod metadata;
pub mod peer_conn;
pub mod port_map;
pub mod tracker;

pub use dht::{DhtClient, DhtTokenNode, GetPeersResult};
pub use metadata::{fetch_metadata, MetadataFetchError};
pub use peer_conn::{PeerConnError, PeerConnection};
pub use port_map::{map_inbound_port, MappedPort};
pub use tracker::{
    announce, derive_http_scrape_url, http_announce, http_scrape, scrape, udp_announce, udp_scrape,
    AnnounceEvent, AnnounceRequest, AnnounceResponse, ScrapeResponse, TrackerError,
};

use bt_core::PeerMessage;

/// Synchronous peer wire transport abstraction (for testing or custom transports).
pub trait PeerTransport {
    type Error;

    fn send(&mut self, msg: &PeerMessage) -> Result<(), Self::Error>;
    fn recv(&mut self) -> Result<PeerMessage, Self::Error>;
}
