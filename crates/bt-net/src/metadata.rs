//! BEP 9 (`ut_metadata`) fetcher running over a BEP 10 extended peer connection.

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bt_core::extension::{
    ExtendedHandshake, ExtensionError, MetadataAssembler, MetadataMessage, EXTENDED_HANDSHAKE_ID,
    LOCAL_UT_METADATA_ID,
};
use bt_core::{EncryptionMode, InfoHash, PeerId, PeerMessage};
use tokio::time::timeout;

use crate::peer_conn::{PeerConnError, PeerConnection};
use crate::proxy::ProxyConfig;
use crate::WireCounters;

const STEP_TIMEOUT: Duration = Duration::from_secs(10);
const TOTAL_TIMEOUT: Duration = Duration::from_secs(45);

/// Errors returned by [`fetch_metadata`].
#[derive(Debug)]
pub enum MetadataFetchError {
    Connection(PeerConnError),
    Extension(ExtensionError),
    ExtensionsUnsupported,
    UtMetadataUnsupported,
    MissingMetadataSize,
    Rejected(u32),
    Timeout,
}

impl fmt::Display for MetadataFetchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connection(e) => write!(f, "{e}"),
            Self::Extension(e) => write!(f, "{e}"),
            Self::ExtensionsUnsupported => write!(f, "peer does not support BEP 10 extensions"),
            Self::UtMetadataUnsupported => write!(f, "peer does not support ut_metadata"),
            Self::MissingMetadataSize => write!(f, "peer did not advertise metadata_size"),
            Self::Rejected(p) => write!(f, "peer rejected metadata piece #{p}"),
            Self::Timeout => write!(f, "metadata exchange timed out"),
        }
    }
}

impl std::error::Error for MetadataFetchError {}

impl From<PeerConnError> for MetadataFetchError {
    fn from(value: PeerConnError) -> Self {
        Self::Connection(value)
    }
}

impl From<ExtensionError> for MetadataFetchError {
    fn from(value: ExtensionError) -> Self {
        Self::Extension(value)
    }
}

/// Connects to `addr`, negotiates BEP 10, downloads all BEP 9 metadata pieces, and
/// returns the raw `info` dictionary bytes after verifying SHA-1 == `info_hash`.
pub async fn fetch_metadata(
    addr: SocketAddr,
    info_hash: InfoHash,
    peer_id: PeerId,
) -> Result<Vec<u8>, MetadataFetchError> {
    timeout(
        TOTAL_TIMEOUT,
        fetch_inner(
            addr,
            info_hash,
            peer_id,
            None,
            EncryptionMode::Disabled,
            None,
        ),
    )
    .await
    .map_err(|_| MetadataFetchError::Timeout)?
}

/// Same as [`fetch_metadata`], additionally recording all handshake and `ut_metadata`
/// wire bytes into `counters`.
pub async fn fetch_metadata_counted(
    addr: SocketAddr,
    info_hash: InfoHash,
    peer_id: PeerId,
    counters: Arc<WireCounters>,
) -> Result<Vec<u8>, MetadataFetchError> {
    fetch_metadata_counted_with_encryption(
        addr,
        info_hash,
        peer_id,
        counters,
        EncryptionMode::Disabled,
    )
    .await
}

/// Same as [`fetch_metadata_counted`], respecting the requested [`EncryptionMode`] policy
/// (trying MSE with plaintext fallback for `Enabled`, MSE-only for `Forced`, plaintext for `Disabled`).
pub async fn fetch_metadata_counted_with_encryption(
    addr: SocketAddr,
    info_hash: InfoHash,
    peer_id: PeerId,
    counters: Arc<WireCounters>,
    encryption_mode: EncryptionMode,
) -> Result<Vec<u8>, MetadataFetchError> {
    fetch_metadata_counted_with_proxy(addr, info_hash, peer_id, counters, encryption_mode, None)
        .await
}

/// Same as [`fetch_metadata_counted_with_encryption`], dialing the peer through `proxy` when configured.
pub async fn fetch_metadata_counted_with_proxy(
    addr: SocketAddr,
    info_hash: InfoHash,
    peer_id: PeerId,
    counters: Arc<WireCounters>,
    encryption_mode: EncryptionMode,
    proxy: Option<&ProxyConfig>,
) -> Result<Vec<u8>, MetadataFetchError> {
    timeout(
        TOTAL_TIMEOUT,
        fetch_inner(
            addr,
            info_hash,
            peer_id,
            Some(counters),
            encryption_mode,
            proxy,
        ),
    )
    .await
    .map_err(|_| MetadataFetchError::Timeout)?
}

/// Negotiates BEP 10, downloads all BEP 9 `ut_metadata` pieces over an already-connected
/// [`PeerConnection`] (TCP or uTP), and returns the raw `info` dictionary bytes after
/// verifying `SHA-1 == info_hash`.
pub async fn fetch_metadata_over_connection(
    conn: PeerConnection,
    info_hash: InfoHash,
) -> Result<Vec<u8>, MetadataFetchError> {
    timeout(TOTAL_TIMEOUT, fetch_over_connection_inner(conn, info_hash))
        .await
        .map_err(|_| MetadataFetchError::Timeout)?
}

async fn recv_step(conn: &mut PeerConnection) -> Result<PeerMessage, MetadataFetchError> {
    timeout(STEP_TIMEOUT, conn.recv())
        .await
        .map_err(|_| MetadataFetchError::Timeout)?
        .map_err(MetadataFetchError::from)
}

async fn connect_metadata_peer(
    addr: SocketAddr,
    info_hash: InfoHash,
    peer_id: PeerId,
    encryption_mode: EncryptionMode,
    proxy: Option<&ProxyConfig>,
) -> Result<PeerConnection, PeerConnError> {
    match encryption_mode {
        EncryptionMode::Disabled => {
            PeerConnection::connect_with_proxy(addr, info_hash, peer_id, proxy).await
        }
        EncryptionMode::Forced => {
            PeerConnection::connect_encrypted_with_proxy(
                addr,
                info_hash,
                peer_id,
                EncryptionMode::Forced,
                proxy,
            )
            .await
        }
        EncryptionMode::Enabled => {
            match PeerConnection::connect_encrypted_with_proxy(
                addr,
                info_hash,
                peer_id,
                EncryptionMode::Enabled,
                proxy,
            )
            .await
            {
                Ok(conn) => Ok(conn),
                Err(PeerConnError::Mse(_)) => {
                    PeerConnection::connect_with_proxy(addr, info_hash, peer_id, proxy).await
                }
                Err(err) => Err(err),
            }
        }
    }
}

async fn fetch_inner(
    addr: SocketAddr,
    info_hash: InfoHash,
    peer_id: PeerId,
    counters: Option<Arc<WireCounters>>,
    encryption_mode: EncryptionMode,
    proxy: Option<&ProxyConfig>,
) -> Result<Vec<u8>, MetadataFetchError> {
    let mut conn = connect_metadata_peer(addr, info_hash, peer_id, encryption_mode, proxy).await?;
    if let Some(wire) = counters {
        conn.attach_wire_counters(wire);
    }
    fetch_over_connection_inner(conn, info_hash).await
}

async fn fetch_over_connection_inner(
    mut conn: PeerConnection,
    info_hash: InfoHash,
) -> Result<Vec<u8>, MetadataFetchError> {
    if !conn.remote_supports_extensions() {
        return Err(MetadataFetchError::ExtensionsUnsupported);
    }

    conn.send(&PeerMessage::Extended {
        id: EXTENDED_HANDSHAKE_ID,
        payload: ExtendedHandshake::local(None).encode(),
    })
    .await?;

    // Skip Bitfield/Have/etc. until the peer's extended handshake arrives.
    let remote = loop {
        if let PeerMessage::Extended {
            id: EXTENDED_HANDSHAKE_ID,
            payload,
        } = recv_step(&mut conn).await?
        {
            break ExtendedHandshake::decode(&payload)?;
        }
    };

    let remote_ut_id = remote
        .ut_metadata
        .ok_or(MetadataFetchError::UtMetadataUnsupported)?;
    let size = remote
        .metadata_size
        .ok_or(MetadataFetchError::MissingMetadataSize)?;
    let mut assembler = MetadataAssembler::new(info_hash, size)?;

    for piece in assembler.missing_pieces() {
        conn.send(&PeerMessage::Extended {
            id: remote_ut_id,
            payload: MetadataMessage::Request { piece }.encode(),
        })
        .await?;
    }

    while !assembler.is_complete() {
        let PeerMessage::Extended { id, payload } = recv_step(&mut conn).await? else {
            continue;
        };
        // Peers address ut_metadata messages to us using the id *we* advertised.
        if id != LOCAL_UT_METADATA_ID {
            continue;
        }
        match MetadataMessage::decode(&payload)? {
            MetadataMessage::Data { piece, data, .. } => assembler.insert(piece, data)?,
            MetadataMessage::Reject { piece } => return Err(MetadataFetchError::Rejected(piece)),
            MetadataMessage::Request { piece } => {
                // We don't serve metadata yet; politely reject.
                conn.send(&PeerMessage::Extended {
                    id: remote_ut_id,
                    payload: MetadataMessage::Reject { piece }.encode(),
                })
                .await?;
            }
        }
    }

    Ok(assembler.finish()?)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use bt_core::extension::METADATA_PIECE_SIZE;
    use bt_core::BencodeValue;
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn fetches_and_verifies_metadata_from_mock_peer() {
        // Info dictionary larger than 16 KiB so it spans two metadata pieces.
        let mut info = BTreeMap::new();
        info.insert(b"length".to_vec(), BencodeValue::Int(1));
        info.insert(b"name".to_vec(), BencodeValue::Bytes(b"book.epub".to_vec()));
        info.insert(b"piece length".to_vec(), BencodeValue::Int(16384));
        info.insert(
            b"pieces".to_vec(),
            BencodeValue::Bytes(vec![7u8; 20 * 1000]),
        );
        let info_bytes = BencodeValue::Dict(info).encode();
        let info_hash = InfoHash::from_info_bytes(&info_bytes);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let served = info_bytes.clone();

        let server = tokio::spawn(async move {
            const REMOTE_UT_ID: u8 = 3;
            let (stream, _) = listener.accept().await.unwrap();
            let mut conn = PeerConnection::accept(stream, info_hash, *b"-PC0001-METASEED0001")
                .await
                .unwrap();
            let hs = ExtendedHandshake {
                ut_metadata: Some(REMOTE_UT_ID),
                ut_pex: None,
                ut_holepunch: None,
                metadata_size: Some(served.len()),
                client: None,
                yourip: None,
            };
            conn.send(&PeerMessage::Extended {
                id: EXTENDED_HANDSHAKE_ID,
                payload: hs.encode(),
            })
            .await
            .unwrap();

            while let Ok(msg) = conn.recv().await {
                if let PeerMessage::Extended {
                    id: REMOTE_UT_ID,
                    payload,
                } = msg
                {
                    if let MetadataMessage::Request { piece } =
                        MetadataMessage::decode(&payload).unwrap()
                    {
                        let start = piece as usize * METADATA_PIECE_SIZE;
                        let end = (start + METADATA_PIECE_SIZE).min(served.len());
                        let reply = MetadataMessage::Data {
                            piece,
                            total_size: served.len(),
                            data: served[start..end].to_vec(),
                        };
                        conn.send(&PeerMessage::Extended {
                            id: LOCAL_UT_METADATA_ID,
                            payload: reply.encode(),
                        })
                        .await
                        .unwrap();
                    }
                }
            }
        });

        let fetched = fetch_metadata(addr, info_hash, *b"-PC0001-CLIENT000001")
            .await
            .unwrap();
        assert_eq!(fetched, info_bytes);
        let _ = server.await;
    }
}
