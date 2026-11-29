//! BEP 5 Mainline DHT (KRPC over UDP) client for peer discovery and routing-table maintenance.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bt_core::{BencodeValue, InfoHash};
use tokio::net::{lookup_host, UdpSocket};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{interval, timeout};

const BOOTSTRAP_NODES: &[&str] = &[
    "router.bittorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "router.utorrent.com:6881",
];
const MAX_ROUTING_NODES: usize = 512;
const COMPACT_NODE_LEN: usize = 26;
const COMPACT_PEER_LEN: usize = 6;

type NodeId = [u8; 20];

enum LookupReply {
    Peer(SocketAddr),
    Node(SocketAddr, NodeId),
}

type PendingMap = Arc<Mutex<HashMap<Vec<u8>, mpsc::UnboundedSender<LookupReply>>>>;

/// Handle to a running BEP 5 Mainline DHT background worker.
#[derive(Clone)]
pub struct DhtClient {
    socket: Arc<UdpSocket>,
    node_id: NodeId,
    nodes: Arc<Mutex<HashMap<SocketAddr, NodeId>>>,
    node_count: Arc<AtomicUsize>,
    tx_counter: Arc<AtomicU16>,
    pending_get_peers: PendingMap,
    _bg_task: Arc<AbortOnDrop>,
}

struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl DhtClient {
    /// Spawns a BEP 5 DHT node bound to `0.0.0.0:0` and bootstraps against the standard
    /// public Mainline DHT routers.
    pub async fn spawn_public() -> std::io::Result<Self> {
        let addrs: Vec<String> = BOOTSTRAP_NODES.iter().map(|s| (*s).to_owned()).collect();
        Self::spawn_with_bootstrap("0.0.0.0:0", addrs).await
    }

    /// Spawns a BEP 5 DHT node bound to `bind_addr` with explicit bootstrap addresses
    /// (useful for deterministic offline localhost tests).
    pub async fn spawn_with_bootstrap(
        bind_addr: &str,
        bootstrap_hosts: Vec<String>,
    ) -> std::io::Result<Self> {
        let socket = Arc::new(UdpSocket::bind(bind_addr).await?);
        let node_id = generate_node_id();
        let nodes: Arc<Mutex<HashMap<SocketAddr, NodeId>>> = Arc::new(Mutex::new(HashMap::new()));
        let node_count = Arc::new(AtomicUsize::new(0));
        let tx_counter = Arc::new(AtomicU16::new(1));
        let pending_get_peers: PendingMap = Arc::new(Mutex::new(HashMap::new()));

        let sock_bg = Arc::clone(&socket);
        let nodes_bg = Arc::clone(&nodes);
        let count_bg = Arc::clone(&node_count);
        let tx_bg = Arc::clone(&tx_counter);
        let pending_bg = Arc::clone(&pending_get_peers);

        let handle = tokio::spawn(async move {
            let mut queried: HashSet<SocketAddr> = HashSet::new();

            // Resolve and send initial find_node to bootstrap routers.
            let mut bootstrap_addrs = Vec::new();
            for host in &bootstrap_hosts {
                if let Ok(Ok(iter)) = timeout(Duration::from_secs(3), lookup_host(host)).await {
                    for addr in iter {
                        if addr.is_ipv4() {
                            bootstrap_addrs.push(addr);
                            break;
                        }
                    }
                }
            }

            for &addr in &bootstrap_addrs {
                let tx_id = next_tx_id(&tx_bg);
                let pkt = encode_find_node(&tx_id, &node_id, &node_id);
                let _ = sock_bg.send_to(&pkt, addr).await;
            }

            let mut recv_buf = vec![0u8; 4096];
            let mut expand_tick = interval(Duration::from_secs(3));
            expand_tick.tick().await; // consume immediate first tick

            loop {
                tokio::select! {
                    recv_res = sock_bg.recv_from(&mut recv_buf) => {
                        if let Ok((n, src)) = recv_res {
                            handle_krpc_packet(
                                &recv_buf[..n],
                                src,
                                &node_id,
                                &sock_bg,
                                &nodes_bg,
                                &count_bg,
                                &pending_bg,
                            )
                            .await;
                        }
                    }
                    _ = expand_tick.tick() => {
                        let current_len = count_bg.load(Ordering::Relaxed);
                        let targets: Vec<SocketAddr> = {
                            let guard = lock_nodes(&nodes_bg);
                            if guard.is_empty() {
                                bootstrap_addrs.clone()
                            } else if current_len < 160 {
                                guard
                                    .keys()
                                    .copied()
                                    .filter(|a| !queried.contains(a))
                                    .take(12)
                                    .collect()
                            } else {
                                Vec::new()
                            }
                        };

                        if targets.is_empty() && current_len == 0 {
                            for &addr in &bootstrap_addrs {
                                let tx_id = next_tx_id(&tx_bg);
                                let pkt = encode_find_node(&tx_id, &node_id, &node_id);
                                let _ = sock_bg.send_to(&pkt, addr).await;
                            }
                        } else {
                            for addr in targets {
                                queried.insert(addr);
                                let tx_id = next_tx_id(&tx_bg);
                                let target = random_target_near(&node_id, &tx_id);
                                let pkt = encode_find_node(&tx_id, &node_id, &target);
                                let _ = sock_bg.send_to(&pkt, addr).await;
                            }
                        }
                    }
                }
            }
        });

        Ok(Self {
            socket,
            node_id,
            nodes,
            node_count,
            tx_counter,
            pending_get_peers,
            _bg_task: Arc::new(AbortOnDrop(handle)),
        })
    }

    /// Returns the number of discovered nodes currently in the DHT routing table.
    pub fn node_count(&self) -> usize {
        self.node_count.load(Ordering::Relaxed)
    }

    /// Queries the DHT iteratively (`get_peers`) for `info_hash`, walking closer Kademlia
    /// nodes across up to 6 rounds (~10 concurrent queries per round) even when the global
    /// routing table is full at `MAX_ROUTING_NODES`.
    pub async fn get_peers(&self, info_hash: InfoHash) -> Vec<SocketAddr> {
        let mut candidates: HashMap<SocketAddr, NodeId> = {
            let guard = lock_nodes(&self.nodes);
            let mut entries: Vec<(SocketAddr, NodeId)> =
                guard.iter().map(|(&a, &id)| (a, id)).collect();
            let ih = info_hash.as_bytes();
            entries.sort_by(|(_, id_a), (_, id_b)| {
                xor_distance(id_a, ih).cmp(&xor_distance(id_b, ih))
            });
            entries.into_iter().take(24).collect()
        };

        if candidates.is_empty() {
            return Vec::new();
        }

        let (tx, mut rx) = mpsc::unbounded_channel::<LookupReply>();
        let mut queried: HashSet<SocketAddr> = HashSet::new();
        let mut found: HashSet<SocketAddr> = HashSet::new();
        let mut sent_tx_ids: Vec<Vec<u8>> = Vec::with_capacity(64);
        let ih = info_hash.as_bytes();

        for _round in 0..6 {
            let mut unqueried: Vec<(SocketAddr, NodeId)> = candidates
                .iter()
                .filter(|(a, _)| !queried.contains(a))
                .map(|(&a, &id)| (a, id))
                .collect();
            if unqueried.is_empty() {
                break;
            }
            unqueried.sort_by(|(_, id_a), (_, id_b)| {
                xor_distance(id_a, ih).cmp(&xor_distance(id_b, ih))
            });

            let batch: Vec<SocketAddr> = unqueried.into_iter().take(10).map(|(a, _)| a).collect();
            for addr in batch {
                queried.insert(addr);
                let tx_id = next_tx_id(&self.tx_counter);
                {
                    let mut pending = lock_pending(&self.pending_get_peers);
                    pending.insert(tx_id.clone(), tx.clone());
                }
                sent_tx_ids.push(tx_id.clone());
                let pkt = encode_get_peers(&tx_id, &self.node_id, ih);
                let _ = self.socket.send_to(&pkt, addr).await;
            }

            let _ = timeout(Duration::from_millis(900), async {
                while let Some(reply) = rx.recv().await {
                    match reply {
                        LookupReply::Peer(peer) => {
                            found.insert(peer);
                            if found.len() >= 40 {
                                break;
                            }
                        }
                        LookupReply::Node(node_addr, node_id) => {
                            candidates.entry(node_addr).or_insert(node_id);
                        }
                    }
                }
            })
            .await;

            if found.len() >= 40 {
                break;
            }
        }
        drop(tx);

        {
            let mut pending = lock_pending(&self.pending_get_peers);
            for id in sent_tx_ids {
                pending.remove(&id);
            }
        }

        found.into_iter().collect()
    }
}

async fn handle_krpc_packet(
    data: &[u8],
    src: SocketAddr,
    our_id: &NodeId,
    socket: &UdpSocket,
    nodes: &Arc<Mutex<HashMap<SocketAddr, NodeId>>>,
    node_count: &Arc<AtomicUsize>,
    pending: &PendingMap,
) {
    let Ok(val) = bt_core::bencode::decode(data) else {
        return;
    };
    let Some(dict) = val.as_dict() else {
        return;
    };
    let Some(y) = dict.get(b"y".as_slice()).and_then(BencodeValue::as_str) else {
        return;
    };
    let Some(tx_id) = dict.get(b"t".as_slice()).and_then(BencodeValue::as_bytes) else {
        return;
    };

    match y {
        "q" => {
            // Respond to inbound ping queries so remote DHT peers keep us in their routing table.
            let q = dict.get(b"q".as_slice()).and_then(BencodeValue::as_str);
            if q == Some("ping") {
                let resp = encode_ping_response(tx_id, our_id);
                let _ = socket.send_to(&resp, src).await;
            }
        }
        "r" => {
            let Some(r) = dict.get(b"r".as_slice()).and_then(BencodeValue::as_dict) else {
                return;
            };
            // Record the responder itself if it provided a valid 20-byte node ID.
            if let Some(id_bytes) = r.get(b"id".as_slice()).and_then(BencodeValue::as_bytes) {
                if id_bytes.len() == 20 {
                    let mut id = [0u8; 20];
                    id.copy_from_slice(id_bytes);
                    insert_node(nodes, node_count, src, id);
                }
            }
            let lookup_tx = lock_pending(pending).get(tx_id).cloned();
            // Parse compact 26-byte `nodes` entries (20B id + 4B IPv4 + 2B port).
            if let Some(compact_nodes) = r.get(b"nodes".as_slice()).and_then(BencodeValue::as_bytes)
            {
                for chunk in compact_nodes.as_chunks::<COMPACT_NODE_LEN>().0 {
                    let mut id = [0u8; 20];
                    id.copy_from_slice(&chunk[0..20]);
                    let ip = Ipv4Addr::new(chunk[20], chunk[21], chunk[22], chunk[23]);
                    let port = u16::from_be_bytes([chunk[24], chunk[25]]);
                    if port != 0 && !ip.is_unspecified() {
                        let addr = SocketAddr::V4(SocketAddrV4::new(ip, port));
                        insert_node(nodes, node_count, addr, id);
                        if let Some(ref tx) = lookup_tx {
                            let _ = tx.send(LookupReply::Node(addr, id));
                        }
                    }
                }
            }
            // Parse compact 6-byte `values` peer list for matching `get_peers` transaction.
            if let Some(values) = r.get(b"values".as_slice()).and_then(BencodeValue::as_list) {
                if let Some(tx) = lookup_tx {
                    for item in values {
                        if let Some(raw) = item.as_bytes() {
                            if raw.len() == COMPACT_PEER_LEN {
                                let ip = Ipv4Addr::new(raw[0], raw[1], raw[2], raw[3]);
                                let port = u16::from_be_bytes([raw[4], raw[5]]);
                                if port != 0 && !ip.is_unspecified() {
                                    let _ = tx.send(LookupReply::Peer(SocketAddr::V4(
                                        SocketAddrV4::new(ip, port),
                                    )));
                                }
                            }
                        }
                    }
                }
            }
        }
        _ => {}
    }
}

fn insert_node(
    nodes: &Arc<Mutex<HashMap<SocketAddr, NodeId>>>,
    node_count: &Arc<AtomicUsize>,
    addr: SocketAddr,
    id: NodeId,
) {
    let mut guard = lock_nodes(nodes);
    if guard.len() < MAX_ROUTING_NODES || guard.contains_key(&addr) {
        guard.insert(addr, id);
        node_count.store(guard.len(), Ordering::Relaxed);
    }
}

fn encode_find_node(tx_id: &[u8], node_id: &NodeId, target: &NodeId) -> Vec<u8> {
    let mut a = BTreeMap::new();
    a.insert(b"id".to_vec(), BencodeValue::Bytes(node_id.to_vec()));
    a.insert(b"target".to_vec(), BencodeValue::Bytes(target.to_vec()));

    let mut root = BTreeMap::new();
    root.insert(b"a".to_vec(), BencodeValue::Dict(a));
    root.insert(b"q".to_vec(), BencodeValue::Bytes(b"find_node".to_vec()));
    root.insert(b"t".to_vec(), BencodeValue::Bytes(tx_id.to_vec()));
    root.insert(b"y".to_vec(), BencodeValue::Bytes(b"q".to_vec()));
    BencodeValue::Dict(root).encode()
}

fn encode_get_peers(tx_id: &[u8], node_id: &NodeId, info_hash: &[u8; 20]) -> Vec<u8> {
    let mut a = BTreeMap::new();
    a.insert(b"id".to_vec(), BencodeValue::Bytes(node_id.to_vec()));
    a.insert(
        b"info_hash".to_vec(),
        BencodeValue::Bytes(info_hash.to_vec()),
    );

    let mut root = BTreeMap::new();
    root.insert(b"a".to_vec(), BencodeValue::Dict(a));
    root.insert(b"q".to_vec(), BencodeValue::Bytes(b"get_peers".to_vec()));
    root.insert(b"t".to_vec(), BencodeValue::Bytes(tx_id.to_vec()));
    root.insert(b"y".to_vec(), BencodeValue::Bytes(b"q".to_vec()));
    BencodeValue::Dict(root).encode()
}

fn encode_ping_response(tx_id: &[u8], node_id: &NodeId) -> Vec<u8> {
    let mut r = BTreeMap::new();
    r.insert(b"id".to_vec(), BencodeValue::Bytes(node_id.to_vec()));

    let mut root = BTreeMap::new();
    root.insert(b"r".to_vec(), BencodeValue::Dict(r));
    root.insert(b"t".to_vec(), BencodeValue::Bytes(tx_id.to_vec()));
    root.insert(b"y".to_vec(), BencodeValue::Bytes(b"r".to_vec()));
    BencodeValue::Dict(root).encode()
}

fn next_tx_id(counter: &AtomicU16) -> Vec<u8> {
    counter
        .fetch_add(1, Ordering::Relaxed)
        .to_be_bytes()
        .to_vec()
}

fn generate_node_id() -> NodeId {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(42);
    bt_core::sha1(&nanos.to_be_bytes())
}

fn random_target_near(base: &NodeId, salt: &[u8]) -> NodeId {
    let mut seed = Vec::with_capacity(22);
    seed.extend_from_slice(base);
    seed.extend_from_slice(salt);
    bt_core::sha1(&seed)
}

fn xor_distance(a: &[u8; 20], b: &[u8; 20]) -> [u8; 20] {
    let mut out = [0u8; 20];
    for i in 0..20 {
        out[i] = a[i] ^ b[i];
    }
    out
}

fn lock_nodes(
    nodes: &Mutex<HashMap<SocketAddr, NodeId>>,
) -> std::sync::MutexGuard<'_, HashMap<SocketAddr, NodeId>> {
    nodes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn lock_pending(
    pending: &PendingMap,
) -> std::sync::MutexGuard<'_, HashMap<Vec<u8>, mpsc::UnboundedSender<LookupReply>>> {
    pending
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dht_bootstraps_populates_routing_table_and_finds_peers_locally() {
        let mock_router = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let router_addr = mock_router.local_addr().unwrap();
        let expected_peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 51413));

        let router_task = tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            for _ in 0..4 {
                let Ok((n, src)) = mock_router.recv_from(&mut buf).await else {
                    break;
                };
                let val = bt_core::bencode::decode(&buf[..n]).unwrap();
                let dict = val.as_dict().unwrap();
                let q = dict.get(b"q".as_slice()).unwrap().as_str().unwrap();
                let t = dict.get(b"t".as_slice()).unwrap().as_bytes().unwrap();

                let mut r = BTreeMap::new();
                r.insert(b"id".to_vec(), BencodeValue::Bytes(vec![0x11; 20]));
                if q == "find_node" {
                    let mut compact_nodes = Vec::new();
                    for port in [6881u16, 6882, 6883] {
                        compact_nodes.extend_from_slice(&[port as u8; 20]);
                        compact_nodes.extend_from_slice(&[127, 0, 0, 1]);
                        compact_nodes.extend_from_slice(&port.to_be_bytes());
                    }
                    r.insert(b"nodes".to_vec(), BencodeValue::Bytes(compact_nodes));
                } else if q == "get_peers" {
                    let mut compact_peer = Vec::with_capacity(6);
                    compact_peer.extend_from_slice(&[127, 0, 0, 1]);
                    compact_peer.extend_from_slice(&51413u16.to_be_bytes());
                    r.insert(
                        b"values".to_vec(),
                        BencodeValue::List(vec![BencodeValue::Bytes(compact_peer)]),
                    );
                }

                let mut resp = BTreeMap::new();
                resp.insert(b"r".to_vec(), BencodeValue::Dict(r));
                resp.insert(b"t".to_vec(), BencodeValue::Bytes(t.to_vec()));
                resp.insert(b"y".to_vec(), BencodeValue::Bytes(b"r".to_vec()));
                let _ = mock_router
                    .send_to(&BencodeValue::Dict(resp).encode(), src)
                    .await;
            }
        });

        let dht = DhtClient::spawn_with_bootstrap("127.0.0.1:0", vec![router_addr.to_string()])
            .await
            .unwrap();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while dht.node_count() < 4 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            dht.node_count() >= 4,
            "expected routing table to contain router + 3 nodes, got {}",
            dht.node_count()
        );

        let peers = dht.get_peers(InfoHash::new([0xAB; 20])).await;
        assert!(
            peers.contains(&expected_peer),
            "expected {expected_peer} in {peers:?}"
        );

        router_task.abort();
    }

    #[tokio::test]
    async fn dht_iterative_get_peers_walks_closer_nodes_even_when_routing_table_full() {
        let target_hash = InfoHash::new([0xED; 20]);
        let expected_peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 51499));

        // Node B (close to target_hash) holds the actual peer in `values`.
        let node_b = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let node_b_addr = node_b.local_addr().unwrap();
        let node_b_task = tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            if let Ok((n, src)) = node_b.recv_from(&mut buf).await {
                let val = bt_core::bencode::decode(&buf[..n]).unwrap();
                let t = val
                    .as_dict()
                    .unwrap()
                    .get(b"t".as_slice())
                    .unwrap()
                    .as_bytes()
                    .unwrap();
                let mut compact_peer = Vec::with_capacity(6);
                compact_peer.extend_from_slice(&[127, 0, 0, 1]);
                compact_peer.extend_from_slice(&51499u16.to_be_bytes());
                let mut r = BTreeMap::new();
                r.insert(b"id".to_vec(), BencodeValue::Bytes(vec![0xEC; 20]));
                r.insert(
                    b"values".to_vec(),
                    BencodeValue::List(vec![BencodeValue::Bytes(compact_peer)]),
                );
                let mut resp = BTreeMap::new();
                resp.insert(b"r".to_vec(), BencodeValue::Dict(r));
                resp.insert(b"t".to_vec(), BencodeValue::Bytes(t.to_vec()));
                resp.insert(b"y".to_vec(), BencodeValue::Bytes(b"r".to_vec()));
                let _ = node_b
                    .send_to(&BencodeValue::Dict(resp).encode(), src)
                    .await;
            }
        });

        // Node A (farther from target_hash) only returns Node B in `nodes`.
        let node_a = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let node_a_addr = node_a.local_addr().unwrap();
        let SocketAddr::V4(node_b_v4) = node_b_addr else {
            panic!("expected ipv4");
        };
        let node_a_task = tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            for _ in 0..3 {
                let Ok((n, src)) = node_a.recv_from(&mut buf).await else {
                    break;
                };
                let val = bt_core::bencode::decode(&buf[..n]).unwrap();
                let t = val
                    .as_dict()
                    .unwrap()
                    .get(b"t".as_slice())
                    .unwrap()
                    .as_bytes()
                    .unwrap();
                let mut compact_nodes = Vec::with_capacity(26);
                compact_nodes.extend_from_slice(&[0xEC; 20]); // very close to 0xED
                compact_nodes.extend_from_slice(&node_b_v4.ip().octets());
                compact_nodes.extend_from_slice(&node_b_v4.port().to_be_bytes());
                let mut r = BTreeMap::new();
                r.insert(b"id".to_vec(), BencodeValue::Bytes(vec![0xEA; 20]));
                r.insert(b"nodes".to_vec(), BencodeValue::Bytes(compact_nodes));
                let mut resp = BTreeMap::new();
                resp.insert(b"r".to_vec(), BencodeValue::Dict(r));
                resp.insert(b"t".to_vec(), BencodeValue::Bytes(t.to_vec()));
                resp.insert(b"y".to_vec(), BencodeValue::Bytes(b"r".to_vec()));
                let _ = node_a
                    .send_to(&BencodeValue::Dict(resp).encode(), src)
                    .await;
            }
        });

        let dht = DhtClient::spawn_with_bootstrap("127.0.0.1:0", Vec::new())
            .await
            .unwrap();

        // Fill the global routing table to its 512-node cap (with Node A as closest).
        {
            let mut guard = lock_nodes(&dht.nodes);
            guard.insert(node_a_addr, [0xEA; 20]);
            for i in 1..MAX_ROUTING_NODES {
                let addr = SocketAddr::V4(SocketAddrV4::new(
                    Ipv4Addr::new(10, 0, (i / 250) as u8, (i % 250 + 1) as u8),
                    6881,
                ));
                guard.insert(addr, [0x01; 20]);
            }
            dht.node_count.store(guard.len(), Ordering::Relaxed);
        }
        assert_eq!(dht.node_count(), MAX_ROUTING_NODES);

        let peers = dht.get_peers(target_hash).await;
        assert!(
            peers.contains(&expected_peer),
            "iterative get_peers must walk Node A -> Node B even at 512 nodes; got {peers:?}"
        );

        node_a_task.abort();
        node_b_task.abort();
    }
}
