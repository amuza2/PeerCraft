//! BEP 5 & BEP 32 Mainline DHT (KRPC over dual-stack IPv4/IPv6 UDP) client for peer discovery
//! and routing-table maintenance.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bt_core::{normalize_socket_addr, BencodeValue, InfoHash};
use tokio::net::{lookup_host, UdpSocket};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{interval, timeout};

use crate::WireCounters;

const BOOTSTRAP_NODES: &[&str] = &[
    "router.bittorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "router.utorrent.com:6881",
];
const MAX_ROUTING_NODES: usize = 512;
const MAX_ANNOUNCE_NODES: usize = 8;
const COMPACT_NODE_LEN: usize = 26;
const COMPACT_NODE6_LEN: usize = 38;
const COMPACT_PEER_LEN: usize = 6;
const COMPACT_PEER6_LEN: usize = 18;

pub type NodeId = [u8; 20];

/// A Kademlia node that returned a valid opaque `token` in a `get_peers` response
/// and can therefore accept a BEP 5 / BEP 32 `announce_peer` query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DhtTokenNode {
    pub addr: SocketAddr,
    pub node_id: NodeId,
    pub token: Vec<u8>,
}

/// Output of an iterative BEP 5 / BEP 32 `get_peers` lookup: discovered peers plus the closest
/// responding nodes that provided valid announce tokens.
#[derive(Debug, Clone, Default)]
pub struct GetPeersResult {
    pub peers: Vec<SocketAddr>,
    pub token_nodes: Vec<DhtTokenNode>,
}

enum LookupReply {
    Peer(SocketAddr),
    Node(SocketAddr, NodeId),
    Token(SocketAddr, NodeId, Vec<u8>),
}

type PendingMap = Arc<Mutex<HashMap<Vec<u8>, mpsc::UnboundedSender<LookupReply>>>>;

/// Handle to a running BEP 5 / BEP 32 dual-stack Mainline DHT background worker.
#[derive(Clone)]
pub struct DhtClient {
    socket_v4: Option<Arc<UdpSocket>>,
    socket_v6: Option<Arc<UdpSocket>>,
    node_id: NodeId,
    nodes: Arc<Mutex<HashMap<SocketAddr, NodeId>>>,
    nodes_v6: Arc<Mutex<HashMap<SocketAddr, NodeId>>>,
    node_count: Arc<AtomicUsize>,
    seed_nodes_v4: Arc<Vec<SocketAddr>>,
    seed_nodes_v6: Arc<Vec<SocketAddr>>,
    tx_counter: Arc<AtomicU16>,
    pending_get_peers: PendingMap,
    wire_counters: Arc<WireCounters>,
    _bg_task: Arc<AbortOnDrop>,
}

struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn want_for_sockets(has_v4: bool, has_v6: bool) -> &'static [&'static str] {
    match (has_v4, has_v6) {
        (true, true) => &["n4", "n6"],
        (false, true) => &["n6"],
        _ => &[],
    }
}

impl DhtClient {
    /// Spawns a dual-stack BEP 5 / BEP 32 DHT node (`0.0.0.0:0` + optional `[::]:0`) and
    /// bootstraps against the standard public Mainline DHT routers.
    pub async fn spawn_public() -> io::Result<Self> {
        Self::spawn_public_with_seeds(Vec::new()).await
    }

    /// Spawns a dual-stack BEP 5 / BEP 32 DHT node (`0.0.0.0:0` + optional `IPV6_V6ONLY` `[::]:0`),
    /// immediately probing persisted `seed_nodes` alongside the public Mainline DHT routers.
    /// Gracefully degrades to IPv4-only if binding `[::]:0` fails.
    pub async fn spawn_public_with_seeds(seed_nodes: Vec<SocketAddr>) -> io::Result<Self> {
        let addrs: Vec<String> = BOOTSTRAP_NODES.iter().map(|s| (*s).to_owned()).collect();
        let sock_v4 = Arc::new(UdpSocket::bind("0.0.0.0:0").await?);
        let sock_v6 = crate::bind_udp_v6_only(0).ok().map(Arc::new);
        Self::from_sockets_with_bootstrap(Some(sock_v4), sock_v6, addrs, seed_nodes)
    }

    /// Spawns a BEP 5 / BEP 32 DHT node bound to `bind_addr` (IPv4 or IPv6) with explicit
    /// bootstrap addresses (useful for deterministic offline localhost tests).
    pub async fn spawn_with_bootstrap(
        bind_addr: &str,
        bootstrap_hosts: Vec<String>,
    ) -> io::Result<Self> {
        let sock = Arc::new(UdpSocket::bind(bind_addr).await?);
        let local = sock.local_addr()?;
        if local.is_ipv4() {
            Self::from_sockets_with_bootstrap(Some(sock), None, bootstrap_hosts, Vec::new())
        } else {
            Self::from_sockets_with_bootstrap(None, Some(sock), bootstrap_hosts, Vec::new())
        }
    }

    /// Spawns a BEP 5 / BEP 32 DHT node with explicit optional IPv4 and IPv6 bind addresses,
    /// bootstrap hosts, and seed nodes.
    pub async fn spawn_dual_stack_with_bootstrap(
        bind_v4: Option<&str>,
        bind_v6: Option<SocketAddrV6>,
        bootstrap_hosts: Vec<String>,
        seed_nodes: Vec<SocketAddr>,
    ) -> io::Result<Self> {
        let sock_v4 = match bind_v4 {
            Some(addr) => Some(Arc::new(UdpSocket::bind(addr).await?)),
            None => None,
        };
        let sock_v6 = match bind_v6 {
            Some(addr) => Some(Arc::new(crate::bind_udp_v6_addr(addr)?)),
            None => None,
        };
        Self::from_sockets_with_bootstrap(sock_v4, sock_v6, bootstrap_hosts, seed_nodes)
    }

    fn from_sockets_with_bootstrap(
        socket_v4: Option<Arc<UdpSocket>>,
        socket_v6: Option<Arc<UdpSocket>>,
        bootstrap_hosts: Vec<String>,
        seed_nodes: Vec<SocketAddr>,
    ) -> io::Result<Self> {
        if socket_v4.is_none() && socket_v6.is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "DHT requires at least one IPv4 or IPv6 UDP socket",
            ));
        }

        let has_v4 = socket_v4.is_some();
        let has_v6 = socket_v6.is_some();
        let want = want_for_sockets(has_v4, has_v6);

        let node_id = generate_node_id();
        let nodes: Arc<Mutex<HashMap<SocketAddr, NodeId>>> = Arc::new(Mutex::new(HashMap::new()));
        let nodes_v6: Arc<Mutex<HashMap<SocketAddr, NodeId>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let node_count = Arc::new(AtomicUsize::new(0));

        let mut seeds_v4 = Vec::new();
        let mut seeds_v6 = Vec::new();
        for raw_addr in seed_nodes {
            let addr = normalize_socket_addr(raw_addr);
            if addr.is_ipv4() && has_v4 && seeds_v4.len() < 64 && !seeds_v4.contains(&addr) {
                seeds_v4.push(addr);
            } else if addr.is_ipv6() && has_v6 && seeds_v6.len() < 64 && !seeds_v6.contains(&addr) {
                seeds_v6.push(addr);
            }
        }
        let seed_nodes_v4 = Arc::new(seeds_v4);
        let seed_nodes_v6 = Arc::new(seeds_v6);

        let tx_counter = Arc::new(AtomicU16::new(1));
        let pending_get_peers: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let wire_counters = Arc::new(WireCounters::new());

        let sock_v4_bg = socket_v4.clone();
        let sock_v6_bg = socket_v6.clone();
        let nodes_v4_bg = Arc::clone(&nodes);
        let nodes_v6_bg = Arc::clone(&nodes_v6);
        let count_bg = Arc::clone(&node_count);
        let seeds_v4_bg = Arc::clone(&seed_nodes_v4);
        let seeds_v6_bg = Arc::clone(&seed_nodes_v6);
        let tx_bg = Arc::clone(&tx_counter);
        let pending_bg = Arc::clone(&pending_get_peers);
        let wire_bg = Arc::clone(&wire_counters);

        let handle = tokio::spawn(async move {
            let mut queried_v4: HashSet<SocketAddr> = HashSet::new();
            let mut queried_v6: HashSet<SocketAddr> = HashSet::new();

            // Immediately probe persisted seed nodes (zero DNS latency) for both families.
            if let Some(ref s4) = sock_v4_bg {
                for &addr in seeds_v4_bg.iter() {
                    let tx_id = next_tx_id(&tx_bg);
                    let pkt = encode_find_node_with_want(&tx_id, &node_id, &node_id, want);
                    if let Ok(n) = s4.send_to(&pkt, addr).await {
                        wire_bg.record_tx(n as u64);
                    }
                }
            }
            if let Some(ref s6) = sock_v6_bg {
                for &addr in seeds_v6_bg.iter() {
                    let tx_id = next_tx_id(&tx_bg);
                    let pkt = encode_find_node_with_want(&tx_id, &node_id, &node_id, want);
                    if let Ok(n) = s6.send_to(&pkt, addr).await {
                        wire_bg.record_tx(n as u64);
                    }
                }
            }

            // Resolve and send initial find_node to bootstrap routers on each active address family.
            let mut bootstrap_v4 = Vec::new();
            let mut bootstrap_v6 = Vec::new();
            for host in &bootstrap_hosts {
                if let Ok(Ok(iter)) = timeout(Duration::from_secs(3), lookup_host(host)).await {
                    let mut got_v4 = false;
                    let mut got_v6 = false;
                    for raw in iter {
                        let addr = normalize_socket_addr(raw);
                        if addr.is_ipv4() && has_v4 && !got_v4 {
                            bootstrap_v4.push(addr);
                            got_v4 = true;
                        } else if addr.is_ipv6() && has_v6 && !got_v6 {
                            bootstrap_v6.push(addr);
                            got_v6 = true;
                        }
                        if (!has_v4 || got_v4) && (!has_v6 || got_v6) {
                            break;
                        }
                    }
                }
            }

            if let Some(ref s4) = sock_v4_bg {
                for &addr in &bootstrap_v4 {
                    let tx_id = next_tx_id(&tx_bg);
                    let pkt = encode_find_node_with_want(&tx_id, &node_id, &node_id, want);
                    if let Ok(n) = s4.send_to(&pkt, addr).await {
                        wire_bg.record_tx(n as u64);
                    }
                }
            }
            if let Some(ref s6) = sock_v6_bg {
                for &addr in &bootstrap_v6 {
                    let tx_id = next_tx_id(&tx_bg);
                    let pkt = encode_find_node_with_want(&tx_id, &node_id, &node_id, want);
                    if let Ok(n) = s6.send_to(&pkt, addr).await {
                        wire_bg.record_tx(n as u64);
                    }
                }
            }

            let mut recv_buf_v4 = vec![0u8; 4096];
            let mut recv_buf_v6 = vec![0u8; 4096];
            let mut expand_tick = interval(Duration::from_secs(3));
            expand_tick.tick().await; // consume immediate first tick

            loop {
                tokio::select! {
                    recv_res = async {
                        if let Some(ref s4) = sock_v4_bg {
                            s4.recv_from(&mut recv_buf_v4).await
                        } else {
                            std::future::pending().await
                        }
                    } => {
                        if let (Ok((n, src)), Some(ref s4)) = (recv_res, &sock_v4_bg) {
                            wire_bg.record_rx(n as u64);
                            handle_krpc_packet(
                                &recv_buf_v4[..n],
                                src,
                                &node_id,
                                s4,
                                has_v4,
                                has_v6,
                                &nodes_v4_bg,
                                &nodes_v6_bg,
                                &count_bg,
                                &pending_bg,
                                &wire_bg,
                            )
                            .await;
                        }
                    }
                    recv_res = async {
                        if let Some(ref s6) = sock_v6_bg {
                            s6.recv_from(&mut recv_buf_v6).await
                        } else {
                            std::future::pending().await
                        }
                    } => {
                        if let (Ok((n, src)), Some(ref s6)) = (recv_res, &sock_v6_bg) {
                            wire_bg.record_rx(n as u64);
                            handle_krpc_packet(
                                &recv_buf_v6[..n],
                                src,
                                &node_id,
                                s6,
                                has_v4,
                                has_v6,
                                &nodes_v4_bg,
                                &nodes_v6_bg,
                                &count_bg,
                                &pending_bg,
                                &wire_bg,
                            )
                            .await;
                        }
                    }
                    _ = expand_tick.tick() => {
                        if let Some(ref s4) = sock_v4_bg {
                            expand_family_table(
                                s4,
                                &node_id,
                                want,
                                &nodes_v4_bg,
                                &bootstrap_v4,
                                &mut queried_v4,
                                &tx_bg,
                                &wire_bg,
                            )
                            .await;
                        }
                        if let Some(ref s6) = sock_v6_bg {
                            expand_family_table(
                                s6,
                                &node_id,
                                want,
                                &nodes_v6_bg,
                                &bootstrap_v6,
                                &mut queried_v6,
                                &tx_bg,
                                &wire_bg,
                            )
                            .await;
                        }
                    }
                }
            }
        });

        Ok(Self {
            socket_v4,
            socket_v6,
            node_id,
            nodes,
            nodes_v6,
            node_count,
            seed_nodes_v4,
            seed_nodes_v6,
            tx_counter,
            pending_get_peers,
            wire_counters,
            _bg_task: Arc::new(AbortOnDrop(handle)),
        })
    }

    /// Returns `true` when the BEP 32 IPv6 DHT UDP socket is active alongside IPv4 (or standalone).
    pub fn has_ipv6(&self) -> bool {
        self.socket_v6.is_some()
    }

    /// Returns the local IPv4 DHT UDP socket address, if bound.
    pub fn local_addr_v4(&self) -> Option<SocketAddr> {
        self.socket_v4.as_ref().and_then(|s| s.local_addr().ok())
    }

    /// Returns the local IPv6 DHT UDP socket address, if bound.
    pub fn local_addr_v6(&self) -> Option<SocketAddr> {
        self.socket_v6.as_ref().and_then(|s| s.local_addr().ok())
    }

    /// Returns the total number of discovered nodes across IPv4 and IPv6 DHT routing tables.
    pub fn node_count(&self) -> usize {
        self.node_count.load(Ordering::Relaxed)
    }

    /// Returns `(ipv4_nodes, ipv6_nodes)` counts in the separate BEP 32 routing tables.
    pub fn routing_table_counts(&self) -> (usize, usize) {
        (
            lock_nodes(&self.nodes).len(),
            lock_nodes(&self.nodes_v6).len(),
        )
    }

    /// Drains and returns `(rx_bytes, tx_bytes)` of UDP DHT traffic since the last call.
    pub fn take_wire_bytes(&self) -> (u64, u64) {
        self.wire_counters.take()
    }

    /// Returns the number of persisted seed nodes provided at DHT startup.
    pub fn seed_node_count(&self) -> usize {
        self.seed_nodes_v4.len() + self.seed_nodes_v6.len()
    }

    /// Returns up to `max` known-good IPv4 and IPv6 node addresses from the DHT routing tables
    /// for persisting across restarts.
    pub fn sample_nodes(&self, max: usize) -> Vec<SocketAddr> {
        let v4: Vec<SocketAddr> = lock_nodes(&self.nodes).keys().copied().collect();
        let v6: Vec<SocketAddr> = lock_nodes(&self.nodes_v6).keys().copied().collect();
        let mut out = Vec::with_capacity(max.min(v4.len() + v6.len()));
        let mut i4 = v4.into_iter();
        let mut i6 = v6.into_iter();
        while out.len() < max {
            let a = i4.next();
            let b = i6.next();
            if a.is_none() && b.is_none() {
                break;
            }
            if let Some(addr) = a {
                out.push(addr);
            }
            if out.len() < max {
                if let Some(addr) = b {
                    out.push(addr);
                }
            }
        }
        out
    }

    /// Queries the DHT iteratively (`get_peers`) for `info_hash`, walking closer Kademlia
    /// nodes across both IPv4 and IPv6 routing tables.
    pub async fn get_peers(&self, info_hash: InfoHash) -> Vec<SocketAddr> {
        self.get_peers_with_tokens(info_hash).await.peers
    }

    /// Queries the DHT iteratively (`get_peers`) for `info_hash`, returning both discovered
    /// IPv4/IPv6 peers and closest responding nodes (per address family) that supplied valid
    /// BEP 5 / BEP 32 announce tokens.
    pub async fn get_peers_with_tokens(&self, info_hash: InfoHash) -> GetPeersResult {
        let ih = info_hash.as_bytes();
        let mut candidates: HashMap<SocketAddr, NodeId> = HashMap::new();

        if self.socket_v4.is_some() {
            seed_lookup_candidates(&self.nodes, &self.seed_nodes_v4, ih, &mut candidates);
        }
        if self.socket_v6.is_some() {
            seed_lookup_candidates(&self.nodes_v6, &self.seed_nodes_v6, ih, &mut candidates);
        }

        if candidates.is_empty() {
            return GetPeersResult::default();
        }

        let want = want_for_sockets(self.socket_v4.is_some(), self.socket_v6.is_some());
        let (tx, mut rx) = mpsc::unbounded_channel::<LookupReply>();
        let mut queried: HashSet<SocketAddr> = HashSet::new();
        let mut found: HashSet<SocketAddr> = HashSet::new();
        let mut token_map: HashMap<SocketAddr, (NodeId, Vec<u8>)> = HashMap::new();
        let mut sent_tx_ids: Vec<Vec<u8>> = Vec::with_capacity(64);

        for _round in 0..6 {
            let mut unqueried_v4: Vec<(SocketAddr, NodeId)> = Vec::new();
            let mut unqueried_v6: Vec<(SocketAddr, NodeId)> = Vec::new();
            for (&addr, &id) in &candidates {
                if queried.contains(&addr) {
                    continue;
                }
                if addr.is_ipv4() && self.socket_v4.is_some() {
                    unqueried_v4.push((addr, id));
                } else if addr.is_ipv6() && self.socket_v6.is_some() {
                    unqueried_v6.push((addr, id));
                }
            }
            if unqueried_v4.is_empty() && unqueried_v6.is_empty() {
                break;
            }
            unqueried_v4.sort_by_key(|(_, a)| xor_distance(a, ih));
            unqueried_v6.sort_by_key(|(_, a)| xor_distance(a, ih));

            let mut batch: Vec<SocketAddr> = Vec::with_capacity(16);
            batch.extend(unqueried_v4.into_iter().take(8).map(|(a, _)| a));
            batch.extend(unqueried_v6.into_iter().take(8).map(|(a, _)| a));

            for addr in batch {
                let target_sock = if addr.is_ipv4() {
                    self.socket_v4.as_ref()
                } else {
                    self.socket_v6.as_ref()
                };
                let Some(sock) = target_sock else {
                    continue;
                };
                queried.insert(addr);
                let tx_id = next_tx_id(&self.tx_counter);
                {
                    let mut pending = lock_pending(&self.pending_get_peers);
                    pending.insert(tx_id.clone(), tx.clone());
                }
                sent_tx_ids.push(tx_id.clone());
                let pkt = encode_get_peers_with_want(&tx_id, &self.node_id, ih, want);
                if let Ok(n) = sock.send_to(&pkt, addr).await {
                    self.wire_counters.record_tx(n as u64);
                }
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
                        LookupReply::Token(node_addr, node_id, token) => {
                            token_map.insert(node_addr, (node_id, token));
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

        let mut tokens_v4: Vec<DhtTokenNode> = Vec::new();
        let mut tokens_v6: Vec<DhtTokenNode> = Vec::new();
        for (addr, (node_id, token)) in token_map {
            let entry = DhtTokenNode {
                addr,
                node_id,
                token,
            };
            if addr.is_ipv4() {
                tokens_v4.push(entry);
            } else {
                tokens_v6.push(entry);
            }
        }
        tokens_v4.sort_by_key(|a| xor_distance(&a.node_id, ih));
        tokens_v4.truncate(MAX_ANNOUNCE_NODES);
        tokens_v6.sort_by_key(|a| xor_distance(&a.node_id, ih));
        tokens_v6.truncate(MAX_ANNOUNCE_NODES);

        let mut token_nodes = tokens_v4;
        token_nodes.extend(tokens_v6);

        GetPeersResult {
            peers: found.into_iter().collect(),
            token_nodes,
        }
    }

    /// Announces our listening `port` for `info_hash` to the given tokenized Kademlia nodes
    /// (BEP 5 / BEP 32 `announce_peer`).
    ///
    /// Per BEP 32, IPv4 `announce_peer` queries are ONLY sent over the IPv4 DHT socket and
    /// IPv6 `announce_peer` queries are ONLY sent over the IPv6 DHT socket.
    pub async fn announce_peer(
        &self,
        info_hash: InfoHash,
        port: u16,
        nodes: &[DhtTokenNode],
    ) -> usize {
        if port == 0 || nodes.is_empty() {
            return 0;
        }
        let ih = info_hash.as_bytes();
        let mut sent_v4 = 0usize;
        let mut sent_v6 = 0usize;
        for node in nodes {
            if node.token.is_empty() {
                continue;
            }
            let addr = normalize_socket_addr(node.addr);
            match addr {
                SocketAddr::V4(_) => {
                    if sent_v4 >= MAX_ANNOUNCE_NODES {
                        continue;
                    }
                    let Some(ref sock) = self.socket_v4 else {
                        continue;
                    };
                    let tx_id = next_tx_id(&self.tx_counter);
                    let pkt = encode_announce_peer(&tx_id, &self.node_id, ih, port, &node.token);
                    if let Ok(n) = sock.send_to(&pkt, addr).await {
                        self.wire_counters.record_tx(n as u64);
                        sent_v4 += 1;
                    }
                }
                SocketAddr::V6(_) => {
                    if sent_v6 >= MAX_ANNOUNCE_NODES {
                        continue;
                    }
                    let Some(ref sock) = self.socket_v6 else {
                        continue;
                    };
                    let tx_id = next_tx_id(&self.tx_counter);
                    let pkt = encode_announce_peer(&tx_id, &self.node_id, ih, port, &node.token);
                    if let Ok(n) = sock.send_to(&pkt, addr).await {
                        self.wire_counters.record_tx(n as u64);
                        sent_v6 += 1;
                    }
                }
            }
        }
        sent_v4 + sent_v6
    }
}

fn seed_lookup_candidates(
    table: &Arc<Mutex<HashMap<SocketAddr, NodeId>>>,
    seeds: &[SocketAddr],
    ih: &[u8; 20],
    candidates: &mut HashMap<SocketAddr, NodeId>,
) {
    let mut entries: Vec<(SocketAddr, NodeId)> = {
        let guard = lock_nodes(table);
        guard.iter().map(|(&a, &id)| (a, id)).collect()
    };
    entries.sort_by_key(|(_, id_a)| xor_distance(id_a, ih));
    let mut added = 0usize;
    for (addr, id) in entries.into_iter().take(24) {
        candidates.insert(addr, id);
        added += 1;
    }
    if added < 16 && !seeds.is_empty() {
        for &addr in seeds {
            if added >= 24 {
                break;
            }
            if let std::collections::hash_map::Entry::Vacant(e) = candidates.entry(addr) {
                e.insert([0u8; 20]);
                added += 1;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn expand_family_table(
    sock: &UdpSocket,
    node_id: &NodeId,
    want: &[&str],
    nodes: &Arc<Mutex<HashMap<SocketAddr, NodeId>>>,
    bootstrap_addrs: &[SocketAddr],
    queried: &mut HashSet<SocketAddr>,
    tx_counter: &AtomicU16,
    wire: &WireCounters,
) {
    let (current_len, targets): (usize, Vec<SocketAddr>) = {
        let guard = lock_nodes(nodes);
        let len = guard.len();
        let list = if len == 0 {
            bootstrap_addrs.to_vec()
        } else if len < 160 {
            guard
                .keys()
                .copied()
                .filter(|a| !queried.contains(a))
                .take(12)
                .collect()
        } else {
            Vec::new()
        };
        (len, list)
    };

    if targets.is_empty() && current_len == 0 {
        for &addr in bootstrap_addrs {
            let tx_id = next_tx_id(tx_counter);
            let pkt = encode_find_node_with_want(&tx_id, node_id, node_id, want);
            if let Ok(n) = sock.send_to(&pkt, addr).await {
                wire.record_tx(n as u64);
            }
        }
    } else {
        for addr in targets {
            queried.insert(addr);
            let tx_id = next_tx_id(tx_counter);
            let target = random_target_near(node_id, &tx_id);
            let pkt = encode_find_node_with_want(&tx_id, node_id, &target, want);
            if let Ok(n) = sock.send_to(&pkt, addr).await {
                wire.record_tx(n as u64);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_krpc_packet(
    data: &[u8],
    raw_src: SocketAddr,
    our_id: &NodeId,
    socket: &UdpSocket,
    has_v4: bool,
    has_v6: bool,
    nodes_v4: &Arc<Mutex<HashMap<SocketAddr, NodeId>>>,
    nodes_v6: &Arc<Mutex<HashMap<SocketAddr, NodeId>>>,
    node_count: &Arc<AtomicUsize>,
    pending: &PendingMap,
    wire_counters: &WireCounters,
) {
    let src = normalize_socket_addr(raw_src);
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
            // Respond to inbound ping queries on the same socket family so remote DHT peers keep us alive.
            let q = dict.get(b"q".as_slice()).and_then(BencodeValue::as_str);
            if q == Some("ping") {
                let resp = encode_ping_response(tx_id, our_id);
                if let Ok(n) = socket.send_to(&resp, raw_src).await {
                    wire_counters.record_tx(n as u64);
                }
            }
        }
        "r" => {
            let Some(r) = dict.get(b"r".as_slice()).and_then(BencodeValue::as_dict) else {
                return;
            };
            // Record the responder itself in the routing table matching its address family.
            let mut responder_id: Option<NodeId> = None;
            if let Some(id_bytes) = r.get(b"id".as_slice()).and_then(BencodeValue::as_bytes) {
                if id_bytes.len() == 20 {
                    let mut id = [0u8; 20];
                    id.copy_from_slice(id_bytes);
                    responder_id = Some(id);
                    insert_node_family(nodes_v4, nodes_v6, node_count, src, id, has_v4, has_v6);
                }
            }
            let lookup_tx = lock_pending(pending).get(tx_id).cloned();
            if let (Some(ref tx), Some(id), Some(token)) = (
                &lookup_tx,
                responder_id,
                r.get(b"token".as_slice()).and_then(BencodeValue::as_bytes),
            ) {
                if !token.is_empty() {
                    let _ = tx.send(LookupReply::Token(src, id, token.to_vec()));
                }
            }

            // Parse compact 26-byte `nodes` entries (20B id + 4B IPv4 + 2B port).
            if let Some(compact_nodes) = r.get(b"nodes".as_slice()).and_then(BencodeValue::as_bytes)
            {
                for (addr, id) in parse_compact_nodes_v4(compact_nodes) {
                    insert_node_family(nodes_v4, nodes_v6, node_count, addr, id, has_v4, has_v6);
                    if has_v4 {
                        if let Some(ref tx) = lookup_tx {
                            let _ = tx.send(LookupReply::Node(addr, id));
                        }
                    }
                }
            }

            // Parse BEP 32 compact 38-byte `nodes6` entries (20B id + 16B IPv6 + 2B port).
            if let Some(compact_nodes6) =
                r.get(b"nodes6".as_slice()).and_then(BencodeValue::as_bytes)
            {
                for (addr, id) in parse_compact_nodes_v6(compact_nodes6) {
                    insert_node_family(nodes_v4, nodes_v6, node_count, addr, id, has_v4, has_v6);
                    let can_query = (addr.is_ipv4() && has_v4) || (addr.is_ipv6() && has_v6);
                    if can_query {
                        if let Some(ref tx) = lookup_tx {
                            let _ = tx.send(LookupReply::Node(addr, id));
                        }
                    }
                }
            }

            // Parse compact 6-byte (IPv4) and 18-byte (IPv6) `values` peer list for `get_peers`.
            if let Some(values) = r.get(b"values".as_slice()).and_then(BencodeValue::as_list) {
                if let Some(tx) = lookup_tx {
                    for peer in parse_dht_peer_values(values) {
                        let _ = tx.send(LookupReply::Peer(peer));
                    }
                }
            }
        }
        _ => {}
    }
}

/// Parses 26-byte BEP 5 compact IPv4 `nodes` entries (20B node ID + 4B IPv4 + 2B port).
pub fn parse_compact_nodes_v4(bytes: &[u8]) -> Vec<(SocketAddr, NodeId)> {
    bytes
        .as_chunks::<COMPACT_NODE_LEN>()
        .0
        .iter()
        .filter_map(|chunk| {
            let mut id = [0u8; 20];
            id.copy_from_slice(&chunk[0..20]);
            let ip = Ipv4Addr::new(chunk[20], chunk[21], chunk[22], chunk[23]);
            let port = u16::from_be_bytes([chunk[24], chunk[25]]);
            if port != 0 && !ip.is_unspecified() && !ip.is_multicast() {
                Some((SocketAddr::V4(SocketAddrV4::new(ip, port)), id))
            } else {
                None
            }
        })
        .collect()
}

/// Parses 38-byte BEP 32 compact IPv6 `nodes6` entries (20B node ID + 16B IPv6 + 2B port).
pub fn parse_compact_nodes_v6(bytes: &[u8]) -> Vec<(SocketAddr, NodeId)> {
    bytes
        .as_chunks::<COMPACT_NODE6_LEN>()
        .0
        .iter()
        .filter_map(|chunk| {
            let mut id = [0u8; 20];
            id.copy_from_slice(&chunk[0..20]);
            let mut octets = [0u8; 16];
            octets.copy_from_slice(&chunk[20..36]);
            let ip = Ipv6Addr::from(octets);
            let port = u16::from_be_bytes([chunk[36], chunk[37]]);
            let normalized =
                normalize_socket_addr(SocketAddr::V6(SocketAddrV6::new(ip, port, 0, 0)));
            if normalized.port() != 0
                && !normalized.ip().is_unspecified()
                && !normalized.ip().is_multicast()
            {
                Some((normalized, id))
            } else {
                None
            }
        })
        .collect()
}

/// Parses 6-byte IPv4 and 18-byte IPv6 compact peer entries from a BEP 5 / BEP 32 `get_peers` `values` list.
pub fn parse_dht_peer_values(values: &[BencodeValue]) -> Vec<SocketAddr> {
    let mut out = Vec::new();
    for item in values {
        let Some(raw) = item.as_bytes() else {
            continue;
        };
        let candidate = match raw.len() {
            COMPACT_PEER_LEN => {
                let ip = Ipv4Addr::new(raw[0], raw[1], raw[2], raw[3]);
                let port = u16::from_be_bytes([raw[4], raw[5]]);
                Some(SocketAddr::V4(SocketAddrV4::new(ip, port)))
            }
            COMPACT_PEER6_LEN => {
                let mut octets = [0u8; 16];
                octets.copy_from_slice(&raw[0..16]);
                let ip = Ipv6Addr::from(octets);
                let port = u16::from_be_bytes([raw[16], raw[17]]);
                Some(normalize_socket_addr(SocketAddr::V6(SocketAddrV6::new(
                    ip, port, 0, 0,
                ))))
            }
            _ => None,
        };
        if let Some(addr) = candidate {
            if addr.port() != 0 && !addr.ip().is_unspecified() && !addr.ip().is_multicast() {
                out.push(addr);
            }
        }
    }
    out
}

fn insert_node_family(
    nodes_v4: &Arc<Mutex<HashMap<SocketAddr, NodeId>>>,
    nodes_v6: &Arc<Mutex<HashMap<SocketAddr, NodeId>>>,
    node_count: &Arc<AtomicUsize>,
    addr: SocketAddr,
    id: NodeId,
    has_v4: bool,
    has_v6: bool,
) {
    let inserted = match addr {
        SocketAddr::V4(_) if has_v4 => {
            let mut guard = lock_nodes(nodes_v4);
            if guard.len() < MAX_ROUTING_NODES || guard.contains_key(&addr) {
                guard.insert(addr, id);
                true
            } else {
                false
            }
        }
        SocketAddr::V6(_) if has_v6 => {
            let mut guard = lock_nodes(nodes_v6);
            if guard.len() < MAX_ROUTING_NODES || guard.contains_key(&addr) {
                guard.insert(addr, id);
                true
            } else {
                false
            }
        }
        _ => false,
    };
    if inserted {
        let total = lock_nodes(nodes_v4).len() + lock_nodes(nodes_v6).len();
        node_count.store(total, Ordering::Relaxed);
    }
}

/// Encodes a BEP 5 / BEP 32 KRPC `find_node` query with an optional `"want"` list (e.g. `["n4", "n6"]`).
pub fn encode_find_node_with_want(
    tx_id: &[u8],
    node_id: &NodeId,
    target: &NodeId,
    want: &[&str],
) -> Vec<u8> {
    let mut a = BTreeMap::new();
    a.insert(b"id".to_vec(), BencodeValue::Bytes(node_id.to_vec()));
    a.insert(b"target".to_vec(), BencodeValue::Bytes(target.to_vec()));
    if !want.is_empty() {
        a.insert(
            b"want".to_vec(),
            BencodeValue::List(
                want.iter()
                    .map(|w| BencodeValue::Bytes(w.as_bytes().to_vec()))
                    .collect(),
            ),
        );
    }

    let mut root = BTreeMap::new();
    root.insert(b"a".to_vec(), BencodeValue::Dict(a));
    root.insert(b"q".to_vec(), BencodeValue::Bytes(b"find_node".to_vec()));
    root.insert(b"t".to_vec(), BencodeValue::Bytes(tx_id.to_vec()));
    root.insert(b"y".to_vec(), BencodeValue::Bytes(b"q".to_vec()));
    BencodeValue::Dict(root).encode()
}

/// Encodes a BEP 5 / BEP 32 KRPC `get_peers` query with an optional `"want"` list (e.g. `["n4", "n6"]`).
pub fn encode_get_peers_with_want(
    tx_id: &[u8],
    node_id: &NodeId,
    info_hash: &[u8; 20],
    want: &[&str],
) -> Vec<u8> {
    let mut a = BTreeMap::new();
    a.insert(b"id".to_vec(), BencodeValue::Bytes(node_id.to_vec()));
    a.insert(
        b"info_hash".to_vec(),
        BencodeValue::Bytes(info_hash.to_vec()),
    );
    if !want.is_empty() {
        a.insert(
            b"want".to_vec(),
            BencodeValue::List(
                want.iter()
                    .map(|w| BencodeValue::Bytes(w.as_bytes().to_vec()))
                    .collect(),
            ),
        );
    }

    let mut root = BTreeMap::new();
    root.insert(b"a".to_vec(), BencodeValue::Dict(a));
    root.insert(b"q".to_vec(), BencodeValue::Bytes(b"get_peers".to_vec()));
    root.insert(b"t".to_vec(), BencodeValue::Bytes(tx_id.to_vec()));
    root.insert(b"y".to_vec(), BencodeValue::Bytes(b"q".to_vec()));
    BencodeValue::Dict(root).encode()
}

/// Encodes a BEP 5 / BEP 32 KRPC `announce_peer` query with `implied_port = 0`.
pub fn encode_announce_peer(
    tx_id: &[u8],
    node_id: &NodeId,
    info_hash: &[u8; 20],
    port: u16,
    token: &[u8],
) -> Vec<u8> {
    let mut a = BTreeMap::new();
    a.insert(b"id".to_vec(), BencodeValue::Bytes(node_id.to_vec()));
    a.insert(b"implied_port".to_vec(), BencodeValue::Int(0));
    a.insert(
        b"info_hash".to_vec(),
        BencodeValue::Bytes(info_hash.to_vec()),
    );
    a.insert(b"port".to_vec(), BencodeValue::Int(i64::from(port)));
    a.insert(b"token".to_vec(), BencodeValue::Bytes(token.to_vec()));

    let mut root = BTreeMap::new();
    root.insert(b"a".to_vec(), BencodeValue::Dict(a));
    root.insert(
        b"q".to_vec(),
        BencodeValue::Bytes(b"announce_peer".to_vec()),
    );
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

        // Fill the IPv4 routing table to its 512-node cap (with Node A as closest).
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

    #[tokio::test]
    async fn announce_peer_encoding_and_token_capture() {
        let node_id = [0x11; 20];
        let target_hash = InfoHash::new([0x22; 20]);
        let token = b"opaque-token-42";
        let raw = encode_announce_peer(b"ap", &node_id, target_hash.as_bytes(), 51413, token);
        let decoded = bt_core::bencode::decode(&raw).unwrap();
        let root = decoded.as_dict().unwrap();
        assert_eq!(
            root.get(b"y".as_slice()).and_then(BencodeValue::as_str),
            Some("q")
        );
        assert_eq!(
            root.get(b"q".as_slice()).and_then(BencodeValue::as_str),
            Some("announce_peer")
        );
        assert_eq!(
            root.get(b"t".as_slice()).and_then(BencodeValue::as_bytes),
            Some(b"ap".as_slice())
        );
        let a = root
            .get(b"a".as_slice())
            .and_then(BencodeValue::as_dict)
            .unwrap();
        assert_eq!(
            a.get(b"id".as_slice()).and_then(BencodeValue::as_bytes),
            Some(node_id.as_slice())
        );
        assert_eq!(
            a.get(b"info_hash".as_slice())
                .and_then(BencodeValue::as_bytes),
            Some(target_hash.as_bytes().as_slice())
        );
        assert_eq!(
            a.get(b"port".as_slice()).and_then(BencodeValue::as_int),
            Some(51413)
        );
        assert_eq!(
            a.get(b"implied_port".as_slice())
                .and_then(BencodeValue::as_int),
            Some(0)
        );
        assert_eq!(
            a.get(b"token".as_slice()).and_then(BencodeValue::as_bytes),
            Some(token.as_slice())
        );

        // End-to-end token capture from get_peers -> announce_peer over loopback UDP.
        let mock_node = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock_node.local_addr().unwrap();
        let (ann_tx, mut ann_rx) = mpsc::unbounded_channel::<(Vec<u8>, u16, Vec<u8>)>();

        let mock_task = tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            loop {
                let Ok((n, src)) = mock_node.recv_from(&mut buf).await else {
                    break;
                };
                let Ok(val) = bt_core::bencode::decode(&buf[..n]) else {
                    continue;
                };
                let Some(dict) = val.as_dict() else {
                    continue;
                };
                let q = dict
                    .get(b"q".as_slice())
                    .and_then(BencodeValue::as_str)
                    .unwrap_or("");
                let t = dict
                    .get(b"t".as_slice())
                    .and_then(BencodeValue::as_bytes)
                    .unwrap_or(b"t0")
                    .to_vec();
                match q {
                    "find_node" => {
                        let mut r = BTreeMap::new();
                        r.insert(b"id".to_vec(), BencodeValue::Bytes(vec![0x23; 20]));
                        r.insert(b"nodes".to_vec(), BencodeValue::Bytes(Vec::new()));
                        let mut resp = BTreeMap::new();
                        resp.insert(b"r".to_vec(), BencodeValue::Dict(r));
                        resp.insert(b"t".to_vec(), BencodeValue::Bytes(t));
                        resp.insert(b"y".to_vec(), BencodeValue::Bytes(b"r".to_vec()));
                        let _ = mock_node
                            .send_to(&BencodeValue::Dict(resp).encode(), src)
                            .await;
                    }
                    "get_peers" => {
                        let mut r = BTreeMap::new();
                        r.insert(b"id".to_vec(), BencodeValue::Bytes(vec![0x23; 20]));
                        r.insert(b"token".to_vec(), BencodeValue::Bytes(token.to_vec()));
                        r.insert(b"nodes".to_vec(), BencodeValue::Bytes(Vec::new()));
                        let mut resp = BTreeMap::new();
                        resp.insert(b"r".to_vec(), BencodeValue::Dict(r));
                        resp.insert(b"t".to_vec(), BencodeValue::Bytes(t));
                        resp.insert(b"y".to_vec(), BencodeValue::Bytes(b"r".to_vec()));
                        let _ = mock_node
                            .send_to(&BencodeValue::Dict(resp).encode(), src)
                            .await;
                    }
                    "announce_peer" => {
                        if let Some(a) = dict.get(b"a".as_slice()).and_then(BencodeValue::as_dict) {
                            let ih = a
                                .get(b"info_hash".as_slice())
                                .and_then(BencodeValue::as_bytes)
                                .unwrap_or(&[])
                                .to_vec();
                            let port = a
                                .get(b"port".as_slice())
                                .and_then(BencodeValue::as_int)
                                .unwrap_or(0) as u16;
                            let tok = a
                                .get(b"token".as_slice())
                                .and_then(BencodeValue::as_bytes)
                                .unwrap_or(&[])
                                .to_vec();
                            let _ = ann_tx.send((ih, port, tok));
                        }
                    }
                    _ => {}
                }
            }
        });

        let dht = DhtClient::spawn_with_bootstrap("127.0.0.1:0", vec![mock_addr.to_string()])
            .await
            .unwrap();
        for _ in 0..40 {
            if dht.node_count() >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(dht.node_count() >= 1);

        let res = dht.get_peers_with_tokens(target_hash).await;
        assert_eq!(res.token_nodes.len(), 1);
        assert_eq!(res.token_nodes[0].token, token);

        let sent = dht
            .announce_peer(target_hash, 51413, &res.token_nodes)
            .await;
        assert_eq!(sent, 1);

        let (got_ih, got_port, got_tok) = timeout(Duration::from_secs(2), ann_rx.recv())
            .await
            .expect("mock DHT node should receive announce_peer")
            .unwrap();
        assert_eq!(got_ih, target_hash.as_bytes());
        assert_eq!(got_port, 51413);
        assert_eq!(got_tok, token);

        mock_task.abort();
    }

    #[test]
    fn bep32_want_nodes6_and_18byte_values_encode_and_parse() {
        let nid = [0x42; 20];
        let ih = [0x77; 20];

        // `want: ["n4", "n6"]` in both find_node and get_peers.
        for raw in [
            encode_find_node_with_want(b"fn", &nid, &ih, &["n4", "n6"]),
            encode_get_peers_with_want(b"gp", &nid, &ih, &["n4", "n6"]),
        ] {
            let val = bt_core::bencode::decode(&raw).unwrap();
            let a = val
                .as_dict()
                .unwrap()
                .get(b"a".as_slice())
                .unwrap()
                .as_dict()
                .unwrap();
            let want_list: Vec<&str> = a
                .get(b"want".as_slice())
                .unwrap()
                .as_list()
                .unwrap()
                .iter()
                .filter_map(BencodeValue::as_str)
                .collect();
            assert_eq!(want_list, vec!["n4", "n6"]);
        }

        // 38-byte `nodes6` parsing (native IPv6 + IPv4-mapped normalized + invalid filtered).
        let v6_ip = Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0x10);
        let mapped_ip = Ipv4Addr::new(198, 51, 100, 9).to_ipv6_mapped();
        let mut nodes6 = Vec::new();
        nodes6.extend_from_slice(&[0xAA; 20]);
        nodes6.extend_from_slice(&v6_ip.octets());
        nodes6.extend_from_slice(&6881u16.to_be_bytes());
        nodes6.extend_from_slice(&[0xBB; 20]);
        nodes6.extend_from_slice(&mapped_ip.octets());
        nodes6.extend_from_slice(&51413u16.to_be_bytes());
        // Unspecified IPv6 should be skipped.
        nodes6.extend_from_slice(&[0xCC; 20]);
        nodes6.extend_from_slice(&Ipv6Addr::UNSPECIFIED.octets());
        nodes6.extend_from_slice(&6881u16.to_be_bytes());

        let parsed_nodes = parse_compact_nodes_v6(&nodes6);
        assert_eq!(
            parsed_nodes,
            vec![
                (
                    SocketAddr::V6(SocketAddrV6::new(v6_ip, 6881, 0, 0)),
                    [0xAA; 20]
                ),
                (
                    SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 9), 51413)),
                    [0xBB; 20]
                ),
            ]
        );

        // `values` containing both 6-byte IPv4 and 18-byte IPv6 peer entries.
        let mut v4_val = Vec::with_capacity(6);
        v4_val.extend_from_slice(&[203, 0, 113, 5]);
        v4_val.extend_from_slice(&6881u16.to_be_bytes());

        let mut v6_val = Vec::with_capacity(18);
        v6_val.extend_from_slice(&v6_ip.octets());
        v6_val.extend_from_slice(&51413u16.to_be_bytes());

        let mut mapped_val = Vec::with_capacity(18);
        mapped_val.extend_from_slice(&mapped_ip.octets());
        mapped_val.extend_from_slice(&6889u16.to_be_bytes());

        let values = vec![
            BencodeValue::Bytes(v4_val),
            BencodeValue::Bytes(v6_val),
            BencodeValue::Bytes(mapped_val),
            BencodeValue::Bytes(vec![0u8; 18]), // unspecified -> filtered
        ];
        let peers = parse_dht_peer_values(&values);
        assert_eq!(
            peers,
            vec![
                SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, 5), 6881)),
                SocketAddr::V6(SocketAddrV6::new(v6_ip, 51413, 0, 0)),
                SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 9), 6889)),
            ]
        );
    }

    #[tokio::test]
    async fn bep32_dual_stack_dht_discovers_ipv4_and_ipv6_peers_and_isolates_announce_peer() {
        let mock_v6 = match crate::bind_udp_v6_addr(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0))
        {
            Ok(sock) => sock,
            Err(_) => return, // Skip cleanly on IPv4-only hosts
        };
        let mock_v4 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let v4_router_addr = mock_v4.local_addr().unwrap();
        let v6_router_addr = mock_v6.local_addr().unwrap();

        let target_hash = InfoHash::new([0x99; 20]);
        let expected_v4_peer = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 41004));
        let expected_v6_peer = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 41006, 0, 0));

        let (v4_events_tx, mut v4_events_rx) =
            mpsc::unbounded_channel::<(String, SocketAddr, Vec<String>)>();
        let (v6_events_tx, mut v6_events_rx) =
            mpsc::unbounded_channel::<(String, SocketAddr, Vec<String>)>();

        let v4_task = tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            loop {
                let Ok((n, src)) = mock_v4.recv_from(&mut buf).await else {
                    break;
                };
                let val = bt_core::bencode::decode(&buf[..n]).unwrap();
                let dict = val.as_dict().unwrap();
                let q = dict
                    .get(b"q".as_slice())
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .to_owned();
                let t = dict
                    .get(b"t".as_slice())
                    .unwrap()
                    .as_bytes()
                    .unwrap()
                    .to_vec();
                let want: Vec<String> = dict
                    .get(b"a".as_slice())
                    .and_then(BencodeValue::as_dict)
                    .and_then(|a| a.get(b"want".as_slice()))
                    .and_then(BencodeValue::as_list)
                    .map(|l| {
                        l.iter()
                            .filter_map(BencodeValue::as_str)
                            .map(str::to_owned)
                            .collect()
                    })
                    .unwrap_or_default();
                let _ = v4_events_tx.send((q.clone(), src, want));
                let mut r = BTreeMap::new();
                r.insert(b"id".to_vec(), BencodeValue::Bytes(vec![0x44; 20]));
                if q == "get_peers" {
                    r.insert(b"token".to_vec(), BencodeValue::Bytes(b"tok-v4".to_vec()));
                    let mut p4 = Vec::with_capacity(6);
                    p4.extend_from_slice(&[127, 0, 0, 1]);
                    p4.extend_from_slice(&41004u16.to_be_bytes());
                    r.insert(
                        b"values".to_vec(),
                        BencodeValue::List(vec![BencodeValue::Bytes(p4)]),
                    );
                }
                if q != "announce_peer" {
                    let mut resp = BTreeMap::new();
                    resp.insert(b"r".to_vec(), BencodeValue::Dict(r));
                    resp.insert(b"t".to_vec(), BencodeValue::Bytes(t));
                    resp.insert(b"y".to_vec(), BencodeValue::Bytes(b"r".to_vec()));
                    let _ = mock_v4
                        .send_to(&BencodeValue::Dict(resp).encode(), src)
                        .await;
                }
            }
        });

        let v6_task = tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            loop {
                let Ok((n, src)) = mock_v6.recv_from(&mut buf).await else {
                    break;
                };
                let val = bt_core::bencode::decode(&buf[..n]).unwrap();
                let dict = val.as_dict().unwrap();
                let q = dict
                    .get(b"q".as_slice())
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .to_owned();
                let t = dict
                    .get(b"t".as_slice())
                    .unwrap()
                    .as_bytes()
                    .unwrap()
                    .to_vec();
                let want: Vec<String> = dict
                    .get(b"a".as_slice())
                    .and_then(BencodeValue::as_dict)
                    .and_then(|a| a.get(b"want".as_slice()))
                    .and_then(BencodeValue::as_list)
                    .map(|l| {
                        l.iter()
                            .filter_map(BencodeValue::as_str)
                            .map(str::to_owned)
                            .collect()
                    })
                    .unwrap_or_default();
                let _ = v6_events_tx.send((q.clone(), src, want));
                let mut r = BTreeMap::new();
                r.insert(b"id".to_vec(), BencodeValue::Bytes(vec![0x66; 20]));
                if q == "get_peers" {
                    r.insert(b"token".to_vec(), BencodeValue::Bytes(b"tok-v6".to_vec()));
                    let mut p6 = Vec::with_capacity(18);
                    p6.extend_from_slice(&Ipv6Addr::LOCALHOST.octets());
                    p6.extend_from_slice(&41006u16.to_be_bytes());
                    r.insert(
                        b"values".to_vec(),
                        BencodeValue::List(vec![BencodeValue::Bytes(p6)]),
                    );
                }
                if q != "announce_peer" {
                    let mut resp = BTreeMap::new();
                    resp.insert(b"r".to_vec(), BencodeValue::Dict(r));
                    resp.insert(b"t".to_vec(), BencodeValue::Bytes(t));
                    resp.insert(b"y".to_vec(), BencodeValue::Bytes(b"r".to_vec()));
                    let _ = mock_v6
                        .send_to(&BencodeValue::Dict(resp).encode(), src)
                        .await;
                }
            }
        });

        let dht = DhtClient::spawn_dual_stack_with_bootstrap(
            Some("127.0.0.1:0"),
            Some(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0)),
            Vec::new(),
            vec![v4_router_addr, v6_router_addr],
        )
        .await
        .unwrap();
        assert!(dht.has_ipv6());

        // Wait until both separate IPv4 and IPv6 routing tables are populated.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while dht.routing_table_counts() != (1, 1) && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(dht.routing_table_counts(), (1, 1));

        // Both routers must have received `find_node` with `want: ["n4", "n6"]`.
        let (q4, src4, want4) = timeout(Duration::from_secs(2), v4_events_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(q4, "find_node");
        assert!(src4.is_ipv4());
        assert_eq!(want4, vec!["n4", "n6"]);

        let (q6, src6, want6) = timeout(Duration::from_secs(2), v6_events_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(q6, "find_node");
        assert!(src6.is_ipv6());
        assert_eq!(want6, vec!["n4", "n6"]);

        // Dual-stack `get_peers_with_tokens` finds both IPv4 & IPv6 peers and tokens.
        let res = dht.get_peers_with_tokens(target_hash).await;
        assert!(
            res.peers.contains(&expected_v4_peer),
            "peers={:?}",
            res.peers
        );
        assert!(
            res.peers.contains(&expected_v6_peer),
            "peers={:?}",
            res.peers
        );
        assert_eq!(res.token_nodes.len(), 2);

        // `announce_peer` sends IPv4 token ONLY over IPv4 socket and IPv6 token ONLY over IPv6 socket.
        let sent = dht
            .announce_peer(target_hash, 51413, &res.token_nodes)
            .await;
        assert_eq!(sent, 2);

        let mut saw_v4_ann = false;
        let mut saw_v6_ann = false;
        timeout(Duration::from_secs(2), async {
            while !saw_v4_ann {
                if let Some((q, src, _)) = v4_events_rx.recv().await {
                    if q == "announce_peer" {
                        assert!(src.is_ipv4());
                        saw_v4_ann = true;
                    }
                }
            }
            while !saw_v6_ann {
                if let Some((q, src, _)) = v6_events_rx.recv().await {
                    if q == "announce_peer" {
                        assert!(src.is_ipv6());
                        saw_v6_ann = true;
                    }
                }
            }
        })
        .await
        .expect("both IPv4 and IPv6 DHT routers must receive family-matched announce_peer");

        v4_task.abort();
        v6_task.abort();
    }
}
