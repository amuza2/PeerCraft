//! UPnP IGD (`igd-next`) and NAT-PMP (RFC 6886) TCP + UDP port mapping for inbound
//! seeding and BEP 29 uTP / BEP 55 hole-punching.

use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;

use igd_next::aio::tokio::search_gateway;
use igd_next::{PortMappingProtocol, SearchOptions};
use tokio::net::UdpSocket;
use tokio::time::timeout;

/// RFC 6886 NAT-PMP protocol version byte.
pub const NAT_PMP_VERSION: u8 = 0;
/// RFC 6886 NAT-PMP opcode: request external IPv4 address.
pub const NAT_PMP_OP_EXTERNAL_IP: u8 = 0;
/// RFC 6886 NAT-PMP opcode: map UDP port.
pub const NAT_PMP_OP_MAP_UDP: u8 = 1;
/// RFC 6886 NAT-PMP opcode: map TCP port.
pub const NAT_PMP_OP_MAP_TCP: u8 = 2;
/// Default lease duration (1 hour) for UPnP IGD and NAT-PMP port mappings.
pub const PORT_MAP_LEASE_SECS: u32 = 3600;

/// Protocols and descriptions registered via UPnP IGD (`AddPortMapping` / `RemovePortMapping`).
pub const UPNP_MAPPING_SPECS: [(PortMappingProtocol, &str); 2] = [
    (PortMappingProtocol::TCP, "PeerCraft BitTorrent"),
    (PortMappingProtocol::UDP, "PeerCraft BitTorrent (uTP)"),
];

/// Result of a successful UPnP or NAT-PMP external port mapping (TCP and/or UDP).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappedPort {
    pub protocol: &'static str,
    pub external_ip: IpAddr,
    pub external_port: u16,
    pub local_port: u16,
    pub tcp_external_port: Option<u16>,
    pub udp_external_port: Option<u16>,
    pub nat_pmp_gateway: Option<SocketAddrV4>,
}

impl MappedPort {
    /// Formats a concise human-readable summary of all mapped external protocols.
    pub fn summary(&self) -> String {
        match (self.tcp_external_port, self.udp_external_port) {
            (Some(tcp), Some(udp)) => format!(
                "mapped external {} TCP {}:{} & UDP {}:{} -> local :{}",
                self.protocol, self.external_ip, tcp, self.external_ip, udp, self.local_port
            ),
            (Some(tcp), None) => format!(
                "mapped external {} TCP {}:{} -> local :{}",
                self.protocol, self.external_ip, tcp, self.local_port
            ),
            (None, Some(udp)) => format!(
                "mapped external {} UDP {}:{} -> local :{}",
                self.protocol, self.external_ip, udp, self.local_port
            ),
            (None, None) => format!(
                "mapped external {} {}:{} -> local :{}",
                self.protocol, self.external_ip, self.external_port, self.local_port
            ),
        }
    }

    /// Formats a concise summary when releasing this mapping.
    pub fn release_summary(&self) -> String {
        match (self.tcp_external_port, self.udp_external_port) {
            (Some(tcp), Some(udp)) => format!(
                "released {} mappings TCP :{tcp} & UDP :{udp} (local :{})",
                self.protocol, self.local_port
            ),
            (Some(tcp), None) => format!(
                "released {} mapping TCP :{tcp} (local :{})",
                self.protocol, self.local_port
            ),
            (None, Some(udp)) => format!(
                "released {} mapping UDP :{udp} (local :{})",
                self.protocol, self.local_port
            ),
            (None, None) => format!(
                "released {} mapping :{} (local :{})",
                self.protocol, self.external_port, self.local_port
            ),
        }
    }
}

/// Builds a 12-byte RFC 6886 NAT-PMP mapping (or unmapping when `lifetime_secs == 0`) request.
pub fn build_nat_pmp_map_request(
    opcode: u8,
    internal_port: u16,
    external_port: u16,
    lifetime_secs: u32,
) -> [u8; 12] {
    let mut req = [0u8; 12];
    req[0] = NAT_PMP_VERSION;
    req[1] = opcode;
    req[4..6].copy_from_slice(&internal_port.to_be_bytes());
    req[6..8].copy_from_slice(&external_port.to_be_bytes());
    req[8..12].copy_from_slice(&lifetime_secs.to_be_bytes());
    req
}

/// Validates and parses a 16-byte RFC 6886 NAT-PMP mapping response.
/// Returns `(internal_port, mapped_external_port, lifetime_secs)`.
pub fn parse_nat_pmp_map_response(
    resp: &[u8],
    expected_req_opcode: u8,
) -> Result<(u16, u16, u32), String> {
    if resp.len() < 16 {
        return Err(format!(
            "truncated NAT-PMP map response ({} bytes)",
            resp.len()
        ));
    }
    let expected_resp_opcode = expected_req_opcode.saturating_add(128);
    if resp[0] != NAT_PMP_VERSION || resp[1] != expected_resp_opcode {
        return Err(format!(
            "invalid NAT-PMP map response header (ver={}, op={}, expected op={})",
            resp[0], resp[1], expected_resp_opcode
        ));
    }
    let result_code = u16::from_be_bytes([resp[2], resp[3]]);
    if result_code != 0 {
        return Err(format!("NAT-PMP gateway returned error code {result_code}"));
    }
    let internal_port = u16::from_be_bytes([resp[8], resp[9]]);
    let external_port = u16::from_be_bytes([resp[10], resp[11]]);
    let lifetime = u32::from_be_bytes([resp[12], resp[13], resp[14], resp[15]]);
    Ok((internal_port, external_port, lifetime))
}

/// Attempts UPnP IGD and/or NAT-PMP TCP + UDP port mapping for `local_port`.
/// Returns `Ok(MappedPort)` on the first protocol that succeeds, or a human-readable
/// diagnostic message suitable for the Logger tab.
pub async fn map_inbound_port(
    local_port: u16,
    enable_upnp: bool,
    enable_nat_pmp: bool,
) -> Result<MappedPort, String> {
    if !enable_upnp && !enable_nat_pmp {
        return Err("UPnP and NAT-PMP are both disabled in Preferences".to_owned());
    }

    let mut errors = Vec::new();

    if enable_upnp {
        match map_via_upnp(local_port).await {
            Ok(mapped) => return Ok(mapped),
            Err(err) => errors.push(format!("UPnP: {err}")),
        }
    }

    if enable_nat_pmp {
        match map_via_nat_pmp(local_port).await {
            Ok(mapped) => return Ok(mapped),
            Err(err) => errors.push(format!("NAT-PMP: {err}")),
        }
    }

    Err(errors.join("; "))
}

/// Releases previously established TCP and UDP external port mappings on UPnP IGD or NAT-PMP.
pub async fn unmap_inbound_port(mapped: &MappedPort) -> Result<(), String> {
    match mapped.protocol {
        "UPnP" => unmap_via_upnp(mapped).await,
        "NAT-PMP" => {
            let Some(gw_addr) = mapped.nat_pmp_gateway else {
                return Err("missing NAT-PMP gateway address for unmapping".to_owned());
            };
            unmap_via_nat_pmp_at(
                gw_addr,
                mapped.local_port,
                mapped.tcp_external_port.is_some(),
                mapped.udp_external_port.is_some(),
            )
            .await
        }
        other => Err(format!("unknown port-mapping protocol: {other}")),
    }
}

async fn map_via_upnp(local_port: u16) -> Result<MappedPort, String> {
    let local_ip = detect_local_ipv4()
        .await
        .ok_or("could not determine local LAN IP")?;
    let opts = SearchOptions {
        timeout: Some(Duration::from_secs(3)),
        ..SearchOptions::default()
    };
    let gateway = search_gateway(opts)
        .await
        .map_err(|e| format!("gateway search failed: {e}"))?;

    let local_addr = SocketAddr::V4(SocketAddrV4::new(local_ip, local_port));
    let mut tcp_external_port = None;
    let mut udp_external_port = None;
    let mut errs = Vec::new();

    for (proto, desc) in UPNP_MAPPING_SPECS {
        match gateway
            .add_port(proto, local_port, local_addr, PORT_MAP_LEASE_SECS, desc)
            .await
        {
            Ok(()) => match proto {
                PortMappingProtocol::TCP => tcp_external_port = Some(local_port),
                PortMappingProtocol::UDP => udp_external_port = Some(local_port),
            },
            Err(e) => errs.push(format!("{proto:?} add_port failed: {e}")),
        }
    }

    if tcp_external_port.is_none() && udp_external_port.is_none() {
        return Err(errs.join("; "));
    }

    let ext_ip = gateway
        .get_external_ip()
        .await
        .map_err(|e| format!("get_external_ip failed: {e}"))?;

    Ok(MappedPort {
        protocol: "UPnP",
        external_ip: ext_ip,
        external_port: tcp_external_port
            .or(udp_external_port)
            .unwrap_or(local_port),
        local_port,
        tcp_external_port,
        udp_external_port,
        nat_pmp_gateway: None,
    })
}

async fn unmap_via_upnp(mapped: &MappedPort) -> Result<(), String> {
    let opts = SearchOptions {
        timeout: Some(Duration::from_secs(2)),
        ..SearchOptions::default()
    };
    let gateway = search_gateway(opts)
        .await
        .map_err(|e| format!("UPnP gateway search failed: {e}"))?;

    let mut errs = Vec::new();
    if let Some(port) = mapped.tcp_external_port {
        if let Err(e) = gateway.remove_port(PortMappingProtocol::TCP, port).await {
            errs.push(format!("TCP remove_port failed: {e}"));
        }
    }
    if let Some(port) = mapped.udp_external_port {
        if let Err(e) = gateway.remove_port(PortMappingProtocol::UDP, port).await {
            errs.push(format!("UDP remove_port failed: {e}"));
        }
    }
    if errs.is_empty() {
        Ok(())
    } else {
        Err(errs.join("; "))
    }
}

/// Lightweight RFC 6886 NAT-PMP TCP + UDP mapping request against the local `/24` `.1` gateway.
async fn map_via_nat_pmp(local_port: u16) -> Result<MappedPort, String> {
    let local_ip = detect_local_ipv4()
        .await
        .ok_or("could not determine local LAN IP")?;
    let octets = local_ip.octets();
    let gw_ip = Ipv4Addr::new(octets[0], octets[1], octets[2], 1);
    let gw_addr = SocketAddrV4::new(gw_ip, 5351);
    map_via_nat_pmp_at(gw_addr, local_port).await
}

/// Sends RFC 6886 NAT-PMP external-IP, TCP (opcode `2`), and UDP (opcode `1`) mapping requests
/// to an explicit NAT-PMP gateway address.
pub async fn map_via_nat_pmp_at(
    gw_addr: SocketAddrV4,
    local_port: u16,
) -> Result<MappedPort, String> {
    let sock = UdpSocket::bind("0.0.0.0:0")
        .await
        .map_err(|e| format!("udp bind failed: {e}"))?;
    sock.connect(gw_addr)
        .await
        .map_err(|e| format!("udp connect failed: {e}"))?;

    // 1. Request external IPv4 address (version=0, opcode=0)
    let _ = timeout(
        Duration::from_secs(2),
        sock.send(&[NAT_PMP_VERSION, NAT_PMP_OP_EXTERNAL_IP]),
    )
    .await
    .map_err(|_| "gateway timed out".to_owned())?
    .map_err(|e| e.to_string())?;
    let mut ip_resp = [0u8; 12];
    let n = timeout(Duration::from_secs(2), sock.recv(&mut ip_resp))
        .await
        .map_err(|_| "no NAT-PMP response from gateway".to_owned())?
        .map_err(|e| e.to_string())?;
    if n < 12 || ip_resp[0] != NAT_PMP_VERSION || ip_resp[1] != 128 {
        return Err("invalid NAT-PMP external-IP response".to_owned());
    }
    let ip_res_code = u16::from_be_bytes([ip_resp[2], ip_resp[3]]);
    if ip_res_code != 0 {
        return Err(format!(
            "NAT-PMP external-IP request returned error code {ip_res_code}"
        ));
    }
    let ext_ip = Ipv4Addr::new(ip_resp[8], ip_resp[9], ip_resp[10], ip_resp[11]);

    // 2. Request both TCP (opcode=2) and UDP (opcode=1) port mappings.
    let mut errs = Vec::new();
    let tcp_external_port = match send_nat_pmp_map(
        &sock,
        NAT_PMP_OP_MAP_TCP,
        local_port,
        local_port,
        PORT_MAP_LEASE_SECS,
    )
    .await
    {
        Ok((_, ext_port, _)) => Some(ext_port),
        Err(err) => {
            errs.push(format!("TCP: {err}"));
            None
        }
    };
    let udp_external_port = match send_nat_pmp_map(
        &sock,
        NAT_PMP_OP_MAP_UDP,
        local_port,
        local_port,
        PORT_MAP_LEASE_SECS,
    )
    .await
    {
        Ok((_, ext_port, _)) => Some(ext_port),
        Err(err) => {
            errs.push(format!("UDP: {err}"));
            None
        }
    };

    if tcp_external_port.is_none() && udp_external_port.is_none() {
        return Err(errs.join("; "));
    }

    Ok(MappedPort {
        protocol: "NAT-PMP",
        external_ip: IpAddr::V4(ext_ip),
        external_port: tcp_external_port
            .or(udp_external_port)
            .unwrap_or(local_port),
        local_port,
        tcp_external_port,
        udp_external_port,
        nat_pmp_gateway: Some(gw_addr),
    })
}

/// Releases RFC 6886 NAT-PMP TCP and/or UDP mappings by sending `external_port = 0` and `lifetime = 0`.
pub async fn unmap_via_nat_pmp_at(
    gw_addr: SocketAddrV4,
    local_port: u16,
    unmap_tcp: bool,
    unmap_udp: bool,
) -> Result<(), String> {
    if !unmap_tcp && !unmap_udp {
        return Ok(());
    }
    let sock = UdpSocket::bind("0.0.0.0:0")
        .await
        .map_err(|e| format!("udp bind failed: {e}"))?;
    sock.connect(gw_addr)
        .await
        .map_err(|e| format!("udp connect failed: {e}"))?;

    let mut errs = Vec::new();
    if unmap_tcp {
        if let Err(err) = send_nat_pmp_map(&sock, NAT_PMP_OP_MAP_TCP, local_port, 0, 0).await {
            errs.push(format!("TCP unmap: {err}"));
        }
    }
    if unmap_udp {
        if let Err(err) = send_nat_pmp_map(&sock, NAT_PMP_OP_MAP_UDP, local_port, 0, 0).await {
            errs.push(format!("UDP unmap: {err}"));
        }
    }
    if errs.is_empty() {
        Ok(())
    } else {
        Err(errs.join("; "))
    }
}

async fn send_nat_pmp_map(
    sock: &UdpSocket,
    opcode: u8,
    internal_port: u16,
    external_port: u16,
    lifetime_secs: u32,
) -> Result<(u16, u16, u32), String> {
    let req = build_nat_pmp_map_request(opcode, internal_port, external_port, lifetime_secs);
    let _ = timeout(Duration::from_secs(2), sock.send(&req))
        .await
        .map_err(|_| "map request timed out".to_owned())?
        .map_err(|e| e.to_string())?;
    let mut resp = [0u8; 16];
    let n = timeout(Duration::from_secs(2), sock.recv(&mut resp))
        .await
        .map_err(|_| "map response timed out".to_owned())?
        .map_err(|e| e.to_string())?;
    parse_nat_pmp_map_response(&resp[..n], opcode)
}

async fn detect_local_ipv4() -> Option<Ipv4Addr> {
    let sock = UdpSocket::bind("0.0.0.0:0").await.ok()?;
    sock.connect("8.8.8.8:80").await.ok()?;
    match sock.local_addr().ok()?.ip() {
        IpAddr::V4(v4) => Some(v4),
        IpAddr::V6(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;

    #[test]
    fn upnp_specs_and_nat_pmp_packets_cover_both_tcp_and_udp() {
        // UPnP specs must include both TCP and UDP.
        assert!(UPNP_MAPPING_SPECS
            .iter()
            .any(|(proto, _)| *proto == PortMappingProtocol::TCP));
        assert!(UPNP_MAPPING_SPECS
            .iter()
            .any(|(proto, _)| *proto == PortMappingProtocol::UDP));

        // NAT-PMP TCP map request (opcode 2) & UDP map request (opcode 1)
        let tcp_req = build_nat_pmp_map_request(NAT_PMP_OP_MAP_TCP, 51413, 51413, 3600);
        assert_eq!(tcp_req[0], NAT_PMP_VERSION);
        assert_eq!(tcp_req[1], NAT_PMP_OP_MAP_TCP);
        assert_eq!(u16::from_be_bytes([tcp_req[4], tcp_req[5]]), 51413);
        assert_eq!(u16::from_be_bytes([tcp_req[6], tcp_req[7]]), 51413);
        assert_eq!(
            u32::from_be_bytes([tcp_req[8], tcp_req[9], tcp_req[10], tcp_req[11]]),
            3600
        );

        let udp_unmap = build_nat_pmp_map_request(NAT_PMP_OP_MAP_UDP, 51413, 0, 0);
        assert_eq!(udp_unmap[0], NAT_PMP_VERSION);
        assert_eq!(udp_unmap[1], NAT_PMP_OP_MAP_UDP);
        assert_eq!(u16::from_be_bytes([udp_unmap[4], udp_unmap[5]]), 51413);
        assert_eq!(u16::from_be_bytes([udp_unmap[6], udp_unmap[7]]), 0);
        assert_eq!(
            u32::from_be_bytes([udp_unmap[8], udp_unmap[9], udp_unmap[10], udp_unmap[11]]),
            0
        );

        // Response parser validates opcode + 128 and rejects mismatched opcodes / errors.
        let mut udp_resp = [0u8; 16];
        udp_resp[0] = 0;
        udp_resp[1] = 128 + NAT_PMP_OP_MAP_UDP;
        udp_resp[8..10].copy_from_slice(&51413u16.to_be_bytes());
        udp_resp[10..12].copy_from_slice(&51414u16.to_be_bytes());
        udp_resp[12..16].copy_from_slice(&3600u32.to_be_bytes());
        assert_eq!(
            parse_nat_pmp_map_response(&udp_resp, NAT_PMP_OP_MAP_UDP).unwrap(),
            (51413, 51414, 3600)
        );
        assert!(parse_nat_pmp_map_response(&udp_resp, NAT_PMP_OP_MAP_TCP).is_err());
    }

    #[tokio::test]
    async fn nat_pmp_dispatches_tcp_and_udp_map_and_unmap_requests() {
        let gw_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let gw_addr = match gw_sock.local_addr().unwrap() {
            SocketAddr::V4(v4) => v4,
            SocketAddr::V6(_) => unreachable!(),
        };

        type NatPmpCall = (u8, u16, u16, u32);
        let recorded: Arc<Mutex<Vec<NatPmpCall>>> = Arc::new(Mutex::new(Vec::new()));
        let recorded_srv = Arc::clone(&recorded);

        // Mock RFC 6886 NAT-PMP gateway handling 5 requests:
        // 1) external IP, 2) TCP map, 3) UDP map, 4) TCP unmap, 5) UDP unmap.
        let server = tokio::spawn(async move {
            let mut buf = [0u8; 64];
            for _ in 0..5 {
                let (n, peer) = gw_sock.recv_from(&mut buf).await.unwrap();
                assert!(n >= 2);
                let op = buf[1];
                match op {
                    NAT_PMP_OP_EXTERNAL_IP => {
                        let mut resp = [0u8; 12];
                        resp[0] = NAT_PMP_VERSION;
                        resp[1] = 128;
                        resp[8..12].copy_from_slice(&[203, 0, 113, 77]);
                        gw_sock.send_to(&resp, peer).await.unwrap();
                    }
                    NAT_PMP_OP_MAP_UDP | NAT_PMP_OP_MAP_TCP => {
                        assert_eq!(n, 12);
                        let int_port = u16::from_be_bytes([buf[4], buf[5]]);
                        let ext_port = u16::from_be_bytes([buf[6], buf[7]]);
                        let lifetime = u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]);
                        recorded_srv
                            .lock()
                            .unwrap()
                            .push((op, int_port, ext_port, lifetime));

                        let mut resp = [0u8; 16];
                        resp[0] = NAT_PMP_VERSION;
                        resp[1] = 128 + op;
                        resp[8..10].copy_from_slice(&int_port.to_be_bytes());
                        resp[10..12].copy_from_slice(&ext_port.to_be_bytes());
                        resp[12..16].copy_from_slice(&lifetime.to_be_bytes());
                        gw_sock.send_to(&resp, peer).await.unwrap();
                    }
                    other => panic!("unexpected NAT-PMP opcode {other}"),
                }
            }
        });

        let mapped = map_via_nat_pmp_at(gw_addr, 6881).await.unwrap();
        assert_eq!(mapped.protocol, "NAT-PMP");
        assert_eq!(
            mapped.external_ip,
            IpAddr::V4(Ipv4Addr::new(203, 0, 113, 77))
        );
        assert_eq!(mapped.local_port, 6881);
        assert_eq!(mapped.tcp_external_port, Some(6881));
        assert_eq!(mapped.udp_external_port, Some(6881));
        assert_eq!(mapped.nat_pmp_gateway, Some(gw_addr));
        assert!(mapped.summary().contains("TCP 203.0.113.77:6881"));
        assert!(mapped.summary().contains("UDP 203.0.113.77:6881"));

        unmap_inbound_port(&mapped).await.unwrap();
        server.await.unwrap();

        let log = recorded.lock().unwrap().clone();
        assert_eq!(
            log,
            vec![
                (NAT_PMP_OP_MAP_TCP, 6881, 6881, PORT_MAP_LEASE_SECS),
                (NAT_PMP_OP_MAP_UDP, 6881, 6881, PORT_MAP_LEASE_SECS),
                (NAT_PMP_OP_MAP_TCP, 6881, 0, 0),
                (NAT_PMP_OP_MAP_UDP, 6881, 0, 0),
            ]
        );
    }
}
