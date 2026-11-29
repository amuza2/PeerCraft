//! UPnP IGD (`igd-next`) and NAT-PMP (RFC 6886) port mapping for inbound seeding.

use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;

use igd_next::aio::tokio::search_gateway;
use igd_next::{PortMappingProtocol, SearchOptions};
use tokio::net::UdpSocket;
use tokio::time::timeout;

/// Result of a successful UPnP or NAT-PMP external port mapping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappedPort {
    pub protocol: &'static str,
    pub external_ip: IpAddr,
    pub external_port: u16,
}

/// Attempts UPnP IGD and/or NAT-PMP TCP port mapping for `local_port`.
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
    gateway
        .add_port(
            PortMappingProtocol::TCP,
            local_port,
            local_addr,
            3600,
            "Peercraft BitTorrent",
        )
        .await
        .map_err(|e| format!("add_port failed: {e}"))?;

    let ext_ip = gateway
        .get_external_ip()
        .await
        .map_err(|e| format!("get_external_ip failed: {e}"))?;

    Ok(MappedPort {
        protocol: "UPnP",
        external_ip: ext_ip,
        external_port: local_port,
    })
}

/// Lightweight RFC 6886 NAT-PMP TCP mapping request against the local `/24` `.1` gateway.
async fn map_via_nat_pmp(local_port: u16) -> Result<MappedPort, String> {
    let local_ip = detect_local_ipv4()
        .await
        .ok_or("could not determine local LAN IP")?;
    let octets = local_ip.octets();
    let gw_ip = Ipv4Addr::new(octets[0], octets[1], octets[2], 1);
    let gw_addr = SocketAddrV4::new(gw_ip, 5351);

    let sock = UdpSocket::bind("0.0.0.0:0")
        .await
        .map_err(|e| format!("udp bind failed: {e}"))?;
    sock.connect(gw_addr)
        .await
        .map_err(|e| format!("udp connect failed: {e}"))?;

    // 1. Request external IPv4 address (version=0, opcode=0)
    let _ = timeout(Duration::from_secs(2), sock.send(&[0u8, 0u8]))
        .await
        .map_err(|_| "gateway timed out".to_owned())?
        .map_err(|e| e.to_string())?;
    let mut ip_resp = [0u8; 12];
    let n = timeout(Duration::from_secs(2), sock.recv(&mut ip_resp))
        .await
        .map_err(|_| "no NAT-PMP response from gateway".to_owned())?
        .map_err(|e| e.to_string())?;
    if n < 12 || ip_resp[1] != 128 {
        return Err("invalid NAT-PMP external-IP response".to_owned());
    }
    let ext_ip = Ipv4Addr::new(ip_resp[8], ip_resp[9], ip_resp[10], ip_resp[11]);

    // 2. Request TCP port mapping (version=0, opcode=2, lifetime=3600s)
    let mut map_req = [0u8; 12];
    map_req[0] = 0;
    map_req[1] = 2; // Map TCP
    map_req[4..6].copy_from_slice(&local_port.to_be_bytes());
    map_req[6..8].copy_from_slice(&local_port.to_be_bytes());
    map_req[8..12].copy_from_slice(&3600u32.to_be_bytes());

    let _ = timeout(Duration::from_secs(2), sock.send(&map_req))
        .await
        .map_err(|_| "map request timed out".to_owned())?
        .map_err(|e| e.to_string())?;
    let mut map_resp = [0u8; 16];
    let n = timeout(Duration::from_secs(2), sock.recv(&mut map_resp))
        .await
        .map_err(|_| "map response timed out".to_owned())?
        .map_err(|e| e.to_string())?;
    if n < 16 || map_resp[1] != 130 {
        return Err("invalid NAT-PMP map response".to_owned());
    }
    let result_code = u16::from_be_bytes([map_resp[2], map_resp[3]]);
    if result_code != 0 {
        return Err(format!("NAT-PMP gateway returned error code {result_code}"));
    }
    let ext_port = u16::from_be_bytes([map_resp[10], map_resp[11]]);

    Ok(MappedPort {
        protocol: "NAT-PMP",
        external_ip: IpAddr::V4(ext_ip),
        external_port: ext_port,
    })
}

async fn detect_local_ipv4() -> Option<Ipv4Addr> {
    let sock = UdpSocket::bind("0.0.0.0:0").await.ok()?;
    sock.connect("8.8.8.8:80").await.ok()?;
    match sock.local_addr().ok()?.ip() {
        IpAddr::V4(v4) => Some(v4),
        IpAddr::V6(_) => None,
    }
}
