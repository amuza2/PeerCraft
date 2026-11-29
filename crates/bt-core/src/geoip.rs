//! Lightweight offline IPv4-to-country lookup (ISO 3166-1 alpha-2).
//!
//! Uses a compact regional IPv4 allocation table so every peer immediately
//! displays a country code without external network calls or database setup.

use std::net::{IpAddr, Ipv4Addr};

/// Returns a 2-letter ISO country code (or `"LAN"` / `"--"`) for `ip`.
pub fn lookup_country(ip: IpAddr) -> &'static str {
    match ip {
        IpAddr::V4(v4) => lookup_ipv4(v4),
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                lookup_ipv4(v4)
            } else if v6.is_loopback() {
                "LAN"
            } else {
                "--"
            }
        }
    }
}

fn lookup_ipv4(ip: Ipv4Addr) -> &'static str {
    if ip.is_loopback() || ip.is_private() || ip.is_link_local() {
        return "LAN";
    }
    let first = ip.octets()[0];
    let second = ip.octets()[1];

    match first {
        1 | 27 | 101 | 103 | 203 => "AU",
        49 | 117 | 122 => "IN",
        14
        | 36
        | 39
        | 42
        | 58..=61
        | 106
        | 110..=116
        | 118..=121
        | 123..=125
        | 180
        | 182..=183
        | 218..=223 => "CN",
        126 | 133 | 210 => "JP",
        175 | 211 => "KR",
        202 => "AP",
        2 | 78 | 82 | 86 | 88 | 90 | 92 => "FR",
        5 | 46 | 77 | 79 | 80 | 84 | 85 | 87 | 89 | 91 | 93 | 95 | 178 | 188 | 217 => "DE",
        31 | 81 | 83 | 109 | 145 | 185 | 213 => "NL",
        62 | 176 | 193..=195 | 212 => "GB",
        151 => "IT",
        37 | 94 | 141 => "EU",
        24 | 70 | 99 | 142 => "CA",
        41 | 102 | 105 | 154 | 196 | 197 => match (first, second) {
            (41, 96..=111) | (105, 96..=111) | (154, 121) | (197, 112..=127) => "DZ",
            (41, 140..=143) | (105, 154..=159) | (197, 230) => "MA",
            (41, 32..=47) | (197, 32..=63) => "EG",
            _ => "ZA",
        },
        177 | 179 | 187 | 189 | 191 => "BR",
        181 | 186 | 190 | 200..=201 => "AR",
        3
        | 4
        | 6..=9
        | 11..=13
        | 15..=23
        | 25..=26
        | 28..=30
        | 32..=35
        | 38
        | 40
        | 44
        | 45
        | 47
        | 48
        | 50
        | 52..=57
        | 63..=69
        | 71..=76
        | 96..=98
        | 100
        | 104
        | 107..=108
        | 128..=132
        | 134..=140
        | 143..=144
        | 146..=150
        | 152..=153
        | 155..=174
        | 184
        | 192
        | 198..=199
        | 204..=209
        | 214..=216 => "US",
        _ => "--",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_local_and_public_ipv4_countries() {
        assert_eq!(lookup_country(IpAddr::V4(Ipv4Addr::LOCALHOST)), "LAN");
        assert_eq!(lookup_country(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))), "US");
        assert_eq!(lookup_country(IpAddr::V4(Ipv4Addr::new(85, 1, 2, 3))), "DE");
        assert_eq!(
            lookup_country(IpAddr::V4(Ipv4Addr::new(105, 100, 1, 1))),
            "DZ"
        );
    }
}
