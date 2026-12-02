//! BEP 55 (`ut_holepunch`) wire codec re-exports and tests.
//!
//! Pure-data encoding and decoding live in [`bt_core::extension`]; this module exposes
//! them alongside the rest of `bt-net`'s transport and signaling modules.

pub use bt_core::extension::{
    HolepunchError, HolepunchErrorCode, HolepunchMessage, HOLEPUNCH_IPV4_LEN, HOLEPUNCH_IPV6_LEN,
    LOCAL_UT_HOLEPUNCH_ID,
};

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

    use bt_core::extension::ExtendedHandshake;

    use super::*;

    #[test]
    fn ipv4_rendezvous_connect_and_error_roundtrips() {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 42)), 51413);

        let rendezvous = HolepunchMessage::Rendezvous(addr);
        let raw = rendezvous.encode();
        assert_eq!(raw.len(), HOLEPUNCH_IPV4_LEN);
        assert_eq!(raw[0], 0x00);
        assert_eq!(raw[1], 0x00);
        assert_eq!(&raw[2..6], &[198, 51, 100, 42]);
        assert_eq!(&raw[6..8], &51413u16.to_be_bytes());
        assert_eq!(&raw[8..12], &[0, 0, 0, 0]);
        assert_eq!(HolepunchMessage::decode(&raw).unwrap(), rendezvous);

        let connect = HolepunchMessage::Connect(addr);
        let raw = connect.encode();
        assert_eq!(raw.len(), HOLEPUNCH_IPV4_LEN);
        assert_eq!(raw[0], 0x01);
        assert_eq!(raw[1], 0x00);
        assert_eq!(&raw[8..12], &[0, 0, 0, 0]);
        assert_eq!(HolepunchMessage::decode(&raw).unwrap(), connect);

        for (code, expected_u32) in [
            (HolepunchErrorCode::NoSuchPeer, 0x01u32),
            (HolepunchErrorCode::NotConnected, 0x02u32),
            (HolepunchErrorCode::NoSupport, 0x03u32),
            (HolepunchErrorCode::NoSelf, 0x04u32),
        ] {
            let err_msg = HolepunchMessage::Error { addr, code };
            let raw = err_msg.encode();
            assert_eq!(raw.len(), HOLEPUNCH_IPV4_LEN);
            assert_eq!(raw[0], 0x02);
            assert_eq!(raw[1], 0x00);
            assert_eq!(&raw[8..12], &expected_u32.to_be_bytes());
            assert_eq!(HolepunchMessage::decode(&raw).unwrap(), err_msg);
        }
    }

    #[test]
    fn ipv6_rendezvous_connect_and_error_roundtrips() {
        let ip = Ipv6Addr::new(0x2001, 0x0db8, 0x85a3, 0, 0, 0x8a2e, 0x0370, 0x7334);
        let addr = SocketAddr::new(IpAddr::V6(ip), 6881);

        let rendezvous = HolepunchMessage::Rendezvous(addr);
        let raw = rendezvous.encode();
        assert_eq!(raw.len(), HOLEPUNCH_IPV6_LEN);
        assert_eq!(raw[0], 0x00);
        assert_eq!(raw[1], 0x01);
        assert_eq!(&raw[2..18], &ip.octets());
        assert_eq!(&raw[18..20], &6881u16.to_be_bytes());
        assert_eq!(&raw[20..24], &[0, 0, 0, 0]);
        assert_eq!(HolepunchMessage::decode(&raw).unwrap(), rendezvous);

        let connect = HolepunchMessage::Connect(addr);
        let raw = connect.encode();
        assert_eq!(raw.len(), HOLEPUNCH_IPV6_LEN);
        assert_eq!(raw[0], 0x01);
        assert_eq!(raw[1], 0x01);
        assert_eq!(HolepunchMessage::decode(&raw).unwrap(), connect);

        for code in [
            HolepunchErrorCode::NoSuchPeer,
            HolepunchErrorCode::NotConnected,
            HolepunchErrorCode::NoSupport,
            HolepunchErrorCode::NoSelf,
        ] {
            let err_msg = HolepunchMessage::Error { addr, code };
            let raw = err_msg.encode();
            assert_eq!(raw.len(), HOLEPUNCH_IPV6_LEN);
            assert_eq!(raw[0], 0x02);
            assert_eq!(raw[1], 0x01);
            assert_eq!(&raw[20..24], &code.as_u32().to_be_bytes());
            assert_eq!(HolepunchMessage::decode(&raw).unwrap(), err_msg);
        }
    }

    #[test]
    fn rejects_malformed_lengths_types_and_error_codes_without_panicking() {
        // Empty and 1-byte truncated headers
        assert_eq!(
            HolepunchMessage::decode(&[]),
            Err(HolepunchError::InvalidLength {
                expected: HOLEPUNCH_IPV4_LEN,
                actual: 0,
            })
        );
        assert_eq!(
            HolepunchMessage::decode(&[0x00]),
            Err(HolepunchError::InvalidLength {
                expected: HOLEPUNCH_IPV4_LEN,
                actual: 1,
            })
        );

        // Wrong IPv4 lengths (11 and 13 bytes)
        assert_eq!(
            HolepunchMessage::decode(&[0x00, 0x00, 127, 0, 0, 1, 0x1A, 0xE1, 0, 0, 0]),
            Err(HolepunchError::InvalidLength {
                expected: HOLEPUNCH_IPV4_LEN,
                actual: 11,
            })
        );
        assert_eq!(
            HolepunchMessage::decode(&[0x00, 0x00, 127, 0, 0, 1, 0x1A, 0xE1, 0, 0, 0, 0, 0xFF]),
            Err(HolepunchError::InvalidLength {
                expected: HOLEPUNCH_IPV4_LEN,
                actual: 13,
            })
        );

        // Wrong IPv6 lengths (12, 23, and 25 bytes)
        let mut short_v6 = vec![0u8; 12];
        short_v6[1] = 0x01;
        assert_eq!(
            HolepunchMessage::decode(&short_v6),
            Err(HolepunchError::InvalidLength {
                expected: HOLEPUNCH_IPV6_LEN,
                actual: 12,
            })
        );
        let mut v6_23 = vec![0u8; 23];
        v6_23[1] = 0x01;
        assert_eq!(
            HolepunchMessage::decode(&v6_23),
            Err(HolepunchError::InvalidLength {
                expected: HOLEPUNCH_IPV6_LEN,
                actual: 23,
            })
        );
        let mut v6_25 = vec![0u8; 25];
        v6_25[1] = 0x01;
        assert_eq!(
            HolepunchMessage::decode(&v6_25),
            Err(HolepunchError::InvalidLength {
                expected: HOLEPUNCH_IPV6_LEN,
                actual: 25,
            })
        );

        // Unknown addr_type
        let mut bad_addr_type = [0u8; 12];
        bad_addr_type[1] = 0x02;
        assert_eq!(
            HolepunchMessage::decode(&bad_addr_type),
            Err(HolepunchError::UnknownAddrType(0x02))
        );

        // Unknown msg_type
        let mut bad_msg_type = [0u8; 12];
        bad_msg_type[0] = 0x03;
        assert_eq!(
            HolepunchMessage::decode(&bad_msg_type),
            Err(HolepunchError::UnknownMessageType(0x03))
        );

        // Invalid err_code values on Error (0 and 5)
        let mut err_zero = [0u8; 12];
        err_zero[0] = 0x02;
        assert_eq!(
            HolepunchMessage::decode(&err_zero),
            Err(HolepunchError::UnknownErrorCode(0))
        );
        let mut err_five = [0u8; 12];
        err_five[0] = 0x02;
        err_five[11] = 0x05;
        assert_eq!(
            HolepunchMessage::decode(&err_five),
            Err(HolepunchError::UnknownErrorCode(5))
        );
    }

    #[test]
    fn extended_handshake_advertises_ut_holepunch_conditionally() {
        let with_hp = ExtendedHandshake::local_with_extensions(Some(1024), true, true);
        let decoded = ExtendedHandshake::decode(&with_hp.encode()).unwrap();
        assert_eq!(decoded.ut_holepunch, Some(LOCAL_UT_HOLEPUNCH_ID));

        let without_hp = ExtendedHandshake::local_with_extensions(Some(1024), true, false);
        let decoded = ExtendedHandshake::decode(&without_hp.encode()).unwrap();
        assert_eq!(decoded.ut_holepunch, None);
    }
}
