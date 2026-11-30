use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bt_core::{InfoHash, PeerMessage};
use bt_net::utp::{
    build_sack_mask, is_utp_packet, sack_acked_seqs, sack_contains, seq_diff, seq_gt, seq_le,
    seq_lt, PacketType, UtpHeader, UtpMux, UtpPacket, UtpPacketError, CCONTROL_TARGET_US, EXT_NONE,
    EXT_SELECTIVE_ACK, HEADER_LEN, MAX_PAYLOAD_SIZE, UTP_VERSION,
};
use bt_net::{PeerConnection, PeerStream, WireCounters};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::mpsc;
use tokio::time::timeout;

/// Helper: receive and decode the next uTP packet on a raw UDP socket within `wait`.
async fn recv_utp(sock: &UdpSocket, wait: Duration) -> (UtpPacket, SocketAddr) {
    let mut buf = [0u8; 4096];
    let (len, src) = timeout(wait, sock.recv_from(&mut buf))
        .await
        .expect("timed out waiting for raw UDP packet")
        .expect("raw UDP recv_from failed");
    let pkt = UtpPacket::decode(&buf[..len]).expect("expected valid BEP 29 packet");
    (pkt, src)
}

/// Helper: encode and send a uTP packet on a raw UDP socket.
async fn send_utp(sock: &UdpSocket, dst: SocketAddr, pkt: &UtpPacket) {
    let wire = pkt.encode();
    sock.send_to(&wire, dst)
        .await
        .expect("raw UDP send_to failed");
}

#[test]
fn wire_framing_and_header_invariants() {
    let cases = [
        (PacketType::Data, 0x01u8, b"bep29-data-payload".as_slice()),
        (PacketType::Fin, 0x11u8, b"".as_slice()),
        (PacketType::State, 0x21u8, b"".as_slice()),
        (PacketType::Reset, 0x31u8, b"".as_slice()),
        (PacketType::Syn, 0x41u8, b"".as_slice()),
    ];

    for (pkt_type, expected_type_ver, payload) in cases {
        let header = UtpHeader {
            packet_type: pkt_type,
            extension: EXT_NONE,
            connection_id: 0xABCD,
            timestamp_us: 0x1122_3344,
            timestamp_diff_us: 0x0506_0708,
            wnd_size: 0x0004_0000,
            seq_nr: 0xFEED,
            ack_nr: 0xBEEF,
        };
        let pkt = UtpPacket::new(header, payload.to_vec());
        let wire = pkt.encode();

        assert_eq!(wire.len(), HEADER_LEN + payload.len());
        assert_eq!(pkt.header_and_ext_len(), HEADER_LEN);

        // Exact 20-byte big-endian BEP 29 v1 header layout:
        assert_eq!(wire[0], expected_type_ver, "byte 0 = (type << 4) | 1");
        assert_eq!(wire[1], EXT_NONE, "byte 1 = extension");
        assert_eq!(&wire[2..4], &0xABCDu16.to_be_bytes());
        assert_eq!(&wire[4..8], &0x1122_3344u32.to_be_bytes());
        assert_eq!(&wire[8..12], &0x0506_0708u32.to_be_bytes());
        assert_eq!(&wire[12..16], &0x0004_0000u32.to_be_bytes());
        assert_eq!(&wire[16..18], &0xFEEDu16.to_be_bytes());
        assert_eq!(&wire[18..20], &0xBEEFu16.to_be_bytes());
        assert_eq!(&wire[20..], payload);

        let decoded = UtpPacket::decode(&wire).expect("round-trip decode should succeed");
        assert_eq!(decoded.header, header);
        assert_eq!(decoded.selective_ack, None);
        assert_eq!(decoded.payload, payload);
    }
}

#[test]
fn selective_ack_4byte_alignment_and_unknown_extension_chain_skipping() {
    // Anchor at ack_nr = 65534 -> ack_nr + 2 = 0 (wrapping across u16::MAX).
    let ack_nr = 65_534u16;
    // Gaps at:
    // - 0 (offset 0 -> byte 0, bit 0)
    // - 2 (offset 2 -> byte 0, bit 2)
    // - 9 (offset 9 -> byte 1, bit 1)
    // - 33 (offset 33 -> byte 4, bit 1 -> forces 8-byte alignment!)
    let ooo_seqs = [0u16, 2u16, 9u16, 33u16];
    let mask = build_sack_mask(ack_nr, ooo_seqs).expect("SACK bitmask should be present");
    assert_eq!(
        mask.len(),
        8,
        "BEP 29 SACK bitmask must be 4-byte aligned (5 raw bytes -> 8 bytes)"
    );
    assert_eq!(mask[0], (1 << 0) | (1 << 2));
    assert_eq!(mask[1], 1 << 1);
    assert_eq!(mask[2], 0);
    assert_eq!(mask[3], 0);
    assert_eq!(mask[4], 1 << 1);
    assert_eq!(&mask[5..8], &[0, 0, 0]);

    assert!(sack_contains(&mask, ack_nr, 0));
    assert!(!sack_contains(&mask, ack_nr, 1));
    assert!(sack_contains(&mask, ack_nr, 2));
    assert!(sack_contains(&mask, ack_nr, 9));
    assert!(sack_contains(&mask, ack_nr, 33));
    assert!(!sack_contains(&mask, ack_nr, 65_535)); // ack_nr + 1 (the missing hole)
    assert_eq!(sack_acked_seqs(&mask, ack_nr), vec![0, 2, 9, 33]);

    // Encode a packet with a short 1-byte SACK mask and verify encoder pads it to 4 bytes.
    let hdr = UtpHeader {
        packet_type: PacketType::State,
        extension: EXT_NONE,
        connection_id: 42,
        timestamp_us: 1000,
        timestamp_diff_us: 500,
        wnd_size: 65_536,
        seq_nr: 10,
        ack_nr,
    };
    let short_sack_pkt = UtpPacket::with_sack(hdr, Some(vec![0b0000_0101]), Vec::new());
    let wire = short_sack_pkt.encode();
    assert_eq!(wire[1], EXT_SELECTIVE_ACK);
    assert_eq!(wire[20], EXT_NONE);
    assert_eq!(wire[21], 4, "encoder must pad SACK length to multiple of 4");
    assert_eq!(&wire[22..26], &[0b0000_0101, 0, 0, 0]);
    assert_eq!(short_sack_pkt.header_and_ext_len(), HEADER_LEN + 2 + 4);

    // Chained extensions: unknown ext(2, len=3) -> SACK(1, len=4) -> unknown ext(7, len=2) -> NONE.
    let mut chained = UtpPacket::new(hdr, Vec::new()).encode();
    chained[1] = 2; // first extension = unknown type 2
    chained.extend_from_slice(&[EXT_SELECTIVE_ACK, 3, 0xAA, 0xBB, 0xCC]);
    chained.extend_from_slice(&[7, 4, 0x05, 0x00, 0x00, 0x00]); // SACK bits 0 and 2
    chained.extend_from_slice(&[EXT_NONE, 2, 0x11, 0x22]);
    let trailing_payload = b"after-chained-extensions";
    chained.extend_from_slice(trailing_payload);

    let decoded = UtpPacket::decode(&chained).expect("chained extensions should decode cleanly");
    assert_eq!(decoded.header.extension, 2);
    assert_eq!(decoded.selective_ack, Some(vec![0x05, 0x00, 0x00, 0x00]));
    assert_eq!(decoded.payload, trailing_payload);

    // Truncated extension header must return TruncatedExtension error.
    let mut truncated = UtpPacket::new(hdr, Vec::new()).encode();
    truncated[1] = EXT_SELECTIVE_ACK;
    truncated.extend_from_slice(&[EXT_NONE, 4, 0x01, 0x02]); // claims 4 bytes, only 2 present
    assert_eq!(
        UtpPacket::decode(&truncated),
        Err(UtpPacketError::TruncatedExtension)
    );
}

#[test]
fn is_utp_packet_classifies_bep29_vs_dht_truncated_and_bad_versions() {
    // All valid BEP 29 v1 headers (types 0..=4, len >= 20) -> true.
    for pkt_type in [
        PacketType::Data,
        PacketType::Fin,
        PacketType::State,
        PacketType::Reset,
        PacketType::Syn,
    ] {
        let mut buf = [0u8; HEADER_LEN];
        buf[0] = (pkt_type.as_u8() << 4) | UTP_VERSION;
        assert!(is_utp_packet(&buf), "valid {pkt_type:?} must classify true");
    }

    // Bencoded KRPC DHT datagrams start with 'd' (0x64 -> low nibble 4 != 1).
    let dht_ping = b"d1:ad2:id20:01234567890123456789e1:q4:ping1:t2:aa1:y1:qe";
    let dht_get_peers = b"d1:ad2:id20:abcdefghij01234567899:info_hash20:mnopqrstuvwxyz123456e1:q9:get_peers1:t2:bb1:y1:qe";
    assert!(!is_utp_packet(dht_ping));
    assert!(!is_utp_packet(dht_get_peers));

    // Truncated packets (< 20 bytes) even with valid byte 0 -> false.
    for len in 0..HEADER_LEN {
        let mut short = vec![0u8; len];
        if !short.is_empty() {
            short[0] = 0x41; // ST_SYN v1
        }
        assert!(
            !is_utp_packet(&short),
            "truncated {len}-byte packet must classify false"
        );
    }

    // Unsupported versions (version != 1) -> false.
    for version in [0u8, 2, 3, 4, 15] {
        let mut bad_ver = [0u8; HEADER_LEN];
        bad_ver[0] = (PacketType::Syn.as_u8() << 4) | version;
        assert!(
            !is_utp_packet(&bad_ver),
            "unsupported version {version} must classify false"
        );
        assert_eq!(
            UtpPacket::decode(&bad_ver),
            Err(UtpPacketError::UnsupportedVersion(version))
        );
    }

    // Out-of-range packet types (5..=15) with version 1 -> false.
    for raw_type in 5u8..=15 {
        let mut bad_type = [0u8; HEADER_LEN];
        bad_type[0] = (raw_type << 4) | UTP_VERSION;
        assert!(
            !is_utp_packet(&bad_type),
            "invalid packet type {raw_type} must classify false"
        );
        assert_eq!(
            UtpPacket::decode(&bad_type),
            Err(UtpPacketError::InvalidType(raw_type))
        );
    }
}

#[tokio::test]
async fn connection_id_pairing_and_wrapping_u16_sequence_arithmetic() {
    // 1. Wrapping 16-bit sequence/ack arithmetic across u16::MAX (65535 -> 0 -> 1).
    assert_eq!(seq_diff(0, 65_535), 1);
    assert_eq!(seq_diff(1, 65_535), 2);
    assert_eq!(seq_diff(65_535, 0), -1);
    assert_eq!(seq_diff(65_534, 1), -3);
    assert!(seq_lt(65_535, 0));
    assert!(seq_lt(65_535, 1));
    assert!(seq_le(65_535, 65_535));
    assert!(seq_le(65_535, 0));
    assert!(seq_gt(0, 65_535));
    assert!(seq_gt(1, 65_535));
    assert!(!seq_lt(0, 65_535));
    assert!(!seq_gt(65_535, 0));

    // 2. Outbound initiator BEP 29 connection_id pairing:
    //    ST_SYN uses `recv_id`, subsequent ST_DATA uses `send_id = recv_id.wrapping_add(1)`.
    //    Also exercises inbound data wrapping across seq 65535 -> 0 -> 1.
    let raw_server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let raw_server_addr = raw_server.local_addr().unwrap();
    let (client_mux, _client_accept) = UtpMux::bind("127.0.0.1:0").await.unwrap();

    let connect_mux = client_mux.clone();
    let connect_task = tokio::spawn(async move {
        connect_mux
            .connect(raw_server_addr, Duration::from_secs(3))
            .await
    });

    let (syn, client_addr) = recv_utp(&raw_server, Duration::from_secs(2)).await;
    assert_eq!(syn.header.packet_type, PacketType::Syn);
    assert_eq!(syn.header.seq_nr, 1);
    let initiator_recv_id = syn.header.connection_id;
    let expected_initiator_send_id = initiator_recv_id.wrapping_add(1);

    // Reply with ST_STATE carrying connection_id = initiator_recv_id and seq_nr = 0
    // so client sets ack_nr = seq_nr - 1 = 65535 (testing immediate 65535 -> 0 -> 1 wrap!).
    let syn_ack = UtpPacket::new(
        UtpHeader {
            packet_type: PacketType::State,
            extension: EXT_NONE,
            connection_id: initiator_recv_id,
            timestamp_us: 1000,
            timestamp_diff_us: 500,
            wnd_size: 65_536,
            seq_nr: 0,
            ack_nr: syn.header.seq_nr,
        },
        Vec::new(),
    );
    send_utp(&raw_server, client_addr, &syn_ack).await;

    let mut client_stream = connect_task
        .await
        .unwrap()
        .expect("outbound uTP connect should complete");

    // Client writes data -> must use send_id = recv_id.wrapping_add(1).
    client_stream
        .write_all(b"ping-from-initiator")
        .await
        .unwrap();
    let (data_pkt, _) = recv_utp(&raw_server, Duration::from_secs(2)).await;
    assert_eq!(data_pkt.header.packet_type, PacketType::Data);
    assert_eq!(
        data_pkt.header.connection_id, expected_initiator_send_id,
        "initiator ST_DATA must carry send_id = recv_id.wrapping_add(1)"
    );
    assert_eq!(data_pkt.payload, b"ping-from-initiator");

    // Server sends data across u16::MAX wrap (seq 0 and seq 1 after ack_nr = 65535).
    for (seq_nr, chunk) in [(0u16, b"wrap-0-".as_slice()), (1u16, b"wrap-1".as_slice())] {
        let pkt = UtpPacket::new(
            UtpHeader {
                packet_type: PacketType::Data,
                extension: EXT_NONE,
                connection_id: initiator_recv_id,
                timestamp_us: 2000 + u32::from(seq_nr) * 100,
                timestamp_diff_us: 500,
                wnd_size: 65_536,
                seq_nr,
                ack_nr: data_pkt.header.seq_nr,
            },
            chunk.to_vec(),
        );
        send_utp(&raw_server, client_addr, &pkt).await;
    }

    let mut read_buf = [0u8; 13];
    timeout(
        Duration::from_secs(2),
        client_stream.read_exact(&mut read_buf),
    )
    .await
    .expect("read across seq wrap timed out")
    .expect("read across seq wrap failed");
    assert_eq!(&read_buf, b"wrap-0-wrap-1");
    drop(client_stream);
    client_mux.shutdown();

    // 3. Inbound acceptor BEP 29 connection_id pairing (including 0xFFFF -> 0x0000 wrap):
    //    Acceptor replies with send_id = syn.connection_id and receives on recv_id = syn.connection_id.wrapping_add(1).
    let (server_mux, mut server_accept) = UtpMux::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server_mux.local_addr();
    let raw_client = UdpSocket::bind("127.0.0.1:0").await.unwrap();

    let syn_conn_id = u16::MAX; // 65535 -> recv_id wraps to 0!
    let acceptor_expected_recv_id = syn_conn_id.wrapping_add(1);
    assert_eq!(acceptor_expected_recv_id, 0);

    let inbound_syn = UtpPacket::new(
        UtpHeader {
            packet_type: PacketType::Syn,
            extension: EXT_NONE,
            connection_id: syn_conn_id,
            timestamp_us: 5000,
            timestamp_diff_us: 0,
            wnd_size: 65_536,
            seq_nr: 65_534,
            ack_nr: 0,
        },
        Vec::new(),
    );
    send_utp(&raw_client, server_addr, &inbound_syn).await;

    let (state_ack, _) = recv_utp(&raw_client, Duration::from_secs(2)).await;
    assert_eq!(state_ack.header.packet_type, PacketType::State);
    assert_eq!(
        state_ack.header.connection_id, syn_conn_id,
        "acceptor ST_STATE must use send_id = syn.connection_id"
    );
    assert_eq!(state_ack.header.ack_nr, 65_534);

    let mut accepted = timeout(Duration::from_secs(2), server_accept.recv())
        .await
        .expect("accept timed out")
        .expect("expected accepted inbound UtpStream");

    // Send 3 packets crossing u16::MAX (65535 -> 0 -> 1) addressed to acceptor recv_id = 0.
    for (seq_nr, chunk) in [
        (65_535u16, b"AAA".as_slice()),
        (0u16, b"BBB".as_slice()),
        (1u16, b"CCC".as_slice()),
    ] {
        let pkt = UtpPacket::new(
            UtpHeader {
                packet_type: PacketType::Data,
                extension: EXT_NONE,
                connection_id: acceptor_expected_recv_id,
                timestamp_us: 6000,
                timestamp_diff_us: 500,
                wnd_size: 65_536,
                seq_nr,
                ack_nr: state_ack.header.seq_nr.wrapping_sub(1),
            },
            chunk.to_vec(),
        );
        send_utp(&raw_client, server_addr, &pkt).await;
    }

    let mut inbound_data = [0u8; 9];
    timeout(
        Duration::from_secs(2),
        accepted.read_exact(&mut inbound_data),
    )
    .await
    .expect("inbound read across u16::MAX wrap timed out")
    .expect("inbound read failed");
    assert_eq!(&inbound_data, b"AAABBBCCC");

    drop(accepted);
    server_mux.shutdown();
}

#[tokio::test]
async fn ledbat_congestion_control_mtu_cap_and_delay_throttling() {
    let raw_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let raw_peer_addr = raw_peer.local_addr().unwrap();
    let (client_mux, _accept_rx) = UtpMux::bind("127.0.0.1:0").await.unwrap();

    let mux_clone = client_mux.clone();
    let connect_task = tokio::spawn(async move {
        mux_clone
            .connect(raw_peer_addr, Duration::from_secs(3))
            .await
    });

    let (syn, client_addr) = recv_utp(&raw_peer, Duration::from_secs(2)).await;
    let recv_id = syn.header.connection_id;
    let send_id = recv_id.wrapping_add(1);

    // Advertise a huge receive window (256 KiB) so sender flight is governed strictly by LEDBAT cwnd.
    let syn_ack = UtpPacket::new(
        UtpHeader {
            packet_type: PacketType::State,
            extension: EXT_NONE,
            connection_id: recv_id,
            timestamp_us: 1_000,
            timestamp_diff_us: 10_000,
            wnd_size: 256 * 1024,
            seq_nr: 10,
            ack_nr: syn.header.seq_nr,
        },
        Vec::new(),
    );
    send_utp(&raw_peer, client_addr, &syn_ack).await;

    let mut stream = connect_task.await.unwrap().expect("uTP connect ok");
    // Queue 160 KiB so sender always has plenty of data ready to fill its congestion window.
    let big_payload = vec![0x5Au8; 160 * 1024];
    let writer = tokio::spawn(async move {
        let _ = stream.write_all(&big_payload).await;
        stream
    });

    // Helper: drain all currently in-flight ST_DATA packets until a brief quiet period (35 ms).
    async fn drain_burst(sock: &UdpSocket, expected_conn_id: u16) -> (u16, usize, usize) {
        let mut highest_seq = 0u16;
        let mut total_bytes = 0usize;
        let mut count = 0usize;
        let mut buf = [0u8; 4096];
        loop {
            let wait = if count == 0 {
                Duration::from_millis(400)
            } else {
                Duration::from_millis(35)
            };
            match timeout(wait, sock.recv_from(&mut buf)).await {
                Ok(Ok((len, _))) => {
                    let pkt = UtpPacket::decode(&buf[..len]).expect("valid uTP packet");
                    if pkt.header.packet_type == PacketType::Data {
                        assert_eq!(pkt.header.connection_id, expected_conn_id);
                        assert!(
                            pkt.payload.len() <= MAX_PAYLOAD_SIZE,
                            "uTP payload {} exceeded MTU-safe cap {}",
                            pkt.payload.len(),
                            MAX_PAYLOAD_SIZE
                        );
                        if count == 0 || seq_gt(pkt.header.seq_nr, highest_seq) {
                            highest_seq = pkt.header.seq_nr;
                        }
                        total_bytes += pkt.payload.len();
                        count += 1;
                    }
                }
                _ => break,
            }
        }
        (highest_seq, total_bytes, count)
    }

    // Initial burst reflects INITIAL_CWND = 4 * MAX_PAYLOAD_SIZE = 5520 bytes.
    let (mut ack_nr, initial_bytes, initial_pkts) = drain_burst(&raw_peer, send_id).await;
    assert!(initial_pkts >= 1, "expected initial ST_DATA burst");
    assert!(
        initial_bytes <= MAX_PAYLOAD_SIZE * 4,
        "initial burst {initial_bytes} should respect INITIAL_CWND (4 * {MAX_PAYLOAD_SIZE})"
    );

    // Phase 1: Low queuing delay (ts_diff = 10_000 us -> queueing delay 0 << CCONTROL_TARGET_US 100_000).
    // cwnd must expand significantly over multiple RTTs.
    let mut peak_low_delay_bytes = initial_bytes;
    let mut ts = 20_000u32;
    for _ in 0..8 {
        let ack = UtpPacket::new(
            UtpHeader {
                packet_type: PacketType::State,
                extension: EXT_NONE,
                connection_id: recv_id,
                timestamp_us: ts,
                timestamp_diff_us: 10_000, // 0 us queueing delay above 10 ms base
                wnd_size: 256 * 1024,
                seq_nr: 10,
                ack_nr,
            },
            Vec::new(),
        );
        send_utp(&raw_peer, client_addr, &ack).await;
        ts = ts.wrapping_add(10_000);

        let (hi, burst_bytes, pkts) = drain_burst(&raw_peer, send_id).await;
        assert!(pkts >= 1, "expected burst after low-delay ACK");
        ack_nr = hi;
        peak_low_delay_bytes = peak_low_delay_bytes.max(burst_bytes);
    }

    assert!(
        peak_low_delay_bytes > initial_bytes + MAX_PAYLOAD_SIZE * 2,
        "LEDBAT cwnd must expand under low queuing delay: initial={initial_bytes}B, peak={peak_low_delay_bytes}B"
    );

    // Phase 2: High queuing delay (base 10_000 + 350_000 us -> queueing delay 350 ms >> 100 ms target).
    // LEDBAT must throttle cwnd back down strictly below peak.
    let high_delay_diff = 10_000 + (CCONTROL_TARGET_US as u32) * 3 + 50_000;
    let mut min_high_delay_bytes = peak_low_delay_bytes;
    for _ in 0..8 {
        let ack = UtpPacket::new(
            UtpHeader {
                packet_type: PacketType::State,
                extension: EXT_NONE,
                connection_id: recv_id,
                timestamp_us: ts,
                timestamp_diff_us: high_delay_diff,
                wnd_size: 256 * 1024,
                seq_nr: 10,
                ack_nr,
            },
            Vec::new(),
        );
        send_utp(&raw_peer, client_addr, &ack).await;
        ts = ts.wrapping_add(10_000);

        let (hi, burst_bytes, pkts) = drain_burst(&raw_peer, send_id).await;
        if pkts == 0 {
            break;
        }
        ack_nr = hi;
        min_high_delay_bytes = min_high_delay_bytes.min(burst_bytes);
    }

    assert!(
        min_high_delay_bytes < peak_low_delay_bytes,
        "LEDBAT cwnd must throttle under queuing delay > {CCONTROL_TARGET_US}us: peak={peak_low_delay_bytes}B, throttled={min_high_delay_bytes}B"
    );

    writer.abort();
    client_mux.shutdown();
}

#[tokio::test]
async fn duplicate_ack_sack_fast_retransmit_and_reset_termination() {
    let raw_peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let raw_peer_addr = raw_peer.local_addr().unwrap();
    let (client_mux, _accept_rx) = UtpMux::bind("127.0.0.1:0").await.unwrap();

    let mux_clone = client_mux.clone();
    let connect_task = tokio::spawn(async move {
        mux_clone
            .connect(raw_peer_addr, Duration::from_secs(3))
            .await
    });

    let (syn, client_addr) = recv_utp(&raw_peer, Duration::from_secs(2)).await;
    let recv_id = syn.header.connection_id;

    let syn_ack = UtpPacket::new(
        UtpHeader {
            packet_type: PacketType::State,
            extension: EXT_NONE,
            connection_id: recv_id,
            timestamp_us: 1000,
            timestamp_diff_us: 500,
            wnd_size: 65_536,
            seq_nr: 100,
            ack_nr: syn.header.seq_nr,
        },
        Vec::new(),
    );
    send_utp(&raw_peer, client_addr, &syn_ack).await;

    let mut stream = connect_task.await.unwrap().expect("uTP connect ok");

    // Write 4 full MTU-sized packets so seq = 2, 3, 4, 5 are all in flight.
    let payload: Vec<u8> = (0..(MAX_PAYLOAD_SIZE * 4))
        .map(|i| (i % 251) as u8)
        .collect();
    stream.write_all(&payload).await.unwrap();

    let mut received_seqs = Vec::new();
    for _ in 0..4 {
        let (pkt, _) = recv_utp(&raw_peer, Duration::from_secs(2)).await;
        assert_eq!(pkt.header.packet_type, PacketType::Data);
        received_seqs.push(pkt.header.seq_nr);
    }
    assert_eq!(received_seqs, vec![2, 3, 4, 5]);

    // Simulate losing seq 2 while 3, 4, 5 arrived: send 3 duplicate ACKs (ack_nr = 1)
    // carrying SACK bitmask for [3, 4, 5] -> must trigger fast retransmit of seq 2 well under 500 ms RTO!
    let sack_mask = build_sack_mask(1, [3u16, 4u16, 5u16]).expect("non-empty sack");
    let fast_rtx_start = Instant::now();
    for i in 0..3u32 {
        let dup_ack = UtpPacket::with_sack(
            UtpHeader {
                packet_type: PacketType::State,
                extension: EXT_NONE,
                connection_id: recv_id,
                timestamp_us: 5_000 + i * 1_000,
                timestamp_diff_us: 5_000,
                wnd_size: 65_536,
                seq_nr: 100,
                ack_nr: 1,
            },
            Some(sack_mask.clone()),
            Vec::new(),
        );
        send_utp(&raw_peer, client_addr, &dup_ack).await;
    }

    let (retransmitted, _) = recv_utp(&raw_peer, Duration::from_millis(300)).await;
    let fast_rtx_elapsed = fast_rtx_start.elapsed();
    assert_eq!(retransmitted.header.packet_type, PacketType::Data);
    assert_eq!(
        retransmitted.header.seq_nr, 2,
        "fast retransmit must immediately resend missing seq 2"
    );
    assert_eq!(retransmitted.payload, payload[..MAX_PAYLOAD_SIZE]);
    assert!(
        fast_rtx_elapsed < Duration::from_millis(300),
        "fast retransmit should happen before 500 ms RTO, took {fast_rtx_elapsed:?}"
    );

    // Send ST_RESET -> stream must immediately fail with ConnectionReset without hanging.
    let reset_pkt = UtpPacket::new(
        UtpHeader {
            packet_type: PacketType::Reset,
            extension: EXT_NONE,
            connection_id: recv_id,
            timestamp_us: 9_000,
            timestamp_diff_us: 500,
            wnd_size: 0,
            seq_nr: 100,
            ack_nr: 1,
        },
        Vec::new(),
    );
    send_utp(&raw_peer, client_addr, &reset_pkt).await;

    let mut read_buf = [0u8; 16];
    let read_res = timeout(Duration::from_millis(500), stream.read(&mut read_buf))
        .await
        .expect("read must not hang after ST_RESET");
    let read_err = read_res.expect_err("read after ST_RESET must return error");
    assert_eq!(read_err.kind(), ErrorKind::ConnectionReset);

    let write_res = timeout(Duration::from_millis(500), stream.write_all(b"after-reset"))
        .await
        .expect("write must not hang after ST_RESET");
    let write_err = write_res.expect_err("write after ST_RESET must return error");
    assert_eq!(write_err.kind(), ErrorKind::ConnectionReset);

    client_mux.shutdown();
}

#[tokio::test]
async fn utp_mux_concurrent_streams_dht_forwarding_and_peer_connection_wire_counters() {
    let server_wire = Arc::new(WireCounters::new());
    let client_wire = Arc::new(WireCounters::new());
    let (dht_tx, mut dht_rx) = mpsc::channel::<(Vec<u8>, SocketAddr)>(16);

    let (server_mux, mut server_accept) =
        UtpMux::bind_with_options("127.0.0.1:0", Some(Arc::clone(&server_wire)), Some(dht_tx))
            .await
            .unwrap();
    let server_addr = server_mux.local_addr();

    let (client_mux, _client_accept) =
        UtpMux::bind_with_options("127.0.0.1:0", Some(Arc::clone(&client_wire)), None)
            .await
            .unwrap();

    // 1. Concurrently run 3 bidirectional UtpStreams (32 KiB each direction) over the single UDP mux
    //    while an external socket injects 5 bencoded KRPC DHT datagrams to the same UDP port.
    let stream_count = 3usize;
    let payload_len = 32 * 1024usize;

    let server_echo = tokio::spawn(async move {
        let mut tasks = Vec::with_capacity(stream_count);
        for _ in 0..stream_count {
            let mut stream = timeout(Duration::from_secs(3), server_accept.recv())
                .await
                .expect("server accept timed out")
                .expect("expected UtpStream");
            tasks.push(tokio::spawn(async move {
                let mut buf = vec![0u8; payload_len];
                timeout(Duration::from_secs(5), stream.read_exact(&mut buf))
                    .await
                    .expect("server read timed out")
                    .expect("server read ok");
                // Reply with bitwise-inverted payload so each stream's reply is distinct.
                let reply: Vec<u8> = buf.iter().map(|b| !b).collect();
                timeout(Duration::from_secs(5), stream.write_all(&reply))
                    .await
                    .expect("server write timed out")
                    .expect("server write ok");
                stream.shutdown().await.expect("server shutdown ok");
            }));
        }
        for t in tasks {
            t.await.expect("server echo task ok");
        }
        server_accept
    });

    // External DHT peer sending 5 distinct KRPC datagrams concurrently with the 3 uTP transfers.
    let dht_sender = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let dht_sender_addr = dht_sender.local_addr().unwrap();
    let dht_packets: Vec<Vec<u8>> = (0..5)
        .map(|i| {
            format!("d1:ad2:id20:0123456789012345678{i}e1:q4:ping1:t2:t{i}1:y1:qe").into_bytes()
        })
        .collect();
    let dht_send_copy = dht_packets.clone();
    let dht_task = tokio::spawn(async move {
        for pkt in &dht_send_copy {
            dht_sender.send_to(pkt, server_addr).await.unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });

    let mut client_tasks = Vec::with_capacity(stream_count);
    for idx in 0..stream_count {
        let mux = client_mux.clone();
        client_tasks.push(tokio::spawn(async move {
            let mut stream = mux
                .connect(server_addr, Duration::from_secs(3))
                .await
                .expect("concurrent uTP connect ok");
            let send_data: Vec<u8> = (0..payload_len)
                .map(|i| ((i.wrapping_mul(idx + 3) + idx * 19) % 251) as u8)
                .collect();
            let expected_reply: Vec<u8> = send_data.iter().map(|b| !b).collect();

            timeout(Duration::from_secs(5), stream.write_all(&send_data))
                .await
                .expect("client write timed out")
                .expect("client write ok");
            stream.shutdown().await.expect("client shutdown ok");

            let mut recv_data = Vec::new();
            timeout(Duration::from_secs(5), stream.read_to_end(&mut recv_data))
                .await
                .expect("client read timed out")
                .expect("client read ok");
            assert_eq!(
                recv_data, expected_reply,
                "stream {idx} payload must not be corrupted by concurrent streams or DHT packets"
            );
        }));
    }

    for t in client_tasks {
        t.await.expect("client transfer task ok");
    }
    dht_task.await.expect("dht task ok");
    let mut server_accept = server_echo.await.expect("server echo join ok");

    // Verify all 5 KRPC DHT packets arrived intact on the DHT channel.
    let mut received_dht = Vec::with_capacity(dht_packets.len());
    for _ in 0..dht_packets.len() {
        let (pkt, src) = timeout(Duration::from_secs(2), dht_rx.recv())
            .await
            .expect("DHT forward timed out")
            .expect("expected forwarded DHT packet");
        assert_eq!(src, dht_sender_addr);
        received_dht.push(pkt);
    }
    assert_eq!(received_dht, dht_packets);

    // Verify uTP WireCounters recorded header/control overhead on both sides.
    let (srv_rx, srv_tx) = server_wire.take();
    let (cli_rx, cli_tx) = client_wire.take();
    assert!(
        srv_rx > 0 && srv_tx > 0,
        "server uTP wire counters must track overhead: rx={srv_rx}, tx={srv_tx}"
    );
    assert!(
        cli_rx > 0 && cli_tx > 0,
        "client uTP wire counters must track overhead: rx={cli_rx}, tx={cli_tx}"
    );

    // 2. Verify PeerConnection::transport_kind() reports "uTP" for uTP and "TCP" for TCP,
    //    and PeerConnection::attach_wire_counters accounts for handshake + protocol overhead.
    let info_hash = InfoHash([0x42; 20]);
    let peer_a = *b"-PC0001-CHARUTPA0001";
    let peer_b = *b"-PC0001-CHARUTPB0001";

    let utp_server_task = tokio::spawn(async move {
        let s = timeout(Duration::from_secs(2), server_accept.recv())
            .await
            .unwrap()
            .unwrap();
        let mut conn = PeerConnection::accept_stream(PeerStream::Utp(s), info_hash, peer_b)
            .await
            .expect("uTP PeerConnection accept ok");
        assert_eq!(conn.transport_kind(), "uTP");
        let msg = conn.recv().await.expect("recv Have over uTP");
        assert_eq!(msg, PeerMessage::Have(7));
    });

    let mut utp_client_conn = PeerConnection::connect_utp(
        &client_mux,
        server_addr,
        info_hash,
        peer_a,
        Duration::from_secs(3),
    )
    .await
    .expect("uTP PeerConnection connect ok");
    assert_eq!(utp_client_conn.transport_kind(), "uTP");
    let conn_wire = Arc::new(WireCounters::new());
    utp_client_conn.attach_wire_counters(Arc::clone(&conn_wire));
    utp_client_conn
        .send(&PeerMessage::Have(7))
        .await
        .expect("send Have over uTP");
    utp_server_task.await.unwrap();

    let (utp_proto_rx, utp_proto_tx) = conn_wire.take();
    // 68-byte BEP 3 handshake rx/tx + 9-byte Have frame tx.
    assert_eq!(utp_proto_rx, 68);
    assert_eq!(utp_proto_tx, 68 + 9);
    // And the underlying UtpMux WireCounters also recorded the uTP headers/control frames.
    let (utp_mux_rx, utp_mux_tx) = client_wire.take();
    assert!(utp_mux_rx >= HEADER_LEN as u64 && utp_mux_tx >= HEADER_LEN as u64);

    // TCP PeerConnection transport_kind() == "TCP".
    let tcp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tcp_addr = tcp_listener.local_addr().unwrap();
    let tcp_server = tokio::spawn(async move {
        let (sock, _) = tcp_listener.accept().await.unwrap();
        let conn = PeerConnection::accept(sock, info_hash, peer_b)
            .await
            .expect("TCP PeerConnection accept ok");
        assert_eq!(conn.transport_kind(), "TCP");
    });
    let tcp_client = PeerConnection::connect(tcp_addr, info_hash, peer_a)
        .await
        .expect("TCP PeerConnection connect ok");
    assert_eq!(tcp_client.transport_kind(), "TCP");
    tcp_server.await.unwrap();

    client_mux.shutdown();
    server_mux.shutdown();
}
