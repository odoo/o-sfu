use std::io::Read;

use super::*;

const CHANNEL: u16 = 0x4000;

/// A `ChannelData` frame and its bytes on the wire, padded with 0 to a multiple of 4.
fn channel_data(payload_length: u16) -> (TurnFrame, Vec<u8>) {
    let (channel, payload) = (CHANNEL, vec![1; payload_length.into()]);
    let mut wire = [channel, payload_length].map(u16::to_be_bytes).concat();
    wire.extend(&payload);
    wire.resize(wire.len().next_multiple_of(4), 0);
    (TurnFrame::ChannelData { channel, payload }, wire)
}

/// A STUN frame and its bytes on the wire. Only the start of the header matters here.
fn stun(body_length: u16) -> (TurnFrame, Vec<u8>) {
    let mut wire = [1, body_length].map(u16::to_be_bytes).concat();
    wire.resize(STUN_HEADER_LENGTH + usize::from(body_length), 1);
    (TurnFrame::Stun(wire.clone()), wire)
}

fn decode(chunks: &[&[u8]]) -> Result<Vec<TurnFrame>, TurnFramingError> {
    let mut decoder = TurnFrameDecoder::new();
    let mut frames = Vec::new();
    for mut chunk in chunks.iter().copied() {
        while !chunk.is_empty() {
            decoder
                .feed_with(|buffer| chunk.read(buffer))
                .expect("reading from a slice cannot fail");
            for frame in decoder.by_ref() {
                frames.push(frame?);
            }
        }
    }
    Ok(frames)
}

#[track_caller]
fn assert_encodes(name: &str, peer_addr: &str, channel: Option<u16>, packet: &[u8], wire: &[u8]) {
    let mut outgoing = VecDeque::new();
    let peer_addr = peer_addr.parse().expect("address should parse");
    encode_packet(&mut outgoing, peer_addr, channel, packet).expect("packet should fit");
    assert_eq!(outgoing, wire, "case: {name}");
}

#[test]
fn frames_are_decoded_wherever_the_stream_is_split() {
    // Payloads of 0 to 3 bytes cover every padding. A wrong one misaligns the next frame.
    let (frames, wire): (Vec<_>, Vec<_>) = [
        channel_data(0),
        channel_data(1),
        channel_data(2),
        channel_data(3),
        stun(0),
        channel_data(258),
        stun(4),
    ]
    .into_iter()
    .unzip();
    let wire = wire.concat();
    for split in 0..=wire.len() {
        let (head, tail) = wire.split_at(split);
        assert_eq!(
            decode(&[head, tail]).as_ref(),
            Ok(&frames),
            "split at {split}"
        );
    }
}

#[test]
fn invalid_frames_are_rejected() {
    let (largest, wire) = channel_data(4092);
    assert_eq!(wire.len(), MAX_FRAME_SIZE);
    assert_eq!(decode(&[&wire]), Ok(vec![largest]));
    for (name, wire, error) in [
        (
            "ChannelData over the maximum once padded",
            channel_data(4093).1,
            TurnFramingError::FrameTooLarge,
        ),
        (
            "STUN over the maximum",
            stun(4080).1,
            TurnFramingError::FrameTooLarge,
        ),
        (
            "TLS handshake that skipped the terminator",
            vec![22, 3, 1, 2],
            TurnFramingError::UnknownHeader(22),
        ),
    ] {
        assert_eq!(decode(&[&wire]), Err(error), "case: {name}");
    }
}

#[test]
fn packets_are_encoded_for_their_peer() {
    // The addresses of the examples of RFC 5769 section 2, XORed as described there.
    const IPV4: &str = "192.0.2.1:32853";
    const IPV6: &str = "[2001:db8:1234:5678:11:2233:4455:6677]:32853";
    assert_encodes(
        "Channel, padded",
        IPV4,
        Some(CHANNEL),
        &[1; 5],
        &channel_data(5).1,
    );
    assert_encodes(
        "Channel, no padding needed",
        IPV4,
        Some(CHANNEL),
        &[1; 4],
        &channel_data(4).1,
    );
    let header = |length| [&[0, 0x17, 0, length, 0x21, 0x12, 0xa4, 0x42][..], &[0; 12]].concat();
    let data = b"\0\x13\0\x05hello\0\0\0";
    let ipv4 = &[0, 0x12, 0, 8, 0, 1, 0xa1, 0x47, 0xe1, 0x12, 0xa6, 0x43];
    assert_encodes(
        "Indication, IPv4",
        IPV4,
        None,
        b"hello",
        &[&header(24)[..], ipv4, data].concat(),
    );
    let ipv6 = &[
        0, 0x12, 0, 20, 0, 2, 0xa1, 0x47, 0x01, 0x13, 0xa9, 0xfa, 0x12, 0x34, 0x56, 0x78, 0, 0x11,
        0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
    ];
    assert_encodes(
        "Indication, IPv6",
        IPV6,
        None,
        b"hello",
        &[&header(36)[..], ipv6, data].concat(),
    );
}
