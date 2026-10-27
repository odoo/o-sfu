use std::io::Read;

use super::*;
use crate::stream_decoder;

/// Feeds `chunk` to the decoder the way a socket would: through [`TurnFrameDecoder::feed_with`].
fn feed_chunk(decoder: &mut TurnFrameDecoder, chunk: &[u8]) {
    let mut source = chunk;
    while !source.is_empty() {
        decoder
            .feed_with(|buf| source.read(buf))
            .expect("reading from a slice cannot fail");
    }
}

/// Builds a valid [`FrameKind::ChannelData`] message. Payload bytes are filled with 1 and
/// padded with 0 to the next multiple of 4, as described by the RFC.
fn build_channel_data_message(payload_length: u16) -> Vec<u8> {
    let mut message = [16384u16.to_be_bytes(), payload_length.to_be_bytes()].concat();
    message.resize(message.len() + usize::from(payload_length), 1);
    message.resize(message.len().next_multiple_of(4), 0);
    message
}

/// Builds a valid STUN message. Body bytes are filled with 1. `body_length` *MUST* be a
/// multiple of 4, as described by the RFC.
fn build_stun_message(body_length: u16) -> Vec<u8> {
    assert!(
        body_length.is_multiple_of(4),
        "STUN body length should be a multiple of 4"
    );
    // STUN message type (2) / Body length (2) / Magic cookie (4) / Transaction ID (12)
    let mut message = [
        &1u16.to_be_bytes()[..],
        &body_length.to_be_bytes()[..],
        &0x2112_A442u32.to_be_bytes()[..],
        &[7u8; 12][..],
    ]
    .concat();
    message.resize(message.len() + usize::from(body_length), 1);
    message
}

/// Converts a slice of [`TurnFrame`] into a byte vector.
fn frames_to_byte_vec(frames: &[TurnFrame]) -> Vec<u8> {
    frames
        .iter()
        .flat_map(|f| match f {
            TurnFrame::ChannelData(bytes) | TurnFrame::Stun(bytes) => bytes,
        })
        .copied()
        .collect()
}

/// Feeds `chunks` one after the other, draining the decoder after each, and asserts the
/// decoded frames are `expected_frames` with no byte left in the decoder.
#[track_caller]
fn assert_decodes(name: &str, chunks: &[&[u8]], expected_frames: &[TurnFrame]) {
    let mut decoder = TurnFrameDecoder::new();
    let mut frames = Vec::new();
    for chunk in chunks {
        feed_chunk(&mut decoder, chunk);
        for frame in decoder.by_ref() {
            frames.push(frame.expect("frame should be valid"));
        }
    }
    assert_eq!(
        frames, expected_frames,
        "case: {name} (Chunks => TurnFrame)."
    );
    assert!(
        decoder.is_empty(),
        "case: {name} (bytes left in the decoder)"
    );
}

#[test]
fn channel_data_padding_keeps_frames_aligned() {
    // Payload lengths 0 to 3 cover every padding size (0 to 3). The frames are sent back
    // to back: a wrong padding size would misalign every frame after it.
    let frames = [
        TurnFrame::ChannelData(build_channel_data_message(0)),
        TurnFrame::ChannelData(build_channel_data_message(1)),
        TurnFrame::ChannelData(build_channel_data_message(2)),
        TurnFrame::ChannelData(build_channel_data_message(3)),
        TurnFrame::Stun(build_stun_message(0)),
    ];
    assert_decodes(
        "ChannelData payload 0 to 3 then STUN",
        &[&frames_to_byte_vec(&frames)],
        &frames,
    );
}

#[test]
fn chunked_streams_round_trip_through_frames() {
    // Splitting at every offset covers every boundary: inside a header, between header and
    // body, before the padding, between the two frames, and both frames in one chunk.
    let frames = [
        TurnFrame::ChannelData(build_channel_data_message(3)),
        TurnFrame::Stun(build_stun_message(4)),
    ];
    let wire = frames_to_byte_vec(&frames);
    for split in 0..=wire.len() {
        assert_decodes(
            &format!("Split at byte {split}"),
            &[&wire[..split], &wire[split..]],
            &frames,
        );
    }
    let frames = [TurnFrame::ChannelData(build_channel_data_message(258))];
    assert_decodes(
        "Length spanning two bytes",
        &[&frames_to_byte_vec(&frames)],
        &frames,
    );
    let max_size_frame = build_channel_data_message(4092);
    assert_eq!(max_size_frame.len(), MAX_FRAME_SIZE);
    let frames = [
        TurnFrame::ChannelData(build_channel_data_message(3)),
        TurnFrame::ChannelData(max_size_frame),
    ];
    let wire = frames_to_byte_vec(&frames);
    assert!(wire.len() > stream_decoder::DECODER_CHUNK_SIZE);
    assert_decodes(
        "Frame of the maximum size needing several reads",
        &[&wire],
        &frames,
    );
}

#[test]
fn invalid_headers_are_rejected_by_next() {
    let cases = [
        (
            "Unknown first byte",
            vec![128],
            TurnFramingError::UnknownHeader(128),
        ),
        (
            "STUN body length not a multiple of 4",
            [[0, 1], 5u16.to_be_bytes()].concat(),
            TurnFramingError::StunLengthNotAligned,
        ),
        (
            "STUN frame over the maximum size",
            [[0, 1], 4080u16.to_be_bytes()].concat(),
            TurnFramingError::FrameTooLarge,
        ),
        (
            "ChannelData frame over the maximum size",
            [16384u16.to_be_bytes(), 4093u16.to_be_bytes()].concat(),
            TurnFramingError::FrameTooLarge,
        ),
    ];
    for (name, header, error) in cases {
        let expected = Some(Err(error));
        let mut decoder = TurnFrameDecoder::new();
        feed_chunk(&mut decoder, &header);
        assert_eq!(decoder.next(), expected, "case: {name}");
        feed_chunk(&mut decoder, &build_channel_data_message(3));
        assert_eq!(
            decoder.next(),
            expected,
            "case: {name} (after a valid frame)"
        );
    }
}
