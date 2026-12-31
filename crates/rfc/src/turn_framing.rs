//! Framing of TURN messages over a stream transport (TCP, or TLS terminated upstream).
//! - STUN messages: <https://www.rfc-editor.org/rfc/rfc8489.html#section-5>
//! - `ChannelData` messages: <https://www.rfc-editor.org/rfc/rfc8656.html#name-the-channeldata-message>

use std::{
    collections::VecDeque,
    iter,
    net::{IpAddr, SocketAddr},
};

use thiserror::Error;

use crate::stream_decoder::{Decoded, FrameCodec, StreamDecoder};

const STUN_HEADER_LENGTH: usize = 20;
const CHANNEL_DATA_HEADER_LENGTH: usize = 4;
/// Largest accepted frame, header and padding included. The decoder buffers whole frames, so
/// this bounds what a peer can make us hold.
pub const MAX_FRAME_SIZE: usize = 4096;

const DATA_INDICATION: u16 = 0x0017;
const XOR_PEER_ADDRESS: u16 = 0x0012;
const DATA: u16 = 0x0013;

#[derive(Debug, Error, PartialEq)]
pub enum TurnFramingError {
    #[error("frame exceeds the maximum size")]
    FrameTooLarge,
    #[error("first byte {0} is neither STUN nor ChannelData")]
    UnknownHeader(u8),
}

#[derive(PartialEq, Debug)]
pub enum TurnFrame {
    /// Raw bytes of a STUN message, header included.
    Stun(Vec<u8>),
    ChannelData {
        channel: u16,
        payload: Vec<u8>,
    },
}

pub type TurnFrameDecoder = StreamDecoder<TurnCodec>;

/// Tells frames apart by their first byte: <https://www.rfc-editor.org/rfc/rfc7983.html#section-7>
#[derive(Debug)]
pub struct TurnCodec;

impl FrameCodec for TurnCodec {
    type Frame = TurnFrame;
    type Error = TurnFramingError;

    fn try_decode(unread: &[u8]) -> Decoded<TurnFrame, TurnFramingError> {
        let &[byte_1, byte_2, length_1, length_2] = unread.first_chunk()?;
        let (is_stun, header_length) = match byte_1 {
            0..=3 => (true, STUN_HEADER_LENGTH),
            64..=79 => (false, CHANNEL_DATA_HEADER_LENGTH),
            _ => return Some(Err(TurnFramingError::UnknownHeader(byte_1))),
        };
        let message_length = header_length + usize::from(u16::from_be_bytes([length_1, length_2]));
        let frame_length = message_length.next_multiple_of(4);
        if frame_length > MAX_FRAME_SIZE {
            return Some(Err(TurnFramingError::FrameTooLarge));
        }
        let message = unread.get(..frame_length)?.get(..message_length)?;
        let frame = if is_stun {
            TurnFrame::Stun(message.to_vec())
        } else {
            TurnFrame::ChannelData {
                channel: u16::from_be_bytes([byte_1, byte_2]),
                payload: message.get(header_length..)?.to_vec(),
            }
        };
        Some(Ok((frame, frame_length)))
    }
}

/// Appends to `outgoing` a packet relayed from `peer_addr` to the client: on the `channel` it
/// bound to this peer, in a Data indication without one.
///
/// # Errors
///
/// [`TurnFramingError::FrameTooLarge`] when the packet doesn't fit, nothing is appended.
pub fn encode_packet(
    outgoing: &mut VecDeque<u8>,
    peer_addr: SocketAddr,
    channel: Option<u16>,
    packet: &[u8],
) -> Result<(), TurnFramingError> {
    // The transaction id is left at zero: nothing answers an indication.
    const COOKIE_AND_ID: u128 = 0x2112_A442 << 96;
    let to_field = |length| u16::try_from(length).map_err(|_error| TurnFramingError::FrameTooLarge);

    let packet_length = to_field(packet.len())?;
    let padded_length = packet.len().next_multiple_of(4);
    if let Some(channel) = channel {
        extend_with_fields(outgoing, [channel, packet_length]);
    } else {
        let (family, ip_length, ip) = match peer_addr.ip() {
            IpAddr::V4(ip) => (1, 4_u16, u128::from(ip.to_bits()) << 96),
            IpAddr::V6(ip) => (2, 16, ip.to_bits()),
        };
        let ip = (ip ^ COOKIE_AND_ID).to_be_bytes();
        let ip = ip.iter().take(ip_length.into());
        let port = peer_addr.port() ^ 0x2112;
        // Both attributes start with a type and a length, 4 bytes together.
        let attributes_length = to_field(4 + 4 + ip.len() + 4 + padded_length)?;
        extend_with_fields(outgoing, [DATA_INDICATION, attributes_length]);
        outgoing.extend(COOKIE_AND_ID.to_be_bytes());
        extend_with_fields(outgoing, [XOR_PEER_ADDRESS, 4 + ip_length, family, port]);
        outgoing.extend(ip);
        extend_with_fields(outgoing, [DATA, packet_length]);
    }
    outgoing.extend(packet);
    outgoing.extend(iter::repeat_n(0, padded_length - packet.len()));
    Ok(())
}

fn extend_with_fields<const N: usize>(outgoing: &mut VecDeque<u8>, fields: [u16; N]) {
    outgoing.extend(fields.map(u16::to_be_bytes).as_flattened());
}

#[cfg(test)]
#[path = "TESTS/turn_framing.rs"]
mod tests;
