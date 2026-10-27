//! Framing of TURN messages over a stream transport (TCP, or TLS terminated upstream).
//! - STUN messages: <https://www.rfc-editor.org/rfc/rfc8489.html#section-5>
//! - `ChannelData` messages: <https://www.rfc-editor.org/rfc/rfc8656.html#name-the-channeldata-message>
//!
//! Only these two message kinds are needed by a client that allocates, binds a channel and
//! relays media, so nothing else is recognised.

use thiserror::Error;

use crate::stream_decoder::{Decoded, FrameCodec, StreamDecoder};

const STUN_HEADER_LENGTH: usize = 20;
const CHANNEL_DATA_HEADER_LENGTH: usize = 4;
/// Largest frame the decoder accepts, in bytes, header and padding included.
///
/// The decoder buffers a whole frame before returning it, so this is the most a peer can make
/// us hold.
pub const MAX_FRAME_SIZE: usize = 4096;

/// Which kind of message a frame holds, inferred from its first byte.
#[derive(Debug, Copy, Clone)]
enum FrameKind {
    Stun,
    ChannelData,
}

#[derive(Debug, Error, PartialEq)]
pub enum TurnFramingError {
    #[error("frame exceeds the maximum size")]
    FrameTooLarge,
    #[error("first byte {0} is neither STUN nor ChannelData")]
    UnknownHeader(u8),
    #[error("STUN message length must be a multiple of 4")]
    StunLengthNotAligned,
}

/// A complete message read from the stream, as raw bytes.
#[derive(PartialEq, Debug)]
pub enum TurnFrame {
    Stun(Vec<u8>),
    ChannelData(Vec<u8>),
}

/// Incremental decoder of TURN frames (STUN and `ChannelData`), see [`StreamDecoder`].
///
/// A single frame is bounded by [`MAX_FRAME_SIZE`]. A larger frame, an unknown first byte or
/// a misaligned STUN length is an error.
pub type TurnFrameDecoder = StreamDecoder<TurnCodec>;

/// Finds TURN frames, the kind is inferred from the first byte as described by RFC 7983
/// section 7 (<https://www.rfc-editor.org/rfc/rfc7983.html#section-7>). Any other byte is
/// rejected.
#[derive(Debug)]
pub struct TurnCodec;

impl FrameCodec for TurnCodec {
    type Frame = TurnFrame;
    type Error = TurnFramingError;

    fn try_decode(unread: &[u8]) -> Decoded<TurnFrame, TurnFramingError> {
        let &first_byte = unread.first()?;
        let kind = match first_byte {
            0..=3 => FrameKind::Stun,
            64..=79 => FrameKind::ChannelData,
            _ => {
                return Some(Err(TurnFramingError::UnknownHeader(first_byte)));
            }
        };
        let &[_, _, len_1, len_2] = unread.first_chunk::<4>()?;
        let raw_len = u16::from_be_bytes([len_1, len_2]);
        let total_length = match kind {
            FrameKind::Stun => {
                if raw_len % 4 != 0 {
                    return Some(Err(TurnFramingError::StunLengthNotAligned));
                }
                STUN_HEADER_LENGTH + usize::from(raw_len)
            }
            FrameKind::ChannelData => {
                let unpadded = CHANNEL_DATA_HEADER_LENGTH + usize::from(raw_len);
                unpadded.next_multiple_of(4)
            }
        };
        if total_length > MAX_FRAME_SIZE {
            return Some(Err(TurnFramingError::FrameTooLarge));
        }
        let payload = unread.get(..total_length)?;
        let frame = match kind {
            FrameKind::Stun => TurnFrame::Stun(payload.to_vec()),
            FrameKind::ChannelData => TurnFrame::ChannelData(payload.to_vec()),
        };
        Some(Ok((frame, total_length)))
    }
}

#[cfg(test)]
#[path = "TESTS/turn_framing.rs"]
mod tests;
