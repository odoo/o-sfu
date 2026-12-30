//! Incremental decoding of frames from a byte stream, shared by the stream framings: the
//! decoder buffers the bytes, a [`FrameCodec`] finds the frame boundaries.

use std::{io::Result as IoResult, marker::PhantomData, ops::Range};

pub(crate) const DECODER_CHUNK_SIZE: usize = 4096;

pub type Decoded<Frame, Error> = Option<Result<(Frame, usize), Error>>;

/// How a stream framing finds the boundary of the next frame.
pub trait FrameCodec {
    type Frame;
    type Error;

    /// Decodes the first frame of `unread`.
    fn try_decode(unread: &[u8]) -> Decoded<Self::Frame, Self::Error>;
}

/// Incremental decoder of frames: bytes go in through [`StreamDecoder::feed_with`], frames
/// come out by iterating.
///
/// Drain the iterator after each feed, otherwise decoded frames accumulate in the buffer.
///
/// On error the stream is desynchronized and cannot be recovered: no byte is consumed, so
/// every further call returns the same error. Close the stream.
pub struct StreamDecoder<C> {
    buffer: Vec<u8>,
    unread: Range<usize>,
    codec: PhantomData<C>,
}

impl<C> Default for StreamDecoder<C> {
    fn default() -> Self {
        Self {
            buffer: Vec::new(),
            unread: 0..0,
            codec: PhantomData,
        }
    }
}

impl<C: FrameCodec> StreamDecoder<C> {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Lends buffer space to `f` to **directly** feed bytes into the decoder. The bytes
    /// are parsed into frames by [`StreamDecoder::next`].
    ///
    /// Returns what `f` returned, `Ok(0)` means EOF.
    ///
    /// # Errors
    ///
    /// Returns the error of `f` unchanged, and no bytes are kept.
    pub fn feed_with(&mut self, f: impl FnOnce(&mut [u8]) -> IoResult<usize>) -> IoResult<usize> {
        self.buffer.copy_within(self.unread.clone(), 0);
        self.unread = 0..self.unread.len();
        let chunk_end = self.unread.end + DECODER_CHUNK_SIZE;
        self.buffer.resize(self.buffer.len().max(chunk_end), 0);
        let chunk = self
            .buffer
            .get_mut(self.unread.end..chunk_end)
            .unwrap_or_default();
        let bytes_read = f(chunk)?;
        self.unread.end += bytes_read.min(DECODER_CHUNK_SIZE);
        Ok(bytes_read)
    }
}

impl<C: FrameCodec> Iterator for StreamDecoder<C> {
    type Item = Result<C::Frame, C::Error>;

    fn next(&mut self) -> Option<Self::Item> {
        let decoded = C::try_decode(self.buffer.get(self.unread.clone())?)?;
        Some(decoded.map(|(frame, length)| {
            self.unread.start += length;
            frame
        }))
    }
}
