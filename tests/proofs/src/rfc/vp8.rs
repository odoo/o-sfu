//! VP8 keyframe-prefix detection specification for RFC 7741 and RFC 6386.
//!
//! [`production::payload_starts_keyframe`] checks whether a VP8 RTP codec
//! payload starts partition 0 with valid keyframe sync code and nonzero
//! dimensions. Packet gates and decoder-refresh tracking rely on this check:
//! false positives switch consumers onto interframes or corrupted headers and
//! stall video, while false negatives block recovery on valid keyframes with
//! extended descriptors.
//!
//! ```text
//! Maximum 16-byte decision window (6 descriptor + 10 frame prefix)
//!
//! +------------------+-----------------------------------+
//! | RFC 7741 desc    | Optional extension bytes (X = 1)  |
//! | S=1, PartID=0    | [ext] [PicID 1..2] [TL0] [T/K]    |
//! | 1 byte           | 0..=5 bytes (L=1 requires T=1)    |
//! +------------------+-----------------------------------+
//!                                                        |
//!                                                        v
//! +----------------+-------------------+-----------------+-----------------+
//! | Frame tag (3B) | Sync code (3B)    | Width (2B LE)   | Height (2B LE)  |
//! | P=0, ver<=3    | 0x9d 0x01 0x2a    | (w & 0x3fff)!=0 | (h & 0x3fff)!=0 |
//! +----------------+-------------------+-----------------+-----------------+
//! ```
//!
//! # Assumptions and exclusions
//!
//! - Input is the codec payload slice after RTP fixed header, CSRC list and
//!   header extensions.
//! - Payloads beyond 16 bytes cannot change
//!   [`production::payload_starts_keyframe`] because RFC 7741 descriptors take
//!   at most 6 bytes and keyframe prefix validation reads only 10 frame bytes.
//! - Excludes `str0m` descriptor parsing and rewriting, temporal-layer values
//!   (`TID`, `Y`, `KEYIDX`), VP8 decoding beyond 10 frame bytes and RTP
//!   framing.

use o_sfu_rfc::rtp::vp8 as production;

#[cfg(not(kani))]
use crate::kani_stub as kani;

/// Independent RFC 7741 and RFC 6386 verdict for keyframe-prefix detection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Model {
    /// True when payload starts partition 0 with valid keyframe prefix bytes.
    pub starts_keyframe: bool,
}

impl Model {
    /// Applies [`Self::is_keyframe_prefix`] to the output of
    /// [`Self::frame_payload`].
    #[must_use]
    pub fn from_frame(frame: Option<&[u8]>) -> Self {
        Self {
            starts_keyframe: frame.is_some_and(Self::is_keyframe_prefix),
        }
    }

    /// Maps [`production::payload_starts_keyframe`] output into [`Model`].
    #[must_use]
    pub const fn snapshot(starts_keyframe: bool) -> Self {
        Self { starts_keyframe }
    }

    /// Extracts VP8 frame bytes after RFC 7741 descriptor fields independently
    /// from production helpers.
    ///
    /// Returns `None` when `S=0`, `PartID != 0`, `L=1` without `T=1`, truncated
    /// extensions or empty trailing frame.
    #[must_use]
    pub fn frame_payload(payload: &[u8]) -> Option<&[u8]> {
        let descriptor = *payload.first()?;
        if descriptor & support::S_BIT == 0 || descriptor & support::PARTITION_ID_MASK != 0 {
            return None;
        }

        let mut offset = 1;
        if descriptor & support::X_BIT != 0 {
            let extension = *payload.get(offset)?;
            offset += 1;
            if extension & support::L_BIT != 0 && extension & support::T_BIT == 0 {
                return None;
            }
            if extension & support::I_BIT != 0 {
                let picture_id = *payload.get(offset)?;
                offset += 1;
                if picture_id & support::LONG_PICTURE_ID_BIT != 0 {
                    payload.get(offset)?;
                    offset += 1;
                }
            }
            if extension & support::L_BIT != 0 {
                payload.get(offset)?;
                offset += 1;
            }
            if extension & (support::T_BIT | support::K_BIT) != 0 {
                payload.get(offset)?;
                offset += 1;
            }
        }

        payload.get(offset..).filter(|frame| !frame.is_empty())
    }

    /// RFC 6386 10-byte header predicate.
    ///
    /// Returns `true` when `len >= 10`, tag bit `P == 0`, version `<= 3`, start
    /// code `0x9d 0x01 0x2a` in `3..6` and 14-bit little-endian dimensions in
    /// `6..10` are nonzero.
    #[must_use]
    pub fn is_keyframe_prefix(frame: &[u8]) -> bool {
        support::has_complete_prefix(frame)
            && support::has_keyframe_type_and_defined_version(frame)
            && support::has_start_code(frame)
            && support::has_nonzero_dimensions(frame)
    }
}

/// Kani symbolic exhaustive-input proof verifying
/// [`production::payload_starts_keyframe`] across lengths 0 through 16 against
/// [`Model::from_frame`] via [`Model::snapshot`], with `kani::cover`
/// reachability checks covering accepted descriptor shapes and rejection
/// classes.
#[cfg_attr(kani, kani::proof)]
#[cfg_attr(not(kani), expect(dead_code, reason = "only Kani calls this harness"))]
fn proves_vp8_keyframe_prefix_matches_rfc_model() {
    let prefix = kani::any::<[u8; support::DECISION_PREFIX_LEN]>();
    let (payload, _) = prefix.split_at(usize::from(kani::any::<u8>() % 17));

    let actual = production::payload_starts_keyframe(payload);
    let frame = Model::frame_payload(payload);
    let expected = Model::from_frame(frame);

    assert_eq!(Model::snapshot(actual), expected);
    support::cover_outcomes(payload, frame, actual);
}

#[doc(hidden)]
mod support {
    #[cfg(not(kani))]
    use crate::kani_stub as kani;

    pub(super) const DECISION_PREFIX_LEN: usize = 16;
    pub(super) const X_BIT: u8 = 0x80;
    pub(super) const S_BIT: u8 = 0x10;
    pub(super) const PARTITION_ID_MASK: u8 = 0x07;
    pub(super) const I_BIT: u8 = 0x80;
    pub(super) const L_BIT: u8 = 0x40;
    pub(super) const T_BIT: u8 = 0x20;
    pub(super) const K_BIT: u8 = 0x10;
    pub(super) const LONG_PICTURE_ID_BIT: u8 = 0x80;
    const INTERFRAME_BIT: u8 = 0x01;
    const VERSION_MASK: u8 = 0x0e;
    const START_CODE: [u8; 3] = [0x9d, 0x01, 0x2a];
    const DIMENSION_MASK: u16 = 0x3fff;

    pub(super) fn cover_outcomes(payload: &[u8], frame: Option<&[u8]>, actual: bool) {
        let descriptor = payload.first().copied().unwrap_or_default();
        let extension = payload.get(1).copied().unwrap_or_default();
        let third = payload.get(2).copied().unwrap_or_default();

        kani::cover(actual && descriptor & X_BIT == 0, "unextended keyframe");
        kani::cover(
            actual
                && descriptor & X_BIT != 0
                && extension & I_BIT != 0
                && third & LONG_PICTURE_ID_BIT == 0,
            "short PictureID keyframe",
        );
        kani::cover(
            actual
                && descriptor & X_BIT != 0
                && extension & I_BIT != 0
                && third & LONG_PICTURE_ID_BIT != 0,
            "long PictureID keyframe",
        );
        kani::cover(
            actual
                && descriptor & X_BIT != 0
                && extension & (I_BIT | L_BIT | T_BIT | K_BIT) == I_BIT | L_BIT | T_BIT | K_BIT
                && third & LONG_PICTURE_ID_BIT != 0,
            "maximum-length descriptor keyframe",
        );
        kani::cover(
            actual
                && descriptor & X_BIT != 0
                && extension & (I_BIT | L_BIT | T_BIT | K_BIT) == K_BIT,
            "KEYIDX-only keyframe",
        );
        kani::cover(
            payload.len() == 1
                && descriptor & (X_BIT | S_BIT) == X_BIT | S_BIT
                && descriptor & PARTITION_ID_MASK == 0
                && !actual,
            "truncated extended descriptor",
        );
        kani::cover(
            payload.len() == DECISION_PREFIX_LEN
                && descriptor & (X_BIT | S_BIT) == X_BIT | S_BIT
                && descriptor & PARTITION_ID_MASK == 0
                && extension & L_BIT != 0
                && extension & T_BIT == 0
                && !actual,
            "TL0PICIDX without TID",
        );

        let Some(bytes) = frame.filter(|bytes| !actual && has_complete_prefix(bytes)) else {
            return;
        };
        kani::cover(
            bytes.first().is_some_and(|tag| tag & INTERFRAME_BIT != 0),
            "interframe",
        );
        kani::cover(
            has_keyframe_type_and_defined_version(bytes)
                && !has_start_code(bytes)
                && has_nonzero_dimensions(bytes),
            "invalid keyframe start code",
        );
        kani::cover(
            has_keyframe_type_and_defined_version(bytes)
                && has_start_code(bytes)
                && !has_nonzero_dimensions(bytes),
            "zero keyframe dimension",
        );
        kani::cover(
            bytes
                .first()
                .is_some_and(|tag| tag & INTERFRAME_BIT == 0 && (tag & VERSION_MASK) >> 1 > 3)
                && has_start_code(bytes)
                && has_nonzero_dimensions(bytes),
            "undefined keyframe version",
        );
    }

    pub(super) fn has_complete_prefix(frame: &[u8]) -> bool {
        frame.len() >= 10
    }

    pub(super) fn has_keyframe_type_and_defined_version(frame: &[u8]) -> bool {
        frame
            .first()
            .is_some_and(|tag| tag & INTERFRAME_BIT == 0 && (tag & VERSION_MASK) >> 1 <= 3)
    }

    pub(super) fn has_start_code(frame: &[u8]) -> bool {
        frame.get(3).copied() == Some(START_CODE[0])
            && frame.get(4).copied() == Some(START_CODE[1])
            && frame.get(5).copied() == Some(START_CODE[2])
    }

    pub(super) fn has_nonzero_dimensions(frame: &[u8]) -> bool {
        let &[_, _, _, _, _, _, w0, w1, h0, h1, ..] = frame else {
            return false;
        };
        let width = u16::from_le_bytes([w0, w1]) & DIMENSION_MASK;
        let height = u16::from_le_bytes([h0, h1]) & DIMENSION_MASK;
        width != 0 && height != 0
    }
}
