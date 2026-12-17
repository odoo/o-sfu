//! Codec-neutral packet inspection, projection and rewrite facade.

use o_sfu_router::rtp::MediaStream;
use str0m::media::Pt;

use super::vp8;
use crate::negotiator;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PacketInspector {
    vp8_payload_types: (u64, u64),
}

impl PacketInspector {
    pub(crate) fn from_parameters(parameters: &MediaStream) -> Self {
        Self {
            vp8_payload_types: negotiator::vp8_payload_type_mask(parameters),
        }
    }

    pub(crate) fn inspect(&self, payload_type: Pt, payload: &[u8], has_rid: bool) -> Packet {
        if !negotiator::vp8_payload_type_matches(self.vp8_payload_types, payload_type) {
            return Packet::default();
        }
        Packet {
            vp8: vp8::Packet::inspect(payload, has_rid),
        }
    }

    /// Returns whether no codec configuration is retained.
    ///
    /// Source pruning uses this, not `decoder_refresh_is_observable`, which is
    /// codec policy and stays VP8-only when other codecs are inspected.
    pub(crate) fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    pub(crate) fn decoder_refresh_is_observable(&self) -> bool {
        self.vp8_payload_types != (0, 0)
    }
}

/// Returns whether a destination may wait for an observable refresh.
///
/// Only negotiated VP8 is gated. Opaque codecs must forward immediately and use
/// keyframe requests as bounded hints because the packet path cannot prove their
/// completion. VP8 refresh detection follows
/// [RFC 7741 section 4.3](https://www.rfc-editor.org/rfc/rfc7741.html#section-4.3).
pub(crate) fn requires_decoder_refresh(parameters: &MediaStream, payload_type: Option<Pt>) -> bool {
    payload_type.is_some_and(|payload_type| {
        negotiator::vp8_payload_types(parameters).any(|candidate| candidate == payload_type)
    })
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Packet {
    vp8: vp8::Packet,
}

impl Packet {
    pub(crate) const fn decoder_refresh(&self) -> bool {
        self.vp8.decoder_refresh()
    }

    pub(crate) const fn identity(&self) -> PacketIdentity {
        PacketIdentity {
            vp8: self.vp8.identity(),
        }
    }

    /// `None` forwards the source payload descriptor unchanged.
    pub(crate) fn rewrite(&self, projected: PacketIdentity) -> Option<vp8::Rewrite> {
        self.vp8.rewrite(projected.vp8)
    }
}

/// Codec counters of one packet, as sent by the source or as projected for a
/// receiver by [`Projection`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PacketIdentity {
    vp8: vp8::Identity,
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Projection {
    vp8: vp8::Projection,
}

impl Projection {
    // Keep the caller's constant reanchor choice visible to VP8 projection.
    #[inline]
    pub(crate) fn project(&mut self, identity: PacketIdentity, reanchor: bool) -> PacketIdentity {
        PacketIdentity {
            vp8: if reanchor {
                self.vp8.reanchor(identity.vp8)
            } else {
                self.vp8.project(identity.vp8)
            },
        }
    }
}
