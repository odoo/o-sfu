//! Codec-specific RTP packet inspection, projection and rewrite.
//!
//! [`packet`] keeps codec-specific packet inspection and receiver identity
//! projection below the room source graph and video policy. SDP codec
//! capabilities, profiles, simulcast and repair live in [`crate::negotiator`].

mod packet;
mod vp8;

pub(super) use packet::{
    Packet, PacketIdentity, PacketInspector, Projection, requires_decoder_refresh,
};
