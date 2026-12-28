//! Media declaration and controls for producer and consumer routes.
//!
//! [`lifecycle`] pairs [`negotiator`](super::super::negotiator) SDP staging
//! with media and route registration or removal in
//! [`PacketLoopState`](crate::state::PacketLoopState).
//! [`negotiator`](super::super::negotiator) owns offer creation and answer
//! application.
//!
//! [`responses`] handles media batches and relay commands.
//! Receiver bandwidth targets use [`super::bwe`]. Keyframe feedback uses shared
//! [`recovery`](crate::recovery) dispatch.

#[cfg(test)]
#[expect(non_snake_case, reason = "test modules map to local TESTS directories")]
mod TESTS;
mod lifecycle;
mod responses;

use o_sfu_router::rtp::MediaStream as RouterRtpParameters;
use str0m::media::MediaKind;

use super::super::commands::RemoteSourceControl;
use crate::{SourceSyncPolicy, TransportSessionKey, TransportSourceKey};

pub(super) struct AddSendMediaRequest<'a> {
    pub consumer_key: &'a TransportSessionKey,
    pub media_kind: MediaKind,
    pub source: &'a TransportSourceKey,
    pub sync: SourceSyncPolicy,
    pub remote_source_control: Option<RemoteSourceControl>,
    pub consumer_rtp_parameters: &'a RouterRtpParameters,
    pub active: bool,
}

pub(super) use self::lifecycle::{
    worker_add_recv_media, worker_add_send_media, worker_remove_media,
};
pub(crate) use self::responses::apply_route_control_request;
pub use self::responses::{apply_consumer_follow_ups, apply_media_control_batch};
