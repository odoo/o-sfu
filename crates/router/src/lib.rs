//! Sans-IO room session placement and RTP capability negotiation.
//!
//! Alice, Bob and Carol join a call. Callers commit every connection to router placements
//! with [`Router`], which resolves the media worker that runs it. Room state outside this
//! crate records publishers and receivers.
//!
//! When Alice publishes camera video, the [`negotiation`] module derives RTP parameters
//! for her publication, then matches them separately against the receiver capabilities
//! of Bob and Carol. Every successful match returns compatible RTP parameters as
//! [`MediaStream`](rtp::MediaStream).
//!
//! Both APIs are synchronous and perform no I/O. Callers supply identifiers, choose media
//! workers and set up packet forwarding from the returned workers and RTP parameters.
//! Transport cleanup when removing sessions is up to callers too.
//!
//! ```text
//!     connections and               MediaStream and
//!     router placements             MediaCapabilities
//!              |                          |
//!              v                          v
//! +--------------------- o-sfu-router ---------------------+
//! |            Router                 negotiation          |
//! |       session placement         RTP compatibility      |
//! +------------|--------------------------|----------------+
//!              v                          v
//!        media workers                MediaStream
//! ```
//!
//! # Placements
//!
//! One [`Router`] manages room placements across multiple logical [`RouterId`]s.
//! [`RouterPlacement`](topology::RouterPlacement) maps logical routers to
//! [`MediaWorkerId`] values. Worker selection and load measurements belong to callers.
//! Every admitted user has one current [`ConnectionId`] and home placement.
//!
//! # Use the placement API
//!
//! Start with [`Router::with_placements`] when worker assignments are known.
//! [`Router::new`] accepts only one primary router ID and RTP capabilities, so the first
//! session commit must assign that primary router to some worker. Later commits can add
//! placements but cannot change worker assignments of existing routers.
//!
//! | Operation | Use |
//! | --- | --- |
//! | [`Router::commit_session_placement`] | Register user connections and placements. Committing another connection for the same user replaces the previous session. |
//! | [`Router::committed_media_worker_id`] | Resolve the worker of a connection while it remains current for that user. |
//! | [`Router::retire_committed_placement`] | Remove sessions only while their connection is current. Returns `None` for obsolete connections. |
//! | [`Router::remove_session`] | Remove the current session by user ID. |
//! | [`Router::placement_snapshot`], [`Router::primary_worker`] | Read assigned placements for caller-side worker selection. |
//! | [`Router::rtp_capabilities`] | Read the capability baseline supplied at construction for RTP negotiation. |
//!
//! Mutations fail with [`RouterError`] for duplicate connections, missing sessions or
//! inconsistent placement assignments. IDs come from callers. Use fresh [`ConnectionId`]
//! values for every reconnect.
//!
//! For delayed disconnect handling, pass the original connection ID to
//! [`Router::retire_committed_placement`]. [`Router::remove_session`] targets whichever
//! connection is current. These operations do not close transport sessions or return
//! transport cleanup plans, so callers must save what cleanup needs before removing
//! sessions.
//!
//! ## A receiver reconnects
//!
//! Obsolete connections cannot resolve or retire the replacement session:
//!
//! ```
//! use o_sfu_model::UserId;
//! use o_sfu_router::{
//!     ConnectionId, MediaWorkerId, Router, RouterError, RouterId,
//!     rtp::MediaCapabilities,
//!     topology::{RouterPlacement, RouterPlacements},
//! };
//!
//! # fn main() -> Result<(), RouterError> {
//! let source = RouterPlacement {
//!     router: RouterId(1),
//!     media_worker: MediaWorkerId::from_raw(0),
//! };
//! let destination = RouterPlacement {
//!     router: RouterId(2),
//!     media_worker: MediaWorkerId::from_raw(1),
//! };
//! let mut router = Router::with_placements(
//!     RouterPlacements::new(source, vec![destination]),
//!     MediaCapabilities::default(),
//! );
//! let publisher = UserId::from(1_i64);
//! let receiver = UserId::from(2_i64);
//! let old_connection = ConnectionId::from_raw(20);
//! router.commit_session_placement(&publisher, ConnectionId::from_raw(10), source)?;
//! router.commit_session_placement(&receiver, old_connection, destination)?;
//! assert_eq!(
//!     router.committed_media_worker_id(&receiver, old_connection),
//!     Some(destination.media_worker),
//! );
//!
//! let new_connection = ConnectionId::from_raw(21);
//! router.commit_session_placement(&receiver, new_connection, destination)?;
//! assert_eq!(router.committed_media_worker_id(&receiver, old_connection), None);
//! assert_eq!(router.retire_committed_placement(&receiver, old_connection), None);
//! assert_eq!(
//!     router.retire_committed_placement(&receiver, new_connection),
//!     Some(destination.media_worker),
//! );
//! # Ok(())
//! # }
//! ```
//!
//! The empty capabilities above are enough for placement operations. Media forwarding
//! also requires negotiated RTP parameters and transport setup.
//!
//! # Negotiate RTP parameters
//!
//! [`rtp::MediaCapabilities`] describes supported codecs and header extensions.
//! [`rtp::MediaStream`] describes concrete formats, payload types and stream bindings.
//! Convert transport negotiation results into these types before calling the matching APIs:
//!
//! 1. [`derive_consumable_rtp_parameters`](negotiation::derive_consumable_rtp_parameters)
//!    matches producer formats against router capabilities and maps payload types into the
//!    router's forwarding model. Keep this consumable stream with the publication.
//! 2. [`negotiate_consumer_rtp_parameters`](negotiation::negotiate_consumer_rtp_parameters)
//!    selects compatible formats and feedback for each receiver. Pass the consumable stream
//!    from step 1 and the receiver's capabilities. The result preserves consumable payload types.
//!
//! Negotiation fails with [`RtpNegotiationError`](negotiation::RtpNegotiationError).
//! Producer derivation rejects unsupported media codecs and invalid repair associations.
//! Consumer negotiation rejects receivers with no compatible media codec. See
//! [`negotiation`] for an example with payload-type remapping and retransmission formats.

#![doc(html_root_url = "https://odoo.github.io/o-sfu/")]

mod model;
#[cfg(any(test, feature = "test-support"))]
#[path = "TESTS/test_support/mod.rs"]
pub mod test_support;

/// Logical router, worker and connection identifiers.
///
/// These values identify placement entries. Creating an ID allocates no transport
/// resources.
pub mod ids {
    pub use crate::model::ids::*;
}

/// Codec capabilities and concrete media parameters accepted by [`negotiation`].
///
/// [`MediaCapabilities`](rtp::MediaCapabilities) describes supported codecs and
/// extensions. [`MediaStream`](rtp::MediaStream) describes formats and bindings
/// for negotiated media. SDP parsing and packet rewriting belong to the caller.
pub mod rtp {
    pub use crate::model::{MediaKind, rtp::*};
}

/// Match producer media to router capabilities, then to receiver capabilities.
///
/// Call [`derive_consumable_rtp_parameters`](negotiation::derive_consumable_rtp_parameters)
/// once for a publication, then
/// [`negotiate_consumer_rtp_parameters`](negotiation::negotiate_consumer_rtp_parameters)
/// for each receiver using that consumable stream. These functions return media
/// descriptions without modifying [`Router`] or doing transport I/O.
///
/// # Payload-type remapping
///
/// Here the producer uses payload types 96 and 97, while the router uses 100 and
/// 101. Derivation resolves the repair association even though RTX appears before
/// VP8 in the producer formats. Consumer negotiation preserves the mapped pair.
///
/// ```
/// # use o_sfu_rfc::rtp::{
/// #     CodecName, RTP_VIDEO_CLOCK_RATE_HZ as VIDEO_CLOCK_RATE_HZ, codec_name, fmtp,
/// # };
/// # use o_sfu_router::{
/// #     MediaKind,
/// #     negotiation::{
/// #         RtpNegotiationError, derive_consumable_rtp_parameters,
/// #         negotiate_consumer_rtp_parameters,
/// #     },
/// #     rtp::{
/// #         MediaCapabilities, MediaCodecCapability, MediaFormat, MediaStream, PayloadType,
/// #         RtcpFeedback, RtcpFeedbackKind,
/// #     },
/// # };
/// # fn main() -> Result<(), RtpNegotiationError> {
/// let producer = MediaStream::new(
///     vec![
///         MediaFormat::new(MediaKind::Video, CodecName::Rtx, PayloadType::new(97), VIDEO_CLOCK_RATE_HZ)
///             .with_parameter(fmtp::RTX_ASSOCIATION, "96"),
///         MediaFormat::new(MediaKind::Video, CodecName::Vp8, PayloadType::new(96), VIDEO_CLOCK_RATE_HZ)
///             .with_rtcp_feedback(RtcpFeedback::new(RtcpFeedbackKind::Nack, None)),
///     ],
///     vec![],
///     vec![],
/// );
/// let router = MediaCapabilities::new(
///     vec![
///         MediaCodecCapability::new(MediaKind::Video, CodecName::Vp8, VIDEO_CLOCK_RATE_HZ)
///             .with_payload_type(PayloadType::new(100))
///             .with_rtcp_feedback(RtcpFeedback::new(RtcpFeedbackKind::Nack, None)),
///         MediaCodecCapability::new(MediaKind::Video, CodecName::Rtx, VIDEO_CLOCK_RATE_HZ)
///             .with_payload_type(PayloadType::new(101))
///             .with_parameter(fmtp::RTX_ASSOCIATION, "100"),
///     ],
///     vec![],
/// );
/// let consumer = MediaCapabilities::new(
///     vec![
///         MediaCodecCapability::new(MediaKind::Video, CodecName::Vp8, VIDEO_CLOCK_RATE_HZ)
///             .with_rtcp_feedback(RtcpFeedback::new(RtcpFeedbackKind::Nack, None)),
///         MediaCodecCapability::new(MediaKind::Video, CodecName::Rtx, VIDEO_CLOCK_RATE_HZ)
///             .with_parameter(fmtp::RTX_ASSOCIATION, "100"),
///     ],
///     vec![],
/// );
///
/// let consumable = derive_consumable_rtp_parameters(&producer, &router)?;
/// let negotiated = negotiate_consumer_rtp_parameters(&consumable, &consumer)?;
///
/// assert_eq!(
///     consumable
///         .formats()
///         .map(|format| (
///             format.codec_name(),
///             format.payload_type(),
///             format.rtx_associated_payload_type(),
///         ))
///         .collect::<Vec<_>>(),
///     vec![(codec_name::VP8, 100, None), (codec_name::RTX, 101, Some(100))],
/// );
/// assert_eq!(negotiated, consumable);
/// # Ok(())
/// # }
/// ```
pub mod negotiation {
    #[cfg(any(test, feature = "test-support"))]
    pub use crate::model::diagnostic::*;
    pub use crate::model::rtp_negotiation::*;
}

/// Worker assignments used by [`Router`].
///
/// [`RouterPlacement`](topology::RouterPlacement) maps logical routers to workers.
pub mod topology {
    pub use crate::model::topology::{PlacementSnapshot, RouterPlacement, RouterPlacements};
}

pub use ids::{ConnectionId, MediaWorkerId, RouterId};
pub use model::{MediaKind, Router, RouterError};
