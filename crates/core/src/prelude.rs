//! Caller-facing `o-sfu-core` API.
//!
//! This facade groups configuration, source intent, [`SfuCore`] and
//! [`MediaSession`]. Process integration types remain under [`crate::server`].

pub use o_sfu_transport::TransportSessionHealth;

pub use crate::{
    engine::source_model::{
        ActiveSpeakerGroup, ActiveSpeakerPolicy, ActiveSpeakerSourceRole, SourceAdaptationPolicy,
        SourceDeactivateIntent, SourceLayoutPolicy, SourcePolicy, SourcePublishIntent,
        SourceRoomPolicySelector, SourceRoutePriority, SourceSubscriptionIntent, SourceSyncPolicy,
        UploadLayerPolicyRole, UserStreamId,
    },
    options::{
        AudioCodecPreference, CodecPreferences, MediaCodecFlags, RoomMediaLimits,
        RoomMediaLimitsError, RoomWorkerPolicy, RtcPortRange, RtcPortRangeError, RtcTcpConfig,
        RtcTcpDeadlines, RtcTurnConfig, RtcTurnDeadlines, RtcUdpIoBackend, RuntimeFeatureFlags,
        SessionBitrateLimits, VideoAdaptationTuning, VideoAdaptationTuningError,
        VideoBitrateLimits, VideoCodecPreference,
    },
    sfu::{
        MediaSession, NegotiationOffer, RemoteTrackProjection, SessionError, SfuCore, SfuCoreError,
        UploadEncoding, UploadSlot,
    },
};
