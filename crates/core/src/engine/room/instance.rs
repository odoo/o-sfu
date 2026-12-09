use std::{fmt, sync::Arc};

use o_sfu_model::{AvailableFeatures, PeerSnapshot, RecordingState, UserId};
use o_sfu_telemetry::metrics::RuntimeMetrics;
use o_sfu_transport::MediaTransport;
use secrecy::{ExposeSecret, SecretSlice};
use subtle::ConstantTimeEq;
use tokio::sync::{Mutex as AsyncMutex, MutexGuard, RwLock};
use uuid::Uuid;

use super::{RoomConfig, RoomRuntimeContext, RoomRuntimePolicy, state::RoomState};
use crate::{MediaWorkerId, RoomInstanceId, RoomWorkerPolicy, RuntimeFeatureFlags};

/// Central gate for exposing recording as a production room capability.
///
/// This must become true only when accepted recording controls can produce the
/// promised persistent artifact or handoff.
const fn persistent_recording_backend_available() -> bool {
    false
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RoomJoinError {
    #[error("room is full")]
    RoomFull,
    #[error("no usable media worker")]
    NoUsableWorker,
    #[error("router state error")]
    RouterState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RoomManagerJoinError {
    #[error("room not found")]
    MissingRoom,
    #[error("room is full")]
    RoomFull,
    #[error("no usable media worker")]
    NoUsableWorker,
    #[error("router state error")]
    RouterState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RoomManagerServeError {
    #[error("conflicting room reservation")]
    ConflictingReservation,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RoomMediaCounts {
    pub publications: usize,
    pub subscriptions: usize,
}

/// Holds publication and source-policy ordering for one room.
///
/// Guarded effects derive their room from this guard so another room's lock
/// cannot authorize them. Keep the guard across each state commit and its
/// effects, including every publication resolved by one answer.
#[must_use = "dropping this guard releases source-policy ordering"]
pub(in crate::engine) struct SourcePolicyGuard<'a> {
    room: &'a Room,
    _lock: MutexGuard<'a, ()>,
}

impl SourcePolicyGuard<'_> {
    pub const fn room(&self) -> &Room {
        self.room
    }
}

/// One room lifetime, known by two identities fixed at construction:
///
/// ```text
/// Odoo-facing identity        Runtime-local placement
/// issuer, uuid, key           instance, router, media worker
/// ```
///
/// The first identity is visible at the HTTP and websocket edge. The second
/// is process-local and drives transport ownership, diagnostics and room
/// topology.
pub struct Room {
    /// Process-local id of this room lifetime.
    /// Recreating a room for the same issuer allocates a fresh instance id so
    /// stale transport work cannot be confused with the new room lifetime.
    instance_id: RoomInstanceId,
    /// Random id sent to Odoo in channel responses. Logs and diagnostics
    /// report this id as `room_id`.
    /// Websocket tokens naming a room must name this id.
    uuid: String,
    /// Issuer from the reserving Odoo channel request.
    /// Keys the reservation together with the requester address.
    issuer: String,
    /// Websocket token signature verification key.
    /// Fixed by initial reservation. Later reservations with another key
    /// conflict.
    key: SecretSlice<u8>,
    /// Channel settings fixed by initial reservation.
    /// Later reservations with other settings conflict.
    pub(super) config: RoomConfig,
    /// Transcription and recording feature switches. See
    /// [`RuntimeFeatureFlags`] for when this room advertises these features.
    feature_flags: RuntimeFeatureFlags,
    /// Router cap and worker health threshold for join placement.
    worker_policy: RoomWorkerPolicy,
    /// Process-wide metrics shared across rooms.
    pub(in crate::engine) metrics: Arc<RuntimeMetrics>,
    /// Process-wide media transport handle shared across rooms.
    pub(crate) media_transport: MediaTransport,
    /// Serializes publication commits and activity changes with source-policy
    /// turns so their transport effects cannot overtake each other.
    /// Acquired through [`Room::lock_source_policy`].
    source_policy_turn: AsyncMutex<()>,
    /// Membership, publication, routing and recording state.
    /// Code outside `engine` reads through `Room` methods that drop the read
    /// guard before returning.
    pub(in crate::engine) state: RwLock<RoomState>,
}

impl Room {
    pub(super) fn new(
        runtime_context: &RoomRuntimeContext,
        runtime_policy: &RoomRuntimePolicy,
        issuer: String,
        key: SecretSlice<u8>,
        config: RoomConfig,
        metrics: Arc<RuntimeMetrics>,
        media_transport: MediaTransport,
    ) -> Self {
        Self {
            instance_id: runtime_context.instance(),
            uuid: Uuid::new_v4().to_string(),
            issuer,
            key,
            config,
            feature_flags: runtime_policy.feature_flags,
            worker_policy: runtime_policy.room_worker_policy,
            metrics,
            media_transport,
            source_policy_turn: AsyncMutex::new(()),
            state: RwLock::new(RoomState::new(
                runtime_context,
                runtime_policy.admission_policy,
                runtime_policy.media_limits,
                runtime_policy.video_adaptation_tuning,
                runtime_policy.router_rtp_capabilities.clone(),
            )),
        }
    }

    /// Serializes publication commits and effects with source-policy turns.
    ///
    /// Call guarded operations while this guard is held. Acquiring another
    /// source-policy guard for this room before releasing it would deadlock.
    pub(in crate::engine) async fn lock_source_policy(&self) -> SourcePolicyGuard<'_> {
        SourcePolicyGuard {
            room: self,
            _lock: self.source_policy_turn.lock().await,
        }
    }

    #[must_use]
    pub fn uuid(&self) -> &str {
        &self.uuid
    }

    #[must_use]
    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    #[must_use]
    pub fn key(&self) -> &SecretSlice<u8> {
        &self.key
    }

    #[must_use]
    pub(super) fn matches_reservation(&self, key: &SecretSlice<u8>, config: &RoomConfig) -> bool {
        // Reservation comparison must not stop at the first differing secret byte.
        bool::from(self.key.expose_secret().ct_eq(key.expose_secret())) && self.config == *config
    }

    #[must_use]
    pub(crate) fn available_features(&self) -> AvailableFeatures {
        let recording_available =
            self.config.recording_address.is_some() && persistent_recording_backend_available();
        AvailableFeatures {
            rtc: self.config.web_rtc_enabled,
            transcription: recording_available && self.feature_flags.transcription,
            audio_recording: recording_available && self.feature_flags.audio_recording,
            video_recording: recording_available && self.feature_flags.video_recording,
        }
    }

    pub async fn recording_state(&self) -> RecordingState {
        self.state.read().await.recording_state()
    }

    pub(crate) async fn user_snapshots_except(
        &self,
        excluded_user_id: &UserId,
    ) -> Vec<PeerSnapshot> {
        self.state
            .read()
            .await
            .user_snapshots_except(excluded_user_id)
    }

    #[must_use]
    pub const fn web_rtc_enabled(&self) -> bool {
        self.config.web_rtc_enabled
    }

    pub fn worker_policy(&self) -> RoomWorkerPolicy {
        self.worker_policy
    }

    #[must_use]
    pub(crate) const fn instance_id(&self) -> RoomInstanceId {
        self.instance_id
    }
}

impl fmt::Debug for Room {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let media_worker_id = self
            .state
            .try_read()
            .ok()
            .and_then(|state| state.topology.router().primary_worker())
            .map(MediaWorkerId::as_usize);
        formatter
            .debug_struct("Room")
            .field("instance_id", &self.instance_id)
            .field("media_worker_id", &media_worker_id)
            .field("uuid", &self.uuid)
            .field("issuer", &self.issuer)
            .field("web_rtc_enabled", &self.config.web_rtc_enabled)
            .finish_non_exhaustive()
    }
}
