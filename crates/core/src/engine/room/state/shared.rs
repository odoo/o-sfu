use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use o_sfu_model::{PeerSnapshot, RecordingState, UserId, UserInfo};
use o_sfu_router::rtp::{MediaCapabilities, MediaCapabilities as RouterRtpCapabilities};
use o_sfu_transport::TransportSessionKey;

use super::super::{
    RoomAdmissionPolicy,
    media_graph::{ConsumerRouteView, RoomTopology},
    outbound::{OutboundSender, RemoteTrack, RemoteTrackSnapshot},
    transition::StagedPublishes,
};
use crate::{
    ConnectionId, RoomMediaLimits, VideoAdaptationTuning,
    engine::{director::ReceiverAllocation, source_model::UserStreamId},
};

/// Mutable [`Room`](crate::engine::room::Room) state, guarded by its `state`
/// lock.
#[derive(Debug)]
pub struct RoomState {
    /// Admission limits, fixed on creation.
    pub(super) admission_policy: RoomAdmissionPolicy,
    /// Source policy limits, fixed on creation.
    pub media_limits: RoomMediaLimits,
    /// Receiver video adaptation settings, fixed on creation.
    pub video_adaptation_tuning: VideoAdaptationTuning,
    /// Joined users. Rejoining keeps the user entry under a new connection.
    pub users: BTreeMap<UserId, ActiveUser>,
    /// Counter behind [`ConnectionId::allocate`]. Ids are not reused within
    /// this room, so work tagged with an earlier connection is stale.
    pub(super) next_connection_id: u64,
    /// Revision for next [`RemoteTrackSnapshot`]. Starts at 1 so any built
    /// snapshot supersedes initial empty session snapshot.
    next_track_snapshot_revision: u64,
    /// Recording state reported to clients. All captures remain off while no
    /// persistent recording backend exists.
    pub(super) recording_state: RecordingState,
    /// Publishes with reserved transport media until an answer commits these
    /// publishes into `topology`. Rejoining tears down publishes from replaced
    /// connection.
    pub(in crate::engine::room) staged_publishes: StagedPublishes,
    /// Committed sources, subscriptions, routes and router placements.
    pub(in crate::engine) topology: RoomTopology,
}

/// Joined user with current connection.
#[derive(Debug)]
pub struct ActiveUser {
    /// Shared with [`TransportSessionKey`] values built for this user.
    pub(super) user_id: Arc<UserId>,
    /// Client-reported presence, merged from partial updates. Rejoining resets
    /// presence to default.
    pub(super) info: UserInfo,
    /// Active-speaker flag from director commits. `None` until director
    /// features any speaker, then `Some(true)` for top speaker and
    /// `Some(false)` for all others. Replaces `is_featured` in projected
    /// presence. Rejoining sets this flag back to `None`.
    pub(super) server_featured: Option<bool>,
    /// Client RTP capabilities from latest negotiated answer. `None` before
    /// negotiation completes. Publishing and consumer setup wait for these
    /// capabilities.
    pub parsed_client_rtp_capabilities: Option<RouterRtpCapabilities>,
    /// Current connection. Work tagged with a different connection is
    /// outdated.
    pub connection_id: ConnectionId,
    /// Director's last committed receiver decision for this connection.
    pub(in crate::engine) allocation: ReceiverAllocation,
    /// Outbound queue for current connection. Rejoining replaces this queue
    /// and closes the previous queue with
    /// [`UserCloseReason::Replaced`](crate::engine::room::UserCloseReason::Replaced).
    pub sender: OutboundSender,
}

impl ActiveUser {
    pub(super) fn reset_presentation(&mut self) {
        self.info = UserInfo::default();
        self.server_featured = None;
    }

    pub(super) fn apply_info_update(&mut self, info: &UserInfo) {
        self.info.apply_partial_update(info);
    }

    pub(in crate::engine) const fn featured(&self) -> Option<bool> {
        self.server_featured
    }

    pub(in crate::engine) const fn is_deaf(&self) -> bool {
        matches!(self.info.is_deaf, Some(true))
    }

    pub(in crate::engine) const fn is_screensharing(&self) -> bool {
        matches!(self.info.is_screen_sharing_on, Some(true))
    }

    pub(in crate::engine) fn set_featured(&mut self, featured: Option<bool>) {
        self.server_featured = featured;
    }

    pub(super) fn project_info(&self) -> UserInfo {
        self.info
            .clone()
            .with_featured(self.server_featured)
            .snapshot_complete()
    }
}

impl RoomState {
    pub fn new(
        runtime_context: &super::super::RoomRuntimeContext,
        admission_policy: RoomAdmissionPolicy,
        media_limits: RoomMediaLimits,
        video_adaptation_tuning: VideoAdaptationTuning,
        router_rtp_capabilities: MediaCapabilities,
    ) -> Self {
        Self {
            admission_policy,
            media_limits,
            video_adaptation_tuning,
            users: BTreeMap::new(),
            next_connection_id: 0,
            next_track_snapshot_revision: 1,
            recording_state: RecordingState {
                recording: Some(false),
                audio: Some(false),
                transcription: Some(false),
                video: Some(false),
            },
            staged_publishes: StagedPublishes::default(),
            topology: RoomTopology::new(
                runtime_context,
                router_rtp_capabilities,
                admission_policy.max_sessions,
            ),
        }
    }

    pub fn user_for_connection(
        &self,
        user_id: &UserId,
        connection_id: ConnectionId,
    ) -> Option<&ActiveUser> {
        let user = self.users.get(user_id)?;
        if user.connection_id != connection_id {
            return None;
        }
        Some(user)
    }

    pub fn user_mut_for_connection(
        &mut self,
        user_id: &UserId,
        connection_id: ConnectionId,
    ) -> Option<&mut ActiveUser> {
        let user = self.users.get_mut(user_id)?;
        if user.connection_id != connection_id {
            return None;
        }
        Some(user)
    }

    pub fn recording_state(&self) -> RecordingState {
        self.recording_state.clone()
    }

    pub fn transport_user_entries(&self) -> impl Iterator<Item = (&UserId, ConnectionId)> {
        self.users
            .iter()
            .map(|(user_id, user)| (user_id, user.connection_id))
    }

    /// Returns the transport key for an exact committed router placement.
    ///
    /// Use [`Self::committed_transport_user_key`] when placement may be stale.
    ///
    /// # Panics
    ///
    /// Panics when `user_id` and `connection_id` have no committed router
    /// placement.
    pub fn transport_user_key(
        &self,
        user_id: &UserId,
        connection_id: ConnectionId,
    ) -> TransportSessionKey {
        if let Some(user) = self.user_for_connection(user_id, connection_id) {
            return self
                .topology
                .transport_user_key(Arc::clone(&user.user_id), connection_id);
        }
        self.topology
            .transport_user_key(user_id.clone(), connection_id)
    }

    /// Returns `None` unless the exact router placement remains committed.
    pub fn committed_transport_user_key(
        &self,
        user_id: &UserId,
        connection_id: ConnectionId,
    ) -> Option<TransportSessionKey> {
        if let Some(user) = self.user_for_connection(user_id, connection_id) {
            return self
                .topology
                .committed_transport_user_key(Arc::clone(&user.user_id), connection_id);
        }
        self.topology
            .committed_transport_user_key(user_id.clone(), connection_id)
    }

    pub(in crate::engine) fn committed_consumer_routes(
        &self,
    ) -> impl Iterator<Item = ConsumerRouteView<'_>> {
        self.topology.committed_consumer_routes().filter(|route| {
            self.user_connection_id(&route.key.receiver)
                == Some(route.route.consumer_session_key().connection_id())
        })
    }

    pub fn user_connection_id(&self, user_id: &UserId) -> Option<ConnectionId> {
        self.users.get(user_id).map(|user| user.connection_id)
    }

    pub fn user_snapshots_except(&self, excluded_user_id: &UserId) -> Vec<PeerSnapshot> {
        self.users
            .iter()
            .filter(|(user_id, _session)| *user_id != excluded_user_id)
            .map(|(user_id, user)| PeerSnapshot {
                user_id: user_id.clone(),
                info: user.project_info(),
            })
            .collect()
    }

    pub fn user_info_snapshot(&self, user_id: &UserId) -> Option<(UserId, UserInfo)> {
        let user = self.users.get(user_id)?;
        Some((user_id.clone(), user.project_info()))
    }

    pub(in crate::engine::room) fn remote_track_snapshot_for_user(
        &mut self,
        user_id: &UserId,
        requires_negotiation: bool,
    ) -> RemoteTrackSnapshot {
        let revision = self.next_track_snapshot_revision;
        self.next_track_snapshot_revision = revision.saturating_add(1);
        RemoteTrackSnapshot {
            tracks: self.remote_tracks(user_id, self.user_connection_id(user_id)),
            requires_negotiation,
            revision,
        }
    }

    /// Tracks `connection_id` consumes as the room has them now, for the offer
    /// that lists their consumer media.
    ///
    /// Carries the revision of the newest snapshot built so far, so only a
    /// snapshot built later supersedes it.
    pub(in crate::engine::room) fn committed_remote_tracks(
        &self,
        user_id: &UserId,
        connection_id: ConnectionId,
    ) -> RemoteTrackSnapshot {
        RemoteTrackSnapshot {
            tracks: self.remote_tracks(user_id, Some(connection_id)),
            requires_negotiation: false,
            revision: self.next_track_snapshot_revision.saturating_sub(1),
        }
    }

    fn remote_tracks(
        &self,
        user_id: &UserId,
        connection_id: Option<ConnectionId>,
    ) -> Vec<RemoteTrack> {
        self.topology
            .committed_consumer_routes_for_user(user_id)
            .filter(|route| {
                connection_id == Some(route.route.consumer_session_key().connection_id())
            })
            .map(|route| {
                let source = &route.source.descriptor;
                RemoteTrack {
                    consumer_media: route.route.consumer_transport_media_id(),
                    user_id: source.owner().user_id().clone(),
                    stream_id: source.stream_id().clone(),
                    producer_active: route.source.active,
                }
            })
            .collect()
    }

    pub(in crate::engine::room) fn remote_track_snapshots_for_users(
        &mut self,
        user_ids: BTreeSet<UserId>,
        requires_negotiation: bool,
    ) -> Vec<(OutboundSender, RemoteTrackSnapshot)> {
        user_ids
            .into_iter()
            .filter_map(|user_id| {
                Some((
                    self.users.get(&user_id)?.sender.clone(),
                    self.remote_track_snapshot_for_user(&user_id, requires_negotiation),
                ))
            })
            .collect()
    }

    pub fn user_stats_counts(&self) -> (u64, BTreeMap<UserStreamId, u64>) {
        (
            u64::try_from(self.users.len()).unwrap_or(u64::MAX),
            self.topology.active_stream_user_counts(),
        )
    }
}
