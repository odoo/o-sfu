use o_sfu_model::{UserId, UserPermissions};
use o_sfu_router::{
    rtp::MediaCapabilities, test_support::rtp_samples::sample_client_rtp_capabilities,
};
use o_sfu_transport::{TransportAdapterError, TransportSessionKey};
use tokio::sync::RwLockWriteGuard;

use super::{
    super::{
        JoinUserRequest, Room, RoomJoinError, RoomState, UserOutboundSender, state::JoinCommit,
    },
    RoomTestApi,
};
use crate::ConnectionId;

impl Room {
    /// Returns the transport key for an exact committed router placement.
    ///
    /// # Panics
    ///
    /// Panics when `user_id` and `connection_id` have no committed router
    /// placement.
    pub async fn transport_user_key(
        &self,
        user_id: &UserId,
        connection_id: ConnectionId,
    ) -> TransportSessionKey {
        self.state
            .read()
            .await
            .transport_user_key(user_id, connection_id)
    }
}

/// Room-state write guard held by a test.
///
/// Joins wait at their placement commit until it drops, as does every other
/// room-state reader and writer.
#[must_use = "dropping the hold releases the waiting room work"]
pub struct RoomStateHold<'a>(RwLockWriteGuard<'a, RoomState>);

impl RoomStateHold<'_> {
    #[must_use]
    pub fn router_count(&self) -> usize {
        self.0.router_count()
    }
}

/// Join whose membership committed and whose effects wait for the test.
#[must_use = "a committed join must execute its effects"]
pub struct CommittedJoin<'a> {
    room: &'a Room,
    commit: JoinCommit,
}

impl CommittedJoin<'_> {
    /// Runs the join effects, including teardown of a replaced session.
    pub async fn execute_effects(self) -> ConnectionId {
        self.room
            .finalize_admission(self.commit)
            .await
            .connection_id()
    }
}

impl<'a> RoomTestApi<'a> {
    pub async fn hold_state(self) -> RoomStateHold<'a> {
        RoomStateHold(self.room.state.write().await)
    }

    /// Joins through the production commit and effects on the room transport.
    ///
    /// # Errors
    ///
    /// returns [`RoomJoinError`] when admission or routing rejects the user
    pub async fn join_user(
        self,
        user_id: UserId,
        label: Option<String>,
        permissions: UserPermissions,
        sender: UserOutboundSender,
    ) -> Result<ConnectionId, RoomJoinError> {
        let join = self
            .commit_join(user_id, label, permissions, sender)
            .await?;
        Ok(join.execute_effects().await)
    }

    /// Commits a join through the production placement turn. A spillover
    /// placement takes the next router id unused in this room.
    ///
    /// # Errors
    ///
    /// returns [`RoomJoinError`] when admission or routing rejects the user
    pub async fn commit_join(
        self,
        user_id: UserId,
        label: Option<String>,
        permissions: UserPermissions,
        sender: UserOutboundSender,
    ) -> Result<CommittedJoin<'a>, RoomJoinError> {
        let spillover_router = self
            .room
            .state
            .read()
            .await
            .topology
            .router()
            .placement_snapshot()
            .next_router();
        let request = JoinUserRequest {
            user_id,
            label,
            permissions,
            sender,
            mid_reuse: true,
        };
        let commit = self.room.commit_join(request, || spillover_router).await?;
        Ok(CommittedJoin {
            room: self.room,
            commit,
        })
    }

    /// # Errors
    ///
    /// returns [`TransportAdapterError`] when the session or initial offer is absent
    pub async fn make_session_ready(self, user_id: &UserId) -> Result<(), TransportAdapterError> {
        let connection_id = self.connection_id(user_id).await?;
        let session_key = self.room.transport_user_key(user_id, connection_id).await;
        self.room
            .media_transport
            .create_initial_session_offer("test-room", &session_key, true)
            .await?;
        if self
            .mark_session_ready(user_id, sample_client_rtp_capabilities())
            .await
        {
            Ok(())
        } else {
            Err(TransportAdapterError::InvalidInput)
        }
    }

    pub async fn mark_session_ready(
        self,
        user_id: &UserId,
        capabilities: MediaCapabilities,
    ) -> bool {
        let Ok(connection_id) = self.connection_id(user_id).await else {
            return false;
        };
        self.room
            .apply_session_negotiated(user_id, connection_id, capabilities, &[])
            .await
            .is_some()
    }

    pub async fn refresh_session(self, user_id: &UserId) -> bool {
        let Ok(connection_id) = self.connection_id(user_id).await else {
            return false;
        };
        self.room
            .apply_session_refreshed(user_id, connection_id, &[])
            .await
            .is_some()
    }

    async fn connection_id(self, user_id: &UserId) -> Result<ConnectionId, TransportAdapterError> {
        self.room
            .state
            .read()
            .await
            .user_connection_id(user_id)
            .ok_or(TransportAdapterError::InvalidInput)
    }
}
