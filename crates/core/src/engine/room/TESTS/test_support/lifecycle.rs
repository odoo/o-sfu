use o_sfu_model::{UserId, UserPermissions};
use o_sfu_router::{
    rtp::MediaCapabilities, test_support::rtp_samples::sample_client_rtp_capabilities,
};
use o_sfu_transport::{TransportAdapterError, TransportSessionKey};

use super::{
    super::{
        JoinUserRequest, RoomJoinError, UserOutboundSender, effects::batch::RoomEffectContext,
        placement::JoinAdmissionTurn,
    },
    RoomTestApi,
};
use crate::ConnectionId;

impl RoomTestApi<'_> {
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
        self.join_user_with_packet_loop_delays(
            user_id,
            label,
            permissions,
            sender,
            vec![Some(0); self.room.worker_policy().max_local_routers()],
        )
        .await
    }

    /// # Errors
    ///
    /// returns [`RoomJoinError`] when admission or routing rejects the user
    pub async fn join_user_with_packet_loop_delays(
        self,
        user_id: UserId,
        label: Option<String>,
        permissions: UserPermissions,
        sender: UserOutboundSender,
        delays_ms: Vec<Option<u64>>,
    ) -> Result<ConnectionId, RoomJoinError> {
        let spillover_router_id = self.room.placement_usage_snapshot().await.next_router();
        let request = JoinUserRequest {
            user_id,
            label,
            permissions,
            sender,
            mid_reuse: true,
        };
        self.admit_session(
            JoinAdmissionTurn::for_test(request, delays_ms, spillover_router_id),
            RoomEffectContext::StateOnly,
        )
        .await
        .map(|session_key| session_key.connection_id())
    }

    /// # Errors
    ///
    /// returns [`RoomJoinError`] when admission or routing rejects the user
    pub async fn join_session_without_transport_teardown(
        self,
        user_id: UserId,
        label: Option<String>,
        permissions: UserPermissions,
        sender: UserOutboundSender,
    ) -> Result<ConnectionId, RoomJoinError> {
        self.join_user_with_packet_loop_delays(
            user_id,
            label,
            permissions,
            sender,
            self.room.media_transport.packet_loop_delays_ms(),
        )
        .await
    }

    async fn admit_session(
        self,
        admission: JoinAdmissionTurn<impl FnOnce() -> o_sfu_router::RouterId>,
        context: RoomEffectContext,
    ) -> Result<TransportSessionKey, RoomJoinError> {
        let commit = admission
            .commit(self.room, context.user_joined_fanout())
            .await?;
        Ok(self.room.finalize_admission(commit, context).await)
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
