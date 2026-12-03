use o_sfu_model::UserId;
use o_sfu_router::rtp::MediaStream as RouterRtpParameters;
#[cfg(test)]
use o_sfu_transport::{TransportAdapterError, TransportMediaId};

#[cfg(test)]
use super::PublishStageOutcome;
use super::StagedPublish;
#[cfg(test)]
use crate::engine::source_model::{
    SourcePublishIntent,
    test_support::{TestSourceKind, stream_id_for_source},
};
use crate::{
    ConnectionId,
    engine::{room::Room, source_model::UserStreamId},
};

impl StagedPublish {
    pub(crate) async fn commit_with_parameters(
        self,
        room: &Room,
        rtp: RouterRtpParameters,
    ) -> Option<UserStreamId> {
        let guard = room.lock_source_policy().await;
        self.commit_rtp_guarded(&guard, rtp, &[]).await
    }
}

#[cfg(test)]
impl Room {
    pub(crate) async fn staged_count(
        &self,
        user_id: &UserId,
        connection_id: ConnectionId,
    ) -> usize {
        self.state
            .read()
            .await
            .staged_publishes
            .staged
            .keys()
            .filter(|(user, connection, _stream)| user == user_id && *connection == connection_id)
            .count()
    }

    pub(crate) async fn staged_media_id(
        &self,
        user_id: &UserId,
        connection_id: ConnectionId,
        stream_type: TestSourceKind,
    ) -> Option<TransportMediaId> {
        let key = (
            user_id.clone(),
            connection_id,
            stream_id_for_source(stream_type),
        );
        self.state
            .read()
            .await
            .staged_publishes
            .staged
            .get(&key)
            .map(StagedPublish::media)
    }

    /// # Errors
    ///
    /// Returns [`TransportAdapterError::InvalidInput`] when room state rejects
    /// `intent`, or the transport error that failed staging.
    pub(crate) async fn stage_negotiated_publish(
        &self,
        user_id: &UserId,
        connection_id: ConnectionId,
        intent: &SourcePublishIntent,
    ) -> Result<PublishStageOutcome, TransportAdapterError> {
        let validated_descriptor = self
            .state
            .read()
            .await
            .validate_publish(user_id, connection_id, intent)
            .ok_or(TransportAdapterError::InvalidInput)?;
        self.stage_validated_publish(validated_descriptor).await
    }
}

impl Room {
    #[must_use]
    pub async fn has_staged_publish(
        &self,
        user_id: &UserId,
        connection_id: ConnectionId,
        stream_id: &UserStreamId,
    ) -> bool {
        self.state
            .read()
            .await
            .staged_publishes
            .contains(user_id, connection_id, stream_id)
    }
}
