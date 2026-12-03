use o_sfu_model::UserId;
use o_sfu_router::rtp::MediaStream as RouterRtpParameters;
#[cfg(test)]
use o_sfu_transport::TransportAdapterError;
#[cfg(test)]
use o_sfu_transport::TransportMediaId;

#[cfg(test)]
use super::PublishStageOutcome;
use super::StagedPublish;
#[cfg(test)]
use crate::engine::source_model::SourcePublishIntent;
#[cfg(test)]
use crate::engine::source_model::test_support::TestSourceKind;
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
            .staged_count(user_id, connection_id)
    }

    pub(crate) async fn staged_media_id(
        &self,
        user_id: &UserId,
        connection_id: ConnectionId,
        stream_type: TestSourceKind,
    ) -> Option<TransportMediaId> {
        self.state.read().await.staged_publishes.staged_media_id(
            user_id,
            connection_id,
            stream_type,
        )
    }

    pub(crate) async fn stage_negotiated_publish(
        &self,
        user_id: &UserId,
        connection_id: ConnectionId,
        intent: &SourcePublishIntent,
    ) -> Result<PublishStageOutcome, TransportAdapterError> {
        let Some(validated_descriptor) = ({
            let state = self.state.read().await;
            state.validate_publish(user_id, connection_id, intent)
        }) else {
            return Ok(PublishStageOutcome::Rejected);
        };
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
