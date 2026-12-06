use std::{collections::BTreeMap, time::Instant};

use o_sfu_model::UserId;
use o_sfu_router::{
    negotiation::derive_consumable_rtp_parameters, rtp::MediaStream as RouterRtpParameters,
};
use o_sfu_transport::TransportMediaId;
use tracing::warn;

use super::{
    super::{DeactivateIntentOutcome, transition::test_support::StagedPublish},
    RoomTestApi,
};
use crate::{
    ConnectionId,
    engine::source_model::{
        SourceDeactivateIntent, SourcePublishIntent, SourceSubscriptionIntent, UserStreamId,
        test_support::{TestSourceKind, source_publish_intent_for_source},
    },
};

#[derive(Debug, Clone)]
pub struct NegotiatedPublish {
    pub connection_id: ConnectionId,
    pub stream_type: TestSourceKind,
    pub transport_media_id: TransportMediaId,
    pub consumable_rtp_parameters: RouterRtpParameters,
}

impl RoomTestApi<'_> {
    pub async fn publish_negotiated_track(
        self,
        user_id: &UserId,
        publish: NegotiatedPublish,
    ) -> Option<UserStreamId> {
        let intent = source_publish_intent_for_source(publish.stream_type);
        let validated_descriptor = {
            let state = self.room.state.read().await;
            state.validate_publish(user_id, publish.connection_id, &intent)?
        };
        StagedPublish::new(validated_descriptor, publish.transport_media_id)
            .commit_with_parameters(self.room, publish.consumable_rtp_parameters)
            .await
    }

    pub async fn publish_track(
        self,
        user_id: &UserId,
        stream_type: TestSourceKind,
        producer_rtp_parameters: RouterRtpParameters,
    ) -> Option<UserStreamId> {
        let intent = source_publish_intent_for_source(stream_type);
        self.publish_intent(user_id, &intent, producer_rtp_parameters)
            .await
    }

    pub async fn publish_intent(
        self,
        user_id: &UserId,
        intent: &SourcePublishIntent,
        producer_rtp_parameters: RouterRtpParameters,
    ) -> Option<UserStreamId> {
        let (publisher_connection_id, capabilities) = {
            let state = self.room.state.read().await;
            let user = state.users.get(user_id)?;
            user.parsed_client_rtp_capabilities.as_ref()?;
            (
                user.connection_id,
                state.topology.router().rtp_capabilities().clone(),
            )
        };
        let consumable_rtp_parameters =
            derive_consumable_rtp_parameters(&producer_rtp_parameters, &capabilities)
                .map_err(|error| {
                    warn!(
                        ?user_id,
                        ?error,
                        "failed to derive consumable RTP parameters for producer"
                    );
                })
                .ok()?;
        let validated_descriptor = {
            let state = self.room.state.read().await;
            state.validate_publish(user_id, publisher_connection_id, intent)?
        };
        let session_key = self
            .room
            .transport_user_key(user_id, publisher_connection_id)
            .await;
        let transport_media_id = match self
            .room
            .media_transport
            .publish_media(&session_key, intent.media_kind(), &producer_rtp_parameters)
            .await
        {
            Ok(id) => id,
            Err(_error) => {
                warn!(
                    ?user_id,
                    connection_id = ?publisher_connection_id,
                    stream_id = %intent.stream_id(),
                    "media transport rejected publish media declaration"
                );
                return None;
            }
        };
        StagedPublish::new(validated_descriptor, transport_media_id)
            .commit_with_parameters(self.room, consumable_rtp_parameters)
            .await
    }

    /// Advances upload demand as a source policy turn at `now` does and
    /// returns the next stop deadline.
    pub async fn update_upload_demand_at(self, now: Instant) -> Option<Instant> {
        self.room
            .lock_source_policy()
            .await
            .update_upload_demand(now)
            .await
    }

    pub async fn deactivate_publication(self, user_id: &UserId, stream_id: &UserStreamId) -> bool {
        let Some(connection_id) = self.user_connection_id(user_id).await else {
            return false;
        };
        self.room
            .deactivate_publication(
                user_id,
                connection_id,
                &SourceDeactivateIntent::new(stream_id.clone()),
            )
            .await
            != DeactivateIntentOutcome::Noop
    }

    pub async fn update_subscription(
        self,
        receiver_id: &UserId,
        source_id: &UserId,
        intents: &BTreeMap<UserStreamId, SourceSubscriptionIntent>,
    ) -> bool {
        let Some(connection_id) = self.user_connection_id(receiver_id).await else {
            return false;
        };
        self.room
            .apply_receiver_intent(receiver_id, connection_id, source_id, intents)
            .await
            .is_some()
    }
}
