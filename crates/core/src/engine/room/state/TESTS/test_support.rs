use o_sfu_model::UserId;
use o_sfu_transport::TransportMediaId;

use super::shared::RoomState;
#[cfg(test)]
use crate::engine::source_model::{SourceEncodingDescriptor, SourceEncodingId};
use crate::{
    ConnectionId,
    engine::{
        room::{SubscriptionKey, test_support::ConsumerRouteState},
        source_model::{
            PublishedSourceId, UserStreamId,
            test_support::{TestSourceKind, stream_id_for_source},
        },
    },
};

impl RoomState {
    pub fn session_client_rtp_codec_names(&self, user_id: &UserId) -> Option<Vec<String>> {
        self.users
            .get(user_id)
            .and_then(|user| user.parsed_client_rtp_capabilities.as_ref())
            .map(|capabilities| {
                capabilities
                    .codecs()
                    .map(|codec| codec.codec_name().to_owned())
                    .collect()
            })
    }

    pub fn producer_count(&self) -> usize {
        self.topology.media_counts().publications
    }

    pub fn consumer_count(&self) -> usize {
        self.topology.route_graph().consumer_count()
    }

    pub fn has_session(&self, user_id: &UserId) -> bool {
        self.users.contains_key(user_id)
    }

    pub fn router_count(&self) -> usize {
        self.topology.router().router_count()
    }

    pub fn first_published_transport_media_id(&self) -> Option<TransportMediaId> {
        let source = self.topology.sources().iter().next()?;
        Some(source.transport.transport_media_id())
    }

    pub fn producer_transport_media_id(
        &self,
        user_id: &UserId,
        connection_id: ConnectionId,
        stream_type: TestSourceKind,
    ) -> Option<TransportMediaId> {
        let source_id = self.topology.published_source_id(
            user_id,
            connection_id,
            &stream_id_for_source(stream_type),
        )?;
        let source = self.topology.sources().source(source_id)?;
        Some(source.transport.transport_media_id())
    }

    pub fn published_source_id_for_user(
        &self,
        user: &UserId,
        stream: &UserStreamId,
    ) -> Option<PublishedSourceId> {
        self.topology
            .published_source_id(user, self.user_connection_id(user)?, stream)
    }

    pub fn consumer_route_state(
        &self,
        consumer_user_id: &UserId,
        producer_user_id: &UserId,
        stream_id: &UserStreamId,
    ) -> Option<ConsumerRouteState> {
        self.users.get(consumer_user_id)?;
        let key = SubscriptionKey::new(consumer_user_id, producer_user_id, stream_id);
        let Some(route) = self.topology.committed_consumer_route_for_key(&key) else {
            return Some(ConsumerRouteState::Absent);
        };
        let route_active = route.source.active && route.selection.delivery_active();
        Some(if route_active {
            ConsumerRouteState::Active
        } else {
            ConsumerRouteState::Inactive
        })
    }

    #[cfg(test)]
    pub fn inspect_source_id_for_transport_media_id(
        &self,
        transport_media_id: TransportMediaId,
    ) -> Option<PublishedSourceId> {
        self.topology
            .sources()
            .source_for_transport(transport_media_id)
            .map(|source| source.descriptor.source_id())
    }

    #[cfg(test)]
    pub fn source_id_for_owner_stream(
        &self,
        owner_user_id: &UserId,
        stream_type: TestSourceKind,
    ) -> Option<PublishedSourceId> {
        self.topology
            .sources()
            .id_for_owner_stream(owner_user_id, &stream_id_for_source(stream_type))
    }

    #[cfg(test)]
    pub fn inspect_source_encoding_ids_for_transport_media_id(
        &self,
        transport_media_id: TransportMediaId,
    ) -> Option<Vec<SourceEncodingId>> {
        self.topology
            .sources()
            .source_for_transport(transport_media_id)
            .map(|source| {
                source
                    .descriptor
                    .encodings()
                    .map(SourceEncodingDescriptor::encoding_id)
                    .collect()
            })
    }
}
