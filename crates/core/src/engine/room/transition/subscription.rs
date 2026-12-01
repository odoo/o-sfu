//! Receiver intent and consumer-route realization.
//!
//! Intent survives a missing publication or unready receiver. Readiness reserves
//! routes under the room lock, declares transport without it and commits only if
//! the reservation still matches the publication and receiver connection.

use std::collections::BTreeMap;

use o_sfu_model::UserId;
use o_sfu_router::rtp::MediaCapabilities;

use super::super::{
    Room,
    effects::batch::{RoomEffectContext, RoomEffects},
    outbound::RemoteTrackSnapshot,
};
use crate::{
    ConnectionId,
    engine::{
        media_transport::{
            SessionOffer, TransportAdapterError, TransportMediaId, TransportSessionKey,
        },
        source_model::{SourceSubscriptionIntent, UserStreamId},
    },
};

impl Room {
    /// Returns `None` for a missing or stale connection. The first accepted
    /// capabilities commit realizes receiver routes waiting on negotiation.
    pub(crate) async fn apply_session_negotiated(
        &self,
        user_id: &UserId,
        connection_id: ConnectionId,
        capabilities: MediaCapabilities,
        declined_consumers: &[TransportMediaId],
    ) -> Option<()> {
        let became_ready = {
            let mut state = self.state.write().await;
            state.set_user_negotiated(user_id, connection_id, capabilities)
        }?;
        if became_ready {
            self.apply_receiver_readiness(user_id, connection_id, declined_consumers)
                .await
        } else {
            Some(())
        }
    }

    pub(crate) async fn apply_session_refreshed(
        &self,
        user_id: &UserId,
        connection_id: ConnectionId,
        declined_consumers: &[TransportMediaId],
    ) -> Option<()> {
        self.apply_receiver_readiness(user_id, connection_id, declined_consumers)
            .await
    }

    async fn apply_receiver_readiness(
        &self,
        user_id: &UserId,
        connection_id: ConnectionId,
        declined_consumers: &[TransportMediaId],
    ) -> Option<()> {
        let commit = {
            let mut state = self.state.write().await;
            state.refresh_consumer_readiness(user_id, connection_id, declined_consumers)
        };
        let commit = commit?;
        RoomEffects::from(commit)
            .execute(self, RoomEffectContext::Runtime)
            .await;
        Some(())
    }

    /// Creates this connection's next offer from the tracks the room has
    /// committed for it and returns both.
    ///
    /// The offer adds only the consumers of the returned tracks, so a caller
    /// that names those tracks before the offer names every consumer MID it
    /// adds. The tracks are read once, before the transport call: a setup turn
    /// declares its consumer in the transport before the room commits its
    /// route. A consumer committed later joins the next offer. A publisher
    /// that leaves later is retracted by the snapshot of its departure.
    ///
    /// # Errors
    ///
    /// Returns [`TransportAdapterError::TransportUnavailable`] when the session
    /// cannot be addressed, [`TransportAdapterError::InvalidInput`] before the
    /// initial answer or while an offer awaits its answer and
    /// [`TransportAdapterError::UnsupportedFeature`] when no change needs an
    /// offer.
    pub(crate) async fn create_renegotiation_offer(
        &self,
        session_key: &TransportSessionKey,
    ) -> Result<(SessionOffer, RemoteTrackSnapshot), TransportAdapterError> {
        let tracks = self
            .state
            .read()
            .await
            .committed_remote_tracks(session_key.user_id(), session_key.connection_id());
        let committed_consumers = tracks
            .tracks
            .iter()
            .map(|track| track.consumer_media)
            .collect();
        let offer = self
            .media_transport
            .create_session_renegotiation_offer(session_key, committed_consumers)
            .await?;
        Ok((offer, tracks))
    }

    pub(crate) async fn apply_receiver_intent(
        &self,
        user_id: &UserId,
        connection_id: ConnectionId,
        target_user_id: &UserId,
        intents: &BTreeMap<UserStreamId, SourceSubscriptionIntent>,
    ) -> Option<()> {
        let commit = self.state.write().await.apply_receiver_intent(
            user_id,
            connection_id,
            target_user_id,
            intents,
        )?;
        self.metrics
            .record_subscription_intent_evictions(commit.work.evictions);
        RoomEffects::from(commit)
            .execute(self, RoomEffectContext::Runtime)
            .await;
        Some(())
    }
}

#[cfg(test)]
#[path = "TESTS/subscription.rs"]
mod tests;
