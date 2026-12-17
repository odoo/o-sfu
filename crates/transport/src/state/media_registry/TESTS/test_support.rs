use str0m::media::Mid;

use super::PacketLoopState;
use crate::{TransportMediaId, TransportSessionKey};

impl PacketLoopState {
    pub(crate) fn consumer_src_media_for_mid(
        &self,
        consumer_key: &TransportSessionKey,
        consumer_mid: Mid,
    ) -> Option<TransportMediaId> {
        self.session_media
            .get(consumer_key)
            .and_then(|consumer_lookup| consumer_lookup.consumer_mids.get(&consumer_mid))
            .map(|binding| binding.src_media)
    }
}
