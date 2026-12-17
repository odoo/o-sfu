//! Fixture operations for worker tests that do not perform a full exchange.

use o_sfu_router::rtp::MediaStream as RouterRtpParameters;
use str0m::media::Mid;

use super::{QueuedChange, SessionSdpNegotiationState};
use crate::TransportMediaId;

impl SessionSdpNegotiationState {
    pub(crate) fn mark_initial_offer_applied(&mut self) {
        self.initial_offer_applied = true;
    }

    pub(crate) fn queued_consumers(&self) -> Vec<TransportMediaId> {
        self.queue
            .iter()
            .filter_map(|change| match change {
                QueuedChange::AddSend { media, .. } => Some(*media),
                QueuedChange::AddRecv { .. } | QueuedChange::Remove(_) => None,
            })
            .collect()
    }

    pub(crate) fn seed_negotiated_producer_parameters(
        &mut self,
        mid: Mid,
        parameters: RouterRtpParameters,
    ) {
        self.negotiated_producer_parameters.insert(mid, parameters);
    }

    pub(crate) fn has_negotiated_producer_parameters(&self, mid: Mid) -> bool {
        self.negotiated_producer_parameters.contains_key(&mid)
    }
}
