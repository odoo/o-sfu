use super::{Duration, Instant, ProducerSourceState, RelaySourceRegistration, Rid, RouteSource};

impl RouteSource {
    pub(crate) fn active_relay_target_count(&self) -> usize {
        self.relay
            .as_ref()
            .map_or(0, RelaySourceRegistration::active_target_count)
    }
}

impl ProducerSourceState {
    pub(crate) fn rid_is_ready(&self, rid: Rid, now: Instant, max_age: Duration) -> bool {
        self.rids
            .iter()
            .any(|liveness| liveness.rid == rid && liveness.is_ready(now, max_age))
    }
}
