use super::{Duration, Instant, ProducerSourceState, Rid};

impl ProducerSourceState {
    pub(crate) fn rid_is_ready(&self, rid: Rid, now: Instant, max_age: Duration) -> bool {
        self.rids
            .iter()
            .any(|liveness| liveness.rid == rid && liveness.is_ready(now, max_age))
    }
}
