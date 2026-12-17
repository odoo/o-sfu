#[cfg(test)]
use o_sfu_model::UserId;
#[cfg(test)]
use tokio::sync::mpsc;
#[cfg(test)]
use tracing::debug;

#[cfg(test)]
use super::{
    super::{
        super::{
            commands::{RelayTarget, RtcWorkerCommand},
            test_support::test_transport_session_key,
        },
        relay_registry::RelayPacketMailbox,
    },
    ActiveRelayTarget, Duration, Instant, RelayTargetId, Rid, TransportAdapterError,
    TransportSourceKey,
};
use super::{PacketLayerGate, RouteSource, RouteTable, TransportMediaId};

impl RouteTable {
    pub(crate) fn relay_target_count(&self, source_id: TransportMediaId) -> usize {
        self.sources
            .get(&source_id)
            .map_or(0, |source| source.relay_target_ids().count())
    }

    pub(crate) fn effective_packet_gate(
        &self,
        source_id: TransportMediaId,
    ) -> Option<PacketLayerGate> {
        self.sources
            .get(&source_id)
            .and_then(RouteSource::effective_packet_gate)
    }

    #[cfg(any(test, feature = "internal-benchmarks"))]
    pub(crate) fn publish_remote_pkt_gate(
        &mut self,
        source_id: TransportMediaId,
        packet_gate: PacketLayerGate,
    ) {
        self.remote.publish_gate(source_id, packet_gate);
    }
}

#[cfg(test)]
impl RouteTable {
    /// Registers an open relay target whose source activity arrives on the
    /// returned queue.
    pub(crate) fn add_open_relay_target(
        &mut self,
        source_id: TransportMediaId,
        target_id: RelayTargetId,
        mailbox: RelayPacketMailbox,
    ) -> mpsc::Receiver<RtcWorkerCommand> {
        let (target, activity) = RelayTarget::with_control_queue(target_id, mailbox, 8);
        let source = TransportSourceKey::new(
            test_transport_session_key(0, 0, 0, UserId::Integer(0)),
            source_id,
        );
        self.add_relay_target(&source, target, PacketLayerGate::Open);
        activity
    }

    pub(crate) fn set_source_active(
        &mut self,
        source_id: TransportMediaId,
        active: bool,
    ) -> Result<(), TransportAdapterError> {
        self.sources
            .get_mut(&source_id)
            .ok_or(TransportAdapterError::TransportUnavailable)?
            .set_source_active(active);
        if !active {
            self.keyframe_requests.forget_source(source_id);
            self.publisher_keyframes.cancel_source(source_id);
        }
        Ok(())
    }

    pub(crate) fn producer_rid_is_ready(
        &self,
        source_id: TransportMediaId,
        rid: Rid,
        now: Instant,
        max_age: Duration,
    ) -> bool {
        self.sources
            .get(&source_id)
            .is_some_and(|source| source.producer.rid_is_ready(rid, now, max_age))
    }

    pub(crate) fn set_local_pkt_gate(
        &mut self,
        source_id: TransportMediaId,
        packet_gate: Option<PacketLayerGate>,
    ) {
        if packet_gate.is_none() && !self.sources.contains_key(&source_id) {
            return;
        }
        self.source_mut(source_id).set_local_pkt_gate(packet_gate);
        self.prune_empty(source_id);
        debug!(
            ?source_id,
            effective_packet_gate = ?self.effective_packet_gate(source_id),
            "updated source packet gate"
        );
    }

    pub(crate) fn relay_targets_for_source(
        &self,
        source_id: TransportMediaId,
    ) -> Option<&[ActiveRelayTarget]> {
        self.sources
            .get(&source_id)
            .and_then(RouteSource::active_relay_targets)
    }

    pub(crate) fn active_relay_target_count(&self, source_id: TransportMediaId) -> usize {
        self.relay_targets_for_source(source_id)
            .map_or(0, <[ActiveRelayTarget]>::len)
    }
}
