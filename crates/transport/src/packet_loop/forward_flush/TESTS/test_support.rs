use super::{
    ForwardedPacket, PacketForwarder, PacketLoopState, SourcePolicySignal, WorkerMetrics,
    finish_incoming_stats, record_incoming_packet,
};

/// Runs the existing observation-only verification window over staged packets.
pub(crate) fn record_incoming_stats(
    state: &mut PacketLoopState,
    source_policy_signal: &SourcePolicySignal,
    metrics: &WorkerMetrics,
    forwarder: &mut PacketForwarder,
    packets: &mut [ForwardedPacket],
) {
    for packet in packets {
        let _ = record_incoming_packet(state, metrics, forwarder, packet);
    }
    finish_incoming_stats(state, source_policy_signal, metrics, forwarder);
}
