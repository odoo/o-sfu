use o_sfu_telemetry::metrics::WorkerMetrics;

use super::{super::state::PacketLoopState, PacketForwarder, forwarded_packet::ForwardedPacket};
pub(crate) use super::{
    forward_flush::{finish_incoming_stats, flush_packet_forwards, record_incoming_packet},
    forwarding_destination::{ForwardingDestination, LocalRtcPacketDestination},
    forwarding_planner::{PacketGateDecision, plan_forwards},
};
use crate::SourcePolicySignal;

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
