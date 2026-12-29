pub mod log_capture;
#[cfg(test)]
mod media_routes;
mod media_transport;
#[cfg(any(test, feature = "internal-benchmarks"))]
mod packets;
mod probe;
#[cfg(any(test, feature = "internal-benchmarks"))]
mod remote_control;
#[cfg(any(test, feature = "internal-benchmarks"))]
mod route_graph;
mod rtc_peer;

#[cfg(test)]
use std::time::Instant;

#[cfg(test)]
pub(super) use media_routes::{
    add_source_rid_stream, assert_consumer_packet_gate, assert_relay_target_add_command,
    assert_relay_target_remove_command, assert_remote_keyframe_command,
    assert_remote_packet_gate_command, drain_ready_sessions, install_video_route_with_gate,
    install_vp8_route_awaiting_keyframe, test_consumer_session_key,
    test_consumer_session_key_on_worker, test_source_session_key,
};
#[cfg(test)]
pub(crate) use media_transport::WorkerCommandLog;
pub use media_transport::{
    MediaTransportTestApi, test_media_transport, test_media_transport_config,
    test_media_transport_deps, test_media_transport_with_metrics, test_rtc_port_range,
};
#[cfg(any(test, feature = "internal-benchmarks"))]
use o_sfu_model::UserId;
pub use probe::{DebugPacketGate, DebugProbeUnavailable, DebugRouteDestination, DebugRouteEntry};
pub(super) use probe::{
    DebugProbe, DebugProbeRequest, ObserveAudioActivityProbe, ReceiverBweTargetProbe,
    RecordIncomingMediaProbe, RouteEntryByConsumerMidProbe, RouteEntryByMediaIdProbe,
    RouteEntryProbe, SessionStreamTxSsrcProbe,
};
#[cfg(test)]
pub(super) use probe::{
    FailSessionProbe, RememberRemoteAddrProbe, SessionStreamRxSsrcProbe, observe_speech,
};
#[cfg(test)]
pub(super) use remote_control::{register_remote_source_control, saturated_remote_control};
#[cfg(any(test, feature = "internal-benchmarks"))]
pub(super) use remote_control::{register_saturated_remote_source, remote_source_control};
pub use rtc_peer::Peer;
#[cfg(test)]
pub(super) use {
    self::packets::sample_rtp_packet,
    super::packet_loop::forwarded_packet::test_support::{
        sample_already_relayed_audio_packet_at, sample_already_relayed_packet,
        sample_forwarded_packet_with_audio_level, sample_local_forwarded_packet,
        sample_local_repaired_packet,
    },
};
#[cfg(feature = "internal-benchmarks")]
pub(super) use {
    self::packets::sample_rtp_packet_with_len,
    super::packet_loop::forwarded_packet::test_support::{
        BenchmarkPacketStaging, BenchmarkStreamIdentity, reset_packet_resolution,
        restage_packet_for_benchmark, sample_local_forwarded_packet_for_benchmark,
        sample_local_forwarded_packet_without_mid_for_benchmark,
    },
};

#[cfg(any(test, feature = "internal-benchmarks"))]
pub(super) use self::{
    packets::serialize_stun_message,
    route_graph::{MediaWorkerScenario, prepare_source_session, prepare_source_session_with_rid},
};
#[cfg(any(test, feature = "internal-benchmarks"))]
pub use super::packet_loop::forwarded_packet::test_support::sample_forwarded_packet;
#[cfg(test)]
pub(super) use super::packet_loop::forwarded_packet::test_support::sample_forwarded_packet_without_mid;
#[cfg(any(test, feature = "internal-benchmarks"))]
pub(super) use super::packet_loop::forwarded_packet::test_support::{
    resolve_sample_packet, sample_forwarded_packet_with_rid,
};
#[cfg(any(test, feature = "internal-benchmarks"))]
use crate::{ConnectionId, MediaWorkerId, RoomInstanceId, TransportSessionKey};

#[cfg(test)]
pub(super) fn collect_ready_session_keys(
    state: &mut super::state::PacketLoopState,
    now: Instant,
) -> Vec<TransportSessionKey> {
    let mut ready_handles = Vec::new();
    state.collect_ready_sessions(now, &mut ready_handles);
    ready_handles
        .into_iter()
        .filter_map(|session_handle| state.users.key_for_handle(session_handle).cloned())
        .collect()
}

#[cfg(test)]
impl super::state::PacketLoopState {
    pub(crate) fn update_session_timeout(
        &mut self,
        session_key: &TransportSessionKey,
        next_timeout: Option<Instant>,
    ) {
        let Some(session_handle) = self.users.handle_for_key(session_key) else {
            return;
        };
        self.update_session_timeout_by_handle(session_handle, next_timeout);
    }
}

#[cfg(any(test, feature = "internal-benchmarks"))]
#[must_use]
pub fn test_transport_session_key(
    room_instance_id: u64,
    media_worker_id: usize,
    connection_id: u64,
    user_id: UserId,
) -> TransportSessionKey {
    TransportSessionKey::new(
        RoomInstanceId::from_raw(room_instance_id),
        MediaWorkerId::from_raw(media_worker_id),
        ConnectionId::from_raw(connection_id),
        user_id,
    )
}
