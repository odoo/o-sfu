#![allow(
    clippy::panic,
    reason = "rtc media route test support fails loudly when mandatory fixture setup is impossible"
)]

use std::time::Instant;

use o_sfu_model::UserId;
use o_sfu_rfc::rtp::CodecName;
use o_sfu_router::{
    MediaKind,
    rtp::{MediaFormat, MediaStream, PayloadType},
};
use str0m::{
    media::{KeyframeRequestKind, Mid, Rid},
    rtp::Ssrc,
};
use tokio::sync::mpsc;

use super::{
    super::{
        commands::{RouteControlRequest, RtcWorkerCommand},
        state::{PacketLoopState, relay_registry::RelayTargetId, route_control::PacketLayerGate},
    },
    collect_ready_session_keys,
    route_graph::{MediaWorkerScenario, prepare_source_session_with_rid},
    test_transport_session_key,
};
use crate::{TransportMediaId, TransportSessionKey};

pub fn drain_ready_sessions(state: &mut PacketLoopState) -> Vec<TransportSessionKey> {
    collect_ready_session_keys(state, Instant::now())
}

pub fn add_source_rid_stream(
    state: &mut PacketLoopState,
    src_key: &TransportSessionKey,
    src_mid: Mid,
    ssrc: u32,
    rid: Rid,
) {
    let Some(session) = state.users.get_mut(src_key) else {
        panic!("source session should exist before adding RID stream");
    };
    session
        .rtc
        .direct_api()
        .expect_stream_rx(Ssrc::from(ssrc), None, src_mid, Some(rid));
}

pub fn assert_consumer_packet_gate(
    state: &PacketLoopState,
    src_media: TransportMediaId,
    consumer_session: &TransportSessionKey,
    packet_gate: &PacketLayerGate,
    pending_gate: Option<&PacketLayerGate>,
) {
    assert!(state.routes.local_route(src_media).is_some_and(|route| {
        route.destinations().iter().any(|dst| {
            dst.dest_session == *consumer_session
                && &dst.delivery.effective_gate() == packet_gate
                && dst.delivery.pending_gate().as_ref() == pending_gate
        })
    }));
}

pub fn install_video_route_with_gate(
    state: &mut PacketLoopState,
    src_media: TransportMediaId,
    dst_key: &TransportSessionKey,
    dst_mid: Mid,
    packet_gate: PacketLayerGate,
) -> TransportMediaId {
    let mut scenario = MediaWorkerScenario::new(state);
    scenario.destination_with_gate(src_media, dst_key.clone(), dst_mid, packet_gate)
}

/// Registers VP8 `cam-up` and `cam-down` media waiting for `rid` keyframes.
pub fn install_vp8_route_awaiting_keyframe(
    state: &mut PacketLoopState,
    src_key: &TransportSessionKey,
    dst_key: TransportSessionKey,
    rid: Rid,
) -> TransportMediaId {
    let src_mid = Mid::from("cam-up");
    let src_media = prepare_source_session_with_rid(state, src_key, src_mid, 4_321, Some(rid));
    let format = MediaFormat::new(
        MediaKind::Video,
        CodecName::Vp8,
        PayloadType::new(111),
        90_000,
    );
    state
        .routes
        .refresh_packet_inspector(src_media, &MediaStream::new(vec![format], vec![], vec![]));
    MediaWorkerScenario::new(state).install_destination(
        src_media,
        dst_key,
        Mid::from("cam-down"),
        PacketLayerGate::Block,
        Some(PacketLayerGate::Rid(rid)),
    );
    src_media
}

pub fn assert_remote_keyframe_command(
    control_rx: &mut mpsc::Receiver<RtcWorkerCommand>,
    src_key: &TransportSessionKey,
    src_media: TransportMediaId,
    target_id: RelayTargetId,
    rid: Option<Rid>,
) {
    loop {
        match control_rx.try_recv().ok() {
            Some(RtcWorkerCommand::RouteControl(
                RouteControlRequest::SetRemoteSourcePacketGate { .. },
            )) => {}
            command => {
                assert!(matches!(
                    command,
                    Some(RtcWorkerCommand::RouteControl(RouteControlRequest::RequestRemoteKeyframe {
                            source,
                            target_id: forwarded_target_id,
                            rid: forwarded_rid,
                            kind: KeyframeRequestKind::Pli,
                        })) if source.session_key() == src_key
                        && source.transport_media_id() == src_media
                        && forwarded_target_id == target_id
                        && forwarded_rid == rid
                ));
                return;
            }
        }
    }
}

pub fn assert_relay_target_add_command(
    control_rx: &mut mpsc::Receiver<RtcWorkerCommand>,
    src_key: &TransportSessionKey,
    src_media: TransportMediaId,
    target_id: RelayTargetId,
    packet_gate: PacketLayerGate,
) {
    assert!(matches!(
        control_rx.try_recv().ok(),
        Some(RtcWorkerCommand::RouteControl(RouteControlRequest::AddRelayTarget {
            source,
            target,
            packet_gate: forwarded_packet_gate,
        })) if source.session_key() == src_key
            && source.transport_media_id() == src_media
            && target.id == target_id
            && forwarded_packet_gate == packet_gate
    ));
}

pub fn assert_relay_target_remove_command(
    control_rx: &mut mpsc::Receiver<RtcWorkerCommand>,
    src_media: TransportMediaId,
    target_id: RelayTargetId,
) {
    assert!(matches!(
        control_rx.try_recv().ok(),
        Some(RtcWorkerCommand::RouteControl(RouteControlRequest::RemoveRelayTarget {
            source,
            target_id: removed_target_id,
        })) if source.transport_media_id() == src_media && removed_target_id == target_id
    ));
}

pub fn assert_remote_packet_gate_command(
    control_rx: &mut mpsc::Receiver<RtcWorkerCommand>,
    src_key: &TransportSessionKey,
    src_media: TransportMediaId,
    target_id: RelayTargetId,
    packet_gate: PacketLayerGate,
) {
    assert!(matches!(
        control_rx.try_recv().ok(),
        Some(RtcWorkerCommand::RouteControl(RouteControlRequest::SetRemoteSourcePacketGate {
                source,
                target_id: forwarded_target_id,
                packet_gate: forwarded_packet_gate,
            })) if source.session_key() == src_key
            && source.transport_media_id() == src_media
            && forwarded_target_id == target_id
            && forwarded_packet_gate == packet_gate
    ));
}

pub fn test_source_session_key(seed: u64) -> TransportSessionKey {
    test_transport_session_key(seed, 0, seed + 1, test_user_id(seed + 2))
}

pub fn test_consumer_session_key(seed: u64) -> TransportSessionKey {
    test_consumer_session_key_on_worker(seed, 0)
}

pub fn test_consumer_session_key_on_worker(
    seed: u64,
    media_worker_id: usize,
) -> TransportSessionKey {
    test_transport_session_key(seed, media_worker_id, seed + 3, test_user_id(seed + 4))
}

fn test_user_id(value: u64) -> UserId {
    let Ok(value) = i64::try_from(value) else {
        panic!("test user id seed should fit in i64");
    };
    UserId::Integer(value)
}
