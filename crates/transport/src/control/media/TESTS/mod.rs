#![allow(
    clippy::panic,
    reason = "media worker tests use panic only for mandatory fixture setup failures"
)]

#[path = "decoder_delivery.rs"]
mod decoder_delivery;
#[path = "fixtures.rs"]
mod fixtures;

use std::{
    collections::BTreeSet,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use o_sfu_model::UserId;
use o_sfu_rfc::rtp::{self, CodecName};
use o_sfu_router::{
    MediaKind as RouterMediaKind,
    rtp::{
        CodecSetting, MediaFormat, MediaStream as RouterRtpParameters, PayloadType, RtcpFeedback,
        RtcpFeedbackKind, StreamBinding,
    },
};
use o_sfu_telemetry::metrics::{
    RtcKeyframeRequestOutcome, RtcRemoteControlDropKind, RtcRemotePacketGateConvergence,
    RtcRouteControlOutcome, RuntimeMetrics, WorkerMetrics,
};
use str0m::{
    media::{Frequency, KeyframeRequestKind, MediaKind, Mid, Pt, Rid},
    rtp::Ssrc,
};
use tokio::sync::mpsc;

use self::fixtures::{
    LocalVideoRoute, RemoteVideoRoute, prepare_pending_selected_rid_route,
    set_consumer_packet_gate_at,
};
use super::{
    AddSendMediaRequest, apply_media_control_batch, apply_route_control_request,
    worker_add_send_media, worker_remove_media,
};
use crate::{
    Bitrate, CodecPreferences, ConsumerActivity, ConsumerRouteControl, ConsumerRouteControlOutcome,
    MediaCodecFlags, ProducerActivity, ProducerRouteControl, RtpProfile, SourceActivityRevision,
    SourceActivityUpdate, SourceSyncPolicy, TransportAdapterError, TransportConsumerRoute,
    TransportMediaId, TransportSessionKey, TransportSourceKey, VideoBitrateLimits, bootstrap,
    codec,
    commands::{
        RelayTarget, RemoteSourceControl, RouteControlRequest, RtcWorkerCommand,
        WorkerMediaControlBatch, WorkerMediaControlBatchOutcome,
    },
    consumer_egress::test_support::{SourceRtpIdentity, project_identity, queue_repairable_write},
    negotiator,
    recovery::{
        drain_due_publisher_kf, request_consumer_feedback_kf, retry_source_kf,
        test_support::{observe_src_rid_ready, request_recovery_kf},
        worker_request_remote_kf, worker_request_resumed_video_kf,
    },
    state::{
        PacketLoopState,
        keyframe_tracker::{
            KeyframeRequestDecision, KeyframeRequestOrigin, PublisherRequestDemand,
            SourceKeyframeRequest,
        },
        media_registry::{ConsumerKeyframeTarget, RegisteredMediaHandle},
        relay_registry::{RelayPacketMailbox, RelayTargetId},
        route_control::PacketLayerGate,
        route_table::RemoteSourceRegistration,
        slots::{ConsumerStreamHandle, RouteDestinationHandle},
        source_route::BoundEgress,
    },
    test_support::{
        MediaWorkerScenario, add_source_rid_stream, assert_consumer_packet_gate,
        assert_relay_target_add_command, assert_relay_target_remove_command,
        assert_remote_keyframe_command, assert_remote_packet_gate_command, drain_ready_sessions,
        install_video_route_with_gate, prepare_source_session, prepare_source_session_with_rid,
        register_remote_source_control, register_saturated_remote_source, remote_source_control,
        sample_rtp_packet, saturated_remote_control, test_consumer_session_key,
        test_consumer_session_key_on_worker, test_source_session_key, test_transport_session_key,
    },
};

fn apply_source_activity(
    state: &mut PacketLoopState,
    worker_metrics: &WorkerMetrics,
    source: TransportSourceKey,
    update: SourceActivityUpdate,
    now: Instant,
) {
    let outcome = apply_media_control_batch(
        state,
        worker_metrics,
        Bitrate::from_mbps(10),
        now,
        WorkerMediaControlBatch::ProducerActivity(vec![ProducerRouteControl { source, update }]),
    );
    let WorkerMediaControlBatchOutcome::Applied(results) = outcome else {
        panic!("producer activity should return applied results");
    };
    assert_eq!(results, vec![Ok(())]);
}

fn arm_destination_repair(
    state: &mut PacketLoopState,
    consumer_session: &TransportSessionKey,
    src_media: TransportMediaId,
    now: Instant,
) -> Result<ConsumerStreamHandle, &'static str> {
    let destination = state
        .routes
        .local_route(src_media)
        .and_then(|entry| {
            entry
                .destinations()
                .iter()
                .find(|destination| destination.dest_session == *consumer_session)
        })
        .cloned()
        .ok_or("local route should have one destination")?;
    let mid = destination
        .egress
        .ok_or("local route destination should have a MID")?
        .mid;
    bootstrap::test_support::ensure_session_rtc_state(
        &mut state.users,
        &destination.dest_session,
        SocketAddr::from(([127, 0, 0, 1], 47_900)),
        Bitrate::from_mbps(10),
    )
    .map_err(|_error| "consumer session should bootstrap")?;
    let stream = state
        .users
        .get_mut(&destination.dest_session)
        .ok_or("consumer session should exist")?
        .consumer_streams
        .allocate(mid);
    let removed = state
        .routes
        .remove_consumer_route(
            src_media,
            &destination.dest_session,
            destination.dest_transport_media_id,
        )
        .ok_or("local route destination should remain registered")?;
    let mut removed = removed.destination;
    removed.egress = Some(BoundEgress { mid, stream });
    removed.repair_enabled = true;
    state.routes.add_consumer_route(src_media, removed);
    let session = state
        .users
        .get_mut(&destination.dest_session)
        .ok_or("consumer session should exist")?;
    if session.rtc.media(mid).is_none() {
        session
            .rtc
            .direct_api()
            .declare_media(mid, MediaKind::Video);
    }
    let primary_ssrc = {
        let mut api = session.rtc.direct_api();
        let primary_ssrc = api.new_ssrc();
        let repair_ssrc = api.new_ssrc();
        api.declare_stream_tx(primary_ssrc, Some(repair_ssrc), mid, None);
        primary_ssrc
    };
    queue_repairable_write(&mut session.consumer_streams, stream, primary_ssrc);
    let packet = sample_rtp_packet(0, *primary_ssrc);
    session.note_repairable_transmit(&packet, now);
    if !session.consumer_streams.rtx_cache_is_armed(stream) {
        return Err("repair cache should be armed");
    }
    Ok(stream)
}

fn destination_repair_is_armed(
    state: &mut PacketLoopState,
    consumer_session: &TransportSessionKey,
    stream: ConsumerStreamHandle,
) -> bool {
    state
        .users
        .get_mut(consumer_session)
        .is_some_and(|session| session.consumer_streams.rtx_cache_is_armed(stream))
}

fn arm_route_repair(
    route: &mut LocalVideoRoute,
    now: Instant,
) -> Result<ConsumerStreamHandle, &'static str> {
    arm_destination_repair(
        &mut route.state,
        &route.consumer_session,
        route.src_media,
        now,
    )
}

fn route_repair_is_armed(route: &mut LocalVideoRoute, stream: ConsumerStreamHandle) -> bool {
    destination_repair_is_armed(&mut route.state, &route.consumer_session, stream)
}

#[test]
fn consumer_inactive_invalidates_repair_cache() -> Result<(), &'static str> {
    let mut route = LocalVideoRoute::new(93, 93_000);
    let stream = arm_route_repair(&mut route, Instant::now())?;
    let consumer_route = route.consumer_route();
    let outcome = apply_media_control_batch(
        &mut route.state,
        &route.worker_metrics,
        Bitrate::from_mbps(10),
        Instant::now(),
        WorkerMediaControlBatch::ConsumerFollowUp(vec![
            ConsumerRouteControl::new(consumer_route).activity(ConsumerActivity::Inactive),
        ]),
    );

    assert!(matches!(
        outcome,
        WorkerMediaControlBatchOutcome::Consumers(_)
    ));
    assert!(!route_repair_is_armed(&mut route, stream));
    Ok(())
}

#[test]
fn consumer_gate_batch_isolates_failures_and_invalidates_repair() -> Result<(), &'static str> {
    let mut route = LocalVideoRoute::new(94, 94_000);
    let stream = arm_route_repair(&mut route, Instant::now())?;
    let consumer_route = route.consumer_route();
    let missing = TransportConsumerRoute::new(
        consumer_route.consumer_session_key().clone(),
        TransportMediaId::new(u64::MAX),
        consumer_route.source().clone(),
    );
    let wrong_source = TransportConsumerRoute::new(
        consumer_route.consumer_session_key().clone(),
        consumer_route.consumer_transport_media_id(),
        TransportSourceKey::new(
            route.source_session.clone(),
            TransportMediaId::new(u64::MAX),
        ),
    );
    let WorkerMediaControlBatchOutcome::Applied(results) = apply_media_control_batch(
        &mut route.state,
        &route.worker_metrics,
        Bitrate::from_mbps(10),
        Instant::now(),
        WorkerMediaControlBatch::ConsumerGates {
            source: consumer_route.source().clone(),
            updates: vec![
                (missing, PacketLayerGate::Block),
                (wrong_source, PacketLayerGate::Block),
                (consumer_route, PacketLayerGate::Block),
            ],
        },
    ) else {
        panic!("consumer gate batch should return applied results");
    };
    assert_eq!(
        results,
        vec![
            Err(TransportAdapterError::TransportUnavailable),
            Err(TransportAdapterError::InvalidInput),
            Ok(()),
        ]
    );
    assert!(!route_repair_is_armed(&mut route, stream));
    Ok(())
}

#[test]
fn transmit_classification_arms_only_primary_repair_cache() -> Result<(), &'static str> {
    let now = Instant::now();
    let mut route = LocalVideoRoute::new(97, 97_000);
    let stream = arm_route_repair(&mut route, now)?;
    let session = route
        .state
        .users
        .get_mut(&route.consumer_session)
        .ok_or("consumer session should exist")?;
    let (primary_ssrc, repair_ssrc) = {
        let mut api = session.rtc.direct_api();
        let stream_tx = api
            .stream_tx_by_mid(Mid::from("cam-down"), None)
            .ok_or("repair transmit stream should exist")?;
        (
            stream_tx.ssrc(),
            stream_tx.rtx().ok_or("repair SSRC should exist")?,
        )
    };
    session.invalidate_rtx_stream(stream);
    queue_repairable_write(&mut session.consumer_streams, stream, primary_ssrc);

    let repair = sample_rtp_packet(0, *repair_ssrc);
    session.note_repairable_transmit(&repair, now);
    // A receiver report with no report blocks provides valid non-RTP input.
    // https://www.rfc-editor.org/rfc/rfc3550.html#section-6.4.2
    let rtcp = rtp::rtcp_receiver_report_without_report_blocks(rtp::Ssrc::from(0));
    session.note_repairable_transmit(&rtcp, now);
    assert!(!session.consumer_streams.rtx_cache_is_armed(stream));

    let primary = sample_rtp_packet(0, *primary_ssrc);
    session.note_repairable_transmit(&primary, now);
    assert!(session.consumer_streams.rtx_cache_is_armed(stream));

    session.expire_rtx_streams(now + Duration::from_secs(3));
    assert!(!session.consumer_streams.rtx_cache_is_armed(stream));
    let mut api = session.rtc.direct_api();
    assert!(
        api.stream_tx_by_mid(Mid::from("cam-down"), None)
            .is_some_and(|stream_tx| {
                stream_tx.ssrc() == primary_ssrc && stream_tx.rtx() == Some(repair_ssrc)
            })
    );
    Ok(())
}

#[test]
fn source_inactive_invalidates_destination_repair_cache() -> Result<(), &'static str> {
    let mut route = LocalVideoRoute::new(95, 95_000);
    let stream = arm_route_repair(&mut route, Instant::now())?;
    let source = TransportSourceKey::new(route.source_session.clone(), route.src_media);

    apply_source_activity(
        &mut route.state,
        &route.worker_metrics,
        source,
        SourceActivityUpdate::new(
            ProducerActivity::Inactive,
            SourceActivityRevision::default().next(),
        ),
        Instant::now(),
    );

    assert!(!route_repair_is_armed(&mut route, stream));
    Ok(())
}

#[test]
fn consumer_removal_releases_repair_state() -> Result<(), &'static str> {
    let mut route = LocalVideoRoute::new(96, 96_000);
    let stream = arm_route_repair(&mut route, Instant::now())?;

    route.state.remove_consumer_route(
        &route.consumer_session,
        route.consumer_media,
        route.src_media,
    );

    assert!(!route_repair_is_armed(&mut route, stream));
    Ok(())
}

#[test]
fn media_removal_rejects_a_registered_handle_without_its_owner_session() {
    let source_session = test_source_session_key(91);
    let source_mid = Mid::from("cam-up");
    let mut state = PacketLoopState::default();
    let source_media = prepare_source_session(&mut state, &source_session, source_mid, 91_000);
    state.register_media_handle(RegisteredMediaHandle::Producer {
        session_key: source_session.clone(),
        mid: Some(source_mid),
    });
    assert!(state.users.remove(&source_session).is_some());

    assert_eq!(
        worker_remove_media(&mut state, &Arc::default(), &source_session, source_media),
        Err(TransportAdapterError::InvalidInput)
    );
    assert!(state.media_handle(source_media).is_some());
}

#[test]
fn producer_removal_preserves_shared_mid_repair_identity() {
    let source_session = test_source_session_key(92);
    let source_mid = Mid::from("cam-up");
    let primary_ssrc = Ssrc::from(92_000);
    let repair_ssrc = Ssrc::from(92_001);
    let sibling_primary_ssrc = Ssrc::from(92_010);
    let sibling_repair_ssrc = Ssrc::from(92_011);
    let mut state = PacketLoopState::default();
    let source_media =
        prepare_source_session(&mut state, &source_session, source_mid, *primary_ssrc);
    state.refresh_producer_ssrcs(
        &source_session,
        source_mid,
        &RouterRtpParameters::new(
            vec![],
            vec![],
            vec![StreamBinding::new().with_ssrc(*primary_ssrc)],
        ),
    );
    let sibling_media = state.register_media_handle(RegisteredMediaHandle::Producer {
        session_key: source_session.clone(),
        mid: Some(source_mid),
    });
    let sibling_binding = StreamBinding::new()
        .with_ssrc(*sibling_primary_ssrc)
        .with_repair_ssrc(*sibling_repair_ssrc);
    state.refresh_producer_ssrcs(
        &source_session,
        source_mid,
        &RouterRtpParameters::new(vec![], vec![], vec![sibling_binding.clone()]),
    );
    let parameters = RouterRtpParameters::new(
        vec![],
        vec![],
        vec![
            StreamBinding::new()
                .with_ssrc(*primary_ssrc)
                .with_repair_ssrc(*repair_ssrc),
            sibling_binding,
        ],
    )
    .with_mid(source_mid.to_string());
    let Some(session_state) = state.users.get_mut(&source_session) else {
        panic!("source session should exist after setup");
    };
    {
        let mut api = session_state.rtc.direct_api();
        assert!(api.remove_stream_rx(primary_ssrc));
        api.expect_stream_rx(primary_ssrc, Some(repair_ssrc), source_mid, None);
        api.expect_stream_rx(
            sibling_primary_ssrc,
            Some(sibling_repair_ssrc),
            source_mid,
            None,
        );
    }
    session_state
        .sdp_negotiation
        .seed_negotiated_producer_parameters(source_mid, parameters);

    assert!(
        worker_remove_media(&mut state, &Arc::default(), &source_session, source_media,).is_ok()
    );

    let Some(session_state) = state.users.get_mut(&source_session) else {
        panic!("shared source session should remain after sibling removal");
    };
    {
        let mut api = session_state.rtc.direct_api();
        assert!(api.stream_rx(&primary_ssrc).is_none());
        assert!(
            api.stream_rx(&sibling_primary_ssrc)
                .is_some_and(|stream| stream.rtx() == Some(sibling_repair_ssrc))
        );
    }
    assert!(
        session_state
            .sdp_negotiation
            .has_negotiated_producer_parameters(source_mid)
    );
    assert_eq!(
        state.src_media_for_mid(&source_session, source_mid),
        Some(sibling_media)
    );
    assert_eq!(
        state.src_media_for_ssrc(&source_session, sibling_primary_ssrc),
        Some(sibling_media)
    );

    assert!(
        worker_remove_media(&mut state, &Arc::default(), &source_session, sibling_media).is_ok()
    );
    let Some(session_state) = state.users.get(&source_session) else {
        panic!("source session should remain after removing final sibling");
    };
    assert!(
        !session_state
            .sdp_negotiation
            .has_negotiated_producer_parameters(source_mid)
    );
}

/// Registers consumer media sharing an m-section without a route destination.
fn register_routeless_consumer(
    state: &mut PacketLoopState,
    session_key: &TransportSessionKey,
    mid: Mid,
    src_media: TransportMediaId,
) -> TransportMediaId {
    state.register_media_handle(RegisteredMediaHandle::Consumer {
        session_key: session_key.clone(),
        mid: Some(mid),
        src_media,
        destination: RouteDestinationHandle::unissued(),
    })
}

#[test]
fn nack_totals_reset_after_the_last_mid_handle_is_removed() -> Result<(), &'static str> {
    let mut route = LocalVideoRoute::new(98, 98_000);
    let shared_mid = Mid::from("cam-down");
    let unrelated_mid = Mid::from("screen-up");
    let consumer_key = route.consumer_session.clone();
    let sibling_media =
        register_routeless_consumer(&mut route.state, &consumer_key, shared_mid, route.src_media);
    arm_route_repair(&mut route, Instant::now())?;

    let Some(session) = route.state.users.get_mut(&consumer_key) else {
        panic!("consumer session should exist after setup");
    };
    session.sdp_negotiation.mark_initial_offer_applied();
    let totals = &mut session.nack_totals;
    assert_eq!(
        (
            totals.sent_to_publisher(shared_mid, None, 50),
            totals.received_from_subscriber(shared_mid, None, 70),
            totals.sent_to_publisher(unrelated_mid, None, 100),
            totals.received_from_subscriber(unrelated_mid, None, 200),
        ),
        (50, 70, 100, 200)
    );

    assert!(
        worker_remove_media(
            &mut route.state,
            &Arc::default(),
            &consumer_key,
            route.consumer_media,
        )
        .is_ok()
    );
    let Some(session) = route.state.users.get_mut(&consumer_key) else {
        panic!("consumer session should remain while a MID sibling exists");
    };
    assert!(
        session
            .rtc
            .direct_api()
            .stream_tx_by_mid(shared_mid, None)
            .is_some()
    );
    let totals = &mut session.nack_totals;
    assert_eq!(
        (
            totals.sent_to_publisher(shared_mid, None, 55),
            totals.received_from_subscriber(shared_mid, None, 77),
        ),
        (5, 7)
    );

    assert!(
        worker_remove_media(
            &mut route.state,
            &Arc::default(),
            &consumer_key,
            sibling_media,
        )
        .is_ok()
    );
    let Some(session) = route.state.users.get_mut(&consumer_key) else {
        panic!("consumer session should remain after last-handle removal");
    };
    assert!(
        session
            .rtc
            .direct_api()
            .stream_tx_by_mid(shared_mid, None)
            .is_none()
    );
    register_routeless_consumer(&mut route.state, &consumer_key, shared_mid, route.src_media);
    let Some(session) = route.state.users.get_mut(&consumer_key) else {
        panic!("consumer session should remain after media recreation");
    };
    session.rtc.direct_api().declare_stream_tx(
        Ssrc::from(98_100),
        Some(Ssrc::from(98_101)),
        shared_mid,
        None,
    );
    let totals = &mut session.nack_totals;
    assert_eq!(
        (
            totals.sent_to_publisher(shared_mid, None, 60),
            totals.received_from_subscriber(shared_mid, None, 80),
            totals.sent_to_publisher(unrelated_mid, None, 109),
            totals.received_from_subscriber(unrelated_mid, None, 211),
        ),
        (60, 80, 9, 11)
    );
    Ok(())
}

#[test]
fn remote_keyframe_requests_drop_when_the_relay_target_is_inactive() {
    let source_session = test_source_session_key(101);
    let source_mid = Mid::from("cam-up");
    let mut state = PacketLoopState::default();
    let metrics = RuntimeMetrics::default();
    let worker_metrics = metrics.register_worker(0);
    let (_mailbox, _relay_rx) = RelayPacketMailbox::channel_for_test();
    let src_media = prepare_source_session(&mut state, &source_session, source_mid, 66_666);

    apply_route_control_request(
        &mut state,
        &worker_metrics,
        Instant::now(),
        RouteControlRequest::RequestRemoteKeyframe {
            source: TransportSourceKey::new(source_session.clone(), src_media),
            target_id: RelayTargetId::new(7),
            rid: None,
            kind: KeyframeRequestKind::Pli,
        },
    );

    assert!(drain_ready_sessions(&mut state).is_empty());
    let snapshot = metrics.worker_totals();
    assert_eq!(snapshot.route_control[RtcRouteControlOutcome::Forwarded], 0);
    assert_eq!(snapshot.route_control[RtcRouteControlOutcome::Absorbed], 0);
    assert_eq!(
        snapshot.route_control[RtcRouteControlOutcome::RouteGatedRelayDrop],
        1
    );
}

#[test]
fn remote_source_activity_gates_feedback_and_rejects_stale_reconciliation() {
    let now = Instant::now();
    let mut route = RemoteVideoRoute::new(106, 66_668, 10);
    let source = TransportSourceKey::new(route.source_session.clone(), route.src_media);
    let first_revision = SourceActivityRevision::default().next();
    let second_revision = first_revision.next();
    let third_revision = second_revision.next();

    assert_remote_packet_gate_command(
        &mut route.control_rx,
        &route.source_session,
        route.src_media,
        route.target_id,
        PacketLayerGate::Open,
    );
    route.request_kf();
    route.request_kf();
    assert_remote_keyframe_command(
        &mut route.control_rx,
        &route.source_session,
        route.src_media,
        route.target_id,
        None,
    );
    assert!(route.state.routes.next_kf_deadline().is_some());
    apply_route_control_request(
        &mut route.state,
        &route.worker_metrics,
        Instant::now(),
        RouteControlRequest::SetRemoteSourceActivity {
            source: source.clone(),
            update: SourceActivityUpdate::new(ProducerActivity::Inactive, second_revision),
        },
    );

    assert!(!route.state.routes.source_is_active(route.src_media));
    let mut retries = Vec::new();
    route
        .state
        .routes
        .drain_due_kf_reqs(now + Duration::from_secs(2), &mut retries);
    assert!(retries.is_empty());
    let WorkerMediaControlBatchOutcome::Consumers(results) = route.request_kf() else {
        panic!("inactive source feedback should return a consumer result");
    };
    assert_eq!(results, [ConsumerRouteControlOutcome::default()]);
    assert!(route.control_rx.try_recv().is_err());

    apply_route_control_request(
        &mut route.state,
        &route.worker_metrics,
        Instant::now(),
        RouteControlRequest::SetRemoteSourceActivity {
            source: source.clone(),
            update: SourceActivityUpdate::new(ProducerActivity::Active, first_revision),
        },
    );
    assert!(!route.state.routes.source_is_active(route.src_media));

    for wrong_source in [
        TransportSourceKey::new(test_source_session_key(107), route.src_media),
        TransportSourceKey::new(
            route.source_session.clone(),
            TransportMediaId::new(u64::MAX),
        ),
    ] {
        apply_route_control_request(
            &mut route.state,
            &route.worker_metrics,
            Instant::now(),
            RouteControlRequest::SetRemoteSourceActivity {
                source: wrong_source,
                update: SourceActivityUpdate::new(ProducerActivity::Active, third_revision),
            },
        );
        assert!(!route.state.routes.source_is_active(route.src_media));
    }

    apply_route_control_request(
        &mut route.state,
        &route.worker_metrics,
        Instant::now(),
        RouteControlRequest::SetRemoteSourceActivity {
            source,
            update: SourceActivityUpdate::new(ProducerActivity::Active, third_revision),
        },
    );
    assert!(route.state.routes.source_is_active(route.src_media));
    assert!(route.control_rx.try_recv().is_err());
}

#[test]
fn source_worker_defers_coalesced_remote_keyframe_requests() {
    let source_session = test_source_session_key(111);
    let source_mid = Mid::from("cam-up");
    let mut state = PacketLoopState::default();
    let metrics = RuntimeMetrics::default();
    let worker_metrics = metrics.register_worker(0);
    let (mailbox, _relay_rx) = RelayPacketMailbox::channel_for_test();
    let src_media = prepare_source_session(&mut state, &source_session, source_mid, 77_777);
    let relay_target_id = RelayTargetId::new(8);
    let other_relay_target_id = RelayTargetId::new(9);
    let (other_mailbox, _other_relay_rx) = RelayPacketMailbox::channel_for_test();

    let _activity = state
        .routes
        .add_open_relay_target(src_media, relay_target_id, mailbox);
    let _activity =
        state
            .routes
            .add_open_relay_target(src_media, other_relay_target_id, other_mailbox);

    apply_route_control_request(
        &mut state,
        &worker_metrics,
        Instant::now(),
        RouteControlRequest::RequestRemoteKeyframe {
            source: TransportSourceKey::new(source_session.clone(), src_media),
            target_id: relay_target_id,
            rid: None,
            kind: KeyframeRequestKind::Pli,
        },
    );
    apply_route_control_request(
        &mut state,
        &worker_metrics,
        Instant::now(),
        RouteControlRequest::RequestRemoteKeyframe {
            source: TransportSourceKey::new(source_session.clone(), src_media),
            target_id: relay_target_id,
            rid: None,
            kind: KeyframeRequestKind::Pli,
        },
    );
    apply_route_control_request(
        &mut state,
        &worker_metrics,
        Instant::now(),
        RouteControlRequest::RequestRemoteKeyframe {
            source: TransportSourceKey::new(source_session.clone(), src_media),
            target_id: other_relay_target_id,
            rid: None,
            kind: KeyframeRequestKind::Fir,
        },
    );

    assert_eq!(
        drain_ready_sessions(&mut state),
        vec![source_session.clone()]
    );
    let snapshot = metrics.worker_totals();
    assert_eq!(snapshot.route_control[RtcRouteControlOutcome::Forwarded], 1);
    assert_eq!(
        snapshot.keyframe_requests[RtcKeyframeRequestOutcome::Deferred],
        2
    );
    assert_eq!(snapshot.route_control[RtcRouteControlOutcome::Absorbed], 0);
    assert_eq!(
        snapshot.route_control[RtcRouteControlOutcome::RouteGatedRelayDrop],
        0
    );
    assert!(state.routes.next_kf_deadline().is_none());
    state.routes.remove_relay_target(src_media, relay_target_id);
    let Some(deadline) = state.routes.publisher_keyframes.next_deadline() else {
        panic!("publisher deferred request should have a deadline");
    };
    drain_due_publisher_kf(&mut state, &worker_metrics, deadline);
    assert_eq!(drain_ready_sessions(&mut state), vec![source_session]);
    assert_eq!(
        metrics.worker_totals().route_control[RtcRouteControlOutcome::Forwarded],
        2
    );
}

#[test]
fn source_only_activity_respects_revision_and_media_kind() {
    for (seed, ssrc, kind, expected_kf) in [
        (112, 77_778, MediaKind::Video, 1),
        (113, 77_779, MediaKind::Audio, 0),
    ] {
        let now = Instant::now();
        let source_session = test_source_session_key(seed);
        let mut state = PacketLoopState::default();
        let metrics = RuntimeMetrics::default();
        let worker_metrics = metrics.register_worker(0);
        assert!(
            bootstrap::test_support::ensure_session_rtc_state(
                &mut state.users,
                &source_session,
                SocketAddr::from(([127, 0, 0, 1], 47_001)),
                Bitrate::from_mbps(10),
            )
            .is_ok()
        );
        let source_mid = Mid::from(if kind == MediaKind::Video {
            "cam-up"
        } else {
            "aud-up"
        });
        let Some(session) = state.users.get_mut(&source_session) else {
            panic!("source session should exist after RTC state bootstrap");
        };
        let mut direct_api = session.rtc.direct_api();
        direct_api.declare_media(source_mid, kind);
        direct_api.expect_stream_rx(Ssrc::from(ssrc), None, source_mid, None);
        let src_media = state.register_media_handle(RegisteredMediaHandle::Producer {
            session_key: source_session.clone(),
            mid: Some(source_mid),
        });
        let source = TransportSourceKey::new(source_session.clone(), src_media);
        let pause_revision = SourceActivityRevision::default().next();
        let resume_revision = pause_revision.next();
        assert!(state.routes.local_route(src_media).is_none());

        apply_source_activity(
            &mut state,
            &worker_metrics,
            source.clone(),
            SourceActivityUpdate::new(ProducerActivity::Inactive, pause_revision),
            now,
        );
        apply_source_activity(
            &mut state,
            &worker_metrics,
            source.clone(),
            SourceActivityUpdate::new(ProducerActivity::Active, resume_revision),
            now + Duration::from_millis(1),
        );

        assert!(state.routes.source_is_active(src_media));
        assert_eq!(
            drain_ready_sessions(&mut state),
            if expected_kf == 1 {
                vec![source_session]
            } else {
                vec![]
            }
        );
        assert_eq!(
            metrics.worker_totals().keyframe_requests[RtcKeyframeRequestOutcome::Forwarded],
            expected_kf
        );

        apply_source_activity(
            &mut state,
            &worker_metrics,
            source,
            SourceActivityUpdate::new(ProducerActivity::Inactive, pause_revision),
            now + Duration::from_millis(2),
        );
        assert!(state.routes.source_is_active(src_media));
        assert!(drain_ready_sessions(&mut state).is_empty());
    }
}

#[test]
fn consumer_follow_up_failures_are_isolated_and_classified() {
    let mut route = LocalVideoRoute::new(115, 88_001);
    let sibling_session = test_transport_session_key(115, 0, 116, UserId::Integer(116));
    let sibling_media = MediaWorkerScenario::new(&mut route.state).destination(
        route.src_media,
        sibling_session.clone(),
        Mid::from("cam-down-sibling"),
    );
    let failed = route.consumer_route();
    let sibling =
        TransportConsumerRoute::new(sibling_session, sibling_media, failed.source().clone());
    let missing = TransportConsumerRoute::new(
        failed.consumer_session_key().clone(),
        TransportMediaId::new(u64::MAX),
        failed.source().clone(),
    );
    // A declined answer removes the destination but keeps the consumer media handle.
    route.state.remove_consumer_route(
        failed.consumer_session_key(),
        failed.consumer_transport_media_id(),
        route.src_media,
    );
    let _ = drain_ready_sessions(&mut route.state);

    let controls = [
        ConsumerRouteControl::new(failed)
            .activity(ConsumerActivity::Inactive)
            .request_keyframe(true),
        ConsumerRouteControl::new(missing).request_keyframe(true),
        ConsumerRouteControl::new(sibling)
            .activity(ConsumerActivity::Active)
            .request_keyframe(true),
    ]
    .into();
    let WorkerMediaControlBatchOutcome::Consumers(results) = apply_media_control_batch(
        &mut route.state,
        &route.worker_metrics,
        Bitrate::from_mbps(10),
        Instant::now(),
        WorkerMediaControlBatch::ConsumerFollowUp(controls),
    ) else {
        panic!("consumer follow-up should return consumer outcomes");
    };
    let [activity_failed, keyframe_failed, sibling] = results.as_slice() else {
        panic!("consumer follow-up should preserve every result");
    };
    assert!(activity_failed.activity_failed());
    assert!(keyframe_failed.keyframe_failed());
    assert_eq!(
        [
            activity_failed.error(),
            keyframe_failed.error(),
            sibling.error(),
        ],
        [
            Some(TransportAdapterError::TransportUnavailable),
            Some(TransportAdapterError::TransportUnavailable),
            None,
        ]
    );
    route.assert_source_ready();
    let snapshot = route.metrics.worker_totals();
    assert_eq!(snapshot.route_control[RtcRouteControlOutcome::Forwarded], 1);
    assert_eq!(snapshot.route_control[RtcRouteControlOutcome::Absorbed], 0);
}

#[test]
fn open_consumer_keyframe_request_refreshes_simulcast_video_source() {
    let source_mid = Mid::from("cam-up");
    let mut route = LocalVideoRoute::with_rid(225, 88_201, Rid::from("lo"));
    add_source_rid_stream(
        &mut route.state,
        &route.source_session,
        source_mid,
        88_202,
        Rid::from("hi"),
    );
    let Some(source_session_state) = route.state.users.get_mut(&route.source_session) else {
        panic!("source session should exist after adding the high RID stream");
    };
    source_session_state
        .sdp_negotiation
        .seed_negotiated_producer_parameters(
            source_mid,
            RouterRtpParameters::new(
                vec![],
                vec![],
                vec![
                    StreamBinding::new().with_ssrc(88_201).with_rid("lo"),
                    StreamBinding::new().with_ssrc(88_202).with_rid("hi"),
                ],
            )
            .with_mid(source_mid.to_string()),
        );

    route.request_kf();
    route.assert_source_ready();
    assert_eq!(
        route.metrics.worker_totals().route_control[RtcRouteControlOutcome::Forwarded],
        1
    );

    let target_id = RelayTargetId::new(225);
    let (mailbox, _relay_rx) = RelayPacketMailbox::channel_for_test();
    let _activity = route
        .state
        .routes
        .add_open_relay_target(route.src_media, target_id, mailbox);
    let source = TransportSourceKey::new(route.source_session.clone(), route.src_media);
    worker_request_remote_kf(
        &mut route.state,
        &route.worker_metrics,
        &source,
        target_id,
        Some(Rid::from("hi")),
        KeyframeRequestKind::Pli,
        Instant::now(),
    );
    worker_request_remote_kf(
        &mut route.state,
        &route.worker_metrics,
        &source,
        target_id,
        None,
        KeyframeRequestKind::Pli,
        Instant::now(),
    );
    assert_eq!(
        route.metrics.worker_totals().keyframe_requests[RtcKeyframeRequestOutcome::Deferred],
        2
    );
    let Some(deadline) = route.state.routes.publisher_keyframes.next_deadline() else {
        panic!("overlapping RID requests should be deferred");
    };
    drain_due_publisher_kf(&mut route.state, &route.worker_metrics, deadline);
    assert_eq!(
        route.metrics.worker_totals().route_control[RtcRouteControlOutcome::Forwarded],
        3
    );
}

#[test]
fn relay_demand_does_not_keep_local_publisher_feedback_alive() {
    let mut route = LocalVideoRoute::new(226, 88_203);
    let target_id = RelayTargetId::new(226);
    let (mailbox, _relay_rx) = RelayPacketMailbox::channel_for_test();
    let _activity = route
        .state
        .routes
        .add_open_relay_target(route.src_media, target_id, mailbox);
    assert!(route.state.routes.has_kf_demand(route.src_media, None));
    assert!(
        route
            .state
            .routes
            .has_local_kf_demand(route.src_media, None)
    );
    let destination = route
        .state
        .consumer_destination_handle(route.consumer_media)
        .expect("consumer destination should be registered");
    route
        .state
        .routes
        .set_consumer_active(route.src_media, destination, route.consumer_media, false)
        .expect("consumer destination should exist");
    assert!(route.state.routes.has_kf_demand(route.src_media, None));
    assert!(
        !route
            .state
            .routes
            .has_local_kf_demand(route.src_media, None)
    );

    let source = TransportSourceKey::new(route.source_session.clone(), route.src_media);
    let start = Instant::now();
    worker_request_remote_kf(
        &mut route.state,
        &route.worker_metrics,
        &source,
        target_id,
        None,
        KeyframeRequestKind::Pli,
        start,
    );
    worker_request_resumed_video_kf(
        &mut route.state,
        &route.worker_metrics,
        &source,
        start + Duration::from_millis(100),
    );
    assert_eq!(
        route.metrics.worker_totals().keyframe_requests[RtcKeyframeRequestOutcome::Deferred],
        1
    );
    let Some(deadline) = route.state.routes.publisher_keyframes.next_deadline() else {
        panic!("source-wide recovery should remain pending for relay-only demand");
    };
    drain_due_publisher_kf(&mut route.state, &route.worker_metrics, deadline);
    assert_eq!(
        route.metrics.worker_totals().route_control[RtcRouteControlOutcome::Forwarded],
        2
    );
}

#[test]
fn consumer_keyframe_requests_forward_remote_video_refreshes() {
    let selected_rid = Rid::from("hi");
    let routes = [
        (RemoteVideoRoute::new(125, 131, 11), None),
        (
            RemoteVideoRoute::with_gate(225, 231, 12, PacketLayerGate::Rid(selected_rid)),
            Some(selected_rid),
        ),
    ];
    for (mut route, expected_rid) in routes {
        assert_remote_packet_gate_command(
            &mut route.control_rx,
            &route.source_session,
            route.src_media,
            route.target_id,
            PacketLayerGate::Open,
        );
        route.request_kf();
        assert_remote_keyframe_command(
            &mut route.control_rx,
            &route.source_session,
            route.src_media,
            route.target_id,
            expected_rid,
        );
        assert_eq!(
            route.metrics.worker_totals().route_control[RtcRouteControlOutcome::Forwarded],
            1
        );
    }
}

#[test]
fn set_consumer_pkt_gate_updates_one_route_without_rewriting_the_source_gate() {
    let source_session = test_source_session_key(131);
    let first_consumer_session = test_consumer_session_key(131);
    let second_consumer_session = test_transport_session_key(131, 0, 136, UserId::Integer(137));
    let source_mid = Mid::from("cam-up");
    let first_consumer_mid = Mid::from("cam-down-a");
    let second_consumer_mid = Mid::from("cam-down-b");
    let mut state = PacketLoopState::default();
    let src_media = prepare_source_session(&mut state, &source_session, source_mid, 88_889);
    let mut scenario = MediaWorkerScenario::new(&mut state);
    let first_consumer_media = scenario.destination(
        src_media,
        first_consumer_session.clone(),
        first_consumer_mid,
    );
    scenario.destination(
        src_media,
        second_consumer_session.clone(),
        second_consumer_mid,
    );
    let observed_at = Instant::now();
    state
        .routes
        .observe_producer_packet(src_media, Some(Rid::from("lo")), false, observed_at);

    let route = TransportConsumerRoute::new(
        first_consumer_session.clone(),
        first_consumer_media,
        TransportSourceKey::new(source_session.clone(), src_media),
    );
    set_consumer_packet_gate_at(
        &mut state,
        &route,
        PacketLayerGate::Rid("lo".into()),
        observed_at + Duration::from_millis(20),
    );
    assert!(matches!(
        state.routes.local_route(src_media),
        Some(route_entry) if route_entry.destinations().iter().any(|destination| {
            destination.dest_session == first_consumer_session
                && destination.delivery.effective_gate() == PacketLayerGate::Block
                && destination.delivery.pending_gate() == Some(PacketLayerGate::Rid("lo".into()))
        })
    ));
    assert_eq!(
        state.active_consumer_kf_target(&first_consumer_session, first_consumer_mid, None,),
        Some(ConsumerKeyframeTarget {
            src_media,
            rid: Some(Rid::from("lo")),
        })
    );
    assert!(matches!(
        state.routes.local_route(src_media),
        Some(route_entry) if route_entry.destinations().iter().any(|destination| {
            destination.dest_session == second_consumer_session
                && destination.delivery.effective_gate() == PacketLayerGate::Open
        })
    ));
    assert_eq!(
        state.routes.effective_packet_gate(src_media),
        Some(PacketLayerGate::Open)
    );
}

#[test]
fn consumer_route_removal_keeps_moved_destinations_addressable() {
    let src_key = test_transport_session_key(64, 1, 64, UserId::Integer(64));
    let mid = Mid::from("cam-down");
    let mut state = PacketLoopState::default();
    let src_media = prepare_source_session(&mut state, &src_key, Mid::from("cam-up"), 64_100);
    let source = TransportSourceKey::new(src_key, src_media);
    let add_consumer = |state: &mut PacketLoopState, id: u8, rid: &str| {
        let session = test_transport_session_key(64, 1, u64::from(id), UserId::Integer(id.into()));
        let media = MediaWorkerScenario::new(state).destination_with_gate(
            src_media,
            session.clone(),
            mid,
            PacketLayerGate::Rid(rid.into()),
        );
        TransportConsumerRoute::new(session, media, source.clone())
    };
    let assert_target =
        |state: &PacketLoopState, route: &TransportConsumerRoute, rid: Option<&str>| {
            assert_eq!(
                state.active_consumer_kf_target(route.consumer_session_key(), mid, None),
                rid.map(|rid| ConsumerKeyframeTarget {
                    src_media,
                    rid: Some(rid.into()),
                }),
            );
        };
    let mut consumers = [(65, "a"), (66, "b"), (67, "c")]
        .map(|(id, rid)| (add_consumer(&mut state, id, rid), rid))
        .to_vec();
    let first = consumers[0].0.clone();
    // Removing the first destination moves the last one into its position.
    for _ in 0..2 {
        let (removed, _) = consumers.swap_remove(0);
        state.remove_consumer_route(
            removed.consumer_session_key(),
            removed.consumer_transport_media_id(),
            src_media,
        );
        assert_eq!(
            state.set_consumer_active(&removed, false),
            Err(TransportAdapterError::TransportUnavailable),
        );
        assert_target(&state, &removed, None);
        let (moved, _) = &consumers[0];
        assert_eq!(state.set_consumer_active(moved, false), Ok(()));
        assert_target(&state, moved, None);
        assert_eq!(state.set_consumer_active(moved, true), Ok(()));
        for (route, rid) in &consumers {
            assert_target(&state, route, Some(rid));
        }
    }

    let (survivor, _) = &consumers[0];
    state.remove_source_route(src_media);
    assert_eq!(
        state.set_consumer_active(survivor, false),
        Err(TransportAdapterError::TransportUnavailable),
    );
    assert_target(&state, survivor, None);

    // The recreated route issues the first consumer's handle again.
    let recreated = add_consumer(&mut state, 68, "d");
    assert_eq!(
        state.consumer_destination_handle(first.consumer_transport_media_id()),
        state.consumer_destination_handle(recreated.consumer_transport_media_id()),
    );
    assert_eq!(
        state.set_consumer_active(&first, false),
        Err(TransportAdapterError::TransportUnavailable),
    );
    assert_target(&state, &first, None);
    assert_target(&state, &recreated, Some("d"));
}

#[test]
fn selected_rid_gate_waits_for_a_keyframe_despite_recent_packet_liveness() {
    let selected_rid = Rid::from("hi");
    let mut route = LocalVideoRoute::with_rid(531, 88_921, selected_rid);
    let observed_at = Instant::now();
    route.state.routes.observe_producer_packet(
        route.src_media,
        Some(selected_rid),
        false,
        observed_at,
    );

    let consumer_route = route.consumer_route();
    set_consumer_packet_gate_at(
        &mut route.state,
        &consumer_route,
        PacketLayerGate::Rid(selected_rid),
        observed_at + Duration::from_millis(500),
    );

    assert_consumer_packet_gate(
        &route.state,
        route.src_media,
        &route.consumer_session,
        &PacketLayerGate::Block,
        Some(&PacketLayerGate::Rid(selected_rid)),
    );

    set_consumer_packet_gate_at(
        &mut route.state,
        &consumer_route,
        PacketLayerGate::Rid(selected_rid),
        observed_at + Duration::from_secs(3),
    );

    assert_consumer_packet_gate(
        &route.state,
        route.src_media,
        &route.consumer_session,
        &PacketLayerGate::Block,
        Some(&PacketLayerGate::Rid(selected_rid)),
    );
}

#[test]
fn selected_rid_packet_gate_uses_bootstrap_fallback_before_becoming_strict()
-> Result<(), &'static str> {
    let mut route = prepare_pending_selected_rid_route();
    let old_consumer_media = route
        .state
        .routes
        .local_route(route.src_media)
        .and_then(|entry| entry.destinations().first())
        .map(|destination| destination.dest_transport_media_id)
        .ok_or("selected RID fixture should have a destination")?;
    route
        .state
        .remove_consumer_route(&route.consumer_session, old_consumer_media, route.src_media);
    let now = Instant::now();
    assert!(!route.observe_rid_ready(route.fallback_rid, true, now));
    let consumer_media = install_video_route_with_gate(
        &mut route.state,
        route.src_media,
        &route.consumer_session,
        Mid::from("cam-down"),
        PacketLayerGate::Open,
    );
    let consumer_route = TransportConsumerRoute::new(
        route.consumer_session.clone(),
        consumer_media,
        TransportSourceKey::new(route.source_session.clone(), route.src_media),
    );
    set_consumer_packet_gate_at(
        &mut route.state,
        &consumer_route,
        PacketLayerGate::Rid(route.selected_rid),
        now + Duration::from_millis(1),
    );
    route.assert_packet_gate(
        PacketLayerGate::Block,
        Some(PacketLayerGate::Rid(route.selected_rid)),
    );

    assert_eq!(
        route.state.routes.track_kf_req(
            route.src_media,
            None,
            KeyframeRequestKind::Pli,
            KeyframeRequestOrigin::ConsumerFeedback,
            now,
        ),
        KeyframeRequestDecision::Forward
    );

    assert!(!route.observe_rid_ready(route.fallback_rid, false, now + Duration::from_millis(10)));

    route.assert_packet_gate(
        PacketLayerGate::Block,
        Some(PacketLayerGate::Rid(route.selected_rid)),
    );
    assert_eq!(
        route.state.routes.effective_packet_gate(route.src_media),
        Some(PacketLayerGate::Block)
    );

    assert_eq!(
        drain_ready_sessions(&mut route.state),
        vec![route.source_session.clone()]
    );
    assert_eq!(
        route.metrics.worker_totals().route_control[RtcRouteControlOutcome::Forwarded],
        1
    );
    assert!(
        route
            .state
            .routes
            .has_local_kf_demand(route.src_media, Some(route.fallback_rid))
    );

    assert!(route.observe_rid_ready(route.fallback_rid, true, now + Duration::from_millis(20)));

    route.assert_packet_gate(
        PacketLayerGate::Rid(route.fallback_rid),
        Some(PacketLayerGate::Rid(route.selected_rid)),
    );
    assert_eq!(
        route.state.routes.effective_packet_gate(route.src_media),
        Some(PacketLayerGate::Rid(route.fallback_rid))
    );
    assert_eq!(
        drain_ready_sessions(&mut route.state),
        vec![route.source_session.clone()]
    );
    assert_eq!(
        route.metrics.worker_totals().route_control[RtcRouteControlOutcome::Forwarded],
        2
    );
    assert!(!route.observe_rid_ready(route.fallback_rid, false, now + Duration::from_secs(1)));
    assert!(drain_ready_sessions(&mut route.state).is_empty());
    assert_eq!(
        route.metrics.worker_totals().route_control[RtcRouteControlOutcome::Forwarded],
        2
    );
    Ok(())
}

#[test]
fn repaired_selected_keyframe_activation_invalidates_before_projection() -> Result<(), &'static str>
{
    let mut route = prepare_pending_selected_rid_route();
    let now = Instant::now();
    let stream = arm_destination_repair(
        &mut route.state,
        &route.consumer_session,
        route.src_media,
        now,
    )?;
    let destination = route
        .state
        .routes
        .local_route(route.src_media)
        .and_then(|entry| entry.destinations().first())
        .cloned()
        .ok_or("selected RID route should have a destination")?;
    let source_ssrc = Ssrc::from(88_301);
    {
        let session = route
            .state
            .users
            .get_mut(&route.consumer_session)
            .ok_or("consumer session should exist")?;
        for sequence_number in [10_u32, 12] {
            assert!(
                project_identity(
                    &mut session.consumer_streams,
                    stream,
                    SourceRtpIdentity {
                        delivery_generation: destination.delivery.generation(),
                        ssrc: source_ssrc,
                        seq_no: u64::from(sequence_number).into(),
                        timestamp: sequence_number,
                        arrived_at: now,
                        sampled_at: None,
                        clock_rate: Frequency::NINETY_KHZ,
                        was_repair: false,
                    },
                    codec::PacketIdentity::default(),
                )
                .is_some()
            );
        }
    }

    assert!(route.observe_rid_ready(route.selected_rid, true, now));
    let delivery_generation = route
        .state
        .routes
        .local_route(route.src_media)
        .and_then(|entry| entry.destinations().first())
        .map(|destination| destination.delivery.generation())
        .ok_or("activated route should keep its destination")?;
    assert_ne!(delivery_generation, destination.delivery.generation());
    assert!(!destination_repair_is_armed(
        &mut route.state,
        &route.consumer_session,
        stream,
    ));
    let session = route
        .state
        .users
        .get_mut(&route.consumer_session)
        .ok_or("consumer session should remain available")?;
    let mut project = |sequence_number: u32, was_repair| {
        project_identity(
            &mut session.consumer_streams,
            stream,
            SourceRtpIdentity {
                delivery_generation,
                ssrc: source_ssrc,
                seq_no: u64::from(sequence_number).into(),
                timestamp: sequence_number,
                arrived_at: now,
                sampled_at: None,
                clock_rate: Frequency::NINETY_KHZ,
                was_repair,
            },
            codec::PacketIdentity::default(),
        )
    };
    assert!(project(11, true).is_none());
    let [Some(first), Some(after_gap), Some(repaired), Some(next)] = [
        project(20, false),
        project(22, false),
        project(21, true),
        project(23, false),
    ] else {
        return Err("current delivery generation should accept primary RTP and gap repair");
    };
    assert_eq!(*after_gap.seq_no - *first.seq_no, 2);
    assert!(repaired.seq_no.is_next(after_gap.seq_no));
    assert!(after_gap.seq_no.is_next(next.seq_no));
    Ok(())
}

#[test]
fn selected_rid_activation_preserves_unchanged_destination_repair() -> Result<(), &'static str> {
    let mut route = prepare_pending_selected_rid_route();
    let now = Instant::now();
    let selected_stream = arm_destination_repair(
        &mut route.state,
        &route.consumer_session,
        route.src_media,
        now,
    )?;
    let sibling_session = test_consumer_session_key(232);
    let _sibling_media = install_video_route_with_gate(
        &mut route.state,
        route.src_media,
        &sibling_session,
        Mid::from("cam-down-lo"),
        PacketLayerGate::Rid(route.fallback_rid),
    );
    let sibling_stream =
        arm_destination_repair(&mut route.state, &sibling_session, route.src_media, now)?;
    route.state.routes.observe_producer_packet(
        route.src_media,
        Some(route.fallback_rid),
        false,
        now,
    );

    assert!(route.observe_rid_ready(route.selected_rid, true, now + Duration::from_millis(10),));
    assert!(!destination_repair_is_armed(
        &mut route.state,
        &route.consumer_session,
        selected_stream,
    ));
    assert!(destination_repair_is_armed(
        &mut route.state,
        &sibling_session,
        sibling_stream,
    ));
    Ok(())
}

#[test]
fn bootstrap_fallback_rotates_then_preserves_current_repair() -> Result<(), &'static str> {
    let mut route = prepare_pending_selected_rid_route();
    let now = Instant::now();
    let stale_stream = arm_destination_repair(
        &mut route.state,
        &route.consumer_session,
        route.src_media,
        now,
    )?;
    assert!(route.observe_rid_ready(route.fallback_rid, true, now));
    assert!(!destination_repair_is_armed(
        &mut route.state,
        &route.consumer_session,
        stale_stream,
    ));
    let stream = arm_destination_repair(
        &mut route.state,
        &route.consumer_session,
        route.src_media,
        now,
    )?;
    let Some(destination) = route
        .state
        .routes
        .local_route(route.src_media)
        .and_then(|entry| entry.destinations().first())
    else {
        panic!("pending selected RID fixture must install one local destination");
    };
    let delivery_generation = destination.delivery.generation();
    let consumer_route = TransportConsumerRoute::new(
        route.consumer_session.clone(),
        destination.dest_transport_media_id,
        TransportSourceKey::new(route.source_session.clone(), route.src_media),
    );

    set_consumer_packet_gate_at(
        &mut route.state,
        &consumer_route,
        PacketLayerGate::Rid(route.fallback_rid),
        now + Duration::from_millis(10),
    );

    route.assert_packet_gate(PacketLayerGate::Rid(route.fallback_rid), None);
    assert_eq!(
        route
            .state
            .routes
            .local_route(route.src_media)
            .and_then(|entry| entry.destinations().first())
            .map(|destination| destination.delivery.generation()),
        Some(delivery_generation)
    );
    assert!(destination_repair_is_armed(
        &mut route.state,
        &route.consumer_session,
        stream,
    ));
    Ok(())
}

#[test]
fn selected_rid_packet_gate_switches_from_bootstrap_fallback_on_selected_keyframe() {
    let mut route = prepare_pending_selected_rid_route();
    let now = Instant::now();

    assert!(route.observe_rid_ready(route.fallback_rid, true, now));

    assert!(!route.observe_rid_ready(route.selected_rid, false, now + Duration::from_millis(10)));
    route.assert_packet_gate(
        PacketLayerGate::Rid(route.fallback_rid),
        Some(PacketLayerGate::Rid(route.selected_rid)),
    );

    assert!(route.observe_rid_ready(route.selected_rid, true, now + Duration::from_millis(20)));
    route.assert_packet_gate(PacketLayerGate::Rid(route.selected_rid), None);
}

#[test]
fn selected_rid_packet_gate_blocks_when_selected_rid_goes_stale() -> Result<(), &'static str> {
    let selected_rid = Rid::from("hi");
    let fallback_rid = Rid::from("lo");
    let mut route = LocalVideoRoute::with_rid_gate(
        331,
        88_401,
        selected_rid,
        PacketLayerGate::Rid(selected_rid),
    );
    let stream = arm_route_repair(&mut route, Instant::now())?;
    route.state.routes.refresh_src_pkt_gate(route.src_media);

    let now = Instant::now();
    let stale_observed_at = now
        .checked_sub(Duration::from_secs(3))
        .map_or(now, |observed_at| observed_at);
    route.state.routes.observe_producer_packet(
        route.src_media,
        Some(selected_rid),
        false,
        stale_observed_at,
    );

    assert!(route.observe_rid_ready(fallback_rid, false, now));
    assert!(!route_repair_is_armed(&mut route, stream));

    route.assert_packet_gate(
        PacketLayerGate::Block,
        Some(PacketLayerGate::Rid(selected_rid)),
    );
    assert_eq!(
        route
            .state
            .active_consumer_kf_target(&route.consumer_session, Mid::from("cam-down"), None,),
        Some(ConsumerKeyframeTarget {
            src_media: route.src_media,
            rid: Some(selected_rid),
        })
    );
    assert_eq!(
        route.state.routes.effective_packet_gate(route.src_media),
        Some(PacketLayerGate::Block)
    );
    route.assert_source_ready();
    assert_eq!(
        route.metrics.worker_totals().route_control[RtcRouteControlOutcome::Forwarded],
        1
    );

    assert!(!route.observe_rid_ready(selected_rid, false, now + Duration::from_millis(10)));
    route.assert_packet_gate(
        PacketLayerGate::Block,
        Some(PacketLayerGate::Rid(selected_rid)),
    );

    assert!(route.observe_rid_ready(selected_rid, true, now + Duration::from_millis(20)));

    route.assert_packet_gate(PacketLayerGate::Rid(selected_rid), None);
    Ok(())
}

#[test]
fn batched_consumer_packet_gates_keep_remote_relay_open_during_rid_bootstrap() {
    let source_session = test_source_session_key(141);
    let first_consumer_session = test_consumer_session_key_on_worker(141, 1);
    let second_consumer_session = test_transport_session_key(141, 1, 146, UserId::Integer(147));
    let first_consumer_mid = Mid::from("cam-down-a");
    let second_consumer_mid = Mid::from("cam-down-b");
    let mut state = PacketLoopState::default();
    let worker_metrics = RuntimeMetrics::default().register_worker(0);
    let src_media = TransportMediaId::new(41);
    let (command_tx, mut command_rx) = mpsc::channel(4);
    let source = TransportSourceKey::new(source_session.clone(), src_media);
    assert!(
        state
            .routes
            .register_remote_source(
                &source,
                remote_source_control(
                    command_tx,
                    RelayTargetId::new(16),
                    Arc::clone(&worker_metrics),
                ),
            )
            .is_ok()
    );
    assert_relay_target_add_command(
        &mut command_rx,
        &source_session,
        src_media,
        RelayTargetId::new(16),
        PacketLayerGate::Block,
    );
    let mut scenario = MediaWorkerScenario::new(&mut state);
    let first_consumer_media = scenario.destination(
        src_media,
        first_consumer_session.clone(),
        first_consumer_mid,
    );
    let second_consumer_media = scenario.destination(
        src_media,
        second_consumer_session.clone(),
        second_consumer_mid,
    );
    let update = |session, media, rid: &str| {
        (
            TransportConsumerRoute::new(session, media, source.clone()),
            PacketLayerGate::Rid(rid.into()),
        )
    };

    let outcome = apply_media_control_batch(
        &mut state,
        &worker_metrics,
        Bitrate::from_mbps(10),
        Instant::now(),
        WorkerMediaControlBatch::ConsumerGates {
            source: source.clone(),
            updates: vec![
                update(first_consumer_session, first_consumer_media, "lo"),
                update(second_consumer_session, second_consumer_media, "hi"),
            ],
        },
    );
    let WorkerMediaControlBatchOutcome::Applied(results) = outcome else {
        panic!("consumer gate batch should return applied results");
    };
    assert_eq!(results, vec![Ok(()), Ok(())]);
    let mut open_gate_commands = 0;
    loop {
        match command_rx.try_recv() {
            Ok(RtcWorkerCommand::RouteControl(
                RouteControlRequest::SetRemoteSourcePacketGate {
                    source: forwarded_source,
                    target_id,
                    packet_gate,
                },
            )) => {
                assert_eq!(forwarded_source.session_key(), &source_session);
                assert_eq!(forwarded_source.transport_media_id(), src_media);
                assert_eq!(target_id, RelayTargetId::new(16));
                assert_eq!(packet_gate, PacketLayerGate::Open);
                open_gate_commands += 1;
            }
            unexpected => {
                assert!(
                    matches!(
                        unexpected,
                        Err(mpsc::error::TryRecvError::Empty
                            | mpsc::error::TryRecvError::Disconnected)
                    ),
                    "expected only remote packet-gate commands"
                );
                break;
            }
        }
    }
    assert!(open_gate_commands > 0);
}

#[test]
fn explicit_consumer_block_still_blocks_remote_relay() {
    let mut route = RemoteVideoRoute::with_gate(141, 51, 17, PacketLayerGate::Block);

    route.state.routes.refresh_src_pkt_gate(route.src_media);

    // The relay target add already carried the blocking gate.
    assert!(route.control_rx.try_recv().is_err());
    assert_eq!(
        route
            .state
            .routes
            .remote_source(route.src_media)
            .and_then(RemoteSourceRegistration::pending_gate),
        None
    );
}

#[test]
fn selected_rid_relay_retries_saturated_readiness_keyframe() {
    let mut route = RemoteVideoRoute::with_gate(141, 61, 18, PacketLayerGate::Rid("lo".into()));

    route.state.routes.refresh_src_pkt_gate(route.src_media);

    assert_remote_packet_gate_command(
        &mut route.control_rx,
        &route.source_session,
        route.src_media,
        route.target_id,
        PacketLayerGate::Open,
    );
    let routes = &mut route.state.routes;
    routes.publish_remote_pkt_gate(route.src_media, PacketLayerGate::Block);
    route.request_kf();
    let snapshot = route.metrics.worker_totals();
    assert_eq!(
        snapshot.remote_control_drops[RtcRemoteControlDropKind::Keyframe],
        1
    );
    assert!(route.control_rx.try_recv().is_ok());
    let Some(deadline) = route.state.routes.next_kf_deadline() else {
        panic!("saturated keyframe request should remain scheduled");
    };
    let mut retries = Vec::new();
    route.state.routes.drain_due_kf_reqs(deadline, &mut retries);
    let Some(retry) = retries.pop() else {
        panic!("saturated keyframe request should become due");
    };
    retry_source_kf(&mut route.state, &route.worker_metrics, retry, deadline);
    assert_remote_keyframe_command(
        &mut route.control_rx,
        &route.source_session,
        route.src_media,
        route.target_id,
        Some("lo".into()),
    );
}

#[test]
fn relayed_selected_rid_retries_while_decoder_demand_remains() {
    let selected_rid = Rid::from("lo");
    let mut route = RemoteVideoRoute::new(143, 63, 20);
    assert_remote_packet_gate_command(
        &mut route.control_rx,
        &route.source_session,
        route.src_media,
        route.target_id,
        PacketLayerGate::Open,
    );
    let destination = route
        .state
        .consumer_destination_handle(route.consumer_media)
        .expect("selected RID destination should be registered");
    route
        .state
        .routes
        .set_consumer_pkt_gate(
            route.src_media,
            destination,
            route.consumer_media,
            PacketLayerGate::Rid(selected_rid),
        )
        .expect("selected RID destination should exist");
    let now = Instant::now();
    observe_src_rid_ready(
        &mut route.state,
        &route.worker_metrics,
        &route.source_session,
        route.src_media,
        selected_rid,
        false,
        now,
    );
    assert_remote_keyframe_command(
        &mut route.control_rx,
        &route.source_session,
        route.src_media,
        route.target_id,
        Some(selected_rid),
    );
    for _ in 0..6 {
        let Some(deadline) = route.state.routes.next_kf_deadline() else {
            panic!("selected RID demand should retain a retry deadline");
        };
        let mut retries = Vec::new();
        route.state.routes.drain_due_kf_reqs(deadline, &mut retries);
        let [retry] = retries.as_slice() else {
            panic!("selected RID request should retry while demand remains");
        };
        retry_source_kf(&mut route.state, &route.worker_metrics, *retry, deadline);
        assert_remote_keyframe_command(
            &mut route.control_rx,
            &route.source_session,
            route.src_media,
            route.target_id,
            Some(selected_rid),
        );
    }
    assert!(route.state.routes.next_kf_deadline().is_some());
}

fn add_open_gate_rid_stream(route: &mut LocalVideoRoute, ssrc: u32) {
    let source_mid = Mid::from("cam-up");
    add_source_rid_stream(
        &mut route.state,
        &route.source_session,
        source_mid,
        ssrc,
        Rid::from("lo"),
    );
    let Some(session) = route.state.users.get_mut(&route.source_session) else {
        panic!("source session should exist after route setup");
    };
    session.sdp_negotiation.seed_negotiated_producer_parameters(
        source_mid,
        RouterRtpParameters::new(
            vec![],
            vec![],
            vec![StreamBinding::new().with_ssrc(ssrc).with_rid("lo")],
        )
        .with_mid(source_mid.to_string()),
    );
    assert!(
        route
            .state
            .routes
            .has_local_kf_demand(route.src_media, None)
    );
    assert!(
        !route
            .state
            .routes
            .has_local_kf_demand(route.src_media, Some(Rid::from("lo")))
    );
}

#[test]
fn source_wide_deferred_request_survives_open_gate_after_relay_retirement() {
    let mut route = LocalVideoRoute::new(227, 88_204);
    add_open_gate_rid_stream(&mut route, 88_205);
    let relay_id = RelayTargetId::new(227);
    let (mailbox, _relay_rx) = RelayPacketMailbox::channel_for_test();
    let _activity = route
        .state
        .routes
        .add_open_relay_target(route.src_media, relay_id, mailbox);
    let source = TransportSourceKey::new(route.source_session.clone(), route.src_media);
    let now = Instant::now();
    worker_request_remote_kf(
        &mut route.state,
        &route.worker_metrics,
        &source,
        relay_id,
        None,
        KeyframeRequestKind::Pli,
        now,
    );
    route
        .state
        .routes
        .remove_relay_target(route.src_media, relay_id);
    worker_request_resumed_video_kf(
        &mut route.state,
        &route.worker_metrics,
        &source,
        now + Duration::from_millis(100),
    );
    assert_eq!(
        route.metrics.worker_totals().keyframe_requests[RtcKeyframeRequestOutcome::Deferred],
        1
    );
    let Some(deadline) = route.state.routes.publisher_keyframes.next_deadline() else {
        panic!("source-wide request should remain deferred");
    };
    drain_due_publisher_kf(&mut route.state, &route.worker_metrics, deadline);
    assert_eq!(
        route.metrics.worker_totals().route_control[RtcRouteControlOutcome::Forwarded],
        2
    );
}

#[test]
fn source_wide_local_fir_remains_strongest_with_relay_pli() {
    let mut route = LocalVideoRoute::new(228, 88_205);
    add_open_gate_rid_stream(&mut route, 88_206);
    let relay_id = RelayTargetId::new(228);
    let (mailbox, _relay_rx) = RelayPacketMailbox::channel_for_test();
    let _activity = route
        .state
        .routes
        .add_open_relay_target(route.src_media, relay_id, mailbox);
    let source = TransportSourceKey::new(route.source_session.clone(), route.src_media);
    let now = Instant::now();
    worker_request_remote_kf(
        &mut route.state,
        &route.worker_metrics,
        &source,
        relay_id,
        None,
        KeyframeRequestKind::Pli,
        now,
    );
    request_consumer_feedback_kf(
        &mut route.state,
        &route.worker_metrics,
        SourceKeyframeRequest {
            src_media: route.src_media,
            rid: None,
            kind: KeyframeRequestKind::Fir,
        },
        now + Duration::from_millis(100),
    );
    worker_request_remote_kf(
        &mut route.state,
        &route.worker_metrics,
        &source,
        relay_id,
        None,
        KeyframeRequestKind::Pli,
        now + Duration::from_millis(200),
    );
    let Some(due) = route
        .state
        .routes
        .publisher_keyframes
        .take_due(now + Duration::from_millis(300))
    else {
        panic!("coalesced publisher request should become due");
    };
    let kind = due.active_kind(|demand| match demand {
        PublisherRequestDemand::Local(requested_rid) => route
            .state
            .routes
            .has_local_kf_demand(due.src_media, requested_rid),
        PublisherRequestDemand::Source(requested_rid) => route
            .state
            .routes
            .has_kf_demand(due.src_media, requested_rid),
        PublisherRequestDemand::Relay(target_id) => route
            .state
            .routes
            .source_relay_target_is_active(due.src_media, target_id),
    });
    assert_eq!(kind, Some(KeyframeRequestKind::Fir));
}

#[test]
fn remote_keyframe_retry_clears_tracking_when_feedback_closes() {
    let mut route = RemoteVideoRoute::new(142, 62, 19);
    assert_remote_packet_gate_command(
        &mut route.control_rx,
        &route.source_session,
        route.src_media,
        route.target_id,
        PacketLayerGate::Open,
    );
    route.request_kf();
    assert!(route.state.routes.next_kf_deadline().is_some());
    route.control_rx.close();
    retry_source_kf(
        &mut route.state,
        &route.worker_metrics,
        SourceKeyframeRequest {
            src_media: route.src_media,
            rid: None,
            kind: KeyframeRequestKind::Pli,
        },
        Instant::now(),
    );

    assert!(route.state.routes.next_kf_deadline().is_none());
    assert_eq!(
        route.metrics.worker_totals().remote_control_drops[RtcRemoteControlDropKind::Keyframe],
        1
    );
}

#[test]
fn pending_relay_target_adds_carry_the_latest_gate() {
    let metrics = RuntimeMetrics::default();
    let worker_metrics = metrics.register_worker(0);
    let first_source = TransportSourceKey::new(
        test_transport_session_key(141, 0, 166, UserId::Integer(167)),
        TransportMediaId::new(62),
    );
    let second_source = TransportSourceKey::new(
        test_transport_session_key(141, 1, 168, UserId::Integer(169)),
        TransportMediaId::new(63),
    );
    let first_target = RelayTargetId::new(19);
    let second_target = RelayTargetId::new(20);
    let (first_tx, mut first_rx) = saturated_remote_control(&first_source, first_target);
    let (second_tx, mut second_rx) = saturated_remote_control(&second_source, second_target);

    let mut first_state = PacketLoopState::default();
    let mut second_state = PacketLoopState::default();
    register_remote_source_control(
        &mut first_state,
        &second_source,
        second_tx,
        second_target,
        Arc::clone(&worker_metrics),
    );
    register_remote_source_control(
        &mut second_state,
        &first_source,
        first_tx,
        first_target,
        Arc::clone(&worker_metrics),
    );
    let pending_gate = |state: &PacketLoopState, source: &TransportSourceKey| {
        state
            .routes
            .remote_source(source.transport_media_id())
            .and_then(RemoteSourceRegistration::pending_gate)
    };

    for (state, source) in [
        (&mut first_state, &second_source),
        (&mut second_state, &first_source),
    ] {
        assert_eq!(pending_gate(state, source), Some(PacketLayerGate::Block));
        state
            .routes
            .publish_remote_pkt_gate(source.transport_media_id(), PacketLayerGate::Open);
        assert_eq!(pending_gate(state, source), Some(PacketLayerGate::Open));
    }
    assert!(first_rx.try_recv().is_ok());
    assert!(second_rx.try_recv().is_ok());
    first_state.routes.flush_remote_control(&worker_metrics);
    second_state.routes.flush_remote_control(&worker_metrics);
    assert_relay_target_add_command(
        &mut first_rx,
        first_source.session_key(),
        first_source.transport_media_id(),
        first_target,
        PacketLayerGate::Open,
    );
    assert_relay_target_add_command(
        &mut second_rx,
        second_source.session_key(),
        second_source.transport_media_id(),
        second_target,
        PacketLayerGate::Open,
    );
    assert_eq!(pending_gate(&first_state, &second_source), None);
    assert_eq!(pending_gate(&second_state, &first_source), None);
    let snapshot = metrics.worker_totals();
    assert_eq!(
        snapshot.remote_control_drops[RtcRemoteControlDropKind::RelayTarget],
        4
    );
    assert_eq!(
        snapshot.remote_control_drops[RtcRemoteControlDropKind::PacketGate],
        0
    );
    assert_eq!(
        snapshot.remote_packet_gate_convergence[RtcRemotePacketGateConvergence::Retry],
        2
    );
    assert_eq!(
        snapshot.remote_packet_gate_convergence[RtcRemotePacketGateConvergence::Flushed],
        2
    );
}

#[test]
fn flushed_remote_packet_gate_can_queue_again_under_later_pressure() {
    let source_session = test_transport_session_key(141, 0, 172, UserId::Integer(173));
    let mut state = PacketLoopState::default();
    let metrics = RuntimeMetrics::default();
    let worker_metrics = metrics.register_worker(0);
    let src_media = TransportMediaId::new(65);
    let target_id = RelayTargetId::new(22);
    let mut command_rx = register_saturated_remote_source(
        &mut state,
        src_media,
        &source_session,
        target_id,
        Arc::clone(&worker_metrics),
    );

    state
        .routes
        .publish_remote_pkt_gate(src_media, PacketLayerGate::Open);
    assert_relay_target_add_command(
        &mut command_rx,
        &source_session,
        src_media,
        target_id,
        PacketLayerGate::Block,
    );
    state.routes.flush_remote_control(&worker_metrics);

    state
        .routes
        .publish_remote_pkt_gate(src_media, PacketLayerGate::Block);
    assert_remote_packet_gate_command(
        &mut command_rx,
        &source_session,
        src_media,
        target_id,
        PacketLayerGate::Open,
    );
    state.routes.flush_remote_control(&worker_metrics);

    assert_remote_packet_gate_command(
        &mut command_rx,
        &source_session,
        src_media,
        target_id,
        PacketLayerGate::Block,
    );
    assert_eq!(
        state
            .routes
            .remote_source(src_media)
            .and_then(RemoteSourceRegistration::pending_gate),
        None
    );
    let snapshot = metrics.worker_totals();
    assert_eq!(
        snapshot.remote_control_drops[RtcRemoteControlDropKind::PacketGate],
        2
    );
    assert_eq!(
        snapshot.remote_packet_gate_convergence[RtcRemotePacketGateConvergence::Retry],
        2
    );
    assert_eq!(
        snapshot.remote_packet_gate_convergence[RtcRemotePacketGateConvergence::Flushed],
        2
    );
}

#[test]
fn delivered_remote_packet_gate_is_not_sent_again() {
    let source_session = test_source_session_key(175);
    let mut state = PacketLoopState::default();
    let metrics = RuntimeMetrics::default();
    let worker_metrics = metrics.register_worker(0);
    let src_media = TransportMediaId::new(68);
    let target_id = RelayTargetId::new(26);
    let (control_tx, mut command_rx) = mpsc::channel(1);
    register_remote_source_control(
        &mut state,
        &TransportSourceKey::new(source_session.clone(), src_media),
        control_tx,
        target_id,
        worker_metrics,
    );
    for gate in [
        PacketLayerGate::Block,
        PacketLayerGate::Open,
        PacketLayerGate::Open,
    ] {
        state.routes.publish_remote_pkt_gate(src_media, gate);
    }
    assert_relay_target_add_command(
        &mut command_rx,
        &source_session,
        src_media,
        target_id,
        PacketLayerGate::Block,
    );
    state
        .routes
        .publish_remote_pkt_gate(src_media, PacketLayerGate::Open);
    assert!(
        state
            .routes
            .next_remote_control_retry(Instant::now())
            .is_none()
    );
    assert_remote_packet_gate_command(
        &mut command_rx,
        &source_session,
        src_media,
        target_id,
        PacketLayerGate::Open,
    );
    assert!(command_rx.try_recv().is_err());
}

#[test]
fn closed_remote_packet_gate_is_not_queued_for_retry() {
    let source_session = test_source_session_key(176);
    let mut state = PacketLoopState::default();
    let metrics = RuntimeMetrics::default();
    let worker_metrics = metrics.register_worker(0);
    let src_media = TransportMediaId::new(66);
    let mut command_rx = register_saturated_remote_source(
        &mut state,
        src_media,
        &source_session,
        RelayTargetId::new(23),
        Arc::clone(&worker_metrics),
    );
    command_rx.close();
    state
        .routes
        .publish_remote_pkt_gate(src_media, PacketLayerGate::Open);
    assert_eq!(
        state
            .routes
            .remote_source(src_media)
            .and_then(RemoteSourceRegistration::pending_gate),
        None
    );
    for _ in 0..3 {
        state.routes.flush_remote_control(&worker_metrics);
    }
    assert!(
        state
            .routes
            .next_remote_control_retry(Instant::now())
            .is_none()
    );
    let snapshot = metrics.worker_totals();
    assert_eq!(
        snapshot.remote_control_drops[RtcRemoteControlDropKind::PacketGate],
        1
    );
    assert_eq!(
        snapshot.remote_packet_gate_convergence[RtcRemotePacketGateConvergence::Retry],
        0
    );
    assert_eq!(
        snapshot.remote_packet_gate_convergence[RtcRemotePacketGateConvergence::Flushed],
        0
    );
}

#[test]
fn pending_remote_packet_gate_is_retired_when_receiver_closes() {
    for republish_after_close in [false, true] {
        let source_session = test_source_session_key(177);
        let mut state = PacketLoopState::default();
        let metrics = RuntimeMetrics::default();
        let worker_metrics = metrics.register_worker(0);
        let src_media = TransportMediaId::new(67);
        let mut command_rx = register_saturated_remote_source(
            &mut state,
            src_media,
            &source_session,
            RelayTargetId::new(24),
            Arc::clone(&worker_metrics),
        );
        state
            .routes
            .publish_remote_pkt_gate(src_media, PacketLayerGate::Open);
        assert_eq!(
            state
                .routes
                .remote_source(src_media)
                .and_then(RemoteSourceRegistration::pending_gate),
            Some(PacketLayerGate::Open)
        );
        command_rx.close();
        if republish_after_close {
            state
                .routes
                .publish_remote_pkt_gate(src_media, PacketLayerGate::Block);
            assert!(
                state
                    .routes
                    .next_remote_control_retry(Instant::now())
                    .is_none()
            );
        }
        state.routes.flush_remote_control(&worker_metrics);
        assert_eq!(
            state
                .routes
                .remote_source(src_media)
                .and_then(RemoteSourceRegistration::pending_gate),
            None
        );
        for _ in 0..3 {
            state.routes.flush_remote_control(&worker_metrics);
        }
        let snapshot = metrics.worker_totals();
        assert_eq!(
            snapshot.remote_control_drops[RtcRemoteControlDropKind::PacketGate],
            2
        );
        assert_eq!(
            snapshot.remote_packet_gate_convergence[RtcRemotePacketGateConvergence::Retry],
            u64::from(!republish_after_close)
        );
        assert_eq!(
            snapshot.remote_packet_gate_convergence[RtcRemotePacketGateConvergence::Flushed],
            0
        );
    }
}

#[test]
fn remote_packet_gate_retries_visit_each_source_once_per_pass() {
    let mut state = PacketLoopState::default();
    let metrics = RuntimeMetrics::default();
    let worker_metrics = metrics.register_worker(0);
    let mut sources = Vec::new();
    for seed in 180..183 {
        let session = test_source_session_key(seed);
        let media = TransportMediaId::new(seed);
        let target = RelayTargetId::new(seed);
        let receiver = register_saturated_remote_source(
            &mut state,
            media,
            &session,
            target,
            Arc::clone(&worker_metrics),
        );
        for gate in [PacketLayerGate::Open, PacketLayerGate::Block] {
            state.routes.publish_remote_pkt_gate(media, gate);
        }
        sources.push((session, media, target, receiver));
    }
    state.routes.flush_remote_control(&worker_metrics);
    assert_eq!(
        metrics.worker_totals().remote_packet_gate_convergence
            [RtcRemotePacketGateConvergence::Retry],
        3
    );
    assert_eq!(
        metrics.worker_totals().remote_control_drops[RtcRemoteControlDropKind::PacketGate],
        9
    );
    for (_, _, _, receiver) in &mut sources[1..] {
        assert!(receiver.try_recv().is_ok());
    }
    state.routes.flush_remote_control(&worker_metrics);
    for (session, media, target, receiver) in &mut sources[1..] {
        assert_remote_packet_gate_command(
            receiver,
            session,
            *media,
            *target,
            PacketLayerGate::Block,
        );
        assert!(receiver.try_recv().is_err());
    }
    assert_eq!(
        metrics.worker_totals().remote_packet_gate_convergence
            [RtcRemotePacketGateConvergence::Retry],
        6
    );
    assert_eq!(
        metrics.worker_totals().remote_control_drops[RtcRemoteControlDropKind::PacketGate],
        10
    );
    assert_eq!(
        metrics.worker_totals().remote_packet_gate_convergence
            [RtcRemotePacketGateConvergence::Flushed],
        2
    );
    let (session, media, target, receiver) = &mut sources[0];
    assert!(receiver.try_recv().is_ok());
    state.routes.flush_remote_control(&worker_metrics);
    assert_remote_packet_gate_command(receiver, session, *media, *target, PacketLayerGate::Block);
    state.routes.flush_remote_control(&worker_metrics);
    assert_eq!(
        metrics.worker_totals().remote_packet_gate_convergence
            [RtcRemotePacketGateConvergence::Retry],
        7
    );
    assert_eq!(
        metrics.worker_totals().remote_packet_gate_convergence
            [RtcRemotePacketGateConvergence::Flushed],
        3
    );
}

#[test]
fn remote_source_reregistration_keeps_its_control_and_rejects_conflicting_identity() {
    for conflicting_identity in [false, true] {
        let mut state = PacketLoopState::default();
        let metrics = RuntimeMetrics::default();
        let worker_metrics = metrics.register_worker(0);
        let session = test_source_session_key(184);
        let media = TransportMediaId::new(184);
        let source = TransportSourceKey::new(session.clone(), media);
        let old_target = RelayTargetId::new(184);
        let mut old_rx = register_saturated_remote_source(
            &mut state,
            media,
            &session,
            old_target,
            Arc::clone(&worker_metrics),
        );
        state.routes.set_local_pkt_gate(media, None);
        state.set_remote_source_activity(
            &source,
            SourceActivityUpdate::new(ProducerActivity::Active, SourceActivityRevision::default()),
        );
        state
            .routes
            .publish_remote_pkt_gate(media, PacketLayerGate::Open);
        let replacement_source = if conflicting_identity {
            TransportSourceKey::new(test_source_session_key(185), media)
        } else {
            source.clone()
        };
        let new_target = RelayTargetId::new(185);
        let (new_tx, mut new_rx) = saturated_remote_control(&replacement_source, new_target);
        let result = state.routes.register_remote_source(
            &replacement_source,
            remote_source_control(new_tx, new_target, Arc::clone(&worker_metrics)),
        );
        if conflicting_identity {
            assert!(matches!(result, Err(TransportAdapterError::InvalidInput)));
        } else {
            assert!(matches!(result, Ok(None)));
            state
                .routes
                .publish_remote_pkt_gate(media, PacketLayerGate::Block);
        }
        assert_eq!(
            state
                .routes
                .remote_source(media)
                .map(RemoteSourceRegistration::source),
            Some(&source)
        );
        assert!(state.routes.source_is_active(media));
        assert!(old_rx.try_recv().is_ok());
        assert!(new_rx.try_recv().is_ok());
        state.routes.flush_remote_control(&worker_metrics);
        assert_remote_packet_gate_command(
            &mut old_rx,
            &session,
            media,
            old_target,
            if conflicting_identity {
                PacketLayerGate::Open
            } else {
                PacketLayerGate::Block
            },
        );
        assert!(old_rx.try_recv().is_err());
        assert!(new_rx.try_recv().is_err());
        state.routes.flush_remote_control(&worker_metrics);
        assert_eq!(
            metrics.worker_totals().remote_packet_gate_convergence
                [RtcRemotePacketGateConvergence::Retry],
            1
        );
        assert_eq!(
            metrics.worker_totals().remote_packet_gate_convergence
                [RtcRemotePacketGateConvergence::Flushed],
            1
        );
        assert_eq!(
            metrics.worker_totals().remote_control_drops[RtcRemoteControlDropKind::PacketGate],
            if conflicting_identity { 1 } else { 2 }
        );
    }
}

#[test]
fn remote_source_removal_withdraws_its_target_unless_registered_again() {
    for reregister in [false, true] {
        let source_session = test_transport_session_key(141, 0, 170, UserId::Integer(171));
        let mut state = PacketLoopState::default();
        let metrics = RuntimeMetrics::default();
        let worker_metrics = metrics.register_worker(0);
        let src_media = TransportMediaId::new(64);
        let old_target = RelayTargetId::new(21);
        let mut old_rx = register_saturated_remote_source(
            &mut state,
            src_media,
            &source_session,
            old_target,
            Arc::clone(&worker_metrics),
        );
        state
            .routes
            .publish_remote_pkt_gate(src_media, PacketLayerGate::Open);
        state.routes.prune_unrouted_remote_src(src_media);
        assert!(state.routes.remote_source(src_media).is_none());
        assert!(
            state
                .routes
                .next_remote_control_retry(Instant::now())
                .is_some()
        );
        assert!(old_rx.try_recv().is_ok());
        if reregister {
            let new_target = RelayTargetId::new(25);
            let mut new_rx = register_saturated_remote_source(
                &mut state,
                src_media,
                &source_session,
                new_target,
                Arc::clone(&worker_metrics),
            );
            assert!(
                state
                    .routes
                    .next_remote_control_retry(Instant::now())
                    .is_none()
            );
            state
                .routes
                .publish_remote_pkt_gate(src_media, PacketLayerGate::Open);
            state.routes.flush_remote_control(&worker_metrics);
            assert!(old_rx.try_recv().is_err());
            assert_relay_target_add_command(
                &mut new_rx,
                &source_session,
                src_media,
                new_target,
                PacketLayerGate::Block,
            );
            state.routes.flush_remote_control(&worker_metrics);
            assert_remote_packet_gate_command(
                &mut new_rx,
                &source_session,
                src_media,
                new_target,
                PacketLayerGate::Open,
            );
            assert!(new_rx.try_recv().is_err());
        } else {
            state.routes.flush_remote_control(&worker_metrics);
            assert_relay_target_remove_command(&mut old_rx, src_media, old_target);
        }
        state.routes.flush_remote_control(&worker_metrics);
        assert!(old_rx.try_recv().is_err());
        assert!(
            state
                .routes
                .next_remote_control_retry(Instant::now())
                .is_none()
        );
        let snapshot = metrics.worker_totals();
        assert_eq!(
            snapshot.remote_control_drops[RtcRemoteControlDropKind::RelayTarget],
            1
        );
        assert_eq!(
            snapshot.remote_control_drops[RtcRemoteControlDropKind::PacketGate],
            if reregister { 3 } else { 1 }
        );
        assert_eq!(
            snapshot.remote_packet_gate_convergence[RtcRemotePacketGateConvergence::Retry],
            if reregister { 2 } else { 0 }
        );
        assert_eq!(
            snapshot.remote_packet_gate_convergence[RtcRemotePacketGateConvergence::Flushed],
            u64::from(reregister)
        );
    }
}

#[test]
fn add_send_media_rolls_back_remote_source_registration_when_media_declaration_fails() {
    for existing_registration in [false, true] {
        let source_session = test_source_session_key(151);
        let consumer_session = test_consumer_session_key_on_worker(151, 1);
        let mut state = PacketLoopState::default();
        let metrics = RuntimeMetrics::default();
        let worker_metrics = metrics.register_worker(0);
        let src_media = TransportMediaId::new(33);
        let old_target = RelayTargetId::new(10);
        let new_target = RelayTargetId::new(11);
        let mut old_rx = existing_registration.then(|| {
            let receiver = register_saturated_remote_source(
                &mut state,
                src_media,
                &source_session,
                old_target,
                Arc::clone(&worker_metrics),
            );
            state
                .routes
                .publish_remote_pkt_gate(src_media, PacketLayerGate::Open);
            receiver
        });
        let (command_tx, mut new_rx) = mpsc::channel(2);
        let control = remote_source_control(command_tx, new_target, Arc::clone(&worker_metrics));
        let parameters = RouterRtpParameters::new(vec![], vec![], vec![]);
        let source = TransportSourceKey::new(source_session.clone(), src_media);
        let result = worker_add_send_media(
            &mut state,
            AddSendMediaRequest {
                consumer_key: &consumer_session,
                media_kind: MediaKind::Video,
                sync: SourceSyncPolicy::Independent,
                source: &source,
                remote_source_control: Some(control),
                consumer_rtp_parameters: &parameters,
                active: true,
            },
        );
        // The consumer session was never created.
        assert_eq!(result, Err(TransportAdapterError::TransportUnavailable));
        if let Some(receiver) = &mut old_rx {
            assert!(receiver.try_recv().is_ok());
            state.routes.flush_remote_control(&worker_metrics);
            assert_remote_packet_gate_command(
                receiver,
                &source_session,
                src_media,
                old_target,
                PacketLayerGate::Open,
            );
            assert!(receiver.try_recv().is_err());
            assert!(new_rx.try_recv().is_err());
        } else {
            // The rolled-back add reached the source worker, which must forget it.
            assert!(state.routes.remote_source(src_media).is_none());
            assert_relay_target_add_command(
                &mut new_rx,
                &source_session,
                src_media,
                new_target,
                PacketLayerGate::Block,
            );
            assert_relay_target_remove_command(&mut new_rx, src_media, new_target);
        }
        state.routes.flush_remote_control(&worker_metrics);
        assert!(new_rx.try_recv().is_err());
        assert_eq!(
            metrics.worker_totals().remote_control_drops[RtcRemoteControlDropKind::PacketGate],
            u64::from(existing_registration)
        );
        assert_eq!(
            metrics.worker_totals().remote_packet_gate_convergence
                [RtcRemotePacketGateConvergence::Retry],
            u64::from(existing_registration)
        );
        assert_eq!(
            metrics.worker_totals().remote_packet_gate_convergence
                [RtcRemotePacketGateConvergence::Flushed],
            u64::from(existing_registration)
        );
    }
}

#[test]
fn add_send_media_fails_when_the_source_worker_is_closed() {
    let source_session = test_source_session_key(152);
    let consumer_session = test_consumer_session_key_on_worker(152, 1);
    let mut state = PacketLoopState::default();
    let worker_metrics = RuntimeMetrics::default().register_worker(0);
    let src_media = TransportMediaId::new(34);
    let (command_tx, command_rx) = mpsc::channel(1);
    drop(command_rx);
    let parameters = RouterRtpParameters::new(vec![], vec![], vec![]);
    let result = worker_add_send_media(
        &mut state,
        AddSendMediaRequest {
            consumer_key: &consumer_session,
            media_kind: MediaKind::Video,
            sync: SourceSyncPolicy::Independent,
            source: &TransportSourceKey::new(source_session, src_media),
            remote_source_control: Some(remote_source_control(
                command_tx,
                RelayTargetId::new(12),
                worker_metrics,
            )),
            consumer_rtp_parameters: &parameters,
            active: true,
        },
    );
    assert_eq!(result, Err(TransportAdapterError::TransportUnavailable));
    assert!(state.routes.remote_source(src_media).is_none());
    assert!(
        state
            .routes
            .next_remote_control_retry(Instant::now())
            .is_none()
    );
}

/// Applies every route control waiting in `queue` on the receiving worker.
fn deliver_route_controls(
    queue: &mut mpsc::Receiver<RtcWorkerCommand>,
    state: &mut PacketLoopState,
    worker_metrics: &WorkerMetrics,
) {
    while let Ok(command) = queue.try_recv() {
        let RtcWorkerCommand::RouteControl(request) = command else {
            panic!("relay workers exchange only route controls");
        };
        apply_route_control_request(state, worker_metrics, Instant::now(), request);
    }
}

#[test]
fn relay_targets_follow_consumer_routes_and_receive_source_activity() {
    enum Removal {
        Consumer,
        Route,
        Session,
    }
    for removal in [Removal::Consumer, Removal::Route, Removal::Session] {
        let worker_metrics = RuntimeMetrics::default().register_worker(0);
        let source_session = test_source_session_key(190);
        let consumer_session = test_consumer_session_key_on_worker(190, 1);
        let mut source_state = PacketLoopState::default();
        let src_media = prepare_source_session(
            &mut source_state,
            &source_session,
            Mid::from("cam-up"),
            190_000,
        );
        let source = TransportSourceKey::new(source_session, src_media);
        let (mailbox, _relay_rx) = RelayPacketMailbox::channel_for_test();
        let (target, mut consumer_queue) =
            RelayTarget::with_control_queue(RelayTargetId::new(190), mailbox, 4);
        let (source_tx, mut source_queue) = mpsc::channel(4);
        let mut consumer_state = PacketLoopState::default();
        assert!(
            consumer_state
                .routes
                .register_remote_source(
                    &source,
                    RemoteSourceControl::new(
                        source_tx.clone(),
                        target,
                        Arc::clone(&worker_metrics)
                    ),
                )
                .is_ok()
        );
        let consumer_media = MediaWorkerScenario::new(&mut consumer_state).destination(
            src_media,
            consumer_session.clone(),
            Mid::from("cam-down"),
        );

        deliver_route_controls(&mut source_queue, &mut source_state, &worker_metrics);
        assert_eq!(source_state.routes.relay_target_count(src_media), 1);
        assert_eq!(source_state.routes.active_relay_target_count(src_media), 1);
        // A new registration delivers nothing until the source worker answers.
        assert!(!consumer_state.routes.source_is_active(src_media));
        source_state.routes.flush_remote_control(&worker_metrics);
        deliver_route_controls(&mut consumer_queue, &mut consumer_state, &worker_metrics);
        assert!(consumer_state.routes.source_is_active(src_media));

        apply_source_activity(
            &mut source_state,
            &worker_metrics,
            source.clone(),
            SourceActivityUpdate::new(
                ProducerActivity::Inactive,
                SourceActivityRevision::default().next(),
            ),
            Instant::now(),
        );
        source_state.routes.flush_remote_control(&worker_metrics);
        deliver_route_controls(&mut consumer_queue, &mut consumer_state, &worker_metrics);
        assert!(!consumer_state.routes.source_is_active(src_media));

        let route = TransportConsumerRoute::new(consumer_session.clone(), consumer_media, source);
        assert!(consumer_state.set_consumer_active(&route, false).is_ok());
        deliver_route_controls(&mut source_queue, &mut source_state, &worker_metrics);
        assert_eq!(source_state.routes.relay_target_count(src_media), 1);
        assert_eq!(source_state.routes.active_relay_target_count(src_media), 0);

        assert!(consumer_state.set_consumer_active(&route, true).is_ok());
        deliver_route_controls(&mut source_queue, &mut source_state, &worker_metrics);
        // A last-route withdrawal must use the only free slot, without a prior gate.
        let _reserved = source_tx
            .try_reserve_many(3)
            .expect("three slots should be free");
        match removal {
            Removal::Consumer => {
                consumer_state.remove_consumer_route(&consumer_session, consumer_media, src_media);
            }
            Removal::Route => {
                consumer_state.routes.take_route(src_media);
            }
            Removal::Session => consumer_state
                .routes
                .remove_dsts_for_session(&consumer_session),
        }
        assert!(
            consumer_state
                .routes
                .next_remote_control_retry(Instant::now())
                .is_none()
        );
        assert!(consumer_state.routes.remote_source(src_media).is_none());
        deliver_route_controls(&mut source_queue, &mut source_state, &worker_metrics);
        assert_eq!(source_state.routes.relay_target_count(src_media), 0);
    }
}

#[test]
fn reregistration_replaces_a_pending_removal_and_asks_for_activity_again() {
    let worker_metrics = RuntimeMetrics::default().register_worker(0);
    let source_session = test_source_session_key(191);
    let consumer_session = test_consumer_session_key_on_worker(191, 1);
    let mut source_state = PacketLoopState::default();
    let src_media = prepare_source_session(
        &mut source_state,
        &source_session,
        Mid::from("cam-up"),
        191_000,
    );
    let source = TransportSourceKey::new(source_session, src_media);
    let (mailbox, _relay_rx) = RelayPacketMailbox::channel_for_test();
    let (target, mut consumer_queue) =
        RelayTarget::with_control_queue(RelayTargetId::new(191), mailbox, 4);
    // The first add fills the source queue, so every later control waits.
    let (source_tx, mut source_queue) = mpsc::channel(1);
    let control = RemoteSourceControl::new(source_tx, target, Arc::clone(&worker_metrics));
    let mut consumer_state = PacketLoopState::default();
    assert!(
        consumer_state
            .routes
            .register_remote_source(&source, control.clone())
            .is_ok()
    );
    let first_media = MediaWorkerScenario::new(&mut consumer_state).destination(
        src_media,
        consumer_session.clone(),
        Mid::from("cam-down"),
    );
    consumer_state.remove_consumer_route(&consumer_session, first_media, src_media);
    assert!(consumer_state.routes.remote_source(src_media).is_none());
    assert!(
        consumer_state
            .routes
            .register_remote_source(&source, control.clone())
            .is_ok()
    );
    let second_media = MediaWorkerScenario::new(&mut consumer_state).destination(
        src_media,
        consumer_session.clone(),
        Mid::from("cam-down-2"),
    );

    deliver_route_controls(&mut source_queue, &mut source_state, &worker_metrics);
    consumer_state.routes.flush_remote_control(&worker_metrics);
    deliver_route_controls(&mut source_queue, &mut source_state, &worker_metrics);
    // The withdrawal never left the consumer worker and the target stays.
    assert_eq!(source_state.routes.relay_target_count(src_media), 1);
    assert_eq!(source_state.routes.active_relay_target_count(src_media), 1);
    assert!(!consumer_state.routes.source_is_active(src_media));
    source_state.routes.flush_remote_control(&worker_metrics);
    deliver_route_controls(&mut consumer_queue, &mut consumer_state, &worker_metrics);
    assert!(consumer_state.routes.source_is_active(src_media));
    assert!(
        consumer_state
            .routes
            .next_remote_control_retry(Instant::now())
            .is_none()
    );
    // Fill the queue, then cancel a re-registration before its add is accepted.
    consumer_state
        .routes
        .publish_remote_pkt_gate(src_media, PacketLayerGate::Block);
    consumer_state.remove_consumer_route(&consumer_session, second_media, src_media);
    let registration = consumer_state
        .routes
        .register_remote_source(&source, control.clone())
        .expect("re-registration should wait for capacity")
        .expect("re-registration should create a rollback token");
    consumer_state.routes.rollback_remote_source(registration);
    deliver_route_controls(&mut source_queue, &mut source_state, &worker_metrics);
    consumer_state.routes.flush_remote_control(&worker_metrics);
    deliver_route_controls(&mut source_queue, &mut source_state, &worker_metrics);
    assert_eq!(source_state.routes.relay_target_count(src_media), 0);
    // Cancelling an initial add must not accumulate withdrawals under pressure.
    let _ = control.set_pkt_gate(&source, PacketLayerGate::Block);
    let registration = consumer_state
        .routes
        .register_remote_source(&source, control)
        .expect("initial add should wait for capacity")
        .expect("initial add should create a rollback token");
    consumer_state.routes.rollback_remote_source(registration);
    assert!(
        consumer_state
            .routes
            .next_remote_control_retry(Instant::now())
            .is_none()
    );
    assert!(source_queue.try_recv().is_ok());
    consumer_state.routes.flush_remote_control(&worker_metrics);
    assert!(source_queue.try_recv().is_err());
    assert!(
        consumer_state
            .routes
            .next_remote_control_retry(Instant::now())
            .is_none()
    );
}

#[test]
fn relay_activity_retries_latest_revision_for_every_target_and_retires_closed_targets() {
    let metrics = RuntimeMetrics::default().register_worker(0);
    let session = test_source_session_key(192);
    let mut state = PacketLoopState::default();
    let media = prepare_source_session(&mut state, &session, Mid::from("cam-up"), 192_000);
    let source = TransportSourceKey::new(session, media);
    let mut queues = Vec::new();
    let mut mailboxes = Vec::new();
    for id in [192, 193] {
        let (mailbox, packets) = RelayPacketMailbox::channel_for_test();
        let (target, queue) = RelayTarget::with_control_queue(RelayTargetId::new(id), mailbox, 1);
        state
            .routes
            .add_relay_target(&source, target, PacketLayerGate::Open);
        queues.push(queue);
        mailboxes.push(packets);
    }
    // Initial activity fills both target queues.
    state.routes.flush_remote_control(&metrics);
    let inactive = SourceActivityRevision::default().next();
    let latest = inactive.next();
    for (activity, revision) in [
        (ProducerActivity::Inactive, inactive),
        (ProducerActivity::Active, latest),
    ] {
        assert_eq!(
            state
                .routes
                .apply_source_activity(media, SourceActivityUpdate::new(activity, revision)),
            Ok(true)
        );
        state.routes.flush_remote_control(&metrics);
    }
    assert!(
        state
            .routes
            .next_remote_control_retry(Instant::now())
            .is_some()
    );
    for queue in &mut queues {
        assert!(queue.try_recv().is_ok());
    }
    state.routes.flush_remote_control(&metrics);
    for queue in &mut queues {
        let Ok(RtcWorkerCommand::RouteControl(RouteControlRequest::SetRemoteSourceActivity {
            update,
            ..
        })) = queue.try_recv()
        else {
            panic!("each target must receive the latest revision");
        };
        assert_eq!(
            update,
            SourceActivityUpdate::new(ProducerActivity::Active, latest)
        );
        assert!(queue.try_recv().is_err());
    }
    assert!(
        state
            .routes
            .next_remote_control_retry(Instant::now())
            .is_none()
    );
    assert_eq!(
        state.routes.apply_source_activity(
            media,
            SourceActivityUpdate::new(ProducerActivity::Inactive, inactive)
        ),
        Ok(false)
    );
    drop(queues.pop());
    assert_eq!(
        state.routes.apply_source_activity(
            media,
            SourceActivityUpdate::new(ProducerActivity::Inactive, latest.next())
        ),
        Ok(true)
    );
    state.routes.flush_remote_control(&metrics);
    assert_eq!(state.routes.relay_target_count(media), 1);
}

#[test]
fn consumer_sdp_groups_only_selected_publisher_tracks() {
    use SourceSyncPolicy::{Independent, Publisher};
    let consumer = test_transport_session_key(151, 0, 158, UserId::Integer(159));
    let publisher = test_transport_session_key(151, 0, 156, UserId::Integer(157));
    let other = test_transport_session_key(151, 0, 160, UserId::Integer(161));
    let replacement = test_transport_session_key(151, 0, 162, UserId::Integer(157));
    let mut state = PacketLoopState::default();
    bootstrap::test_support::ensure_session_rtc_state(
        &mut state.users,
        &consumer,
        SocketAddr::from(([127, 0, 0, 1], 47_101)),
        Bitrate::from_mbps(10),
    )
    .expect("consumer session must initialize");
    state
        .users
        .get_mut(&consumer)
        .expect("consumer session must exist")
        .sdp_negotiation
        .mark_initial_offer_applied();
    let parameters = RouterRtpParameters::new(vec![], vec![], vec![]);
    // Declare the screen first so receiver stream order cannot make it the mic's pair.
    let mut consumers = Vec::new();
    for (mid, kind, sync, source, ssrc) in [
        ("screen", MediaKind::Video, Independent, &publisher, 71_000),
        ("audio", MediaKind::Audio, Publisher, &publisher, 71_001),
        ("video", MediaKind::Video, Publisher, &publisher, 71_002),
        ("other", MediaKind::Audio, Publisher, &other, 71_003),
        (
            "replacement",
            MediaKind::Video,
            Publisher,
            &replacement,
            71_004,
        ),
    ] {
        let media = prepare_source_session(&mut state, source, Mid::from(mid), ssrc);
        let consumer_media = worker_add_send_media(
            &mut state,
            AddSendMediaRequest {
                consumer_key: &consumer,
                media_kind: kind,
                sync,
                source: &TransportSourceKey::new(source.clone(), media),
                remote_source_control: None,
                consumer_rtp_parameters: &parameters,
                active: true,
            },
        )
        .expect("consumer media must queue");
        consumers.push(consumer_media);
    }
    let profile = RtpProfile::compile(MediaCodecFlags::default(), CodecPreferences::default())
        .expect("default profile must compile");
    let offer = negotiator::worker_create_session_renegotiation_offer(
        &mut state,
        &profile,
        VideoBitrateLimits::default(),
        &consumer,
        &consumers,
    )
    .expect("consumer media must produce one offer")
    .into_session_offer();
    assert_eq!(offer.consumer_mids.len(), 5);
    let offer = offer.sdp;
    let tracks: Vec<_> = offer
        .lines()
        .filter_map(|line| line.strip_prefix("a=msid:")?.split_once(' '))
        .collect();
    assert_eq!(tracks.len(), 5);
    assert_ne!(tracks[0].0, tracks[1].0);
    assert_eq!(tracks[1].0, tracks[2].0);
    assert_ne!(tracks[1].0, tracks[3].0);
    assert_ne!(tracks[1].0, tracks[4].0);
    assert_eq!(
        tracks
            .iter()
            .map(|track| track.1)
            .collect::<BTreeSet<_>>()
            .len(),
        5
    );
}

#[test]
fn add_send_media_declares_one_ridless_downstream_stream_for_simulcast_source() {
    let source_session = test_transport_session_key(151, 0, 156, UserId::Integer(157));
    let consumer_session = test_transport_session_key(151, 0, 158, UserId::Integer(159));
    let source_mid = Mid::from("cam-up");
    let consumer_mid = Mid::from("cam-down");
    let mut state = PacketLoopState::default();
    let src_media = prepare_source_session(&mut state, &source_session, source_mid, 71_001);
    assert!(
        bootstrap::test_support::ensure_session_rtc_state(
            &mut state.users,
            &consumer_session,
            SocketAddr::from(([127, 0, 0, 1], 47_101)),
            Bitrate::from_mbps(10),
        )
        .is_ok()
    );
    let consumer_rtp_parameters = RouterRtpParameters::new(
        vec![MediaFormat::new(
            RouterMediaKind::Video,
            CodecName::Vp8,
            PayloadType::new(96),
            rtp::RTP_VIDEO_CLOCK_RATE_HZ,
        )],
        vec![],
        vec![
            StreamBinding::new()
                .with_ssrc(72_001)
                .with_rid("lo")
                .with_payload_type(PayloadType::new(96)),
            StreamBinding::new()
                .with_ssrc(72_002)
                .with_rid("hi")
                .with_payload_type(PayloadType::new(96)),
        ],
    )
    .with_mid(consumer_mid.to_string());
    let source = TransportSourceKey::new(source_session.clone(), src_media);

    worker_add_send_media(
        &mut state,
        AddSendMediaRequest {
            consumer_key: &consumer_session,
            media_kind: MediaKind::Video,
            sync: SourceSyncPolicy::Independent,
            source: &source,
            remote_source_control: None,
            consumer_rtp_parameters: &consumer_rtp_parameters,
            active: true,
        },
    )
    .expect("consumer media declaration must succeed");

    let Some(consumer_session_state) = state.users.get_mut(&consumer_session) else {
        panic!("consumer session should exist after RTC state bootstrap");
    };
    let mut direct_api = consumer_session_state.rtc.direct_api();
    assert!(
        direct_api
            .stream_tx_by_mid(consumer_mid, None)
            .is_some_and(|stream| stream.rtx().is_none())
    );
    assert!(
        direct_api
            .stream_tx_by_mid(consumer_mid, Some(Rid::from("lo")))
            .is_none()
    );
    assert!(
        direct_api
            .stream_tx_by_mid(consumer_mid, Some(Rid::from("hi")))
            .is_none()
    );
    assert!(
        state
            .routes
            .local_route(src_media)
            .is_some_and(
                |route_entry| route_entry.destinations().iter().any(|destination| {
                    destination.dest_transport_media_id == TransportMediaId::new(1)
                        && destination.dest_payload_type == Some(Pt::from(96))
                })
            )
    );
    assert_consumer_packet_gate(
        &state,
        src_media,
        &consumer_session,
        &PacketLayerGate::Block,
        Some(&PacketLayerGate::Rid("lo".into())),
    );
}

#[test]
fn add_send_media_declares_a_destination_local_primary_and_repair_pair() {
    let source_session = test_source_session_key(752);
    let consumer_session = test_consumer_session_key(752);
    let source_mid = Mid::from("cam-up");
    let consumer_mid = Mid::from("cam-down");
    let primary_ssrc = Ssrc::from(72_201);
    let repair_ssrc = Ssrc::from(72_202);
    let mut state = PacketLoopState::default();
    let src_media = prepare_source_session(&mut state, &source_session, source_mid, 71_201);
    assert!(
        bootstrap::test_support::ensure_session_rtc_state(
            &mut state.users,
            &consumer_session,
            SocketAddr::from(([127, 0, 0, 1], 47_103)),
            Bitrate::from_mbps(10),
        )
        .is_ok()
    );
    let primary_payload_type = PayloadType::new(96);
    let consumer_rtp_parameters = RouterRtpParameters::new(
        vec![
            MediaFormat::new(
                RouterMediaKind::Video,
                CodecName::Vp8,
                primary_payload_type,
                rtp::RTP_VIDEO_CLOCK_RATE_HZ,
            )
            .with_rtcp_feedback(RtcpFeedback::new(RtcpFeedbackKind::Nack, None)),
            MediaFormat::new(
                RouterMediaKind::Video,
                CodecName::Rtx,
                PayloadType::new(97),
                rtp::RTP_VIDEO_CLOCK_RATE_HZ,
            )
            .with_setting(CodecSetting::RtxAssociation(primary_payload_type)),
        ],
        vec![],
        vec![
            StreamBinding::new()
                .with_ssrc(*primary_ssrc)
                .with_repair_ssrc(*repair_ssrc)
                .with_payload_type(primary_payload_type),
        ],
    )
    .with_mid(consumer_mid.to_string());
    let source = TransportSourceKey::new(source_session, src_media);

    assert!(
        worker_add_send_media(
            &mut state,
            AddSendMediaRequest {
                consumer_key: &consumer_session,
                media_kind: MediaKind::Video,
                sync: SourceSyncPolicy::Independent,
                source: &source,
                remote_source_control: None,
                consumer_rtp_parameters: &consumer_rtp_parameters,
                active: true,
            },
        )
        .is_ok()
    );

    let Some(consumer) = state.users.get_mut(&consumer_session) else {
        panic!("consumer session should exist after setup");
    };
    let mut api = consumer.rtc.direct_api();
    let Some(stream) = api.stream_tx_by_mid(consumer_mid, None) else {
        panic!("consumer primary stream should be declared");
    };
    let destination_ssrc = stream.ssrc();
    let Some(destination_repair_ssrc) = stream.rtx() else {
        panic!("consumer repair stream should be declared");
    };
    assert_ne!(destination_ssrc, primary_ssrc);
    assert_ne!(destination_ssrc, repair_ssrc);
    assert_ne!(destination_repair_ssrc, primary_ssrc);
    assert_ne!(destination_repair_ssrc, repair_ssrc);
    assert_ne!(destination_repair_ssrc, destination_ssrc);
    assert!(
        state
            .routes
            .local_route(src_media)
            .and_then(|route| route.destinations().first())
            .is_some_and(|destination| destination.repair_enabled)
    );
}

#[test]
fn add_send_media_blocks_initial_video_until_a_decoder_refresh() {
    let source_session = test_source_session_key(751);
    let consumer_session = test_consumer_session_key(751);
    let source_mid = Mid::from("cam-up");
    let consumer_mid = Mid::from("cam-down");
    let selected_rid = Rid::from("lo");
    let mut state = PacketLoopState::default();
    let src_media = prepare_source_session_with_rid(
        &mut state,
        &source_session,
        source_mid,
        71_101,
        Some(selected_rid),
    );
    let observed_at = Instant::now();
    state
        .routes
        .observe_producer_packet(src_media, Some(selected_rid), false, observed_at);
    assert!(
        bootstrap::test_support::ensure_session_rtc_state(
            &mut state.users,
            &consumer_session,
            SocketAddr::from(([127, 0, 0, 1], 47_102)),
            Bitrate::from_mbps(10),
        )
        .is_ok()
    );
    let consumer_rtp_parameters = RouterRtpParameters::new(
        vec![MediaFormat::new(
            RouterMediaKind::Video,
            CodecName::Vp8,
            PayloadType::new(96),
            rtp::RTP_VIDEO_CLOCK_RATE_HZ,
        )],
        vec![],
        vec![
            StreamBinding::new()
                .with_ssrc(72_101)
                .with_rid("lo")
                .with_payload_type(PayloadType::new(96)),
        ],
    )
    .with_mid(consumer_mid.to_string());
    let source = TransportSourceKey::new(source_session.clone(), src_media);

    assert!(
        worker_add_send_media(
            &mut state,
            AddSendMediaRequest {
                consumer_key: &consumer_session,
                media_kind: MediaKind::Video,
                sync: SourceSyncPolicy::Independent,
                source: &source,
                remote_source_control: None,
                consumer_rtp_parameters: &consumer_rtp_parameters,
                active: true,
            },
        )
        .is_ok()
    );

    assert_consumer_packet_gate(
        &state,
        src_media,
        &consumer_session,
        &PacketLayerGate::Block,
        Some(&PacketLayerGate::Rid(selected_rid)),
    );
}

#[test]
fn request_keyframe_ignores_wrong_source_owner() {
    let source_session = test_source_session_key(131);
    let wrong_session = test_consumer_session_key(131);
    let source_mid = Mid::from("cam-up");
    let mut state = PacketLoopState::default();
    let metrics = RuntimeMetrics::default();
    let worker_metrics = metrics.register_worker(0);
    let src_media = prepare_source_session(&mut state, &source_session, source_mid, 99_999);

    assert!(!request_recovery_kf(
        &mut state,
        &worker_metrics,
        &wrong_session,
        src_media,
        None,
        Instant::now()
    ));

    assert!(drain_ready_sessions(&mut state).is_empty());
    let snapshot = metrics.worker_totals();
    assert_eq!(snapshot.route_control[RtcRouteControlOutcome::Forwarded], 0);
    assert_eq!(snapshot.route_control[RtcRouteControlOutcome::Absorbed], 0);
}

#[test]
fn remote_source_packet_gate_ignores_wrong_source_owner() {
    let source_session = test_source_session_key(141);
    let wrong_session = test_consumer_session_key(141);
    let source_mid = Mid::from("cam-up");
    let mut state = PacketLoopState::default();
    let worker_metrics = RuntimeMetrics::default().register_worker(0);
    let src_media = prepare_source_session(&mut state, &source_session, source_mid, 101_010);

    apply_route_control_request(
        &mut state,
        &worker_metrics,
        Instant::now(),
        RouteControlRequest::SetRemoteSourcePacketGate {
            source: TransportSourceKey::new(wrong_session, src_media),
            target_id: RelayTargetId::new(9),
            packet_gate: PacketLayerGate::Rid("hi".into()),
        },
    );

    assert_eq!(state.routes.effective_packet_gate(src_media), None);
}
