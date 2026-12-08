use std::{
    cell::Cell,
    collections::BTreeSet,
    time::{Duration, Instant},
};

use o_sfu_model::UserInfo;
use o_sfu_telemetry::{
    metrics::{BudgetSolverOutcome, RtcKeyframeRequestOutcome, SourceSelectionKind},
    schema::event as telemetry_event,
};
use o_sfu_transport::{
    ActiveSpeakerSource, ReceiverBandwidthSnapshot, TransportBitrateSnapshot, TransportMediaId,
    TransportTeardown, test_support::log_capture,
};
use serde_json::json;
use tokio::time::{Instant as TokioInstant, advance, pause, resume, timeout};

use super::support::*;
use crate::engine::{
    director::{PendingUpgrade, RouteAllocation, test_support::SourcePolicyTransaction},
    room::{
        DeactivateIntentOutcome,
        media_graph::{ReceiverRouteActivity, SubscriptionKey},
        state::RoomState,
    },
    source_model::{PublishedSourceId, SourceDeactivateIntent, SourceSubscriptionIntent},
};

fn plan_policy(
    state: &RoomState,
    speakers: &[ActiveSpeakerSource],
    bandwidth: &ReceiverBandwidthSnapshot,
    now: Instant,
) -> Option<SourcePolicyTransaction> {
    SourcePolicyTransaction::plan(
        state,
        speakers,
        bandwidth,
        &TransportBitrateSnapshot::default(),
        now,
    )
}

async fn apply_policy_turns(
    scenario: &SourcePolicyScenario,
    bandwidth: &ReceiverBandwidthSnapshot,
    turns: u8,
) {
    for _ in 0..turns {
        let tx = {
            let state = scenario.room.state.read().await;
            SourcePolicyTransaction::plan(
                &state,
                &[],
                bandwidth,
                &TransportBitrateSnapshot::default(),
                scenario.policy_now.get(),
            )
            .expect("bandwidth turn should produce a policy update")
        };
        tx.execute(&scenario.room).await;
        scenario
            .policy_now
            .set(scenario.policy_now.get() + Duration::from_millis(750));
    }
}

async fn assert_scalable_video_rid_for_publishers(
    scenario: &SourcePolicyScenario,
    receiver: &UserId,
    publishers: impl IntoIterator<Item = i64>,
    expected_rid: &str,
) {
    for publisher in publishers {
        assert_subscription_selected_rid(
            &scenario.room,
            receiver,
            &UserId::Integer(publisher),
            TestSourceKind::ScalableVideo,
            expected_rid,
        )
        .await;
    }
}

/// Wiring: a turn that changes the selected encoding forwards its keyframe
/// request to the worker.
#[tokio::test(flavor = "current_thread")]
async fn selected_rid_change_requests_a_worker_keyframe() {
    let (room, _, metrics, _publisher_rx, _subscriber_rx) =
        setup_two_ready_users_with_media_metrics().await;
    publish_simulcast_camera(&room, &UserId::Integer(1)).await;
    reset_subscription_selection_to_open(
        &room,
        &UserId::Integer(2),
        &UserId::Integer(1),
        TestSourceKind::ScalableVideo,
    )
    .await;
    let keyframes_before = keyframe_request_count(&metrics);
    refresh_source_policy(&room).await;
    assert!(keyframe_request_count(&metrics) > keyframes_before);
    assert_subscription_selected_rid(
        &room,
        &UserId::Integer(2),
        &UserId::Integer(1),
        TestSourceKind::ScalableVideo,
        "hi",
    )
    .await;
}

/// Wiring: diagnostics resolve consumer layout roles through Director.
#[tokio::test]
async fn multiparty_camera_publish_marks_thumbnail_routes_in_diagnostics() {
    let (room, _) = setup_three_ready_users_with_transport().await;

    publish_simulcast_camera(&room, &UserId::Integer(1)).await;

    for consumer_user_id in [UserId::Integer(2), UserId::Integer(3)] {
        assert_subscription_layout(
            &room,
            &consumer_user_id,
            TestSourceKind::ScalableVideo,
            DiagnosticsVideoLayoutRole::VisibleThumbnail,
            DiagnosticsVideoRoutePriority::VisibleThumbnail,
        )
        .await;
    }
}

/// Wiring: deactivating a publication runs a turn that clears the BWE target of a receiver left
/// without routes.
#[tokio::test]
async fn source_policy_resets_receiver_bwe_target_after_publication_deactivation() {
    let (room, _, _publisher_rx, _subscriber_rx) = setup_two_ready_users().await;
    publish_simulcast_camera(&room, &UserId::Integer(1)).await;
    assert_receiver_bwe_target(&room, &UserId::Integer(2), Bitrate::from_kbps(900)).await;

    assert!(
        room.test_api()
            .deactivate_publication(
                &UserId::Integer(1),
                &stream_id_for_source(TestSourceKind::ScalableVideo)
            )
            .await
    );

    assert_eq!(room.test_api().producer_count().await, 1);
    assert_eq!(room.test_api().consumer_count().await, 1);
    assert_receiver_bwe_target(&room, &UserId::Integer(2), Bitrate::zero()).await;
}

/// Wiring: commit drops a featured flag planned for a connection replaced during the transport
/// await.
#[tokio::test]
async fn source_policy_stale_featured_update_does_not_mark_replacement_user() {
    let scenario = SourcePolicyScenario::with_ready_users(&[1, 2]).await;
    scenario.publish_audio_and_camera(1).await;
    let audio_media_id = scenario.audio_media_id(1).await;
    scenario.mark_active_speaker(audio_media_id).await;
    let tx = source_policy_transaction_from_transport_snapshot(&scenario).await;

    let (replacement_tx, _replacement_rx) = test_sender();
    join_user_with_sender(&scenario.room, UserId::Integer(1), replacement_tx).await;
    tx.execute(&scenario.room).await;

    assert_featured(&scenario, 1, false).await;
}

/// Wiring: a rejoin resets the receiver allocation and capture ignores bandwidth of the replaced
/// connection.
#[tokio::test]
async fn source_policy_ignores_receiver_bandwidth_from_replaced_connection() {
    let scenario = SourcePolicyScenario::with_ready_users(&[1, 2]).await;
    let receiver_user_id = UserId::Integer(2);
    publish_simulcast_camera(&scenario.room, &UserId::Integer(1)).await;
    let old_connection_id = user_connection_id(&scenario.room, &receiver_user_id).await;
    let old_session_key = scenario
        .room
        .transport_user_key(&receiver_user_id, old_connection_id)
        .await;

    scenario
        .room
        .state
        .write()
        .await
        .users
        .get_mut(&receiver_user_id)
        .unwrap()
        .allocation
        .set_soft_pause_deadline_for_test(Some(Instant::now() + Duration::from_millis(750)));
    let (replacement_tx, _replacement_rx) = test_sender();
    join_user_with_sender(&scenario.room, receiver_user_id.clone(), replacement_tx).await;
    assert_eq!(soft_pause_deadline(&scenario, 2).await, None);
    make_session_ready_with_transport(&scenario.room, &receiver_user_id).await;
    let receiver_bandwidth_snapshot = ReceiverBandwidthSnapshot {
        per_session: vec![(old_session_key, Bitrate::from_kbps(100))],
    };
    let tx = {
        let state = scenario.room.state.read().await;
        plan_policy(
            &state,
            &[],
            &receiver_bandwidth_snapshot,
            scenario.policy_now.get(),
        )
        .expect("source policy transaction should contain current bandwidth work")
    };
    tx.execute(&scenario.room).await;

    let (diagnostics, _) = diagnostics_room_views(&scenario.room).await;
    let subscription = diagnostics
        .iter()
        .find(|view| view.user_id == receiver_user_id)
        .and_then(|view| {
            view.subscriptions.iter().find(|subscription| {
                subscription.producer_user_id == UserId::Integer(1)
                    && subscription.stream_id
                        == stream_id_for_source(TestSourceKind::ScalableVideo).as_str()
            })
        })
        .expect("replacement receiver should have a current video route");
    assert_eq!(
        subscription
            .selection
            .latest_receiver_bandwidth_estimate_bps,
        None
    );
}

/// Wiring: capture features a speaker only while a promotable camera is active and the featured
/// flag fans out with camera activity.
#[tokio::test]
async fn active_speaker_camera_policy_tracks_camera_activity() {
    let (room, adapter, _owner_rx, mut observer_rx) = setup_two_ready_users().await;
    let scenario = SourcePolicyScenario {
        room,
        adapter,
        policy_now: Cell::new(Instant::now()),
    };
    let owner_id = UserId::Integer(1);
    publish_track(
        &scenario.room,
        &owner_id,
        TestSourceKind::AudioDetector,
        test_audio_rtp_parameters(),
    )
    .await;
    let audio_media_id = scenario.audio_media_id(1).await;

    scenario.mark_active_speaker(audio_media_id).await;
    scenario.refresh_policy().await;
    assert_featured(&scenario, 1, false).await;
    drain_outbound(&mut observer_rx);

    let camera = source_publish_intent_for_source(TestSourceKind::ScalableVideo).with_presence(
        Some(UserInfo {
            is_camera_on: Some(true),
            ..UserInfo::default()
        }),
    );
    scenario
        .room
        .test_api()
        .publish_intent(&owner_id, &camera, test_simulcast_video_rtp_parameters())
        .await
        .expect("camera publication should succeed");
    assert_camera_feature_fanout(&mut observer_rx, &owner_id, true);

    let connection_id = user_connection_id(&scenario.room, &owner_id).await;
    let stream_id = stream_id_for_source(TestSourceKind::ScalableVideo);
    let pause = SourceDeactivateIntent::new(stream_id).with_presence(Some(UserInfo {
        is_camera_on: Some(false),
        ..UserInfo::default()
    }));
    assert_eq!(
        scenario
            .room
            .deactivate_publication(&owner_id, connection_id, &pause)
            .await,
        DeactivateIntentOutcome::Deactivated
    );

    assert_eq!(scenario.room.test_api().producer_count().await, 2);
    assert_camera_feature_fanout(&mut observer_rx, &owner_id, false);
    assert!(matches!(
        scenario
            .room
            .start_publish(&owner_id, connection_id, &camera, true)
            .await,
        Ok(PublishIntentOutcome::Activated)
    ));

    assert_camera_feature_fanout(&mut observer_rx, &owner_id, true);
}

/// Wiring: capture drops speaker observations of unknown or inactive sources.
#[tokio::test]
async fn audio_speaker_limit_ignores_foreign_and_inactive_sources() {
    let scenario = SourcePolicyScenario::with_ready_users_and_media_limits(
        &[1, 2, 3],
        RoomMediaLimits::try_new(1, 10).unwrap(),
    )
    .await;
    for user_id in [UserId::Integer(1), UserId::Integer(3)] {
        publish_track(
            &scenario.room,
            &user_id,
            TestSourceKind::AudioDetector,
            test_audio_rtp_parameters(),
        )
        .await;
    }
    let first_audio_media_id = scenario.audio_media_id(1).await;
    let third_audio_media_id = scenario.audio_media_id(3).await;
    let observed_at = Instant::now();
    let speakers = [
        ActiveSpeakerSource::new(
            TransportMediaId::new(u64::MAX),
            observed_at + Duration::from_millis(2),
        ),
        ActiveSpeakerSource::new(first_audio_media_id, observed_at + Duration::from_millis(1)),
        ActiveSpeakerSource::new(third_audio_media_id, observed_at),
    ];
    let tx = {
        let state = scenario.room.state.read().await;
        plan_policy(
            &state,
            &speakers,
            &ReceiverBandwidthSnapshot::default(),
            scenario
                .policy_now
                .get()
                .max(observed_at + Duration::from_millis(2)),
        )
        .expect("audio speaker limit should update the overflow route")
    };
    tx.execute(&scenario.room).await;
    scenario
        .mark_active_speakers_with_levels([
            (first_audio_media_id, -20),
            (third_audio_media_id, -30),
        ])
        .await;
    scenario.refresh_policy().await;

    assert_subscription_policy_pause_reason(
        &scenario.room,
        &UserId::Integer(2),
        &UserId::Integer(1),
        TestSourceKind::AudioDetector,
        None,
    )
    .await;
    assert_subscription_policy_pause_reason(
        &scenario.room,
        &UserId::Integer(2),
        &UserId::Integer(3),
        TestSourceKind::AudioDetector,
        Some(DiagnosticsPolicyPauseReason::AudioSpeakerLimit),
    )
    .await;

    assert!(
        scenario
            .room
            .test_api()
            .deactivate_publication(
                &UserId::Integer(1),
                &stream_id_for_source(TestSourceKind::AudioDetector)
            )
            .await
    );
    assert_subscription_policy_pause_reason(
        &scenario.room,
        &UserId::Integer(2),
        &UserId::Integer(3),
        TestSourceKind::AudioDetector,
        None,
    )
    .await;
}

/// Wiring: deafen and undeafen turns pause and reopen the same transport destination.
#[tokio::test]
async fn undeafening_restores_audio_on_the_negotiated_route() {
    let scenario = SourcePolicyScenario::with_ready_users(&[1, 2]).await;
    scenario.publish_audio_and_camera(1).await;
    let first_audio = scenario.audio_media_id(1).await;
    scenario.refresh_policy().await;
    let destination_before =
        consumer_destination_identity(&scenario.adapter, first_audio, &UserId::Integer(2)).await;

    scenario.set_deaf(2, true).await;
    scenario.set_deaf(2, false).await;

    assert_eq!(
        active_destination_receivers(&scenario.adapter, [first_audio]).await,
        vec![UserId::Integer(2)]
    );
    assert_eq!(
        consumer_destination_identity(&scenario.adapter, first_audio, &UserId::Integer(2)).await,
        destination_before
    );
    assert_subscription_policy_pause_reason(
        &scenario.room,
        &UserId::Integer(2),
        &UserId::Integer(1),
        TestSourceKind::AudioDetector,
        None,
    )
    .await;
}

/// Wiring: consumer setup pauses audio for a deaf receiver before the first turn.
#[tokio::test]
async fn audio_published_while_the_receiver_is_deaf_starts_paused() {
    let scenario = SourcePolicyScenario::with_ready_users(&[1, 2]).await;
    scenario.set_deaf(2, true).await;

    scenario.publish_audio_and_camera(1).await;

    let first_audio = scenario.audio_media_id(1).await;
    // The route is set up but never forwarded, so no audio leaks between the
    // publish and the next policy turn.
    let destination_at_publish =
        consumer_destination_identity(&scenario.adapter, first_audio, &UserId::Integer(2)).await;
    assert_eq!(
        active_destination_receivers(&scenario.adapter, [first_audio]).await,
        Vec::<UserId>::new()
    );
    assert_subscription_policy_pause_reason(
        &scenario.room,
        &UserId::Integer(2),
        &UserId::Integer(1),
        TestSourceKind::AudioDetector,
        Some(DiagnosticsPolicyPauseReason::ReceiverDeafened),
    )
    .await;

    scenario.set_deaf(2, false).await;

    assert_eq!(
        active_destination_receivers(&scenario.adapter, [first_audio]).await,
        vec![UserId::Integer(2)]
    );
    assert_eq!(
        consumer_destination_identity(&scenario.adapter, first_audio, &UserId::Integer(2)).await,
        destination_at_publish
    );
}

/// Wiring: a subscription update while deaf keeps transport and diagnostics paused.
#[tokio::test]
async fn resubscribing_while_deaf_keeps_transport_and_diagnostics_agreed() {
    let scenario = SourcePolicyScenario::with_ready_users(&[1, 2]).await;
    scenario.publish_audio_and_camera(1).await;
    let first_audio = scenario.audio_media_id(1).await;
    scenario.set_deaf(2, true).await;

    // Receiver intent only moves the subscription flag. It must not reopen the
    // transport destination behind a policy pause, or delivery and diagnostics
    // would disagree until some later turn happened to change the pause reason.
    scenario.subscribe_audio(2, 1, true).await;

    assert_eq!(
        active_destination_receivers(&scenario.adapter, [first_audio]).await,
        Vec::<UserId>::new()
    );
    assert_subscription_policy_pause_reason(
        &scenario.room,
        &UserId::Integer(2),
        &UserId::Integer(1),
        TestSourceKind::AudioDetector,
        Some(DiagnosticsPolicyPauseReason::ReceiverDeafened),
    )
    .await;

    scenario.set_deaf(2, false).await;

    assert_eq!(
        active_destination_receivers(&scenario.adapter, [first_audio]).await,
        vec![UserId::Integer(2)]
    );
    assert_subscription_policy_pause_reason(
        &scenario.room,
        &UserId::Integer(2),
        &UserId::Integer(1),
        TestSourceKind::AudioDetector,
        None,
    )
    .await;
}

/// Wiring: a subscription update while deaf leaves video deliverable.
#[tokio::test]
async fn a_deaf_receiver_keeps_its_video_subscription_deliverable() {
    let scenario = SourcePolicyScenario::with_ready_users(&[1, 2]).await;
    scenario.publish_audio_and_camera(1).await;
    let first_camera = source_media_id(
        &scenario.room,
        &UserId::Integer(1),
        TestSourceKind::ScalableVideo,
    )
    .await;
    scenario.set_deaf(2, true).await;

    // Deafening is audio only. Stamping ReceiverDeafened onto a video route would
    // freeze it permanently, because audio policy iterates audio routes and so
    // could never clear it again.
    scenario.subscribe_scalable_video(2, 1, true).await;

    assert_eq!(
        active_destination_receivers(&scenario.adapter, [first_camera]).await,
        vec![UserId::Integer(2)]
    );
    assert_subscription_policy_pause_reason(
        &scenario.room,
        &UserId::Integer(2),
        &UserId::Integer(1),
        TestSourceKind::ScalableVideo,
        None,
    )
    .await;
}

/// Wiring: reactivating a subscription while deaf plans inactive transport activity.
#[tokio::test]
async fn reactivating_an_inactive_subscription_while_deaf_plans_no_active_destination() {
    let scenario = SourcePolicyScenario::with_ready_users(&[1, 2]).await;
    scenario.publish_audio_and_camera(1).await;
    let receiver_user_id = UserId::Integer(2);
    let publisher_user_id = UserId::Integer(1);
    // The route is inactive when the deafen turn runs, so the policy snapshot
    // skips it and it never gets stamped with a pause reason.
    scenario.subscribe_audio(2, 1, false).await;
    scenario.set_deaf(2, true).await;

    // Transport applies before the policy turn that would correct it, so the
    // planned activity itself must already be inactive; otherwise the
    // destination opens and queued RTP reaches a deafened receiver.
    let connection_id = user_connection_id(&scenario.room, &receiver_user_id).await;
    let intents = subscription_intents_from_test_states(&TestSubscriptionStates {
        audio_detector: Some(true),
        ..TestSubscriptionStates::default()
    });
    let work = {
        let mut state = scenario.room.state.write().await;
        state.plan_receiver_route_work(
            &receiver_user_id,
            connection_id,
            &publisher_user_id,
            &intents,
        )
    };

    assert_eq!(
        work.activities
            .iter()
            .map(ReceiverRouteActivity::active)
            .collect::<Vec<_>>(),
        vec![false]
    );
}

/// Wiring: Room rejects a deafen update from a stale connection.
#[tokio::test]
async fn deafen_from_a_stale_connection_keeps_audio_flowing() {
    let scenario = SourcePolicyScenario::with_ready_users(&[1, 2]).await;
    scenario.publish_audio_and_camera(1).await;
    let first_audio = scenario.audio_media_id(1).await;
    let receiver_user_id = UserId::Integer(2);
    let current_connection_id = user_connection_id(&scenario.room, &receiver_user_id).await;

    scenario
        .set_deaf_for_connection(&receiver_user_id, test_connection_id(u64::MAX), true)
        .await;

    assert_eq!(
        active_destination_receivers(&scenario.adapter, [first_audio]).await,
        vec![receiver_user_id.clone()]
    );
    assert_subscription_policy_pause_reason(
        &scenario.room,
        &receiver_user_id,
        &UserId::Integer(1),
        TestSourceKind::AudioDetector,
        None,
    )
    .await;

    scenario
        .set_deaf_for_connection(&receiver_user_id, current_connection_id, true)
        .await;

    assert_eq!(
        active_destination_receivers(&scenario.adapter, [first_audio]).await,
        Vec::<UserId>::new()
    );
}

/// Wiring: a subscription deactivated during the transport await commits no transition and its
/// receiver budget reconciles.
#[tokio::test(flavor = "current_thread")]
async fn inactive_route_does_not_report_an_in_flight_degradation() {
    let tuning = VideoAdaptationTuning::try_new(
        99,
        2,
        Duration::from_millis(750),
        Duration::from_millis(750),
        0,
        Bitrate::zero(),
    )
    .expect("valid tuning should build");
    let scenario = SourcePolicyScenario::with_ready_users_and_tuning(&[1, 2], tuning).await;
    let publisher = UserId::Integer(1);
    let receiver = UserId::Integer(2);
    publish_three_layer_camera(&scenario.room, &publisher).await;
    let connection_id = user_connection_id(&scenario.room, &receiver).await;
    let session_key = scenario
        .room
        .transport_user_key(&receiver, connection_id)
        .await;
    let bandwidth = ReceiverBandwidthSnapshot {
        per_session: vec![(session_key, Bitrate::from_kbps(500))],
    };
    let tx = {
        let state = scenario.room.state.read().await;
        plan_policy(&state, &[], &bandwidth, scenario.policy_now.get())
            .expect("overload should plan one route degradation")
    };
    {
        let mut state = scenario.room.state.write().await;
        let connection = state
            .user_connection_id(&receiver)
            .expect("receiver should stay connected");
        let _ = state.topology.apply_subscription_intent(
            &SubscriptionKey::new(
                &receiver,
                &publisher,
                &stream_id_for_source(TestSourceKind::ScalableVideo),
            ),
            connection,
            SourceSubscriptionIntent::new(Some(false), None),
            false,
            true,
        );
    }
    let transitions_before = route_transition_counts(&scenario.room);
    let capture = log_capture::capture().await;

    tx.execute(&scenario.room).await;

    assert_no_route_change_event(&scenario.room, &receiver);
    drop(capture);
    assert_eq!(route_transition_counts(&scenario.room), transitions_before);
    assert_receiver_video_allocation(
        &scenario,
        &receiver,
        TestSourceKind::ScalableVideo,
        Bitrate::from_kbps(500),
        1,
        0,
        Bitrate::zero(),
    )
    .await;
}

/// Wiring: a rejected sibling control keeps its committed encoding, the receiver budget reconciles
/// and accepted transitions emit route-change telemetry.
#[tokio::test(flavor = "current_thread")]
async fn rejected_route_control_reconciles_sibling_budget_to_committed_selection() {
    let tuning = VideoAdaptationTuning::try_new(
        99,
        2,
        Duration::from_millis(750),
        Duration::from_millis(750),
        0,
        Bitrate::zero(),
    )
    .expect("valid tuning should build");
    let scenario = SourcePolicyScenario::with_ready_users_and_tuning(&[1, 2, 3], tuning).await;
    publish_three_layer_camera(&scenario.room, &UserId::Integer(1)).await;
    publish_three_layer_camera(&scenario.room, &UserId::Integer(3)).await;
    scenario
        .set_scalable_video_layout(2, 1, VideoLayoutIntent::Hidden)
        .await;
    let receiver = UserId::Integer(2);
    let connection_id = user_connection_id(&scenario.room, &receiver).await;
    let session_key = scenario
        .room
        .transport_user_key(&receiver, connection_id)
        .await;
    let first_source_media = source_media_id(
        &scenario.room,
        &UserId::Integer(1),
        TestSourceKind::ScalableVideo,
    )
    .await;
    let third_source_media = source_media_id(
        &scenario.room,
        &UserId::Integer(3),
        TestSourceKind::ScalableVideo,
    )
    .await;
    let first_consumer_media =
        consumer_destination_identity(&scenario.adapter, first_source_media, &receiver)
            .await
            .0;
    let bandwidth = ReceiverBandwidthSnapshot {
        per_session: vec![(session_key.clone(), Bitrate::from_kbps(900))],
    };
    let tx = {
        let state = scenario.room.state.read().await;
        plan_policy(&state, &[], &bandwidth, scenario.policy_now.get())
            .expect("overload should plan route degradation")
    };
    scenario
        .adapter
        .teardown([TransportTeardown::remove_media(
            session_key.clone(),
            first_consumer_media,
        )])
        .await;
    let transitions_before = route_transition_counts(&scenario.room);
    let capture = log_capture::capture().await;

    tx.execute(&scenario.room).await;

    assert_scalable_video_rid_for_publishers(&scenario, &receiver, [1], "hi").await;
    assert_scalable_video_rid_for_publishers(&scenario, &receiver, [3], "mid").await;
    assert_route_change_event(
        &scenario,
        &receiver,
        &UserId::Integer(3),
        &session_key,
        third_source_media,
        ExpectedRouteChange {
            outcome: "degraded",
            reason: None,
            receiver_bandwidth: Bitrate::from_kbps(900),
            video_budget: Bitrate::from_kbps(900),
            active_route_count: 2,
            selected_video_bitrate: Bitrate::from_kbps(600),
            selected_estimated_bitrate: Bitrate::from_kbps(450),
        },
    )
    .await;
    drop(capture);
    assert_eq!(
        route_transition_counts(&scenario.room),
        RouteTransitionCounts {
            degraded: transitions_before.degraded + 1,
            ..transitions_before
        }
    );
    assert_receiver_video_allocation(
        &scenario,
        &receiver,
        TestSourceKind::ScalableVideo,
        Bitrate::from_kbps(900),
        2,
        2,
        Bitrate::from_kbps(1_350),
    )
    .await;
}

/// Wiring: a rejected pause keeps a ridless route delivering and reconciles the budget from the
/// captured observed bitrate.
#[tokio::test(flavor = "current_thread")]
async fn rejected_ridless_pause_preserves_observed_committed_bitrate() {
    let scenario = SourcePolicyScenario::with_ready_users(&[1, 2]).await;
    let publisher = UserId::Integer(1);
    let receiver = UserId::Integer(2);
    publish_track(
        &scenario.room,
        &publisher,
        TestSourceKind::ReadableVideo,
        test_video_rtp_parameters(),
    )
    .await;
    // Reset delivery before measuring the explicit pressure dwell.
    reset_subscription_selection_to_open(
        &scenario.room,
        &receiver,
        &publisher,
        TestSourceKind::ReadableVideo,
    )
    .await;
    let source_media =
        source_media_id(&scenario.room, &publisher, TestSourceKind::ReadableVideo).await;
    let connection_id = user_connection_id(&scenario.room, &receiver).await;
    let session_key = scenario
        .room
        .transport_user_key(&receiver, connection_id)
        .await;
    let receiver_bandwidth = ReceiverBandwidthSnapshot {
        per_session: vec![(session_key.clone(), Bitrate::zero())],
    };
    let source_bitrate = TransportBitrateSnapshot {
        total: Bitrate::from_kbps(500),
        per_media: vec![(source_media, Bitrate::from_kbps(500))],
    };
    let tx = {
        let state = scenario.room.state.read().await;
        SourcePolicyTransaction::plan(
            &state,
            &[],
            &receiver_bandwidth,
            &source_bitrate,
            scenario.policy_now.get(),
        )
        .expect("pressure observation should produce a policy update")
    };
    tx.execute(&scenario.room).await;
    scenario
        .policy_now
        .set(scenario.policy_now.get() + Duration::from_millis(750));
    let tx = {
        let state = scenario.room.state.read().await;
        SourcePolicyTransaction::plan(
            &state,
            &[],
            &receiver_bandwidth,
            &source_bitrate,
            scenario.policy_now.get(),
        )
        .expect("expired dwell should plan a pause")
    };
    scenario
        .adapter
        .teardown([TransportTeardown::close_session(session_key)])
        .await;
    let transitions_before = route_transition_counts(&scenario.room);
    let capture = log_capture::capture().await;

    tx.execute(&scenario.room).await;

    assert_subscription_policy_pause_reason(
        &scenario.room,
        &receiver,
        &publisher,
        TestSourceKind::ReadableVideo,
        None,
    )
    .await;
    assert_no_route_change_event(&scenario.room, &receiver);
    drop(capture);
    assert_eq!(route_transition_counts(&scenario.room), transitions_before);
    assert_receiver_video_allocation(
        &scenario,
        &receiver,
        TestSourceKind::ReadableVideo,
        Bitrate::zero(),
        1,
        1,
        Bitrate::from_kbps(500),
    )
    .await;
}

/// Wiring: diagnostics resolve the layout role from the stored pin.
#[tokio::test]
async fn pinned_camera_layout_overrides_active_speaker_bias_for_that_receiver() {
    let scenario = SourcePolicyScenario::three_ready_users().await;
    scenario.publish_audio_and_camera_for_users(&[1, 3]).await;
    let third_audio_media_id = scenario.audio_media_id(3).await;

    scenario.mark_active_speaker(third_audio_media_id).await;
    scenario.refresh_policy().await;
    scenario
        .set_scalable_video_layout(2, 1, VideoLayoutIntent::Pinned)
        .await;

    assert_subscription_layout(
        &scenario.room,
        &UserId::Integer(2),
        TestSourceKind::ScalableVideo,
        DiagnosticsVideoLayoutRole::Pinned,
        DiagnosticsVideoRoutePriority::PinnedOrFeatured,
    )
    .await;
}

/// Wiring: a default layout intent clears a stored pin in diagnostics.
#[tokio::test]
async fn default_camera_layout_undoes_a_pin_for_that_receiver() {
    let scenario = SourcePolicyScenario::with_ready_users(&[1, 2, 3, 4]).await;
    scenario.publish_audio_and_camera_for_users(&[1, 3]).await;
    let third_audio_media_id = scenario.audio_media_id(3).await;
    scenario.mark_active_speaker(third_audio_media_id).await;
    scenario.refresh_policy().await;

    for publisher in [1, 3] {
        scenario
            .set_scalable_video_layout(2, publisher, VideoLayoutIntent::Pinned)
            .await;
        assert_eq!(
            diagnostics_subscription(&scenario, 2, publisher, TestSourceKind::ScalableVideo)
                .await
                .layout_role,
            Some(DiagnosticsVideoLayoutRole::Pinned)
        );
        scenario
            .set_scalable_video_layout(2, publisher, VideoLayoutIntent::Default)
            .await;
    }

    // Receiver 4 never selected a layout, so it shows the default outcome.
    for (publisher, expected_role) in [
        (1, DiagnosticsVideoLayoutRole::VisibleThumbnail),
        (3, DiagnosticsVideoLayoutRole::ActiveSpeaker),
    ] {
        for receiver in [2, 4] {
            assert_eq!(
                diagnostics_subscription(
                    &scenario,
                    receiver,
                    publisher,
                    TestSourceKind::ScalableVideo
                )
                .await
                .layout_role,
                Some(expected_role)
            );
        }
    }

    scenario
        .set_scalable_video_layout(2, 3, VideoLayoutIntent::Pinned)
        .await;
    assert_eq!(
        diagnostics_subscription(&scenario, 2, 3, TestSourceKind::ScalableVideo)
            .await
            .layout_role,
        Some(DiagnosticsVideoLayoutRole::Pinned)
    );
}

/// Wiring: a new layout intent updates the diagnostics role of readable video.
#[tokio::test]
async fn default_screen_layout_restores_readable_detail_after_hiding() {
    let scenario = SourcePolicyScenario::with_ready_users(&[1, 2]).await;
    publish_track(
        &scenario.room,
        &UserId::Integer(1),
        TestSourceKind::ReadableVideo,
        test_video_rtp_parameters(),
    )
    .await;

    for (layout, expected_role) in [
        (
            VideoLayoutIntent::Hidden,
            DiagnosticsVideoLayoutRole::Hidden,
        ),
        (
            VideoLayoutIntent::Default,
            DiagnosticsVideoLayoutRole::ReadableDetail,
        ),
    ] {
        scenario
            .subscribe(
                2,
                1,
                TestSubscriptionStates {
                    readable_video_layout: Some(layout),
                    ..TestSubscriptionStates::default()
                },
            )
            .await;
        assert_eq!(
            diagnostics_subscription(&scenario, 2, 1, TestSourceKind::ReadableVideo)
                .await
                .layout_role,
            Some(expected_role)
        );
    }
}

/// Wiring: an inactive subscription keeps its intent for a route published later.
#[tokio::test]
async fn default_layout_keeps_an_inactive_subscription_inactive_for_a_later_route() {
    let scenario = SourcePolicyScenario::with_ready_users(&[1, 2]).await;
    scenario
        .subscribe(
            2,
            1,
            TestSubscriptionStates {
                scalable_video: Some(false),
                scalable_video_layout: Some(VideoLayoutIntent::Pinned),
                ..TestSubscriptionStates::default()
            },
        )
        .await;
    scenario
        .set_scalable_video_layout(2, 1, VideoLayoutIntent::Default)
        .await;

    publish_simulcast_camera(&scenario.room, &UserId::Integer(1)).await;

    let subscription =
        diagnostics_subscription(&scenario, 2, 1, TestSourceKind::ScalableVideo).await;
    assert_eq!(subscription.state, DiagnosticsRouteState::Inactive);
    assert_eq!(
        subscription.layout_role,
        Some(DiagnosticsVideoLayoutRole::VisibleThumbnail)
    );
}

/// Wiring: diagnostics report the readable detail role and priority of a screen share.
#[tokio::test]
async fn screen_share_layout_uses_screen_specific_priority_in_diagnostics() {
    let (room, _, mut publisher_rx, mut subscriber_rx) = setup_two_ready_users().await;

    publish_track(
        &room,
        &UserId::Integer(1),
        TestSourceKind::ReadableVideo,
        test_video_rtp_parameters(),
    )
    .await;
    drain_outbound(&mut publisher_rx);
    drain_outbound(&mut subscriber_rx);

    assert_subscription_layout(
        &room,
        &UserId::Integer(2),
        TestSourceKind::ReadableVideo,
        DiagnosticsVideoLayoutRole::ReadableDetail,
        DiagnosticsVideoRoutePriority::ReadableDetail,
    )
    .await;
}

/// Wiring: a route replaced during the transport await rejects the stale allocation and
/// soft-pause commit.
#[tokio::test(flavor = "current_thread")]
async fn source_policy_replaced_route_does_not_commit_stale_selector_update() {
    let scenario = SourcePolicyScenario::with_ready_users_and_media_limits(
        &[1, 2, 3],
        RoomMediaLimits::try_new(4, 1).unwrap(),
    )
    .await;
    scenario.publish_audio_and_camera_for_users(&[1, 3]).await;
    let (tx, third_camera_source_id) = third_camera_policy_transaction(&scenario).await;
    let receiver = UserId::Integer(2);
    let bandwidth = bandwidth_for(&scenario, 2, 100).await;
    let pressure_tx = {
        let state = scenario.room.state.read().await;
        plan_policy(&state, &[], &bandwidth, scenario.policy_now.get()).unwrap()
    };
    let (replacement_tx, _replacement_rx) = test_sender();
    // The replaced session must outlive both transactions so its worker
    // accepts their controls and only the room commit can reject them.
    let replacement = scenario
        .room
        .test_api()
        .commit_join(
            receiver.clone(),
            None,
            UserPermissions::default(),
            replacement_tx,
        )
        .await
        .expect("replacement should commit");
    make_session_ready_with_transport(&scenario.room, &receiver).await;
    let replacement_selection = {
        let state = scenario.room.state.read().await;
        state
            .topology
            .source_allocation_for_test(&receiver, third_camera_source_id)
            .expect("replacement route should select the current publication")
    };
    let transitions_before = route_transition_counts(&scenario.room);
    let selection_updates_before =
        source_selection_update_count(&scenario.room, SourceSelectionKind::Encoding);
    let capture = log_capture::capture().await;
    tx.execute(&scenario.room).await;
    assert_no_route_change_event(&scenario.room, &receiver);
    drop(capture);
    assert_eq!(route_transition_counts(&scenario.room), transitions_before);
    assert_eq!(
        source_selection_update_count(&scenario.room, SourceSelectionKind::Encoding),
        selection_updates_before
    );
    let current_selection = {
        let state = scenario.room.state.read().await;
        state
            .topology
            .source_allocation_for_test(&receiver, third_camera_source_id)
    };
    assert_eq!(current_selection, Some(replacement_selection));
    pressure_tx.execute(&scenario.room).await;
    assert_eq!(soft_pause_deadline(&scenario, 2).await, None);
    replacement.execute_effects().await;
}

/// Wiring: a gate the transport rejects commits no allocation and no selection metric.
#[tokio::test(flavor = "current_thread")]
async fn source_policy_rejected_transport_gate_does_not_commit_selector_update() {
    let scenario = SourcePolicyScenario::with_ready_users_and_media_limits(
        &[1, 2, 3],
        RoomMediaLimits::try_new(4, 1).unwrap(),
    )
    .await;
    scenario.publish_audio_and_camera_for_users(&[1, 3]).await;
    let (tx, _) = third_camera_policy_transaction(&scenario).await;
    let receiver_connection_id = user_connection_id(&scenario.room, &UserId::Integer(2)).await;
    let receiver_session_key = scenario
        .room
        .transport_user_key(&UserId::Integer(2), receiver_connection_id)
        .await;

    scenario
        .adapter
        .teardown([TransportTeardown::close_session(receiver_session_key)])
        .await;
    let transitions_before = route_transition_counts(&scenario.room);
    let selection_updates_before =
        source_selection_update_count(&scenario.room, SourceSelectionKind::Encoding);
    let capture = log_capture::capture().await;
    tx.execute(&scenario.room).await;
    assert_no_route_change_event(&scenario.room, &UserId::Integer(2));
    drop(capture);
    assert_eq!(route_transition_counts(&scenario.room), transitions_before);
    assert_eq!(
        source_selection_update_count(&scenario.room, SourceSelectionKind::Encoding),
        selection_updates_before
    );

    assert_subscription_policy_pause_reason(
        &scenario.room,
        &UserId::Integer(2),
        &UserId::Integer(3),
        TestSourceKind::ScalableVideo,
        Some(DiagnosticsPolicyPauseReason::VideoDownloadLimit),
    )
    .await;
}

async fn third_camera_policy_transaction(
    scenario: &SourcePolicyScenario,
) -> (SourcePolicyTransaction, PublishedSourceId) {
    let third_audio_media_id = scenario.audio_media_id(3).await;
    assert_subscription_policy_pause_reason(
        &scenario.room,
        &UserId::Integer(2),
        &UserId::Integer(3),
        TestSourceKind::ScalableVideo,
        Some(DiagnosticsPolicyPauseReason::VideoDownloadLimit),
    )
    .await;
    scenario.mark_active_speaker(third_audio_media_id).await;
    let third_camera_source_id = scenario
        .room
        .test_api()
        .source_id_for_owner_stream(&UserId::Integer(3), TestSourceKind::ScalableVideo)
        .await
        .expect("third camera should have a source id before stale source policy work");
    let tx = source_policy_transaction_from_transport_snapshot(scenario).await;
    (tx, third_camera_source_id)
}

async fn source_policy_transaction_from_transport_snapshot(
    scenario: &SourcePolicyScenario,
) -> SourcePolicyTransaction {
    let active_speaker_sources = scenario
        .adapter
        .active_speaker_source_snapshot()
        .await
        .expect("active speaker snapshot should complete");
    let session_keys = {
        let state = scenario.room.state.read().await;
        state
            .transport_user_entries()
            .map(|(user_id, connection_id)| state.transport_user_key(user_id, connection_id))
            .collect::<Vec<_>>()
    };
    let receiver_bandwidth_snapshot = scenario.adapter.receiver_bandwidth_snapshot(&session_keys);
    let state = scenario.room.state.read().await;
    plan_policy(
        &state,
        &active_speaker_sources,
        &receiver_bandwidth_snapshot,
        scenario.policy_now.get(),
    )
    .expect("source policy transaction should contain work before execution")
}

async fn assert_featured(scenario: &SourcePolicyScenario, user_id: i64, expected: bool) {
    let info = scenario
        .room
        .test_api()
        .user_info_snapshot(&UserId::Integer(user_id))
        .await
        .expect("user should still be present")
        .1;
    assert_eq!(info.is_featured, Some(expected));
}

fn assert_camera_feature_fanout(rx: &mut UserOutboundReceiver, user: &UserId, expected: bool) {
    let info = drain_outbound(rx)
        .into_iter()
        .rev()
        .find_map(|message| match message {
            UserOutbound::Message(RoomEventMessage::UserInfoChanged(mut snapshot)) => {
                snapshot.remove(user)
            }
            UserOutbound::Message(_) | UserOutbound::RemoteTracks(_) | UserOutbound::Close(_) => {
                None
            }
        })
        .expect("user info fanout should contain the target user");
    assert_eq!(info.is_camera_on, Some(expected));
    assert_eq!(info.is_featured, Some(expected));
}

async fn reset_subscription_selection_to_open(
    room: &Room,
    consumer_user_id: &UserId,
    producer_user_id: &UserId,
    stream_type: TestSourceKind,
) {
    update_subscription_selection(
        room,
        consumer_user_id,
        producer_user_id,
        stream_type,
        |allocation| *allocation = RouteAllocation::default(),
    )
    .await;
}

async fn update_subscription_selection(
    room: &Room,
    consumer_user_id: &UserId,
    producer_user_id: &UserId,
    stream_type: TestSourceKind,
    update: impl FnOnce(&mut RouteAllocation),
) {
    let stream_id = stream_id_for_source(stream_type);
    let state = room.state.read().await;
    let route = state
        .topology
        .committed_consumer_routes()
        .find(|route| {
            route.key.receiver == *consumer_user_id
                && route.source.descriptor.owner().user_id() == producer_user_id
                && route.source.descriptor.stream_id() == &stream_id
        })
        .expect("test should have a live subscription route");
    let key = route.key.clone();
    let transport_route = route.route.clone();
    let source_id = route.source.descriptor.source_id();
    drop(state);

    let mut state = room.state.write().await;
    let updated =
        state
            .topology
            .update_consumer_allocation(&key, source_id, &transport_route, update);
    drop(state);
    assert!(updated);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RouteTransitionCounts {
    degraded: u64,
    paused: u64,
    resumed: u64,
}

fn keyframe_request_count(metrics: &RuntimeMetrics) -> u64 {
    let requests = metrics.worker_totals().keyframe_requests;
    requests[RtcKeyframeRequestOutcome::Forwarded] + requests[RtcKeyframeRequestOutcome::Absorbed]
}

fn route_transition_counts(room: &Room) -> RouteTransitionCounts {
    let outcomes = &room.metrics.room().budget_solver_outcomes;
    RouteTransitionCounts {
        degraded: outcomes[BudgetSolverOutcome::Degraded].get(),
        paused: outcomes[BudgetSolverOutcome::Paused].get(),
        resumed: outcomes[BudgetSolverOutcome::Resumed].get(),
    }
}

fn source_selection_update_count(room: &Room, selector: SourceSelectionKind) -> u64 {
    room.metrics.room().source_selection_updates[selector].get()
}

fn assert_no_route_change_event(room: &Room, receiver: &UserId) {
    log_capture::assert_no_event(
        telemetry_event::SOURCE_POLICY_ROUTE_CHANGED,
        &[
            ("room_id", json!(room.uuid())),
            ("user_id", json!(receiver.path_segment())),
        ],
    );
}

async fn assert_receiver_video_allocation(
    scenario: &SourcePolicyScenario,
    receiver: &UserId,
    stream_type: TestSourceKind,
    video_budget: Bitrate,
    subscription_count: usize,
    active_route_count: usize,
    selected_video_bitrate: Bitrate,
) {
    let (users, _) = diagnostics_room_views(&scenario.room).await;
    let stream_id = stream_id_for_source(stream_type);
    let subscriptions = users
        .iter()
        .find(|user| &user.user_id == receiver)
        .expect("diagnostics should include the receiver")
        .subscriptions
        .iter()
        .filter(|subscription| subscription.stream_id == stream_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(subscriptions.len(), subscription_count);
    for subscription in subscriptions {
        assert_eq!(
            subscription
                .selection
                .latest_receiver_bandwidth_estimate_bps,
            Some(video_budget.as_bps())
        );
        assert_eq!(
            subscription.selection.selected_video_budget_bps,
            Some(video_budget.as_bps())
        );
        assert_eq!(
            subscription.selection.active_video_route_count,
            active_route_count
        );
        assert_eq!(
            subscription.selection.selected_video_bitrate_bps,
            selected_video_bitrate.as_bps()
        );
    }
}

struct ExpectedRouteChange<'a> {
    outcome: &'a str,
    reason: Option<&'a str>,
    receiver_bandwidth: Bitrate,
    video_budget: Bitrate,
    active_route_count: usize,
    selected_video_bitrate: Bitrate,
    selected_estimated_bitrate: Bitrate,
}

async fn assert_route_change_event(
    scenario: &SourcePolicyScenario,
    receiver: &UserId,
    publisher: &UserId,
    session_key: &TransportSessionKey,
    source_media_id: TransportMediaId,
    expected: ExpectedRouteChange<'_>,
) {
    let (users, _) = diagnostics_room_views(&scenario.room).await;
    let stream_id = stream_id_for_source(TestSourceKind::ScalableVideo);
    let subscription = users
        .iter()
        .find(|user| &user.user_id == receiver)
        .and_then(|user| {
            user.subscriptions.iter().find(|subscription| {
                subscription.producer_user_id == *publisher
                    && subscription.stream_id == stream_id.as_str()
            })
        })
        .expect("diagnostics should include the subscription");
    let selection = &subscription.selection;
    let receiver_id = receiver.path_segment();
    let consumer_media_id = subscription
        .consumer_transport_media_id
        .expect("committed subscription should have a transport media id");
    let encoding_id = selection
        .selected_encoding_id
        .expect("scalable route should select an encoding");
    let mut fields = vec![
        ("transport_media_id", json!(consumer_media_id)),
        ("producer_user_id", json!(publisher.path_segment())),
        ("source_transport_media_id", json!(source_media_id.as_u64())),
        ("stream_id", json!(stream_id)),
        ("outcome", json!(expected.outcome)),
        (
            "latest_receiver_bandwidth_estimate_bps",
            json!(expected.receiver_bandwidth.as_bps()),
        ),
        (
            "selected_video_budget_bps",
            json!(expected.video_budget.as_bps()),
        ),
        (
            "planned_active_video_route_count",
            json!(expected.active_route_count),
        ),
        (
            "planned_selected_video_bitrate_bps",
            json!(expected.selected_video_bitrate.as_bps()),
        ),
        ("selector", json!("encoding")),
        ("selected_encoding_id", json!(encoding_id)),
        (
            "selected_estimated_bitrate_bps",
            json!(expected.selected_estimated_bitrate.as_bps()),
        ),
    ];
    if let Some(reason) = expected.reason {
        fields.push(("reason", json!(reason)));
    }
    log_capture::assert_user_exact(
        telemetry_event::SOURCE_POLICY_ROUTE_CHANGED,
        scenario.room.uuid(),
        receiver_id.as_ref(),
        session_key.connection_id().as_u64(),
        session_key.media_worker_id().as_usize(),
        &fields,
    );
}

async fn policy_at(
    scenario: &SourcePolicyScenario,
    speakers: &[ActiveSpeakerSource],
    bandwidth: &ReceiverBandwidthSnapshot,
    now: Instant,
) {
    let tx = {
        let state = scenario.room.state.read().await;
        SourcePolicyTransaction::plan(
            &state,
            speakers,
            bandwidth,
            &TransportBitrateSnapshot::default(),
            now,
        )
    };
    if let Some(tx) = tx {
        tx.execute(&scenario.room).await;
    }
}

async fn diagnostics_subscription(
    scenario: &SourcePolicyScenario,
    receiver: i64,
    publisher: i64,
    stream_type: TestSourceKind,
) -> DiagnosticsSubscription {
    let (users, _) = diagnostics_room_views(&scenario.room).await;
    users
        .into_iter()
        .find(|view| view.user_id == UserId::Integer(receiver))
        .and_then(|view| {
            view.subscriptions.into_iter().find(|subscription| {
                subscription.producer_user_id == UserId::Integer(publisher)
                    && subscription.stream_id == stream_id_for_source(stream_type).to_string()
            })
        })
        .expect("diagnostics should include the receiver subscription")
}

async fn bandwidth_for(
    scenario: &SourcePolicyScenario,
    receiver: i64,
    kbps: u64,
) -> ReceiverBandwidthSnapshot {
    let receiver = UserId::Integer(receiver);
    let connection = user_connection_id(&scenario.room, &receiver).await;
    ReceiverBandwidthSnapshot {
        per_session: vec![(
            scenario
                .room
                .transport_user_key(&receiver, connection)
                .await,
            Bitrate::from_kbps(kbps),
        )],
    }
}

async fn soft_pause_deadline(scenario: &SourcePolicyScenario, receiver: i64) -> Option<Instant> {
    scenario
        .room
        .state
        .read()
        .await
        .users
        .get(&UserId::Integer(receiver))
        .and_then(|user| user.allocation.soft_pause_deadline())
}

/// Wiring: diagnostics project the committed upgrade hold of a consumer and
/// the soft-pause deadline of its receiver.
#[tokio::test]
async fn diagnostics_report_director_holds() {
    let scenario = SourcePolicyScenario::three_ready_users().await;
    publish_three_layer_camera(&scenario.room, &UserId::Integer(1)).await;
    scenario.subscribe_scalable_video(3, 1, false).await;
    scenario
        .set_scalable_video_layout(2, 1, VideoLayoutIntent::Pinned)
        .await;
    let receiver = UserId::Integer(2);
    let now = scenario.policy_now.get().max(Instant::now());
    policy_at(&scenario, &[], &bandwidth_for(&scenario, 2, 150).await, now).await;
    assert_scalable_video_rid_for_publishers(&scenario, &receiver, [1], "lo").await;
    policy_at(&scenario, &[], &bandwidth_for(&scenario, 2, 450).await, now).await;
    scenario
        .room
        .state
        .write()
        .await
        .users
        .get_mut(&receiver)
        .unwrap()
        .allocation
        .set_soft_pause_deadline_for_test(Some(Instant::now() + Duration::from_millis(750)));
    let (views, _) = diagnostics_room_views(&scenario.room).await;
    let receiver_view = views.iter().find(|view| view.user_id == receiver).unwrap();
    let transport = serde_json::to_value(&receiver_view.transport).unwrap();
    assert!(
        transport["videoSoftPauseRemainingMs"]
            .as_u64()
            .is_some_and(|remaining| remaining > 0 && remaining <= 750)
    );
    let camera = receiver_view
        .subscriptions
        .iter()
        .find(|subscription| {
            subscription.producer_user_id == UserId::Integer(1)
                && subscription.stream_id
                    == stream_id_for_source(TestSourceKind::ScalableVideo).as_str()
        })
        .unwrap();
    let serialized = serde_json::to_value(&camera.selection).unwrap();
    let pending = &serialized["pendingUpgrade"];
    assert_eq!(pending["selector"], "encoding");
    assert_eq!(
        pending["encodingId"],
        route_upgrade(&scenario, 1)
            .await
            .unwrap()
            .selector()
            .selected_encoding()
            .unwrap()
            .as_u64()
    );
    assert!(
        pending["remainingMs"]
            .as_u64()
            .is_some_and(|remaining| remaining > 0 && remaining <= 750)
    );
}

/// Wiring: a rejected control withholds only its own receiver's new deadline.
#[tokio::test]
async fn rejected_receiver_controls_do_not_block_another_receivers_deadline() {
    let scenario = SourcePolicyScenario::three_ready_users().await;
    publish_three_layer_camera(&scenario.room, &UserId::Integer(1)).await;
    // Both routes must start high so pressure requires transport selector controls.
    let mut initial_bandwidth = bandwidth_for(&scenario, 2, 10_000).await;
    initial_bandwidth
        .per_session
        .extend(bandwidth_for(&scenario, 3, 10_000).await.per_session);
    apply_policy_turns(&scenario, &initial_bandwidth, 2).await;
    let mut bandwidth = bandwidth_for(&scenario, 2, 100).await;
    bandwidth
        .per_session
        .extend(bandwidth_for(&scenario, 3, 100).await.per_session);
    let now = scenario.policy_now.get().max(Instant::now());
    let tx = {
        let state = scenario.room.state.read().await;
        SourcePolicyTransaction::plan(
            &state,
            &[],
            &bandwidth,
            &TransportBitrateSnapshot::default(),
            now,
        )
        .unwrap()
    };
    remove_consumer_transport(&scenario, 1).await;
    tx.execute(&scenario.room).await;
    assert_eq!(soft_pause_deadline(&scenario, 2).await, None);
    assert_eq!(
        soft_pause_deadline(&scenario, 3).await,
        Some(now + Duration::from_millis(750))
    );
}

async fn route_upgrade(scenario: &SourcePolicyScenario, publisher: i64) -> Option<PendingUpgrade> {
    scenario
        .room
        .state
        .read()
        .await
        .topology
        .committed_consumer_routes_for_user(&UserId::Integer(2))
        .find(|route| {
            route.key.publisher == UserId::Integer(publisher)
                && route.source.descriptor.media_kind() == MediaKind::Video
        })
        .and_then(|route| route.pending_upgrade)
}

async fn remove_consumer_transport(scenario: &SourcePolicyScenario, publisher: i64) {
    let route = {
        let state = scenario.room.state.read().await;
        state
            .topology
            .committed_consumer_routes_for_user(&UserId::Integer(2))
            .find(|route| {
                route.key.publisher == UserId::Integer(publisher)
                    && route.source.descriptor.media_kind() == MediaKind::Video
            })
            .unwrap()
            .route
            .clone()
    };
    scenario
        .adapter
        .teardown([TransportTeardown::remove_media(
            route.consumer_session_key().clone(),
            route.consumer_transport_media_id(),
        )])
        .await;
}

/// Wiring: commit clears an interrupted hold even when its control rejects and keeps a due hold
/// unscheduled.
#[tokio::test]
async fn rejected_controls_cancel_interrupted_upgrades_but_preserve_due_eligibility() {
    for interrupt in [false, true] {
        let scenario = SourcePolicyScenario::three_ready_users().await;
        publish_three_layer_camera(&scenario.room, &UserId::Integer(1)).await;
        scenario.subscribe_scalable_video(3, 1, false).await;
        scenario
            .set_scalable_video_layout(2, 1, VideoLayoutIntent::Pinned)
            .await;
        scenario.refresh_policy_until_upgrades_settle().await;
        let now = scenario.policy_now.get().max(Instant::now());
        policy_at(&scenario, &[], &bandwidth_for(&scenario, 2, 450).await, now).await;
        let high = bandwidth_for(&scenario, 2, 900).await;
        policy_at(&scenario, &[], &high, now).await;
        assert_eq!(
            route_upgrade(&scenario, 1).await.unwrap().deadline(),
            now + Duration::from_millis(750)
        );
        let bandwidth = if interrupt {
            bandwidth_for(&scenario, 2, 150).await
        } else {
            high.clone()
        };
        let tx = {
            let state = scenario.room.state.read().await;
            SourcePolicyTransaction::plan(
                &state,
                &[],
                &bandwidth,
                &TransportBitrateSnapshot::default(),
                now + Duration::from_millis(if interrupt { 500 } else { 750 }),
            )
            .unwrap()
        };
        remove_consumer_transport(&scenario, 1).await;
        let subscription = scenario.adapter.source_policy_subscription();
        let _ = subscription.take_pending_updates();
        tx.execute(&scenario.room).await;
        if interrupt {
            assert!(route_upgrade(&scenario, 1).await.is_none());
            policy_at(&scenario, &[], &high, now + Duration::from_millis(800)).await;
            assert_eq!(
                route_upgrade(&scenario, 1).await.unwrap().deadline(),
                now + Duration::from_millis(1550)
            );
        } else {
            assert_eq!(
                route_upgrade(&scenario, 1).await.unwrap().deadline(),
                now + Duration::from_millis(750)
            );
            assert!(subscription.take_pending_updates().is_empty());
            assert!(
                timeout(Duration::from_millis(1), subscription.wait_for_update())
                    .await
                    .is_err()
            );
        }
    }
}

/// Wiring: commit clears the hold a plan interrupted when a sibling pause rejects.
#[tokio::test]
async fn a_rejected_sibling_pause_cannot_extend_upgrade_eligibility() {
    let tuning = VideoAdaptationTuning::try_new(
        3,
        2,
        Duration::from_millis(250),
        Duration::from_millis(750),
        0,
        Bitrate::zero(),
    )
    .unwrap();
    let scenario = SourcePolicyScenario::with_ready_users_and_tuning(&[1, 2, 3], tuning).await;
    for publisher in [1, 3] {
        // One legacy ladder keeps aggregate pressure while its pinned route
        // upgrades. Two intermediate rungs would fit and cancel the pause.
        if publisher == 1 {
            publish_simulcast_camera(&scenario.room, &UserId::Integer(publisher)).await;
        } else {
            publish_three_layer_camera(&scenario.room, &UserId::Integer(publisher)).await;
        }
        scenario
            .set_scalable_video_layout(2, publisher, VideoLayoutIntent::Pinned)
            .await;
    }
    scenario.refresh_policy_until_upgrades_settle().await;
    let now = scenario.policy_now.get().max(Instant::now());
    let low = bandwidth_for(&scenario, 2, 450).await;
    policy_at(&scenario, &[], &low, now).await;
    policy_at(&scenario, &[], &bandwidth_for(&scenario, 2, 900).await, now).await;
    assert!(route_upgrade(&scenario, 1).await.is_some());
    let tx = {
        let state = scenario.room.state.read().await;
        SourcePolicyTransaction::plan(
            &state,
            &[],
            &low,
            &TransportBitrateSnapshot::default(),
            now + Duration::from_millis(500),
        )
        .unwrap()
    };
    remove_consumer_transport(&scenario, 3).await;
    tx.execute(&scenario.room).await;
    assert!(route_upgrade(&scenario, 1).await.is_none());
}

/// Wiring: Room clears an upgrade hold when its source or subscription deactivates, and the next
/// turn commits the receiver without its soft-pause deadline.
#[tokio::test]
async fn inactive_sources_and_subscriptions_cancel_route_and_receiver_holds() {
    for source_inactive in [false, true] {
        let scenario = SourcePolicyScenario::with_ready_users(&[1, 2]).await;
        publish_three_layer_camera(&scenario.room, &UserId::Integer(1)).await;
        let now = scenario.policy_now.get().max(Instant::now());
        policy_at(&scenario, &[], &bandwidth_for(&scenario, 2, 500).await, now).await;
        policy_at(
            &scenario,
            &[],
            &bandwidth_for(&scenario, 2, 1000).await,
            now,
        )
        .await;
        assert!(route_upgrade(&scenario, 1).await.is_some());
        {
            let mut state = scenario.room.state.write().await;
            if source_inactive {
                let source = state
                    .topology
                    .committed_consumer_routes_for_user(&UserId::Integer(2))
                    .next()
                    .unwrap()
                    .source;
                let id = source.descriptor.source_id();
                let connection = source.transport.session_key().connection_id();
                assert!(
                    state
                        .topology
                        .set_published_source_activity(id, connection, false)
                        .is_some()
                );
            } else {
                let key = SubscriptionKey::new(
                    &UserId::Integer(2),
                    &UserId::Integer(1),
                    &stream_id_for_source(TestSourceKind::ScalableVideo),
                );
                let receiver_connection_id = state.user_connection_id(&UserId::Integer(2)).unwrap();
                state.topology.apply_subscription_intent(
                    &key,
                    receiver_connection_id,
                    SourceSubscriptionIntent::new(Some(false), None),
                    false,
                    true,
                );
            }
            state
                .users
                .get_mut(&UserId::Integer(2))
                .unwrap()
                .allocation
                .set_soft_pause_deadline_for_test(Some(now + Duration::from_millis(750)));
        }
        assert!(route_upgrade(&scenario, 1).await.is_none());
        policy_at(&scenario, &[], &ReceiverBandwidthSnapshot::default(), now).await;
        assert_eq!(soft_pause_deadline(&scenario, 2).await, None);
    }
}

/// Wiring: a rejected audio control still schedules the retained video deadline.
#[tokio::test]
async fn rejected_audio_control_preserves_committed_future_video_deadlines() {
    for pressure in [false, true] {
        let scenario = SourcePolicyScenario::with_ready_users(&[1, 2]).await;
        scenario.publish_audio_and_camera(1).await;
        pause();
        let now = TokioInstant::now().into_std();
        policy_at(&scenario, &[], &bandwidth_for(&scenario, 2, 200).await, now).await;
        let bandwidth = bandwidth_for(&scenario, 2, if pressure { 100 } else { 900 }).await;
        policy_at(&scenario, &[], &bandwidth, now).await;
        let deadline = if pressure {
            soft_pause_deadline(&scenario, 2).await.unwrap()
        } else {
            route_upgrade(&scenario, 1).await.unwrap().deadline()
        };
        assert_eq!(deadline, now + Duration::from_millis(750));
        let audio_route = {
            let mut state = scenario.room.state.write().await;
            let receiver = UserId::Integer(2);
            let connection = state.user_connection_id(&receiver).unwrap();
            assert!(
                state
                    .apply_presence_update(
                        &receiver,
                        connection,
                        &UserInfo {
                            is_deaf: Some(true),
                            ..UserInfo::default()
                        }
                    )
                    .is_some()
            );
            let route = state
                .topology
                .committed_consumer_routes_for_user(&UserId::Integer(2))
                .find(|route| route.source.descriptor.media_kind() == MediaKind::Audio)
                .unwrap()
                .route
                .clone();
            drop(state);
            route
        };
        advance(Duration::from_millis(400)).await;
        let tx = {
            let state = scenario.room.state.read().await;
            SourcePolicyTransaction::plan(
                &state,
                &[],
                &bandwidth,
                &TransportBitrateSnapshot::default(),
                now + Duration::from_millis(400),
            )
            .unwrap()
        };
        scenario
            .adapter
            .teardown([TransportTeardown::remove_media(
                audio_route.consumer_session_key().clone(),
                audio_route.consumer_transport_media_id(),
            )])
            .await;
        let subscription = scenario.adapter.source_policy_subscription();
        let _ = subscription.take_pending_updates();
        tx.execute(&scenario.room).await;
        advance(Duration::from_millis(349)).await;
        assert!(subscription.take_pending_updates().is_empty());
        advance(Duration::from_millis(1)).await;
        assert_eq!(
            subscription.take_pending_updates(),
            BTreeSet::from([scenario.room.instance_id()])
        );
        assert!(subscription.take_pending_updates().is_empty());
        resume();
    }
}
