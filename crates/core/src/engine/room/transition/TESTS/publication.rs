#![allow(
    clippy::expect_used,
    clippy::panic,
    reason = "transition tests fail loudly when fixed room setup is invalid"
)]

use std::{
    net::Ipv4Addr,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
};

use o_sfu_model::{UserId, UserPermissions};
use o_sfu_router::{
    rtp::MediaCapabilities, test_support::rtp_samples::sample_simulcast_video_rtp_parameters,
};
use o_sfu_telemetry::metrics::RuntimeMetrics;
use o_sfu_transport::{
    AppliedSessionAnswer, MediaTransport, TransportMediaId,
    test_support::{test_media_transport, test_rtc_port_range},
};

use super::{PublishStageOutcome, StagedPublish};
use crate::{
    ConnectionId,
    engine::{
        room::{Room, RoomConfig, RoomManager, UserOutboundSender},
        source_model::test_support::{
            TestSourceKind, source_publish_intent_for_source, stream_id_for_source,
        },
    },
};

/// Join placement samples live worker delays, so a single worker keeps every
/// session on the worker that `pause_first_worker` pauses.
fn media_transport() -> MediaTransport {
    test_media_transport(1, test_rtc_port_range())
        .expect("test media transport config should be valid")
}

fn test_sender() -> UserOutboundSender {
    UserOutboundSender::channel(1024, Arc::new(RuntimeMetrics::default())).0
}

async fn join_user(room: &Arc<Room>, user_id: &UserId) -> ConnectionId {
    room.test_api()
        .join_user(
            user_id.clone(),
            None,
            UserPermissions::default(),
            test_sender(),
        )
        .await
        .expect("test user should join")
}

async fn prepare_publish_session(room: &Arc<Room>, user_id: &UserId) -> ConnectionId {
    let connection_id = join_user(room, user_id).await;
    let session_key = room.transport_user_key(user_id, connection_id).await;
    room.media_transport
        .create_initial_session_offer("test-room", &session_key, true)
        .await
        .expect("test session should create an initial offer");
    assert_eq!(
        room.apply_session_negotiated(user_id, connection_id, MediaCapabilities::default(), &[])
            .await,
        Some(())
    );
    connection_id
}

async fn staged_room() -> (Arc<Room>, MediaTransport, UserId, ConnectionId) {
    let media_transport = media_transport();
    let manager = RoomManager::for_test(media_transport.clone());
    let room = manager
        .serve_room(
            "issuer-transition-publication",
            b"room".to_vec().into(),
            &RoomConfig::default(),
            Ipv4Addr::LOCALHOST.into(),
        )
        .await
        .expect("test room should be served");
    let user_id = UserId::Integer(1);
    let connection_id = prepare_publish_session(&room, &user_id).await;
    assert_eq!(
        room.stage_negotiated_publish(
            &user_id,
            connection_id,
            &source_publish_intent_for_source(TestSourceKind::ScalableVideo,)
        )
        .await
        .expect("stage publish should not fail"),
        PublishStageOutcome::Staged
    );
    (room, media_transport, user_id, connection_id)
}

async fn staged_media_id(
    room: &Room,
    user_id: &UserId,
    connection_id: ConnectionId,
) -> TransportMediaId {
    room.staged_media_id(user_id, connection_id, TestSourceKind::ScalableVideo)
        .await
        .expect("test publish should be staged")
}

#[tokio::test]
#[should_panic(expected = "unfinished lifecycle obligation: staged publication")]
async fn dropping_staged_publish_diagnoses_unreleased_reservation() {
    let (room, _media_transport, user_id, connection_id) = staged_room().await;
    let staged = take_staged_publish(&room, &user_id, connection_id).await;
    drop(staged);
}

async fn take_staged_publish(
    room: &Room,
    user_id: &UserId,
    connection_id: ConnectionId,
) -> StagedPublish {
    room.state
        .write()
        .await
        .staged_publishes
        .take(
            user_id,
            connection_id,
            &stream_id_for_source(TestSourceKind::ScalableVideo),
        )
        .expect("test publish should be staged")
}

#[tokio::test]
#[should_panic(expected = "unfinished lifecycle obligation: staged publication")]
async fn dropping_unpolled_publish_teardown_diagnoses_unfinished_cleanup() {
    let (room, media_transport, user_id, connection_id) = staged_room().await;
    let staged = take_staged_publish(&room, &user_id, connection_id).await;
    let teardown = media_transport.teardown([staged.release_into_teardown()]);
    // Creating an execution future cannot acknowledge cleanup before its first poll.
    drop(teardown);
}

#[tokio::test]
async fn unfinished_publish_teardown_preserves_original_panic() {
    let (room, _media_transport, user_id, connection_id) = staged_room().await;
    let staged = take_staged_publish(&room, &user_id, connection_id).await;
    let teardown = staged.release_into_teardown();
    let panic = catch_unwind(AssertUnwindSafe(move || {
        let _pending_teardown = teardown;
        panic!("publication unwind sentinel");
    }))
    .expect_err("the original panic should escape unfinished cleanup");
    assert_eq!(
        panic.downcast_ref::<&str>(),
        Some(&"publication unwind sentinel")
    );
}

#[tokio::test]
async fn cancelled_staged_rollback_diagnoses_unacknowledged_teardown() {
    let (room, media_transport, user_id, connection_id) = staged_room().await;
    let transport_media_id = staged_media_id(&room, &user_id, connection_id).await;
    let session_key = room.transport_user_key(&user_id, connection_id).await;
    assert!(
        media_transport
            .test_api()
            .transport_media_mid(&session_key, transport_media_id)
            .await
            .expect("MID observation must complete")
            .is_some()
    );
    let release_worker = media_transport
        .test_api()
        .pause_first_worker()
        .await
        .expect("the publication worker should pause");
    let stream_id = stream_id_for_source(TestSourceKind::ScalableVideo);
    let mut rollback = Box::pin(room.rollback_staged_publish(&user_id, connection_id, &stream_id));
    assert!(futures_util::poll!(rollback.as_mut()).is_pending());
    assert_eq!(room.staged_count(&user_id, connection_id).await, 0);
    assert!(
        media_transport
            .worker_pressure_snapshots()
            .iter()
            .any(|worker| worker.command_backlog_depth > 0),
        "rollback should queue cleanup behind the paused worker"
    );
    // Queued cleanup remains pending until the worker acknowledges its completion.
    let cancellation = catch_unwind(AssertUnwindSafe(|| drop(rollback)));
    release_worker
        .send(())
        .expect("the publication worker should resume");
    let panic = cancellation.expect_err("cancelled cleanup should diagnose its pending obligation");
    assert!(panic.downcast_ref::<String>().is_some_and(|message| {
        message.contains("unfinished lifecycle obligation: staged publication")
    }));
    assert!(
        media_transport
            .test_api()
            .transport_media_mid(&session_key, transport_media_id)
            .await
            .expect("queued cleanup should precede MID observation")
            .is_none()
    );
}

#[tokio::test]
async fn staged_publish_is_not_visible_in_room_graph_before_answer() {
    let (room, media_transport, user_id, connection_id) = staged_room().await;
    let transport_media_id = staged_media_id(&room, &user_id, connection_id).await;
    let session_key = room.transport_user_key(&user_id, connection_id).await;

    assert_eq!(room.test_api().producer_count().await, 0);
    assert!(
        room.has_staged_publish(
            &user_id,
            connection_id,
            &stream_id_for_source(TestSourceKind::ScalableVideo)
        )
        .await
    );
    assert!(
        media_transport
            .test_api()
            .transport_media_mid(&session_key, transport_media_id)
            .await
            .expect("MID observation must complete")
            .is_some()
    );
    assert!(
        room.rollback_staged_publish(
            &user_id,
            connection_id,
            &stream_id_for_source(TestSourceKind::ScalableVideo)
        )
        .await
    );
}

#[tokio::test]
async fn missing_answered_producer_parameters_release_reserved_publish() {
    let (room, media_transport, user_id, connection_id) = staged_room().await;
    let transport_media_id = staged_media_id(&room, &user_id, connection_id).await;
    let session_key = room.transport_user_key(&user_id, connection_id).await;

    room.commit_staged_publishes(&user_id, connection_id, &AppliedSessionAnswer::default())
        .await;

    assert_eq!(room.test_api().producer_count().await, 0);
    assert_eq!(room.staged_count(&user_id, connection_id).await, 0);
    assert!(
        media_transport
            .test_api()
            .transport_media_mid(&session_key, transport_media_id)
            .await
            .expect("MID observation must complete")
            .is_none()
    );
}

#[tokio::test]
async fn stale_connection_commit_rejects_and_releases_reserved_publish() {
    for cancel_cleanup in [false, true] {
        let (room, media_transport, user_id, stale_connection_id) = staged_room().await;
        let transport_media_id = staged_media_id(&room, &user_id, stale_connection_id).await;
        let session_key = room.transport_user_key(&user_id, stale_connection_id).await;
        // Reconnect drains staged publishes, so retain the reservation to exercise commit rejection.
        let staged = take_staged_publish(&room, &user_id, stale_connection_id).await;
        // The stale session and its reserved media last until the reconnect effects run.
        let reconnect = room
            .test_api()
            .commit_join(
                user_id.clone(),
                None,
                UserPermissions::default(),
                test_sender(),
            )
            .await
            .expect("reconnect should commit");
        assert!(
            media_transport
                .test_api()
                .transport_media_mid(&session_key, transport_media_id)
                .await
                .expect("reserved media should remain until commit rejection cleanup")
                .is_some()
        );
        let mut commit = Box::pin(
            staged.commit_with_parameters(&room, sample_simulcast_video_rtp_parameters(None)),
        );
        if cancel_cleanup {
            let release_worker = media_transport
                .test_api()
                .pause_first_worker()
                .await
                .expect("the publication worker should pause");
            assert!(futures_util::poll!(commit.as_mut()).is_pending());
            assert_eq!(room.test_api().producer_count().await, 0);
            assert!(
                media_transport
                    .worker_pressure_snapshots()
                    .iter()
                    .any(|worker| worker.command_backlog_depth > 0),
                "rejected commit should queue cleanup behind the paused worker"
            );
            let cancellation = catch_unwind(AssertUnwindSafe(|| drop(commit)));
            release_worker
                .send(())
                .expect("the publication worker should resume");
            let panic = cancellation
                .expect_err("cancelled rejection cleanup should preserve its pending obligation");
            assert_eq!(
                panic.downcast_ref::<String>().map(String::as_str),
                Some("unfinished lifecycle obligation: staged publication")
            );
        } else {
            assert_eq!(commit.await, None);
        }
        assert_eq!(room.test_api().producer_count().await, 0);
        assert!(
            media_transport
                .test_api()
                .transport_media_mid(&session_key, transport_media_id)
                .await
                .expect("rejection cleanup should precede MID observation")
                .is_none()
        );
        reconnect.execute_effects().await;
    }
}

#[tokio::test]
async fn rollback_before_answer_consumes_reserved_publish_once() {
    let (room, media_transport, user_id, connection_id) = staged_room().await;
    let transport_media_id = staged_media_id(&room, &user_id, connection_id).await;
    let session_key = room.transport_user_key(&user_id, connection_id).await;

    assert!(
        room.rollback_staged_publish(
            &user_id,
            connection_id,
            &stream_id_for_source(TestSourceKind::ScalableVideo)
        )
        .await
    );

    assert!(
        !room
            .rollback_staged_publish(
                &user_id,
                connection_id,
                &stream_id_for_source(TestSourceKind::ScalableVideo)
            )
            .await
    );
    assert!(
        media_transport
            .test_api()
            .transport_media_mid(&session_key, transport_media_id)
            .await
            .expect("MID observation must complete")
            .is_none()
    );
}
