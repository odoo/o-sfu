use std::{
    error::Error,
    io,
    net::Ipv4Addr,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
};

use o_sfu_model::{UserId, UserPermissions};
use o_sfu_router::{
    MediaKind,
    rtp::{MediaStream, StreamBinding},
    test_support::rtp_samples::{sample_client_rtp_capabilities, sample_video_rtp_parameters},
};
use o_sfu_telemetry::{
    metrics::{RtcKeyframeRequestOutcome, RuntimeMetrics},
    schema::event as telemetry_event,
};
use o_sfu_transport::{
    ConsumerActivity, MediaTransport, ProducerActivity, SourceActivityRevision,
    SourceActivityUpdate, TransportAdapterError, TransportMediaId, TransportSessionKey,
    test_support::{
        self as transport_test, DebugRouteEntry,
        log_capture::{assert_user_exact, capture},
    },
};
use serde_json::Value;

use super::{
    super::batch::{PublicationEffects, RoomEffects},
    *,
};
use crate::{
    ConnectionId, MediaWorkerId, RoomInstanceId,
    engine::{
        room::{
            RoomConfig, RoomManager, UserOutboundSender,
            media_graph::{
                ProducerActivityCommit, ReceiverRouteCommit, ReceiverRouteWork, SubscriptionKey,
            },
        },
        source_model::{
            PolicyPauseReason, PublishedSourceId, SourceSyncPolicy, UserStreamId,
            test_support::TestSourceKind,
        },
    },
};

#[test]
fn empty_room_transport_plans_need_no_execution() {
    let mut plan = RoomTransportPlan::from_teardown([]);
    plan.extend(RoomTransportPlan::default());
    plan.extend_teardown([]);
    drop(plan);
}

#[test]
#[should_panic(expected = "unfinished lifecycle obligation: room transport plan")]
fn dropping_teardown_plan_diagnoses_room_transport_plan() {
    let plan = RoomTransportPlan::from_teardown([TransportTeardown::close_session(session_key(
        1,
        UserId::Integer(1),
    ))]);
    assert_eq!(plan.teardown().len(), 1);
    drop(plan);
}

#[test]
fn merged_room_transport_plans_keep_one_guard() -> Result<(), Box<dyn Error>> {
    for receiver_has_work in [false, true] {
        let mut receiver = if receiver_has_work {
            RoomTransportPlan::from_teardown([TransportTeardown::close_session(session_key(
                1,
                UserId::Integer(1),
            ))])
        } else {
            RoomTransportPlan::default()
        };
        receiver.extend(RoomTransportPlan::from_teardown([
            TransportTeardown::close_session(session_key(2, UserId::Integer(2))),
        ]));
        assert_eq!(
            receiver.teardown().len(),
            1 + usize::from(receiver_has_work)
        );
        let panic = catch_unwind(AssertUnwindSafe(|| drop(receiver)))
            .err()
            .ok_or_else(|| io::Error::other("merged plan must remain guarded"))?;
        assert!(panic.downcast_ref::<String>().is_some_and(|message| {
            message == "unfinished lifecycle obligation: room transport plan"
        }));
    }
    Ok(())
}

#[tokio::test]
async fn cancelled_producer_activity_batch_diagnoses_unfinished_room_effects()
-> Result<(), Box<dyn Error>> {
    let fixture = RouteFixture::new().await?;
    let effects = producer_activity_batch(fixture.route.source().clone());
    let policy_guard = fixture.room.lock_source_policy().await;
    let release_worker = fixture
        .media_transport
        .test_api()
        .pause_first_worker()
        .await
        .ok_or_else(|| io::Error::other("the activity worker should pause"))?;
    let mut execution = Box::pin(effects.execute(&policy_guard));
    assert!(futures_util::poll!(execution.as_mut()).is_pending());
    assert!(
        fixture
            .media_transport
            .worker_pressure_snapshots()
            .iter()
            .any(|worker| worker.command_backlog_depth > 0),
        "activity should queue behind the paused worker"
    );
    let cancellation = catch_unwind(AssertUnwindSafe(|| drop(execution)));
    drop(policy_guard);
    release_worker.send(()).map_err(io::Error::other)?;
    let panic = cancellation
        .err()
        .ok_or_else(|| io::Error::other("cancelled activity should diagnose unfinished work"))?;
    assert!(
        panic
            .downcast_ref::<String>()
            .is_some_and(|message| message == "unfinished lifecycle obligation: room effects")
    );
    fixture.assert_route_state(1, true).await?;
    Ok(())
}

fn producer_activity_batch(source: TransportSourceKey) -> PublicationEffects {
    PublicationEffects::from(ProducerActivityCommit {
        source,
        stream_id: UserStreamId::from("camera"),
        update: SourceActivityUpdate::new(
            ProducerActivity::Inactive,
            SourceActivityRevision::default().next(),
        ),
        track_snapshots: Vec::new(),
        presence: None,
    })
}

#[tokio::test]
async fn cancelled_final_consumer_setup_diagnoses_unfinished_room_effects()
-> Result<(), Box<dyn Error>> {
    let media_transport = transport_test::test_media_transport(1);
    let room = RoomManager::for_test(media_transport.clone())
        .serve_room(
            "room-setup-obligation",
            b"room".to_vec().into(),
            &RoomConfig::default(),
            Ipv4Addr::LOCALHOST.into(),
        )
        .await?;
    let publisher = UserId::Integer(1);
    let receiver = UserId::Integer(2);
    for user_id in [&publisher, &receiver] {
        let (sender, _outbound) =
            UserOutboundSender::channel(128, Arc::new(RuntimeMetrics::default()));
        room.test_api()
            .join_user(user_id.clone(), None, UserPermissions::default(), sender)
            .await?;
    }
    room.test_api().make_session_ready(&publisher).await?;
    room.test_api()
        .publish_track(
            &publisher,
            TestSourceKind::ScalableVideo,
            sample_video_rtp_parameters(Some("camera"), 71_000),
        )
        .await
        .ok_or_else(|| io::Error::other("the source should publish before receiver readiness"))?;
    let receiver_connection = room
        .test_api()
        .user_connection_id(&receiver)
        .await
        .ok_or_else(|| io::Error::other("the receiver should have joined"))?;
    let receiver_session = room
        .transport_user_key(&receiver, receiver_connection)
        .await;
    media_transport
        .create_initial_session_offer("room-setup-obligation", &receiver_session, true)
        .await?;
    let setups = {
        let mut state = room.state.write().await;
        assert_eq!(
            state.set_user_negotiated(
                &receiver,
                receiver_connection,
                sample_client_rtp_capabilities(),
            ),
            Some(true)
        );
        state
            .plan_missing_consumers(&receiver, receiver_connection)
            .ok_or_else(|| io::Error::other("the negotiated receiver should reserve setup"))?
    };
    assert_eq!(setups.len(), 1);
    let effects = RoomEffects::from(ReceiverRouteCommit {
        work: ReceiverRouteWork {
            setups,
            ..ReceiverRouteWork::default()
        },
        origin: ConsumerSetupOrigin::Readiness,
        track_snapshots: Vec::new(),
    });
    let _policy_guard = room.lock_source_policy().await;
    let release_worker = media_transport
        .test_api()
        .pause_first_worker()
        .await
        .ok_or_else(|| io::Error::other("the declaration worker should pause"))?;
    let mut execution = Box::pin(effects.execute(&room));
    assert!(futures_util::poll!(execution.as_mut()).is_pending());
    // Hold the policy lock so only the final setup can enqueue worker work.
    assert!(
        media_transport
            .worker_pressure_snapshots()
            .iter()
            .any(|worker| worker.command_backlog_depth > 0),
        "consumer declaration should queue behind the paused worker"
    );
    let cancellation = catch_unwind(AssertUnwindSafe(|| drop(execution)));
    release_worker.send(()).map_err(io::Error::other)?;
    let panic = cancellation
        .err()
        .ok_or_else(|| io::Error::other("cancelled setup should diagnose unfinished work"))?;
    let message = panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied());
    assert_eq!(
        message,
        Some("unfinished lifecycle obligation: room effects")
    );
    Ok(())
}

#[test]
fn keyframe_failure_keeps_source_policy_update() {
    let consumer = session_key(1, UserId::Integer(1));
    let source = session_key(2, UserId::Integer(2));
    let route = TransportConsumerRoute::new(
        consumer.clone(),
        TransportMediaId::new(1),
        TransportSourceKey::new(source.clone(), TransportMediaId::new(2)),
    );
    let update = ConsumerPacketSelectionUpdate::pause(
        SubscriptionKey::new(
            consumer.user_id(),
            source.user_id(),
            &UserStreamId::from("camera"),
        ),
        PublishedSourceId::from_raw(1),
        route,
        PolicyPauseReason::HiddenTile,
    );
    let mut accepted_policy_updates = Vec::new();
    ConsumerRouteFinish::SourcePolicy(update.clone()).finish(
        "room-route-effects",
        ConsumerRouteControlOutcome::keyframe_error(TransportAdapterError::TransportUnavailable),
        &mut accepted_policy_updates,
    );
    assert_eq!(accepted_policy_updates, [update]);
}

#[tokio::test]
async fn room_route_effects_execute_finish_work() -> Result<(), Box<dyn Error>> {
    let fixture = RouteFixture::new().await?;
    fixture.request_standalone_keyframe().await;
    fixture.pause_route_activity().await?;
    fixture.apply_setup_activity_correction(false).await?;
    fixture.apply_setup_activity_correction(true).await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn route_activity_events_survive_transport_failure() -> Result<(), Box<dyn Error>> {
    let _guard = capture().await;
    let fixture = RouteFixture::new().await?;
    let producer = TransportSessionKey::new(
        RoomInstanceId::from_raw(70),
        MediaWorkerId::from_raw(99),
        ConnectionId::from_raw(41),
        UserId::Integer(7),
    );
    let consumer = TransportSessionKey::new(
        RoomInstanceId::from_raw(70),
        MediaWorkerId::from_raw(99),
        ConnectionId::from_raw(42),
        UserId::Integer(8),
    );
    let source = TransportSourceKey::new(producer, TransportMediaId::new(71));
    let route = TransportConsumerRoute::new(consumer, TransportMediaId::new(81), source.clone());
    let target =
        ConsumerRouteTarget::for_test(route, UserStreamId::from("camera"), MediaKind::Video);
    let mut routes = RoomRouteEffects::default();
    routes.producer_activity(
        source,
        UserStreamId::from("camera"),
        SourceActivityUpdate::new(
            ProducerActivity::Inactive,
            SourceActivityRevision::default().next(),
        ),
    );
    routes.receiver_activity(ReceiverRouteActivity::new(target, false));

    routes.execute(&fixture.room).await;

    assert_user_exact(
        telemetry_event::PUBLICATION_ACTIVITY_CHANGED,
        fixture.room.uuid(),
        "7",
        41,
        99,
        &[
            ("transport_media_id", Value::from(71)),
            ("active", Value::from(false)),
            ("stream_id", Value::from("camera")),
        ],
    );
    assert_user_exact(
        telemetry_event::SUBSCRIPTION_ACTIVITY_CHANGED,
        fixture.room.uuid(),
        "8",
        42,
        99,
        &[
            ("transport_media_id", Value::from(81)),
            ("active", Value::from(false)),
            ("producer_user_id", Value::from("7")),
            ("source_transport_media_id", Value::from(71)),
            ("stream_id", Value::from("camera")),
        ],
    );
    Ok(())
}

struct RouteFixture {
    room: Arc<Room>,
    media_transport: MediaTransport,
    metrics: Arc<RuntimeMetrics>,
    route: TransportConsumerRoute,
    target: ConsumerRouteTarget,
}

impl RouteFixture {
    async fn new() -> Result<Self, Box<dyn Error>> {
        let metrics = Arc::new(RuntimeMetrics::default());
        let media_transport =
            transport_test::test_media_transport_with_metrics(1, Arc::clone(&metrics));
        let source_session = session_key(1, UserId::Integer(1));
        let consumer_session = session_key(2, UserId::Integer(2));
        media_transport
            .create_initial_session_offer("test-room", &source_session, true)
            .await?;
        media_transport
            .create_initial_session_offer("test-room", &consumer_session, true)
            .await?;

        let source_media = media_transport
            .publish_media(
                &source_session,
                MediaKind::Video,
                &sample_rtp_parameters("cam-up", 71_000),
            )
            .await?;
        let source = TransportSourceKey::new(source_session.clone(), source_media);
        let consumer_media = media_transport
            .consume_media(
                &consumer_session,
                MediaKind::Video,
                &source,
                SourceSyncPolicy::Independent,
                &sample_rtp_parameters("cam-down", 72_000),
                ConsumerActivity::Active,
            )
            .await?;
        let route = TransportConsumerRoute::new(consumer_session.clone(), consumer_media, source);
        let target = ConsumerRouteTarget::for_test(
            route.clone(),
            UserStreamId::from("camera"),
            MediaKind::Video,
        );
        let room = RoomManager::for_test(media_transport.clone())
            .serve_room(
                "room-route-effects",
                b"room".to_vec().into(),
                &RoomConfig::default(),
                Ipv4Addr::LOCALHOST.into(),
            )
            .await?;
        Ok(Self {
            room,
            media_transport,
            metrics,
            route,
            target,
        })
    }

    async fn request_standalone_keyframe(&self) {
        let mut routes = RoomRouteEffects::default();
        routes.keyframe(self.target.clone());
        routes.execute(&self.room).await;
        assert_eq!(
            self.metrics.worker_totals().keyframe_requests[RtcKeyframeRequestOutcome::Forwarded],
            1
        );
    }

    async fn pause_route_activity(&self) -> Result<(), io::Error> {
        let mut routes = RoomRouteEffects::default();
        routes.producer_activity(
            self.route.source().clone(),
            UserStreamId::from("camera"),
            SourceActivityUpdate::new(
                ProducerActivity::Inactive,
                SourceActivityRevision::default().next(),
            ),
        );
        routes.receiver_activity(ReceiverRouteActivity::new(self.target.clone(), false));

        routes.execute(&self.room).await;
        self.assert_route_state(0, false).await?;
        Ok(())
    }

    async fn apply_setup_activity_correction(&self, active: bool) -> Result<(), io::Error> {
        let keyframes = self.keyframe_request_count();
        let mut routes = RoomRouteEffects::default();
        routes.setup_activity(self.route.clone(), MediaKind::Video, active);
        routes.execute(&self.room).await;

        assert_eq!(self.keyframe_request_count(), keyframes);
        self.assert_route_state(usize::from(active), active).await
    }

    async fn assert_route_state(
        &self,
        active_destination_count: usize,
        destination_active: bool,
    ) -> Result<(), io::Error> {
        let route = self.route_entry().await?;
        assert!(!route.source_active);
        assert_eq!(route.active_destination_count, active_destination_count);
        assert!(route.destinations.iter().any(|destination| {
            destination.dest_transport_media_id == self.route.consumer_transport_media_id()
                && destination.active == destination_active
        }));
        Ok(())
    }

    async fn route_entry(&self) -> Result<DebugRouteEntry, io::Error> {
        self.media_transport
            .test_api()
            .route_entry_by_media_id(self.route.source_transport_media_id())
            .await
            .map_err(io::Error::other)?
            .ok_or_else(|| io::Error::other("video route should exist"))
    }

    fn keyframe_request_count(&self) -> u64 {
        let snapshot = self.metrics.worker_totals();
        snapshot.keyframe_requests[RtcKeyframeRequestOutcome::Forwarded]
            + snapshot.keyframe_requests[RtcKeyframeRequestOutcome::Absorbed]
    }
}

fn session_key(connection_id: u64, user_id: UserId) -> TransportSessionKey {
    TransportSessionKey::new(
        RoomInstanceId::from_raw(70),
        MediaWorkerId::from_raw(0),
        ConnectionId::from_raw(connection_id),
        user_id,
    )
}

fn sample_rtp_parameters(mid: &str, ssrc: u32) -> MediaStream {
    MediaStream::new(vec![], vec![], vec![StreamBinding::new().with_ssrc(ssrc)])
        .with_mid(String::from(mid))
}
