use std::{
    collections::{BTreeMap, BTreeSet},
    future::pending,
    iter,
    net::{IpAddr, Ipv4Addr},
    num::{NonZeroU64, NonZeroUsize},
    panic::{AssertUnwindSafe, catch_unwind},
    pin::pin,
    slice,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use futures_util::StreamExt;
use o_sfu_telemetry::{metrics::RoomGaugeValues, schema::event as telemetry_event};
use o_sfu_transport::test_support::log_capture::{
    assert_exact, assert_no_event, assert_user_exact, capture,
};
use serde_json::Value;
use tokio::time::{sleep, timeout};

use super::{
    super::{
        RoomManagerJoinError, RoomManagerServeError, directory::RoomRemovalPolicy,
        test_support::NegotiatedPublish,
    },
    fixtures::*,
};
use crate::{RoomWorkerPolicy, RuntimeFeatureFlags};

type TestRoom = super::super::Room;

/// reservation window that no test can reach, so expiry only happens on demand
const LONG_EXPIRATION: Duration = Duration::from_hours(1);

async fn manager_join_user(
    manager: &RoomManager,
    room: &Arc<TestRoom>,
    raw_user_id: i64,
) -> ConnectionId {
    let (tx, _rx) = test_sender();
    let admission = manager
        .join_user(
            room.uuid(),
            JoinUserRequest {
                user_id: UserId::Integer(raw_user_id),
                label: None,
                permissions: UserPermissions::default(),
                sender: tx,
                mid_reuse: true,
            },
        )
        .await
        .expect("user should join through manager");
    admission.connection_id
}

async fn try_manager_join_user(
    manager: &RoomManager,
    room_id: &str,
    raw_user_id: i64,
) -> Result<ConnectionId, RoomManagerJoinError> {
    let (sender, _receiver) = test_sender();
    manager
        .join_user(
            room_id,
            JoinUserRequest {
                user_id: UserId::Integer(raw_user_id),
                label: None,
                permissions: UserPermissions::default(),
                sender,
                mid_reuse: true,
            },
        )
        .await
        .map(|admission| admission.connection_id)
}

fn manager_with_room_worker_policy(
    media_transport: MediaTransport,
    room_worker_policy: RoomWorkerPolicy,
) -> RoomManager {
    RoomManager::for_test_with_runtime_policy(
        media_transport,
        super::super::RoomRuntimePolicy::new(
            RoomAdmissionPolicy::new(100),
            RuntimeFeatureFlags::default(),
            test_client_rtp_capabilities(),
        )
        .with_room_worker_policy(room_worker_policy),
    )
}

async fn serve_test_room(manager: &RoomManager, issuer: &str) -> Arc<TestRoom> {
    manager
        .serve_room(
            issuer,
            TEST_ROOM_KEY.to_vec().into(),
            &RoomConfig::default(),
            Ipv4Addr::LOCALHOST.into(),
        )
        .await
        .expect("test room should be served")
}

fn spillover_policy(max_local_routers: usize) -> RoomWorkerPolicy {
    RoomWorkerPolicy::new(
        NonZeroUsize::new(max_local_routers).expect("test router cap should be positive"),
        NonZeroU64::new(RoomWorkerPolicy::DEFAULT_PACKET_LOOP_DELAY_THRESHOLD_MS)
            .expect("default delay threshold should be positive"),
    )
}

async fn assert_home_worker(room: &Arc<TestRoom>, raw_user_id: i64, media_worker: usize) {
    assert_eq!(
        room.test_api()
            .home_media_worker_id(&UserId::Integer(raw_user_id))
            .await,
        Some(media_worker)
    );
}

async fn assert_router_count(room: &Arc<TestRoom>, expected: usize) {
    assert_eq!(room.test_api().router_count().await, expected);
}

#[tokio::test(flavor = "current_thread")]
async fn source_policy_ignores_paused_workers_without_sources() {
    let media_transport = real_adapter();
    let manager = manager_with_room_worker_policy(media_transport.clone(), spillover_policy(2));
    media_transport.test_api().set_packet_loop_delays_ms(vec![
        Some(0),
        Some(20),
        Some(20),
        Some(20),
    ]);
    let stalled_room = serve_test_room(&manager, "issuer-stalled-policy-room").await;
    manager_join_user(&manager, &stalled_room, 1).await;
    assert_home_worker(&stalled_room, 1, 0).await;
    media_transport
        .test_api()
        .set_packet_loop_delays_ms(vec![Some(20), Some(0), Some(0), Some(0)]);
    let healthy_room = serve_test_room(&manager, "issuer-healthy-policy-room").await;
    manager_join_user(&manager, &healthy_room, 2).await;
    assert_home_worker(&healthy_room, 2, 1).await;
    media_transport.test_api().set_packet_loop_delays_ms(vec![
        Some(0),
        Some(20),
        Some(20),
        Some(20),
    ]);
    manager_join_user(&manager, &healthy_room, 3).await;
    assert_home_worker(&healthy_room, 3, 0).await;
    manager
        .disconnect_users(healthy_room.uuid(), &[UserId::Integer(3)])
        .await;
    assert_router_count(&healthy_room, 2).await;
    for (room, raw_user_id) in [(&stalled_room, 1), (&healthy_room, 2)] {
        let user_id = UserId::Integer(raw_user_id);
        make_session_ready_with_transport(room, &user_id).await;
        publish_track(
            room,
            &user_id,
            TestSourceKind::AudioDetector,
            test_audio_rtp_parameters(),
        )
        .await;
    }
    let release_worker = media_transport
        .test_api()
        .pause_first_worker()
        .await
        .expect("first worker should pause");
    timeout(
        Duration::from_millis(100),
        refresh_source_policy(&healthy_room),
    )
    .await
    .expect("healthy room policy must not observe a worker without sources");
    let mut first_batch = manager
        .source_policy_turns(&BTreeSet::from([
            stalled_room.instance_id(),
            healthy_room.instance_id(),
        ]))
        .await;
    assert_eq!(
        timeout(Duration::from_millis(100), first_batch.next())
            .await
            .expect("healthy room should complete before the stalled observation"),
        Some(healthy_room.instance_id())
    );
    let mut follow_up = manager
        .source_policy_turns(&BTreeSet::from([healthy_room.instance_id()]))
        .await;
    assert_eq!(
        timeout(Duration::from_millis(100), follow_up.next())
            .await
            .expect("healthy room can run again while its previous batch remains pending"),
        Some(healthy_room.instance_id())
    );
    release_worker
        .send(())
        .expect("paused worker should resume");
    assert_eq!(
        timeout(Duration::from_secs(1), first_batch.next())
            .await
            .expect("resumed room should finish"),
        Some(stalled_room.instance_id())
    );
    assert_eq!(first_batch.next().await, None);
}

#[tokio::test(flavor = "current_thread")]
async fn stalled_policy_observation_does_not_hold_back_an_upload_stop() {
    let media_transport = real_adapter();
    let tuning = VideoAdaptationTuning::default()
        .with_upload_stop_dwell(Duration::from_millis(1))
        .expect("short upload stop dwell should be valid");
    let manager =
        RoomManager::for_test_with_video_adaptation_tuning(media_transport.clone(), tuning);
    media_transport.test_api().set_packet_loop_delays_ms(vec![
        Some(0),
        Some(20),
        Some(20),
        Some(20),
    ]);
    let room = serve_test_room(&manager, "issuer-upload-stop-stalled-worker").await;
    let publisher = UserId::Integer(1);
    let (sender, mut receiver) = test_sender();
    manager
        .join_user(
            room.uuid(),
            JoinUserRequest {
                user_id: publisher.clone(),
                label: None,
                permissions: UserPermissions::default(),
                sender,
                mid_reuse: true,
            },
        )
        .await
        .expect("publisher should join through manager");
    assert_home_worker(&room, 1, 0).await;
    make_session_ready_with_transport(&room, &publisher).await;
    publish_track(
        &room,
        &publisher,
        TestSourceKind::AudioDetector,
        test_audio_rtp_parameters(),
    )
    .await;
    // No consumer needs the audio, so its stop is due once the dwell passes.
    sleep(Duration::from_millis(2)).await;
    let release_worker = media_transport
        .test_api()
        .pause_first_worker()
        .await
        .expect("first worker should pause");

    let mut turns = manager
        .source_policy_turns(&BTreeSet::from([room.instance_id()]))
        .await;
    assert!(futures_util::poll!(turns.next()).is_pending());
    let stopped = BTreeMap::from([(stream_id_for_source(TestSourceKind::AudioDetector), false)]);
    assert!(
        iter::from_fn(|| receiver.try_recv().ok()).any(|outbound| matches!(
            outbound,
            UserOutbound::Message(RoomEventMessage::UploadDemandChanged(uploads))
                if uploads == stopped
        )),
        "the stop should leave before the paused worker answers"
    );
    release_worker
        .send(())
        .expect("paused worker should resume");
    assert_eq!(turns.next().await, Some(room.instance_id()));
}

#[tokio::test(flavor = "current_thread")]
async fn policy_survives_a_terminal_worker_in_the_same_room() {
    let media_transport = real_adapter();
    let manager = manager_with_room_worker_policy(media_transport.clone(), spillover_policy(2));
    media_transport.test_api().set_packet_loop_delays_ms(vec![
        Some(0),
        Some(20),
        Some(20),
        Some(20),
    ]);
    let room = serve_test_room(&manager, "issuer-terminal-worker-policy").await;
    manager_join_user(&manager, &room, 1).await;
    media_transport.test_api().set_packet_loop_delays_ms(vec![
        Some(20),
        Some(0),
        Some(20),
        Some(20),
    ]);
    manager_join_user(&manager, &room, 2).await;
    assert_home_worker(&room, 1, 0).await;
    assert_home_worker(&room, 2, 1).await;
    for raw_user_id in [1, 2] {
        let user_id = UserId::Integer(raw_user_id);
        make_session_ready_with_transport(&room, &user_id).await;
        publish_track(
            &room,
            &user_id,
            TestSourceKind::AudioDetector,
            test_audio_rtp_parameters(),
        )
        .await;
    }
    media_transport.test_api().stop_worker(0).await;
    let updates = media_transport.source_policy_subscription();
    let _ = updates.take_pending_updates();
    for use_batch in [false, true] {
        if use_batch {
            manager
                .sync_source_packet_selection_policies_for_runtime_ids(&BTreeSet::from([
                    room.instance_id()
                ]))
                .await;
        } else {
            refresh_source_policy(&room).await;
        }
        assert!(
            timeout(Duration::from_secs(2), updates.wait_for_update())
                .await
                .is_err(),
            "a terminal worker must not leave the surviving room in a retry loop"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn policy_sync_retries_when_room_gains_publisher_worker_during_observation() {
    let media_transport = real_adapter();
    let manager = manager_with_room_worker_policy(media_transport.clone(), spillover_policy(2));
    media_transport.test_api().set_packet_loop_delays_ms(vec![
        Some(0),
        Some(20),
        Some(20),
        Some(20),
    ]);
    let room = serve_test_room(&manager, "issuer-policy-placement-race").await;
    manager_join_user(&manager, &room, 1).await;
    assert_home_worker(&room, 1, 0).await;
    make_session_ready_with_transport(&room, &UserId::Integer(1)).await;
    publish_track(
        &room,
        &UserId::Integer(1),
        TestSourceKind::AudioDetector,
        test_audio_rtp_parameters(),
    )
    .await;
    // Policy workers follow published sources, so this join leaves the
    // observed worker set unchanged until the publication below.
    media_transport
        .test_api()
        .set_packet_loop_delays_ms(vec![Some(20), Some(0), Some(0), Some(0)]);
    let publisher_connection_id = manager_join_user(&manager, &room, 2).await;
    assert_home_worker(&room, 2, 1).await;
    let publisher_id = UserId::Integer(2);
    assert!(
        room.state
            .write()
            .await
            .set_user_negotiated(
                &publisher_id,
                publisher_connection_id,
                test_client_rtp_capabilities(),
            )
            .is_some()
    );
    let updates = media_transport.source_policy_subscription();
    let _ = updates.take_pending_updates();
    let release_worker = media_transport
        .test_api()
        .pause_first_worker()
        .await
        .expect("first worker should pause");
    let room_ids = BTreeSet::from([room.instance_id()]);
    let mut turns = manager.source_policy_turns(&room_ids).await;
    assert!(futures_util::poll!(turns.next()).is_pending());
    assert!(
        media_transport
            .worker_pressure_snapshots()
            .first()
            .is_some_and(|worker| worker.command_backlog_depth > 0),
        "policy observation should queue behind the paused worker"
    );
    let publication = room.test_api().publish_negotiated_track(
        &publisher_id,
        NegotiatedPublish {
            connection_id: publisher_connection_id,
            stream_type: TestSourceKind::AudioDetector,
            transport_media_id: TransportMediaId::new(99),
            consumable_rtp_parameters: test_audio_rtp_parameters(),
        },
    );
    tokio::pin!(publication);
    // Publication commits before its consumer setup waits on the paused worker.
    assert!(futures_util::poll!(&mut publication).is_pending());
    assert!(
        room.test_api()
            .has_published_source(
                &publisher_id,
                publisher_connection_id,
                TestSourceKind::AudioDetector
            )
            .await
    );
    let _ = updates.take_pending_updates();
    release_worker
        .send(())
        .expect("paused worker should resume");
    let (observed, published) = tokio::join!(
        timeout(Duration::from_secs(1), turns.next()),
        timeout(Duration::from_secs(1), publication),
    );
    assert_eq!(
        observed.expect("policy sync should complete"),
        Some(room.instance_id())
    );
    published
        .expect("publication effects should finish")
        .expect("second worker publication should complete");
    let retried = timeout(Duration::from_secs(2), updates.wait_for_update())
        .await
        .expect("new publisher worker should schedule a policy retry");
    assert!(retried.contains(&room.instance_id()));
}

#[tokio::test(flavor = "current_thread")]
async fn room_and_user_lifecycle_events_preserve_contract_fields() {
    let _guard = capture().await;
    let manager = RoomManager::for_test(real_adapter());
    let room = manager
        .serve_room(
            "issuer-lifecycle-events",
            TEST_ROOM_KEY.to_vec().into(),
            &RoomConfig::default(),
            Ipv4Addr::new(203, 0, 113, 1).into(),
        )
        .await
        .expect("test room should be served");
    let closed_user = UserId::Integer(1);
    let disconnected_user = UserId::Integer(2);
    let closed_connection = manager_join_user(&manager, &room, 1).await;
    let disconnected_connection = manager_join_user(&manager, &room, 2).await;

    assert!(
        manager
            .close_session(room.uuid(), &closed_user, closed_connection)
            .await
    );
    manager
        .disconnect_users(room.uuid(), slice::from_ref(&disconnected_user))
        .await;

    assert_exact(
        telemetry_event::ROOM_CREATED,
        &[
            ("room_id", Value::from(room.uuid())),
            ("remote_address", Value::from("203.0.113.1")),
            ("web_rtc_enabled", Value::from(true)),
        ],
    );
    for (name, user, connection) in [
        (
            telemetry_event::USER_JOINED,
            &closed_user,
            closed_connection,
        ),
        (
            telemetry_event::USER_JOINED,
            &disconnected_user,
            disconnected_connection,
        ),
        (
            telemetry_event::USER_CLOSED,
            &closed_user,
            closed_connection,
        ),
        (
            telemetry_event::USER_DISCONNECTED,
            &disconnected_user,
            disconnected_connection,
        ),
    ] {
        assert_user_exact(
            name,
            room.uuid(),
            user.path_segment().as_ref(),
            connection.as_u64(),
            0,
            &[],
        );
    }
    assert_exact(
        telemetry_event::ROOM_DESTROYED,
        &[("room_id", Value::from(room.uuid()))],
    );
}

#[tokio::test(flavor = "current_thread")]
async fn users_bulk_disconnected_event_preserves_contract_fields() {
    let _guard = capture().await;
    let manager = RoomManager::for_test(real_adapter());
    let room = manager
        .serve_room(
            "issuer-bulk-disconnect",
            TEST_ROOM_KEY.to_vec().into(),
            &RoomConfig::default(),
            Ipv4Addr::new(203, 0, 113, 1).into(),
        )
        .await
        .expect("test room should be served");
    manager_join_user(&manager, &room, 1).await;
    // success case: user is in a live room; this also empties and destroys the room
    manager
        .disconnect_users(room.uuid(), &[UserId::Integer(1)])
        .await;
    assert_exact(
        telemetry_event::USERS_BULK_DISCONNECTED,
        &[
            ("room_id", Value::from(room.uuid())),
            ("requested_user_count", Value::from(1u64)),
            ("disconnected_session_count", Value::from(1u64)),
            ("outcome", Value::from("success")),
        ],
    );
    // room_missing case: the same room was destroyed by the previous call
    manager
        .disconnect_users(room.uuid(), &[UserId::Integer(1)])
        .await;
    assert_exact(
        telemetry_event::USERS_BULK_DISCONNECTED,
        &[
            ("room_id", Value::from(room.uuid())),
            ("requested_user_count", Value::from(1u64)),
            ("disconnected_session_count", Value::from(0u64)),
            ("outcome", Value::from("room_missing")),
        ],
    );
}

#[tokio::test]
async fn room_manager_concurrent_create_and_cleanup_are_idempotent_per_requester() {
    let manager =
        RoomManager::for_test_with_admission_policy(real_adapter(), RoomAdmissionPolicy::new(2));
    let config = RoomConfig::default();
    let requester = IpAddr::from(Ipv4Addr::LOCALHOST);
    let other_requester = IpAddr::from([198, 51, 100, 7]);
    let serve = |remote_address| {
        manager.serve_room(
            "issuer-a",
            TEST_ROOM_KEY.to_vec().into(),
            &config,
            remote_address,
        )
    };

    let (first, second, other) = tokio::join!(
        serve(requester),
        serve(Ipv4Addr::LOCALHOST.to_ipv6_mapped().into()),
        serve(other_requester)
    );

    let first = first.expect("test room should be served");
    let second = second.expect("test room should be served");
    let other = other.expect("test room should be served");
    assert_eq!(
        first.uuid(),
        second.uuid(),
        "an IPv4-mapped address should reuse its IPv4 reservation"
    );
    assert_ne!(
        first.uuid(),
        other.uuid(),
        "another requester's issuer should reserve its own room"
    );
    manager_join_user(&manager, &first, 1).await;
    let room_id = first.uuid().to_owned();
    let user_ids = [UserId::Integer(1)];

    tokio::join!(
        manager.disconnect_users(&room_id, &user_ids),
        manager.disconnect_users(&room_id, &user_ids),
    );

    assert!(manager.get_by_uuid(&room_id).await.is_none());
    assert_eq!(
        serve(other_requester)
            .await
            .expect("test room should be served")
            .uuid(),
        other.uuid(),
        "removing one requester's room should keep another requester's reservation"
    );
}

#[tokio::test]
async fn manager_lifecycle_future_blocks_neither_admission_nor_empty_cleanup() {
    let manager =
        RoomManager::for_test_with_admission_policy(real_adapter(), RoomAdmissionPolicy::new(2));
    let room = serve_test_room(&manager, "issuer-a").await;
    let room_id = room.uuid();
    manager_join_user(&manager, &room, 1).await;

    // Active leases retain the room. Pending removal must not refuse work.
    let overlap = manager.with_current_room(room_id, async |room| {
        manager
            .disconnect_users(room_id, &[UserId::Integer(1)])
            .await;
        let (sender, _receiver) = test_sender();
        join_user_with_sender(&room, UserId::Integer(2), sender).await;
        manager
            .disconnect_users(room_id, &[UserId::Integer(2)])
            .await;
        assert!(
            room.state.read().await.users.is_empty(),
            "disconnect should reach a member committed during pending removal"
        );
        let third_connection = manager_join_user(&manager, &room, 3).await;
        assert!(
            manager
                .close_session(room_id, &UserId::Integer(3), third_connection)
                .await
        );
    });
    let held = timeout(Duration::from_secs(5), pin!(overlap))
        .await
        .expect("a held lease should not block other room work");
    assert!(held.is_some());
    // Immediate removal was invalidated by the later join. Only `AfterGrace`
    // from `close_session` remains.
    assert!(manager.has_room_departure_grace_for_test(room_id).await);
    assert!(
        manager
            .expire_room_departure_grace_now_for_test(room_id)
            .await
    );
    manager.check_expired_room_reservations().await;
    assert!(manager.get_by_uuid(room_id).await.is_none());
}

#[tokio::test]
async fn a_cancelled_lease_leaves_empty_room_removal_to_the_reaper() {
    for occupied in [false, true] {
        let manager = RoomManager::for_test(real_adapter());
        let room = serve_test_room(&manager, "issuer-cancelled-lease").await;
        let room_id = room.uuid();
        let departing_connection = manager_join_user(&manager, &room, 1).await;
        let mut cancelled = Box::pin(manager.with_current_room(room_id, |_| pending::<()>()));
        assert!(futures_util::poll!(&mut cancelled).is_pending());
        assert!(
            manager
                .close_session(room_id, &UserId::Integer(1), departing_connection)
                .await
        );
        if occupied {
            manager_join_user(&manager, &room, 2).await;
        }

        catch_unwind(AssertUnwindSafe(|| drop(cancelled)))
            .expect_err("an abandoned lease should report its obligation");
        assert!(
            !manager.has_room_departure_grace_for_test(room_id).await,
            "a cancelled lease has no proof that the room is empty"
        );
        // Cancelled expiry checks must not abandon active leases.
        let held_state = room.test_api().hold_state().await;
        assert!(futures_util::poll!(pin!(manager.check_expired_room_reservations())).is_pending());
        drop(held_state);

        manager.check_expired_room_reservations().await;
        assert_eq!(
            manager
                .expire_room_departure_grace_now_for_test(room_id)
                .await,
            !occupied,
            "the reaper should arm a grace for an empty room only"
        );
        manager.check_expired_room_reservations().await;
        assert_eq!(manager.get_by_uuid(room_id).await.is_some(), occupied);
    }
}

#[tokio::test]
async fn a_cancelled_removal_is_finished_by_the_reaper() {
    let manager = RoomManager::for_test(real_adapter());
    let room = serve_test_room(&manager, "issuer-cancelled-removal").await;
    let lease = manager
        .room_lifecycle_for_test(room.uuid())
        .await
        .and_then(|lifecycle| lifecycle.begin())
        .expect("a served room should accept work");
    // Cancellation before directory updates can retain a claimed room.
    assert!(lease.finish(Some(RoomRemovalPolicy::Immediately), true));

    manager.check_expired_room_reservations().await;
    assert!(manager.get_by_uuid(room.uuid()).await.is_none());
}

#[tokio::test]
async fn manager_concurrent_overload_joins_revalidate_local_router_cap_at_commit() {
    const LOCAL_ROUTER_CAP: usize = 2;
    const WORKER_COUNT: usize = 4;
    const CONCURRENT_JOINS: usize = 12;

    let media_transport = real_adapter();
    let manager = Arc::new(manager_with_room_worker_policy(
        media_transport.clone(),
        spillover_policy(LOCAL_ROUTER_CAP),
    ));
    media_transport
        .test_api()
        .set_packet_loop_delays_ms(vec![Some(0); WORKER_COUNT]);
    let room = serve_test_room(&manager, "issuer-concurrent-large-room-cap").await;
    manager_join_user(&manager, &room, 1).await;
    media_transport
        .test_api()
        .set_packet_loop_delays_ms(vec![Some(20), Some(0), Some(0), Some(0)]);
    let held_state = room.test_api().hold_state().await;

    let mut join_tasks = Vec::with_capacity(CONCURRENT_JOINS);
    for user_offset in 0..CONCURRENT_JOINS {
        let manager = Arc::clone(&manager);
        let room_id = room.uuid().to_owned();
        join_tasks.push(tokio::spawn(async move {
            let (sender, _receiver) = test_sender();
            manager
                .join_user(
                    &room_id,
                    JoinUserRequest {
                        user_id: UserId::Integer(i64::try_from(user_offset + 2).unwrap()),
                        label: None,
                        permissions: UserPermissions::default(),
                        sender,
                        mid_reuse: true,
                    },
                )
                .await
                .expect("concurrent user should join through manager");
        }));
    }

    timeout(
        Duration::from_secs(5),
        manager.wait_for_room_mutations_for_test(room.uuid(), CONCURRENT_JOINS),
    )
    .await
    .expect("all concurrent joins should reach placement commit");
    assert_eq!(held_state.router_count(), 1);
    drop(held_state);

    for join_task in join_tasks {
        join_task.await.expect("join task should not panic");
        assert!(
            room.test_api().router_count().await <= LOCAL_ROUTER_CAP,
            "concurrent placement should not exceed the configured local router cap"
        );
    }

    assert_router_count(&room, LOCAL_ROUTER_CAP).await;
}

#[tokio::test(flavor = "current_thread")]
async fn placement_reads_worker_health_at_the_commit_turn() {
    const WORKER_COUNT: usize = 4;

    let media_transport = real_adapter();
    let manager = Arc::new(manager_with_room_worker_policy(
        media_transport.clone(),
        spillover_policy(2),
    ));
    media_transport
        .test_api()
        .set_packet_loop_delays_ms(vec![Some(0); WORKER_COUNT]);
    let room = serve_test_room(&manager, "issuer-fresh-placement-health").await;
    manager_join_user(&manager, &room, 1).await;
    let primary_worker = room
        .test_api()
        .home_media_worker_id(&UserId::Integer(1))
        .await
        .expect("first user should have a worker");
    let mut overloaded = vec![Some(0); WORKER_COUNT];
    *overloaded
        .get_mut(primary_worker)
        .expect("primary worker should exist") = Some(20);
    media_transport
        .test_api()
        .set_packet_loop_delays_ms(overloaded);
    let held_state = room.test_api().hold_state().await;
    let pending_join = {
        let manager = Arc::clone(&manager);
        let room = Arc::clone(&room);
        tokio::spawn(async move {
            manager_join_user(&manager, &room, 2).await;
        })
    };

    timeout(
        Duration::from_secs(5),
        manager.wait_for_room_mutations_for_test(room.uuid(), 1),
    )
    .await
    .expect("join should reach the placement commit");
    media_transport
        .test_api()
        .set_packet_loop_delays_ms(vec![Some(0); WORKER_COUNT]);
    drop(held_state);
    pending_join.await.expect("join task should not panic");

    assert_home_worker(&room, 2, primary_worker).await;
    assert_router_count(&room, 1).await;
}

#[tokio::test(flavor = "current_thread")]
async fn spillover_media_diagnostics_use_connection_worker() {
    let _guard = capture().await;
    let media_transport = real_adapter();
    let manager = manager_with_room_worker_policy(media_transport.clone(), spillover_policy(2));
    media_transport
        .test_api()
        .set_packet_loop_delays_ms(vec![Some(0), Some(0), None, None]);
    let room = serve_test_room(&manager, "issuer-spillover-diagnostics").await;
    manager_join_user(&manager, &room, 1).await;
    media_transport
        .test_api()
        .set_packet_loop_delays_ms(vec![Some(20), Some(0), None, None]);
    let publisher_connection_id = manager_join_user(&manager, &room, 2).await;
    let publisher_id = UserId::Integer(2);
    let media_worker_id = 1;
    assert_home_worker(&room, 2, media_worker_id).await;
    let mut state = room.state.write().await;
    let session_negotiated = state
        .set_user_negotiated(
            &publisher_id,
            publisher_connection_id,
            test_client_rtp_capabilities(),
        )
        .is_some();
    drop(state);
    assert!(session_negotiated);

    let transport_media_id = TransportMediaId::new(99);
    let stream_id = room
        .test_api()
        .publish_negotiated_track(
            &publisher_id,
            NegotiatedPublish {
                connection_id: publisher_connection_id,
                stream_type: TestSourceKind::AudioDetector,
                transport_media_id,
                consumable_rtp_parameters: test_audio_rtp_parameters(),
            },
        )
        .await
        .expect("synthetic negotiated publish should commit");
    assert_user_exact(
        telemetry_event::PUBLISH_COMMITTED,
        room.uuid(),
        publisher_id.path_segment().as_ref(),
        publisher_connection_id.as_u64(),
        media_worker_id,
        &[(
            "transport_media_id",
            Value::from(transport_media_id.as_u64()),
        )],
    );

    assert!(
        room.test_api()
            .deactivate_publication(&publisher_id, &stream_id)
            .await
    );
    assert!(
        media_transport
            .test_api()
            .route_entry_by_media_id(transport_media_id)
            .await
            .expect("test probe must complete")
            .is_none()
    );
    assert_user_exact(
        telemetry_event::PUBLICATION_ACTIVITY_CHANGED,
        room.uuid(),
        publisher_id.path_segment().as_ref(),
        publisher_connection_id.as_u64(),
        media_worker_id,
        &[
            (
                "transport_media_id",
                Value::from(transport_media_id.as_u64()),
            ),
            ("active", Value::from(false)),
            ("stream_id", Value::from(stream_id.to_string())),
        ],
    );
}

#[tokio::test]
async fn expired_reservation_is_reaped_and_frees_the_issuer_alias() {
    const ISSUER: &str = "issuer-reservation-expiry";

    let manager = RoomManager::for_test_with_reservation_ttl(real_adapter(), Duration::ZERO);
    let room = serve_test_room(&manager, ISSUER).await;
    let room_id = room.uuid().to_owned();

    // a room is available until it is reaped, so `/v1/channel` keeps serving a
    // uuid whose deadline has passed. that uuid is still joinable.
    assert_eq!(serve_test_room(&manager, ISSUER).await.uuid(), room_id);

    manager.check_expired_room_reservations().await;

    assert!(
        manager.get_by_uuid(&room_id).await.is_none(),
        "an expired reservation should leave the directory"
    );
    assert_eq!(
        manager.room_gauges().await,
        RoomGaugeValues::default(),
        "the reaped room should stop counting towards the active-room gauge"
    );
    assert_ne!(
        serve_test_room(&manager, ISSUER).await.uuid(),
        room_id,
        "the issuer alias should be free for a fresh room"
    );
}

#[tokio::test]
async fn serving_an_existing_room_renews_its_reservation() {
    const ISSUER: &str = "issuer-serve-renews-reservation";

    let manager = RoomManager::for_test_with_reservation_ttl(real_adapter(), LONG_EXPIRATION);
    let room = serve_test_room(&manager, ISSUER).await;

    assert!(
        manager
            .expire_room_reservation_now_for_test(room.uuid())
            .await
    );

    assert_eq!(
        serve_test_room(&manager, ISSUER).await.uuid(),
        room.uuid(),
        "a second serve for the same issuer should return the same room"
    );

    // if the second serve had not renewed the reservation, this pass would
    // reap the room since it was force expired
    manager.check_expired_room_reservations().await;

    assert!(
        manager.get_by_uuid(room.uuid()).await.is_some(),
        "serving the room again should renew its reservation before the reaper runs"
    );
}

#[tokio::test]
async fn serving_a_joined_room_does_not_rearm_its_reservation() {
    const ISSUER: &str = "issuer-serve-after-join";

    let manager = RoomManager::for_test_with_reservation_ttl(real_adapter(), Duration::ZERO);
    let room = serve_test_room(&manager, ISSUER).await;
    manager_join_user(&manager, &room, 1).await;

    // `/v1/channel` keeps serving a room its users are already in, and the
    // reaper does not check membership, so a deadline re-armed here would reap
    // an occupied room
    assert_eq!(serve_test_room(&manager, ISSUER).await.uuid(), room.uuid());
    assert!(
        !manager
            .has_room_reservation_deadline_for_test(room.uuid())
            .await,
        "serving a joined room must not rearm the reservation its join retired"
    );

    manager.check_expired_room_reservations().await;

    assert!(
        manager.get_by_uuid(room.uuid()).await.is_some(),
        "an occupied room must survive the reaper"
    );
    assert_eq!(
        manager.room_gauges().await,
        RoomGaugeValues {
            rooms: 1,
            users: 1,
            ..RoomGaugeValues::default()
        }
    );
}

#[tokio::test]
async fn a_joined_room_has_no_reservation_deadline() {
    let manager = RoomManager::for_test_with_reservation_ttl(real_adapter(), LONG_EXPIRATION);
    let room = serve_test_room(&manager, "issuer-joined-reservation").await;
    assert!(
        manager
            .has_room_reservation_deadline_for_test(room.uuid())
            .await,
        "an unjoined room should carry a reservation deadline"
    );

    let connection_id = manager_join_user(&manager, &room, 1).await;

    assert!(
        !manager
            .has_room_reservation_deadline_for_test(room.uuid())
            .await,
        "a successful first join should retire the reservation"
    );
    manager.check_expired_room_reservations().await;
    assert_eq!(
        manager.room_gauges().await,
        RoomGaugeValues {
            rooms: 1,
            users: 1,
            ..RoomGaugeValues::default()
        }
    );

    assert!(
        manager
            .close_session(room.uuid(), &UserId::Integer(1), connection_id)
            .await
    );
    assert!(
        manager.has_room_departure_grace_for_test(room.uuid()).await,
        "last-user cleanup should hold the room in the departure grace"
    );
    assert!(
        manager
            .expire_room_departure_grace_now_for_test(room.uuid())
            .await
    );
    manager.check_expired_room_reservations().await;
    assert!(
        manager.get_by_uuid(room.uuid()).await.is_none(),
        "an elapsed grace should retire the room the reservation never reaped"
    );
}

#[tokio::test]
async fn expiry_loses_to_an_in_flight_first_join() {
    let manager = Arc::new(RoomManager::for_test_with_reservation_ttl(
        real_adapter(),
        LONG_EXPIRATION,
    ));
    let room = serve_test_room(&manager, "issuer-join-outruns-expiry").await;
    let held_state = room.test_api().hold_state().await;
    let pending_join = {
        let manager = Arc::clone(&manager);
        let room = Arc::clone(&room);
        tokio::spawn(async move { manager_join_user(&manager, &room, 1).await })
    };

    timeout(
        Duration::from_secs(5),
        manager.wait_for_room_mutations_for_test(room.uuid(), 1),
    )
    .await
    .expect("the join should reach the placement commit");
    assert!(
        manager
            .expire_room_reservation_now_for_test(room.uuid())
            .await
    );
    manager.check_expired_room_reservations().await;

    assert!(
        manager.get_by_uuid(room.uuid()).await.is_some(),
        "expiry must not reap a room whose first join already holds a lease"
    );

    drop(held_state);
    pending_join.await.expect("join task should not panic");

    assert!(
        !manager
            .has_room_reservation_deadline_for_test(room.uuid())
            .await,
        "the join that outran expiry should retire the reservation"
    );
    manager.check_expired_room_reservations().await;
    assert_eq!(
        manager.room_gauges().await,
        RoomGaugeValues {
            rooms: 1,
            users: 1,
            ..RoomGaugeValues::default()
        }
    );
}

#[tokio::test]
async fn a_join_between_the_deadline_and_the_reaper_keeps_the_room() {
    const ISSUER: &str = "issuer-join-outruns-reaper";

    let manager = RoomManager::for_test_with_reservation_ttl(real_adapter(), Duration::ZERO);
    let room = serve_test_room(&manager, ISSUER).await;
    let room_id = room.uuid().to_owned();

    // the deadline has already passed, but no reaper pass has claimed the row,
    // so the room is still in the directory and still joinable
    assert!(
        try_manager_join_user(&manager, &room_id, 1).await.is_ok(),
        "a room past its deadline stays joinable until the reaper claims it"
    );

    assert!(
        manager
            .test_api()
            .has_session(&room_id, &UserId::Integer(1))
            .await,
        "the accepted join should leave a room session behind"
    );
    assert!(
        !manager
            .has_room_reservation_deadline_for_test(&room_id)
            .await,
        "the join that outran the reaper should retire the reservation"
    );

    manager.check_expired_room_reservations().await;

    assert!(
        manager.get_by_uuid(&room_id).await.is_some(),
        "a reaper pass after the join must leave the occupied room alone"
    );
    assert_eq!(
        manager.room_gauges().await,
        RoomGaugeValues {
            rooms: 1,
            users: 1,
            ..RoomGaugeValues::default()
        }
    );
}

#[tokio::test]
async fn a_failed_first_join_does_not_extend_the_reservation() {
    let manager = RoomManager::for_test_with_runtime_policy_and_reservation_ttl(
        real_adapter(),
        super::super::RoomRuntimePolicy::new(
            RoomAdmissionPolicy::new(0),
            RuntimeFeatureFlags::default(),
            test_client_rtp_capabilities(),
        ),
        LONG_EXPIRATION,
    );
    let room = serve_test_room(&manager, "issuer-failed-join-reservation").await;

    assert!(matches!(
        try_manager_join_user(&manager, room.uuid(), 1).await,
        Err(RoomManagerJoinError::RoomFull)
    ));

    assert!(
        manager
            .has_room_reservation_deadline_for_test(room.uuid())
            .await,
        "only a successful join may retire the reservation"
    );
    assert!(
        manager
            .expire_room_reservation_now_for_test(room.uuid())
            .await
    );
    manager.check_expired_room_reservations().await;

    assert!(manager.get_by_uuid(room.uuid()).await.is_none());
    assert_eq!(manager.room_gauges().await, RoomGaugeValues::default());
}

#[tokio::test(flavor = "current_thread")]
async fn room_reservation_expired_event_preserves_contract_fields() {
    let _guard = capture().await;
    let manager = RoomManager::for_test_with_reservation_ttl(real_adapter(), Duration::ZERO);
    let room = serve_test_room(&manager, "issuer-reservation-expiry-events").await;

    // `assert_exact` requires exactly one matching event, so a reaper that re-logged every tick would fail here
    manager.check_expired_room_reservations().await;
    manager.check_expired_room_reservations().await;

    assert_exact(
        telemetry_event::ROOM_RESERVATION_EXPIRED,
        &[("room_id", Value::from(room.uuid()))],
    );
}

#[tokio::test]
async fn a_conflicting_reservation_leaves_the_current_room_in_place() {
    let manager = RoomManager::for_test(real_adapter());
    let room = serve_test_room(&manager, "issuer-conflicting-reservation").await;

    assert!(matches!(
        manager
            .serve_room(
                "issuer-conflicting-reservation",
                b"other-key".to_vec().into(),
                &RoomConfig::default(),
                Ipv4Addr::LOCALHOST.into(),
            )
            .await,
        Err(RoomManagerServeError::ConflictingReservation)
    ));

    assert!(
        manager.get_by_uuid(room.uuid()).await.is_some(),
        "a rejected request must not retire the current room"
    );
    assert_eq!(
        serve_test_room(&manager, "issuer-conflicting-reservation")
            .await
            .uuid(),
        room.uuid(),
        "the issuer alias should still resolve to the room it reserved"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn room_reservation_conflict_event_preserves_contract_fields() {
    let _guard = capture().await;
    let manager = RoomManager::for_test(real_adapter());
    let room = serve_test_room(&manager, "issuer-reservation-conflict-events").await;
    let conflicting_config = RoomConfig {
        web_rtc_enabled: false,
        ..RoomConfig::default()
    };

    assert!(matches!(
        manager
            .serve_room(
                "issuer-reservation-conflict-events",
                TEST_ROOM_KEY.to_vec().into(),
                &conflicting_config,
                Ipv4Addr::LOCALHOST.into(),
            )
            .await,
        Err(RoomManagerServeError::ConflictingReservation)
    ));

    assert_exact(
        telemetry_event::ROOM_RESERVATION_CONFLICT,
        &[
            ("room_id", Value::from(room.uuid())),
            ("issuer", Value::from("issuer-reservation-conflict-events")),
            ("config", Value::from(format!("{conflicting_config:?}"))),
        ],
    );
}

#[tokio::test]
async fn a_rejoin_during_the_departure_grace_keeps_the_room() {
    let manager = RoomManager::for_test_with_reservation_ttl(real_adapter(), LONG_EXPIRATION);
    let room = serve_test_room(&manager, "issuer-grace-rejoin").await;
    let connection_id = manager_join_user(&manager, &room, 1).await;

    assert!(
        manager
            .close_session(room.uuid(), &UserId::Integer(1), connection_id)
            .await
    );
    assert!(
        manager.has_room_departure_grace_for_test(room.uuid()).await,
        "the last departure should hand the empty room to the grace"
    );

    // the reconnecting client presents the uuid it left, which is still current
    assert!(
        try_manager_join_user(&manager, room.uuid(), 1)
            .await
            .is_ok(),
        "a room inside its departure grace should still admit its user"
    );
    assert!(
        !manager.has_room_departure_grace_for_test(room.uuid()).await,
        "a successful rejoin should clear the idle deadline"
    );

    manager.check_expired_room_reservations().await;

    assert!(
        manager.get_by_uuid(room.uuid()).await.is_some(),
        "a reaper pass after the rejoin must leave the occupied room alone"
    );
    assert_eq!(
        manager.room_gauges().await,
        RoomGaugeValues {
            rooms: 1,
            users: 1,
            ..RoomGaugeValues::default()
        }
    );
}

// The departure blocks its worker on the held lifecycle mutex. A second worker
// lets the join run alongside the departure's release.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_join_racing_the_last_departure_release_keeps_the_room() {
    let manager = Arc::new(RoomManager::for_test_with_reservation_ttl(
        real_adapter(),
        LONG_EXPIRATION,
    ));
    let room = serve_test_room(&manager, "issuer-departure-release-race").await;
    let (sender, mut receiver) = test_sender();
    let connection_id = manager
        .join_user(
            room.uuid(),
            JoinUserRequest {
                user_id: UserId::Integer(1),
                label: None,
                permissions: UserPermissions::default(),
                sender,
                mid_reuse: true,
            },
        )
        .await
        .expect("the departing user should join")
        .connection_id;
    let lifecycle = manager
        .room_lifecycle_for_test(room.uuid())
        .await
        .expect("the served room should be current");

    let held_state = room.test_api().hold_state().await;
    let departure = {
        let manager = Arc::clone(&manager);
        let room_id = room.uuid().to_owned();
        tokio::spawn(async move {
            manager
                .close_session(&room_id, &UserId::Integer(1), connection_id)
                .await
        })
    };
    manager
        .wait_for_room_mutations_for_test(room.uuid(), 1)
        .await;

    // The departure parks in its lease release once it has read the room
    // empty. No await may run until the hold drops.
    let held_lifecycle = lifecycle.hold_for_test();
    drop(held_state);
    // The close follows the departure's policy turn, whose room state reads
    // could pass the probes below. Only the emptiness read comes after it.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !iter::from_fn(|| receiver.try_recv().ok()).any(|outbound| {
        matches!(
            outbound,
            UserOutbound::Close(UserCloseReason::RemovedByRuntime)
        )
    }) {
        assert!(
            Instant::now() < deadline,
            "the departure should close its user"
        );
        thread::yield_now();
    }
    let departure_holds_empty_state = || {
        // A separate statement drops the probe's read guard before `try_write`.
        let empty = room
            .state
            .try_read()
            .is_ok_and(|state| state.users.is_empty());
        empty && room.state.try_write().is_err()
    };
    // An emptiness read that ends before the release is transient. Only a
    // guard that spans the parked release survives consecutive probes.
    let mut held_probes = 0;
    while held_probes < 3 {
        assert!(
            Instant::now() < deadline,
            "the departure should keep the room state it read empty until its release"
        );
        held_probes = if departure_holds_empty_state() {
            held_probes + 1
        } else {
            0
        };
        thread::sleep(Duration::from_millis(1));
    }
    let join = {
        let manager = Arc::clone(&manager);
        let room = Arc::clone(&room);
        tokio::spawn(async move { manager_join_user(&manager, &room, 2).await })
    };
    drop(held_lifecycle);

    assert!(departure.await.expect("departure task should not panic"));
    join.await.expect("join task should not panic");
    assert!(
        !manager.has_room_departure_grace_for_test(room.uuid()).await,
        "the joined room must not keep a departure grace"
    );
    assert_eq!(
        manager.room_gauges().await,
        RoomGaugeValues {
            rooms: 1,
            users: 1,
            ..RoomGaugeValues::default()
        }
    );
}

#[tokio::test]
async fn serving_a_room_in_its_departure_grace_restores_its_reservation() {
    const ISSUER: &str = "issuer-grace-renewal";

    let manager = RoomManager::for_test_with_reservation_ttl(real_adapter(), LONG_EXPIRATION);
    let room = serve_test_room(&manager, ISSUER).await;
    let connection_id = manager_join_user(&manager, &room, 1).await;
    assert!(
        manager
            .close_session(room.uuid(), &UserId::Integer(1), connection_id)
            .await
    );

    assert_eq!(
        serve_test_room(&manager, ISSUER).await.uuid(),
        room.uuid(),
        "a matching `/v1/channel` request should return the room it reserved"
    );
    assert!(
        !manager.has_room_departure_grace_for_test(room.uuid()).await,
        "provisioning should replace the departure grace it found"
    );
    assert!(
        manager
            .has_room_reservation_deadline_for_test(room.uuid())
            .await,
        "the replacement deadline should be a fresh reservation"
    );

    // the grace the room entered is gone, so only the reservation can reap it
    manager.check_expired_room_reservations().await;
    assert!(manager.get_by_uuid(room.uuid()).await.is_some());

    manager_join_user(&manager, &room, 1).await;

    assert!(
        !manager
            .has_room_reservation_deadline_for_test(room.uuid())
            .await,
        "the join that follows renewal should clear the restored deadline"
    );
}

#[tokio::test]
async fn a_zero_departure_grace_removes_the_empty_room_immediately() {
    let manager = RoomManager::for_test_with_departure_grace(real_adapter(), Duration::ZERO);
    let room = serve_test_room(&manager, "issuer-zero-grace").await;
    let connection_id = manager_join_user(&manager, &room, 1).await;

    assert!(
        manager
            .close_session(room.uuid(), &UserId::Integer(1), connection_id)
            .await
    );

    assert!(
        manager.get_by_uuid(room.uuid()).await.is_none(),
        "a zero grace should restore removal by the departure that empties the room"
    );
    assert_eq!(manager.room_gauges().await, RoomGaugeValues::default());
}

#[tokio::test]
async fn an_administrative_disconnect_removes_a_room_awaiting_collection() {
    let manager = RoomManager::for_test_with_reservation_ttl(real_adapter(), LONG_EXPIRATION);
    let room = serve_test_room(&manager, "issuer-grace-disconnect").await;
    let connection_id = manager_join_user(&manager, &room, 1).await;
    assert!(
        manager
            .close_session(room.uuid(), &UserId::Integer(1), connection_id)
            .await
    );
    assert!(manager.has_room_departure_grace_for_test(room.uuid()).await);

    // the departed user has no session left, so this disconnect only confirms
    // that the room is empty
    manager
        .disconnect_users(room.uuid(), slice::from_ref(&UserId::Integer(1)))
        .await;

    assert!(
        manager.get_by_uuid(room.uuid()).await.is_none(),
        "an administrative disconnect should bypass a grace already awaiting collection"
    );
    assert_eq!(manager.room_gauges().await, RoomGaugeValues::default());
}

#[tokio::test(flavor = "current_thread")]
async fn room_destroyed_event_waits_for_collection_after_the_departure_grace() {
    let _guard = capture().await;
    let manager = RoomManager::for_test_with_reservation_ttl(real_adapter(), LONG_EXPIRATION);
    let room = serve_test_room(&manager, "issuer-grace-events").await;
    let connection_id = manager_join_user(&manager, &room, 1).await;

    assert!(
        manager
            .close_session(room.uuid(), &UserId::Integer(1), connection_id)
            .await
    );
    assert_no_event(
        telemetry_event::ROOM_DESTROYED,
        &[("room_id", Value::from(room.uuid()))],
    );

    assert!(
        manager
            .expire_room_departure_grace_now_for_test(room.uuid())
            .await
    );
    // `assert_exact` requires exactly one matching event, so a reaper that
    // re-logged every tick would fail here
    manager.check_expired_room_reservations().await;
    manager.check_expired_room_reservations().await;

    assert_exact(
        telemetry_event::ROOM_DESTROYED,
        &[("room_id", Value::from(room.uuid()))],
    );
    assert_no_event(
        telemetry_event::ROOM_RESERVATION_EXPIRED,
        &[("room_id", Value::from(room.uuid()))],
    );
}
