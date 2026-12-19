#![allow(
    clippy::expect_used,
    clippy::panic,
    reason = "batch regressions fail loudly when room setup or obligation diagnostics are missing"
)]

use std::{
    net::Ipv4Addr,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
    time::Duration,
};

use o_sfu_model::{UserId, UserInfo, UserPermissions};
use o_sfu_telemetry::metrics::RuntimeMetrics;
use o_sfu_transport::{
    TransportMediaId, TransportSessionHealth, TransportSessionKey, TransportTeardown,
    test_support as transport_test,
};
use tokio::{task, time};

use super::{super::transport::RoomTransportPlan, PublicationEffects, RoomEffects};
use crate::{
    ConnectionId, MediaWorkerId, RoomInstanceId,
    engine::room::{
        Room, RoomConfig, RoomManager, UserCloseReason, UserOutbound, UserOutboundReceiver,
        UserOutboundSender,
        media_graph::{ConsumerSetupOrigin, PublishCommit, ReceiverRouteCommit, ReceiverRouteWork},
        state::{ConnectionCloseCommit, JoinCommit, LifecycleEffects},
    },
};

#[tokio::test]
async fn dropping_signaling_or_policy_only_batch_diagnoses_unfinished_room_effects() {
    let fixture = BatchFixture::new().await;
    let presence = fixture
        .room
        .state
        .write()
        .await
        .apply_presence_update(
            &fixture.user_id,
            fixture.connection_id,
            &UserInfo {
                is_deaf: Some(true),
                ..UserInfo::default()
            },
        )
        .expect("current user presence should commit");
    assert_unfinished_room_effects(RoomEffects::from(presence));
    for start_execution in [false, true] {
        let effects = RoomEffects::from(ReceiverRouteCommit {
            work: ReceiverRouteWork::default(),
            origin: ConsumerSetupOrigin::Subscribe,
            track_snapshots: Vec::new(),
        });
        if start_execution {
            assert_unfinished_room_effects(effects.execute(&fixture.room));
        } else {
            assert_unfinished_room_effects(effects);
        }
    }
}

#[test]
fn dropping_publication_wrapper_preserves_room_effects_obligation() {
    assert_unfinished_room_effects(PublicationEffects::from(PublishCommit {
        receiver_route_work: ReceiverRouteWork::default(),
        presence: None,
    }));
}

#[test]
fn empty_room_effects_have_no_completion_obligation() {
    drop(RoomEffects::default());
}

#[test]
fn dropping_batch_with_absorbed_transport_work_reports_room_effects() {
    let session = TransportSessionKey::new(
        RoomInstanceId::from_raw(1),
        MediaWorkerId::from_raw(0),
        ConnectionId::from_raw(1),
        UserId::Integer(1),
    );
    let stale_close = RoomEffects::from(ConnectionCloseCommit::StalePlacement {
        session_teardown: TransportTeardown::close_session(session.clone()),
    });
    assert_unfinished_room_effects(stale_close);

    let join_with_replacement = RoomEffects::from(JoinCommit {
        effects: LifecycleEffects::default(),
        transport_session_key: session.clone(),
        transport_plan: RoomTransportPlan::from_teardown([TransportTeardown::close_session(
            session,
        )]),
    });
    assert_unfinished_room_effects(join_with_replacement);
}

#[tokio::test]
async fn close_batch_completes_output_and_teardown_obligations() {
    let mut fixture = BatchFixture::new().await;
    let commit = fixture
        .room
        .state
        .write()
        .await
        .close_connection(&fixture.user_id, fixture.connection_id)
        .expect("current connection should close");
    RoomEffects::from(commit).execute(&fixture.room).await;
    assert!(matches!(
        fixture.outbound.try_recv(),
        Ok(UserOutbound::Close(UserCloseReason::RemovedByRuntime))
    ));
    assert!(fixture.outbound.try_recv().is_err());
    assert!(!fixture.room.test_api().has_session(&fixture.user_id).await);
}

#[tokio::test]
async fn cancelling_after_transport_teardown_keeps_room_effects_obligation() {
    let mut fixture = BatchFixture::new().await;
    let media_transport = &fixture.room.media_transport;
    let session = fixture
        .room
        .transport_user_key(&fixture.user_id, fixture.connection_id)
        .await;
    media_transport
        .create_initial_session_offer("room-effects-obligation", &session, true)
        .await
        .expect("test session should create an initial offer");
    media_transport
        .test_api()
        .set_session_transport_health(&session, TransportSessionHealth::Disconnected);
    assert_eq!(
        media_transport.session_transport_health(&session),
        Some(TransportSessionHealth::Disconnected)
    );
    let commit = fixture
        .room
        .state
        .write()
        .await
        .close_connection(&fixture.user_id, fixture.connection_id)
        .expect("current connection should close");
    let _policy_guard = fixture.room.lock_source_policy().await;
    let mut execution = Box::pin(RoomEffects::from(commit).execute(&fixture.room));
    time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            () = execution.as_mut() => panic!("the policy lock should keep room effects pending"),
            () = async {
                while media_transport.session_transport_health(&session).is_some() {
                    task::yield_now().await;
                }
                assert!(
                    media_transport
                        .test_api()
                        .transport_media_mid(&session, TransportMediaId::new(1))
                        .await
                        .expect("worker observation should complete")
                        .is_none()
                );
            } => {}
        }
    })
    .await
    .expect("session teardown should finish while policy remains locked");
    // The worker round trip follows CloseSession's acknowledgement. Poll again
    // so only the room batch remains unfinished at the source-policy lock.
    assert!(futures_util::poll!(execution.as_mut()).is_pending());
    assert!(fixture.outbound.try_recv().is_err());
    assert_unfinished_room_effects(execution);
}

fn assert_unfinished_room_effects(value: impl Sized) {
    let panic = catch_unwind(AssertUnwindSafe(|| drop(value)))
        .expect_err("dropping pending room effects should diagnose their obligation");
    let message = panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied());
    assert!(message.is_some_and(|message| {
        message.contains("unfinished lifecycle obligation: room effects")
    }));
}

struct BatchFixture {
    room: Arc<Room>,
    user_id: UserId,
    connection_id: ConnectionId,
    outbound: UserOutboundReceiver,
}

impl BatchFixture {
    async fn new() -> Self {
        let media_transport = transport_test::test_media_transport(4);
        let room = RoomManager::for_test(media_transport)
            .serve_room(
                "room-effects-obligation",
                b"room".to_vec().into(),
                &RoomConfig::default(),
                Ipv4Addr::LOCALHOST.into(),
            )
            .await
            .expect("test room should be served");
        let (sender, outbound) =
            UserOutboundSender::channel(128, Arc::new(RuntimeMetrics::default()));
        let user_id = UserId::Integer(1);
        let connection_id = room
            .test_api()
            .join_user(user_id.clone(), None, UserPermissions::default(), sender)
            .await
            .expect("test user should join");
        Self {
            room,
            user_id,
            connection_id,
            outbound,
        }
    }
}
