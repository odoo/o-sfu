#![allow(
    clippy::panic,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    reason = "test assertions use panic, unwrap, expect, and direct indexing for clear failure messages"
)]

mod upload_demand;

use std::{collections::BTreeMap, sync::Arc};

use o_sfu_model::{UserId, VideoLayoutIntent};
use o_sfu_router::{
    MediaKind as RouterMediaKind, RouterId,
    negotiation::derive_consumable_rtp_parameters,
    rtp::{MediaStream, Mid, Rid, Ssrc},
    test_support::rtp_samples::{
        sample_client_rtp_capabilities, sample_simulcast_video_rtp_parameters,
        sample_three_layer_simulcast_video_rtp_parameters, sample_video_rtp_parameters,
    },
};
use o_sfu_telemetry::metrics::RuntimeMetrics;
use o_sfu_transport::{
    MediaTransport, SessionUploadEncoding, TransportConsumerRoute, TransportMediaId,
    TransportSessionKey,
    test_support::{test_media_transport, test_rtc_port_range},
};

use super::{
    ConsumerRouteTarget, ConsumerSetupOrigin, ConsumerSetupOutcome, DeclaredConsumerSetup,
    PendingConsumerSetup, ReceiverRouteWork, SubscriptionKey, ValidatedPublish,
    subscription::ReceiverRouteScope,
};
use crate::{
    Bitrate, ConnectionId, MediaWorkerId, RoomInstanceId, RoomMediaLimits, VideoAdaptationTuning,
    engine::{
        director::RouteAllocation,
        room::{
            RoomAdmissionPolicy, RoomRuntimeContext, RouterPlacement, UserOutboundSender,
            state::{ConnectionCloseCommit, RoomState},
            test_support::ConsumerRouteState,
        },
        source_model::{
            PolicyPauseReason, PublishedSourceId, SourceEncodingDescriptor,
            SourceSubscriptionIntent, UploadLayerPolicyRole, UserStreamId,
            test_support::{
                TestSourceKind, TestSubscriptionStates, source_kind_for_stream_id,
                source_publish_intent_for_source, stream_id_for_source,
                subscription_intents_from_test_states,
            },
        },
    },
};

impl PendingConsumerSetup {
    pub(crate) fn declared(self, media: TransportMediaId) -> DeclaredConsumerSetup {
        let route = self.target.transport_consumer_route(media);
        DeclaredConsumerSetup {
            pending: self,
            route,
        }
    }
}

impl RoomState {
    pub(in crate::engine::room) fn plan_receiver_route_work(
        &mut self,
        user_id: &UserId,
        connection_id: ConnectionId,
        target_user_id: &UserId,
        intents: &BTreeMap<UserStreamId, SourceSubscriptionIntent>,
    ) -> ReceiverRouteWork {
        self.apply_receiver_intent(user_id, connection_id, target_user_id, intents)
            .map(|commit| commit.work)
            .unwrap_or_default()
    }

    /// Returns no setup for a current user without negotiated capabilities.
    pub(in crate::engine::room) fn plan_missing_consumers(
        &mut self,
        user_id: &UserId,
        connection_id: ConnectionId,
    ) -> Option<Vec<PendingConsumerSetup>> {
        let user = self.user_for_connection(user_id, connection_id)?;
        if user.parsed_client_rtp_capabilities.is_none() {
            return Some(Vec::new());
        }
        let ReceiverRouteWork { setups, .. } =
            self.plan_missing_receiver_routes(ReceiverRouteScope::Receiver(user_id, connection_id));
        Some(setups)
    }
}

impl ConsumerRouteTarget {
    pub(in crate::engine::room) fn for_test(
        transport_route: TransportConsumerRoute,
        stream_id: UserStreamId,
        kind: RouterMediaKind,
    ) -> Self {
        Self::new(transport_route, stream_id, kind)
    }
}

fn test_state() -> RoomState {
    test_state_with_media_limits(RoomMediaLimits::default())
}

fn test_state_with_media_limits(media_limits: RoomMediaLimits) -> RoomState {
    let runtime_context = RoomRuntimeContext::new(RoomInstanceId::from_raw(0), PRIMARY_ROUTER);
    RoomState::new(
        &runtime_context,
        RoomAdmissionPolicy::new(4),
        media_limits,
        VideoAdaptationTuning::default(),
        sample_client_rtp_capabilities(),
    )
}

fn test_sender() -> UserOutboundSender {
    UserOutboundSender::channel(128, Arc::new(RuntimeMetrics::default())).0
}

const PRIMARY_ROUTER: RouterId = RouterId(1);

fn primary_placement() -> RouterPlacement {
    RouterPlacement {
        router: PRIMARY_ROUTER,
        media_worker: MediaWorkerId::from_raw(0),
    }
}

/// Joins a new user, whose join plan holds no teardown.
fn join_test_user(state: &mut RoomState, user_id: &UserId) -> ConnectionId {
    state
        .apply_join_on_placement(user_id, test_sender(), primary_placement())
        .expect("test user should join")
        .transport_session_key
        .connection_id()
}

fn teardown_transport() -> MediaTransport {
    test_media_transport(1, test_rtc_port_range()).expect("test transport should build")
}

/// Replaces a joined user's connection and tears down the replaced session.
async fn rejoin_test_user(
    state: &mut RoomState,
    user_id: &UserId,
    media_transport: &MediaTransport,
) -> ConnectionId {
    let commit = state
        .apply_join_on_placement(user_id, test_sender(), primary_placement())
        .expect("test user should rejoin");
    commit
        .transport_plan
        .execute_teardown(media_transport)
        .await;
    commit.transport_session_key.connection_id()
}

fn set_test_user_ready(state: &mut RoomState, user_id: &UserId) -> ConnectionId {
    let connection_id = state
        .user_connection_id(user_id)
        .expect("user should have a connection id");
    assert!(
        state
            .set_user_negotiated(user_id, connection_id, sample_client_rtp_capabilities())
            .is_some()
    );
    connection_id
}

fn scalable_video_states(active: bool) -> TestSubscriptionStates {
    TestSubscriptionStates {
        scalable_video: Some(active),
        audio_detector: None,
        readable_video: None,
        ..TestSubscriptionStates::default()
    }
}

fn test_upload_encodings() -> Vec<SessionUploadEncoding> {
    vec![
        SessionUploadEncoding {
            rid: "lo".to_owned(),
            max_bitrate: Some(Bitrate::from_kbps(180)),
            resolution_scale: Some(4),
            max_framerate: Some(15),
        },
        SessionUploadEncoding {
            rid: "hi".to_owned(),
            max_bitrate: Some(Bitrate::from_kbps(950)),
            resolution_scale: Some(1),
            max_framerate: None,
        },
    ]
}

fn assert_upload_profile_metadata(encodings: &[&SourceEncodingDescriptor]) {
    assert_eq!(encodings[0].resolution_scale(), Some(4));
    assert_eq!(encodings[0].max_framerate(), Some(15));
    assert_eq!(
        encodings[0].policy_role(),
        Some(UploadLayerPolicyRole::Thumbnail)
    );
    assert_eq!(encodings[1].resolution_scale(), Some(1));
    assert_eq!(encodings[1].max_framerate(), None);
    assert_eq!(
        encodings[1].policy_role(),
        Some(UploadLayerPolicyRole::Featured)
    );
}

fn install_test_consumer_route(
    state: &mut RoomState,
    producer_user_id: &UserId,
    consumer_user_id: &UserId,
) -> (SubscriptionKey, ConnectionId) {
    join_test_user(state, producer_user_id);
    join_test_user(state, consumer_user_id);
    let consumer_connection_id = set_test_user_ready(state, consumer_user_id);
    commit_test_publication(
        state,
        producer_user_id,
        TestSourceKind::ScalableVideo,
        TransportMediaId::new(1),
    );
    let route_key = SubscriptionKey::new(
        consumer_user_id,
        producer_user_id,
        &stream_id_for_source(TestSourceKind::ScalableVideo),
    );
    let mut setups = state
        .plan_missing_consumers(consumer_user_id, consumer_connection_id)
        .expect("consumer session should exist");
    assert_eq!(setups.len(), 1);
    let setup = setups.pop().expect("consumer setup should be planned");
    assert!(matches!(
        commit_setup_with_media(state, setup, TransportMediaId::new(2)),
        ConsumerSetupOutcome::Committed { .. }
    ));
    (route_key, consumer_connection_id)
}

fn commit_test_publication_with_rtp(
    state: &mut RoomState,
    user_id: &UserId,
    connection_id: ConnectionId,
    stream_type: TestSourceKind,
    consumable_rtp_parameters: MediaStream,
    transport_media_id: TransportMediaId,
) -> PublishedSourceId {
    let intent = source_publish_intent_for_source(stream_type);
    state
        .topology
        .commit_publication(
            ValidatedPublish {
                session_key: state.transport_user_key(user_id, connection_id),
                intent,
            },
            consumable_rtp_parameters,
            &[],
            transport_media_id,
        )
        .expect("test publication should commit")
}

fn commit_test_publication(
    state: &mut RoomState,
    user_id: &UserId,
    stream_type: TestSourceKind,
    transport_media_id: TransportMediaId,
) -> PublishedSourceId {
    let connection_id = state
        .user_connection_id(user_id)
        .expect("publisher user should have a connection id");
    commit_test_publication_with_rtp(
        state,
        user_id,
        connection_id,
        stream_type,
        sample_video_rtp_parameters(None, 77_777),
        transport_media_id,
    )
}

fn commit_test_video_publication(
    state: &mut RoomState,
    user_id: &UserId,
    stream_type: TestSourceKind,
    transport_media_id: TransportMediaId,
    ssrc: u32,
) -> PublishedSourceId {
    let connection_id = state
        .user_connection_id(user_id)
        .expect("publisher should have a connection id");
    let consumable_rtp_parameters = derive_consumable_rtp_parameters(
        &sample_video_rtp_parameters(None, ssrc),
        state.topology.router().rtp_capabilities(),
    )
    .expect("publisher RTP parameters should derive consumable router parameters");
    commit_test_publication_with_rtp(
        state,
        user_id,
        connection_id,
        stream_type,
        consumable_rtp_parameters,
        transport_media_id,
    )
}

fn pending_consumer_setup() -> (
    RoomState,
    UserId,
    UserId,
    ConnectionId,
    UserStreamId,
    PendingConsumerSetup,
) {
    let mut state = test_state();
    let publisher_user_id = UserId::Integer(1);
    let subscriber_user_id = UserId::Integer(2);
    let stream_id = stream_id_for_source(TestSourceKind::ScalableVideo);

    join_test_user(&mut state, &publisher_user_id);
    join_test_user(&mut state, &subscriber_user_id);

    let subscriber_connection_id = set_test_user_ready(&mut state, &subscriber_user_id);
    commit_test_video_publication(
        &mut state,
        &publisher_user_id,
        TestSourceKind::ScalableVideo,
        TransportMediaId::new(10),
        22_222,
    );
    let mut planned_setups = state
        .plan_missing_consumers(&subscriber_user_id, subscriber_connection_id)
        .expect("subscriber session should exist");
    assert_eq!(planned_setups.len(), 1);
    let setup = planned_setups.pop().expect("setup should be planned");

    (
        state,
        publisher_user_id,
        subscriber_user_id,
        subscriber_connection_id,
        stream_id,
        setup,
    )
}

fn commit_setup_with_media(
    state: &mut RoomState,
    setup: PendingConsumerSetup,
    media: TransportMediaId,
) -> ConsumerSetupOutcome {
    let setup = setup.declared(media);
    state.commit_declared_consumer_setup(setup, ConsumerSetupOrigin::Subscribe)
}

fn commit_setup(state: &mut RoomState, setup: PendingConsumerSetup) -> ConsumerSetupOutcome {
    commit_setup_with_media(state, setup, TransportMediaId::new(20))
}

#[test]
fn offer_reads_the_committed_tracks_at_the_newest_revision() {
    let (mut state, _, subscriber, connection, stream, setup) = pending_consumer_setup();
    assert!(
        state
            .committed_remote_tracks(&subscriber, connection)
            .tracks
            .is_empty(),
        "a consumer the room has not committed is not listed for an offer"
    );

    let ConsumerSetupOutcome::Committed { track_snapshot, .. } = commit_setup(&mut state, setup)
    else {
        panic!("current room state should accept the setup");
    };
    assert!(track_snapshot.requires_negotiation);
    let [track] = track_snapshot.tracks.as_slice() else {
        panic!("the commit should list its track");
    };
    assert_eq!(track.consumer_media, TransportMediaId::new(20));
    assert_eq!(track.stream_id, stream);

    // The session drops a queued snapshot no newer than the tracks of its offer.
    let offered = state.committed_remote_tracks(&subscriber, connection);
    assert_eq!(offered.tracks, track_snapshot.tracks);
    assert_eq!(offered.revision, track_snapshot.revision);
    assert!(!offered.requires_negotiation);
}

#[tokio::test]
async fn stale_replaced_connection_cannot_update_download_state() {
    let mut state = test_state();
    let producer_user_id = UserId::Integer(1);
    let consumer_user_id = UserId::Integer(2);

    let (route_key, stale_connection_id) =
        install_test_consumer_route(&mut state, &producer_user_id, &consumer_user_id);

    rejoin_test_user(&mut state, &consumer_user_id, &teardown_transport()).await;

    let intents = subscription_intents_from_test_states(&scalable_video_states(false));
    state.plan_receiver_route_work(
        &consumer_user_id,
        stale_connection_id,
        &producer_user_id,
        &intents,
    );
    assert!(
        state
            .topology
            .route_graph()
            .intent(&route_key)
            .active()
            .unwrap_or(true),
        "stale subscription updates must not overwrite the replacement user's stored preferences"
    );
    assert_eq!(
        state.topology.media_counts().subscriptions,
        0,
        "replacement join should clear stale consumer routes"
    );
}

#[test]
fn stored_intent_attaches_before_readiness_then_reserves_setup() {
    let mut state = test_state();
    let publisher = UserId::Integer(1);
    let receiver = UserId::Integer(2);
    let receiver_connection = join_test_user(&mut state, &receiver);
    let intent = source_publish_intent_for_source(TestSourceKind::ScalableVideo);
    let intents = subscription_intents_from_test_states(&scalable_video_states(false));
    let stored = state
        .apply_receiver_intent(&receiver, receiver_connection, &publisher, &intents)
        .expect("current receiver should store intent");
    assert!(matches!(stored.origin, ConsumerSetupOrigin::Subscribe));
    assert!(stored.track_snapshots.is_empty());
    let publisher_connection = join_test_user(&mut state, &publisher);
    assert!(
        state
            .set_user_negotiated(
                &publisher,
                publisher_connection,
                sample_client_rtp_capabilities()
            )
            .is_some()
    );
    let publish = state
        .validate_publish(&publisher, publisher_connection, &intent)
        .expect("ready publisher should validate");
    let rtp = derive_consumable_rtp_parameters(
        &sample_video_rtp_parameters(None, 22_222),
        state.topology.router().rtp_capabilities(),
    )
    .expect("publisher RTP parameters should be consumable");
    let commit = state
        .commit_publish_reservation(publish, rtp, &[], TransportMediaId::new(10))
        .expect("publication should commit");
    assert!(commit.receiver_route_work.setups.is_empty());
    let source_id = state
        .topology
        .published_source_id(&publisher, publisher_connection, intent.stream_id())
        .expect("publication should be current");
    assert_eq!(
        state
            .topology
            .source_allocation_for_test(&receiver, source_id),
        Some(RouteAllocation::default())
    );
    assert!(
        !state
            .topology
            .route_graph()
            .intent(&SubscriptionKey::new(
                &receiver,
                &publisher,
                intent.stream_id()
            ))
            .is_active()
    );
    assert_eq!(
        state.set_user_negotiated(
            &receiver,
            receiver_connection,
            sample_client_rtp_capabilities()
        ),
        Some(true)
    );
    let readiness = state
        .refresh_consumer_readiness(&receiver, receiver_connection, &[])
        .expect("receiver should remain current");
    assert!(matches!(readiness.origin, ConsumerSetupOrigin::Readiness));
    assert_eq!(readiness.work.setups.len(), 1);
}

#[test]
fn missing_consumer_setup_applies_video_cap_before_transport() {
    let mut state = test_state_with_media_limits(RoomMediaLimits::try_new(4, 1).unwrap());
    let publisher = UserId::Integer(1);
    let receiver = UserId::Integer(2);
    join_test_user(&mut state, &publisher);
    join_test_user(&mut state, &receiver);
    let receiver_connection = set_test_user_ready(&mut state, &receiver);
    let scalable = commit_test_video_publication(
        &mut state,
        &publisher,
        TestSourceKind::ScalableVideo,
        TransportMediaId::new(10),
        22_222,
    );
    let readable = commit_test_video_publication(
        &mut state,
        &publisher,
        TestSourceKind::ReadableVideo,
        TransportMediaId::new(11),
        33_333,
    );
    let setups = state
        .plan_missing_consumers(&receiver, receiver_connection)
        .expect("receiver should remain current");
    assert_eq!(setups.len(), 2);
    let declared_active = |source_id| {
        setups
            .iter()
            .find(|setup| setup.target.source_id == source_id)
            .expect("published source should have a setup")
            .reservation
            .declared_activity()
            .is_active()
    };
    assert!(declared_active(readable));
    assert!(!declared_active(scalable));
    assert_eq!(
        state
            .topology
            .source_allocation_for_test(&receiver, scalable)
            .expect("pending route should retain its allocation")
            .pause_reason(),
        Some(PolicyPauseReason::VideoDownloadLimit)
    );
}

#[test]
fn consumer_setup_commit_uses_latest_room_state() {
    let (
        mut state,
        publisher_user_id,
        subscriber_user_id,
        subscriber_connection_id,
        stream_id,
        mut setup,
    ) = pending_consumer_setup();
    let target_session = &setup.target.session;
    let target_worker = MediaWorkerId::from_raw(1);
    setup.target.session = TransportSessionKey::new(
        target_session.room_instance_id(),
        target_worker,
        target_session.connection_id(),
        target_session.user_id().clone(),
    );

    let publisher_connection_id = state
        .user_connection_id(&publisher_user_id)
        .expect("publisher should have a connection id");
    let source_id = state
        .topology
        .published_source_id(&publisher_user_id, publisher_connection_id, &stream_id)
        .expect("published source should exist");
    assert!(
        state
            .topology
            .set_published_source_activity(source_id, publisher_connection_id, false)
            .is_some()
    );

    let intents = subscription_intents_from_test_states(&scalable_video_states(false));
    let change = state.plan_receiver_route_work(
        &subscriber_user_id,
        subscriber_connection_id,
        &publisher_user_id,
        &intents,
    );
    assert!(change.setups.is_empty());

    let ConsumerSetupOutcome::Committed {
        track_snapshot: snapshot,
        transport_activity_update,
        ..
    } = commit_setup(&mut state, setup)
    else {
        panic!("current room state should still accept the setup");
    };
    assert!(snapshot.tracks.iter().any(|track| !track.producer_active));
    let transport_activity_update =
        transport_activity_update.expect("transport declaration should be corrected");
    assert!(!transport_activity_update);
    assert_eq!(
        state.consumer_route_state(&subscriber_user_id, &publisher_user_id, &stream_id),
        Some(ConsumerRouteState::Inactive)
    );
}

#[test]
fn consumer_setup_commit_releases_stale_receiver_plan() {
    let (
        mut state,
        _publisher_user_id,
        subscriber_user_id,
        _subscriber_connection_id,
        _stream_id,
        setup,
    ) = pending_consumer_setup();
    assert_eq!(state.topology.media_counts().subscriptions, 1);

    state
        .users
        .get_mut(&subscriber_user_id)
        .expect("subscriber should exist")
        .connection_id = ConnectionId::from_raw(900);
    let ConsumerSetupOutcome::Released(..) = commit_setup(&mut state, setup) else {
        panic!("stale receiver setup should be released");
    };

    assert_eq!(state.topology.media_counts().subscriptions, 0);
}

#[test]
fn consumer_setup_commit_releases_stale_publication_plan() {
    let (
        mut state,
        publisher_user_id,
        _subscriber_user_id,
        _subscriber_connection_id,
        stream_id,
        setup,
    ) = pending_consumer_setup();
    assert_eq!(state.topology.media_counts().subscriptions, 1);

    let source_id = state
        .topology
        .sources()
        .id_for_owner_stream(&publisher_user_id, &stream_id)
        .expect("publisher source should exist");
    assert!(state.topology.remove_source_for_test(source_id));
    let ConsumerSetupOutcome::Released(..) = commit_setup(&mut state, setup) else {
        panic!("stale producer setup should be released");
    };

    assert_eq!(state.topology.media_counts().subscriptions, 0);
}

#[test]
fn commit_publish_reservation_registers_all_source_encodings() {
    let mut state = test_state();
    let user_id = UserId::Integer(1);

    join_test_user(&mut state, &user_id);
    let connection_id = set_test_user_ready(&mut state, &user_id);

    let consumable_rtp_parameters = derive_consumable_rtp_parameters(
        &sample_simulcast_video_rtp_parameters(Some("camera-0")),
        state.topology.router().rtp_capabilities(),
    )
    .expect("simulcast RTP parameters should derive consumable router parameters");
    let validated_publish = state
        .validate_publish(
            &user_id,
            connection_id,
            &source_publish_intent_for_source(TestSourceKind::ScalableVideo),
        )
        .expect("publish descriptor should validate once the user is publish-ready");
    let transport_media_id = TransportMediaId::new(101);
    let upload_encodings = test_upload_encodings();

    assert!(
        state
            .commit_publish_reservation(
                validated_publish,
                consumable_rtp_parameters,
                &upload_encodings,
                transport_media_id,
            )
            .is_some()
    );

    let source_id = state
        .inspect_source_id_for_transport_media_id(transport_media_id)
        .expect("transport media should resolve to the committed source");
    let source = state
        .topology
        .sources()
        .source(source_id)
        .map(|source| &source.descriptor)
        .expect("source registry should own the committed source");
    assert_eq!(source.owner().user_id(), &user_id);
    assert_eq!(
        source_kind_for_stream_id(source.stream_id()),
        Some(TestSourceKind::ScalableVideo)
    );
    assert_eq!(source.mid().map(Mid::as_str), Some("camera-0"));
    let encodings = source.encodings().collect::<Vec<_>>();
    assert_eq!(encodings.len(), 2);
    assert_eq!(encodings[0].rid().map(Rid::as_str), Some("lo"));
    assert_eq!(encodings[1].rid().map(Rid::as_str), Some("hi"));
    assert_eq!(encodings[0].primary_ssrc(), Some(Ssrc::new(31_001)));
    assert_eq!(encodings[1].primary_ssrc(), Some(Ssrc::new(31_002)));
    assert_eq!(encodings[0].max_bitrate(), Some(Bitrate::from_kbps(150)));
    assert_eq!(encodings[1].max_bitrate(), Some(Bitrate::from_kbps(900)));
    assert_upload_profile_metadata(&encodings);
    assert_eq!(
        state
            .inspect_source_encoding_ids_for_transport_media_id(transport_media_id)
            .expect("transport media should resolve to source encoding ids"),
        encodings
            .iter()
            .map(|encoding| encoding.encoding_id())
            .collect::<Vec<_>>()
    );
}

#[test]
fn publication_preserves_negotiated_upload_roles() {
    let mut upload_encodings = test_upload_encodings();
    upload_encodings.insert(
        1,
        SessionUploadEncoding {
            rid: "mid".to_owned(),
            max_bitrate: Some(Bitrate::from_kbps(450)),
            resolution_scale: Some(2),
            max_framerate: None,
        },
    );
    for expected in [
        &[
            ("lo", 4, UploadLayerPolicyRole::DegradedThumbnail),
            ("mid", 2, UploadLayerPolicyRole::Thumbnail),
            ("hi", 1, UploadLayerPolicyRole::Featured),
        ][..],
        &[("mid", 2, UploadLayerPolicyRole::Thumbnail)],
    ] {
        let mut state = test_state();
        let user_id = UserId::Integer(1);
        join_test_user(&mut state, &user_id);
        let connection_id = set_test_user_ready(&mut state, &user_id);
        let offered = sample_three_layer_simulcast_video_rtp_parameters(Some("camera-0"));
        let accepted_rid = |rid: &str| expected.iter().any(|(accepted, _, _)| *accepted == rid);
        let parameters = MediaStream::new(
            offered.formats().cloned().collect(),
            offered.header_extensions().cloned().collect(),
            offered
                .bindings()
                .filter(|binding| binding.rid().is_some_and(accepted_rid))
                .cloned()
                .collect(),
        );
        let parameters = derive_consumable_rtp_parameters(
            &parameters,
            state.topology.router().rtp_capabilities(),
        )
        .expect("accepted RID publication should negotiate");
        let publish = state
            .validate_publish(
                &user_id,
                connection_id,
                &source_publish_intent_for_source(TestSourceKind::ScalableVideo),
            )
            .expect("ready publisher should validate");
        let accepted_upload_encodings = upload_encodings
            .iter()
            .filter(|encoding| accepted_rid(&encoding.rid))
            .cloned()
            .collect::<Vec<_>>();
        let media = TransportMediaId::new(101);
        assert!(
            state
                .commit_publish_reservation(publish, parameters, &accepted_upload_encodings, media)
                .is_some()
        );
        let source_id = state
            .inspect_source_id_for_transport_media_id(media)
            .unwrap();
        let source = &state
            .topology
            .sources()
            .source(source_id)
            .unwrap()
            .descriptor;
        let metadata = source
            .selectable_encodings()
            .map(|encoding| {
                (
                    encoding.rid().map(Rid::as_str),
                    encoding.resolution_scale(),
                    encoding.policy_role(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            metadata,
            expected
                .iter()
                .map(|(rid, scale, role)| (Some(*rid), Some(*scale), Some(*role)))
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn absent_publisher_intent_is_bounded_by_room_capacity() {
    let mut state = test_state();
    let receiver = UserId::Integer(20_000);
    let connection = join_test_user(&mut state, &receiver);
    let stream = stream_id_for_source(TestSourceKind::ScalableVideo);
    let intents = subscription_intents_from_test_states(&scalable_video_states(false));
    let mut evictions = 0;
    for publisher in 0..10_000 {
        evictions += state
            .apply_receiver_intent(&receiver, connection, &UserId::Integer(publisher), &intents)
            .unwrap()
            .work
            .evictions;
    }
    let retained = (0..10_000)
        .filter(|publisher| {
            let key = SubscriptionKey::new(&receiver, &UserId::Integer(*publisher), &stream);
            !state.topology.route_graph().intent(&key).is_empty()
        })
        .count();
    assert_eq!(retained, 4);
    assert_eq!(evictions, 9_996);
    assert_eq!(state.topology.media_counts().subscriptions, 0);
}

#[tokio::test]
async fn pending_intent_follows_join_departure_and_receiver_replacement() {
    let media_transport = teardown_transport();
    let mut state = test_state();
    let receiver = UserId::Integer(20);
    let connection = join_test_user(&mut state, &receiver);
    let member = UserId::Integer(1);
    let member_connection = join_test_user(&mut state, &member);
    let stream = UserStreamId::from("camera");
    let pause = SourceSubscriptionIntent::new(Some(false), None);
    let pin = SourceSubscriptionIntent::new(None, Some(VideoLayoutIntent::Pinned));
    let intents = BTreeMap::from([(stream.clone(), pause)]);
    for publisher in [1, 10, 11, 12, 13] {
        state.apply_receiver_intent(&receiver, connection, &UserId::Integer(publisher), &intents);
    }
    let member_key = SubscriptionKey::new(&receiver, &member, &stream);
    assert_eq!(state.topology.route_graph().intent(&member_key), pause);
    let oldest_key = SubscriptionKey::new(&receiver, &UserId::Integer(10), &stream);
    state.apply_receiver_intent(
        &receiver,
        connection,
        &UserId::Integer(10),
        &BTreeMap::from([(stream.clone(), pin)]),
    );
    assert_eq!(
        state.topology.route_graph().intent(&oldest_key).active(),
        Some(false)
    );
    assert_eq!(
        state.topology.route_graph().intent(&oldest_key).layout(),
        pin.layout()
    );
    let eviction = state
        .apply_receiver_intent(&receiver, connection, &UserId::Integer(14), &intents)
        .unwrap();
    assert_eq!(eviction.work.evictions, 1);
    assert!(state.topology.route_graph().intent(&oldest_key).is_empty());
    assert_eq!(state.topology.route_graph().intent(&member_key), pause);
    join_test_user(&mut state, &UserId::Integer(11));
    state.apply_receiver_intent(&receiver, connection, &UserId::Integer(15), &intents);
    let promoted_key = SubscriptionKey::new(&receiver, &UserId::Integer(11), &stream);
    assert_eq!(state.topology.route_graph().intent(&promoted_key), pause);
    let close = state.close_connection(&member, member_connection).unwrap();
    let ConnectionCloseCommit::Current { evictions, .. } = &close else {
        panic!("expected current member close");
    };
    assert_eq!(*evictions, 1);
    close.execute_teardown(&media_transport).await;
    let displaced_key = SubscriptionKey::new(&receiver, &UserId::Integer(12), &stream);
    assert!(
        state
            .topology
            .route_graph()
            .intent(&displaced_key)
            .is_empty()
    );
    assert_eq!(state.topology.route_graph().intent(&member_key), pause);
    join_test_user(&mut state, &member);
    let replacement = rejoin_test_user(&mut state, &receiver, &media_transport).await;
    state.apply_receiver_intent(&receiver, replacement, &UserId::Integer(16), &intents);
    assert_eq!(state.topology.route_graph().intent(&member_key), pause);
    let eviction = state
        .apply_receiver_intent(&receiver, replacement, &UserId::Integer(17), &intents)
        .unwrap();
    assert_eq!(eviction.work.evictions, 1);
    let evicted_after_replacement = SubscriptionKey::new(&receiver, &UserId::Integer(13), &stream);
    assert!(
        state
            .topology
            .route_graph()
            .intent(&evicted_after_replacement)
            .is_empty()
    );
    let close = state.close_connection(&receiver, replacement);
    assert!(close.is_some());
    assert!(state.topology.route_graph().intent(&member_key).is_empty());
    assert_eq!(state.topology.media_counts().subscriptions, 0);
    close
        .expect("departed receiver should have a close commit")
        .execute_teardown(&media_transport)
        .await;
}

#[test]
fn each_receiver_counts_pending_publishers_not_sparse_stream_updates() {
    let mut state = test_state();
    let receiver = UserId::Integer(20);
    let other = UserId::Integer(21);
    let connection = join_test_user(&mut state, &receiver);
    let other_connection = join_test_user(&mut state, &other);
    let pause = SourceSubscriptionIntent::new(Some(false), None);
    let camera = UserStreamId::from("camera");
    let screen = UserStreamId::from("screen");
    for publisher in 0..4 {
        for stream in [&camera, &screen] {
            for _ in 0..8 {
                let commit = state
                    .apply_receiver_intent(
                        &receiver,
                        connection,
                        &UserId::Integer(publisher),
                        &BTreeMap::from([(stream.clone(), pause)]),
                    )
                    .unwrap();
                assert_eq!(commit.work.evictions, 0);
            }
        }
    }
    let mut evictions = 0;
    for publisher in 100..110 {
        evictions += state
            .apply_receiver_intent(
                &other,
                other_connection,
                &UserId::Integer(publisher),
                &BTreeMap::from([(camera.clone(), pause)]),
            )
            .unwrap()
            .work
            .evictions;
    }
    for publisher in 0..4 {
        for stream in [&camera, &screen] {
            let key = SubscriptionKey::new(&receiver, &UserId::Integer(publisher), stream);
            assert_eq!(state.topology.route_graph().intent(&key), pause);
        }
    }
    let empty = state
        .apply_receiver_intent(
            &receiver,
            connection,
            &UserId::Integer(4),
            &BTreeMap::from([(camera.clone(), SourceSubscriptionIntent::default())]),
        )
        .unwrap();
    assert_eq!(empty.work.evictions, 0);
    assert_eq!(evictions, 6);
    let last_evictions = state
        .apply_receiver_intent(
            &receiver,
            connection,
            &UserId::Integer(4),
            &BTreeMap::from([(
                camera.clone(),
                SourceSubscriptionIntent::new(None, Some(VideoLayoutIntent::Pinned)),
            )]),
        )
        .unwrap()
        .work
        .evictions;
    for stream in [&camera, &screen] {
        let key = SubscriptionKey::new(&receiver, &UserId::Integer(0), stream);
        assert!(state.topology.route_graph().intent(&key).is_empty());
    }
    assert_eq!(last_evictions, 1);
}
