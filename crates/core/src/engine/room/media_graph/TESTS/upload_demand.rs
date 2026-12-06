use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

use o_sfu_model::UserId;
use o_sfu_transport::TransportMediaId;

use super::{
    ConsumerSetupOutcome, commit_setup_with_media, commit_test_publication, join_test_user,
    set_test_user_ready, teardown_transport, test_state,
};
use crate::{
    ConnectionId,
    engine::{
        director::RouteAllocation,
        room::{
            media_graph::upload_demand::{self, UploadDemandChanges},
            state::RoomState,
        },
        source_model::{
            PolicyPauseReason, SourceSubscriptionIntent, UserStreamId,
            test_support::{
                TestSourceKind::{self, AudioDetector, ReadableVideo, ScalableVideo},
                TestSubscriptionStates, source_kind_for_stream_id, stream_id_for_source,
                subscription_intents_from_test_states,
            },
        },
    },
};

const PUBLISHER: UserId = UserId::Integer(1);
const RECEIVER: UserId = UserId::Integer(2);
const ALL_SOURCES: [TestSourceKind; 3] = [AudioDetector, ScalableVideo, ReadableVideo];
const PAUSE_REASONS: [PolicyPauseReason; 8] = [
    PolicyPauseReason::BudgetPressure,
    PolicyPauseReason::HiddenTile,
    PolicyPauseReason::OverflowTile,
    PolicyPauseReason::MissingUsableLayer,
    PolicyPauseReason::AudioSpeakerLimit,
    PolicyPauseReason::ReceiverDeafened,
    PolicyPauseReason::VideoDownloadLimit,
    PolicyPauseReason::SourceBitrateLimit,
];

#[derive(Debug, Clone, Copy)]
enum Routes {
    NoReceiver,
    Pending,
    Committed(Option<PolicyPauseReason>),
}

/// The publisher publishes every test source. The receiver subscribes to
/// `active` and deactivates the rest.
fn publication_with_receiver(routes: Routes, active: &[TestSourceKind]) -> RoomState {
    let mut state = test_state();
    join_test_user(&mut state, &PUBLISHER);
    for (media, source) in (1..).zip(ALL_SOURCES) {
        commit_test_publication(&mut state, &PUBLISHER, source, TransportMediaId::new(media));
    }
    if matches!(routes, Routes::NoReceiver) {
        return state;
    }
    let connection = join_receiver(&mut state);
    let setups =
        state.plan_receiver_route_work(&RECEIVER, connection, &PUBLISHER, &intents(active));
    assert_eq!(setups.setups.len(), ALL_SOURCES.len());
    let Routes::Committed(pause) = routes else {
        return state;
    };
    for (media, setup) in (10..).zip(setups.setups) {
        let outcome = commit_setup_with_media(&mut state, setup, TransportMediaId::new(media));
        assert!(matches!(outcome, ConsumerSetupOutcome::Committed { .. }));
    }
    if let Some(reason) = pause {
        let routes = state
            .topology
            .committed_consumer_routes()
            .map(|route| {
                (
                    route.key.clone(),
                    route.source.descriptor.source_id(),
                    route.route.clone(),
                )
            })
            .collect::<Vec<_>>();
        for (key, source_id, route) in routes {
            assert!(state.topology.update_consumer_allocation(
                &key,
                source_id,
                &route,
                |allocation| *allocation = RouteAllocation::paused_for_test(reason),
            ));
        }
    }
    state
}

fn join_receiver(state: &mut RoomState) -> ConnectionId {
    join_test_user(state, &RECEIVER);
    set_test_user_ready(state, &RECEIVER)
}

fn intents(active: &[TestSourceKind]) -> BTreeMap<UserStreamId, SourceSubscriptionIntent> {
    subscription_intents_from_test_states(&TestSubscriptionStates {
        audio_detector: Some(active.contains(&AudioDetector)),
        scalable_video: Some(active.contains(&ScalableVideo)),
        readable_video: Some(active.contains(&ReadableVideo)),
        ..TestSubscriptionStates::default()
    })
}

fn needed(state: &RoomState, packet_sink: bool) -> BTreeSet<TestSourceKind> {
    let sources = state.topology.sources();
    upload_demand::needed_sources(sources, state.topology.route_graph(), packet_sink)
        .into_iter()
        .filter_map(|source_id| sources.source(source_id))
        .filter_map(|source| source_kind_for_stream_id(source.descriptor.stream_id()))
        .collect()
}

struct Row {
    name: &'static str,
    routes: Routes,
    active: &'static [TestSourceKind],
    packet_sink: bool,
    needed: &'static [TestSourceKind],
}

#[test]
fn needed_sources_follow_consumers_not_delivery() {
    let rows = [
        Row {
            name: "no receiver",
            routes: Routes::NoReceiver,
            active: &[],
            packet_sink: false,
            needed: &[],
        },
        Row {
            name: "packet sink",
            routes: Routes::NoReceiver,
            active: &[],
            packet_sink: true,
            needed: &ALL_SOURCES,
        },
        Row {
            name: "pending routes",
            routes: Routes::Pending,
            active: &ALL_SOURCES,
            packet_sink: false,
            needed: &ALL_SOURCES,
        },
        Row {
            name: "committed routes",
            routes: Routes::Committed(None),
            active: &ALL_SOURCES,
            packet_sink: false,
            needed: &ALL_SOURCES,
        },
        Row {
            name: "inactive subscriptions",
            routes: Routes::Committed(None),
            active: &[],
            packet_sink: false,
            needed: &[],
        },
        Row {
            name: "promotable source needs its detector",
            routes: Routes::Committed(None),
            active: &[ScalableVideo],
            packet_sink: false,
            needed: &[AudioDetector, ScalableVideo],
        },
        Row {
            name: "source without speaker policy needs no detector",
            routes: Routes::Committed(None),
            active: &[ReadableVideo],
            packet_sink: false,
            needed: &[ReadableVideo],
        },
    ];
    let paused_rows = PAUSE_REASONS.map(|reason| Row {
        name: "paused routes",
        routes: Routes::Committed(Some(reason)),
        active: &ALL_SOURCES,
        packet_sink: false,
        needed: &ALL_SOURCES,
    });
    for row in rows.into_iter().chain(paused_rows) {
        let state = publication_with_receiver(row.routes, row.active);
        assert_eq!(
            needed(&state, row.packet_sink),
            row.needed.iter().copied().collect(),
            "{}: {:?}",
            row.name,
            row.routes
        );
    }
}

const DWELL: Duration = Duration::from_secs(5);

/// Advances the room after checking whether the shared-lock check skips it.
fn update(
    state: &mut RoomState,
    packet_sink: bool,
    now: Instant,
    settled: bool,
) -> UploadDemandChanges {
    assert_eq!(
        state.topology.upload_demand().settled(packet_sink, now),
        settled
    );
    state.topology.update_upload_demand(packet_sink, now, DWELL)
}

#[test]
fn unneeded_source_stops_after_dwell_and_resumes_at_once() {
    let mut state = publication_with_receiver(Routes::NoReceiver, &[]);
    let start = Instant::now();

    let unneeded = update(&mut state, false, start, false);
    assert!(unneeded.uploads_by_owner.is_empty());
    assert_eq!(unneeded.next_stop, Some(start + DWELL));
    let waiting = update(&mut state, false, start + Duration::from_secs(1), true);
    assert!(waiting.uploads_by_owner.is_empty());
    assert_eq!(waiting.next_stop, Some(start + DWELL));

    let stopped = update(&mut state, false, start + DWELL, false);
    assert_eq!(
        stopped.uploads_by_owner,
        BTreeMap::from([(PUBLISHER, uploads(false))])
    );
    assert_eq!(stopped.next_stop, None);
    update(&mut state, false, start + DWELL, true);

    let resumed = update(&mut state, true, start + DWELL, false);
    assert_eq!(
        resumed.uploads_by_owner,
        BTreeMap::from([(PUBLISHER, uploads(true))])
    );
    assert_eq!(resumed.next_stop, None);
}

fn uploads(needed: bool) -> BTreeMap<UserStreamId, bool> {
    ALL_SOURCES
        .into_iter()
        .map(|source| (stream_id_for_source(source), needed))
        .collect()
}

/// A step that changes which sources are needed makes the next turn update.
/// The others let it skip.
#[tokio::test]
async fn need_changes_unsettle_upload_demand() {
    let now = Instant::now();
    let unsettled = |state: &mut RoomState| {
        let settled = state.topology.upload_demand().settled(false, now);
        state.topology.update_upload_demand(false, now, DWELL);
        !settled
    };
    let mut state = publication_with_receiver(Routes::NoReceiver, &[]);
    assert!(unsettled(&mut state), "publication");
    assert!(!unsettled(&mut state), "no change");

    let connection = join_receiver(&mut state);
    let setups = state
        .plan_receiver_route_work(&RECEIVER, connection, &PUBLISHER, &intents(&ALL_SOURCES))
        .setups;
    assert!(unsettled(&mut state), "subscription");
    for setup in &setups {
        state.topology.release_consumer_setup(setup);
    }
    assert!(unsettled(&mut state), "released setups");
    let reserved = state.plan_missing_consumers(&RECEIVER, connection);
    assert_eq!(reserved.map(|setups| setups.len()), Some(ALL_SOURCES.len()));
    assert!(unsettled(&mut state), "reserved setups");
    state.plan_receiver_route_work(&RECEIVER, connection, &PUBLISHER, &intents(&ALL_SOURCES));
    assert!(!unsettled(&mut state), "repeated subscription");
    let close = state.close_connection(&RECEIVER, connection);
    assert!(unsettled(&mut state), "receiver left");
    close
        .expect("receiver should have a close commit")
        .execute_teardown(&teardown_transport())
        .await;
}
