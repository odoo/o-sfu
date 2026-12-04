#![allow(
    clippy::expect_used,
    reason = "route graph tests fail loudly when fixed route reservations are invalid"
)]

use std::{
    slice,
    time::{Duration, Instant},
};

use o_sfu_model::{UserId, VideoLayoutIntent};
use o_sfu_router::MediaKind;
use o_sfu_transport::{
    TransportConsumerRoute, TransportMediaId, TransportSessionKey, TransportSourceKey,
};

use super::{
    super::{SubscriptionKey, consumer_setup::ConsumerSetupTarget},
    ConsumerRouteReservation, RouteGraph,
};
use crate::{
    ConnectionId, MediaWorkerId, RoomInstanceId,
    engine::{
        director::{PendingUpgrade, RouteAllocation},
        source_model::{
            PolicyPauseReason, PublishedSourceId, SourceEncodingId, SourceSelector,
            SourceSubscriptionIntent, SourceSyncPolicy, UserStreamId,
        },
    },
};

const SOURCE_ONE: PublishedSourceId = PublishedSourceId::from_raw(1);
const SOURCE_TWO: PublishedSourceId = PublishedSourceId::from_raw(2);

fn key(receiver: i64) -> SubscriptionKey {
    SubscriptionKey::new(
        &UserId::Integer(receiver),
        &UserId::Integer(1),
        &UserStreamId::from("camera"),
    )
}

fn target(receiver: i64, connection: u64, source_id: PublishedSourceId) -> ConsumerSetupTarget {
    ConsumerSetupTarget {
        session: session_key(
            UserId::Integer(receiver),
            ConnectionId::from_raw(connection),
        ),
        source: TransportSourceKey::new(
            session_key(UserId::Integer(1), ConnectionId::from_raw(10)),
            TransportMediaId::new(50),
        ),
        source_id,
        stream: UserStreamId::from("camera"),
        kind: MediaKind::Video,
        sync: SourceSyncPolicy::Independent,
    }
}

fn session_key(user: UserId, connection: ConnectionId) -> TransportSessionKey {
    TransportSessionKey::new(
        RoomInstanceId::from_raw(0),
        MediaWorkerId::from_raw(0),
        connection,
        user,
    )
}

fn route(target: &ConsumerSetupTarget, media: u64) -> TransportConsumerRoute {
    target.transport_consumer_route(TransportMediaId::new(media))
}

fn reserve(
    graph: &mut RouteGraph,
    key: &SubscriptionKey,
    source_id: PublishedSourceId,
    allocation: RouteAllocation,
) -> ConsumerRouteReservation {
    assert!(graph.attach_for_setup(key.clone(), source_id));
    graph
        .reserve_consumer_setup(key.clone(), source_id, allocation)
        .expect("attached subscription should reserve an absent realization")
}

fn commit_route(
    graph: &mut RouteGraph,
    reservation: ConsumerRouteReservation,
    target: &ConsumerSetupTarget,
    media: u64,
    allocation: RouteAllocation,
) -> TransportConsumerRoute {
    let route = route(target, media);
    assert!(
        graph.commit(reservation, route.clone(), allocation),
        "current reservation should commit"
    );
    route
}

#[test]
fn intent_survives_detach_and_resets_source_selection() {
    let mut graph = RouteGraph::new(4);
    let key = key(2);
    let target = target(2, 20, SOURCE_ONE);
    graph.merge_intent(
        &key,
        SourceSubscriptionIntent::new(Some(false), Some(VideoLayoutIntent::Pinned)),
        true,
    );
    graph.merge_intent(&key, SourceSubscriptionIntent::default(), true);
    let reservation = reserve(&mut graph, &key, SOURCE_ONE, RouteAllocation::default());
    let route = commit_route(
        &mut graph,
        reservation,
        &target,
        100,
        RouteAllocation::default(),
    );
    assert!(graph.update_allocation(
        &key,
        SOURCE_ONE,
        &route,
        RouteAllocation::pause_for_deaf_receiver
    ));
    graph.detach_source(SOURCE_ONE);
    assert_eq!(graph.intent(&key).layout(), Some(VideoLayoutIntent::Pinned));
    assert!(graph.attach_for_setup(key.clone(), SOURCE_TWO));
    assert_eq!(
        graph.allocation(&key, SOURCE_TWO),
        Some(RouteAllocation::default())
    );
}

#[test]
fn receiver_reset_rejects_stale_reservation_for_same_publication() {
    let mut graph = RouteGraph::new(4);
    let key = key(2);
    let target = target(2, 20, SOURCE_ONE);
    let stale = reserve(&mut graph, &key, SOURCE_ONE, RouteAllocation::default());
    graph.reset_receiver_for_replacement(&UserId::Integer(2));
    let fresh = reserve(&mut graph, &key, SOURCE_ONE, RouteAllocation::default());
    assert!(!graph.commit(stale, route(&target, 100), RouteAllocation::default(),));
    commit_route(&mut graph, fresh, &target, 101, RouteAllocation::default());
}

#[test]
fn detach_prunes_default_record_and_full_leave_deletes_intent() {
    let mut graph = RouteGraph::new(4);
    let default_key = key(2);
    assert!(graph.attach_for_setup(default_key, SOURCE_ONE));
    graph.detach_source(SOURCE_ONE);
    assert_eq!(graph.entries.len(), 0);

    let explicit_key = key(3);
    graph.merge_intent(
        &explicit_key,
        SourceSubscriptionIntent::new(Some(false), None),
        true,
    );
    assert!(graph.attach_for_setup(explicit_key, SOURCE_TWO));
    graph.remove_receiver(&UserId::Integer(3));
    assert_eq!(graph.entries.len(), 0);
}

#[test]
fn pending_and_committed_counts_follow_realization_state() {
    let mut graph = RouteGraph::new(4);
    let pending_key = key(2);
    let committed_key = key(3);
    let pending = reserve(
        &mut graph,
        &pending_key,
        SOURCE_ONE,
        RouteAllocation::default(),
    );
    let committed_target = target(3, 30, SOURCE_ONE);
    let committed = reserve(
        &mut graph,
        &committed_key,
        SOURCE_ONE,
        RouteAllocation::default(),
    );
    assert_eq!(graph.subscription_count(), 2);
    commit_route(
        &mut graph,
        committed,
        &committed_target,
        101,
        RouteAllocation::default(),
    );
    assert_eq!(graph.consumer_count(), 1);
    assert!(
        graph
            .current(&committed_key)
            .and_then(|(_, _, current)| current.committed())
            .is_some(),
        "committed realization should be projected"
    );

    graph.release_consumer_setup(&pending);
    assert_eq!(graph.subscription_count(), 1);
    graph.detach_source(SOURCE_ONE);
    assert_eq!(graph.subscription_count(), 0);
}

#[test]
fn receiver_reset_clears_realization_and_preserves_intent() {
    let mut graph = RouteGraph::new(4);
    let key = key(2);
    let target = target(2, 20, SOURCE_ONE);
    graph.merge_intent(&key, SourceSubscriptionIntent::new(Some(false), None), true);
    let reservation = reserve(&mut graph, &key, SOURCE_ONE, RouteAllocation::default());
    commit_route(
        &mut graph,
        reservation,
        &target,
        100,
        RouteAllocation::default(),
    );

    graph.reset_receiver_for_replacement(&UserId::Integer(2));
    assert_eq!(
        graph.allocation(&key, SOURCE_ONE),
        Some(RouteAllocation::default())
    );
    assert!(!graph.intent(&key).is_active());
    assert!(
        graph
            .reserve_consumer_setup(key, SOURCE_ONE, RouteAllocation::default())
            .is_some()
    );
}

#[test]
fn stale_source_or_route_cannot_commit_after_reattach() {
    let mut graph = RouteGraph::new(4);
    let key = key(2);
    let old_target = target(2, 20, SOURCE_ONE);
    let stale = reserve(&mut graph, &key, SOURCE_ONE, RouteAllocation::default());
    graph.detach_source(SOURCE_ONE);

    let fresh_target = target(2, 21, SOURCE_TWO);
    let fresh = reserve(&mut graph, &key, SOURCE_TWO, RouteAllocation::default());
    assert!(!graph.commit(stale, route(&old_target, 100), RouteAllocation::default(),));

    let current_route = commit_route(
        &mut graph,
        fresh,
        &fresh_target,
        101,
        RouteAllocation::default(),
    );
    assert!(
        graph
            .attached_allocation_mut(&key, SOURCE_TWO, ConnectionId::from_raw(20))
            .is_none()
    );
    assert!(!graph.update_allocation(&key, SOURCE_ONE, &current_route, |_| {}));
    assert!(!graph.update_allocation(&key, SOURCE_TWO, &route(&fresh_target, 102), |_| {}));
    assert!(graph.update_allocation(&key, SOURCE_TWO, &current_route, |_| {}));
}

#[test]
fn deaf_pause_stamps_the_allocation_and_keeps_intent() {
    let mut graph = RouteGraph::new(4);
    let key = key(2);
    let target = target(2, 20, SOURCE_ONE);
    graph.merge_intent(&key, SourceSubscriptionIntent::new(Some(false), None), true);
    let reservation = reserve(&mut graph, &key, SOURCE_ONE, RouteAllocation::default());
    let _ = commit_route(
        &mut graph,
        reservation,
        &target,
        101,
        RouteAllocation::default(),
    );

    // Reactivating while the receiver is deaf stamps the pause so the consumer
    // destination stays closed until source policy resumes it.
    graph.merge_intent(&key, SourceSubscriptionIntent::new(Some(true), None), true);
    graph
        .attached_allocation_mut(&key, SOURCE_ONE, ConnectionId::from_raw(20))
        .expect("the committed route serves this connection")
        .pause_for_deaf_receiver();
    let allocation = graph
        .allocation(&key, SOURCE_ONE)
        .expect("committed route should expose its allocation");
    assert!(graph.intent(&key).is_active());
    assert_eq!(
        allocation.pause_reason(),
        Some(PolicyPauseReason::ReceiverDeafened)
    );
    assert!(!allocation.delivers(graph.intent(&key)));
}

#[test]
fn upgrade_hold_ends_with_its_committed_route() {
    let mut graph = RouteGraph::new(4);
    let key = key(2);
    let target = target(2, 20, SOURCE_ONE);
    let reservation = reserve(&mut graph, &key, SOURCE_ONE, RouteAllocation::default());
    let held_route = commit_route(
        &mut graph,
        reservation,
        &target,
        100,
        RouteAllocation::default(),
    );
    let hold = PendingUpgrade::for_test(
        SourceSelector::Encoding(SourceEncodingId::from_raw(7)),
        Instant::now() + Duration::from_secs(1),
    );
    assert!(graph.update_upgrade(&key, SOURCE_ONE, &held_route, Some(hold)));

    // The receiver declines the consumer while its upgrade is held, then the
    // next setup commits a new route for the same subscription.
    let declined = graph
        .detach_declined_consumers(&target.session, &[held_route.consumer_transport_media_id()]);
    assert_eq!(declined, slice::from_ref(&held_route));
    let reservation = graph
        .reserve_consumer_setup(key.clone(), SOURCE_ONE, RouteAllocation::default())
        .expect("declined realization should reserve again");
    let replacement = commit_route(
        &mut graph,
        reservation,
        &target,
        101,
        RouteAllocation::default(),
    );
    let committed = |graph: &RouteGraph| {
        graph
            .current(&key)
            .and_then(|(_, _, current)| current.committed())
            .map(|committed| (committed.route.clone(), committed.pending_upgrade))
    };
    assert_eq!(committed(&graph), Some((replacement.clone(), None)));
    assert!(!graph.update_upgrade(&key, SOURCE_ONE, &held_route, Some(hold)));
    assert_eq!(committed(&graph), Some((replacement, None)));
}
