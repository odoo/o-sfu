use o_sfu_model::UserId;

use crate::{
    ConnectionId, MediaWorkerId, Router, RouterError, RouterId,
    model::topology::test_support::InvariantView,
    rtp::MediaCapabilities,
    topology::{RouterPlacement, RouterPlacements},
};

fn placement(router: u64, worker: usize) -> RouterPlacement {
    RouterPlacement {
        router: RouterId(router),
        media_worker: MediaWorkerId::from_raw(worker),
    }
}

fn router() -> Router {
    Router::new(RouterId(9), MediaCapabilities::new(Vec::new(), Vec::new()))
}

fn join(router: &mut Router, user: &UserId, connection: u64, home: u64, worker: usize) {
    assert_eq!(
        router.commit_session_placement(
            user,
            ConnectionId::from_raw(connection),
            placement(home, worker),
        ),
        Ok(MediaWorkerId::from_raw(worker))
    );
}

#[test]
fn router_rejects_duplicate_connections_without_mutation() {
    let mut router = router();
    let first = UserId::Integer(10);
    let second = UserId::Integer(20);
    let third = UserId::Integer(30);
    let connection = ConnectionId::from_raw(1);
    join(&mut router, &first, 1, 9, 0);
    join(&mut router, &second, 2, 10, 1);

    assert_eq!(
        router.commit_session_placement(&first, connection, placement(11, 2)),
        Err(RouterError::DuplicateConnection(connection))
    );

    assert_eq!(
        router.commit_session_placement(&third, connection, placement(11, 2)),
        Err(RouterError::DuplicateConnection(connection))
    );

    assert_eq!(
        router.committed_media_worker_id(&first, connection),
        Some(MediaWorkerId::from_raw(0))
    );
    assert_eq!(
        router.committed_media_worker_id(&second, ConnectionId::from_raw(2)),
        Some(MediaWorkerId::from_raw(1))
    );
    assert_eq!(router.committed_media_worker_id(&third, connection), None);
    let view = InvariantView::new(&router);
    assert_eq!(view.home_router(&first), Some(RouterId(9)));
    assert_eq!(view.home_router(&second), Some(RouterId(10)));
    assert_eq!(view.home_router(&third), None);
    assert!(view.has_placement_pair(placement(9, 0), placement(10, 1)));
    assert_eq!(router.router_count(), 2);
    assert!(view.is_valid());
}

#[test]
fn router_rejects_conflicting_worker_before_replacement() {
    let mut router = router();
    let user = UserId::Integer(10);
    let connection = ConnectionId::from_raw(1);
    join(&mut router, &user, 1, 9, 0);

    assert_eq!(
        router.commit_session_placement(&user, ConnectionId::from_raw(2), placement(9, 1)),
        Err(RouterError::MediaWorkerMismatch {
            router: RouterId(9),
            expected: MediaWorkerId::from_raw(0),
            actual: MediaWorkerId::from_raw(1),
        })
    );

    assert_eq!(
        router.committed_media_worker_id(&user, connection),
        Some(MediaWorkerId::from_raw(0))
    );
    let view = InvariantView::new(&router);
    assert!(view.has_connection(connection));
    assert!(!view.has_connection(ConnectionId::from_raw(2)));
    assert!(view.is_valid());
}

#[test]
fn unassigned_router_reserves_its_primary() {
    let mut router = router();
    let user = UserId::Integer(10);

    assert_eq!(
        router.commit_session_placement(&user, ConnectionId::from_raw(1), placement(10, 1)),
        Err(RouterError::PrimaryRouterMismatch {
            expected: RouterId(9),
            actual: RouterId(10),
        })
    );

    assert_eq!(router.router_count(), 1);
    assert!(router.placement_snapshot().assigned_placements().is_empty());
    assert!(InvariantView::new(&router).is_valid());
}

#[test]
fn replacement_rehomes_the_session() {
    let mut router = router();
    let publisher = UserId::Integer(10);
    let receiver = UserId::Integer(20);
    join(&mut router, &publisher, 1, 9, 0);
    join(&mut router, &receiver, 2, 10, 1);

    join(&mut router, &receiver, 3, 11, 2);

    assert_eq!(
        router.committed_media_worker_id(&receiver, ConnectionId::from_raw(2)),
        None
    );
    assert_eq!(
        router.committed_media_worker_id(&receiver, ConnectionId::from_raw(3)),
        Some(MediaWorkerId::from_raw(2))
    );
    let view = InvariantView::new(&router);
    assert!(view.has_session(&receiver, ConnectionId::from_raw(3), RouterId(11)));
    assert!(view.has_session(&publisher, ConnectionId::from_raw(1), RouterId(9)));
    assert!(!view.has_connection(ConnectionId::from_raw(2)));
    assert_eq!(router.router_count(), 3);
    assert!(view.is_valid());
}

#[test]
fn session_removal_keeps_other_sessions() {
    let mut router = router();
    let removed = UserId::Integer(10);
    let receiver = UserId::Integer(20);
    join(&mut router, &removed, 1, 9, 0);
    join(&mut router, &receiver, 2, 10, 1);

    assert_eq!(router.remove_session(&removed), Ok(()));
    assert_eq!(
        router.remove_session(&removed),
        Err(RouterError::MissingSession(removed.clone()))
    );

    let view = InvariantView::new(&router);
    assert!(!view.has_connection(ConnectionId::from_raw(1)));
    assert_eq!(view.home_router(&removed), None);
    assert!(view.has_session(&receiver, ConnectionId::from_raw(2), RouterId(10)));
    assert!(view.is_valid());
}

#[test]
fn session_retirement_keeps_spillover_placement() {
    let mut router = router();
    let primary = UserId::Integer(5);
    let user = UserId::Integer(10);
    join(&mut router, &primary, 5, 9, 0);
    join(&mut router, &user, 1, 10, 3);

    assert_eq!(
        router.retire_committed_placement(&user, ConnectionId::from_raw(2)),
        None
    );
    assert_eq!(
        router.retire_committed_placement(&user, ConnectionId::from_raw(1)),
        Some(MediaWorkerId::from_raw(3))
    );
    assert_eq!(
        router.placement_snapshot().assigned_placements(),
        &[placement(9, 0), placement(10, 3)]
    );

    let view = InvariantView::new(&router);
    assert!(!view.has_connection(ConnectionId::from_raw(1)));
    assert!(view.is_valid());
}

#[test]
fn placement_values_preserve_worker_assignment() {
    let placements = RouterPlacements::new(
        placement(9, 0),
        vec![placement(10, 1), placement(10, 2), placement(9, 3)],
    );
    let router =
        Router::with_placements(placements, MediaCapabilities::new(Vec::new(), Vec::new()));
    let snapshot = router.placement_snapshot();
    assert_eq!(snapshot.primary(), RouterId(9));
    assert_eq!(snapshot.next_router(), RouterId(11));
    assert_eq!(router.primary_worker(), Some(MediaWorkerId::from_raw(0)));
    assert_eq!(
        snapshot.assigned_placements(),
        &[placement(9, 0), placement(10, 2)]
    );
}
