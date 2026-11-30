use std::collections::BTreeSet;

use o_sfu_model::UserId;

use super::{Router, RouterPlacement};
use crate::model::{ConnectionId, RouterId};

/// Read-only projection for placement invariants.
pub struct InvariantView<'a> {
    router: &'a Router,
}

impl<'a> InvariantView<'a> {
    #[must_use]
    pub const fn new(router: &'a Router) -> Self {
        Self { router }
    }

    /// Returns `true` when committed sessions use distinct connections on assigned
    /// placements and no router appears twice in the placements.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        let Some(placements) = &self.router.placements else {
            return self.router.sessions.is_empty();
        };
        if placements.primary().router != self.router.primary {
            return false;
        }
        let mut routers = BTreeSet::new();
        if !placements
            .iter()
            .all(|placement| routers.insert(placement.router))
        {
            return false;
        }
        let mut connections = BTreeSet::new();
        self.router.sessions.values().all(|session| {
            connections.insert(session.connection)
                && placements
                    .iter()
                    .any(|placement| placement == session.placement)
        })
    }

    #[must_use]
    pub fn has_session(&self, user: &UserId, connection: ConnectionId, router: RouterId) -> bool {
        self.router.sessions.get(user).is_some_and(|session| {
            session.connection == connection && session.placement.router == router
        })
    }

    #[must_use]
    pub fn has_placement_pair(&self, primary: RouterPlacement, spillover: RouterPlacement) -> bool {
        self.router.primary == primary.router
            && self.router.placements.as_ref().is_some_and(|placements| {
                placements.primary == primary
                    && placements.spillover.len() == 1
                    && placements.spillover.first() == Some(&spillover)
            })
    }

    #[must_use]
    pub fn home_router(&self, user: &UserId) -> Option<RouterId> {
        self.router
            .sessions
            .get(user)
            .map(|session| session.placement.router)
    }

    #[must_use]
    pub fn has_connection(&self, connection: ConnectionId) -> bool {
        self.router
            .sessions
            .values()
            .any(|session| session.connection == connection)
    }
}
