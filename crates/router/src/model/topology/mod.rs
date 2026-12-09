//! Room-local session placements.
//!
//! [`Router`] maps committed users to their current connection and [`RouterPlacement`].
//! Assigned routers keep their media worker, and session retirement keeps placements
//! assigned.

use std::{collections::BTreeMap, iter};

use o_sfu_model::UserId;

use crate::model::{ConnectionId, MediaCapabilities, MediaWorkerId, RouterError, RouterId};

#[cfg(test)]
#[path = "../TESTS/topology_support.rs"]
pub(crate) mod test_support;

/// Router within room and media worker hosting that router.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouterPlacement {
    /// Router within room.
    pub router: RouterId,
    /// Media worker hosting router. Fixed after router assignment.
    pub media_worker: MediaWorkerId,
}

/// Router assignments for a room, with one entry per router.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouterPlacements {
    /// Router assignment for first join in room.
    primary: RouterPlacement,
    /// Router assignments opened after primary router.
    spillover: Vec<RouterPlacement>,
}

impl RouterPlacements {
    /// Builds router placements for room from primary and spillover
    /// placements. Excludes spillover placements on primary router. Duplicate
    /// spillover placements for one router resolve to last placement.
    #[must_use]
    pub fn new(primary: RouterPlacement, spillover: Vec<RouterPlacement>) -> Self {
        let mut placements = Self {
            primary,
            spillover: Vec::new(),
        };
        for placement in spillover {
            if placement.router != primary.router {
                placements.upsert(placement);
            }
        }
        placements
    }

    #[must_use]
    pub const fn primary(&self) -> RouterPlacement {
        self.primary
    }

    fn upsert(&mut self, placement: RouterPlacement) {
        if self.primary.router == placement.router {
            self.primary = placement;
            return;
        }
        if let Some(existing) = self
            .spillover
            .iter_mut()
            .find(|existing| existing.router == placement.router)
        {
            *existing = placement;
        } else {
            self.spillover.push(placement);
        }
    }

    fn iter(&self) -> impl Iterator<Item = RouterPlacement> + '_ {
        iter::once(self.primary).chain(self.spillover.iter().copied())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementSnapshot {
    primary: RouterId,
    placements: Option<Vec<RouterPlacement>>,
}

impl PlacementSnapshot {
    #[must_use]
    pub const fn primary(&self) -> RouterId {
        self.primary
    }

    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn next_router(&self) -> RouterId {
        let router = self
            .placements
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|placement| placement.router.0)
            .max()
            .map_or(self.primary.0, |router| router.saturating_add(1));
        RouterId(router)
    }

    #[must_use]
    pub fn assigned_placements(&self) -> &[RouterPlacement] {
        self.placements.as_deref().unwrap_or_default()
    }
}

/// pure room router for session placements
#[derive(Debug)]
pub struct Router {
    /// Router required for the initial room join.
    primary: RouterId,
    /// Assigned router placements. `None` until the initial join commits.
    placements: Option<RouterPlacements>,
    /// Router RTP capabilities used for negotiation.
    capabilities: MediaCapabilities,
    /// Current connection and placement of each committed user.
    sessions: BTreeMap<UserId, CommittedSession>,
}

#[derive(Debug, Clone, Copy)]
struct CommittedSession {
    connection: ConnectionId,
    placement: RouterPlacement,
}

impl Router {
    #[must_use]
    pub fn new(primary: RouterId, capabilities: MediaCapabilities) -> Self {
        Self {
            primary,
            placements: None,
            capabilities,
            sessions: BTreeMap::new(),
        }
    }

    #[must_use]
    pub fn with_placements(placements: RouterPlacements, capabilities: MediaCapabilities) -> Self {
        let mut router = Self::new(placements.primary().router, capabilities);
        router.placements = Some(placements);
        router
    }

    #[must_use]
    pub const fn rtp_capabilities(&self) -> &MediaCapabilities {
        &self.capabilities
    }

    /// Media worker id for committed user session. `None` without committed
    /// user session or when `connection` is stale.
    #[must_use]
    pub fn committed_media_worker_id(
        &self,
        user: &UserId,
        connection: ConnectionId,
    ) -> Option<MediaWorkerId> {
        let session = self.sessions.get(user)?;
        (session.connection == connection).then_some(session.placement.media_worker)
    }

    /// commit one user connection to a router placement
    ///
    /// # Errors
    ///
    /// returns an error when the connection is occupied or when the placement
    /// contradicts an existing router-to-worker assignment
    pub fn commit_session_placement(
        &mut self,
        user: &UserId,
        connection: ConnectionId,
        placement: RouterPlacement,
    ) -> Result<MediaWorkerId, RouterError> {
        if self
            .sessions
            .values()
            .any(|session| session.connection == connection)
        {
            return Err(RouterError::DuplicateConnection(connection));
        }
        self.validate_placement(placement)?;
        self.attach_placement(placement);
        self.sessions.insert(
            user.clone(),
            CommittedSession {
                connection,
                placement,
            },
        );
        Ok(placement.media_worker)
    }

    /// Removes committed user session and returns media worker for that
    /// session. With stale `connection`, returns `None` without removing newer
    /// session. Router placement remains assigned.
    pub fn retire_committed_placement(
        &mut self,
        user: &UserId,
        connection: ConnectionId,
    ) -> Option<MediaWorkerId> {
        let worker = self.committed_media_worker_id(user, connection)?;
        self.sessions.remove(user);
        Some(worker)
    }

    #[must_use]
    pub fn primary_worker(&self) -> Option<MediaWorkerId> {
        self.placements
            .as_ref()
            .map(|placements| placements.primary().media_worker)
    }

    #[must_use]
    pub fn placement_snapshot(&self) -> PlacementSnapshot {
        let placements = self
            .placements
            .as_ref()
            .map(|placements| placements.iter().collect());
        PlacementSnapshot {
            primary: self.primary,
            placements,
        }
    }

    /// Includes the primary router even when unassigned.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn router_count(&self) -> usize {
        self.placements
            .as_ref()
            .map_or(1, |placements| placements.iter().count())
    }

    /// remove `user` from committed sessions
    ///
    /// # Errors
    ///
    /// returns [`RouterError::MissingSession`] when `user` is not committed
    pub fn remove_session(&mut self, user: &UserId) -> Result<(), RouterError> {
        if self.sessions.remove(user).is_none() {
            return Err(RouterError::MissingSession(user.clone()));
        }
        Ok(())
    }

    fn attach_placement(&mut self, placement: RouterPlacement) {
        match &mut self.placements {
            Some(placements) => placements.upsert(placement),
            None => self.placements = Some(RouterPlacements::new(placement, Vec::new())),
        }
    }

    fn validate_placement(&self, placement: RouterPlacement) -> Result<(), RouterError> {
        let Some(placements) = &self.placements else {
            return if placement.router == self.primary {
                Ok(())
            } else {
                Err(RouterError::PrimaryRouterMismatch {
                    expected: self.primary,
                    actual: placement.router,
                })
            };
        };
        if let Some(existing) = placements
            .iter()
            .find(|existing| existing.router == placement.router)
            && existing.media_worker != placement.media_worker
        {
            return Err(RouterError::MediaWorkerMismatch {
                router: placement.router,
                expected: existing.media_worker,
                actual: placement.media_worker,
            });
        }
        Ok(())
    }
}
