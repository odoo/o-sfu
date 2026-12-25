//! Current-room indexes and lifecycle leases.
//!
//! [`RoomDirectory`] indexes one current room by UUID, instance ID and
//! reservation, the requester's remote address paired with its issuer.
//! Each entry shares a [`RoomLifecycle`] gate. Accepted leases defer empty-room
//! removal until the final mutation finishes. Reservation expiry removes only
//! idle entries claimed by that gate.
//!
//! Formal specification and proofs: [`proofs`].

use std::{
    collections::BTreeMap,
    net::IpAddr,
    ops::Add,
    sync::{Arc, Mutex},
    time::Duration,
};

use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::time::Instant;

use super::Room;
use crate::{
    RoomInstanceId,
    engine::{
        obligation::{Obligation, TryFulfill, Work},
        sync::lock_unpoisoned,
    },
};

#[cfg(any(test, feature = "testing-transport"))]
#[path = "directory/TESTS/test_support.rs"]
mod test_support;

fn rfc3339_now() -> String {
    match OffsetDateTime::now_utc().format(&Rfc3339) {
        Ok(timestamp) => timestamp,
        Err(_error) => String::from("1970-01-01T00:00:00Z"),
    }
}

/// directory row for one current room instance
///
/// Cloned entries share the lifecycle gate. Manager admission holds the directory
/// read guard until that gate accepts a lease, then releases it before room work.
#[derive(Debug, Clone)]
pub(crate) struct RoomDirectoryEntry {
    pub room: Arc<Room>,
    pub lifecycle: RoomLifecycle,
    pub create_date: String,
    pub remote_address: IpAddr,
}

impl RoomDirectoryEntry {
    fn new(
        room: Arc<Room>,
        remote_address: IpAddr,
        reservation_ttl: Duration,
        departure_grace: Duration,
    ) -> Self {
        Self {
            room,
            lifecycle: RoomLifecycle::new(reservation_ttl, departure_grace),
            create_date: rfc3339_now(),
            remote_address,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum RoomLifecyclePhase<T = Instant> {
    Reservation { expires_at: T },
    Alive,
    Grace { expires_at: T },
    Closing,
}

/// Clock-free lifecycle state for directory entries.
///
/// Its mutex may only be held for individual transitions, although callers may
/// await with [`RoomLifecycleLease`]. Production uses [`Instant`] for `T`.
/// Proofs use [`Duration`] because Kani cannot construct [`Instant`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct RoomLifecycleState<T = Instant> {
    /// accepted room work that has not finished or been dropped
    active_mutations: usize,
    /// empty-room removal request waiting for accepted work to drain
    ///
    /// Idle gates may retain this request after cancellation until membership
    /// is checked.
    pending_removal: Option<RoomRemovalPolicy>,
    /// lease length this reservation was published with and is renewed by
    reservation_ttl: Duration,
    /// grace duration this reservation was published with and is renewed by
    departure_grace: Duration,
    phase: RoomLifecyclePhase<T>,
}

impl<T: Copy + Ord + Add<Duration, Output = T>> RoomLifecycleState<T> {
    fn new(reservation_ttl: Duration, departure_grace: Duration, now: T) -> Self {
        Self {
            active_mutations: 0,
            pending_removal: None,
            reservation_ttl,
            departure_grace,
            phase: RoomLifecyclePhase::Reservation {
                expires_at: now + reservation_ttl,
            },
        }
    }

    fn claim_expired(&mut self, now: T) -> Option<ExpiryReason> {
        let expiry_reason = match self.phase {
            RoomLifecyclePhase::Reservation { expires_at } if expires_at <= now => {
                ExpiryReason::ReservationLapsed
            }
            RoomLifecyclePhase::Grace { expires_at } if expires_at <= now => {
                ExpiryReason::GraceElapsed
            }
            RoomLifecyclePhase::Closing => ExpiryReason::AlreadyClosing,
            _ => return None,
        };
        if self.active_mutations > 0 {
            return None;
        }
        self.phase = RoomLifecyclePhase::Closing;
        Some(expiry_reason)
    }

    fn renew_reservation(&mut self, now: T) {
        if matches!(
            self.phase,
            RoomLifecyclePhase::Reservation { .. } | RoomLifecyclePhase::Grace { .. }
        ) {
            self.phase = RoomLifecyclePhase::Reservation {
                expires_at: now + self.reservation_ttl,
            };
        }
    }

    /// Increments active leases. Returns `None` when closing or on overflow.
    ///
    /// Pending removal must not refuse work, because active leases may include
    /// joins.
    fn begin(&mut self) -> Option<()> {
        if matches!(self.phase, RoomLifecyclePhase::Closing) {
            return None;
        }
        self.active_mutations = self.active_mutations.checked_add(1)?;
        Some(())
    }

    /// Removes reservation or grace deadlines after join commits.
    const fn clear_expiration(&mut self) {
        self.phase = RoomLifecyclePhase::Alive;
    }

    /// Releases a lease and applies pending removal without active leases.
    ///
    /// Requires `room_is_empty` from the current room-state guard. Returns
    /// `true` when callers must remove the directory entry.
    fn finish(&mut self, on_empty: Option<RoomRemovalPolicy>, room_is_empty: bool, now: T) -> bool {
        self.active_mutations = self.active_mutations.saturating_sub(1);
        if !room_is_empty {
            // Members invalidate previous requests. Later departures provide
            // their own policy.
            self.pending_removal = None;
            return false;
        }
        self.pending_removal = self.pending_removal.max(on_empty);
        if self.active_mutations > 0 {
            return false;
        }
        match self.pending_removal.take() {
            None => false,
            // Preserve existing reservation and grace deadlines.
            Some(RoomRemovalPolicy::AfterGrace)
                if !matches!(self.phase, RoomLifecyclePhase::Alive) =>
            {
                false
            }
            Some(RoomRemovalPolicy::AfterGrace) if !self.departure_grace.is_zero() => {
                self.phase = RoomLifecyclePhase::Grace {
                    expires_at: now + self.departure_grace,
                };
                false
            }
            Some(RoomRemovalPolicy::AfterGrace | RoomRemovalPolicy::Immediately) => {
                self.phase = RoomLifecyclePhase::Closing;
                true
            }
        }
    }

    /// Releases a cancelled lease without membership information.
    ///
    /// Cancelled work may have removed all members or delayed pending removal.
    /// Request removal in every phase, because concurrent joins may have
    /// committed without clearing their deadline.
    fn abandon(&mut self) {
        self.active_mutations = self.active_mutations.saturating_sub(1);
        self.pending_removal = self
            .pending_removal
            .max(Some(RoomRemovalPolicy::AfterGrace));
    }

    const fn has_unsettled_removal(&self) -> bool {
        self.active_mutations == 0 && self.pending_removal.is_some()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExpiryReason {
    /// reservation lapsed before any join succeeded
    ReservationLapsed,
    /// room went empty and the departure grace ran out
    GraceElapsed,
    /// removal was already claimed but entry remains
    AlreadyClosing,
}

/// cloneable admission gate for the current room stored in one directory row
///
/// this type coordinates manager-level liveness only
/// room membership ordering
/// remains owned by [`Room`] and its state transition methods
#[derive(Debug, Clone)]
pub(crate) struct RoomLifecycle {
    state: Arc<Mutex<RoomLifecycleState>>,
}

impl RoomLifecycle {
    pub(crate) fn new(reservation_ttl: Duration, departure_grace: Duration) -> Self {
        Self {
            state: Arc::new(Mutex::new(RoomLifecycleState::new(
                reservation_ttl,
                departure_grace,
                Instant::now(),
            ))),
        }
    }

    /// Claims removal for elapsed deadlines or reports existing claims.
    ///
    /// Callers must remove returned rooms under the directory write guard.
    pub(crate) fn claim_expired_room(&self) -> Option<ExpiryReason> {
        lock_unpoisoned(&self.state).claim_expired(Instant::now())
    }

    /// extends a room reservation; rearms it if coming from a grace period
    pub(crate) fn renew_reservation(&self) {
        lock_unpoisoned(&self.state).renew_reservation(Instant::now());
    }

    /// Returns whether cancellation left a removal request without active leases.
    ///
    /// Later mutations or [`super::RoomManager::check_expired_room_reservations`]
    /// resolve this request.
    #[must_use]
    pub(crate) fn has_unsettled_removal(&self) -> bool {
        lock_unpoisoned(&self.state).has_unsettled_removal()
    }

    /// Accepts a lease unless directory removal is already claimed.
    ///
    /// Returns `None` when removal is claimed or the lease count cannot
    /// increase. Accepted leases prove their entry is current, because directory
    /// removal requires a claim.
    #[must_use]
    pub(crate) fn begin(&self) -> Option<RoomLifecycleLease> {
        lock_unpoisoned(&self.state).begin()?;
        Some(RoomLifecycleLease(Obligation::new(LeaseWork {
            state: Arc::clone(&self.state),
            released: false,
        })))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum RoomRemovalPolicy {
    AfterGrace,
    Immediately,
}

/// Admission lease for work accepted against a directory entry.
///
/// Manager paths call [`Self::finish`] after checking room membership. Dropping
/// unfinished leases releases admission, defers removal to later membership
/// checks and reports an unfinished [`Obligation`].
#[derive(Debug)]
#[must_use = "room lifecycle leases must finish their obligation"]
pub(crate) struct RoomLifecycleLease(Obligation<LeaseWork>);

impl RoomLifecycleLease {
    /// Releases the lease and returns whether this caller claimed directory removal.
    #[must_use]
    pub(crate) fn finish(self, on_empty: Option<RoomRemovalPolicy>, room_is_empty: bool) -> bool {
        // `LeaseWork::try_fulfill` is infallible.
        self.0
            .try_fulfill((on_empty, room_is_empty))
            .unwrap_or_default()
    }

    pub(crate) fn clear_expiration(&self) {
        lock_unpoisoned(&self.0.work().state).clear_expiration();
    }
}

/// Admission held by one accepted lease.
#[derive(Debug)]
struct LeaseWork {
    /// Shared lease state for the directory entry that accepted this work.
    state: Arc<Mutex<RoomLifecycleState>>,
    /// Prevents `Drop` from releasing a lease already fulfilled by `try_fulfill`.
    released: bool,
}

impl Work for LeaseWork {
    fn label(&self) -> &'static str {
        "room lifecycle lease"
    }
}

impl TryFulfill<(Option<RoomRemovalPolicy>, bool)> for LeaseWork {
    type Output = bool;

    fn try_fulfill(
        mut self,
        (on_empty, room_is_empty): (Option<RoomRemovalPolicy>, bool),
    ) -> Result<bool, Self> {
        self.released = true;
        Ok(lock_unpoisoned(&self.state).finish(on_empty, room_is_empty, Instant::now()))
    }
}

impl Drop for LeaseWork {
    fn drop(&mut self) {
        if !self.released {
            lock_unpoisoned(&self.state).abandon();
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct RoomDirectory {
    by_uuid: BTreeMap<String, RoomDirectoryEntry>,
    uuid_by_instance: BTreeMap<RoomInstanceId, String>,
    /// Requesters choose their issuer tag without authenticating as a tenant,
    /// so indexing issuers alone would let one requester claim another's room.
    uuid_by_reservation: BTreeMap<(IpAddr, String), String>,
}

impl RoomDirectory {
    #[must_use]
    pub(crate) fn get_by_uuid(&self, uuid: &str) -> Option<Arc<Room>> {
        self.by_uuid.get(uuid).map(|entry| Arc::clone(&entry.room))
    }

    #[must_use]
    pub(crate) fn entry(&self, uuid: &str) -> Option<&RoomDirectoryEntry> {
        self.by_uuid.get(uuid)
    }

    #[must_use]
    pub(crate) fn entry_by_reservation(
        &self,
        remote_address: IpAddr,
        issuer: &str,
    ) -> Option<&RoomDirectoryEntry> {
        let uuid = self
            .uuid_by_reservation
            .get(&(remote_address, issuer.to_owned()))?;
        self.by_uuid.get(uuid)
    }

    #[must_use]
    pub(crate) fn get_by_instance_id(&self, room_instance_id: RoomInstanceId) -> Option<Arc<Room>> {
        let uuid = self.uuid_by_instance.get(&room_instance_id)?;
        self.get_by_uuid(uuid)
    }

    #[must_use]
    pub(crate) fn entries(&self) -> Vec<RoomDirectoryEntry> {
        self.by_uuid.values().cloned().collect()
    }

    #[must_use]
    pub(crate) fn rooms(&self) -> Vec<Arc<Room>> {
        self.by_uuid
            .values()
            .map(|entry| Arc::clone(&entry.room))
            .collect()
    }

    pub(crate) fn insert(
        &mut self,
        room: Arc<Room>,
        remote_address: IpAddr,
        reservation_ttl: Duration,
        departure_grace: Duration,
    ) {
        let room_id = room.uuid().to_owned();
        self.uuid_by_reservation
            .insert((remote_address, room.issuer().to_owned()), room_id.clone());
        self.uuid_by_instance
            .insert(room.instance_id(), room_id.clone());
        self.by_uuid.insert(
            room_id,
            RoomDirectoryEntry::new(room, remote_address, reservation_ttl, departure_grace),
        );
    }

    pub(crate) fn remove_if_current(&mut self, uuid: &str, room: &Arc<Room>) -> bool {
        let Some(remote_address) = self
            .by_uuid
            .get(uuid)
            .filter(|entry| Arc::ptr_eq(&entry.room, room))
            .map(|entry| entry.remote_address)
        else {
            return false;
        };
        self.by_uuid.remove(uuid);
        self.uuid_by_reservation
            .remove(&(remote_address, room.issuer().to_owned()));
        self.uuid_by_instance.remove(&room.instance_id());
        true
    }
}

#[cfg(any(kani, doc, specs, test))]
#[path = "PROOFS/directory.rs"]
mod proofs;
