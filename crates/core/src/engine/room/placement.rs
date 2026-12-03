//! Router and packet-worker placement for room admission.
//!
//! [`RoomRuntimeContext`] seeds a room with an unassigned primary router.
//! Admission selects a packet worker from current delay samples and may add a
//! router within [`RoomWorkerPolicy`].

use o_sfu_router::RouterId;
pub use o_sfu_router::topology::{PlacementSnapshot, RouterPlacement};
use o_sfu_transport::WorkerPlacementState;

use super::{Room, RoomJoinError, membership::JoinUserRequest, state::JoinCommit};
use crate::{MediaWorkerId, RoomInstanceId, RoomWorkerPolicy};

/// Initial router placement context for one room instance.
///
/// Packet-worker selection waits until admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoomRuntimeContext {
    instance: RoomInstanceId,
    primary_router: RouterId,
}

impl RoomRuntimeContext {
    #[must_use]
    pub const fn new(instance: RoomInstanceId, primary_router: RouterId) -> Self {
        Self {
            instance,
            primary_router,
        }
    }

    #[must_use]
    pub const fn instance(&self) -> RoomInstanceId {
        self.instance
    }

    #[must_use]
    pub const fn primary_router(&self) -> RouterId {
        self.primary_router
    }
}

impl Room {
    /// Commits a join at the serialized placement turn.
    ///
    /// `allocate_spillover_router` runs only when the join opens a router.
    ///
    /// # Errors
    ///
    /// Returns [`RoomJoinError::RoomFull`] when a new user exceeds capacity.
    /// Returns [`RoomJoinError::NoUsableWorker`] when no configured worker is usable.
    /// Returns [`RoomJoinError::RouterState`] when router placement cannot commit.
    pub(super) async fn commit_join(
        &self,
        request: JoinUserRequest,
        allocate_spillover_router: impl FnOnce() -> RouterId,
    ) -> Result<JoinCommit, RoomJoinError> {
        let mut state = self.state.write().await;
        // Sample worker availability and delay at the serialized commit turn.
        // The state guard includes placements committed by earlier joins.
        let worker_states = self.media_transport.worker_placement_states();
        let worker_count = worker_states.len().max(1);
        let start_worker = room_worker_start(self.instance_id(), worker_count);
        let placement = choose_placement(
            &state.topology.router().placement_snapshot(),
            self.worker_policy(),
            &worker_states,
            start_worker,
            allocate_spillover_router,
        )?;
        state.apply_join_on_placement(&request.user_id, request.sender, placement)
    }
}

fn choose_placement(
    room: &PlacementSnapshot,
    policy: RoomWorkerPolicy,
    workers: &[WorkerPlacementState],
    start_worker: usize,
    allocate_spillover_router: impl FnOnce() -> RouterId,
) -> Result<RouterPlacement, RoomJoinError> {
    if !workers
        .iter()
        .any(|worker| matches!(worker, WorkerPlacementState::Running(_)))
    {
        return Err(RoomJoinError::NoUsableWorker);
    }
    let worker_count = workers.len();
    let threshold_ms = policy.packet_loop_delay_threshold_ms();
    let assigned = room.assigned_placements();
    if assigned.is_empty() {
        return Ok(RouterPlacement {
            router: room.primary(),
            media_worker: choose_primary_worker(
                workers,
                threshold_ms,
                start_worker % worker_count,
            )?,
        });
    }
    if let Some(placement) = assigned
        .iter()
        .filter(|placement| worker_is_healthy(workers, placement.media_worker, threshold_ms))
        .min_by_key(|placement| worker_delay(workers, placement.media_worker))
    {
        return Ok(*placement);
    }
    let placement_cap = policy.max_local_routers().min(worker_count);
    let usable_placements = assigned
        .iter()
        .filter(|placement| worker_is_usable(workers, placement.media_worker))
        .count();
    if usable_placements < placement_cap
        && let Some(media_worker) = cyclic_workers(start_worker, worker_count).find(|worker| {
            worker_is_healthy(workers, *worker, threshold_ms)
                && assigned
                    .iter()
                    .all(|placement| placement.media_worker != *worker)
        })
    {
        return Ok(RouterPlacement {
            router: allocate_spillover_router(),
            media_worker,
        });
    }
    if let Some(placement) = assigned
        .iter()
        .copied()
        .filter(|placement| worker_is_usable(workers, placement.media_worker))
        .min_by_key(|placement| worker_delay(workers, placement.media_worker))
    {
        return Ok(placement);
    }
    if usable_placements < placement_cap
        && let Some(media_worker) = cyclic_workers(start_worker, worker_count).find(|worker| {
            worker_is_usable(workers, *worker)
                && assigned
                    .iter()
                    .all(|placement| placement.media_worker != *worker)
        })
    {
        return Ok(RouterPlacement {
            router: allocate_spillover_router(),
            media_worker,
        });
    }
    Err(RoomJoinError::RouterState)
}

fn choose_primary_worker(
    workers: &[WorkerPlacementState],
    threshold_ms: u64,
    start_worker: usize,
) -> Result<MediaWorkerId, RoomJoinError> {
    let worker_count = workers.len().max(1);
    cyclic_workers(start_worker, worker_count)
        .find(|worker| worker_is_healthy(workers, *worker, threshold_ms))
        .or_else(|| {
            cyclic_workers(start_worker, worker_count)
                .filter(|worker| worker_is_usable(workers, *worker))
                .min_by_key(|worker| worker_delay(workers, *worker))
        })
        .ok_or(RoomJoinError::NoUsableWorker)
}

fn cyclic_workers(start_worker: usize, worker_count: usize) -> impl Iterator<Item = MediaWorkerId> {
    (0..worker_count).map(move |offset| {
        MediaWorkerId::from_raw(start_worker.wrapping_add(offset) % worker_count)
    })
}

fn worker_is_healthy(
    workers: &[WorkerPlacementState],
    worker: MediaWorkerId,
    threshold_ms: u64,
) -> bool {
    matches!(
        workers.get(worker.as_usize()),
        Some(WorkerPlacementState::Running(Some(delay_ms))) if *delay_ms < threshold_ms
    )
}

fn worker_is_usable(workers: &[WorkerPlacementState], worker: MediaWorkerId) -> bool {
    matches!(
        workers.get(worker.as_usize()),
        Some(WorkerPlacementState::Running(_))
    )
}

fn worker_delay(workers: &[WorkerPlacementState], worker: MediaWorkerId) -> u64 {
    match workers.get(worker.as_usize()) {
        Some(WorkerPlacementState::Running(Some(delay_ms))) => *delay_ms,
        _ => u64::MAX,
    }
}

fn room_worker_start(room_instance_id: RoomInstanceId, worker_count: usize) -> usize {
    let worker_count = u64::try_from(worker_count.max(1)).unwrap_or(u64::MAX);
    usize::try_from(room_instance_id.as_u64() % worker_count).unwrap_or_default()
}

#[cfg(test)]
#[path = "TESTS/placement.rs"]
mod tests;
