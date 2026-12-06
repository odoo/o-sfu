//! Policy turn execution: capture facts under the read guard, plan, apply
//! transport controls without the lock and commit what transport accepted.

use std::{borrow::Cow, collections::BTreeMap, iter, mem, time::Instant};

use o_sfu_transport::{
    ActiveSpeakerSource, ReceiverBandwidthSnapshot, ReceiverBweTargetUpdate,
    TransportBitrateSnapshot,
};

use super::{
    action::{
        ConsumerPacketSelectionUpdate, FeaturedUserUpdate, ReceiverUpdate, VideoRouteAllocation,
    },
    capture::Capture,
    commit,
    planner::{self, PolicyPlan},
};
use crate::{
    ConnectionId,
    engine::room::{Room, RoomRouteEffects, RoomState, SourcePolicyGuard},
};

/// Deferred request to recompute one room's source policy.
///
/// `PublicationEffects` runs policy before transport for activation. Other room
/// effects run transport first. [`Self::execute`] serializes policy with publication activity.
#[derive(Debug, Default)]
pub struct SourcePolicyTurn {
    requested: bool,
}

impl SourcePolicyTurn {
    pub const fn packet_selection() -> Self {
        Self { requested: true }
    }

    pub fn request(&mut self) {
        self.requested = true;
    }

    pub async fn execute(
        self,
        room: &Room,
        active_speaker_sources: Option<&[ActiveSpeakerSource]>,
    ) {
        if !self.requested {
            return;
        }
        let guard = room.lock_source_policy().await;
        self.execute_guarded(&guard, active_speaker_sources).await;
    }

    pub(in crate::engine) async fn execute_guarded(
        self,
        guard: &SourcePolicyGuard<'_>,
        active_speaker_sources: Option<&[ActiveSpeakerSource]>,
    ) {
        self.execute_observed(guard, active_speaker_sources, None, Instant::now())
            .await;
    }

    pub(super) async fn execute_observed(
        self,
        guard: &SourcePolicyGuard<'_>,
        active_speaker_sources: Option<&[ActiveSpeakerSource]>,
        bandwidth: Option<&ReceiverBandwidthSnapshot>,
        now: Instant,
    ) -> bool {
        if !self.requested {
            return false;
        }
        let room = guard.room();
        let media_transport = &room.media_transport;
        let upload_stop = guard.update_upload_demand(now).await;
        let transaction = if let Some(sources) = active_speaker_sources {
            run_packet_selection(room, sources, bandwidth, now).await
        } else {
            let worker_indices = policy_worker_indices(room).await;
            let Ok(sources) = media_transport
                .active_speaker_source_snapshot_for_workers(&worker_indices)
                .await
            else {
                media_transport.schedule_source_policy_retry(room.instance_id(), upload_stop);
                return false;
            };
            run_packet_selection(room, &sources, bandwidth, now).await
        };
        let Some(transaction) = transaction else {
            media_transport.set_source_policy_deadline(room.instance_id(), upload_stop);
            return false;
        };
        transaction.commit(room, upload_stop).await;
        true
    }
}

/// Sorted usable workers that host the room's published sources, which are
/// the workers a policy turn reads speaker observations from.
pub(in crate::engine) async fn policy_worker_indices(room: &Room) -> Vec<usize> {
    let state = room.state.read().await;
    let mut indices = state
        .topology
        .sources()
        .iter()
        .map(|source| source.transport.session_key().media_worker_id().as_usize())
        .filter(|&worker| room.media_transport.worker_is_usable(worker))
        .collect::<Vec<_>>();
    drop(state);
    indices.sort_unstable();
    indices.dedup();
    indices
}

async fn run_packet_selection(
    room: &Room,
    active_speakers: &[ActiveSpeakerSource],
    bandwidth_override: Option<&ReceiverBandwidthSnapshot>,
    now: Instant,
) -> Option<SourcePolicyTransaction> {
    let media_transport = &room.media_transport;
    let sessions = {
        let state = room.state.read().await;
        state
            .transport_user_entries()
            .map(|(user_id, connection_id)| state.transport_user_key(user_id, connection_id))
            .collect::<Vec<_>>()
    };
    let receiver_bandwidth = bandwidth_override.map_or_else(
        || Cow::Owned(media_transport.receiver_bandwidth_snapshot(&sessions)),
        Cow::Borrowed,
    );
    let source_bitrate = media_transport.transport_bitrate_snapshot(&sessions);
    let state = room.state.read().await;
    SourcePolicyTransaction::plan(
        &state,
        active_speakers,
        &receiver_bandwidth,
        &source_bitrate,
        now,
    )
}

#[derive(Debug)]
pub(in crate::engine) struct SourcePolicyTransaction {
    route_effects: RoomRouteEffects,
    /// Upgrade holds that change without a transport control.
    state_updates: Vec<ConsumerPacketSelectionUpdate>,
    receivers: Vec<ReceiverUpdate>,
    featured_users: Vec<FeaturedUserUpdate>,
    video_allocation_revision: u64,
    outstanding_controls: BTreeMap<ConnectionId, usize>,
    planned_at: Instant,
}

impl SourcePolicyTransaction {
    pub(in crate::engine) fn plan(
        state: &RoomState,
        active_speakers: &[ActiveSpeakerSource],
        receiver_bandwidth: &ReceiverBandwidthSnapshot,
        source_bitrate: &TransportBitrateSnapshot,
        now: Instant,
    ) -> Option<Self> {
        let capture = Capture::new(state, active_speakers, receiver_bandwidth, source_bitrate);
        let plan = planner::plan(&capture.facts, now);
        let mut tx = Self {
            route_effects: RoomRouteEffects::default(),
            state_updates: Vec::new(),
            receivers: Vec::new(),
            featured_users: Vec::new(),
            video_allocation_revision: state.topology.video_allocation_revision(),
            outstanding_controls: BTreeMap::new(),
            planned_at: now,
        };
        tx.push_route_updates(&capture, &plan);
        tx.push_receiver_updates(state, &capture, plan);
        (!tx.is_empty()).then_some(tx)
    }

    fn push_route_updates(&mut self, capture: &Capture<'_>, plan: &PolicyPlan) {
        for ((view, route), planned) in capture
            .routes
            .iter()
            .zip(&capture.facts.routes)
            .zip(&plan.routes)
        {
            if planned.allocation == view.allocation
                && planned.pending_upgrade == view.pending_upgrade
            {
                continue;
            }
            let budget = plan
                .receivers
                .get(route.receiver)
                .map(|receiver| receiver.allocation.budget)
                .unwrap_or_default();
            let connection = view.route.consumer_session_key().connection_id();
            match ConsumerPacketSelectionUpdate::new(view, planned, budget) {
                Some(update) if update.requires_media_transport_effect() => {
                    self.expect_route_update(connection);
                    self.route_effects.source_policy_update(update);
                }
                Some(update) => self.state_updates.push(update),
                // An encoding without a negotiated RID fails like a rejected control.
                None => self.expect_route_update(connection),
            }
        }
    }

    fn push_receiver_updates(
        &mut self,
        state: &RoomState,
        capture: &Capture<'_>,
        plan: PolicyPlan,
    ) {
        let mut budget_routes = budget_routes(capture, &plan);
        let mut bwe_targets = Vec::with_capacity(plan.receivers.len());
        for (((receiver, planned), &connection_id), budget_routes) in capture
            .facts
            .receivers
            .iter()
            .zip(plan.receivers)
            .zip(&capture.connections)
            .zip(&mut budget_routes)
        {
            // Receivers without selected media get a target too, which clears
            // their previous BWE demand.
            bwe_targets.push(ReceiverBweTargetUpdate::new(
                state.transport_user_key(receiver.user_id, connection_id),
                planned.bwe_target,
            ));
            if planned.featured != receiver.featured {
                self.featured_users.push(FeaturedUserUpdate {
                    user_id: receiver.user_id.clone(),
                    connection_id,
                    featured: planned.featured,
                });
            }
            if planned.allocation != receiver.allocation
                || planned.next_deadline.is_some()
                || !budget_routes.is_empty()
            {
                self.receivers.push(ReceiverUpdate {
                    receiver: receiver.user_id.clone(),
                    connection_id,
                    allocation: planned.allocation,
                    next_deadline: planned.next_deadline,
                    retained_deadline: planned.retained_deadline,
                    budget_routes: mem::take(budget_routes),
                });
            }
        }
        self.route_effects.set_receiver_bwe_targets(bwe_targets);
    }

    fn expect_route_update(&mut self, connection: ConnectionId) {
        *self.outstanding_controls.entry(connection).or_default() += 1;
    }

    /// Schedules the room's next turn at the earlier of Director's deadline
    /// and `upload_stop`.
    pub(super) async fn commit(self, room: &Room, upload_stop: Option<Instant>) {
        let media_transport = &room.media_transport;
        let Self {
            route_effects,
            state_updates,
            receivers,
            featured_users,
            video_allocation_revision,
            mut outstanding_controls,
            planned_at,
        } = self;
        let accepted_route_updates = if route_effects.is_empty() {
            Vec::new()
        } else {
            // Only accepted transport controls join state-only updates. Room
            // state must not claim a selection that its worker rejected.
            route_effects.execute(room).await
        };
        // Rejections gate only their receiver's temporal state. Budget
        // reconciliation still observes acceptance across the whole transaction.
        for update in &accepted_route_updates {
            if let Some(remaining) =
                outstanding_controls.get_mut(&update.route.consumer_session_key().connection_id())
            {
                *remaining -= 1;
            }
        }
        let mut updates = [state_updates, accepted_route_updates];
        if updates.iter().all(Vec::is_empty) && receivers.is_empty() && featured_users.is_empty() {
            media_transport.set_source_policy_deadline(room.instance_id(), upload_stop);
            return;
        }
        let mut state = room.state.write().await;
        let deadline = commit::commit_allocations(
            &mut state,
            &mut updates,
            &receivers,
            video_allocation_revision,
            &outstanding_controls,
            planned_at,
        );
        let info_fanout = commit::commit_featured_user_updates(&mut state, &featured_users);
        drop(state);
        for batch in &updates {
            commit::record_committed_selection_updates(room, batch);
        }
        if let Some(info_fanout) = info_fanout {
            info_fanout.emit();
        }
        let deadline = deadline.into_iter().chain(upload_stop).min();
        media_transport.set_source_policy_deadline(room.instance_id(), deadline);
    }

    fn is_empty(&self) -> bool {
        self.state_updates.is_empty()
            && self.route_effects.is_empty()
            && self.receivers.is_empty()
            && self.featured_users.is_empty()
    }
}

/// Budgeted video consumers of each receiver, kept only for receivers with a
/// changed control.
fn budget_routes(capture: &Capture<'_>, plan: &PolicyPlan) -> Vec<Vec<VideoRouteAllocation>> {
    let mut changed = vec![false; capture.facts.receivers.len()];
    for (route, planned) in capture.facts.routes.iter().zip(&plan.routes) {
        if planned.budget_bitrate.is_some()
            && planned.allocation != route.allocation
            && let Some(changed) = changed.get_mut(route.receiver)
        {
            *changed = true;
        }
    }
    let mut budget_routes = iter::repeat_with(Vec::new)
        .take(changed.len())
        .collect::<Vec<_>>();
    for ((view, route), planned) in capture
        .routes
        .iter()
        .zip(&capture.facts.routes)
        .zip(&plan.routes)
    {
        if let Some(bitrate) = planned.budget_bitrate
            && changed.get(route.receiver).copied().unwrap_or_default()
            && let Some(routes) = budget_routes.get_mut(route.receiver)
        {
            routes.push(VideoRouteAllocation::new(view, planned, bitrate));
        }
    }
    budget_routes
}
