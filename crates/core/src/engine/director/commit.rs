//! Commits a policy turn under the room write lock after its transport
//! controls settled.
//!
//! The allocation revision captured with the plan tells whether subscriptions,
//! sources and exact consumers changed during the transport await. Only a
//! current plan commits its receiver allocations and upgrade holds. Rejected
//! controls or a stale plan rebuild each changed receiver budget from what the
//! room now holds.

use std::{collections::BTreeMap, time::Instant};

use o_sfu_router::MediaKind;
use o_sfu_telemetry::{metrics::BudgetSolverOutcome, schema::event as telemetry_event};
use tracing::info;

use super::{
    action::{ConsumerPacketSelectionUpdate, FeaturedUserUpdate, ReceiverUpdate, UpgradeChange},
    allocation::ReceiverVideoBudgetDiagnostics,
    planner::VideoRouteTransition,
};
use crate::{
    Bitrate, ConnectionId,
    engine::{
        observability,
        room::{MessageFanout, Room, RoomEventMessage, RoomState},
        source_model::{
            PolicyPauseReason, SourceAdaptationPolicy, SourceEncodingId, SourceSelector,
        },
    },
};

/// Returns the earliest future wakeup the committed allocations need.
pub(super) fn commit_allocations(
    state: &mut RoomState,
    updates: &mut [Vec<ConsumerPacketSelectionUpdate>],
    receivers: &[ReceiverUpdate],
    video_allocation_revision: u64,
    outstanding_controls: &BTreeMap<ConnectionId, usize>,
    now: Instant,
) -> Option<Instant> {
    let allocation_plan_is_current =
        state.topology.video_allocation_revision() == video_allocation_revision;
    let reconcile_planned_budgets =
        !allocation_plan_is_current || outstanding_controls.values().any(|count| *count > 0);
    let receiver_controls_accepted = |connection| {
        outstanding_controls
            .get(&connection)
            .is_none_or(|count| *count == 0)
    };
    let mut next_deadline = None;
    // The allocation revision covers the captured subscriptions, sources and
    // exact routes. Check it before allocation writes advance it within this turn.
    if allocation_plan_is_current {
        for receiver in receivers {
            let accepted = receiver_controls_accepted(receiver.connection_id);
            let Some(user) =
                state.user_mut_for_connection(&receiver.receiver, receiver.connection_id)
            else {
                continue;
            };
            let soft_pause_deadline = receiver.allocation.soft_pause_deadline;
            // Recovery ends continuity even when a sibling control rejects.
            if soft_pause_deadline.is_none() || accepted {
                user.allocation.soft_pause_deadline = soft_pause_deadline;
            }
            // A rejected sibling cannot cancel an already committed future hold.
            // Newly proposed deadlines still require acceptance and due retries
            // remain unscheduled.
            let deadline = if accepted {
                receiver.next_deadline
            } else {
                receiver.retained_deadline
            };
            if let Some(deadline) = deadline.filter(|deadline| *deadline > now) {
                next_deadline =
                    Some(next_deadline.map_or(deadline, |next: Instant| next.min(deadline)));
            }
        }
        // Cancellation follows eligibility, not transport acceptance. Rejected
        // downsteps must not leave an old upgrade eligible through an interruption.
        for route in receivers
            .iter()
            .flat_map(|receiver| &receiver.budget_routes)
            .filter(|route| route.interrupts_upgrade)
        {
            state
                .topology
                .update_consumer_upgrade(&route.key, route.source_id, &route.route, None);
        }
        for update in updates.iter().flatten() {
            if update.interrupts_upgrade {
                state.topology.update_consumer_upgrade(
                    &update.key,
                    update.source_id,
                    &update.route,
                    None,
                );
            }
        }
    }
    for batch in updates {
        batch.retain_mut(|update| {
            let committed = state.topology.update_consumer_allocation(
                &update.key,
                update.source_id,
                &update.route,
                |allocation| *allocation = update.allocation,
            );
            // A transition implies a changed control, so its receiver
            // reconciles whenever any control rejected or the plan went stale.
            if committed
                && update.transition.is_some()
                && reconcile_planned_budgets
                && !route_transition_remains_observable(state, update)
            {
                update.transition = None;
            }
            if let UpgradeChange::Set(pending_upgrade) = update.upgrade
                && committed
                && allocation_plan_is_current
                && receiver_controls_accepted(update.route.consumer_session_key().connection_id())
                && state.user_connection_id(&update.key.receiver)
                    == Some(update.route.consumer_session_key().connection_id())
            {
                state.topology.update_consumer_upgrade(
                    &update.key,
                    update.source_id,
                    &update.route,
                    pending_upgrade,
                );
            }
            committed
        });
    }
    for receiver in receivers {
        let budget = if reconcile_planned_budgets && !receiver.budget_routes.is_empty() {
            reconciled_budget(state, receiver)
        } else {
            allocation_plan_is_current.then_some(receiver.allocation.budget)
        };
        if let Some(budget) = budget
            && let Some(user) =
                state.user_mut_for_connection(&receiver.receiver, receiver.connection_id)
        {
            user.allocation.budget = budget;
        }
    }
    next_deadline
}

fn route_transition_remains_observable(
    state: &RoomState,
    update: &ConsumerPacketSelectionUpdate,
) -> bool {
    state.user_connection_id(&update.key.receiver)
        == Some(update.route.consumer_session_key().connection_id())
        && state
            .topology
            .committed_consumer_route_for_key(&update.key)
            .is_some_and(|route| {
                route.source.descriptor.source_id() == update.source_id
                    && route.route == &update.route
                    && route.source.active
                    && route.intent.is_active()
            })
}

/// Rebuilds a receiver budget from the allocations the room now holds.
///
/// Async route controls may accept only part of the plan. Captured bitrates
/// stand in for ridless observations, which are unavailable after the
/// transport await. Returns `None`, which keeps the previous budget, when a
/// participating consumer matches neither its captured nor its planned
/// allocation, so no partial receiver-wide view is published.
fn reconciled_budget(
    state: &RoomState,
    receiver: &ReceiverUpdate,
) -> Option<ReceiverVideoBudgetDiagnostics> {
    let mut active_route_count = 0;
    let mut selected_video_bitrate = Bitrate::zero();
    let mut planned_routes = receiver.budget_routes.iter().peekable();
    for route in state
        .topology
        .committed_consumer_routes_for_user(&receiver.receiver)
        .filter(|route| {
            receiver.connection_id == route.route.consumer_session_key().connection_id()
        })
    {
        let policy = route.source.descriptor.policy();
        if route.source.descriptor.media_kind() != MediaKind::Video
            || (policy.adaptation() == SourceAdaptationPolicy::None
                && policy.video_bitrate_cap().is_none())
        {
            continue;
        }
        while planned_routes
            .next_if(|planned| &planned.key < route.key)
            .is_some()
        {}
        let participating = route.source.active && route.intent.is_active();
        let selected_bitrate = planned_routes
            .next_if(|planned| &planned.key == route.key)
            .filter(|planned| {
                planned.source_id == route.source.descriptor.source_id()
                    && planned.route == *route.route
            })
            .and_then(|planned| {
                if planned.planned == route.allocation {
                    Some(planned.bitrate.planned)
                } else {
                    (planned.captured == route.allocation).then_some(planned.bitrate.captured)
                }
            });
        let Some(selected_bitrate) = selected_bitrate else {
            if participating {
                return None;
            }
            continue;
        };
        if participating && route.allocation.allows_delivery() {
            active_route_count += 1;
            selected_video_bitrate = selected_video_bitrate.saturating_add(selected_bitrate);
        }
    }
    let planned = receiver.allocation.budget;
    Some(ReceiverVideoBudgetDiagnostics {
        latest_receiver_bandwidth: planned.latest_receiver_bandwidth,
        selected_video_budget: planned.selected_video_budget,
        active_video_route_count: active_route_count,
        selected_video_bitrate,
    })
}

pub(super) fn commit_featured_user_updates(
    state: &mut RoomState,
    updates: &[FeaturedUserUpdate],
) -> Option<MessageFanout> {
    let mut changed_user_ids = Vec::new();
    for update in updates {
        let Some(user) = state.user_mut_for_connection(&update.user_id, update.connection_id)
        else {
            continue;
        };
        if user.featured() == update.featured {
            continue;
        }
        user.set_featured(update.featured);
        changed_user_ids.push(update.user_id.clone());
    }
    if changed_user_ids.is_empty() {
        return None;
    }
    let snapshot = changed_user_ids
        .into_iter()
        .filter_map(|user_id| state.user_info_snapshot(&user_id))
        .collect();
    Some(state.fanout_all(RoomEventMessage::UserInfoChanged(snapshot)))
}

pub(super) fn record_committed_selection_updates(
    room: &Room,
    updates: &[ConsumerPacketSelectionUpdate],
) {
    for update in updates {
        if update.packet_gate.is_some() {
            let selector = observability::source_selection_kind(update.allocation.selector());
            room.metrics.room().source_selection_updates[selector].increment();
        }
        let Some(transition) = update.transition else {
            continue;
        };
        let (metric_outcome, outcome, reason) = match transition {
            VideoRouteTransition::Degraded => (BudgetSolverOutcome::Degraded, "degraded", None),
            VideoRouteTransition::Paused { reason } => {
                (BudgetSolverOutcome::Paused, "paused", Some(reason))
            }
            VideoRouteTransition::Resumed { cleared_reason } => (
                BudgetSolverOutcome::Resumed,
                "resumed",
                Some(cleared_reason),
            ),
        };
        room.metrics.room().budget_solver_outcomes[metric_outcome].increment();
        let consumer = update.route.consumer_session_key();
        let source = update.route.source_session_key();
        let selector = update.allocation.selector();
        info!(
            event = telemetry_event::SOURCE_POLICY_ROUTE_CHANGED,
            room_id = room.uuid(),
            user_id = %consumer.user_id().path_segment(),
            connection_id = consumer.connection_id().as_u64(),
            media_worker_id = consumer.media_worker_id().as_usize(),
            transport_media_id = update.route.consumer_transport_media_id().as_u64(),
            producer_user_id = %source.user_id().path_segment(),
            source_transport_media_id = update.route.source_transport_media_id().as_u64(),
            stream_id = %update.key.stream,
            outcome,
            reason = reason.map(policy_pause_reason_name),
            latest_receiver_bandwidth_estimate_bps = update
                .budget
                .latest_receiver_bandwidth
                .map(Bitrate::as_bps),
            selected_video_budget_bps = update.budget.selected_video_budget.map(Bitrate::as_bps),
            planned_active_video_route_count = update.budget.active_video_route_count,
            planned_selected_video_bitrate_bps = update.budget.selected_video_bitrate.as_bps(),
            selector = source_selector_name(selector),
            selected_encoding_id = selector.selected_encoding().map(SourceEncodingId::as_u64),
            selected_estimated_bitrate_bps = update.selected_estimated_bitrate.map(Bitrate::as_bps),
            "source policy route changed"
        );
    }
}

const fn source_selector_name(selector: SourceSelector) -> &'static str {
    match selector {
        SourceSelector::Open => "open",
        SourceSelector::Encoding(_) => "encoding",
    }
}

const fn policy_pause_reason_name(reason: PolicyPauseReason) -> &'static str {
    match reason {
        PolicyPauseReason::BudgetPressure => "budget_pressure",
        PolicyPauseReason::HiddenTile => "hidden_tile",
        PolicyPauseReason::OverflowTile => "overflow_tile",
        PolicyPauseReason::MissingUsableLayer => "missing_usable_layer",
        PolicyPauseReason::AudioSpeakerLimit => "audio_speaker_limit",
        PolicyPauseReason::ReceiverDeafened => "receiver_deafened",
        PolicyPauseReason::VideoDownloadLimit => "video_download_limit",
        PolicyPauseReason::SourceBitrateLimit => "source_bitrate_limit",
    }
}
