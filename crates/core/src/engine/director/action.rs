//! Records turn execution derives from a plan. Each carries the room identity
//! that its commit checks again after the transport await.

use std::time::Instant;

use o_sfu_model::UserId;
use o_sfu_transport::{
    ConsumerActivity, ConsumerRouteControl, SourcePacketGate, TransportConsumerRoute,
};

use super::{
    allocation::{
        PendingUpgrade, ReceiverAllocation, ReceiverVideoBudgetDiagnostics, RouteAllocation,
    },
    planner::{BudgetBitrate, RoutePlan, VideoRouteTransition},
};
use crate::{
    Bitrate, ConnectionId,
    engine::{
        room::{ConsumerRouteView, SubscriptionKey},
        source_model::{PublishedSourceDescriptor, PublishedSourceId, SourceSelector},
    },
};

/// Budgeted video consumer of a receiver whose controls changed. Partial
/// transport acceptance reconciles the receiver budget from these.
#[derive(Debug)]
pub(super) struct VideoRouteAllocation {
    pub(super) key: SubscriptionKey,
    pub(super) source_id: PublishedSourceId,
    pub(super) route: TransportConsumerRoute,
    pub(super) interrupts_upgrade: bool,
    pub(super) captured: RouteAllocation,
    pub(super) planned: RouteAllocation,
    pub(super) bitrate: BudgetBitrate,
}

impl VideoRouteAllocation {
    pub(super) fn new(
        view: &ConsumerRouteView<'_>,
        plan: &RoutePlan,
        bitrate: BudgetBitrate,
    ) -> Self {
        Self {
            key: view.key.clone(),
            source_id: view.source.descriptor.source_id(),
            route: view.route.clone(),
            interrupts_upgrade: plan.interrupts_upgrade,
            captured: view.allocation,
            planned: plan.allocation,
            bitrate,
        }
    }
}

/// Receiver allocation a turn commits once its controls settle.
#[derive(Debug)]
pub(super) struct ReceiverUpdate {
    pub(super) receiver: UserId,
    pub(super) connection_id: ConnectionId,
    pub(super) allocation: ReceiverAllocation,
    pub(super) next_deadline: Option<Instant>,
    /// Existing eligible wakeups survive rejection of an unrelated control.
    pub(super) retained_deadline: Option<Instant>,
    /// Ordered by [`SubscriptionKey`] for linear reconciliation. Empty unless
    /// a control of one of the receiver's budgeted consumers changed.
    pub(super) budget_routes: Vec<VideoRouteAllocation>,
}

/// Only changed upgrade state requires validation and a topology write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UpgradeChange {
    Unchanged,
    Set(Option<PendingUpgrade>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::engine) struct ConsumerPacketSelectionUpdate {
    pub(super) key: SubscriptionKey,
    pub(super) source_id: PublishedSourceId,
    pub(in crate::engine) route: TransportConsumerRoute,
    pub(super) allocation: RouteAllocation,
    /// Planned budget of the receiver, reported with a transition.
    pub(super) budget: ReceiverVideoBudgetDiagnostics,
    pub(super) transition: Option<VideoRouteTransition>,
    pub(super) selected_estimated_bitrate: Option<Bitrate>,
    pub(super) upgrade: UpgradeChange,
    pub(super) interrupts_upgrade: bool,
    pub(super) selector_changed: bool,
}

impl ConsumerPacketSelectionUpdate {
    /// Returns room state changes with optional transport operations.
    ///
    /// Returns `None` when the planned encoding has no negotiated RID.
    pub(super) fn try_new(
        view: &ConsumerRouteView<'_>,
        plan: &RoutePlan,
        budget: ReceiverVideoBudgetDiagnostics,
    ) -> Option<(Self, Option<ConsumerRouteControl>)> {
        let captured = view.allocation;
        let selector_changed = plan.allocation.selector() != captured.selector();
        let packet_gate = if selector_changed {
            Some(packet_gate(
                &view.source.descriptor,
                plan.allocation.selector(),
            )?)
        } else {
            None
        };
        let activity = (plan.allocation.pause_reason() != captured.pause_reason())
            .then(|| ConsumerActivity::from_active(plan.allocation.allows_delivery()));
        let control = ConsumerRouteControl::try_new(
            view.route.clone(),
            packet_gate,
            activity,
            plan.request_keyframe,
        );
        let update = Self {
            key: view.key.clone(),
            source_id: view.source.descriptor.source_id(),
            route: view.route.clone(),
            allocation: plan.allocation,
            budget,
            transition: plan.transition,
            selected_estimated_bitrate: plan.selected_estimated_bitrate,
            upgrade: if plan.pending_upgrade == view.pending_upgrade {
                UpgradeChange::Unchanged
            } else {
                UpgradeChange::Set(plan.pending_upgrade)
            },
            interrupts_upgrade: plan.interrupts_upgrade,
            selector_changed,
        };
        Some((update, control))
    }

    pub(in crate::engine) const fn route_active(&self) -> bool {
        self.allocation.allows_delivery()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct FeaturedUserUpdate {
    pub(super) user_id: UserId,
    pub(super) connection_id: ConnectionId,
    pub(super) featured: Option<bool>,
}

/// Projects a selector into a source-worker packet gate.
///
/// Returns `None` when the selected encoding is unknown or has no negotiated RID.
fn packet_gate(
    source: &PublishedSourceDescriptor,
    selector: SourceSelector,
) -> Option<SourcePacketGate> {
    match selector {
        SourceSelector::Open => Some(SourcePacketGate::Open),
        SourceSelector::Encoding(encoding_id) => {
            // Never fall back to `Open`: it would forward every encoding while
            // room state records one selected encoding.
            let rid = source.encoding(encoding_id)?.rid()?;
            Some(SourcePacketGate::Rid(rid.as_str().to_owned()))
        }
    }
}
