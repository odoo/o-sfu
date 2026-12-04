use std::time::Instant;

use o_sfu_transport::TransportConsumerRoute;

pub(in crate::engine) use super::turn::SourcePolicyTransaction;
use super::{
    ConsumerPacketSelectionUpdate,
    action::UpgradeChange,
    allocation::{
        PendingUpgrade, ReceiverAllocation, ReceiverVideoBudgetDiagnostics, RouteAllocation,
    },
};
use crate::engine::{
    room::{Room, SubscriptionKey},
    source_model::{PolicyPauseReason, PublishedSourceId, SourceSelector},
};

impl SourcePolicyTransaction {
    pub(in crate::engine) async fn execute(self, room: &Room) {
        self.commit(room).await;
    }
}

impl ConsumerPacketSelectionUpdate {
    /// Activity control that pauses an open consumer for `reason`.
    pub(in crate::engine) fn pause(
        key: SubscriptionKey,
        source_id: PublishedSourceId,
        route: TransportConsumerRoute,
        reason: PolicyPauseReason,
    ) -> Self {
        Self {
            key,
            source_id,
            route,
            allocation: RouteAllocation {
                selector: SourceSelector::Open,
                pause_reason: Some(reason),
            },
            budget: ReceiverVideoBudgetDiagnostics::default(),
            transition: None,
            selected_estimated_bitrate: None,
            upgrade: UpgradeChange::Unchanged,
            interrupts_upgrade: false,
            packet_gate: None,
            route_activity_changed: true,
            request_keyframe: false,
        }
    }
}

impl PendingUpgrade {
    pub(in crate::engine) const fn for_test(selector: SourceSelector, deadline: Instant) -> Self {
        Self { selector, deadline }
    }
}

impl RouteAllocation {
    pub(in crate::engine) const fn for_test(
        selector: SourceSelector,
        pause_reason: Option<PolicyPauseReason>,
    ) -> Self {
        Self {
            selector,
            pause_reason,
        }
    }
}

impl ReceiverAllocation {
    pub(in crate::engine) const fn set_soft_pause_deadline_for_test(
        &mut self,
        deadline: Option<Instant>,
    ) {
        self.soft_pause_deadline = deadline;
    }
}
