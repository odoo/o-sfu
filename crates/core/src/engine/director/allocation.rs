//! Values Director decides into. Room records embed them and hand `&mut` to
//! Director, so their fields change only here.
//!
//! ```text
//! ActiveUser.allocation           ReceiverAllocation: budget, soft-pause deadline
//! CurrentPublication.allocation   RouteAllocation: selector, pause reason
//! CommittedConsumerRoute          Option<PendingUpgrade>: dropped with the route
//! ```

use std::time::Instant;

use o_sfu_router::MediaKind;

use crate::{
    Bitrate,
    engine::source_model::{PolicyPauseReason, SourceSelector, SourceSubscriptionIntent},
};

/// What one consumer gets: the encoding its gate forwards and the policy
/// reason that withholds delivery.
///
/// Receiver intent stays with the subscription. A pause reason withholds
/// delivery without erasing that intent.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(in crate::engine) struct RouteAllocation {
    pub(super) selector: SourceSelector,
    pub(super) pause_reason: Option<PolicyPauseReason>,
}

impl RouteAllocation {
    pub(in crate::engine) const fn selector(self) -> SourceSelector {
        self.selector
    }

    pub(in crate::engine) const fn pause_reason(self) -> Option<PolicyPauseReason> {
        self.pause_reason
    }

    pub(in crate::engine) const fn allows_delivery(self) -> bool {
        self.pause_reason.is_none()
    }

    /// Whether packets reach the receiver: its intent wants the stream and no
    /// policy pause withholds it.
    pub(in crate::engine) const fn delivers(self, intent: SourceSubscriptionIntent) -> bool {
        intent.is_active() && self.allows_delivery()
    }

    /// Pauses a route set up between policy turns that its receiver cannot
    /// take yet: audio while the receiver is deaf, video beyond its download
    /// limit. The next turn reevaluates both.
    #[must_use]
    pub(in crate::engine) fn admit_setup(
        mut self,
        kind: MediaKind,
        receiver_deaf: bool,
        video_download_limit_reached: bool,
    ) -> Self {
        if !self.allows_delivery() {
            return self;
        }
        match kind {
            MediaKind::Audio if receiver_deaf => self.pause_for_deaf_receiver(),
            MediaKind::Video if video_download_limit_reached => {
                self.pause_reason = Some(PolicyPauseReason::VideoDownloadLimit);
            }
            MediaKind::Audio | MediaKind::Video => {}
        }
        self
    }

    /// Deafness dominates every other audio pause reason.
    pub(in crate::engine) const fn pause_for_deaf_receiver(&mut self) {
        self.pause_reason = Some(PolicyPauseReason::ReceiverDeafened);
    }
}

/// What Director last committed for one receiver connection.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(in crate::engine) struct ReceiverAllocation {
    pub(super) budget: ReceiverVideoBudgetDiagnostics,
    /// Continuous receiver pressure survives victim changes within this connection.
    pub(super) soft_pause_deadline: Option<Instant>,
}

impl ReceiverAllocation {
    pub(in crate::engine) const fn budget(self) -> ReceiverVideoBudgetDiagnostics {
        self.budget
    }

    pub(in crate::engine) const fn soft_pause_deadline(self) -> Option<Instant> {
        self.soft_pause_deadline
    }
}

/// Receiver video budget facts behind the last committed allocation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(in crate::engine) struct ReceiverVideoBudgetDiagnostics {
    pub(super) latest_receiver_bandwidth: Option<Bitrate>,
    pub(super) selected_video_budget: Option<Bitrate>,
    pub(super) active_video_route_count: usize,
    pub(super) selected_video_bitrate: Bitrate,
}

impl ReceiverVideoBudgetDiagnostics {
    pub(in crate::engine) const fn latest_receiver_bandwidth(self) -> Option<Bitrate> {
        self.latest_receiver_bandwidth
    }

    pub(in crate::engine) const fn selected_video_budget(self) -> Option<Bitrate> {
        self.selected_video_budget
    }

    pub(in crate::engine) const fn active_video_route_count(self) -> usize {
        self.active_video_route_count
    }

    pub(in crate::engine) const fn selected_video_bitrate(self) -> Bitrate {
        self.selected_video_bitrate
    }
}

/// Upgrade target whose eligibility must stay continuous until `deadline`.
///
/// The hold lives in the committed consumer, so a replaced route drops it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) struct PendingUpgrade {
    pub(super) selector: SourceSelector,
    pub(super) deadline: Instant,
}

impl PendingUpgrade {
    pub(in crate::engine) const fn selector(self) -> SourceSelector {
        self.selector
    }

    pub(in crate::engine) const fn deadline(self) -> Instant {
        self.deadline
    }
}
