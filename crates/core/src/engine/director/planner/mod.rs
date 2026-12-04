//! Pure receiver policy: facts and time in, allocations and wakeups out.
//!
//! [`plan`] takes no lock, reads no clock, applies no control and emits no
//! telemetry. Turn execution captures [`PolicyFacts`] under the room read
//! guard and applies the returned [`PolicyPlan`] after transport accepts it.
//!
//! ```text
//! speakers -> audio admission -> per receiver video:
//!   filter -> plan -> download limit -> overload fit -> dwell -> route plans
//! ```

mod audio;
mod speakers;
#[cfg(test)]
#[path = "TESTS/mod.rs"]
mod tests;
mod video;

use std::time::Instant;

use o_sfu_model::{UserId, VideoLayoutIntent};

pub(super) use self::video::{VideoAdmissionRank, layout_role};
use super::allocation::{PendingUpgrade, ReceiverAllocation, RouteAllocation};
use crate::{
    Bitrate, RoomMediaLimits, VideoAdaptationTuning,
    engine::source_model::{PolicyPauseReason, PublishedSourceDescriptor, PublishedSourceId},
};

/// Room facts and transport observations one policy turn plans from.
#[derive(Debug)]
pub(super) struct PolicyFacts<'facts> {
    /// Every room user, ordered by user id.
    pub(super) receivers: Vec<ReceiverFacts<'facts>>,
    /// Consumers whose source and subscription are active, ordered by
    /// receiver, publisher and stream. Policy-paused consumers stay listed so
    /// a later turn can resume them.
    pub(super) routes: Vec<RouteFacts<'facts>>,
    /// Speaker observations of the room's active sources.
    pub(super) speakers: Vec<SpeakerFacts>,
    pub(super) media_limits: RoomMediaLimits,
    pub(super) tuning: VideoAdaptationTuning,
}

#[derive(Debug)]
pub(super) struct ReceiverFacts<'facts> {
    pub(super) user_id: &'facts UserId,
    pub(super) deaf: bool,
    pub(super) featured: Option<bool>,
    /// Bandwidth estimate of the receiver's current connection.
    pub(super) bandwidth: Option<Bitrate>,
    pub(super) allocation: ReceiverAllocation,
}

#[derive(Debug)]
pub(super) struct RouteFacts<'facts> {
    /// Index of the consumer's receiver in [`PolicyFacts::receivers`].
    pub(super) receiver: usize,
    pub(super) source: &'facts PublishedSourceDescriptor,
    /// Source bitrate observed across all of its encodings.
    pub(super) source_bitrate: Option<Bitrate>,
    pub(super) layout: Option<VideoLayoutIntent>,
    pub(super) allocation: RouteAllocation,
    pub(super) pending_upgrade: Option<PendingUpgrade>,
}

#[derive(Debug)]
pub(super) struct SpeakerFacts {
    pub(super) source_id: PublishedSourceId,
    pub(super) observed_at: Instant,
    pub(super) audio_level_dbov: Option<i8>,
    pub(super) owner_screensharing: bool,
    /// Owner the speaker features: the detector's owner while that owner has
    /// a promotable source in the same group.
    pub(super) featured_owner: Option<UserId>,
}

#[derive(Debug)]
pub(super) struct PolicyPlan {
    /// Aligned with [`PolicyFacts::routes`].
    pub(super) routes: Vec<RoutePlan>,
    /// Aligned with [`PolicyFacts::receivers`].
    pub(super) receivers: Vec<ReceiverPlan>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RoutePlan {
    pub(super) allocation: RouteAllocation,
    pub(super) pending_upgrade: Option<PendingUpgrade>,
    /// The plan cancels or retargets the captured upgrade hold.
    pub(super) interrupts_upgrade: bool,
    /// A new encoding or a resumed route may not share the receiver's last
    /// decodable reference chain.
    pub(super) request_keyframe: bool,
    pub(super) transition: Option<VideoRouteTransition>,
    /// Estimated bitrate of the planned encoding, reported with a transition.
    pub(super) selected_estimated_bitrate: Option<Bitrate>,
    /// Set on the video consumers that share their receiver's video budget.
    pub(super) budget_bitrate: Option<BudgetBitrate>,
}

/// Bitrate one consumer counts against its receiver's video budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct BudgetBitrate {
    pub(super) captured: Bitrate,
    pub(super) planned: Bitrate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ReceiverPlan {
    pub(super) allocation: ReceiverAllocation,
    /// Audio reserve plus the video demand that bandwidth probing aims for.
    pub(super) bwe_target: Bitrate,
    pub(super) featured: Option<bool>,
    /// Earliest future wakeup of the planned allocation.
    pub(super) next_deadline: Option<Instant>,
    /// Earliest future wakeup that was already committed. It survives the
    /// rejection of a sibling control.
    pub(super) retained_deadline: Option<Instant>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum VideoRouteTransition {
    Degraded,
    Paused { reason: PolicyPauseReason },
    Resumed { cleared_reason: PolicyPauseReason },
}

impl RoutePlan {
    const fn unchanged(route: &RouteFacts<'_>) -> Self {
        Self {
            allocation: route.allocation,
            pending_upgrade: route.pending_upgrade,
            interrupts_upgrade: false,
            request_keyframe: false,
            transition: None,
            selected_estimated_bitrate: None,
            budget_bitrate: None,
        }
    }
}

#[must_use]
pub(super) fn plan(facts: &PolicyFacts<'_>, now: Instant) -> PolicyPlan {
    let speakers = speakers::SpeakerPlan::new(facts);
    let audio_reserves = audio::reserve_by_receiver(facts, &speakers);
    let mut plan = PolicyPlan {
        routes: facts.routes.iter().map(RoutePlan::unchanged).collect(),
        receivers: facts
            .receivers
            .iter()
            .zip(&audio_reserves)
            .map(|(receiver, &audio_reserve)| ReceiverPlan {
                allocation: ReceiverAllocation::default(),
                bwe_target: audio_reserve,
                featured: speakers.featured(receiver),
                next_deadline: None,
                retained_deadline: None,
            })
            .collect(),
    };
    audio::plan(facts, &speakers, &mut plan.routes);
    video::plan(facts, &speakers, &audio_reserves, now, &mut plan);
    plan
}
