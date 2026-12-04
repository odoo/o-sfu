mod input;
mod solver;

use std::time::Instant;

pub(in crate::engine::director) use self::{input::layout_role, solver::VideoAdmissionRank};
use super::{PolicyFacts, PolicyPlan, speakers::SpeakerPlan};
use crate::Bitrate;

/// Plans each receiver's video consumers and adds their demand to its BWE target.
pub(super) fn plan(
    facts: &PolicyFacts<'_>,
    speakers: &SpeakerPlan,
    audio_reserves: &[Bitrate],
    now: Instant,
    plan: &mut PolicyPlan,
) {
    let routes = input::receiver_video_routes(facts, speakers, audio_reserves);
    // `PolicyFacts::routes` is ordered with the receiver first, so each chunk
    // holds one complete receiver allocation.
    for receiver_routes in routes.chunk_by(|left, right| left.receiver == right.receiver) {
        let Some(receiver) = receiver_routes.first().map(|route| route.receiver) else {
            continue;
        };
        let (Some(receiver_facts), Some(receiver_plan)) = (
            facts.receivers.get(receiver),
            plan.receivers.get_mut(receiver),
        ) else {
            continue;
        };
        solver::plan_receiver(
            receiver_routes,
            facts.media_limits.max_video_downloads_per_receiver(),
            facts.tuning,
            receiver_facts.allocation.soft_pause_deadline,
            now,
            receiver_plan,
            &mut plan.routes,
        );
    }
}
