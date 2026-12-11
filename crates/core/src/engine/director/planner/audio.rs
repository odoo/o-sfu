use o_sfu_router::MediaKind;

use super::{PolicyFacts, RouteFacts, RoutePlan, speakers::SpeakerPlan};
use crate::{Bitrate, engine::source_model::PolicyPauseReason};

const AUDIO_PAUSE_REASONS: [PolicyPauseReason; 2] = [
    PolicyPauseReason::AudioSpeakerLimit,
    PolicyPauseReason::ReceiverDeafened,
];

/// Plans the activity of every considered audio consumer.
///
/// The policy computes one room-wide admitted active-speaker set and applies it
/// to every considered receiver route.
///
/// # Policy Invariants
///
/// 1. **Deafness Dominance**: If a receiver is deafened, each considered audio route is paused
///    with [`PolicyPauseReason::ReceiverDeafened`]. When undeafened, routes are not blindly
///    resumed; they are re-evaluated against the current active speaker quota.
/// 2. **Low-Latency Voice Onset**: For a receiver that is not deafened, sources outside the
///    room-wide active-source set remain unpaused by audio route policy. The worker-local audio
///    level gate is separate and opens before destination planning on the first packet at or
///    above the speech threshold, so that packet does not wait for a policy turn.
/// 3. **Active Speaker Admission**: When the room has more active speakers than
///    `max_active_audio_speakers`, screen-sharers are admitted first. Sources otherwise retain
///    room ranking by newest observation, audio level and source id. Sources beyond the limit are
///    paused with [`PolicyPauseReason::AudioSpeakerLimit`].
/// 4. **Pause Reason Ownership**: Audio policy sets only reasons in [`AUDIO_PAUSE_REASONS`].
///    It clears a pause only when the current reason belongs to that set.
///
/// ```text
///                     Incoming Audio Route (Receiver, Source)
///                                         |
///                                         v
///                         +-------------------------------+
///                         |   Is Receiver Deafened?       | -- yes --> [ Pause: ReceiverDeafened ]
///                         +-------------------------------+
///                                         | no
///                                         v
///                         +-------------------------------+
///                         |   Is Source in Room Active    | -- no  --> [ No Audio-Owned Pause ]
///                         |   Set?                        |             (level gate is separate)
///                         +-------------------------------+
///                                         | yes
///                                         v
///                         +-------------------------------+
///                         |   Within Active Speaker Cap?  | -- yes --> [ No Audio-Owned Pause ]
///                         |  (Screen-sharers prioritized) |
///                         +-------------------------------+
///                                         | no
///                                         v
///                             [ Pause: AudioSpeakerLimit ]
/// ```
pub(super) fn plan(facts: &PolicyFacts<'_>, speakers: &SpeakerPlan, plans: &mut [RoutePlan]) {
    for (route, plan) in facts.routes.iter().zip(plans) {
        if route.source.media_kind() != MediaKind::Audio {
            continue;
        }
        let next_reason = pause_reason(facts, speakers, route);
        // Clear only pause reasons owned by audio policy. A refresh must not
        // resume a route still withheld by another policy.
        if next_reason.is_none() && !owns_pause_reason(route.allocation.pause_reason()) {
            continue;
        }
        plan.allocation.pause_reason = next_reason;
    }
}

/// Bandwidth each receiver reserves for admitted audio before video budgeting.
///
/// Each receiver reserves `audio_reserve_per_speaker` for every admitted audio
/// route it consumes, so a receiver that disabled audio, deafened itself or
/// consumes nothing reserves nothing and keeps its full video budget. The
/// reserve is fixed per route, so it does not depend on policy-turn cadence.
/// A zero per-speaker rate, the default, disables the reservation.
pub(super) fn reserve_by_receiver(facts: &PolicyFacts<'_>, speakers: &SpeakerPlan) -> Vec<Bitrate> {
    let per_speaker = facts.tuning.audio_reserve_per_speaker;
    let mut reserves = vec![Bitrate::zero(); facts.receivers.len()];
    if per_speaker.as_bps() == 0 || speakers.admitted_audio.is_empty() {
        return reserves;
    }
    for route in &facts.routes {
        if route.source.media_kind() != MediaKind::Audio
            || !speakers.admitted_audio.contains(&route.source.source_id())
            || receiver_deaf(facts, route)
        {
            continue;
        }
        if let Some(reserve) = reserves.get_mut(route.receiver) {
            *reserve = reserve.saturating_add(per_speaker);
        }
    }
    reserves
}

fn pause_reason(
    facts: &PolicyFacts<'_>,
    speakers: &SpeakerPlan,
    route: &RouteFacts<'_>,
) -> Option<PolicyPauseReason> {
    // Deafness dominates speaker admission. Undeafening recomputes the cap
    // instead of blindly resuming every audio route.
    if receiver_deaf(facts, route) {
        return Some(PolicyPauseReason::ReceiverDeafened);
    }
    speakers
        .limited_audio
        .contains(&route.source.source_id())
        .then_some(PolicyPauseReason::AudioSpeakerLimit)
}

fn receiver_deaf(facts: &PolicyFacts<'_>, route: &RouteFacts<'_>) -> bool {
    facts
        .receivers
        .get(route.receiver)
        .is_some_and(|receiver| receiver.deaf)
}

fn owns_pause_reason(current_reason: Option<PolicyPauseReason>) -> bool {
    current_reason.is_some_and(|reason| AUDIO_PAUSE_REASONS.contains(&reason))
}
