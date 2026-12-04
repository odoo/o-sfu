use o_sfu_model::VideoLayoutIntent;
use o_sfu_router::MediaKind;

use super::super::{PolicyFacts, speakers::SpeakerPlan};
use crate::{
    Bitrate,
    engine::{
        director::allocation::{PendingUpgrade, RouteAllocation},
        source_model::{
            PublishedSourceDescriptor, SourceAdaptationPolicy, SourceRoomPolicySelector,
        },
    },
};

/// Video consumer with adaptation or a source bitrate cap.
#[derive(Debug)]
pub(super) struct ReceiverVideoRouteInput<'a> {
    /// Index in [`PolicyFacts::routes`].
    pub(super) index: usize,
    /// Index in [`PolicyFacts::receivers`].
    pub(super) receiver: usize,
    pub(super) user_count: usize,
    pub(super) source: &'a PublishedSourceDescriptor,
    pub(super) current: RouteAllocation,
    pub(super) pending_upgrade: Option<PendingUpgrade>,
    pub(super) layout_role: SourceRoomPolicySelector,
    pub(super) visible_scalable_route_count: usize,
    pub(super) active_speaker_rank: Option<usize>,
    pub(super) receiver_bandwidth: Option<Bitrate>,
    pub(super) source_bitrate: Option<Bitrate>,
    pub(super) audio_budget_reserve: Bitrate,
}

pub(super) fn receiver_video_routes<'a>(
    facts: &PolicyFacts<'a>,
    speakers: &SpeakerPlan,
    audio_reserves: &[Bitrate],
) -> Vec<ReceiverVideoRouteInput<'a>> {
    let mut routes = Vec::with_capacity(facts.routes.len());
    for (index, route) in facts.routes.iter().enumerate() {
        let source = route.source;
        if source.media_kind() != MediaKind::Video
            || (source.policy().adaptation() == SourceAdaptationPolicy::None
                && source.policy().video_bitrate_cap().is_none())
        {
            continue;
        }
        let Some(receiver) = facts.receivers.get(route.receiver) else {
            continue;
        };
        let owner = source.owner().user_id();
        routes.push(ReceiverVideoRouteInput {
            index,
            receiver: route.receiver,
            user_count: facts.receivers.len(),
            source,
            current: route.allocation,
            pending_upgrade: route.pending_upgrade,
            layout_role: layout_role(
                source,
                route.layout,
                speakers.featured_source_owners.contains(owner),
            ),
            visible_scalable_route_count: 1,
            active_speaker_rank: speakers.rank_by_owner.get(owner).copied(),
            receiver_bandwidth: receiver.bandwidth,
            source_bitrate: route.source_bitrate,
            audio_budget_reserve: audio_reserves
                .get(route.receiver)
                .copied()
                .unwrap_or_else(Bitrate::zero),
        });
    }
    for receiver_routes in routes.chunk_by_mut(|left, right| left.receiver == right.receiver) {
        let visible_scalable_route_count = receiver_routes
            .iter()
            .filter(|route| {
                route.source.policy().adaptation() == SourceAdaptationPolicy::ScalableVideo
                    && route.layout_role.counts_toward_visible_budget()
            })
            .count()
            .max(1);
        for route in receiver_routes {
            route.visible_scalable_route_count = visible_scalable_route_count;
        }
    }
    routes
}

/// Role a receiver's layout gives a source. Sources without a layout policy
/// stay hidden.
pub(in crate::engine::director) fn layout_role(
    source: &PublishedSourceDescriptor,
    preference: Option<VideoLayoutIntent>,
    active_speaker: bool,
) -> SourceRoomPolicySelector {
    source
        .policy()
        .layout()
        .map_or(SourceRoomPolicySelector::Hidden, |policy| {
            policy.resolve(preference, active_speaker)
        })
}
