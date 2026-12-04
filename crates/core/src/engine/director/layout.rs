//! Layout roles Director gives Room between policy turns.

use o_sfu_model::{UserId, VideoLayoutIntent};
use o_sfu_router::MediaKind;

use super::planner::{self, VideoAdmissionRank};
use crate::engine::{
    room::{RoomState, SubscriptionKey},
    source_model::{
        PublishedSourceDescriptor, PublishedSourceId, SourceRoomPolicySelector, SourceRoutePriority,
    },
};

/// Orders consumer setups before their first policy turn.
///
/// Setup has no active-speaker snapshot, so video ranks by layout role alone
/// and the next policy turn applies the speaker order. Audio shares the
/// priority of pinned or featured video and the source id breaks their tie.
#[must_use]
pub(in crate::engine) fn initial_video_admission_rank(
    state: &RoomState,
    receiver: &UserId,
    kind: MediaKind,
    source_id: PublishedSourceId,
) -> VideoAdmissionRank {
    if kind != MediaKind::Video {
        return VideoAdmissionRank::new(SourceRoutePriority::PinnedOrFeatured, None, source_id);
    }
    let Some(source) = state.topology.sources().source(source_id) else {
        return VideoAdmissionRank::new(SourceRoutePriority::HiddenOrOverflow, None, source_id);
    };
    let preference = layout_preference(state, receiver, &source.descriptor);
    VideoAdmissionRank::new(
        planner::layout_role(&source.descriptor, preference, false).priority(),
        None,
        source_id,
    )
}

/// Layout role shown in diagnostics. The committed featured flag stands in for
/// the speaker observations of a policy turn.
#[must_use]
pub(in crate::engine) fn diagnostics_video_layout_role(
    state: &RoomState,
    receiver: &UserId,
    source: &PublishedSourceDescriptor,
) -> Option<SourceRoomPolicySelector> {
    let policy = source.policy().layout()?;
    let preference = layout_preference(state, receiver, source);
    let active_speaker = state
        .users
        .get(source.owner().user_id())
        .is_some_and(|user| user.featured() == Some(true));
    Some(policy.resolve(preference, active_speaker))
}

fn layout_preference(
    state: &RoomState,
    receiver: &UserId,
    source: &PublishedSourceDescriptor,
) -> Option<VideoLayoutIntent> {
    state
        .topology
        .route_graph()
        .intent(&SubscriptionKey::new(
            receiver,
            source.owner().user_id(),
            source.stream_id(),
        ))
        .layout()
}
