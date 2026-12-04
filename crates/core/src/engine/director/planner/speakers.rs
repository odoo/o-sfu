//! Room-wide speaker decisions shared by audio admission, video layout and the
//! featured flag.

use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
};

use o_sfu_model::UserId;

use super::{PolicyFacts, ReceiverFacts, SpeakerFacts};
use crate::engine::source_model::PublishedSourceId;

const ACTIVE_SPEAKER_FEATURED_CLEAR_LIMIT: usize = 5;

#[derive(Debug)]
pub(super) struct SpeakerPlan {
    /// Audio sources within the room's active speaker limit.
    pub(super) admitted_audio: BTreeSet<PublishedSourceId>,
    /// Observed audio sources beyond the room's active speaker limit.
    pub(super) limited_audio: BTreeSet<PublishedSourceId>,
    /// Owners whose video layouts resolve as active speakers.
    pub(super) featured_source_owners: BTreeSet<UserId>,
    pub(super) rank_by_owner: BTreeMap<UserId, usize>,
    featured_user: Option<UserId>,
}

impl SpeakerPlan {
    pub(super) fn new(facts: &PolicyFacts<'_>) -> Self {
        let ranked = rank(&facts.speakers);
        let admitted_audio =
            admitted_audio_sources(&ranked, facts.media_limits.max_active_audio_speakers());
        let limited_audio = ranked
            .iter()
            .map(|speaker| speaker.source_id)
            .filter(|source_id| !admitted_audio.contains(source_id))
            .collect();
        let mut featured_source_owners = BTreeSet::new();
        let mut rank_by_owner = BTreeMap::new();
        let mut featured_user = None;
        for (index, owner) in ranked
            .iter()
            .filter_map(|speaker| speaker.featured_owner.as_ref())
            .enumerate()
        {
            if index == 0 {
                featured_user = Some(owner.clone());
            }
            // The clear limit counts eligible sources before owner deduplication.
            if index < ACTIVE_SPEAKER_FEATURED_CLEAR_LIMIT {
                featured_source_owners.insert(owner.clone());
            }
            let next_rank = rank_by_owner.len();
            rank_by_owner.entry(owner.clone()).or_insert(next_rank);
        }
        Self {
            admitted_audio,
            limited_audio,
            featured_source_owners,
            rank_by_owner,
            featured_user,
        }
    }

    /// Features the top speaker and clears the flag of everyone else. Without
    /// a speaker, flags already set clear and unset flags stay unset.
    pub(super) fn featured(&self, receiver: &ReceiverFacts<'_>) -> Option<bool> {
        self.featured_user.as_ref().map_or_else(
            || receiver.featured.map(|_| false),
            |featured_user| Some(featured_user == receiver.user_id),
        )
    }
}

/// Most recent observation first, then the loudest, then the source id.
fn rank(speakers: &[SpeakerFacts]) -> Vec<&SpeakerFacts> {
    let mut ranked = speakers.iter().collect::<Vec<_>>();
    ranked.sort_unstable_by_key(|speaker| {
        (
            Reverse(speaker.observed_at),
            Reverse(speaker.audio_level_dbov.unwrap_or(i8::MIN)),
            speaker.source_id,
        )
    });
    ranked
}

/// Admits ranked speakers up to `limit`, screen sharers first.
fn admitted_audio_sources(ranked: &[&SpeakerFacts], limit: usize) -> BTreeSet<PublishedSourceId> {
    let mut admitted = BTreeSet::new();
    let mut deferred = Vec::with_capacity(limit);
    for speaker in ranked {
        if admitted.len() == limit {
            break;
        }
        if speaker.owner_screensharing {
            admitted.insert(speaker.source_id);
        } else if deferred.len() < limit - admitted.len() {
            deferred.push(speaker.source_id);
        }
    }
    admitted.extend(deferred.into_iter().take(limit - admitted.len()));
    admitted
}
