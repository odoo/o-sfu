//! Whether each publisher sends the media of its sources.
//!
//! A source is needed while a consumer could take its packets:
//!
//! - an active subscription has a pending or committed route, whatever pause
//!   reason its allocation holds
//! - the room has a packet sink, which takes every source
//! - it is a detector and a needed promotable source of its owner shares its
//!   group, because speaker detection reads the detector's received packets
//!
//! ```text
//! Needed --unneeded--> Unneeded { stop_at } --stop_at passed--> Stopped
//!   ^                        |                                     |
//!   +--------needed----------+-----------------needed--------------+
//! ```
//!
//! Publishers stop only in `Stopped`, so a stop waits `upload_stop_dwell`
//! while a resume takes effect at the next source policy turn.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

use o_sfu_model::UserId;

use super::{PublishedSource, route_graph::RouteGraph, source_index::PublishedSources};
use crate::engine::{
    room::{
        RoomEventMessage, RoomState, SourcePolicyGuard, UserOutbound, outbound::OutboundSender,
    },
    source_model::{ActiveSpeakerPolicy, ActiveSpeakerSourceRole, PublishedSourceId, UserStreamId},
};

#[derive(Debug, Clone, Copy, Default)]
pub(super) enum UploadDemand {
    /// Clients send each new publication, so a new source starts here and
    /// needs no message.
    #[default]
    Needed,
    Unneeded {
        stop_at: Instant,
    },
    Stopped,
}

/// Uploads of every source of each publisher with a changed source, and the
/// earliest pending stop.
#[derive(Debug)]
pub(super) struct UploadDemandChanges {
    pub(super) uploads_by_owner: BTreeMap<UserId, BTreeMap<UserStreamId, bool>>,
    pub(super) next_stop: Option<Instant>,
}

/// What the last [`Self::update`] read. Turns skip the update while these
/// inputs still hold, so a missed [`Self::mark_stale`] leaves a source in its
/// previous state until another input changes.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct UploadDemandInputs {
    stale: bool,
    packet_sink: bool,
    next_stop: Option<Instant>,
}

impl UploadDemand {
    /// Whether the publisher sends this source's media.
    const fn uploads(self) -> bool {
        !matches!(self, Self::Stopped)
    }

    fn advance(self, needed: bool, now: Instant, dwell: Duration) -> Self {
        match self {
            _ if needed => Self::Needed,
            Self::Needed => Self::Unneeded {
                stop_at: now + dwell,
            },
            Self::Unneeded { stop_at } if stop_at <= now => Self::Stopped,
            Self::Unneeded { .. } | Self::Stopped => self,
        }
    }

    const fn stop_at(self) -> Option<Instant> {
        match self {
            Self::Unneeded { stop_at } => Some(stop_at),
            Self::Needed | Self::Stopped => None,
        }
    }
}

impl UploadDemandInputs {
    pub(super) fn mark_stale(&mut self) {
        self.stale = true;
    }

    /// When true, an update at `now` would move no source.
    pub(super) fn settled(&self, packet_sink: bool, now: Instant) -> bool {
        !self.stale
            && self.packet_sink == packet_sink
            && self.next_stop.is_none_or(|stop| now < stop)
    }

    pub(super) const fn next_stop(&self) -> Option<Instant> {
        self.next_stop
    }

    /// Advances every source toward its current need.
    pub(super) fn update(
        &mut self,
        sources: &mut PublishedSources,
        route_graph: &RouteGraph,
        packet_sink: bool,
        now: Instant,
        dwell: Duration,
    ) -> UploadDemandChanges {
        let needed = needed_sources(sources, route_graph, packet_sink);
        let mut changed_owners = BTreeSet::new();
        for source in sources.iter_mut() {
            let previous = source.upload;
            source.upload =
                previous.advance(needed.contains(&source.descriptor.source_id()), now, dwell);
            if source.upload.uploads() != previous.uploads() {
                changed_owners.insert(source.descriptor.owner().user_id().clone());
            }
        }
        let uploads_by_owner = changed_owners
            .into_iter()
            .map(|owner| {
                let uploads = sources
                    .ids_for_owner(&owner)
                    .filter_map(|source_id| sources.source(source_id))
                    .map(|source| {
                        (
                            source.descriptor.stream_id().clone(),
                            source.upload.uploads(),
                        )
                    })
                    .collect();
                (owner, uploads)
            })
            .collect();
        let next_stop = sources
            .iter()
            .filter_map(|source| source.upload.stop_at())
            .min();
        *self = Self {
            stale: false,
            packet_sink,
            next_stop,
        };
        UploadDemandChanges {
            uploads_by_owner,
            next_stop,
        }
    }
}

pub(super) fn needed_sources(
    sources: &PublishedSources,
    route_graph: &RouteGraph,
    packet_sink: bool,
) -> BTreeSet<PublishedSourceId> {
    if packet_sink {
        return sources
            .iter()
            .map(|source| source.descriptor.source_id())
            .collect();
    }
    let mut needed = route_graph.consumed_sources().collect::<BTreeSet<_>>();
    let detectors = sources
        .iter()
        .filter(|source| feeds_needed_promotion(sources, &needed, source))
        .map(|source| source.descriptor.source_id())
        .collect::<Vec<_>>();
    needed.extend(detectors);
    needed
}

fn feeds_needed_promotion(
    sources: &PublishedSources,
    needed: &BTreeSet<PublishedSourceId>,
    detector: &PublishedSource,
) -> bool {
    let Some(policy) = detector
        .descriptor
        .policy()
        .active_speaker()
        .filter(|policy| policy.role() == ActiveSpeakerSourceRole::Detector)
    else {
        return false;
    };
    let promotable = ActiveSpeakerPolicy::new(policy.group(), ActiveSpeakerSourceRole::Promotable);
    sources
        .ids_for_owner(detector.descriptor.owner().user_id())
        .filter(|source_id| needed.contains(source_id))
        .filter_map(|source_id| sources.source(source_id))
        .any(|source| source.descriptor.policy().active_speaker() == Some(promotable))
}

impl RoomState {
    fn update_upload_demand(
        &mut self,
        packet_sink: bool,
        now: Instant,
    ) -> (Vec<(OutboundSender, RoomEventMessage)>, Option<Instant>) {
        let changes = self.topology.update_upload_demand(
            packet_sink,
            now,
            self.video_adaptation_tuning.upload_stop_dwell,
        );
        let messages = changes
            .uploads_by_owner
            .into_iter()
            .filter_map(|(owner, uploads)| {
                let sender = self.users.get(&owner)?.sender.clone();
                Some((sender, RoomEventMessage::UploadDemandChanged(uploads)))
            })
            .collect();
        (messages, changes.next_stop)
    }
}

impl SourcePolicyGuard<'_> {
    /// Sends each publisher whose uploads changed the uploads of all its
    /// sources and returns the next stop deadline.
    ///
    /// Messages leave after the state lock is released. The guard keeps a
    /// later update from overtaking them, since each one replaces the last.
    pub(in crate::engine) async fn update_upload_demand(&self, now: Instant) -> Option<Instant> {
        let room = self.room();
        let packet_sink = room.media_transport.has_packet_sink(room.instance_id());
        // Most turns follow no change of need. Their check takes no exclusive
        // lock, which would hold back the room's readers.
        let inputs = room.state.read().await.topology.upload_demand();
        if inputs.settled(packet_sink, now) {
            return inputs.next_stop();
        }
        let (messages, next_stop) = room
            .state
            .write()
            .await
            .update_upload_demand(packet_sink, now);
        for (sender, message) in messages {
            let _ = sender.send(UserOutbound::Message(message));
        }
        next_stop
    }
}
