//! Planner scenarios: a room fixture builds [`PolicyFacts`], plans and commits
//! the plan as if every control were accepted.

#![allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    reason = "planner scenarios fail loudly on fixtures they built themselves"
)]

mod admission;
mod budget;
mod dwell;

use std::time::Instant;

use o_sfu_model::{UserId, VideoLayoutIntent};
use o_sfu_rfc::rtp::Rid;

use super::{
    PolicyFacts, PolicyPlan, ReceiverFacts, ReceiverPlan, RouteFacts, RoutePlan, SpeakerFacts,
};
use crate::{
    Bitrate, RoomMediaLimits, VideoAdaptationTuning,
    engine::{
        director::allocation::{PendingUpgrade, ReceiverAllocation, RouteAllocation},
        source_model::{
            ActiveSpeakerSourceRole, PolicyPauseReason, PublishedSourceDescriptor,
            PublishedSourceDescriptorParts, PublishedSourceId, PublishedSourceOwner,
            SourceEncodingDescriptor, SourceEncodingDescriptorParts, SourceEncodingId,
            SourcePolicy, SourceSelector,
            test_support::{TestSourceKind, source_publish_intent_for_source},
        },
    },
};

/// Encodings of a published source, as the room fixtures' RTP samples declare them.
#[derive(Debug, Clone, Copy)]
pub(super) enum Ladder {
    /// One encoding without a RID or bitrate, as audio and plain video publish.
    Single,
    /// RID simulcast with each encoding's max bitrate in kbps.
    Simulcast(&'static [(&'static str, Option<u64>)]),
}

/// Level the room fixtures' `mark_active_speaker` observes.
pub(super) const SPEAKER_LEVEL_DBOV: i8 = -20;

/// `sample_simulcast_video_rtp_parameters`
pub(super) const CAMERA: Ladder = Ladder::Simulcast(&[("lo", Some(150)), ("hi", Some(900))]);
/// `sample_three_layer_simulcast_video_rtp_parameters`
pub(super) const THREE_LAYER_CAMERA: Ladder =
    Ladder::Simulcast(&[("lo", Some(150)), ("mid", Some(450)), ("hi", Some(900))]);

#[derive(Debug)]
pub(super) struct User {
    pub(super) id: UserId,
    pub(super) deaf: bool,
    pub(super) screensharing: bool,
    pub(super) featured: Option<bool>,
    pub(super) bandwidth: Option<Bitrate>,
    pub(super) allocation: ReceiverAllocation,
}

#[derive(Debug)]
pub(super) struct Source {
    pub(super) descriptor: PublishedSourceDescriptor,
    pub(super) active: bool,
    /// Observed bitrate across all encodings.
    pub(super) bitrate: Option<Bitrate>,
}

#[derive(Debug)]
pub(super) struct Subscription {
    receiver: UserId,
    source: PublishedSourceId,
    pub(super) active: bool,
    pub(super) layout: Option<VideoLayoutIntent>,
    pub(super) allocation: RouteAllocation,
    pub(super) pending_upgrade: Option<PendingUpgrade>,
}

/// Room state a policy turn would capture. Every user subscribes to every
/// other user's sources, as the room fixtures do.
#[derive(Debug)]
pub(super) struct Room {
    pub(super) now: Instant,
    pub(super) users: Vec<User>,
    pub(super) sources: Vec<Source>,
    subscriptions: Vec<Subscription>,
    pub(super) speakers: Vec<SpeakerFacts>,
    pub(super) media_limits: RoomMediaLimits,
    pub(super) tuning: VideoAdaptationTuning,
    next_encoding_id: u64,
}

/// A plan with the keys of the routes and receivers it is aligned with.
#[derive(Debug)]
pub(super) struct Plan {
    pub(super) inner: PolicyPlan,
    routes: Vec<(UserId, PublishedSourceId)>,
    receivers: Vec<UserId>,
}

impl Room {
    pub(super) fn new(user_ids: &[i64]) -> Self {
        let mut users = user_ids
            .iter()
            .map(|&id| User {
                id: UserId::Integer(id),
                deaf: false,
                screensharing: false,
                featured: None,
                bandwidth: None,
                allocation: ReceiverAllocation::default(),
            })
            .collect::<Vec<_>>();
        users.sort_by(|left, right| left.id.cmp(&right.id));
        Self {
            now: Instant::now(),
            users,
            sources: Vec::new(),
            subscriptions: Vec::new(),
            speakers: Vec::new(),
            media_limits: RoomMediaLimits::default(),
            tuning: VideoAdaptationTuning::default(),
            next_encoding_id: 1,
        }
    }

    /// Publishes with the policy of the test source kind.
    pub(super) fn publish(
        &mut self,
        owner: i64,
        kind: TestSourceKind,
        ladder: Ladder,
    ) -> PublishedSourceId {
        let policy = source_publish_intent_for_source(kind).policy();
        self.publish_with_policy(owner, kind, policy, ladder)
    }

    /// Publishes `kind` with `policy` and subscribes every other user.
    pub(super) fn publish_with_policy(
        &mut self,
        owner: i64,
        kind: TestSourceKind,
        policy: SourcePolicy,
        ladder: Ladder,
    ) -> PublishedSourceId {
        let source_id = PublishedSourceId::from_raw(
            u64::try_from(self.sources.len()).expect("source count fits") + 1,
        );
        let intent = source_publish_intent_for_source(kind);
        let encodings = match ladder {
            Ladder::Single => vec![self.encoding(source_id, None, None)],
            Ladder::Simulcast(layers) => layers
                .iter()
                .map(|&(rid, kbps)| self.encoding(source_id, Some(rid), kbps))
                .collect(),
        };
        let owner = UserId::Integer(owner);
        let descriptor = PublishedSourceDescriptor::new(PublishedSourceDescriptorParts {
            source_id,
            owner: PublishedSourceOwner::new(owner.clone()),
            stream_id: intent.stream_id().clone(),
            media_kind: intent.media_kind(),
            policy,
            mid: None,
            encodings,
        })
        .expect("fixture source should be valid");
        self.sources.push(Source {
            descriptor,
            active: true,
            bitrate: None,
        });
        for receiver in self.users.iter().filter(|user| user.id != owner) {
            self.subscriptions.push(Subscription {
                receiver: receiver.id.clone(),
                source: source_id,
                active: true,
                layout: None,
                allocation: RouteAllocation::default(),
                pending_upgrade: None,
            });
        }
        source_id
    }

    /// Publishes the audio detector and simulcast camera of `owner`.
    pub(super) fn publish_audio_and_camera(
        &mut self,
        owner: i64,
    ) -> (PublishedSourceId, PublishedSourceId) {
        (
            self.publish(owner, TestSourceKind::AudioDetector, Ladder::Single),
            self.publish(owner, TestSourceKind::ScalableVideo, CAMERA),
        )
    }

    fn encoding(
        &mut self,
        source_id: PublishedSourceId,
        rid: Option<&str>,
        kbps: Option<u64>,
    ) -> SourceEncodingDescriptor {
        let encoding_id = SourceEncodingId::from_raw(self.next_encoding_id);
        self.next_encoding_id += 1;
        SourceEncodingDescriptor::new(SourceEncodingDescriptorParts {
            encoding_id,
            source_id,
            rid: rid.map(Rid::new),
            primary_ssrc: None,
            repair_ssrc: None,
            max_bitrate: kbps.map(Bitrate::from_kbps),
            resolution_scale: None,
            max_framerate: None,
            policy_role: None,
            negotiated_format: None,
        })
    }

    pub(super) fn user(&mut self, id: i64) -> &mut User {
        let id = UserId::Integer(id);
        self.users
            .iter_mut()
            .find(|user| user.id == id)
            .expect("fixture user should exist")
    }

    pub(super) fn source(&mut self, source_id: PublishedSourceId) -> &mut Source {
        self.sources
            .iter_mut()
            .find(|source| source.descriptor.source_id() == source_id)
            .expect("fixture source should exist")
    }

    pub(super) fn subscription(
        &mut self,
        receiver: i64,
        source_id: PublishedSourceId,
    ) -> &mut Subscription {
        let receiver = UserId::Integer(receiver);
        self.subscriptions
            .iter_mut()
            .find(|subscription| {
                subscription.receiver == receiver && subscription.source == source_id
            })
            .expect("fixture subscription should exist")
    }

    /// Observes the audio of `source_id`. As in capture, a detector features
    /// its owner while that owner has an active promotable source.
    pub(super) fn speak(
        &mut self,
        source_id: PublishedSourceId,
        observed_at: Instant,
        audio_level_dbov: Option<i8>,
    ) {
        let has_role = |source: &Source, role| {
            source
                .descriptor
                .policy()
                .active_speaker()
                .is_some_and(|policy| policy.role() == role)
        };
        let source = self
            .sources
            .iter()
            .find(|source| source.descriptor.source_id() == source_id)
            .expect("fixture source should exist");
        let owner = source.descriptor.owner().user_id();
        let featured_owner = (has_role(source, ActiveSpeakerSourceRole::Detector)
            && self.sources.iter().any(|other| {
                other.active
                    && other.descriptor.owner().user_id() == owner
                    && has_role(other, ActiveSpeakerSourceRole::Promotable)
            }))
        .then(|| owner.clone());
        let owner_screensharing = self
            .users
            .iter()
            .any(|user| &user.id == owner && user.screensharing);
        self.speakers.push(SpeakerFacts {
            source_id,
            observed_at,
            audio_level_dbov,
            owner_screensharing,
            featured_owner,
        });
    }

    /// Facts of active subscriptions to active sources, ordered by receiver,
    /// publisher and stream like room state.
    pub(super) fn facts(&self) -> PolicyFacts<'_> {
        let mut routes = self
            .subscriptions
            .iter()
            .filter(|subscription| subscription.active)
            .filter_map(|subscription| {
                let source = self
                    .sources
                    .iter()
                    .find(|source| source.descriptor.source_id() == subscription.source)?;
                source.active.then_some((subscription, source))
            })
            .collect::<Vec<_>>();
        routes.sort_by(|(left, left_source), (right, right_source)| {
            (
                &left.receiver,
                left_source.descriptor.owner().user_id(),
                left_source.descriptor.stream_id(),
            )
                .cmp(&(
                    &right.receiver,
                    right_source.descriptor.owner().user_id(),
                    right_source.descriptor.stream_id(),
                ))
        });
        PolicyFacts {
            receivers: self
                .users
                .iter()
                .map(|user| ReceiverFacts {
                    user_id: &user.id,
                    deaf: user.deaf,
                    featured: user.featured,
                    bandwidth: user.bandwidth,
                    allocation: user.allocation,
                })
                .collect(),
            routes: routes
                .into_iter()
                .map(|(subscription, source)| RouteFacts {
                    receiver: self
                        .users
                        .iter()
                        .position(|user| user.id == subscription.receiver)
                        .expect("subscriber should be a room user"),
                    source: &source.descriptor,
                    source_bitrate: source.bitrate,
                    layout: subscription.layout,
                    allocation: subscription.allocation,
                    pending_upgrade: subscription.pending_upgrade,
                })
                .collect(),
            speakers: self
                .speakers
                .iter()
                .map(|speaker| SpeakerFacts {
                    featured_owner: speaker.featured_owner.clone(),
                    ..*speaker
                })
                .collect(),
            media_limits: self.media_limits,
            tuning: self.tuning,
        }
    }

    pub(super) fn plan(&self) -> Plan {
        let facts = self.facts();
        let inner = super::plan(&facts, self.now);
        Plan {
            routes: facts
                .routes
                .iter()
                .map(|route| {
                    (
                        facts.receivers[route.receiver].user_id.clone(),
                        route.source.source_id(),
                    )
                })
                .collect(),
            receivers: facts
                .receivers
                .iter()
                .map(|receiver| receiver.user_id.clone())
                .collect(),
            inner,
        }
    }

    /// Plans and commits one turn at [`Self::now`], as if every control were
    /// accepted.
    pub(super) fn turn(&mut self) -> Plan {
        let plan = self.plan();
        for ((receiver, source_id), route) in plan.routes.iter().zip(&plan.inner.routes) {
            let subscription = self
                .subscriptions
                .iter_mut()
                .find(|subscription| {
                    &subscription.receiver == receiver && subscription.source == *source_id
                })
                .expect("planned route should have a subscription");
            subscription.allocation = route.allocation;
            subscription.pending_upgrade = route.pending_upgrade;
        }
        for (receiver, planned) in plan.receivers.iter().zip(&plan.inner.receivers) {
            let user = self
                .users
                .iter_mut()
                .find(|user| &user.id == receiver)
                .expect("planned receiver should be a room user");
            user.allocation = planned.allocation;
            user.featured = planned.featured;
        }
        plan
    }

    /// Turns at `now` and one upgrade dwell later, as
    /// `refresh_policy_until_upgrades_settle` does. Returns the second plan.
    pub(super) fn settle_upgrades(&mut self) -> Plan {
        self.turn();
        self.now += VideoAdaptationTuning::DEFAULT_UPGRADE_DWELL;
        self.turn()
    }

    /// RID `receiver` gets from `source_id` in `plan`.
    pub(super) fn selected_rid(
        &self,
        plan: &Plan,
        receiver: i64,
        source_id: PublishedSourceId,
    ) -> Option<&str> {
        self.rid(
            source_id,
            plan.route(receiver, source_id).allocation.selector(),
        )
    }

    /// RID of the encoding `selector` forwards from `source_id`.
    pub(super) fn rid(
        &self,
        source_id: PublishedSourceId,
        selector: SourceSelector,
    ) -> Option<&str> {
        let source = self
            .sources
            .iter()
            .find(|source| source.descriptor.source_id() == source_id)?;
        Some(
            source
                .descriptor
                .encoding(selector.selected_encoding()?)?
                .rid()?
                .as_str(),
        )
    }

    /// Selector that forwards `rid` from `source_id`.
    pub(super) fn selector(&self, source_id: PublishedSourceId, rid: &str) -> SourceSelector {
        let source = self
            .sources
            .iter()
            .find(|source| source.descriptor.source_id() == source_id)
            .expect("fixture source should exist");
        let encoding = source
            .descriptor
            .encodings()
            .find(|encoding| encoding.rid().is_some_and(|value| value.as_str() == rid))
            .expect("fixture source should have the RID");
        SourceSelector::Encoding(encoding.encoding_id())
    }
}

impl Plan {
    pub(super) fn route(&self, receiver: i64, source_id: PublishedSourceId) -> &RoutePlan {
        let receiver = UserId::Integer(receiver);
        let index = self
            .routes
            .iter()
            .position(|(planned, source)| *planned == receiver && *source == source_id)
            .expect("route should be planned");
        &self.inner.routes[index]
    }

    pub(super) fn pause_reason(
        &self,
        receiver: i64,
        source_id: PublishedSourceId,
    ) -> Option<PolicyPauseReason> {
        self.route(receiver, source_id).allocation.pause_reason()
    }

    pub(super) fn receiver(&self, id: i64) -> &ReceiverPlan {
        let id = UserId::Integer(id);
        let index = self
            .receivers
            .iter()
            .position(|receiver| *receiver == id)
            .expect("receiver should be planned");
        &self.inner.receivers[index]
    }
}
