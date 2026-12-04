//! Planner facts a policy turn captures under the room read guard.

use std::collections::BTreeMap;

use o_sfu_transport::{ActiveSpeakerSource, ReceiverBandwidthSnapshot, TransportBitrateSnapshot};

use super::planner::{PolicyFacts, ReceiverFacts, RouteFacts, SpeakerFacts};
use crate::{
    ConnectionId,
    engine::room::{ActiveUser, ConsumerRouteView, RoomState},
};

/// Planner facts with the room identities that apply the plan.
#[derive(Debug)]
pub(super) struct Capture<'state> {
    pub(super) facts: PolicyFacts<'state>,
    /// Aligned with [`PolicyFacts::routes`].
    pub(super) routes: Vec<ConsumerRouteView<'state>>,
    /// Connection of each receiver, aligned with [`PolicyFacts::receivers`].
    pub(super) connections: Vec<ConnectionId>,
}

impl<'state> Capture<'state> {
    pub(super) fn new(
        state: &'state RoomState,
        active_speakers: &[ActiveSpeakerSource],
        receiver_bandwidth: &ReceiverBandwidthSnapshot,
        source_bitrate: &TransportBitrateSnapshot,
    ) -> Self {
        // Estimates of a replaced connection must not budget its successor.
        let bandwidth_by_connection = receiver_bandwidth
            .per_session
            .iter()
            .map(|(session, estimate)| (session.connection_id(), *estimate))
            .collect::<BTreeMap<_, _>>();
        let mut receivers = Vec::with_capacity(state.users.len());
        let mut connections = Vec::with_capacity(state.users.len());
        for (user_id, user) in &state.users {
            receivers.push(ReceiverFacts {
                user_id,
                deaf: user.is_deaf(),
                featured: user.featured(),
                bandwidth: bandwidth_by_connection.get(&user.connection_id).copied(),
                allocation: user.allocation,
            });
            connections.push(user.connection_id);
        }
        let (routes, route_facts) = capture_routes(state, &receivers, source_bitrate);
        let speakers = active_speakers
            .iter()
            .filter_map(|speaker| speaker_facts(state, speaker))
            .collect();
        Self {
            facts: PolicyFacts {
                receivers,
                routes: route_facts,
                speakers,
                media_limits: state.media_limits,
                tuning: state.video_adaptation_tuning,
            },
            routes,
            connections,
        }
    }
}

/// Keeps policy-paused consumers so later turns can resume them. Filtering on
/// delivery would make a policy pause self-perpetuating.
fn capture_routes<'state>(
    state: &'state RoomState,
    receivers: &[ReceiverFacts<'_>],
    source_bitrate: &TransportBitrateSnapshot,
) -> (Vec<ConsumerRouteView<'state>>, Vec<RouteFacts<'state>>) {
    let bitrate_by_media = source_bitrate
        .per_media
        .iter()
        .copied()
        .collect::<BTreeMap<_, _>>();
    // Reserve the committed-route bound to avoid copying growing snapshots.
    let capacity = state.topology.route_graph().consumer_count();
    let mut routes = Vec::with_capacity(capacity);
    let mut route_facts = Vec::with_capacity(capacity);
    // Both sequences are ordered by receiver user id.
    let mut receiver = 0;
    for route in state
        .committed_consumer_routes()
        .filter(|route| route.source.active && route.intent.is_active())
    {
        while receivers
            .get(receiver)
            .is_some_and(|facts| facts.user_id < &route.key.receiver)
        {
            receiver += 1;
        }
        if receivers
            .get(receiver)
            .is_none_or(|facts| facts.user_id != &route.key.receiver)
        {
            continue;
        }
        route_facts.push(RouteFacts {
            receiver,
            source: &route.source.descriptor,
            source_bitrate: bitrate_by_media
                .get(&route.route.source_transport_media_id())
                .copied(),
            layout: route.intent.layout(),
            allocation: route.allocation,
            pending_upgrade: route.pending_upgrade,
        });
        routes.push(route);
    }
    (routes, route_facts)
}

/// Keeps observations of active room sources only.
fn speaker_facts(state: &RoomState, speaker: &ActiveSpeakerSource) -> Option<SpeakerFacts> {
    let media = speaker.transport_media_id();
    let source = state
        .topology
        .sources()
        .source_for_transport(media)
        .filter(|source| source.active)?;
    Some(SpeakerFacts {
        source_id: source.descriptor.source_id(),
        observed_at: speaker.observed_at(),
        audio_level_dbov: speaker.last_audio_level_dbov(),
        owner_screensharing: state
            .users
            .get(source.descriptor.owner().user_id())
            .is_some_and(ActiveUser::is_screensharing),
        featured_owner: state.topology.active_speaker_detector_owner(media),
    })
}
