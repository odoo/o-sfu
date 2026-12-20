use o_sfu_router::MediaKind;
use o_sfu_telemetry::schema::event as telemetry_event;
use o_sfu_transport::{
    ConsumerActivity, ConsumerRouteControl, ConsumerRouteControlOutcome, MediaControlPlan,
    MediaTransport, ProducerActivity, ReceiverBweTargetUpdate, SourceActivityUpdate,
    TransportConsumerRoute, TransportSourceKey, TransportTeardown, TransportTeardownAction,
};
use tracing::{info, warn};

use super::receiver_route::ReceiverSetupTurn;
use crate::engine::{
    director::ConsumerPacketSelectionUpdate,
    obligation::{Fulfill, Obligation, Work},
    room::{
        Room,
        media_graph::{
            ConsumerRouteTarget, ConsumerSetupOrigin, PendingConsumerSetup, ReceiverRouteActivity,
        },
    },
    source_model::UserStreamId,
};

#[derive(Debug, Default)]
#[must_use = "room transport plans must merge into room effects after the state transition commits"]
pub(in crate::engine) struct RoomTransportPlan(Obligation<PlannedTeardown>);

#[derive(Debug, Default)]
pub(super) struct PlannedTeardown(Vec<TransportTeardownAction>);

#[derive(Debug, Default)]
pub(super) struct RoomTransportWork {
    pub(super) teardown: PlannedTeardown,
    route_control: RoomRouteEffects,
    setup_turns: Vec<ReceiverSetupTurn>,
}

impl RoomTransportPlan {
    pub(in crate::engine::room) fn from_teardown(
        teardown: impl IntoIterator<Item = TransportTeardown>,
    ) -> Self {
        let mut plan = Self::default();
        plan.extend_teardown(teardown);
        plan
    }

    pub(in crate::engine::room) fn extend(&mut self, other: Self) {
        self.0.merge(other.0);
    }

    pub(in crate::engine::room) fn extend_teardown(
        &mut self,
        teardown: impl IntoIterator<Item = TransportTeardown>,
    ) {
        for item in teardown {
            item.merge_into(&mut self.0);
        }
    }

    pub(super) fn merge_into<W>(self, target: &mut Obligation<W>)
    where
        W: Work + Extend<PlannedTeardown>,
    {
        target.merge(self.0);
    }
}

impl Work for PlannedTeardown {
    fn label(&self) -> &'static str {
        "room transport plan"
    }

    fn is_pending(&self) -> bool {
        !self.0.is_empty()
    }
}

impl Extend<TransportTeardownAction> for PlannedTeardown {
    fn extend<T: IntoIterator<Item = TransportTeardownAction>>(&mut self, teardown: T) {
        self.0.extend(teardown);
    }
}

impl Extend<Self> for PlannedTeardown {
    fn extend<T: IntoIterator<Item = Self>>(&mut self, plans: T) {
        for other in plans {
            self.0.extend(other.0);
        }
    }
}

impl Fulfill<&MediaTransport> for PlannedTeardown {
    type Output = ();

    async fn fulfill(self, media_transport: &MediaTransport) {
        for action in self.0 {
            #[expect(
                clippy::disallowed_methods,
                reason = "merged teardown actions run during an outer plan or batch fulfillment"
            )]
            action.fulfill(media_transport).await;
        }
    }
}

impl RoomTransportWork {
    pub(super) fn push_producer(
        &mut self,
        source: TransportSourceKey,
        stream_id: UserStreamId,
        update: SourceActivityUpdate,
    ) {
        self.route_control
            .producer_activity(source, stream_id, update);
    }

    pub(super) fn push_receiver_updates(
        &mut self,
        activities: Vec<ReceiverRouteActivity>,
        setups: Vec<PendingConsumerSetup>,
        origin: ConsumerSetupOrigin,
    ) {
        for activity in activities {
            self.route_control.receiver_activity(activity);
        }
        for setup in setups {
            self.setup_turns.push(ReceiverSetupTurn::new(setup, origin));
        }
    }

    pub(super) async fn execute(self, room: &Room) {
        self.route_control.execute(room).await;
        #[expect(
            clippy::disallowed_methods,
            reason = "teardown merged into this batch runs during `RoomEffectWork::fulfill`"
        )]
        self.teardown.fulfill(&room.media_transport).await;
        // Transport work is still unfinished until the last consumer setup returns.
        for turn in self.setup_turns {
            turn.execute(room).await;
        }
    }
}

#[derive(Debug, Default)]
#[must_use = "room route effects must be executed or intentionally dropped"]
pub(in crate::engine) struct RoomRouteEffects(
    MediaControlPlan<ProducerRouteFinish, ConsumerRouteFinish>,
);

impl RoomRouteEffects {
    fn producer_activity(
        &mut self,
        source: TransportSourceKey,
        stream_id: UserStreamId,
        update: SourceActivityUpdate,
    ) {
        self.0.push_producer(
            source.clone(),
            update,
            ProducerRouteFinish {
                source,
                stream_id,
                activity: update.activity(),
            },
        );
    }

    fn receiver_activity(&mut self, activity: ReceiverRouteActivity) {
        let target = activity.target();
        let active = activity.active();
        self.0.push_consumer(
            ConsumerRouteControl::new(target.transport_route().clone())
                .activity(ConsumerActivity::from_active(active))
                .request_keyframe(target.request_keyframe_after_activity(active)),
            ConsumerRouteFinish::Activity(activity),
        );
    }

    pub(super) fn setup_activity(
        &mut self,
        route: TransportConsumerRoute,
        kind: MediaKind,
        active: bool,
    ) {
        self.0.push_consumer(
            ConsumerRouteControl::new(route.clone())
                .activity(ConsumerActivity::from_active(active))
                .request_keyframe(active && kind == MediaKind::Video),
            ConsumerRouteFinish::SetupActivity(route, active),
        );
    }

    pub(super) fn keyframe(&mut self, target: ConsumerRouteTarget) {
        self.0.push_consumer(
            ConsumerRouteControl::new(target.transport_route().clone()).request_keyframe(true),
            ConsumerRouteFinish::Keyframe(target),
        );
    }

    pub(in crate::engine) fn source_policy_update(
        &mut self,
        update: ConsumerPacketSelectionUpdate,
    ) {
        self.0.push_consumer(
            update.route_control(),
            ConsumerRouteFinish::SourcePolicy(update),
        );
    }

    pub(in crate::engine) fn set_receiver_bwe_targets(
        &mut self,
        targets: Vec<ReceiverBweTargetUpdate>,
    ) {
        self.0.set_receiver_bwe_targets(targets);
    }

    pub(in crate::engine) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(in crate::engine) async fn execute(
        self,
        room: &Room,
    ) -> Vec<ConsumerPacketSelectionUpdate> {
        let transport_outcome = room.media_transport.apply_media_control(self.0).await;
        let room_id = room.uuid();

        let mut accepted_policy_updates = Vec::new();
        for (completion, result) in transport_outcome.producers {
            if let Err(error) = result {
                warn!(
                    ?error,
                    source = ?completion.source,
                    active = completion.activity.is_active(),
                    "media transport failed to update producer route activity"
                );
            }
            completion.emit_activity_event(room_id);
        }
        for (completion, result) in transport_outcome.consumers {
            completion.finish(room_id, result, &mut accepted_policy_updates);
        }
        accepted_policy_updates
    }
}

#[derive(Debug)]
struct ProducerRouteFinish {
    source: TransportSourceKey,
    stream_id: UserStreamId,
    activity: ProducerActivity,
}

impl ProducerRouteFinish {
    fn emit_activity_event(&self, room_id: &str) {
        let session = self.source.session_key();
        info!(
            event = telemetry_event::PUBLICATION_ACTIVITY_CHANGED,
            room_id,
            user_id = %session.user_id().path_segment(),
            connection_id = session.connection_id().as_u64(),
            media_worker_id = session.media_worker_id().as_usize(),
            transport_media_id = self.source.transport_media_id().as_u64(),
            active = self.activity.is_active(),
            stream_id = %self.stream_id,
            "publication activity changed"
        );
    }
}

#[derive(Debug)]
enum ConsumerRouteFinish {
    Activity(ReceiverRouteActivity),
    Keyframe(ConsumerRouteTarget),
    SetupActivity(TransportConsumerRoute, bool),
    SourcePolicy(ConsumerPacketSelectionUpdate),
}

impl ConsumerRouteFinish {
    #[expect(
        clippy::cognitive_complexity,
        reason = "closed route completion policy is clearer than one use finish helpers"
    )]
    fn finish(
        self,
        room_id: &str,
        result: ConsumerRouteControlOutcome,
        accepted_policy_updates: &mut Vec<ConsumerPacketSelectionUpdate>,
    ) {
        match self {
            Self::Activity(activity) => {
                let target = activity.target();
                if result.activity_failed() {
                    warn!(
                        error = ?result.error(),
                        route = ?target.transport_route(),
                        stream_id = %target.stream_id(),
                        active = activity.active(),
                        "media transport failed to update consumer route activity"
                    );
                } else if result.keyframe_failed() {
                    warn!(
                        error = ?result.error(),
                        route = ?target.transport_route(),
                        stream_id = %target.stream_id(),
                        "media transport failed to request a consumer keyframe refresh"
                    );
                }
                let session = target.transport_route().consumer_session_key();
                info!(
                    event = telemetry_event::SUBSCRIPTION_ACTIVITY_CHANGED,
                    room_id,
                    user_id = %session.user_id().path_segment(),
                    connection_id = session.connection_id().as_u64(),
                    media_worker_id = session.media_worker_id().as_usize(),
                    transport_media_id = target.consumer_media_id().as_u64(),
                    active = activity.active(),
                    producer_user_id = %target.producer_user_id().path_segment(),
                    source_transport_media_id = target.source_media_id().as_u64(),
                    stream_id = %target.stream_id(),
                    "subscription activity changed"
                );
            }
            Self::Keyframe(target) => {
                if result.keyframe_failed() {
                    warn!(
                        error = ?result.error(),
                        route = ?target.transport_route(),
                        "media transport failed to request a refreshed consumer keyframe"
                    );
                }
            }
            Self::SetupActivity(route, active) => {
                if result.activity_failed() {
                    warn!(
                        error = ?result.error(),
                        ?route,
                        active,
                        "media transport failed to correct in-flight consumer setup activity"
                    );
                } else if result.keyframe_failed() {
                    warn!(
                        error = ?result.error(),
                        ?route,
                        "media transport failed to request keyframe after consumer setup activity correction"
                    );
                }
            }
            Self::SourcePolicy(update) => {
                if result.packet_gate_failed() || result.activity_failed() {
                    warn!(
                        route = ?update.route,
                        error = ?result.error(),
                        route_active = update.route_active(),
                        "media transport rejected the receiver-driven packet selection update"
                    );
                    return;
                }
                if result.keyframe_failed() {
                    warn!(
                        error = ?result.error(),
                        route = ?update.route,
                        "media transport failed to request an adaptation keyframe refresh"
                    );
                }
                accepted_policy_updates.push(update);
            }
        }
    }
}

#[cfg(test)]
#[path = "TESTS/route.rs"]
mod route_tests;
#[cfg(test)]
#[path = "TESTS/transport_support.rs"]
mod transport_support;
