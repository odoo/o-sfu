use o_sfu_transport::{TransportTeardown, TransportTeardownAction};

use super::{
    output::RoomOutputPlan,
    transport::{PlannedTeardown, RoomTransportPlan, RoomTransportWork},
};
use crate::engine::{
    director::SourcePolicyTurn,
    obligation::{Execute, Obligation, Work},
    room::{
        Room, SourcePolicyGuard,
        media_graph::{
            ConsumerSetupOrigin, ProducerActivityCommit, PublishCommit, ReceiverRouteCommit,
            ReceiverRouteWork,
        },
        state::{
            ConnectionCloseCommit, DisconnectCommit, JoinCommit, LifecycleEffects, PresenceCommit,
        },
    },
};

/// batches post-lock transport, signaling and policy side-effects for room state transitions
///
/// ```text
/// room state mutation (holds RoomState write lock)
///   - mutate in-memory graph
///   - return commit data
///             |
///             v  drop RoomState write lock
/// RoomEffects::from(commit) -> execute
///             |
///             v  step 1: transport execution
///   +-----------------------------------------------------------+
///   | - create/remove consumer routes on workers                |
///   | - dispatch session teardowns                              |
///   +-----------------------------------------------------------+
///             |
///             v  step 2: RoomOutputPlan pre-policy fanout
///   +-----------------------------------------------------------+
///   | - send track snapshots and presence user-info fanout      |
///   +-----------------------------------------------------------+
///             |
///             v  step 3: source policy turn
///   +-----------------------------------------------------------+
///   | - re-evaluate audio admission and video bandwidth solver  |
///   | - commit packet gate and BWE target updates               |
///   +-----------------------------------------------------------+
///             |
///             v  step 4: RoomOutputPlan post-policy fanout
///   +-----------------------------------------------------------+
///   | - send user-info and lifecycle close/track/fanout output  |
///   +-----------------------------------------------------------+
/// ```
///
/// Publication commits convert into [`PublicationEffects`] so their execution requires
/// the source-policy guard held since the state commit.
/// A nonempty batch retains its obligation until transport, policy and output
/// finish. Cancellation after transport still leaves the batch unfinished.
#[derive(Debug, Default)]
#[must_use = "room effect batches must be executed after the state transition commits"]
pub struct RoomEffects(Option<Obligation<RoomEffectWork>>);

#[derive(Debug, Default)]
struct RoomEffectWork {
    transport: RoomTransportWork,
    output: RoomOutputPlan,
    source_policy: SourcePolicyTurn,
}

/// Requires the source-policy guard held continuously from the publication commit.
/// Activation emits user-info and applies policy before transport opens packet gates.
#[derive(Debug)]
#[must_use = "publication effects must execute with the guard held since their state commit"]
pub(in crate::engine::room) struct PublicationEffects {
    batch: Obligation<RoomEffectWork>,
    policy_before_transport: bool,
}

// Conversions name all commit fields. Adding a commit field breaks the build here.
impl From<JoinCommit> for RoomEffects {
    fn from(commit: JoinCommit) -> Self {
        let JoinCommit {
            effects,
            transport_session_key: _,
            transport_plan,
        } = commit;
        Self::from_lifecycle(effects, transport_plan, [])
    }
}

impl From<ConnectionCloseCommit> for RoomEffects {
    fn from(commit: ConnectionCloseCommit) -> Self {
        match commit {
            ConnectionCloseCommit::Current {
                session_teardown,
                effects,
                transport_plan,
                evictions: _,
            } => Self::from_lifecycle(effects, transport_plan, session_teardown),
            ConnectionCloseCommit::StalePlacement { session_teardown } => {
                let mut batch = Obligation::new(RoomEffectWork::default());
                session_teardown.merge_into(&mut batch);
                Self(Some(batch))
            }
        }
    }
}

impl From<DisconnectCommit> for RoomEffects {
    fn from(commit: DisconnectCommit) -> Self {
        let DisconnectCommit {
            session_teardowns,
            effects,
            transport_plan,
            evictions: _,
        } = commit;
        Self::from_lifecycle(effects, transport_plan, session_teardowns)
    }
}

impl From<PresenceCommit> for RoomEffects {
    fn from(commit: PresenceCommit) -> Self {
        let PresenceCommit { fanout } = commit;
        let mut work = RoomEffectWork::default();
        work.output.user_info = Some(fanout);
        work.source_policy.request();
        Self(Some(Obligation::new(work)))
    }
}

impl RoomEffectWork {
    fn into_receiver_batch(
        mut self,
        work: ReceiverRouteWork,
        origin: ConsumerSetupOrigin,
    ) -> Obligation<Self> {
        let ReceiverRouteWork {
            activities,
            setups,
            teardown,
            evictions: _,
        } = work;
        self.transport
            .push_receiver_updates(activities, setups, origin);
        self.source_policy.request();
        let mut batch = Obligation::new(self);
        for item in teardown {
            item.merge_into(&mut batch);
        }
        batch
    }
}

impl From<ReceiverRouteCommit> for RoomEffects {
    fn from(commit: ReceiverRouteCommit) -> Self {
        let ReceiverRouteCommit {
            work,
            origin,
            track_snapshots,
        } = commit;
        let mut batch = RoomEffectWork::default();
        batch.output.track_snapshots = track_snapshots;
        Self(Some(batch.into_receiver_batch(work, origin)))
    }
}

impl From<PublishCommit> for PublicationEffects {
    fn from(commit: PublishCommit) -> Self {
        let PublishCommit {
            receiver_route_work,
            presence,
        } = commit;
        let mut batch = RoomEffectWork::default();
        batch.output.user_info_before_policy = presence.map(|PresenceCommit { fanout }| fanout);
        Self {
            batch: batch.into_receiver_batch(receiver_route_work, ConsumerSetupOrigin::Publish),
            policy_before_transport: false,
        }
    }
}

impl From<ProducerActivityCommit> for PublicationEffects {
    fn from(commit: ProducerActivityCommit) -> Self {
        let ProducerActivityCommit {
            source,
            stream_id,
            update,
            track_snapshots,
            presence,
        } = commit;
        let policy_before_transport = update.activity().is_active();
        let mut work = RoomEffectWork::default();
        work.transport.push_producer(source, stream_id, update);
        work.output.track_snapshots = track_snapshots;
        work.output.user_info_before_policy = presence.map(|PresenceCommit { fanout }| fanout);
        work.source_policy.request();
        Self {
            batch: Obligation::new(work),
            policy_before_transport,
        }
    }
}

impl RoomEffects {
    fn from_lifecycle(
        effects: LifecycleEffects,
        transport_plan: RoomTransportPlan,
        session_teardowns: impl IntoIterator<Item = TransportTeardown>,
    ) -> Self {
        let mut work = RoomEffectWork::default();
        work.source_policy.request();
        work.output.lifecycle = effects;
        let mut batch = Obligation::new(work);
        transport_plan.merge_into(&mut batch);
        for teardown in session_teardowns {
            teardown.merge_into(&mut batch);
        }
        Self(Some(batch))
    }

    /// preserves the room-wide side-effect order across transport and policy work
    pub async fn execute(self, room: &Room) {
        if let Some(batch) = self.0 {
            batch.complete(room).await;
        }
    }
}

impl PublicationEffects {
    pub async fn execute(self, guard: &SourcePolicyGuard<'_>) {
        self.batch
            .complete((guard, self.policy_before_transport))
            .await;
    }
}

impl Work for RoomEffectWork {
    fn label(&self) -> &'static str {
        "room effects"
    }
}

impl Extend<PlannedTeardown> for RoomEffectWork {
    fn extend<T: IntoIterator<Item = PlannedTeardown>>(&mut self, plans: T) {
        self.transport.teardown.extend(plans);
    }
}

impl Extend<TransportTeardownAction> for RoomEffectWork {
    fn extend<T: IntoIterator<Item = TransportTeardownAction>>(&mut self, teardown: T) {
        self.transport.teardown.extend(teardown);
    }
}

impl Execute<&Room> for RoomEffectWork {
    type Output = ();

    async fn execute(self, room: &Room) {
        let mut output = self.output;
        self.transport.execute(room).await;
        output.emit_before_policy();
        self.source_policy.execute(room, None).await;
        // The batch is not complete until this last output is sent.
        output.emit_after_policy();
    }
}

impl Execute<(&SourcePolicyGuard<'_>, bool)> for RoomEffectWork {
    type Output = ();

    async fn execute(self, (guard, policy_before_transport): (&SourcePolicyGuard<'_>, bool)) {
        let room = guard.room();
        let mut output = self.output;
        let mut source_policy = self.source_policy;
        if policy_before_transport {
            output.emit_user_info_before_policy();
            source_policy.execute_guarded(guard, None).await;
            source_policy = SourcePolicyTurn::default();
        }
        self.transport.execute(room).await;
        output.emit_before_policy();
        source_policy.execute_guarded(guard, None).await;
        output.emit_after_policy();
    }
}

#[cfg(test)]
#[path = "TESTS/batch.rs"]
mod tests;
