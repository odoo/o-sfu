use super::{output::RoomOutputPlan, transport::RoomTransportPlan};
#[cfg(any(test, feature = "testing-transport"))]
use crate::engine::obligation::Simulate;
use crate::engine::{
    director::SourcePolicyTurn,
    obligation::{Execute, Obligation, Work},
    room::{
        Room, SourcePolicyGuard,
        media_graph::{
            ConsumerSetupOrigin, ProducerActivityCommit, PublishCommit, ReceiverRouteCommit,
        },
        state::{
            ConnectionCloseCommit, DisconnectCommit, JoinCommit, PresenceCommit, UserJoinedFanout,
        },
    },
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoomEffectContext {
    Runtime,
    /// Emits output except join fanout, discards transport work and skips the
    /// source-policy turn.
    #[cfg(any(test, feature = "testing-transport"))]
    StateOnly,
}

impl RoomEffectContext {
    pub(in crate::engine::room) const fn user_joined_fanout(self) -> UserJoinedFanout {
        match self {
            Self::Runtime => UserJoinedFanout::Emit,
            #[cfg(any(test, feature = "testing-transport"))]
            Self::StateOnly => UserJoinedFanout::Suppress,
        }
    }
}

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
    transport: RoomTransportPlan,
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
        let mut batch = RoomEffectWork {
            transport: transport_plan,
            ..RoomEffectWork::default()
        };
        batch.source_policy.request();
        batch.output.lifecycle = effects;
        Self(Some(Obligation::new(batch)))
    }
}

impl From<ConnectionCloseCommit> for RoomEffects {
    fn from(commit: ConnectionCloseCommit) -> Self {
        let mut batch = RoomEffectWork::default();
        match commit {
            ConnectionCloseCommit::Current {
                session_teardown,
                effects,
                transport_plan,
                evictions: _,
            } => {
                batch.transport = transport_plan;
                batch.output.lifecycle = effects;
                batch.source_policy.request();
                batch.transport.extend_teardown(session_teardown);
            }
            ConnectionCloseCommit::StalePlacement { session_teardown } => {
                batch.transport.extend_teardown([session_teardown]);
            }
        }
        Self(Some(Obligation::new(batch)))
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
        let mut batch = RoomEffectWork {
            transport: transport_plan,
            ..RoomEffectWork::default()
        };
        batch.source_policy.request();
        batch.output.lifecycle = effects;
        batch.transport.extend_teardown(session_teardowns);
        Self(Some(Obligation::new(batch)))
    }
}

impl From<PresenceCommit> for RoomEffects {
    fn from(commit: PresenceCommit) -> Self {
        let PresenceCommit { fanout } = commit;
        let mut batch = RoomEffectWork::default();
        batch.output.user_info = Some(fanout);
        batch.source_policy.request();
        Self(Some(Obligation::new(batch)))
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
        batch.transport.push_receiver_work(work, origin);
        batch.output.track_snapshots = track_snapshots;
        batch.source_policy.request();
        Self(Some(Obligation::new(batch)))
    }
}

impl From<PublishCommit> for PublicationEffects {
    fn from(commit: PublishCommit) -> Self {
        let PublishCommit {
            receiver_route_work,
            presence,
        } = commit;
        let mut batch = RoomEffectWork::default();
        batch
            .transport
            .push_receiver_work(receiver_route_work, ConsumerSetupOrigin::Publish);
        batch.output.user_info_before_policy = presence.map(|PresenceCommit { fanout }| fanout);
        batch.source_policy.request();
        Self {
            batch: Obligation::new(batch),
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
        let mut batch = RoomEffectWork::default();
        batch.transport.push_producer(source, stream_id, update);
        batch.output.track_snapshots = track_snapshots;
        batch.output.user_info_before_policy = presence.map(|PresenceCommit { fanout }| fanout);
        batch.source_policy.request();
        Self {
            batch: Obligation::new(batch),
            policy_before_transport,
        }
    }
}

impl RoomEffects {
    /// preserves the room-wide side-effect order across transport and policy work
    pub async fn execute(self, room: &Room, context: RoomEffectContext) {
        let Some(batch) = self.0 else {
            return;
        };
        match context {
            RoomEffectContext::Runtime => batch.complete(room).await,
            #[cfg(any(test, feature = "testing-transport"))]
            RoomEffectContext::StateOnly => batch.simulate(),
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

#[cfg(any(test, feature = "testing-transport"))]
impl Simulate for RoomEffectWork {
    fn simulate(self) {
        let mut output = self.output;
        self.transport.discard_for_test();
        output.emit_before_policy();
        output.emit_after_policy();
    }
}

#[cfg(test)]
#[path = "TESTS/batch.rs"]
mod tests;
