use std::{collections::BTreeMap, mem::take};

use tracing::{debug, warn};

use super::{
    ConsumerActivity, MediaTransport, PacketLayerGate, ReceiverBweTargetUpdate, RtcWorkerCommand,
    RtcWorkerResponse, SourceActivityUpdate, SourcePacketGate, TransportAdapterError,
    TransportConsumerRoute, TransportResult, TransportSourceKey,
    WorkerMediaControlBatch as WorkerBatch,
};

/// Maximum mutations in one synchronous worker command.
///
/// Larger plans are split so one room effect cannot monopolize control
/// dispatch. The packet loop runs its pump phase between chunks.
const MAX_MEDIA_CONTROL_BATCH_ITEMS: usize = 64;
const UNAVAILABLE: TransportAdapterError = TransportAdapterError::TransportUnavailable;

#[derive(Debug)]
#[must_use = "media-control plans must be executed or intentionally dropped"]
pub struct MediaControlPlan<P = (), C = ()> {
    producers: Vec<(ProducerRouteControl, P)>,
    consumers: Vec<(ConsumerRouteControl, C)>,
    receiver_bwe_targets: Vec<ReceiverBweTargetUpdate>,
}

impl<P, C> MediaControlPlan<P, C> {
    pub fn push_producer(
        &mut self,
        source: TransportSourceKey,
        update: SourceActivityUpdate,
        finish: P,
    ) {
        self.producers
            .push((ProducerRouteControl { source, update }, finish));
    }

    pub fn push_consumer(&mut self, control: ConsumerRouteControl, finish: C) {
        self.consumers.push((control, finish));
    }

    pub fn set_receiver_bwe_targets(&mut self, updates: Vec<ReceiverBweTargetUpdate>) {
        self.receiver_bwe_targets = updates;
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.producers.is_empty()
            && self.consumers.is_empty()
            && self.receiver_bwe_targets.is_empty()
    }
}

impl<P, C> Default for MediaControlPlan<P, C> {
    fn default() -> Self {
        Self {
            producers: Vec::new(),
            consumers: Vec::new(),
            receiver_bwe_targets: Vec::new(),
        }
    }
}

#[derive(Debug)]
pub(crate) struct ProducerRouteControl {
    pub(crate) source: TransportSourceKey,
    pub(crate) update: SourceActivityUpdate,
}

/// Packet gate, activity and keyframe steps for a consumer route.
/// [`MediaTransport::apply_media_control`] applies these steps in that order.
/// Failure skips subsequent steps.
#[derive(Debug)]
pub struct ConsumerRouteControl {
    /// Target route. Routes spanning two room instances are rejected before
    /// any step.
    route: TransportConsumerRoute,
    steps: ConsumerSteps,
}

/// Workers receive gates in separate batches.
#[derive(Debug)]
enum ConsumerSteps {
    Gate(SourcePacketGate, Option<ConsumerFollowUp>),
    FollowUp(ConsumerFollowUp),
}

/// Activity and keyframe updates applied after packet gates.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ConsumerFollowUp {
    /// Pauses or resumes delivery without removing this route.
    Activity(ConsumerActivity),
    /// Requests keyframe from source publisher for this route.
    Keyframe,
    ActivityAndKeyframe(ConsumerActivity),
}

impl ConsumerRouteControl {
    /// Returns `None` without requested steps.
    #[must_use]
    pub fn try_new(
        route: TransportConsumerRoute,
        packet_gate: Option<SourcePacketGate>,
        activity: Option<ConsumerActivity>,
        request_keyframe: bool,
    ) -> Option<Self> {
        let follow_up = match (activity, request_keyframe) {
            (Some(activity), true) => Some(ConsumerFollowUp::ActivityAndKeyframe(activity)),
            (Some(activity), false) => Some(ConsumerFollowUp::Activity(activity)),
            (None, true) => Some(ConsumerFollowUp::Keyframe),
            (None, false) => None,
        };
        let steps = match (packet_gate, follow_up) {
            (Some(gate), follow_up) => ConsumerSteps::Gate(gate, follow_up),
            (None, Some(follow_up)) => ConsumerSteps::FollowUp(follow_up),
            (None, None) => return None,
        };
        Some(Self { route, steps })
    }

    #[must_use]
    pub const fn activity(
        route: TransportConsumerRoute,
        activity: ConsumerActivity,
        request_keyframe: bool,
    ) -> Self {
        let follow_up = if request_keyframe {
            ConsumerFollowUp::ActivityAndKeyframe(activity)
        } else {
            ConsumerFollowUp::Activity(activity)
        };
        Self {
            route,
            steps: ConsumerSteps::FollowUp(follow_up),
        }
    }

    #[must_use]
    pub const fn keyframe(route: TransportConsumerRoute) -> Self {
        Self {
            route,
            steps: ConsumerSteps::FollowUp(ConsumerFollowUp::Keyframe),
        }
    }
}

impl ConsumerSteps {
    /// Assigns transport errors to the first requested step.
    const fn failure(&self, error: TransportAdapterError) -> ConsumerRouteControlOutcome {
        match self {
            Self::Gate(..) => {
                ConsumerRouteControlOutcome(Some(ConsumerRouteControlFailure::PacketGate(error)))
            }
            Self::FollowUp(follow_up) => follow_up.failure(error),
        }
    }
}

impl ConsumerFollowUp {
    const fn failure(self, error: TransportAdapterError) -> ConsumerRouteControlOutcome {
        let failure = match self {
            Self::Activity(_) | Self::ActivityAndKeyframe(_) => {
                ConsumerRouteControlFailure::Activity(error)
            }
            Self::Keyframe => ConsumerRouteControlFailure::Keyframe(error),
        };
        ConsumerRouteControlOutcome(Some(failure))
    }
}

#[derive(Debug)]
pub struct MediaControlOutcome<P, C> {
    pub producers: Vec<(P, TransportResult<()>)>,
    pub consumers: Vec<(C, ConsumerRouteControlOutcome)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConsumerRouteControlFailure {
    PacketGate(TransportAdapterError),
    Activity(TransportAdapterError),
    Keyframe(TransportAdapterError),
}

/// Outcome for [`ConsumerRouteControl`]. Reports first failed step and
/// transport error, or success when all requested steps applied.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ConsumerRouteControlOutcome(pub(crate) Option<ConsumerRouteControlFailure>);

impl ConsumerRouteControlOutcome {
    #[must_use]
    pub const fn packet_gate_failed(self) -> bool {
        matches!(self.0, Some(ConsumerRouteControlFailure::PacketGate(_)))
    }

    #[must_use]
    pub const fn activity_failed(self) -> bool {
        matches!(self.0, Some(ConsumerRouteControlFailure::Activity(_)))
    }

    #[must_use]
    pub const fn keyframe_failed(self) -> bool {
        matches!(self.0, Some(ConsumerRouteControlFailure::Keyframe(_)))
    }

    #[must_use]
    pub fn error(self) -> Option<TransportAdapterError> {
        self.0.map(|failure| match failure {
            ConsumerRouteControlFailure::PacketGate(error)
            | ConsumerRouteControlFailure::Activity(error)
            | ConsumerRouteControlFailure::Keyframe(error) => error,
        })
    }
}

/// Returns one result per planned item or fails the whole batch.
///
/// Mismatched lengths have no safe positional mapping back to room
/// completions.
pub(super) fn reconcile<T>(
    response: TransportResult<Vec<T>>,
    expected: usize,
) -> TransportResult<Vec<T>> {
    match response {
        Ok(results) if results.len() != expected => Err(UNAVAILABLE),
        response => response,
    }
}

/// Items by worker, each with its position in the plan's result list.
type WorkerBatches<T> = BTreeMap<usize, Vec<(usize, T)>>;
type GateUpdate = (TransportConsumerRoute, PacketLayerGate);
type FollowUpUpdate = (TransportConsumerRoute, ConsumerFollowUp);

fn push<K: Ord, T>(batches: &mut BTreeMap<K, Vec<T>>, key: K, item: T) {
    batches.entry(key).or_default().push(item);
}

fn into_batches<T>(mut items: Vec<T>) -> impl Iterator<Item = Vec<T>> {
    let mut batches = Vec::with_capacity(items.len().div_ceil(MAX_MEDIA_CONTROL_BATCH_ITEMS));
    // Split off the tail so each split_off moves at most one batch. rev() below
    // restores source order.
    while items.len() > MAX_MEDIA_CONTROL_BATCH_ITEMS {
        let tail_len = (items.len() - 1) % MAX_MEDIA_CONTROL_BATCH_ITEMS + 1;
        batches.push(items.split_off(items.len() - tail_len));
    }
    batches.push(items);
    batches.into_iter().rev().filter(|batch| !batch.is_empty())
}

struct MediaControlExecution<P, C> {
    receiver_bwe: BTreeMap<usize, Vec<ReceiverBweTargetUpdate>>,
    producers: WorkerBatches<ProducerRouteControl>,
    producer_results: Vec<(P, TransportResult<()>)>,
    gates: BTreeMap<(usize, TransportSourceKey), Vec<(usize, GateUpdate)>>,
    follow_ups: WorkerBatches<FollowUpUpdate>,
    consumer_results: Vec<(C, ConsumerRouteControlOutcome)>,
}

#[expect(
    clippy::indexing_slicing,
    reason = "plan indexes are created by enumerate alongside their result slots"
)]
impl<P, C> MediaControlExecution<P, C> {
    fn new(plan: MediaControlPlan<P, C>) -> Self {
        let MediaControlPlan {
            producers,
            consumers,
            receiver_bwe_targets,
        } = plan;
        let mut execution = Self {
            receiver_bwe: BTreeMap::new(),
            producers: BTreeMap::new(),
            producer_results: Vec::with_capacity(producers.len()),
            gates: BTreeMap::new(),
            follow_ups: BTreeMap::new(),
            consumer_results: Vec::with_capacity(consumers.len()),
        };
        for update in receiver_bwe_targets {
            let worker = update.session_key().media_worker_id().as_usize();
            push(&mut execution.receiver_bwe, worker, update);
        }
        for (index, (control, finish)) in producers.into_iter().enumerate() {
            let worker = control.source.session_key().media_worker_id().as_usize();
            execution.producer_results.push((finish, Err(UNAVAILABLE)));
            push(&mut execution.producers, worker, (index, control));
        }
        for (index, (control, finish)) in consumers.into_iter().enumerate() {
            let ConsumerRouteControl { route, steps } = control;
            // Worker placement is not room authority. Reject cross-room controls
            // before translating them into worker-local mutations.
            if !route.is_single_room() {
                execution
                    .consumer_results
                    .push((finish, steps.failure(TransportAdapterError::InvalidInput)));
                continue;
            }
            execution
                .consumer_results
                .push((finish, ConsumerRouteControlOutcome::default()));
            let worker = route.consumer_session_key().media_worker_id().as_usize();
            let follow_up = match steps {
                ConsumerSteps::Gate(gate, follow_up) => {
                    let gate = match gate {
                        SourcePacketGate::Open => PacketLayerGate::Open,
                        SourcePacketGate::Rid(rid) => PacketLayerGate::Rid(rid.as_str().into()),
                    };
                    push(
                        &mut execution.gates,
                        (worker, route.source().clone()),
                        (index, (route.clone(), gate)),
                    );
                    follow_up
                }
                ConsumerSteps::FollowUp(follow_up) => Some(follow_up),
            };
            if let Some(follow_up) = follow_up {
                push(
                    &mut execution.follow_ups,
                    worker,
                    (index, (route, follow_up)),
                );
            }
        }
        execution
    }

    async fn apply_receiver_bwe(&mut self, transport: &MediaTransport) {
        for (worker, updates) in take(&mut self.receiver_bwe) {
            for updates in into_batches(updates) {
                let details: Vec<_> = updates
                    .iter()
                    .map(|update| (update.session_key().clone(), update.target()))
                    .collect();
                let results = transport
                    .apply_batch(worker, details.len(), WorkerBatch::ReceiverBwe(updates))
                    .await;
                for ((session_key, target), result) in details.into_iter().zip(results) {
                    match result {
                        Ok(()) => {}
                        Err(TransportAdapterError::InvalidInput) => debug!(
                            ?session_key,
                            target = target.as_bps(),
                            "media transport skipped a stale receiver BWE target"
                        ),
                        Err(error) => warn!(
                            ?error,
                            ?session_key,
                            target = target.as_bps(),
                            "media transport failed to update a receiver BWE target"
                        ),
                    }
                }
            }
        }
    }

    async fn apply_producers(&mut self, transport: &MediaTransport) {
        for (worker, controls) in take(&mut self.producers) {
            for controls in into_batches(controls) {
                let (indexes, controls): (Vec<_>, Vec<_>) = controls.into_iter().unzip();
                let batch = WorkerBatch::ProducerActivity(controls);
                let results = transport.apply_batch(worker, indexes.len(), batch).await;
                for (index, result) in indexes.into_iter().zip(results) {
                    self.producer_results[index].1 = result;
                }
            }
        }
    }

    async fn apply_gates(&mut self, transport: &MediaTransport) {
        for ((worker, source), updates) in take(&mut self.gates) {
            let (indexes, updates): (Vec<_>, Vec<_>) = updates.into_iter().unzip();
            let batch = WorkerBatch::ConsumerGates { source, updates };
            let results = transport.apply_batch(worker, indexes.len(), batch).await;
            for (index, result) in indexes.into_iter().zip(results) {
                if let Err(error) = result {
                    let failure = ConsumerRouteControlFailure::PacketGate(error);
                    self.consumer_results[index].1 = ConsumerRouteControlOutcome(Some(failure));
                }
            }
        }
    }

    async fn apply_follow_ups(&mut self, transport: &MediaTransport) {
        let results = &self.consumer_results;
        // Room policy cannot commit a selection whose gate was rejected. Skip its
        // dependent activity and keyframe phases.
        for updates in self.follow_ups.values_mut() {
            updates.retain(
                |(index, _)| matches!(results.get(*index), Some((_, result)) if result.error().is_none()),
            );
        }
        for (worker, updates) in take(&mut self.follow_ups) {
            for updates in into_batches(updates) {
                let details: Vec<_> = updates
                    .iter()
                    .map(|(index, (_, follow_up))| (*index, *follow_up))
                    .collect();
                let updates = updates.into_iter().map(|(_, update)| update).collect();
                let results = transport
                    .request_batch(worker, details.len(), |response| {
                        RtcWorkerCommand::ApplyConsumerFollowUps { updates, response }
                    })
                    .await
                    .unwrap_or_else(|error| {
                        details
                            .iter()
                            .map(|(_, follow_up)| follow_up.failure(error))
                            .collect()
                    });
                for ((index, _), result) in details.into_iter().zip(results) {
                    self.consumer_results[index].1 = result;
                }
            }
        }
    }
}

impl MediaTransport {
    async fn request_batch<T>(
        &self,
        worker_index: usize,
        expected: usize,
        command: impl FnOnce(RtcWorkerResponse<Vec<T>>) -> RtcWorkerCommand,
    ) -> TransportResult<Vec<T>> {
        let worker = self.worker_for_index(worker_index).ok_or(UNAVAILABLE)?;
        reconcile(worker.request_worker(command).await, expected)
    }

    async fn apply_batch(
        &self,
        worker_index: usize,
        expected: usize,
        batch: WorkerBatch,
    ) -> Vec<TransportResult<()>> {
        self.request_batch(worker_index, expected, |response| {
            RtcWorkerCommand::ApplyMediaControlBatch { batch, response }
        })
        .await
        .unwrap_or_else(|error| vec![Err(error); expected])
    }

    /// Applies a media-control plan and returns completions in insertion order.
    pub async fn apply_media_control<P, C>(
        &self,
        plan: MediaControlPlan<P, C>,
    ) -> MediaControlOutcome<P, C> {
        let mut execution = MediaControlExecution::new(plan);
        execution.apply_receiver_bwe(self).await;
        execution.apply_producers(self).await;
        // Room policy may commit only a selection whose gate and activity reached
        // worker state. Apply gates before their dependent activity and keyframe work.
        execution.apply_gates(self).await;
        execution.apply_follow_ups(self).await;
        MediaControlOutcome {
            producers: execution.producer_results,
            consumers: execution.consumer_results,
        }
    }
}
