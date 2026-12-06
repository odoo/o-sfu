//! Room publications and subscriptions share transport-placement authority.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, Instant},
};

use o_sfu_model::UserId;
use o_sfu_router::{
    MediaKind, Router, RouterError,
    rtp::{MediaCapabilities, MediaStream as RouterRtpParameters},
};
use o_sfu_transport::{
    SessionUploadEncoding, SourceActivityRevision, TransportConsumerRoute, TransportMediaId,
    TransportSessionKey, TransportSourceKey, TransportTeardown,
};
use tracing::error;

use super::{
    CommittedConsumerSetup, ConsumerRouteView, ConsumerSetupTarget, DeclaredConsumerSetup,
    PendingConsumerRouteView, PendingConsumerSetup, PublishedSource, ReceiverRouteActivity,
    SubscriptionKey, ValidatedPublish,
    producer::allocate_source_descriptor,
    route_graph::{Attached, RouteGraph},
    source_index::PublishedSources,
    upload_demand::{UploadDemand, UploadDemandChanges, UploadDemandInputs},
};
use crate::{
    ConnectionId, MediaWorkerId, RoomInstanceId,
    engine::{
        director::{PendingUpgrade, RouteAllocation},
        room::{
            RoomMediaCounts, RoomRuntimeContext, RouterPlacement,
            effects::transport::RoomTransportPlan, outbound::OutboundSender,
        },
        source_model::{
            ActiveSpeakerSourceRole, PublishedSourceId, SourceModelError, SourceSubscriptionIntent,
            UserStreamId,
        },
    },
};

#[cfg(test)]
#[path = "TESTS/topology_support.rs"]
mod topology_support;

/// Keeps source records and route realization beside [`Router`] so transport
/// effects resolve from the same committed placement.
///
/// Only `RoomTopology` mutates `router`, `sources` and `route_graph`, so it
/// alone decides which changes advance the video allocation revision or mark
/// upload demand stale and keeps routes attached to current sources and
/// placements. Readers borrow them through [`Self::router`],
/// [`Self::sources`] and [`Self::route_graph`].
///
/// Transport-facing mutations return resolved work for execution after the room
/// state lock is released.
#[derive(Debug)]
pub struct RoomTopology {
    instance: RoomInstanceId,
    sources: PublishedSources,
    route_graph: RouteGraph,
    router: Router,
    // Revision of committed video allocation inputs across transport awaits.
    video_allocation_revision: u64,
    // Marked stale by each change of the sources, of subscription activity or
    // of the setups and routes of active subscriptions.
    upload_demand: UploadDemandInputs,
}

/// The new placement is authoritative before displaced-session cleanup is returned.
///
/// The key snapshots the committed connection and worker-resolved transport identity
/// across the room-state lock boundary. Placement lifetime remains controlled by
/// [`RoomTopology::commit_session_placement`], [`RoomTopology::remove_session`]
/// or [`RoomTopology::retire_committed_placement`]. Bundling the key with resolved
/// cleanup lets membership release `room.state` without another placement lookup.
#[derive(Debug)]
pub struct SessionPlacementCommit {
    pub transport_session_key: TransportSessionKey,
    /// Empty for a first placement.
    pub replacement_transport_plan: RoomTransportPlan,
}

#[derive(Debug)]
pub(in crate::engine::room) struct ConsumerActivityCommit {
    pub(super) update: Option<ReceiverRouteActivity>,
    pub(super) evictions: usize,
}

#[derive(Debug)]
pub enum SessionPlacementRejection {
    MissingPreviousSession { previous_connection: ConnectionId },
    Router(RouterError),
}

impl RoomTopology {
    pub fn new(
        runtime_context: &RoomRuntimeContext,
        router_rtp_capabilities: MediaCapabilities,
        pending_target_limit: usize,
    ) -> Self {
        Self {
            instance: runtime_context.instance(),
            sources: PublishedSources::default(),
            route_graph: RouteGraph::new(pending_target_limit),
            router: Router::new(runtime_context.primary_router(), router_rtp_capabilities),
            video_allocation_revision: 0,
            upload_demand: UploadDemandInputs::default(),
        }
    }

    pub(in crate::engine) const fn video_allocation_revision(&self) -> u64 {
        self.video_allocation_revision
    }

    fn invalidate_video_allocation(&mut self) {
        self.video_allocation_revision = self.video_allocation_revision.wrapping_add(1);
    }

    pub(in crate::engine::room) fn router(&self) -> &Router {
        &self.router
    }

    pub(in crate::engine) fn sources(&self) -> &PublishedSources {
        &self.sources
    }

    pub(in crate::engine) fn route_graph(&self) -> &RouteGraph {
        &self.route_graph
    }

    /// Returns `None` unless the exact user connection remains committed.
    #[must_use]
    pub fn committed_transport_user_key(
        &self,
        user_id: impl Into<Arc<UserId>>,
        connection_id: ConnectionId,
    ) -> Option<TransportSessionKey> {
        let user_id = user_id.into();
        let worker = self
            .router
            .committed_media_worker_id(user_id.as_ref(), connection_id)?;
        Some(self.transport_session_key(user_id, connection_id, worker))
    }

    /// Requires the exact user connection to remain committed.
    ///
    /// Use [`Self::committed_transport_user_key`] for stale callbacks or teardown
    /// races where the placement may already be retired.
    ///
    /// # Panics
    ///
    /// Panics when no committed router placement exists.
    #[must_use]
    #[expect(
        clippy::unreachable,
        reason = "current room operations require committed connection placement and must not synthesize a transport worker"
    )]
    pub fn transport_user_key(
        &self,
        user_id: impl Into<Arc<UserId>>,
        connection_id: ConnectionId,
    ) -> TransportSessionKey {
        let user_id = user_id.into();
        let Some(worker) = self
            .router
            .committed_media_worker_id(user_id.as_ref(), connection_id)
        else {
            unreachable!("transport session key lookup requires committed connection placement");
        };
        self.transport_session_key(user_id, connection_id, worker)
    }

    fn transport_session_key(
        &self,
        user_id: Arc<UserId>,
        connection_id: ConnectionId,
        media_worker_id: MediaWorkerId,
    ) -> TransportSessionKey {
        TransportSessionKey::new(self.instance, media_worker_id, connection_id, user_id)
    }

    /// Returns `None` when `connection_id` is not the user's committed placement.
    pub fn retire_committed_placement(
        &mut self,
        user_id: &UserId,
        connection_id: ConnectionId,
    ) -> Option<TransportSessionKey> {
        let media_worker = self
            .router
            .retire_committed_placement(user_id, connection_id)?;
        Some(self.transport_session_key(user_id.clone().into(), connection_id, media_worker))
    }

    /// Counts each logical subscription once while pending or committed.
    #[must_use]
    pub fn media_counts(&self) -> RoomMediaCounts {
        RoomMediaCounts {
            publications: self.sources.publication_count(),
            subscriptions: self.route_graph.subscription_count(),
        }
    }

    /// Returns the source ID only when owner, connection and stream remain current.
    #[must_use]
    pub(in crate::engine::room) fn published_source_id(
        &self,
        owner: &UserId,
        connection: ConnectionId,
        stream_id: &UserStreamId,
    ) -> Option<PublishedSourceId> {
        let id = self.sources.id_for_owner_stream(owner, stream_id)?;
        let source = self.sources.source(id)?;
        (source.transport.session_key().connection_id() == connection).then_some(id)
    }

    /// Counts distinct users with active publications for each logical stream.
    pub(in crate::engine::room) fn active_stream_user_counts(&self) -> BTreeMap<UserStreamId, u64> {
        let mut users_by_stream: BTreeMap<UserStreamId, BTreeSet<UserId>> = BTreeMap::new();
        for source in self.sources.iter().filter(|source| source.active) {
            users_by_stream
                .entry(source.descriptor.stream_id().clone())
                .or_default()
                .insert(source.descriptor.owner().user_id().clone());
        }
        users_by_stream
            .into_iter()
            .map(|(stream_id, users)| (stream_id, u64::try_from(users.len()).unwrap_or(u64::MAX)))
            .collect()
    }

    /// Returns a detector owner with an active promotable source in the same group.
    #[must_use]
    pub(in crate::engine) fn active_speaker_detector_owner(
        &self,
        transport_media_id: TransportMediaId,
    ) -> Option<UserId> {
        let source = self.sources.source_for_transport(transport_media_id)?;
        let detector_policy = source.descriptor.policy().active_speaker()?;
        if detector_policy.role() != ActiveSpeakerSourceRole::Detector {
            return None;
        }
        let owner = source.descriptor.owner().user_id();
        self.sources
            .owner_has_promotable_source_in_group(owner, detector_policy.group())
            .then(|| owner.clone())
    }

    pub(super) const fn upload_demand(&self) -> UploadDemandInputs {
        self.upload_demand
    }

    /// Advances each source's upload toward current need. `packet_sink`
    /// reports whether the room has a registered packet sink.
    pub(super) fn update_upload_demand(
        &mut self,
        packet_sink: bool,
        now: Instant,
        dwell: Duration,
    ) -> UploadDemandChanges {
        self.upload_demand.update(
            &mut self.sources,
            &self.route_graph,
            packet_sink,
            now,
            dwell,
        )
    }

    pub(in crate::engine::room) fn committed_consumer_routes(
        &self,
    ) -> impl Iterator<Item = ConsumerRouteView<'_>> {
        self.route_graph
            .attached()
            .filter_map(|attached| self.consumer_route(attached))
    }

    pub(in crate::engine) fn committed_consumer_routes_for_user(
        &self,
        user_id: &UserId,
    ) -> impl Iterator<Item = ConsumerRouteView<'_>> {
        self.route_graph
            .attached_for_receiver(user_id)
            .filter_map(|attached| self.consumer_route(attached))
    }

    pub(super) fn detach_declined_consumers(
        &mut self,
        session: &TransportSessionKey,
        declined: &[TransportMediaId],
    ) -> (Vec<TransportTeardown>, bool) {
        let routes = self
            .route_graph
            .detach_declined_consumers(session, declined);
        let detached = !routes.is_empty();
        if detached {
            self.invalidate_video_allocation();
            self.upload_demand.mark_stale();
        }
        let teardown = Self::media_teardowns([], routes).collect();
        (teardown, detached)
    }

    pub(in crate::engine::room) fn pending_consumer_routes_for_user(
        &self,
        user_id: &UserId,
    ) -> impl Iterator<Item = PendingConsumerRouteView<'_>> {
        self.route_graph
            .attached_for_receiver(user_id)
            .filter(|(_, _, current)| current.is_pending())
            .filter_map(|(_, intent, current)| {
                let source = self.sources.source(current.source_id)?;
                Some(PendingConsumerRouteView {
                    source,
                    intent,
                    allocation: current.allocation,
                })
            })
    }

    pub(in crate::engine::room) fn committed_consumer_user_ids_for_source(
        &self,
        source_id: PublishedSourceId,
    ) -> BTreeSet<UserId> {
        self.route_graph
            .attached_for_source(source_id)
            .filter(|(_, _, current)| current.committed().is_some())
            .map(|(key, _, _)| key.receiver.clone())
            .collect()
    }

    pub(in crate::engine::room) fn committed_consumer_user_ids_for_owner_sources(
        &self,
        user_id: &UserId,
    ) -> BTreeSet<UserId> {
        let route_graph = &self.route_graph;
        self.sources
            .ids_for_owner(user_id)
            .flat_map(|source_id| route_graph.attached_for_source(source_id))
            .filter(|(_, _, current)| current.committed().is_some())
            .map(|(key, _, _)| key.receiver.clone())
            .collect()
    }

    #[must_use]
    pub(in crate::engine) fn committed_consumer_route_for_key(
        &self,
        key: &SubscriptionKey,
    ) -> Option<ConsumerRouteView<'_>> {
        self.consumer_route(self.route_graph.current(key)?)
    }

    /// Attaches `source_id` to each eligible receiver lacking a route realization.
    pub(super) fn missing_consumer_targets_for_source<'a>(
        &mut self,
        source_id: PublishedSourceId,
        receivers: impl IntoIterator<Item = (&'a UserId, ConnectionId)>,
    ) -> Vec<ConsumerSetupTarget> {
        receivers
            .into_iter()
            .filter_map(|(user, connection)| self.consumer_target(user, connection, source_id))
            .collect()
    }

    fn consumer_target(
        &mut self,
        user_id: &UserId,
        connection_id: ConnectionId,
        source_id: PublishedSourceId,
    ) -> Option<ConsumerSetupTarget> {
        let consumer_session = self.committed_transport_user_key(user_id.clone(), connection_id)?;
        let (sources, route_graph) = (&self.sources, &mut self.route_graph);
        Self::attach_consumer_target(route_graph, &consumer_session, sources.source(source_id)?)
    }

    /// Skips self-consumption and attaches only an absent realization.
    fn attach_consumer_target(
        route_graph: &mut RouteGraph,
        consumer_session: &TransportSessionKey,
        source: &PublishedSource,
    ) -> Option<ConsumerSetupTarget> {
        if source.descriptor.owner().user_id() == consumer_session.user_id() {
            return None;
        }
        let target = ConsumerSetupTarget::new(consumer_session.clone(), source);
        route_graph
            .attach_for_setup(target.subscription_key(), target.source_id)
            .then_some(target)
    }

    /// Attaches each matching source with no realization to the exact committed receiver.
    ///
    /// Returns an empty list when `connection_id` is stale.
    pub(super) fn missing_consumer_targets(
        &mut self,
        user_id: &UserId,
        connection_id: ConnectionId,
        include_source: impl Fn(&PublishedSource) -> bool,
    ) -> Vec<ConsumerSetupTarget> {
        let Some(consumer_session) =
            self.committed_transport_user_key(user_id.clone(), connection_id)
        else {
            return Vec::new();
        };
        let (sources, route_graph) = (&self.sources, &mut self.route_graph);
        sources
            .iter()
            .filter(|source| include_source(source))
            .filter_map(|source| {
                Self::attach_consumer_target(route_graph, &consumer_session, source)
            })
            .collect()
    }

    /// Updates the allocation while subscription, source and exact route still match.
    ///
    /// Returns `false` when async transport work refers to a displaced route.
    pub(in crate::engine) fn update_consumer_allocation(
        &mut self,
        key: &SubscriptionKey,
        source_id: PublishedSourceId,
        route: &TransportConsumerRoute,
        update: impl FnOnce(&mut RouteAllocation),
    ) -> bool {
        let updated = self
            .route_graph
            .update_allocation(key, source_id, route, update);
        if updated {
            self.invalidate_video_allocation();
        }
        updated
    }

    /// Commits a hold only for the active source, subscription and exact route.
    pub(in crate::engine) fn update_consumer_upgrade(
        &mut self,
        key: &SubscriptionKey,
        source_id: PublishedSourceId,
        route: &TransportConsumerRoute,
        pending_upgrade: Option<PendingUpgrade>,
    ) -> bool {
        if !self
            .sources
            .source(source_id)
            .is_some_and(|source| source.active)
        {
            return false;
        }
        self.route_graph
            .update_upgrade(key, source_id, route, pending_upgrade)
    }

    fn detach_user_sources(
        &mut self,
        user_id: &UserId,
    ) -> (Vec<TransportSourceKey>, Vec<TransportConsumerRoute>) {
        let mut sources = Vec::new();
        let mut removed = Vec::new();
        let source_ids = self.sources.ids_for_owner(user_id).collect::<Vec<_>>();
        for source_id in source_ids {
            if let Some((source, routes)) = self.remove_source(source_id) {
                sources.push(source.transport);
                removed.extend(routes);
            }
        }
        (sources, removed)
    }

    fn remove_source(
        &mut self,
        source_id: PublishedSourceId,
    ) -> Option<(PublishedSource, Vec<TransportConsumerRoute>)> {
        let source = self.sources.remove(source_id)?;
        let routes = self.route_graph.detach_source(source_id);
        self.invalidate_video_allocation();
        self.upload_demand.mark_stale();
        Some((source, routes))
    }

    fn consumer_route<'a>(
        &'a self,
        (key, intent, current): Attached<'a>,
    ) -> Option<ConsumerRouteView<'a>> {
        let committed = current.committed()?;
        let source = self.sources.source(current.source_id)?;
        Some(ConsumerRouteView {
            key,
            route: &committed.route,
            pending_upgrade: committed.pending_upgrade,
            source,
            intent,
            allocation: current.allocation,
        })
    }

    /// # Errors
    ///
    /// Returns [`SourceModelError`] when descriptor allocation or validation fails.
    pub(in crate::engine::room) fn commit_publication(
        &mut self,
        publish: ValidatedPublish,
        rtp: RouterRtpParameters,
        encodings: &[SessionUploadEncoding],
        media: TransportMediaId,
    ) -> Result<PublishedSourceId, SourceModelError> {
        let descriptor = allocate_source_descriptor(&mut self.sources, &publish, &rtp, encodings)?;
        let source_id = descriptor.source_id();
        self.sources.insert(PublishedSource {
            descriptor,
            transport: TransportSourceKey::new(publish.session_key, media),
            rtp,
            active: true,
            activity_revision: SourceActivityRevision::default(),
            upload: UploadDemand::default(),
        });
        self.upload_demand.mark_stale();
        Ok(source_id)
    }

    fn media_teardowns(
        sources: impl IntoIterator<Item = TransportSourceKey>,
        routes: impl IntoIterator<Item = TransportConsumerRoute>,
    ) -> impl Iterator<Item = TransportTeardown> {
        sources
            .into_iter()
            .map(|source| {
                TransportTeardown::remove_media(
                    source.session_key().clone(),
                    source.transport_media_id(),
                )
            })
            .chain(routes.into_iter().map(|route| {
                TransportTeardown::remove_media(
                    route.consumer_session_key().clone(),
                    route.consumer_transport_media_id(),
                )
            }))
    }

    /// Advances the revision only when the exact source connection changes activity.
    ///
    /// Returns `None` when the source is missing, the connection is stale or the
    /// requested activity already matches.
    pub fn set_published_source_activity(
        &mut self,
        source_id: PublishedSourceId,
        connection_id: ConnectionId,
        active: bool,
    ) -> Option<SourceActivityRevision> {
        let source = self.sources.source_mut(source_id)?;
        if source.transport.session_key().connection_id() != connection_id
            || source.active == active
        {
            return None;
        }
        source.active = active;
        source.activity_revision = source.activity_revision.next();
        let revision = source.activity_revision;
        if !active {
            self.route_graph.clear_source_upgrades(source_id);
        }
        self.invalidate_video_allocation();
        Some(revision)
    }

    /// Commits the new placement before returning cleanup for `previous_connection`.
    ///
    /// Replacement joins must pass the currently committed `previous_connection`.
    ///
    /// # Errors
    ///
    /// Returns [`SessionPlacementRejection::MissingPreviousSession`] when the
    /// expected replacement target is no longer committed. Returns
    /// [`SessionPlacementRejection::Router`] when the router rejects the new
    /// connection or placement.
    pub fn commit_session_placement(
        &mut self,
        user_id: &UserId,
        connection_id: ConnectionId,
        previous_connection: Option<ConnectionId>,
        home_placement: RouterPlacement,
    ) -> Result<SessionPlacementCommit, SessionPlacementRejection> {
        // Preserve the displaced key before the router replaces its user mapping.
        let previous_session_key = if let Some(previous_connection) = previous_connection {
            let Some(key) = self.committed_transport_user_key(user_id.clone(), previous_connection)
            else {
                return Err(SessionPlacementRejection::MissingPreviousSession {
                    previous_connection,
                });
            };
            Some(key)
        } else {
            None
        };
        let media_worker = self
            .router
            .commit_session_placement(user_id, connection_id, home_placement)
            .map_err(SessionPlacementRejection::Router)?;
        self.route_graph.publisher_joined(user_id);
        let transport_session_key =
            self.transport_session_key(user_id.clone().into(), connection_id, media_worker);
        let replacement_transport_plan = previous_session_key.as_ref().map_or_else(
            RoomTransportPlan::default,
            |replaced_session_key| {
                let close_session = TransportTeardown::close_session(replaced_session_key.clone());
                // Session close removes source media while subscriber routes need
                // explicit teardown.
                let (_, removed_sources) = self.detach_user_sources(user_id);
                self.route_graph.reset_receiver_for_replacement(user_id);
                let teardown = Self::media_teardowns([], removed_sources).chain([close_session]);
                RoomTransportPlan::from_teardown(teardown)
            },
        );
        if previous_session_key.is_some() {
            self.invalidate_video_allocation();
            self.upload_demand.mark_stale();
        }
        Ok(SessionPlacementCommit {
            transport_session_key,
            replacement_transport_plan,
        })
    }

    /// Returns the cleanup plan even if router removal fails.
    pub fn remove_session(&mut self, user_id: &UserId) -> (RoomTransportPlan, usize) {
        let (sources, mut removed) = self.detach_user_sources(user_id);
        removed.extend(self.route_graph.remove_receiver(user_id));
        let evictions = self.route_graph.publisher_left(user_id);
        self.invalidate_video_allocation();
        self.upload_demand.mark_stale();
        let teardown = Self::media_teardowns(sources, removed);
        if let Some(error) = self.router.remove_session(user_id).err() {
            error!(?user_id, ?error, "failed to remove user from room router");
        }
        (RoomTransportPlan::from_teardown(teardown), evictions)
    }

    /// # Errors
    ///
    /// Returns the declared route when the reservation is stale.
    pub(super) fn commit_consumer_setup(
        &mut self,
        setup: DeclaredConsumerSetup,
        allocation: RouteAllocation,
    ) -> Result<CommittedConsumerSetup, TransportConsumerRoute> {
        let DeclaredConsumerSetup {
            pending:
                PendingConsumerSetup {
                    target,
                    reservation,
                    sender,
                    rtp: _,
                },
            route,
        } = setup;
        let active = allocation.delivers(self.route_graph.intent(&target.subscription_key()));
        let declared_active = reservation.declared_activity().is_active();
        if !self
            .route_graph
            .commit(reservation, route.clone(), allocation)
        {
            return Err(route);
        }
        self.invalidate_video_allocation();
        Ok(CommittedConsumerSetup {
            target,
            route,
            sender,
            transport_activity_update: (active != declared_active).then_some(active),
        })
    }

    /// Returns `None` unless the route realization remains absent.
    pub(super) fn reserve_consumer_setup(
        &mut self,
        target: ConsumerSetupTarget,
        allocation: RouteAllocation,
        sender: OutboundSender,
        rtp: RouterRtpParameters,
    ) -> Option<PendingConsumerSetup> {
        let reservation = self.route_graph.reserve_consumer_setup(
            target.subscription_key(),
            target.source_id,
            allocation,
        )?;
        self.upload_demand.mark_stale();
        Some(PendingConsumerSetup {
            target,
            reservation,
            sender,
            rtp,
        })
    }

    pub(super) fn release_consumer_setup(&mut self, setup: &PendingConsumerSetup) {
        self.route_graph.release_consumer_setup(&setup.reservation);
        self.upload_demand.mark_stale();
    }

    /// Merges sparse intent before projecting activity to an attached route.
    ///
    /// Empty updates have no effect. Intent survives absent publications and
    /// unready receivers. Returns no activity work for layout-only updates,
    /// missing sources, changed attachments or displaced consumer connections.
    pub(in crate::engine::room) fn apply_subscription_intent(
        &mut self,
        key: &SubscriptionKey,
        connection_id: ConnectionId,
        intent: SourceSubscriptionIntent,
        receiver_deafened: bool,
        publisher_present: bool,
    ) -> ConsumerActivityCommit {
        let mut commit = ConsumerActivityCommit {
            update: None,
            evictions: 0,
        };
        if intent.is_empty() {
            return commit;
        }
        let was_active = self.route_graph.intent(key).is_active();
        commit.evictions = self
            .route_graph
            .merge_intent(key, intent, publisher_present);
        self.invalidate_video_allocation();
        let Some(active) = intent.active() else {
            return commit;
        };
        if active != was_active {
            self.upload_demand.mark_stale();
        }
        let Some(source) = self
            .sources
            .id_for_owner_stream(&key.publisher, &key.stream)
            .and_then(|source_id| self.sources.source(source_id))
        else {
            return commit;
        };
        let Some(allocation) = self.route_graph.attached_allocation_mut(
            key,
            source.descriptor.source_id(),
            connection_id,
        ) else {
            return commit;
        };
        // Deafening pauses audio delivery without replacing explicit receiver intent.
        if active && receiver_deafened && source.descriptor.media_kind() == MediaKind::Audio {
            allocation.pause_for_deaf_receiver();
        }
        commit.update = self
            .committed_consumer_route_for_key(key)
            .filter(|route| route.route.consumer_session_key().connection_id() == connection_id)
            .map(|route| ReceiverRouteActivity::new(route.target(), route.delivery_active()));
        commit
    }
}
