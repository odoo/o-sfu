//! Current-room registry and lifecycle coordinator.
//!
//! [`RoomManager`] publishes one current room per requester address and
//! issuer, admits WebSocket sessions and runs background room work. Lease
//! admission holds the directory read guard to prove currentness and releases
//! it before room work begins. Empty-room removal waits for every accepted
//! lease to finish.

use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
    future::Future,
    net::IpAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::{
    FutureExt, StreamExt,
    future::try_join_all,
    stream::{self, BoxStream, FuturesUnordered},
};
use o_sfu_model::UserId;
use o_sfu_telemetry::{
    metrics::{RoomGaugeValues, RuntimeMetrics},
    schema::event as telemetry_event,
};
use o_sfu_transport::{
    ActiveSpeakerSource, MediaTransport, TransportAdapterError, TransportSessionKey,
};
use secrecy::SecretSlice;
use tokio::sync::{RwLock, Semaphore};
use tracing::{info, warn};

use super::{
    Room, RoomConfig, RoomJoinError, RoomManagerJoinError, RoomRuntimePolicy,
    RoomUserStatsSnapshot,
    directory::{RoomDirectory, RoomDirectoryEntry, RoomLifecycleLease},
    factory::RoomFactory,
    membership::JoinUserRequest,
};
use crate::{
    ConnectionId, RoomInstanceId,
    engine::{
        director,
        director::SourcePolicyTurn,
        room::{
            directory::{ExpiryReason, RoomRemovalPolicy},
            instance::RoomManagerServeError,
        },
    },
};

#[cfg(any(test, feature = "testing-transport"))]
#[path = "TESTS/test_support.rs"]
mod test_support;

const SOURCE_POLICY_CONCURRENCY: usize = 8;

/// operator-facing room stats assembled from directory and transport snapshots
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeRoomStatsSnapshot {
    /// room publication timestamp in RFC 3339 UTC format
    pub create_date: String,
    /// room uuid returned by `/v1/channel`
    pub uuid: String,
    /// address of the requester that reserved the room
    pub remote_address: IpAddr,
    /// live user, stream and bitrate stats read after the directory snapshot
    pub users_stats: RoomUserStatsSnapshot,
    /// room creation flag exposed by `/v1/stats`
    pub web_rtc_enabled: bool,
}

/// committed admission result returned after join-side effects run
#[derive(Debug, Clone)]
pub struct RoomUserAdmission {
    /// current room that accepted the session
    pub room: Arc<Room>,
    /// room-local connection id assigned to the admitted user
    pub connection_id: ConnectionId,
    /// transport key used by [`crate::prelude::SfuCore`] to build
    /// [`crate::prelude::MediaSession`]
    pub transport_session_key: TransportSessionKey,
}

/// current room directory row used by diagnostics views
#[derive(Debug, Clone)]
pub struct RuntimeRoomDirectorySnapshot {
    /// current room for this directory row
    pub room: Arc<Room>,
    /// room publication timestamp in RFC 3339 UTC format
    pub create_date: String,
    /// address of the requester that reserved the room
    pub remote_address: IpAddr,
}

fn retrieve_room_reservation(
    directory: &RoomDirectory,
    issuer: &str,
    key: &SecretSlice<u8>,
    config: &RoomConfig,
    remote_address: IpAddr,
) -> Result<Option<Arc<Room>>, RoomManagerServeError> {
    let Some(entry) = directory.entry_by_reservation(remote_address, issuer) else {
        return Ok(None);
    };
    if !entry.room.matches_reservation(key, config) {
        warn!(
            event = telemetry_event::ROOM_RESERVATION_CONFLICT,
            room_id = entry.room.uuid(),
            issuer,
            config = ?config,
            "conflicting reservation request"
        );
        return Err(RoomManagerServeError::ConflictingReservation);
    }
    entry.lifecycle.renew_reservation();
    Ok(Some(Arc::clone(&entry.room)))
}

/// Coordinates current room admission and lifecycle.
#[derive(Debug)]
pub struct RoomManager {
    /// Current rooms by requester address and issuer, with room lifecycles.
    directory: RwLock<RoomDirectory>,
    /// Builds rooms and allocates room instance and router ids.
    factory: RoomFactory,
    /// Shared transport. Source policy turns read worker active-speaker
    /// snapshots and schedule retries through this transport.
    media_transport: MediaTransport,
    /// Reservation lifetime before the first join. Matching channel requests
    /// renew the reservation.
    reservation_ttl: Duration,
    /// Delay before removal of an empty current room. Zero removes empty rooms
    /// immediately.
    departure_grace: Duration,
    /// Caps concurrent source policy turns across rooms at
    /// `SOURCE_POLICY_CONCURRENCY`.
    policy_permits: Semaphore,
}

fn room_active_speaker_sources(
    snapshots: &[Arc<Vec<ActiveSpeakerSource>>],
    source_ids: &[u64],
) -> Vec<ActiveSpeakerSource> {
    let mut by_media = BTreeMap::<u64, ActiveSpeakerSource>::new();
    for &media_id in source_ids {
        for snapshot in snapshots {
            let candidate = snapshot
                .binary_search_by_key(&media_id, |source| source.transport_media_id().as_u64())
                .ok()
                .and_then(|index| snapshot.get(index))
                .copied();
            if let Some(candidate) = candidate {
                let candidate_rank = (
                    candidate.observed_at(),
                    candidate.last_audio_level_dbov().unwrap_or(i8::MIN),
                );
                let entry = by_media.entry(media_id).or_insert(candidate);
                let current_rank = (
                    entry.observed_at(),
                    entry.last_audio_level_dbov().unwrap_or(i8::MIN),
                );
                if candidate_rank > current_rank {
                    *entry = candidate;
                }
            }
        }
    }
    let mut sources = by_media.into_values().collect::<Vec<_>>();
    sources.sort_unstable_by_key(|source| {
        (
            Reverse(source.observed_at()),
            source.transport_media_id().as_u64(),
        )
    });
    sources
}

impl RoomManager {
    /// builds a room manager with an empty directory
    ///
    #[must_use]
    pub fn new(
        runtime_policy: RoomRuntimePolicy,
        metrics: Arc<RuntimeMetrics>,
        media_transport: MediaTransport,
        reservation_ttl: Duration,
        departure_grace: Duration,
    ) -> Self {
        let factory = RoomFactory::new(runtime_policy, metrics, media_transport.clone());
        Self {
            directory: RwLock::new(RoomDirectory::default()),
            factory,
            media_transport,
            reservation_ttl,
            departure_grace,
            policy_permits: Semaphore::new(SOURCE_POLICY_CONCURRENCY),
        }
    }

    /// Returns the current room that `remote_address` reserved for `issuer` or
    /// publishes a new reservation.
    ///
    /// Each requester address has its own issuer namespace, and an
    /// IPv4-mapped IPv6 address shares the namespace of its IPv4 form. The
    /// first reservation fixes decoded key bytes and config. The admitting
    /// runtime validates key encoding and strength before this call.
    /// Matching requests return the same room and renew an outstanding
    /// reservation without rearming one retired by a successful join.
    ///
    /// # Errors
    ///
    /// Returns [`RoomManagerServeError::ConflictingReservation`] when the
    /// current room has a different `key` or `config`.
    pub async fn serve_room(
        &self,
        issuer: &str,
        key: SecretSlice<u8>,
        config: &RoomConfig,
        remote_address: IpAddr,
    ) -> Result<Arc<Room>, RoomManagerServeError> {
        let remote_address = remote_address.to_canonical();
        {
            let directory = self.directory.read().await;
            if let Some(room) =
                retrieve_room_reservation(&directory, issuer, &key, config, remote_address)?
            {
                return Ok(room);
            }
        }
        let mut directory = self.directory.write().await;
        if let Some(room) =
            retrieve_room_reservation(&directory, issuer, &key, config, remote_address)?
        {
            return Ok(room);
        }
        let room = self.factory.create(issuer, key, config);
        directory.insert(
            Arc::clone(&room),
            remote_address,
            self.reservation_ttl,
            self.departure_grace,
        );
        drop(directory);
        info!(
            event = telemetry_event::ROOM_CREATED,
            room_id = room.uuid(),
            remote_address = %remote_address,
            web_rtc_enabled = config.web_rtc_enabled,
            "room created"
        );
        Ok(room)
    }

    /// returns the current room for a public room uuid
    pub async fn get_by_uuid(&self, uuid: &str) -> Option<Arc<Room>> {
        let directory = self.directory.read().await;
        directory.get_by_uuid(uuid)
    }

    /// builds `/v1/stats` rows from one directory snapshot
    ///
    /// the directory lock is released before transport stats are read, so the
    /// returned rows are best-effort runtime observations rather than a global
    /// transaction across room and media state
    pub async fn stats_snapshots(&self) -> Vec<RuntimeRoomStatsSnapshot> {
        let entries = self.directory_entries().await;
        let mut snapshots = Vec::with_capacity(entries.len());
        for entry in entries {
            snapshots.push(entry_stats_snapshot(entry).await);
        }
        snapshots
    }

    /// returns current directory rows for room diagnostics
    pub async fn directory_snapshots(&self) -> Vec<RuntimeRoomDirectorySnapshot> {
        self.directory_entries()
            .await
            .into_iter()
            .map(|entry| RuntimeRoomDirectorySnapshot {
                room: entry.room,
                create_date: entry.create_date,
                remote_address: entry.remote_address,
            })
            .collect()
    }

    /// Returns counts from rooms in one directory snapshot.
    ///
    /// Room states are read sequentially after the directory lock is released.
    /// Removed rooms may contribute once. New rooms appear on the next call.
    pub async fn room_gauges(&self) -> RoomGaugeValues {
        let rooms = self.directory.read().await.rooms();
        let mut gauges = RoomGaugeValues {
            rooms: rooms.len(),
            ..RoomGaugeValues::default()
        };
        for room in rooms {
            let state = room.state.read().await;
            let media = state.topology.media_counts();
            gauges.users = gauges.users.saturating_add(state.users.len());
            gauges.publications = gauges.publications.saturating_add(media.publications);
            gauges.subscriptions = gauges.subscriptions.saturating_add(media.subscriptions);
            gauges.recording_rooms = gauges
                .recording_rooms
                .saturating_add(usize::from(state.recording_state().recording == Some(true)));
        }
        gauges
    }

    /// returns one current directory row for room diagnostics
    pub async fn directory_snapshot(&self, room_id: &str) -> Option<RuntimeRoomDirectorySnapshot> {
        let entry = self.entry(room_id).await?;
        Some(RuntimeRoomDirectorySnapshot {
            room: entry.room,
            create_date: entry.create_date,
            remote_address: entry.remote_address,
        })
    }

    /// Recalculates packet selection for the requested current rooms.
    pub async fn sync_source_packet_selection_policies_for_runtime_ids(
        &self,
        room_instance_ids: &BTreeSet<RoomInstanceId>,
    ) {
        self.source_policy_turns(room_instance_ids)
            .await
            .for_each(|_| async {})
            .await;
    }

    /// Yields each requested room after its ordered policy turn completes.
    ///
    /// Worker reads are shared within the batch. Upload demand advances before
    /// them. Missing rooms also complete. Failed observations schedule a retry,
    /// no later than the next upload stop, before completing their room.
    /// Dropping the stream cancels pending turns, including accepted effects.
    pub async fn source_policy_turns(
        &self,
        room_instance_ids: &BTreeSet<RoomInstanceId>,
    ) -> BoxStream<'_, RoomInstanceId> {
        let media_transport = &self.media_transport;
        let rooms = self
            .directory_entries_for_instance_ids(room_instance_ids)
            .await;
        let mut absent = room_instance_ids.clone();
        let mut jobs = Vec::with_capacity(rooms.len());
        let mut needed_workers = BTreeSet::new();
        for room in rooms {
            absent.remove(&room.instance_id());
            let worker_indices = director::policy_worker_indices(&room).await;
            needed_workers.extend(worker_indices.iter().copied());
            jobs.push((room, worker_indices));
        }
        // Shared futures send one read per worker while each room waits only for
        // the workers that own its published sources.
        let observations = needed_workers
            .into_iter()
            .map(|worker_index| {
                let future = async move {
                    let mut sources = media_transport
                        .active_speaker_source_snapshot_for_worker(worker_index)
                        .await?;
                    sources.sort_unstable_by_key(|source| {
                        (
                            source.transport_media_id().as_u64(),
                            Reverse(source.observed_at()),
                            Reverse(source.last_audio_level_dbov().unwrap_or(i8::MIN)),
                        )
                    });
                    sources.dedup_by_key(|source| source.transport_media_id());
                    Ok::<_, TransportAdapterError>(Arc::new(sources))
                }
                .boxed()
                .shared();
                (worker_index, future)
            })
            .collect::<BTreeMap<_, _>>();
        let turns = jobs
            .into_iter()
            .map(|(room, worker_indices)| {
                let worker_reads = worker_indices
                    .iter()
                    .map(|worker_index| observations.get(worker_index).cloned())
                    .collect::<Option<Vec<_>>>();
                async move {
                    let room_id = room.instance_id();
                    // Upload demand reads no worker observation. A slow worker
                    // must not hold back its stops and resumes.
                    let upload_stop = room
                        .lock_source_policy()
                        .await
                        .update_upload_demand(Instant::now())
                        .await;
                    let Some(worker_reads) = worker_reads else {
                        media_transport.schedule_source_policy_retry(room_id, upload_stop);
                        return room_id;
                    };
                    let Ok(snapshots) = try_join_all(worker_reads).await else {
                        media_transport.schedule_source_policy_retry(room_id, upload_stop);
                        return room_id;
                    };
                    let guard = room.lock_source_policy().await;
                    let Ok(_permit) = self.policy_permits.acquire().await else {
                        return room_id;
                    };
                    if director::policy_worker_indices(&room).await != worker_indices {
                        media_transport.schedule_source_policy_retry(room_id, upload_stop);
                        return room_id;
                    }
                    let source_ids = {
                        let state = room.state.read().await;
                        state
                            .topology
                            .sources()
                            .iter()
                            .map(|source| source.transport.transport_media_id().as_u64())
                            .collect::<Vec<_>>()
                    };
                    let sources = room_active_speaker_sources(&snapshots, &source_ids);
                    SourcePolicyTurn::packet_selection()
                        .execute_guarded(&guard, Some(&sources))
                        .await;
                    room_id
                }
            })
            .collect::<FuturesUnordered<_>>();
        stream::iter(absent).chain(turns).boxed()
    }

    /// Admits one WebSocket connection into a current room.
    ///
    /// Returns after join-side room effects complete.
    ///
    /// # Errors
    ///
    /// Returns [`RoomManagerJoinError::MissingRoom`] when `room_id` is not
    /// current. Returns [`RoomManagerJoinError::RoomFull`] when a new user
    /// exceeds room capacity. Returns [`RoomManagerJoinError::NoUsableWorker`]
    /// when no worker can accept placement and [`RoomManagerJoinError::RouterState`]
    /// when router placement cannot commit.
    pub async fn join_user(
        &self,
        room_id: &str,
        request: JoinUserRequest,
    ) -> Result<RoomUserAdmission, RoomManagerJoinError> {
        let mutation = self
            .begin_current_room_mutation(room_id)
            .await
            .ok_or(RoomManagerJoinError::MissingRoom)?;
        let room = Arc::clone(&mutation.room);

        let join_commit = match room
            .commit_join(request, || self.factory.allocate_spillover_router())
            .await
        {
            Ok(commit) => commit,
            Err(err) => {
                self.finish_session_mutation(room_id, mutation, None).await;
                return Err(match err {
                    RoomJoinError::RoomFull => RoomManagerJoinError::RoomFull,
                    RoomJoinError::RouterState => RoomManagerJoinError::RouterState,
                    RoomJoinError::NoUsableWorker => RoomManagerJoinError::NoUsableWorker,
                });
            }
        };
        // Retire the reservation only after membership commits. Failed admission
        // must leave its deadline intact for the reaper.
        mutation.lease.clear_expiration();
        let transport_session_key = room.finalize_admission(join_commit).await;

        self.finish_session_mutation(room_id, mutation, None).await;
        Ok(RoomUserAdmission {
            room,
            connection_id: transport_session_key.connection_id(),
            transport_session_key,
        })
    }

    /// closes one room connection and then re-checks empty-room removal
    ///
    /// returns `false` when the room is missing or the connection was not
    /// removed by this call. the empty current room can still be removed after
    /// stale or already-completed teardown
    pub async fn close_session(
        &self,
        room_id: &str,
        user_id: &UserId,
        connection_id: ConnectionId,
    ) -> bool {
        let Some(did_remove_active_session) = self
            .run_current_room_mutation(
                room_id,
                |room| async move { room.remove_user(user_id, connection_id).await },
                Some(RoomRemovalPolicy::AfterGrace),
            )
            .await
        else {
            return false;
        };
        did_remove_active_session
    }

    /// disconnects selected users from a current room and removes it if empty
    ///
    /// missing rooms are ignored because the caller's disconnect intent is
    /// already satisfied
    pub async fn disconnect_users(&self, room_id: &str, user_ids: &[UserId]) {
        let result = self
            .run_current_room_mutation(
                room_id,
                |room| async move { room.disconnect_users(user_ids).await },
                Some(RoomRemovalPolicy::Immediately),
            )
            .await;
        let (disconnected_session_count, outcome) =
            result.map_or((0, "room_missing"), |count| (count, "success"));
        info!(
            event = telemetry_event::USERS_BULK_DISCONNECTED,
            disconnected_session_count,
            outcome,
            requested_user_count = user_ids.len(),
            room_id,
            "bulk disconnect handled"
        );
    }

    /// Claims and removes expired reservations with no active room mutations.
    ///
    /// Also completes removals after cancelled calls. Requests require membership
    /// checks before removing empty rooms or starting departure grace.
    ///
    /// Cancellation is safe. Later calls process remaining rooms.
    pub async fn check_expired_room_reservations(&self) {
        let entries = self.directory_entries().await;
        for entry in &entries {
            if entry.lifecycle.has_unsettled_removal() {
                let state = entry.room.state.read().await;
                // Release this lease without awaiting. Cancellation would report
                // unfinished work. Claimed rooms are removed below.
                if let Some(lease) = entry.lifecycle.begin() {
                    let _claimed = lease.finish(None, state.users.is_empty());
                }
            }
        }
        let mut directory = self.directory.write().await;
        for entry in entries {
            if let Some(expiry_reason) = entry.lifecycle.claim_expired_room()
                && directory.remove_if_current(entry.room.uuid(), &entry.room)
            {
                match expiry_reason {
                    ExpiryReason::ReservationLapsed => {
                        info!(
                            event = telemetry_event::ROOM_RESERVATION_EXPIRED,
                            room_id = entry.room.uuid(),
                            "room reservation expired"
                        );
                    }
                    ExpiryReason::GraceElapsed | ExpiryReason::AlreadyClosing => {
                        info!(
                            event = telemetry_event::ROOM_DESTROYED,
                            room_id = entry.room.uuid(),
                            "room destroyed"
                        );
                    }
                }
            }
        }
        drop(directory);
    }

    async fn run_current_room_mutation<T, F, Fut>(
        &self,
        room_id: &str,
        action: F,
        on_empty: Option<RoomRemovalPolicy>,
    ) -> Option<T>
    where
        F: FnOnce(Arc<Room>) -> Fut,
        Fut: Future<Output = T>,
    {
        let mutation = self.begin_current_room_mutation(room_id).await?;
        let output = action(Arc::clone(&mutation.room)).await;
        self.finish_session_mutation(room_id, mutation, on_empty)
            .await;
        Some(output)
    }

    async fn finish_session_mutation(
        &self,
        room_id: &str,
        mutation: CurrentRoomMutation,
        on_empty: Option<RoomRemovalPolicy>,
    ) {
        let CurrentRoomMutation { room, lease } = mutation;
        // Read emptiness after this mutation. A later accepted mutation can
        // supply the final removal proof. Dropping the final lease supplies no
        // proof and defers removal to expiry checks. Retain this read guard until
        // release to prevent joins from committing in between. Stale `true` values
        // could close occupied rooms or arm their grace.
        let claimed_removal = {
            let state = room.state.read().await;
            lease.finish(on_empty, state.users.is_empty())
        };
        if claimed_removal
            && self
                .directory
                .write()
                .await
                .remove_if_current(room_id, &room)
        {
            info!(
                event = telemetry_event::ROOM_DESTROYED,
                room_id, "room destroyed"
            );
        }
    }

    /// Accepts work while the directory read guard proves the row is current.
    ///
    /// The returned lease protects subsequent room work without retaining the
    /// directory guard.
    async fn begin_current_room_mutation(&self, room_id: &str) -> Option<CurrentRoomMutation> {
        let directory = self.directory.read().await;
        let entry = directory.entry(room_id)?;
        let lease = entry.lifecycle.begin()?;
        let room = Arc::clone(&entry.room);
        drop(directory);
        Some(CurrentRoomMutation { room, lease })
    }

    async fn entry(&self, room_id: &str) -> Option<RoomDirectoryEntry> {
        let directory = self.directory.read().await;
        directory.entry(room_id).cloned()
    }

    async fn directory_entries(&self) -> Vec<RoomDirectoryEntry> {
        let directory = self.directory.read().await;
        directory.entries()
    }

    async fn directory_entries_for_instance_ids(
        &self,
        room_instance_ids: &BTreeSet<RoomInstanceId>,
    ) -> Vec<Arc<Room>> {
        let directory = self.directory.read().await;
        room_instance_ids
            .iter()
            .filter_map(|room_instance_id| directory.get_by_instance_id(*room_instance_id))
            .collect()
    }
}

async fn entry_stats_snapshot(entry: RoomDirectoryEntry) -> RuntimeRoomStatsSnapshot {
    let room = entry.room;
    let users_stats = room.session_stats_snapshot().await;
    RuntimeRoomStatsSnapshot {
        create_date: entry.create_date,
        uuid: room.uuid().to_owned(),
        remote_address: entry.remote_address,
        users_stats,
        web_rtc_enabled: room.web_rtc_enabled(),
    }
}

/// lease plus room pointer accepted from the current directory row
///
/// [`RoomManager::finish_session_mutation`] applies empty-room removal.
/// Cancellation releases admission and delegates removal to
/// [`RoomManager::check_expired_room_reservations`].
#[derive(Debug)]
struct CurrentRoomMutation {
    room: Arc<Room>,
    lease: RoomLifecycleLease,
}
