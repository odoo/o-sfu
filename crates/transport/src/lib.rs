//! Media transport and RTC workers below `o-sfu-core`.
//!
//! This crate contains the service surface that room, server and `SfuCore`
//! code use when media work must happen outside the pure router. Callers ask
//! the media transport to create SDP offers, apply answers, publish or consume
//! media, close sessions, read diagnostics snapshots and subscribe to
//! source-policy wakeups.
//!
//! The boundary exposes the opaque [`MediaTransport`] handle, narrow
//! construction inputs for the server runtime and transport operations that let
//! higher layers express intent without knowing about RTC workers, Str0m state,
//! UDP sockets or cross-worker relays.
//!
//! Code outside this crate should depend on [`MediaTransport`]. Code inside
//! it, especially the RTC workers, may deal with worker-local state machines
//! and packet-loop details. Keeping that split explicit prevents room and
//! signaling code from growing knowledge of the concrete WebRTC
//! implementation.
//!
//! The crate holds no room policy. `o-sfu-core` owns membership, publication
//! transactions and receiver media selection, then applies its decisions
//! through [`MediaTransport`]. This crate never depends on `o-sfu-core`.
//! [`obligation`] and [`sync`] hold the lifecycle guard and lock helpers both
//! crates use. [`packet_sink_registry`] maps rooms to sinks that receive
//! forwarded media outside the workers, such as recording.
//!
//! # RTC workers
//!
//! Each `RtcWorker` drives its sessions through one shared UDP socket and
//! bounded mailboxes. `control` dispatches SDP offer and answer commands to
//! `negotiator` and calls it for media SDP staging. `control` and
//! `packet_loop` share `recovery`:
//!
//! ```text
//! worker
//!   +-- commands ------> control ------+--> negotiator (SDP offers, answers, codecs)
//!   |                                  +--> recovery
//!   `-- media packets -> packet_loop --+
//!                            |
//!                            `--> consumer_egress
//! ```
//!
//! `state::PacketLoopState` holds the sessions, media identity, routes and
//! scheduling indexes used by these operations. Its lifecycle methods keep
//! dependent indexes and stream retirement together. `state::RtcSnapshotState`
//! exposes observations without granting access to that mutable state.
//!
//! `negotiator` owns each session's SDP offers, answers, media staging and
//! codec capabilities. `codec` keeps RTP packet inspection, descriptor
//! projection and rewrite. `worker::loop_driver` governs turn ordering.
//! `consumer_egress` provides receiver RTP writes. `egress` dispatches encoded
//! transmits to network adapters after the worker releases mutable RTC state.
//! Packet processing and recovery do not call command handlers.
//!
//! # Stream listeners
//!
//! `tcp_acceptor` (RTC over TCP) and `turn_acceptor` serve clients that UDP cannot reach,
//! each on its own thread. They share `connection`, which accepts streams and finds the
//! worker of a client from the ufrag of its first binding request:
//!
//! ```text
//! client <-- framed stream --> connection -- packets --> packet_loop ingress queue
//!                                  ^------- outbox <------- egress
//! ```
//!
//! Framing stays in the connection: workers only handle bare packets and one outbox per
//! stream. The TURN listener relays to no one but the SFU, so the relayed address it gives
//! a client is invented. Workers see an ordinary UDP peer at that address.
//!
//! `commands` defines shared mailbox contracts and `bootstrap` initializes
//! sockets and sessions.

#![doc(html_root_url = "https://odoo.github.io/o-sfu/")]

#[cfg(feature = "internal-benchmarks")]
#[path = "TESTS/benchmark_support/mod.rs"]
pub mod benchmark_support;
mod bootstrap;
mod build;
mod codec;
mod commands;
mod config;
mod connection;
mod consumer_egress;
mod control;
mod egress;
#[cfg(any(test, fuzzing))]
#[path = "TESTS/fuzz_support.rs"]
pub mod fuzz_support;
#[cfg(all(not(kani), any(doc, specs)))]
#[doc(hidden)]
#[path = "PROOFS/kani_stub.rs"]
mod kani_stub;
mod negotiator;
pub mod obligation;
mod options;
mod packet_loop;
pub mod packet_sink_registry;
mod policy_invalidation;
mod recovery;
mod route_control;
mod state;
pub mod sync;
mod tcp_acceptor;
mod teardown;
#[cfg(any(test, feature = "test-support"))]
#[path = "TESTS/test_support/mod.rs"]
pub mod test_support;
mod turn_acceptor;
mod turn_allocation;
mod types;
mod worker;
mod workers;

use std::{ptr, sync::Arc, time::Duration};

pub use build::MediaTransportBuildError;
pub(crate) use commands::{
    ParsedSessionAnswer, RtcSessionOffer, RtcWorkerCommand, RtcWorkerResponse,
    WorkerMediaControlBatch,
};
pub use config::{MediaTransportConfig, MediaTransportDeps};
pub(crate) use negotiator::RtpProfile;
pub(crate) use o_sfu_model::Bitrate;
pub(crate) use o_sfu_router::{ConnectionId, MediaWorkerId};
use o_sfu_router::{
    MediaKind,
    rtp::{MediaCapabilities, MediaStream as RouterRtpParameters},
};
use o_sfu_telemetry::metrics::RuntimeMetrics;
pub use options::{
    AudioCodecPreference, CodecPreferences, MediaCodecFlags, RtcPortRange, RtcPortRangeError,
    RtcTcpConfig, RtcTcpDeadlines, RtcTurnConfig, RtcTurnDeadlines, RtcUdpIoBackend,
    SessionBitrateLimits, VideoBitrateLimits, VideoCodecPreference,
};
pub use policy_invalidation::{SourcePolicySignal, SourcePolicyUpdateSubscription};
pub(crate) use route_control::{
    ConsumerFollowUp, ConsumerRouteControlFailure, ProducerRouteControl,
};
pub use route_control::{ConsumerRouteControl, ConsumerRouteControlOutcome, MediaControlPlan};
pub use teardown::{TransportTeardown, TransportTeardownAction};
use tracing::warn;
pub(crate) use types::transport_health_state;
pub use types::{
    ActiveSpeakerActivityReason, ActiveSpeakerActivityState, ActiveSpeakerSource,
    ActiveSpeakerSourceDiagnostic, AppliedProducer, AppliedSessionAnswer, ConsumerActivity,
    ProducerActivity, ReceiverBandwidthSnapshot, ReceiverBweTargetUpdate, RoomInstanceId,
    SessionOffer, SessionUploadEncoding, SessionUploadSlot, SourceActivityRevision,
    SourceActivityUpdate, SourcePacketGate, SourceSyncPolicy, TransportAdapterError,
    TransportBitrateSnapshot, TransportConsumerRoute, TransportHealthSnapshot, TransportMediaId,
    TransportQualitySample, TransportQualitySnapshot, TransportResult, TransportRidActivity,
    TransportSessionHealth, TransportSessionKey, TransportSourceActivity,
    TransportSourceDiagnosticsSnapshot, TransportSourceKey, TransportWorkerPressureSnapshot,
};
pub(crate) use worker::{RtcWorker, WorkerAssignment};

pub(crate) use self::state::{route_control::PacketLayerGate, ufrag_worker_map::UfragWorkerMap};
pub use self::workers::WorkerPlacementState;
use self::{connection::ConnectionListener, packet_sink_registry::RoomPacketSinkRegistry};

/// Session settings one RTC worker applies, derived from
/// [`MediaTransportConfig`] and worker assignment.
#[derive(Clone, Debug)]
struct RtcWorkerConfig {
    /// Session ingress and egress bitrate ceilings.
    bitrate_limits: SessionBitrateLimits,
    /// Video bitrate policy for negotiated offers.
    video_bitrate_limits: VideoBitrateLimits,
    /// Codec profile shared across workers.
    profile: Arc<RtpProfile>,
    /// str0m stats interval for quality samples. `None` disables sampling.
    /// Construction maps a zero interval to `None`.
    media_quality_interval: Option<Duration>,
    /// First transport media id for this worker. Worker bases differ by
    /// `MEDIA_ID_STRIDE`, so ids remain unique across workers.
    media_id_base: u64,
    /// Adds a passive TCP candidate at the announced address to each session.
    rtc_tcp_config: Option<RtcTcpConfig>,
}

/// Opaque runtime media transport handle.
///
/// [`MediaTransport`] is the handle server code and `SfuCore`
/// should hold.
/// It hides the production RTC worker topology. Callers express intent through
/// inherent methods and must not branch on concrete worker internals.
///
/// The handle also centralizes warning logs for failed transport effects. Inner
/// backends return typed errors, while this boundary adds stable diagnostic
/// context such as session keys, media ids and SDP lengths.
#[derive(Debug, Clone)]
pub struct MediaTransport {
    /// RTC workers indexed by [`MediaWorkerId`], with disjoint RTC port range
    /// slices.
    /// A [`TransportSessionKey`] names the worker that owns its session.
    /// [`Self::shutdown`] stops workers for all clones.
    workers: Arc<[RtcWorker]>,
    /// Codec profile compiled once from configured codecs, shared with all
    /// workers.
    profile: Arc<RtpProfile>,
    /// Counts terminal teardown failures. Workers record their own metrics.
    metrics: Arc<RuntimeMetrics>,
    /// Coalesces worker observations, packet sink changes and policy
    /// deadlines into room wakeups.
    /// [`Self::source_policy_subscription`] returns the single drain of this
    /// signal.
    source_policy_signal: SourcePolicySignal,
    /// Room packet sinks, shared with workers delivering source RTP to these
    /// sinks.
    /// Registering or removing a sink wakes the source policy turn of its room.
    packet_sinks: Arc<RoomPacketSinkRegistry>,
    /// Keeps the configured connection listeners running while any clone lives.
    _connection_listeners: Arc<[ConnectionListener]>,
}

/// Transport command identifier for failure warnings. Variants map one to one
/// to [`MediaTransport`] methods sending commands.
#[derive(Debug, Clone, Copy)]
enum TransportCommandOp {
    /// [`MediaTransport::create_initial_session_offer`]
    CreateInitialSessionOffer,
    /// [`MediaTransport::create_session_renegotiation_offer`]
    CreateSessionRenegotiationOffer,
    /// [`MediaTransport::apply_session_answer`]
    ApplySessionAnswer,
    /// [`MediaTransport::publish_media`]
    PublishMedia,
    /// [`MediaTransport::consume_media`]
    ConsumeMedia,
}

fn warn_session_command_failed(
    session_key: &TransportSessionKey,
    op: TransportCommandOp,
    error: TransportAdapterError,
) {
    warn!(
        ?session_key,
        ?op,
        ?error,
        "media transport worker command failed"
    );
}

impl MediaTransport {
    /// Cancels every RTC worker without waiting for termination.
    pub fn cancel(&self) {
        for worker in self.workers.iter() {
            worker.cancel();
        }
    }

    /// Cancels every RTC worker and waits for its thread to terminate.
    pub async fn shutdown(&self) {
        self.cancel();
        for worker in self.workers.iter() {
            worker.wait_for_shutdown().await;
        }
    }

    /// returns the router capability snapshot compiled from the RTC wire profile
    #[must_use]
    pub fn router_rtp_capabilities(&self) -> MediaCapabilities {
        self.profile.router_capabilities()
    }

    async fn request_session_command<T>(
        &self,
        session_key: &TransportSessionKey,
        build: impl FnOnce(RtcWorkerResponse<T>) -> RtcWorkerCommand,
        log_error: impl FnOnce(TransportAdapterError),
    ) -> Result<T, TransportAdapterError> {
        let result = match self.require_worker_for_user(session_key) {
            Ok(worker) => worker.request_worker(build).await,
            Err(error) => Err(error),
        };
        if let Err(error) = &result {
            log_error(*error);
        }
        result
    }

    /// Creates the first SDP offer for a transport session.
    ///
    /// The session must already be assigned to a transport worker by its
    /// [`TransportSessionKey`]. The returned offer is transport state that
    /// callers should send to the browser unchanged.
    ///
    /// With `mid_reuse` a consumer of the session takes the MID a removed
    /// consumer left. Without it every consumer gets a MID of its own, for a
    /// client that cannot give a MID to another track.
    ///
    /// # Errors
    ///
    /// Returns [`TransportAdapterError`] when the session cannot be addressed or
    /// the active backend cannot create the offer.
    pub async fn create_initial_session_offer(
        &self,
        room_id: &str,
        session_key: &TransportSessionKey,
        mid_reuse: bool,
    ) -> Result<SessionOffer, TransportAdapterError> {
        let room_id: Arc<str> = Arc::from(room_id);
        self.request_session_command(
            session_key,
            move |response| RtcWorkerCommand::CreateInitialSessionOffer {
                room_id,
                session_key: session_key.clone(),
                mid_reuse,
                response,
            },
            |error| {
                warn_session_command_failed(
                    session_key,
                    TransportCommandOp::CreateInitialSessionOffer,
                    error,
                );
            },
        )
        .await
        .map(RtcSessionOffer::into_session_offer)
    }

    /// Creates the SDP offer for the media changes queued since the last one.
    ///
    /// A session has one offer outstanding. Media published, consumed or
    /// removed while it awaits its answer goes into the next offer. A queued
    /// consumer joins an offer only when `committed_consumers` lists it, so
    /// the caller can name every consumer MID the offer adds.
    ///
    /// # Errors
    ///
    /// Returns [`TransportAdapterError::TransportUnavailable`] when the session
    /// cannot be addressed. Returns [`TransportAdapterError::InvalidInput`]
    /// before the initial answer or while an offer awaits its answer. Returns
    /// [`TransportAdapterError::UnsupportedFeature`] when no queued change
    /// needs an offer.
    pub async fn create_session_renegotiation_offer(
        &self,
        session_key: &TransportSessionKey,
        committed_consumers: Vec<TransportMediaId>,
    ) -> Result<SessionOffer, TransportAdapterError> {
        self.request_session_command(
            session_key,
            |response| RtcWorkerCommand::CreateSessionRenegotiationOffer {
                session_key: session_key.clone(),
                committed_consumers,
                response,
            },
            |error| {
                warn_session_command_failed(
                    session_key,
                    TransportCommandOp::CreateSessionRenegotiationOffer,
                    error,
                );
            },
        )
        .await
        .map(RtcSessionOffer::into_session_offer)
    }

    /// Applies a browser SDP answer to a pending transport offer.
    ///
    /// The answer can reveal transport-derived producer facts such as mapped
    /// RTP parameters. Those facts are returned so room code can commit staged
    /// media using values observed by the transport.
    ///
    /// # Errors
    ///
    /// Returns [`TransportAdapterError::TransportUnavailable`] when the session
    /// or its worker is unavailable, or [`TransportAdapterError::InvalidInput`]
    /// when no offer is pending or answer preflight rejects the input.
    /// Returns [`TransportAdapterError::AnswerApplicationFailed`] when str0m
    /// rejects the answer after consuming the offer token. The caller must close
    /// the session because its transport state cannot be restored for a retry.
    pub async fn apply_session_answer(
        &self,
        session_key: &TransportSessionKey,
        answer_sdp: &str,
    ) -> Result<AppliedSessionAnswer, TransportAdapterError> {
        async {
            let worker = self.require_worker_for_user(session_key)?;
            let answer = ParsedSessionAnswer::parse(answer_sdp)?;
            worker
                .request_worker(|response| RtcWorkerCommand::ApplySessionAnswer {
                    session_key: session_key.clone(),
                    answer,
                    response,
                })
                .await
        }
        .await
        .inspect_err(|error| {
            warn!(
                ?session_key,
                op = ?TransportCommandOp::ApplySessionAnswer,
                answer_len = answer_sdp.len(),
                ?error,
                "media transport failed to apply session answer"
            );
        })
    }

    /// Declares a new producer on a transport session.
    ///
    /// `rtp_parameters` must come from router media state accepted by the core.
    /// The returned [`TransportMediaId`] addresses the backend-local producer
    /// for later route, activity and cleanup operations. On a negotiated
    /// session the producer waits for the next offer, whose upload slot names
    /// its MID.
    ///
    /// # Errors
    ///
    /// Returns [`TransportAdapterError`] when the session cannot be addressed,
    /// the RTP parameters are invalid or the active backend cannot create the
    /// producer.
    pub async fn publish_media(
        &self,
        session_key: &TransportSessionKey,
        media_kind: MediaKind,
        rtp_parameters: &RouterRtpParameters,
    ) -> Result<TransportMediaId, TransportAdapterError> {
        self.request_session_command(
            session_key,
            |response| RtcWorkerCommand::AddRecvMedia {
                session_key: session_key.clone(),
                media_kind: negotiator::to_str0m_media_kind(media_kind),
                rtp_parameters: rtp_parameters.clone(),
                response,
            },
            |error| {
                warn!(
                    ?session_key,
                    op = ?TransportCommandOp::PublishMedia,
                    ?media_kind,
                    mid = rtp_parameters.mid(),
                    ?error,
                    "media transport worker command failed"
                );
            },
        )
        .await
    }

    /// Declares consumer media on a transport session.
    ///
    /// A negotiated session queues the media and names its MID in
    /// [`SessionOffer::consumer_mids`] of the first offer created after the
    /// caller lists the consumer as committed.
    ///
    /// # Errors
    ///
    /// Returns [`TransportAdapterError`] when either session is unavailable,
    /// the source is unknown or the worker cannot create the consumer.
    pub async fn consume_media(
        &self,
        consumer_session_key: &TransportSessionKey,
        media_kind: MediaKind,
        source: &TransportSourceKey,
        sync: SourceSyncPolicy,
        consumer_rtp_parameters: &RouterRtpParameters,
        initial_activity: ConsumerActivity,
    ) -> Result<TransportMediaId, TransportAdapterError> {
        let source_session_key = source.session_key();
        let source_media_id = source.transport_media_id();
        let result = async {
            Self::ensure_same_room(consumer_session_key, source_session_key)?;
            let consumer_worker = self.require_worker_for_user(consumer_session_key)?;
            let source_worker = self.require_worker_for_user(source_session_key)?;
            let remote_source_control = (!ptr::eq(consumer_worker, source_worker))
                .then(|| source_worker.remote_source_control(consumer_worker));
            consumer_worker
                .request_worker(|response| RtcWorkerCommand::AddSendMedia {
                    consumer_key: consumer_session_key.clone(),
                    media_kind: negotiator::to_str0m_media_kind(media_kind),
                    source: source.clone(),
                    sync,
                    remote_source_control,
                    consumer_rtp_parameters: consumer_rtp_parameters.clone(),
                    active: initial_activity.is_active(),
                    response,
                })
                .await
        }
        .await;
        if let Err(error) = &result {
            warn!(
                ?consumer_session_key,
                ?source_session_key,
                ?source_media_id,
                op = ?TransportCommandOp::ConsumeMedia,
                ?media_kind,
                mid = consumer_rtp_parameters.mid(),
                initial_active = initial_activity.is_active(),
                ?error,
                "media transport worker command failed"
            );
        }
        result
    }

    /// Subscribes to source-policy invalidation signals emitted by transport
    /// workers.
    #[must_use]
    pub fn source_policy_subscription(&self) -> SourcePolicyUpdateSubscription {
        self.source_policy_signal.subscribe()
    }
}

#[cfg(test)]
#[expect(non_snake_case, reason = "test modules map to local TESTS directories")]
mod TESTS;
