use std::sync::Arc;

#[cfg(test)]
use o_sfu_router::rtp::MediaStream as RouterRtpParameters;
#[cfg(test)]
use str0m::media::MediaKind;

#[cfg(feature = "internal-benchmarks")]
pub(crate) use self::turn::BenchmarkTurnInput;
#[cfg(test)]
use super::super::{commands::ParsedSessionAnswer, negotiation::QueuedChange};
use super::{
    super::commands::{RtcSessionOffer, RtcWorkerCommand},
    RtcWorker,
};
#[cfg(test)]
use crate::{AppliedSessionAnswer, SourceSyncPolicy, TransportMediaId, TransportSourceKey};
use crate::{SessionOffer, TransportAdapterError, TransportSessionKey};

/// Benchmark entry points into one packet-loop turn.
#[cfg(feature = "internal-benchmarks")]
mod turn {
    use std::{
        mem::take,
        sync::{Arc, Mutex},
        time::Instant,
    };

    use tokio::sync::mpsc;

    use super::super::{
        super::{
            packet_loop::forwarded_packet::ForwardedPacket,
            recovery::PendingKeyframeRequest,
            state::{PacketLoopState, RtcSnapshotState, bitrate::BitrateRegistry},
        },
        PacketLoopConfig,
        loop_driver::PacketLoopTurn,
        session_drain::Str0mCalls,
    };
    use crate::TransportSessionKey;

    /// Synthetic ingress and feedback that one benchmark turn stages.
    pub(crate) struct BenchmarkTurnInput {
        pub packets: Vec<ForwardedPacket>,
        pub keyframe_requests: Vec<(TransportSessionKey, PendingKeyframeRequest)>,
        pub now: Instant,
    }

    impl<C: Str0mCalls> PacketLoopTurn<C> {
        /// Stages `input` and runs the production turn phases, as
        /// [`PacketLoopTurn::pump`] does after socket ingress.
        ///
        /// Scenario benchmarks drive the real phase order instead of
        /// reimplementing it. Staged packets and keyframe requests stand in for
        /// the ingress and consumer feedback a socket-free fixture cannot
        /// produce. They enter the batch that the relay mailbox and
        /// ready-session drain feed.
        pub fn pump_for_benchmark(
            &mut self,
            state: &mut PacketLoopState,
            bitrate_registry: &Arc<Mutex<BitrateRegistry>>,
            snapshot_state: &Arc<Mutex<RtcSnapshotState>>,
            config: &PacketLoopConfig,
            relay_rx: &mut mpsc::Receiver<ForwardedPacket>,
            input: BenchmarkTurnInput,
        ) {
            self.buffers.clear();
            self.buffers.pending_packets.extend(input.packets);
            self.buffers
                .pending_keyframe_requests
                .extend(input.keyframe_requests);
            let _ = self.pump_core(
                state,
                bitrate_registry,
                snapshot_state,
                config,
                relay_rx,
                input.now,
            );
        }

        /// Returns the packets the last benchmark turn staged and observed, for
        /// the fixture to recycle into its packet slots.
        pub fn take_packets_for_benchmark(&mut self) -> Vec<ForwardedPacket> {
            take(&mut self.buffers.pending_packets)
        }

        /// Reports and clears the forwarding destinations planned since the last
        /// read.
        ///
        /// Scenario benchmarks use the count against dead-code elimination. A
        /// turn plans and flushes one packet at a time and clears the plan in
        /// between, so the forwarder accumulates the count during the turn.
        pub fn take_planned_forwards_for_benchmark(&mut self) -> usize {
            self.forwarder.take_planned_forwards_for_benchmark()
        }
    }
}

impl RtcWorker {
    pub async fn create_initial_session_offer(
        &self,
        room_id: &str,
        session_key: &TransportSessionKey,
    ) -> Result<SessionOffer, TransportAdapterError> {
        let room_id: Arc<str> = Arc::from(room_id);
        self.request_worker(
            move |response| RtcWorkerCommand::CreateInitialSessionOffer {
                room_id,
                session_key: session_key.clone(),
                mid_reuse: true,
                response,
            },
        )
        .await
        .map(RtcSessionOffer::into_session_offer)
    }

    /// Offers every queued change. Worker tests have no room, so each queued
    /// consumer counts as committed.
    #[cfg(test)]
    pub async fn create_session_renegotiation_offer(
        &self,
        session_key: &TransportSessionKey,
    ) -> Result<SessionOffer, TransportAdapterError> {
        let queued_session = session_key.clone();
        let committed_consumers = self
            .read_debug_worker(move |state, _context| {
                state
                    .users
                    .get(&queued_session)
                    .map_or_else(Vec::new, |session| {
                        session
                            .sdp_negotiation
                            .queue
                            .iter()
                            .filter_map(|change| match change {
                                QueuedChange::AddSend { media, .. } => Some(*media),
                                QueuedChange::AddRecv { .. } | QueuedChange::Remove(_) => None,
                            })
                            .collect()
                    })
            })
            .await
            .map_err(|_unavailable| TransportAdapterError::TransportUnavailable)?;
        self.request_worker(
            |response| RtcWorkerCommand::CreateSessionRenegotiationOffer {
                session_key: session_key.clone(),
                committed_consumers,
                response,
            },
        )
        .await
        .map(RtcSessionOffer::into_session_offer)
    }

    #[cfg(test)]
    pub async fn apply_session_answer(
        &self,
        session_key: &TransportSessionKey,
        answer_sdp: &str,
    ) -> Result<AppliedSessionAnswer, TransportAdapterError> {
        let answer = ParsedSessionAnswer::parse(answer_sdp)?;
        self.request_worker(|response| RtcWorkerCommand::ApplySessionAnswer {
            session_key: session_key.clone(),
            answer,
            response,
        })
        .await
    }
    pub async fn close_session(
        &self,
        session_key: &TransportSessionKey,
    ) -> Result<(), TransportAdapterError> {
        self.request_worker(|response| RtcWorkerCommand::CloseSession {
            session_key: session_key.clone(),
            response,
        })
        .await
    }
    #[cfg(test)]
    pub async fn remove_media(
        &self,
        session_key: &TransportSessionKey,
        transport_media_id: TransportMediaId,
    ) -> Result<(), TransportAdapterError> {
        self.request_worker(|response| RtcWorkerCommand::RemoveMedia {
            session_key: session_key.clone(),
            transport_media_id,
            response,
        })
        .await
    }

    #[cfg(test)]
    pub async fn add_recv_media(
        &self,
        session_key: &TransportSessionKey,
        media_kind: MediaKind,
        rtp_parameters: &RouterRtpParameters,
    ) -> Result<TransportMediaId, TransportAdapterError> {
        self.request_worker(|response| RtcWorkerCommand::AddRecvMedia {
            session_key: session_key.clone(),
            media_kind,
            rtp_parameters: rtp_parameters.clone(),
            response,
        })
        .await
    }

    #[cfg(test)]
    pub async fn add_send_media(
        &self,
        consumer_key: &TransportSessionKey,
        media_kind: MediaKind,
        source: TransportSourceKey,
        consumer_rtp_parameters: &RouterRtpParameters,
        active: bool,
    ) -> Result<TransportMediaId, TransportAdapterError> {
        self.request_worker(|response| RtcWorkerCommand::AddSendMedia {
            consumer_key: consumer_key.clone(),
            media_kind,
            source,
            sync: SourceSyncPolicy::Independent,
            remote_source_control: None,
            consumer_rtp_parameters: consumer_rtp_parameters.clone(),
            active,
            response,
        })
        .await
    }
}
