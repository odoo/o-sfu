//! str0m's Sans-I/O drain boundary for ready RTC sessions.
//!
//! A successful ready-session drain polls [`str0m::Rtc`] until
//! [`Output::Timeout`]. That timeout proves queued output is exhausted and
//! supplies the next host-driven deadline.
//!
//! [`PacketLoopState`] merges dirty marks with due deadlines so the worker does
//! not scan every session. Work that needs socket I/O or worker-wide route state
//! stays in [`PacketLoopBuffers`] until the mutable session borrow ends.

use std::{
    mem::take,
    sync::{Arc, Mutex},
    time::Instant,
};

use o_sfu_telemetry::metrics::{
    RtcDrainFailureStage, RtcOutputBudgetLimit, RuntimeMetrics, WorkerMetrics,
};
use str0m::{Event, Input, Output, Rtc, RtcError};
use tracing::{trace, warn};

use super::{
    super::{
        control::{SessionCloseDisposition, worker_close_session},
        packet_loop::{
            event_observation::{RtcEventContext, log_rtc_event, observe_rtc_event},
            forwarded_packet::ForwardedPacket,
        },
        recovery::PendingKeyframeRequest,
        state::{
            PacketLoopState, RtcSessionState, RtcSnapshotState, bitrate::BitrateRegistry,
            demux::RemoteAddrDemux, media_registry::ProducerStreamBinding, slots::SessionHandle,
        },
    },
    buffers::PacketLoopBuffers,
};
use crate::{SourcePolicySignal, TransportSessionKey, state::demux::RemoteTransportAddr};

// The limits admit hundreds of MTU-sized fragments from one large video
// keyframe while bounding one authenticated peer's work before the next input.
pub const SESSION_DRAIN_MAX_TRANSMITS: usize = 512;
const SESSION_DRAIN_MAX_IMMEDIATE_TIMEOUTS: usize = 8;
const SESSION_DRAIN_MAX_PAYLOAD_BYTES: usize = 384 * 1024;

#[derive(Clone, Copy)]
struct SessionOutputLimits {
    transmits: usize,
    payload_bytes: usize,
}

const SESSION_OUTPUT_LIMITS: SessionOutputLimits = SessionOutputLimits {
    transmits: SESSION_DRAIN_MAX_TRANSMITS,
    payload_bytes: SESSION_DRAIN_MAX_PAYLOAD_BYTES,
};

struct SessionOutputBudget {
    remaining_transmits: usize,
    remaining_payload_bytes: usize,
}

impl SessionOutputBudget {
    const fn new(limits: SessionOutputLimits) -> Self {
        Self {
            remaining_transmits: limits.transmits,
            remaining_payload_bytes: limits.payload_bytes,
        }
    }

    fn try_charge(&mut self, payload_bytes: usize) -> Result<(), RtcOutputBudgetLimit> {
        let packets_exhausted = self.remaining_transmits == 0;
        let payload_bytes_exhausted = payload_bytes > self.remaining_payload_bytes;
        match (packets_exhausted, payload_bytes_exhausted) {
            (true, true) => Err(RtcOutputBudgetLimit::PacketsAndPayloadBytes),
            (true, false) => Err(RtcOutputBudgetLimit::Packets),
            (false, true) => Err(RtcOutputBudgetLimit::PayloadBytes),
            (false, false) => {
                self.remaining_transmits -= 1;
                self.remaining_payload_bytes -= payload_bytes;
                Ok(())
            }
        }
    }
}

enum SessionDrainOutcome {
    Drained(Option<Instant>),
    Exhausted(TransportSessionKey, RtcOutputBudgetLimit),
    Failed(TransportSessionKey, RtcDrainFailureStage, RtcError),
}

/// The str0m calls of a session drain.
///
/// The default methods call str0m directly, which the zero-sized [`DirectStr0m`]
/// keeps for production drains. Test overrides use the session key and drain
/// clock to inject failures and immediate timeouts.
pub trait Str0mCalls {
    /// Polls the next output of `rtc`.
    #[inline]
    fn poll_output(
        &self,
        _session_key: &TransportSessionKey,
        rtc: &mut Rtc,
        _now: Instant,
    ) -> Result<Output, RtcError> {
        rtc.poll_output()
    }

    /// Feeds the due timeout `now` to `rtc`.
    #[inline]
    fn handle_timeout(
        &self,
        _session_key: &TransportSessionKey,
        rtc: &mut Rtc,
        now: Instant,
    ) -> Result<(), RtcError> {
        rtc.handle_input(Input::Timeout(now))
    }
}

/// Calls str0m directly.
#[derive(Clone, Copy, Debug, Default)]
pub struct DirectStr0m;

impl Str0mCalls for DirectStr0m {}

/// Worker services needed to observe output or tear down an exhausted session.
pub struct SessionDrainContext<'a, C> {
    snapshot_state: &'a Arc<Mutex<RtcSnapshotState>>,
    bitrate_registry: &'a Arc<Mutex<BitrateRegistry>>,
    metrics: &'a RuntimeMetrics,
    worker_metrics: &'a WorkerMetrics,
    source_policy_signal: &'a SourcePolicySignal,
    str0m: &'a C,
    output_limits: SessionOutputLimits,
}

impl<'a, C> SessionDrainContext<'a, C> {
    #[must_use]
    pub const fn new(
        snapshot_state: &'a Arc<Mutex<RtcSnapshotState>>,
        bitrate_registry: &'a Arc<Mutex<BitrateRegistry>>,
        metrics: &'a RuntimeMetrics,
        worker_metrics: &'a WorkerMetrics,
        source_policy_signal: &'a SourcePolicySignal,
        str0m: &'a C,
    ) -> Self {
        Self {
            snapshot_state,
            bitrate_registry,
            metrics,
            worker_metrics,
            source_policy_signal,
            str0m,
            output_limits: SESSION_OUTPUT_LIMITS,
        }
    }
}

/// Drains each session selected by a dirty mark or due deadline once.
#[must_use]
pub fn drain_ready_sessions<C: Str0mCalls>(
    state: &mut PacketLoopState,
    context: &SessionDrainContext<'_, C>,
    buffers: &mut PacketLoopBuffers,
    now: Instant,
) -> bool {
    // Resolve every due deadline against one turn clock. Resampling per session
    // would make iteration order and host speed change this turn's work.
    state.collect_ready_sessions(now, &mut buffers.ready_sessions);
    let mut ready_sessions = take(&mut buffers.ready_sessions);
    let mut topology_changed = false;
    for session_handle in ready_sessions.drain(..) {
        let checkpoint = buffers.checkpoint_session_drain();
        let outcome = {
            // The handle carries the slot generation, so a stale ready entry
            // cannot poll a later occupant.
            let Some((session_key, session_state)) =
                state.users.get_key_value_mut_by_handle(session_handle)
            else {
                continue;
            };
            // Keep a successful drain indivisible and on the turn's fixed `now`.
            // Returning before a future `Output::Timeout` would let the next
            // packet-loop mutation overtake queued str0m output.
            drain_single_session(
                session_handle,
                session_key,
                session_state,
                &mut state.remote_addr_demux,
                context,
                buffers,
                now,
            )
        };
        match outcome {
            SessionDrainOutcome::Drained(session_timeout) => {
                if !buffers.pending_sender_feedback.is_empty() {
                    // Discard nonempty feedback even if its session has disappeared.
                    let sender_feedback = buffers.pending_sender_feedback.drain(..);
                    if let Some(session_key) = state.users.key_for_handle(session_handle).cloned() {
                        for (feedback, cname) in sender_feedback {
                            state.record_producer_sender_feedback(&session_key, feedback, cname);
                        }
                    }
                }
                state.update_session_timeout_by_handle(session_handle, session_timeout);
            }
            SessionDrainOutcome::Exhausted(session_key, limit) => {
                // Budget failure aborts one session drain as a unit. No packet,
                // feedback or datagram staged by the offender may survive.
                buffers.rollback_session_drain(&checkpoint);
                context.worker_metrics.output_budget_exhaustions[limit].increment();
                worker_close_session(
                    state,
                    context.bitrate_registry,
                    context.snapshot_state,
                    &session_key,
                    SessionCloseDisposition::TerminalFailure,
                    context.metrics,
                );
                context
                    .worker_metrics
                    .output_budget_session_closes
                    .increment();
                topology_changed = true;
            }
            SessionDrainOutcome::Failed(session_key, failure_stage, error) => {
                // A failed str0m drain can leave partial output in this turn.
                buffers.rollback_session_drain(&checkpoint);
                context.worker_metrics.drain_failures[failure_stage].increment();
                warn!(
                    user_id = ?session_key.user_id(),
                    media_worker_id = session_key.media_worker_id().as_usize(),
                    ?failure_stage,
                    ?error,
                    "retiring RTC session after terminal drain failure"
                );
                worker_close_session(
                    state,
                    context.bitrate_registry,
                    context.snapshot_state,
                    &session_key,
                    SessionCloseDisposition::TerminalFailure,
                    context.metrics,
                );
                topology_changed = true;
            }
        }
    }
    buffers.ready_sessions = ready_sessions;
    topology_changed
}

/// Drains one [`str0m::Rtc`] and stages its output.
///
/// Returns a future or due deadline after full output exhaustion. A budget or RTC
/// failure returns the session identity so the caller can discard staged output
/// and retire that session.
#[expect(
    clippy::too_many_lines,
    reason = "Moving Event by value into a helper raised Callgrind instructions by 3.1% in the former session_drain_128 BWE workload"
)]
fn drain_single_session<C: Str0mCalls>(
    session_handle: SessionHandle,
    session_key: &TransportSessionKey,
    session_state: &mut RtcSessionState,
    demux: &mut RemoteAddrDemux,
    context: &SessionDrainContext<'_, C>,
    buffers: &mut PacketLoopBuffers,
    now: Instant,
) -> SessionDrainOutcome {
    let defer_rtx_expiry = begin_rtx_cache_expiry(session_state, now);
    let mut output_budget = SessionOutputBudget::new(context.output_limits);
    let mut immediate_timeouts = 0;
    loop {
        // The output budget bounds emitted datagrams. str0m may scan a
        // potentially long resend deque before yielding one. Accept that
        // upstream constraint until runtime evidence shows a material stall.
        let output = context
            .str0m
            .poll_output(session_key, &mut session_state.rtc, now);
        match output {
            Ok(Output::Transmit(transmit)) => {
                if let Err(limit) = output_budget.try_charge(transmit.contents.len()) {
                    session_state.clear_ingress_context();
                    return SessionDrainOutcome::Exhausted(session_key.clone(), limit);
                }
                // ICE STUN output can target any candidate. DTLS and media output
                // uses str0m's nominated send address.
                if transmit
                    .contents
                    .first()
                    .is_some_and(|first| matches!(first, 20..=63 | 128..=191))
                {
                    demux.remember_selected_remote_addr(
                        session_key,
                        RemoteTransportAddr::new(transmit.destination, transmit.proto),
                    );
                }
                session_state.note_repairable_transmit(&transmit.contents, now);
                buffers.pending_transmits.push(transmit);
            }
            Ok(Output::Event(Event::RtpPacket(packet))) => {
                let (mid, binding) = {
                    let mut api = session_state.rtc.direct_api();
                    let Some(stream) = api.stream_rx(&packet.header.ssrc) else {
                        // Admission requires the receive stream's MID, RID and SSRC bindings.
                        continue;
                    };
                    let binding = ProducerStreamBinding {
                        rid: stream.rid(),
                        primary: stream.ssrc(),
                        repair: stream.rtx(),
                    };
                    (stream.mid(), binding)
                };
                let was_repair = session_state.take_rtp_repair(packet.header.ssrc);
                if was_repair {
                    context
                        .worker_metrics
                        .record_rtx_from_publisher(packet.payload.len());
                }
                buffers
                    .pending_packets
                    .push(ForwardedPacket::from_rtp_packet(
                        session_handle,
                        packet,
                        was_repair,
                        mid,
                        binding,
                    ));
            }
            Ok(Output::Event(Event::SenderFeedback(feedback))) => {
                // Sharing the general logger outlined its call on ordinary RTC events.
                trace!(
                    user_id = ?session_key.user_id(),
                    media_worker_id = session_key.media_worker_id().as_usize(),
                    ?feedback,
                    "rtc sender feedback"
                );
                let mut api = session_state.rtc.direct_api();
                if let Some(cname) = api
                    .stream_rx(&feedback.sender_info.ssrc)
                    .filter(|stream| stream.ssrc() == feedback.sender_info.ssrc)
                    .and_then(|stream| stream.cname())
                {
                    buffers
                        .pending_sender_feedback
                        .push((feedback, Arc::from(cname)));
                }
            }
            Ok(Output::Event(Event::KeyframeRequest(request))) => {
                // Consumer MID/RID names the receiving leg. Preserve session_key
                // so route state can resolve its current producer after this borrow.
                buffers
                    .pending_keyframe_requests
                    .push((session_key.clone(), PendingKeyframeRequest::new(request)));
                trace!(
                    user_id = ?session_key.user_id(),
                    media_worker_id = session_key.media_worker_id().as_usize(),
                    mid = %request.mid,
                    rid = ?request.rid,
                    kind = ?request.kind,
                    "queued route-level keyframe request from rtc packet-loop event"
                );
            }
            Ok(Output::Event(event)) => {
                observe_rtc_event(RtcEventContext {
                    snapshot_state: context.snapshot_state,
                    metrics: context.metrics,
                    worker_metrics: context.worker_metrics,
                    nack_totals: &mut session_state.nack_totals,
                    source_policy_signal: context.source_policy_signal,
                    room_id: session_state.room_id.as_ref(),
                    session_key,
                    event: &event,
                });
                log_rtc_event(session_key, &event);
            }
            Ok(Output::Timeout(timeout_at)) => {
                if let Some(outcome) = advance_output_timeout(
                    session_key,
                    session_state,
                    now,
                    timeout_at,
                    &mut immediate_timeouts,
                    defer_rtx_expiry,
                    context.str0m,
                ) {
                    return outcome;
                }
            }
            Err(error) => {
                finish_rtx_cache_expiry(session_state, now, defer_rtx_expiry);
                session_state.clear_ingress_context();
                return SessionDrainOutcome::Failed(
                    session_key.clone(),
                    RtcDrainFailureStage::PollOutput,
                    error,
                );
            }
        }
    }
}

fn advance_output_timeout(
    session_key: &TransportSessionKey,
    session_state: &mut RtcSessionState,
    now: Instant,
    timeout_at: Instant,
    immediate_timeouts: &mut usize,
    defer_rtx_expiry: bool,
    str0m: &impl Str0mCalls,
) -> Option<SessionDrainOutcome> {
    // A future timeout can leave paced resend references inside str0m.
    // Rotating now lets them miss after the original packet's finite buffering time.
    // https://www.rfc-editor.org/rfc/rfc4588.html#section-3
    finish_rtx_cache_expiry(session_state, now, defer_rtx_expiry);
    session_state.clear_ingress_context();
    if timeout_at > now {
        return Some(SessionDrainOutcome::Drained(Some(timeout_at)));
    }
    // Output::Timeout marks current output exhausted. Elapsed host time alone
    // does not advance str0m's clock, so feed a due deadline back and drain again.
    if *immediate_timeouts == SESSION_DRAIN_MAX_IMMEDIATE_TIMEOUTS {
        return Some(SessionDrainOutcome::Drained(Some(now)));
    }
    if let Err(error) = str0m.handle_timeout(session_key, &mut session_state.rtc, now) {
        return Some(SessionDrainOutcome::Failed(
            session_key.clone(),
            RtcDrainFailureStage::TimeoutInput,
            error,
        ));
    }
    *immediate_timeouts += 1;
    None
}

fn begin_rtx_cache_expiry(session_state: &mut RtcSessionState, now: Instant) -> bool {
    // str0m queues NACK resend metadata rather than packet bytes during input.
    // RTCP admission already checked cache age at receive time, so a newer
    // drain clock must not rotate before output resolves that metadata.
    let defer_rtx_expiry = take(&mut session_state.defer_rtx_expiry);
    if !defer_rtx_expiry {
        session_state.expire_rtx_streams(now);
    }
    defer_rtx_expiry
}

fn finish_rtx_cache_expiry(
    session_state: &mut RtcSessionState,
    now: Instant,
    defer_rtx_expiry: bool,
) {
    if defer_rtx_expiry {
        session_state.expire_rtx_streams(now);
    }
}

#[cfg(test)]
#[path = "TESTS/session_drain.rs"]
mod tests;
