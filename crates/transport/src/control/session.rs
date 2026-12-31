//! worker teardown at user level and auxiliary user bookkeeping.
//!
//! Closing a user is more than removing `RtcSessionState`: the worker also
//! has to clear demux indexes, media registries, route ownership, snapshot
//! state, bitrate tracking, and lifetime metrics. A drained worker keeps the
//! shared UDP socket idle so a new session can reuse the packet loop without
//! racing socket teardown.

use std::{
    sync::{Arc, Mutex},
    time::Instant,
};

use o_sfu_telemetry::metrics::RuntimeMetrics;
use tokio::sync::mpsc;

use super::super::{
    egress::StreamEgress,
    state::{PacketLoopState, RtcSnapshotState, bitrate::BitrateRegistry},
};
use crate::{
    TransportAdapterError, TransportResult, TransportSessionHealth, TransportSessionKey,
    state::demux::RemoteTransportAddr, transport_health_state,
};

#[derive(Clone, Copy)]
pub(crate) enum SessionCloseDisposition {
    OwnerClose,
    TerminalFailure,
}

/// Retires one worker RTC session according to `disposition`.
///
/// Missing `RtcSessionState` is not an error. Scheduler, demux, media, route and
/// bitrate cleanup still runs so repeated close cannot retain stale indexes.
/// Terminal worker retirement keeps disconnected health until the owner closes.
pub(crate) fn worker_close_session(
    state: &mut PacketLoopState,
    bitrate_registry: &Arc<Mutex<BitrateRegistry>>,
    snapshot_state: &Arc<Mutex<RtcSnapshotState>>,
    session_key: &TransportSessionKey,
    disposition: SessionCloseDisposition,
    metrics: &RuntimeMetrics,
) {
    let removed_session = state.remove_session(session_key);
    if let Ok(mut snapshot) = snapshot_state.lock() {
        let previous = snapshot.remove_session(session_key);
        let next = match disposition {
            SessionCloseDisposition::OwnerClose => None,
            SessionCloseDisposition::TerminalFailure => {
                snapshot.set_transport_health(session_key, TransportSessionHealth::Disconnected);
                Some(TransportSessionHealth::Disconnected)
            }
        };
        metrics.transport().record_health_transition(
            previous.map(transport_health_state),
            next.map(transport_health_state),
        );
    }
    if let Ok(mut bitrate) = bitrate_registry.lock() {
        bitrate.remove_session(session_key);
    }
    if let Some(removed_session) = removed_session {
        metrics
            .transport()
            .user_lifetime
            .observe(Instant::now().saturating_duration_since(removed_session.started_at));
        metrics.transport().active_users.add(-1);
    }
}

/// Hands the outbox of a connection to the session identified by `ufrag`. Dropping the
/// session drops the sender, which ends the connection.
///
/// # Errors
///
/// Returns [`TransportAdapterError::TransportUnavailable`] when no session uses `ufrag`.
pub(crate) fn worker_register_outbox(
    state: &mut PacketLoopState,
    stream_egress: &mut StreamEgress,
    remote_addr: RemoteTransportAddr,
    ufrag: &str,
    outbox_tx: mpsc::Sender<Vec<u8>>,
) -> TransportResult<()> {
    let session = state
        .ufrag_registry
        .session_for(ufrag)
        .and_then(|session_key| state.users.get_mut(session_key))
        .ok_or(TransportAdapterError::TransportUnavailable)?;
    stream_egress.register(remote_addr, &outbox_tx);
    session.attach_outbox(remote_addr, outbox_tx);
    Ok(())
}
