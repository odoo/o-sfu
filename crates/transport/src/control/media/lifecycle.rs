//! Worker-local media lifecycle for one RTC worker.
//!
//! Media registers when declared so route controls can address it before its
//! offer exists. Direct pre-answer declarations bind their MIDs immediately,
//! while [`negotiator`] queues post-answer additions and removals and binds
//! queued MIDs when offers run.
//!
//! Worker commands are serialized through one mutable `PacketLoopState`.

use std::{
    sync::{Arc, Mutex},
    time::Instant,
};

use o_sfu_router::rtp::MediaStream as RouterRtpParameters;
use str0m::media::MediaKind;
use tracing::{debug, warn};

use super::AddSendMediaRequest;
use crate::{
    Bitrate, TransportAdapterError, TransportMediaId, TransportResult, TransportSessionKey,
    negotiator,
    state::{PacketLoopState, bitrate::BitrateRegistry, media_registry::RegisteredMediaHandle},
};

/// Removes one transport media and its dependent routes.
///
/// [`negotiator`] stages the SDP change (canceling a queued addition, queuing
/// a negotiated removal or removing pre-answer media directly). Missing media
/// is already removed and succeeds.
///
/// # Errors
///
/// Returns [`TransportAdapterError::InvalidInput`] when the media belongs to a
/// different session or its session no longer exists.
pub fn worker_remove_media(
    state: &mut PacketLoopState,
    bitrate_registry: &Arc<Mutex<BitrateRegistry>>,
    session_key: &TransportSessionKey,
    transport_media_id: TransportMediaId,
) -> Result<(), TransportAdapterError> {
    let Some(handle) = state.media_handle(transport_media_id).cloned() else {
        return Ok(());
    };
    if handle.session_key() != session_key {
        return Err(TransportAdapterError::InvalidInput);
    }
    let mid_is_shared = handle
        .mid()
        .is_some_and(|mid| state.mid_is_shared(session_key, mid, transport_media_id));
    let session_state = state
        .users
        .get_mut(session_key)
        .ok_or(TransportAdapterError::InvalidInput)?;
    session_state.sdp_negotiation.stage_media_removal(
        &mut session_state.rtc,
        transport_media_id,
        handle.mid(),
        mid_is_shared,
    );
    state.unregister_media_handle(bitrate_registry, transport_media_id)
}

/// Declares one recv-only producer media for a publishing session.
///
/// # Errors
///
/// Returns [`TransportAdapterError::TransportUnavailable`] when the session is
/// missing.
pub fn worker_add_recv_media(
    state: &mut PacketLoopState,
    bitrate_registry: &Arc<Mutex<BitrateRegistry>>,
    max_bitrate_in: Bitrate,
    session_key: &TransportSessionKey,
    media_kind: MediaKind,
    rtp_parameters: RouterRtpParameters,
) -> TransportResult<TransportMediaId> {
    if !state.users.contains_key(session_key) {
        return Err(TransportAdapterError::TransportUnavailable);
    }
    let transport_media_id = state.register_media_handle(RegisteredMediaHandle::Producer {
        session_key: session_key.clone(),
        mid: None,
    });
    if let Ok(mut bitrate) = bitrate_registry.lock() {
        let counter =
            bitrate.register_incoming_media(session_key, transport_media_id, Instant::now());
        state.register_incoming_bitrate_counter(transport_media_id, counter);
    }
    if let Some(session_state) = state.users.get_mut(session_key)
        && let Some(mid) = session_state.sdp_negotiation.stage_recv_media(
            &mut session_state.rtc,
            transport_media_id,
            media_kind,
            rtp_parameters,
            max_bitrate_in,
        )
    {
        state.bind_mid(transport_media_id, mid);
        state.mark_session_dirty(session_key);
    }
    debug!(
        user_id = ?session_key.user_id(),
        media_worker_id = session_key.media_worker_id().as_usize(),
        ?transport_media_id,
        ?media_kind,
        "declared recv-only media on rtc user for incoming producer RTP"
    );
    Ok(transport_media_id)
}

/// Declares one send-only consumer media and installs its source route.
///
/// A negotiated session gets the MID from its next offer.
///
/// # Errors
///
/// Returns [`TransportAdapterError::InvalidInput`] for conflicting source
/// ownership. Returns [`TransportAdapterError::TransportUnavailable`] when
/// required session or source state is missing.
pub fn worker_add_send_media(
    state: &mut PacketLoopState,
    request: AddSendMediaRequest<'_>,
) -> TransportResult<TransportMediaId> {
    let AddSendMediaRequest {
        consumer_key,
        media_kind,
        source,
        sync,
        remote_source_control,
        consumer_rtp_parameters,
        active,
    } = request;
    let src_key = source.session_key();
    let src_media = source.transport_media_id();
    // Registration precedes route creation so its control path is available.
    // Every later failure must return the transaction to the registry.
    let (route_source, remote_transaction) =
        match state.ensure_route_src_registered(consumer_key, source, remote_source_control) {
            Ok(route_source) => route_source,
            Err(error) => {
                warn!(
                    consumer_user_id = ?consumer_key.user_id(),
                    consumer_media_worker_id = consumer_key.media_worker_id().as_usize(),
                    source_user_id = ?src_key.user_id(),
                    source_media_worker_id = src_key.media_worker_id().as_usize(),
                    ?src_media,
                    error = ?error,
                    "failed to register route source for consumer media"
                );
                return Err(error);
            }
        };
    if !state.users.contains_key(consumer_key) {
        if let Some(transaction) = remote_transaction {
            state.routes.rollback_remote_source(transaction);
        }
        return Err(TransportAdapterError::TransportUnavailable);
    }
    let transport_media_id =
        state.register_consumer_route(consumer_key, src_media, consumer_rtp_parameters, active);
    if let Some(session_state) = state.users.get_mut(consumer_key)
        && let Some(mid) = session_state.sdp_negotiation.stage_send_media(
            &mut session_state.rtc,
            transport_media_id,
            media_kind,
            src_key,
            sync,
            consumer_rtp_parameters,
        )
    {
        state.bind_mid(transport_media_id, mid);
        state.mark_session_dirty(consumer_key);
    }
    debug!(
        consumer_user_id = ?consumer_key.user_id(),
        consumer_media_worker_id = consumer_key.media_worker_id().as_usize(),
        source_user_id = ?src_key.user_id(),
        source_media_worker_id = src_key.media_worker_id().as_usize(),
        ?src_media,
        source_route_kind = route_source.label(),
        ?transport_media_id,
        ?media_kind,
        consumer_payload_type = ?negotiator::primary_payload_type(consumer_rtp_parameters),
        active,
        downstream_rid_policy = "single_ridless_stream",
        "declared send-only media and registered media route for consumer"
    );
    Ok(transport_media_id)
}
