//! Room creation with verified credentials and proxy-aware request configuration.

use std::sync::Arc;

use axum::{
    extract::{FromRef, FromRequestParts, Query, State},
    http::{StatusCode, request::Parts},
    response::{IntoResponse, Response},
    routing::{MethodRouter, get},
};
use o_sfu_core::server::room::RoomManagerServeError;
use o_sfu_rfc::jwt::RegisteredJwtClaims;
use secrecy::{ExposeSecret, SecretSlice, SecretString};
use tracing::{Instrument, warn};

use super::super::{
    access::room_authorization_token,
    contract::{CreateRoomQuery, RoomResponse},
};
use crate::runtime::{
    RuntimeMetrics, RuntimeState,
    auth::{self, HttpRoomClaims, derive_key_from_seed},
    request_origin::RequestOrigin,
    room::{RoomConfig, RoomManager},
    telemetry::{self, metrics::HttpRoomResponseStatus},
};

pub(super) fn route() -> MethodRouter<RuntimeState> {
    get(create)
}

#[derive(Debug, Clone)]
struct Services {
    room_manager: Arc<RoomManager>,
    metrics: Arc<RuntimeMetrics>,
}

impl FromRef<RuntimeState> for Services {
    fn from_ref(state: &RuntimeState) -> Self {
        Self {
            room_manager: Arc::clone(&state.room_manager),
            metrics: Arc::clone(&state.metrics),
        }
    }
}

/// Room credentials verified with the global auth key and a present issuer.
///
/// Accepts the `Bearer` and legacy `jwt` authorization schemes.
/// `keySeed` takes precedence over `key` and must be nonempty and decodable.
/// Query configuration and the proxy-aware [`RequestOrigin`] accompany the
/// resolved room key. Extraction does not create or reserve a room.
///
/// # Errors
///
/// Extraction returns a [`StatusCode`] and records its room rejection counter:
/// `400 Bad Request` for invalid query parameters, absent key claims or failed
/// seed resolution or room key validation, `401 Unauthorized` for missing or
/// unsupported authorization headers or failed JWT verification and
/// `403 Forbidden` for a missing issuer.
/// Query rejection takes precedence over credential rejection.
#[derive(Debug, Clone)]
struct VerifiedRoomRequest {
    issuer: String,
    room_key: SecretSlice<u8>,
    config: RoomConfig,
    origin: RequestOrigin,
}

/// Room creation endpoint used by Odoo to bind a channel key to an SFU room.
///
/// [`VerifiedRoomRequest`] owns JWT verification and request-origin projection.
/// The requester's remote address scopes the issuer reservation. Responds
/// `409 Conflict` when that reservation holds another key or config and
/// `500 Internal Server Error` when the request carries no remote address.
async fn create(State(services): State<Services>, request: VerifiedRoomRequest) -> Response {
    async {
        // The HTTP server attaches every TCP peer. Serving the router without
        // `ConnectInfo` must not merge all requesters into one issuer namespace.
        let Some(remote_address) = request.origin.remote_address else {
            warn!("room request has no remote address");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        let serve_result = services
            .room_manager
            .serve_room(
                &request.issuer,
                request.room_key,
                &request.config,
                remote_address,
            )
            .await;
        match serve_result {
            Ok(room) => {
                services.metrics.http().room_responses[HttpRoomResponseStatus::Success].increment();
                (
                    StatusCode::OK,
                    axum::Json(RoomResponse {
                        uuid: room.uuid().to_owned(),
                        url: request.origin.base_url,
                    }),
                )
                    .into_response()
            }
            Err(RoomManagerServeError::ConflictingReservation) => {
                services.metrics.http().room_responses[HttpRoomResponseStatus::Conflict]
                    .increment();
                StatusCode::CONFLICT.into_response()
            }
        }
    }
    .instrument(telemetry::http_request_span("room"))
    .await
}

impl FromRequestParts<RuntimeState> for VerifiedRoomRequest {
    type Rejection = StatusCode;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &RuntimeState,
    ) -> Result<Self, Self::Rejection> {
        let origin = match RequestOrigin::from_request_parts(parts, state).await {
            Ok(origin) => origin,
            Err(error) => match error {},
        };
        let Query(query) = Query::<CreateRoomQuery>::from_request_parts(parts, state)
            .await
            .map_err(|_error| record_rejection(state, StatusCode::BAD_REQUEST))?;
        let Some(token) = room_authorization_token(&parts.headers) else {
            return Err(record_rejection(state, StatusCode::UNAUTHORIZED));
        };
        let token = SecretString::from(token);
        let HttpRoomClaims {
            registered: RegisteredJwtClaims { iss, .. },
            key,
            key_seed,
        } = auth::verify_claims::<HttpRoomClaims>(&token, &state.config.auth.key)
            .map_err(|_error| record_rejection(state, StatusCode::UNAUTHORIZED))?;
        let Some(issuer) = iss else {
            return Err(record_rejection(state, StatusCode::FORBIDDEN));
        };
        let room_key = match (key, key_seed) {
            (None, None) => {
                return Err(record_rejection(state, StatusCode::BAD_REQUEST));
            }
            (Some(key), None) => auth::decode_signing_key(&key)
                .map_err(|_error| record_rejection(state, StatusCode::BAD_REQUEST))?,
            (_, Some(seed)) if seed.expose_secret().is_empty() => {
                return Err(record_rejection(state, StatusCode::BAD_REQUEST));
            }
            (_, Some(seed)) => derive_key_from_seed(&state.config.auth.key, &seed)
                .map_err(|_error| record_rejection(state, StatusCode::BAD_REQUEST))?,
        };
        Ok(Self {
            issuer,
            room_key,
            config: RoomConfig {
                web_rtc_enabled: query.web_rtc_enabled(),
                recording_address: query.recording_address,
            },
            origin,
        })
    }
}

fn record_rejection(state: &RuntimeState, status: StatusCode) -> StatusCode {
    let response = match status {
        StatusCode::UNAUTHORIZED => HttpRoomResponseStatus::Unauthorized,
        StatusCode::FORBIDDEN => HttpRoomResponseStatus::Forbidden,
        StatusCode::BAD_REQUEST => HttpRoomResponseStatus::BadRequest,
        _ => return status,
    };
    state.metrics.http().room_responses[response].increment();
    status
}
