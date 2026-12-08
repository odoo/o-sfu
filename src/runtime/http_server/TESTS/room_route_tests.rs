use std::net::SocketAddr;

use axum::extract::ConnectInfo;
use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE},
};
use o_sfu_telemetry::metrics::{HttpRoomResponseStatus, HttpRoute};
use secrecy::{ExposeSecret, SecretString};

use super::fixtures::*;

fn room_token(
    issuer: Option<&str>,
    key: Option<&str>,
    key_seed: Option<&str>,
) -> TestResult<String> {
    require_some(
        signed_room_claims(issuer, key, key_seed),
        "room JWT should sign",
    )
}

fn room_builder(token: &str, scheme: &str) -> HttpRequestBuilder {
    Request::get(route::v1::CHANNEL)
        .header(header::HOST, "sfu.example.com")
        .header(header::AUTHORIZATION, format!("{scheme} {token}"))
        .extension(peer([127, 0, 0, 1]))
}

fn peer(address: [u8; 4]) -> ConnectInfo<SocketAddr> {
    ConnectInfo(SocketAddr::from((address, 8070)))
}

async fn assert_room_status(builder: HttpRequestBuilder, expected: StatusCode) -> TestResult {
    route_status(
        &test_state(),
        builder,
        Body::empty(),
        expected,
        "room request should complete",
    )
    .await
}

async fn stats_first_remote_address(state: &RuntimeState) -> TestResult<String> {
    let payload: StatsResponse = route_json(
        state,
        Request::get(route::v1::STATS),
        Body::empty(),
        StatusCode::OK,
        "stats request should succeed",
    )
    .await?;
    assert_eq!(payload.len(), 1);
    Ok(
        require_some(payload.first(), "stats payload should contain one room")?
            .remote_address
            .clone(),
    )
}

#[tokio::test]
async fn room_rejects_unknown_authorization_scheme() -> TestResult {
    let token = room_token(Some("issuer-a"), Some(TEST_ROOM_KEY), None)?;
    assert_room_status(room_builder(&token, "Basic"), StatusCode::UNAUTHORIZED).await
}

#[tokio::test]
async fn room_accepts_legacy_jwt_authorization_scheme() -> TestResult {
    let token = room_token(Some("issuer-a"), Some(TEST_ROOM_KEY), None)?;
    assert_room_status(room_builder(&token, "jwt"), StatusCode::OK).await
}

#[tokio::test]
async fn room_rejects_oversized_authorization_token() -> TestResult {
    let token = "a".repeat(auth::MAX_JWT_TOKEN_BYTES + 1);
    assert_room_status(room_builder(&token, "Bearer"), StatusCode::UNAUTHORIZED).await
}

#[tokio::test]
async fn room_requires_issuer_claim() -> TestResult {
    let token = room_token(None, None, None)?;
    assert_room_status(room_builder(&token, "Bearer"), StatusCode::FORBIDDEN).await
}

#[tokio::test]
async fn room_rejects_missing_key() -> TestResult {
    let token = room_token(Some("issuer-a"), None, None)?;
    assert_room_status(room_builder(&token, "Bearer"), StatusCode::BAD_REQUEST).await
}

#[tokio::test]
async fn room_rejects_empty_seed_with_key() -> TestResult {
    let token = room_token(Some("issuer-a"), Some(TEST_ROOM_KEY), Some(""))?;
    assert_room_status(room_builder(&token, "Bearer"), StatusCode::BAD_REQUEST).await
}

#[tokio::test]
async fn room_rejects_invalid_seed() -> TestResult {
    let token = room_token(Some("issuer-a"), None, Some("invalid-seed!"))?;
    assert_room_status(room_builder(&token, "Bearer"), StatusCode::BAD_REQUEST).await
}

#[tokio::test]
async fn room_rejects_malformed_seed_with_key() -> TestResult {
    let token = room_token(Some("issuer-a"), Some(TEST_ROOM_KEY), Some("invalid-seed!"))?;
    assert_room_status(room_builder(&token, "Bearer"), StatusCode::BAD_REQUEST).await
}

#[tokio::test]
async fn room_returns_uuid_and_request_base_url() -> TestResult {
    let token = room_token(Some("issuer-a"), Some(TEST_ROOM_KEY), None)?;
    let payload: RoomResponse = route_json(
        &test_state(),
        room_builder(&token, "Bearer"),
        Body::empty(),
        StatusCode::OK,
        "room request should complete",
    )
    .await?;
    assert!(!payload.uuid.is_empty());
    assert_eq!(payload.url, "http://sfu.example.com");
    Ok(())
}

#[tokio::test]
async fn room_route_persists_query_config() -> TestResult {
    let token = room_token(Some("issuer-route-config"), Some(TEST_ROOM_KEY), None)?;
    let test_state = test_state_with_handles();
    let recording_address = "https://record.example.com/hook";
    let payload: RoomResponse = route_json(
        &test_state.state,
        room_builder(&token, "Bearer").uri(format!(
            "{}?webRTC=false&recordingAddress=https%3A%2F%2Frecord.example.com%2Fhook",
            route::v1::CHANNEL
        )),
        Body::empty(),
        StatusCode::OK,
        "room request should complete",
    )
    .await?;
    let room = require_some(
        test_state.room_manager.get_by_uuid(&payload.uuid).await,
        "room should remain registered after route creation",
    )?;

    assert!(!room.web_rtc_enabled());
    assert_eq!(room.test_api().recording_address(), Some(recording_address));
    let stats: StatsResponse = route_json(
        &test_state.state,
        Request::get(route::v1::STATS),
        Body::empty(),
        StatusCode::OK,
        "stats request should succeed",
    )
    .await?;
    let stats_room = require_some(
        stats.iter().find(|room| room.uuid == payload.uuid),
        "stats payload should contain created room",
    )?;
    assert!(!stats_room.web_rtc_enabled);
    Ok(())
}

#[tokio::test]
async fn room_ignores_forwarded_headers_when_proxy_trust_is_disabled() -> TestResult {
    let token = room_token(Some("issuer-a"), Some(TEST_ROOM_KEY), None)?;
    let state = test_state();
    let payload: RoomResponse = route_json(
        &state,
        room_builder(&token, "Bearer")
            .header("x-forwarded-for", "198.51.100.24, 10.0.0.1")
            .header(
                "x-forwarded-host",
                "proxy.example.com, internal.example.com",
            )
            .header("x-forwarded-proto", "https, http"),
        Body::empty(),
        StatusCode::OK,
        "room request should complete",
    )
    .await?;
    assert_eq!(payload.url, "http://sfu.example.com");
    assert_eq!(stats_first_remote_address(&state).await?, "127.0.0.1");
    Ok(())
}

#[tokio::test]
async fn room_uses_forwarded_headers_when_proxy_trust_is_enabled() -> TestResult {
    let token = room_token(Some("issuer-a"), Some(TEST_ROOM_KEY), None)?;
    let mut state = test_state();
    state.config.http.trust_proxy_headers = true;
    state.config.http.trusted_proxies = vec!["127.0.0.1/32".parse()?, "10.0.0.0/8".parse()?];
    let payload: RoomResponse = route_json(
        &state,
        room_builder(&token, "Bearer")
            .header("x-forwarded-host", "proxy.example.com")
            .header("x-forwarded-proto", "https")
            .header("x-forwarded-for", "198.51.100.24, 10.0.0.1"),
        Body::empty(),
        StatusCode::OK,
        "room request should complete",
    )
    .await?;
    assert_eq!(payload.url, "https://proxy.example.com");
    assert_eq!(stats_first_remote_address(&state).await?, "198.51.100.24");
    Ok(())
}

#[tokio::test]
async fn room_requires_a_remote_address() -> TestResult {
    let token = room_token(Some("issuer-a"), Some(TEST_ROOM_KEY), None)?;
    let state = test_state();
    route_status(
        &state,
        Request::get(route::v1::CHANNEL)
            .header(header::HOST, "sfu.example.com")
            .header(header::AUTHORIZATION, format!("Bearer {token}")),
        Body::empty(),
        StatusCode::INTERNAL_SERVER_ERROR,
        "a room request without a remote address should fail",
    )
    .await?;
    assert!(state.room_manager.directory_snapshots().await.is_empty());
    Ok(())
}

#[tokio::test]
async fn room_route_updates_metrics_for_unauthorized_and_success_paths() -> TestResult {
    let state = test_state();
    route_status(
        &state,
        Request::get(route::v1::CHANNEL).header(header::HOST, "sfu.example.com"),
        Body::empty(),
        StatusCode::UNAUTHORIZED,
        "unauthorized room request should complete",
    )
    .await?;

    let token = room_token(Some("issuer-a"), Some(TEST_ROOM_KEY), None)?;
    route_status(
        &state,
        room_builder(&token, "Bearer"),
        Body::empty(),
        StatusCode::OK,
        "authorized room request should complete",
    )
    .await?;

    let metrics = &state.metrics;
    assert_eq!(metrics.http().requests(HttpRoute::Room), 2);
    assert_eq!(
        metrics.http().room_responses[HttpRoomResponseStatus::Unauthorized].get(),
        1
    );
    assert_eq!(
        metrics.http().room_responses[HttpRoomResponseStatus::Success].get(),
        1
    );
    Ok(())
}

#[tokio::test]
async fn room_route_supports_key_seed_claim() -> TestResult {
    let token = room_token(Some("issuer-a"), None, Some("c2VlZC1rZXk="))?;
    let test_state = test_state_with_handles();
    let payload: RoomResponse = route_json(
        &test_state.state,
        room_builder(&token, "Bearer"),
        Body::empty(),
        StatusCode::OK,
        "room request should complete",
    )
    .await?;
    let room = require_some(
        test_state.room_manager.get_by_uuid(&payload.uuid).await,
        "room should remain registered after route creation",
    )?;
    let expected_key = require_some(
        auth::derive_key_from_seed(
            &auth::decode_signing_key(&SecretString::from(TEST_AUTH_KEY))?,
            &SecretString::from("c2VlZC1rZXk="),
        )
        .ok(),
        "failed to derive expected key from seed",
    )?;
    assert_eq!(room.key().expose_secret(), expected_key.expose_secret());
    Ok(())
}

#[tokio::test]
async fn room_route_key_seed_claim_takes_precedence_over_key_claim() -> TestResult {
    let token = room_token(Some("issuer-a"), Some(TEST_ROOM_KEY), Some("c2VlZC1rZXk="))?;
    let test_state = test_state_with_handles();
    let payload: RoomResponse = route_json(
        &test_state.state,
        room_builder(&token, "Bearer"),
        Body::empty(),
        StatusCode::OK,
        "room request should complete",
    )
    .await?;
    let room = require_some(
        test_state.room_manager.get_by_uuid(&payload.uuid).await,
        "room should remain registered after route creation",
    )?;
    let expected_key = require_some(
        auth::derive_key_from_seed(
            &auth::decode_signing_key(&SecretString::from(TEST_AUTH_KEY))?,
            &SecretString::from("c2VlZC1rZXk="),
        )
        .ok(),
        "failed to derive expected key from seed",
    )?;
    assert_eq!(room.key().expose_secret(), expected_key.expose_secret());
    Ok(())
}

#[tokio::test]
async fn room_route_returns_conflict_for_a_reservation_with_another_key() -> TestResult {
    let state = test_state();
    let token = room_token(Some("issuer-conflict-key"), Some(TEST_ROOM_KEY), None)?;
    route_status(
        &state,
        room_builder(&token, "Bearer"),
        Body::empty(),
        StatusCode::OK,
        "first room request should complete",
    )
    .await?;

    let other_key_token = room_token(Some("issuer-conflict-key"), None, Some("c2VlZC1rZXk="))?;
    route_status(
        &state,
        room_builder(&other_key_token, "Bearer"),
        Body::empty(),
        StatusCode::CONFLICT,
        "a second key for the same issuer should conflict",
    )
    .await?;
    route_status(
        &state,
        room_builder(&other_key_token, "Bearer").extension(peer([198, 51, 100, 7])),
        Body::empty(),
        StatusCode::OK,
        "another requester should reserve the same issuer with its own key",
    )
    .await?;

    let metrics = &state.metrics;
    assert_eq!(metrics.http().requests(HttpRoute::Room), 3);
    assert_eq!(
        metrics.http().room_responses[HttpRoomResponseStatus::Success].get(),
        2
    );
    assert_eq!(
        metrics.http().room_responses[HttpRoomResponseStatus::Conflict].get(),
        1
    );
    Ok(())
}

#[tokio::test]
async fn room_route_returns_conflict_for_a_reservation_with_another_config() -> TestResult {
    let state = test_state();
    let token = room_token(Some("issuer-conflict-config"), Some(TEST_ROOM_KEY), None)?;
    route_status(
        &state,
        room_builder(&token, "Bearer"),
        Body::empty(),
        StatusCode::OK,
        "first room request should complete",
    )
    .await?;

    route_status(
        &state,
        room_builder(&token, "Bearer").uri(format!("{}?webRTC=false", route::v1::CHANNEL)),
        Body::empty(),
        StatusCode::CONFLICT,
        "a second config for the same issuer should conflict",
    )
    .await?;

    assert_eq!(
        state.metrics.http().room_responses[HttpRoomResponseStatus::Conflict].get(),
        1
    );
    Ok(())
}

#[tokio::test]
async fn room_route_reuses_a_reservation_that_repeats_key_and_config() -> TestResult {
    let test_state = test_state_with_handles();
    let token = room_token(Some("issuer-repeat"), Some(TEST_ROOM_KEY), None)?;
    let first: RoomResponse = route_json(
        &test_state.state,
        room_builder(&token, "Bearer"),
        Body::empty(),
        StatusCode::OK,
        "first room request should complete",
    )
    .await?;
    let second: RoomResponse = route_json(
        &test_state.state,
        room_builder(&token, "Bearer"),
        Body::empty(),
        StatusCode::OK,
        "repeat room request should complete",
    )
    .await?;
    let other_requester: RoomResponse = route_json(
        &test_state.state,
        room_builder(&token, "Bearer").extension(peer([198, 51, 100, 7])),
        Body::empty(),
        StatusCode::OK,
        "another requester's room request should complete",
    )
    .await?;

    assert_eq!(
        first.uuid, second.uuid,
        "a repeat request with the same key and config should reuse the reservation"
    );
    assert_ne!(
        first.uuid, other_requester.uuid,
        "another requester should not reuse the reservation"
    );
    assert_eq!(
        test_state.state.metrics.http().room_responses[HttpRoomResponseStatus::Conflict].get(),
        0
    );
    Ok(())
}

#[tokio::test]
async fn malformed_room_route_query_counts_as_bad_request() -> TestResult {
    let state = test_state();
    let token = room_token(Some("issuer-malformed-query"), Some(TEST_ROOM_KEY), None)?;

    route_status(
        &state,
        Request::get(format!("{}?webRTC=invalid", route::v1::CHANNEL))
            .header(header::HOST, "sfu.example.com")
            .header(header::AUTHORIZATION, format!("Bearer {token}")),
        Body::empty(),
        StatusCode::BAD_REQUEST,
        "authorized room request with malformed query should fail",
    )
    .await?;

    let metrics = &state.metrics;
    assert_eq!(metrics.http().requests(HttpRoute::Room), 1);
    assert_eq!(
        metrics.http().room_responses[HttpRoomResponseStatus::BadRequest].get(),
        1
    );
    Ok(())
}

#[tokio::test]
async fn room_rejects_invalid_key_material() -> TestResult {
    let below_minimum = STANDARD.encode([0_u8; 31]);
    for key in [
        "",
        "Y2hhbm5lbC1rZXk=",
        below_minimum.as_str(),
        "invalid-base64!",
    ] {
        let token = room_token(Some("invalid-key"), Some(key), None)?;
        assert_room_status(room_builder(&token, "Bearer"), StatusCode::BAD_REQUEST).await?;
    }
    Ok(())
}

#[tokio::test]
async fn room_reservation_matches_equivalent_base64_keys() -> TestResult {
    let state = test_state();
    let standard = STANDARD.encode([251_u8; 32]);
    let url_safe = URL_SAFE.encode([251_u8; 32]);
    let mut uuid = None;
    for key in [
        standard.as_str(),
        standard.trim_end_matches('='),
        url_safe.as_str(),
        url_safe.trim_end_matches('='),
    ] {
        let token = room_token(Some("equivalent-key"), Some(key), None)?;
        let room: RoomResponse = route_json(
            &state,
            room_builder(&token, "Bearer"),
            Body::empty(),
            StatusCode::OK,
            "equivalent keys should reserve one room",
        )
        .await?;
        if let Some(expected) = &uuid {
            assert_eq!(expected, &room.uuid);
        } else {
            uuid = Some(room.uuid);
        }
    }
    assert_eq!(
        state.metrics.http().room_responses[HttpRoomResponseStatus::Conflict].get(),
        0
    );
    Ok(())
}

#[tokio::test]
async fn room_requires_unexpired_credentials() -> TestResult {
    for exp in [None, Some(0_u64)] {
        let mut claims = serde_json::json!({ "iss": "expiry-policy", "key": TEST_ROOM_KEY });
        if let Some(exp) = exp {
            require_some(
                claims.as_object_mut(),
                "credential claims should be an object",
            )?
            .insert("exp".to_owned(), serde_json::json!(exp));
        }
        let token = auth::sign(&claims, &SecretString::from(TEST_AUTH_KEY))?;
        assert_room_status(
            room_builder(token.expose_secret(), "Bearer"),
            StatusCode::UNAUTHORIZED,
        )
        .await?;
    }
    Ok(())
}
