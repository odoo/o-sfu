use std::iter::repeat_n;

use o_sfu_protocol::wire::WebSocketCloseCode;
use tokio::{net::TcpSocket, task::yield_now};
use tungstenite::http::StatusCode;

use super::fixtures::*;
use crate::runtime::{
    auth::{MAX_JWT_TOKEN_BYTES, duration_since_epoch},
    telemetry::metrics::{WsConnectionStage, WsHandshakeRejection, WsPreAuthRejection},
};

async fn wait_for_pre_auth_permit(server: &TestServer) {
    let released = timeout(Duration::from_secs(2), async {
        loop {
            if server
                .state
                .pre_auth_websocket_admission
                .available_permits_for_test()
                == 1
            {
                return;
            }
            yield_now().await;
        }
    })
    .await;
    assert!(
        released.is_ok(),
        "pre-auth permit should return after the first session ends"
    );
}

// deliberately creates a startup snapshot large enough to exercise outbound backpressure
const SLOW_READER_PEER_COUNT: usize = 48;
const SLOW_READER_USER_ID_BYTES: usize = 512 * 1024;
const SLOW_READER_RECV_BUFFER_BYTES: u32 = 1024;

#[tokio::test]
async fn websocket_rejects_pre_auth_connections_over_configured_capacity() {
    let server = TestServerBuilder::new()
        .pre_auth_capacity(1, 2)
        .spawn()
        .await;
    assert!(server.is_some());
    let Some(server) = server else {
        return;
    };
    let first = connect_websocket(&server).await;
    assert!(first.is_some());
    let Some(mut first) = first else {
        return;
    };

    let rejected = timeout(Duration::from_millis(200), connect_async(server.url())).await;
    assert!(
        rejected.is_ok(),
        "pre-auth cap rejection should complete promptly: {rejected:?}"
    );
    let Some(result) = rejected.ok() else {
        return;
    };
    match result {
        Err(tungstenite::Error::Http(response)) => {
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        }
        other => panic!("expected websocket HTTP rejection, got {other:?}"),
    }

    let metrics = &server.state.metrics;
    assert_eq!(
        metrics.ws().handshake_rejections[WsHandshakeRejection::Error].get(),
        0
    );
    assert_eq!(
        metrics.ws().pre_auth_rejections[WsPreAuthRejection::Global].get(),
        1
    );
    assert!(first.close(None).await.is_ok());
    server.shutdown().await;
}

#[tokio::test]
async fn websocket_rejects_pre_auth_connections_over_origin_capacity() {
    let server = TestServerBuilder::new()
        .pre_auth_capacity(2, 1)
        .spawn()
        .await;
    assert!(server.is_some());
    let Some(server) = server else {
        return;
    };
    let first = connect_websocket(&server).await;
    assert!(first.is_some());
    let Some(mut first) = first else {
        return;
    };

    let rejected = timeout(Duration::from_millis(200), connect_async(server.url())).await;
    assert!(
        rejected.is_ok(),
        "per-origin pre-auth cap rejection should complete promptly: {rejected:?}"
    );
    let Some(result) = rejected.ok() else {
        return;
    };
    match result {
        Err(tungstenite::Error::Http(response)) => {
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        }
        other => panic!("expected websocket HTTP rejection, got {other:?}"),
    }

    let metrics = &server.state.metrics;
    assert_eq!(
        metrics.ws().handshake_rejections[WsHandshakeRejection::Error].get(),
        0
    );
    assert_eq!(
        metrics.ws().pre_auth_rejections[WsPreAuthRejection::Origin].get(),
        1
    );
    assert!(first.close(None).await.is_ok());
    server.shutdown().await;
}

#[tokio::test]
async fn websocket_pre_auth_origin_cap_allows_distinct_trusted_origins() {
    let server = TestServerBuilder::new()
        .pre_auth_capacity(2, 1)
        .trust_proxy_headers(true)
        .spawn()
        .await;
    assert!(server.is_some());
    let Some(server) = server else {
        return;
    };
    let first = connect_websocket_with_forwarded_for(&server, "198.51.100.24").await;
    assert!(first.is_some());
    let Some(mut first) = first else {
        return;
    };
    let second = connect_websocket_with_forwarded_for(&server, "203.0.113.8").await;
    assert!(
        second.is_some(),
        "distinct trusted origins should each receive one pre-auth slot"
    );
    let Some(mut second) = second else {
        return;
    };

    assert!(first.close(None).await.is_ok());
    assert!(second.close(None).await.is_ok());
    server.shutdown().await;
}

#[tokio::test]
async fn websocket_times_out_when_client_never_authenticates() {
    let server = TestServerBuilder::new()
        .authentication_timeout_ms(25)
        .spawn()
        .await;
    assert!(server.is_some());
    let Some(server) = server else {
        return;
    };
    let websocket = connect_websocket(&server).await;
    assert!(websocket.is_some());
    let Some(mut websocket) = websocket else {
        return;
    };

    assert_eq!(
        read_close_code_promptly(&mut websocket).await,
        Some(CloseCode::Library(u16::from(
            WebSocketCloseCode::AuthTimeout
        )))
    );
    let metrics = &server.state.metrics;
    assert_eq!(
        metrics.ws().connections[WsConnectionStage::Accepted].get(),
        1
    );
    assert_eq!(
        metrics.ws().handshake_rejections[WsHandshakeRejection::AuthTimeout].get(),
        1
    );
    server.shutdown().await;
}

#[tokio::test]
async fn websocket_pre_auth_permit_is_released_after_auth_timeout() {
    let server = TestServerBuilder::new()
        .authentication_timeout_ms(25)
        .pre_auth_capacity(1, 1)
        .spawn()
        .await;
    assert!(server.is_some());
    let Some(server) = server else {
        return;
    };
    let first = connect_websocket(&server).await;
    assert!(first.is_some());
    let Some(mut first) = first else {
        return;
    };

    assert_eq!(
        read_close_code(&mut first).await,
        Some(CloseCode::Library(4107)),
    );
    wait_for_pre_auth_permit(&server).await;

    let second = connect_websocket(&server).await;
    assert!(
        second.is_some(),
        "pre-auth permit should be reusable after auth timeout"
    );
    server.shutdown().await;
}

#[tokio::test]
async fn websocket_pre_auth_permit_is_released_after_auth_failure() {
    let server = TestServerBuilder::new()
        .pre_auth_capacity(1, 1)
        .spawn()
        .await;
    assert!(server.is_some());
    let Some(server) = server else {
        return;
    };
    let first = connect_websocket(&server).await;
    assert!(first.is_some());
    let Some(mut first) = first else {
        return;
    };

    let send_result = first
        .send(tungstenite::Message::Text(
            serde_json::to_string(&vec![serde_json::json!({
                "t": "info",
                "p": {},
            })])
            .unwrap_or_default()
            .into(),
        ))
        .await;
    assert!(send_result.is_ok());
    assert_eq!(read_close_code(&mut first).await, Some(CloseCode::Protocol));
    wait_for_pre_auth_permit(&server).await;

    let second = connect_websocket(&server).await;
    assert!(
        second.is_some(),
        "pre-auth permit should be reusable after auth failure"
    );
    server.shutdown().await;
}

#[tokio::test]
async fn websocket_pre_auth_permit_is_released_after_early_client_close() {
    let server = TestServerBuilder::new()
        .pre_auth_capacity(1, 1)
        .spawn()
        .await;
    assert!(server.is_some());
    let Some(server) = server else {
        return;
    };
    let first = connect_websocket(&server).await;
    assert!(first.is_some());
    let Some(mut first) = first else {
        return;
    };

    assert!(first.close(None).await.is_ok());
    wait_for_pre_auth_permit(&server).await;

    let second = connect_websocket(&server).await;
    assert!(
        second.is_some(),
        "pre-auth permit should be reusable after early client close"
    );
    server.shutdown().await;
}

#[tokio::test]
async fn websocket_closes_authenticated_user_when_room_is_full() -> TestResult {
    let server = TestServerBuilder::new()
        .room_size(1)
        .spawn_required()
        .await?;
    let room = require_some(
        create_room(&server, "issuer-full-room", CreateRoomQuery::default()).await,
        "test room should be served",
    )?;
    let alice_id = UserId::Integer(1);
    let bob_id = UserId::Integer(2);
    let alice_token = require_some(
        signed_connect_claims(TEST_ROOM_KEY, room.uuid(), alice_id.clone()),
        "alice connect JWT should sign",
    )?;
    let bob_token = require_some(
        signed_connect_claims(TEST_ROOM_KEY, room.uuid(), bob_id.clone()),
        "bob connect JWT should sign",
    )?;
    let wrong_key_token = require_some(
        signed_connect_claims(OTHER_ROOM_KEY, room.uuid(), bob_id.clone()),
        "wrong-key connect JWT should sign",
    )?;
    let (mut alice, _welcome) = require_some(
        authenticate_and_read_welcome(&server, &alice_token).await,
        "alice should authenticate",
    )?;
    let mut wrong_key = require_some(
        authenticate_with_room(&server, &wrong_key_token, Some(room.uuid())).await,
        "wrong-key websocket should connect before auth rejection",
    )?;

    assert_eq!(
        read_close_code(&mut wrong_key).await,
        Some(CloseCode::Library(u16::from(
            WebSocketCloseCode::AuthFailed
        )))
    );
    assert!(
        !server
            .room_manager
            .test_api()
            .has_session(room.uuid(), &bob_id)
            .await
    );
    let metrics = &server.state.metrics;
    assert_eq!(
        metrics.ws().connections[WsConnectionStage::CredentialsReceived].get(),
        2
    );
    assert_eq!(metrics.ws().connections[WsConnectionStage::Joined].get(), 1);
    assert_eq!(
        metrics.ws().handshake_rejections[WsHandshakeRejection::AuthFailed].get(),
        1
    );
    assert_eq!(
        metrics.ws().handshake_rejections[WsHandshakeRejection::RoomFull].get(),
        0
    );

    let mut bob = require_some(
        authenticate_with_jwt(&server, &bob_token).await,
        "bob should connect before room-full rejection",
    )?;

    assert_eq!(
        read_close_code_promptly(&mut bob).await,
        Some(CloseCode::Library(u16::from(WebSocketCloseCode::RoomFull)))
    );

    assert!(
        server
            .room_manager
            .test_api()
            .has_session(room.uuid(), &alice_id)
            .await
    );
    assert!(
        !server
            .room_manager
            .test_api()
            .has_session(room.uuid(), &bob_id)
            .await
    );
    let metrics = &server.state.metrics;
    assert_eq!(
        metrics.ws().connections[WsConnectionStage::CredentialsReceived].get(),
        3
    );
    assert_eq!(metrics.ws().connections[WsConnectionStage::Joined].get(), 1);
    assert_eq!(
        metrics.ws().handshake_rejections[WsHandshakeRejection::AuthFailed].get(),
        1
    );
    assert_eq!(
        metrics.ws().handshake_rejections[WsHandshakeRejection::RoomFull].get(),
        1
    );
    assert!(alice.close(None).await.is_ok());
    server.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn websocket_pre_auth_permit_is_released_after_auth_success() {
    let server = TestServerBuilder::new()
        .pre_auth_capacity(1, 1)
        .spawn()
        .await;
    assert!(server.is_some());
    let Some(server) = server else {
        return;
    };
    let room = create_room(&server, "issuer-a", CreateRoomQuery::default()).await;
    assert!(room.is_some(), "test room should be served");
    let Some(room) = room else {
        return;
    };
    let token = signed_connect_claims(TEST_ROOM_KEY, room.uuid(), UserId::Integer(77));
    assert!(token.is_some());
    let Some(token) = token else {
        return;
    };
    let authenticated = authenticate_and_read_welcome(&server, &token).await;
    assert!(authenticated.is_some());
    let Some((mut first, _welcome)) = authenticated else {
        return;
    };

    let second = connect_websocket(&server).await;
    assert!(
        second.is_some(),
        "pre-auth permit should be reusable after auth succeeds"
    );
    assert!(first.close(None).await.is_ok());
    server.shutdown().await;
}

#[tokio::test]
async fn websocket_startup_send_timeout_releases_room_membership() {
    let server = TestServerBuilder::new()
        .room_size(SLOW_READER_PEER_COUNT + 1)
        .spawn()
        .await;
    assert!(server.is_some());
    let Some(server) = server else {
        return;
    };
    let room = create_room(
        &server,
        "issuer-startup-send-timeout",
        CreateRoomQuery::default(),
    )
    .await;
    assert!(room.is_some(), "test room should be served");
    let Some(room) = room else {
        return;
    };
    let mut peer_receivers = Vec::with_capacity(SLOW_READER_PEER_COUNT);
    for index in 0..SLOW_READER_PEER_COUNT {
        let joined = join_large_snapshot_peer(&server, &room, index, &mut peer_receivers).await;
        assert!(joined.is_some(), "large startup snapshot peer should join");
    }
    assert_eq!(
        server.state.room_manager.room_gauges().await.users,
        SLOW_READER_PEER_COUNT,
    );
    let token = signed_connect_claims(TEST_ROOM_KEY, room.uuid(), UserId::Integer(999));
    assert!(token.is_some());
    let Some(token) = token else {
        return;
    };
    let auth_payload = encode_protocol_auth(AuthPayload {
        jwt: secrecy::SecretString::from(token),
        channel: Some(room.uuid().to_owned()),
        mid_reuse: true,
        upload_demand: true,
    });
    assert!(auth_payload.is_some());
    let Some(auth_payload) = auth_payload else {
        return;
    };
    let slow_websocket = connect_slow_reader(&server).await;
    assert!(slow_websocket.is_some());
    let Some(mut slow_websocket) = slow_websocket else {
        return;
    };
    let sent = slow_websocket
        .send(tungstenite::Message::Text(auth_payload.into()))
        .await;
    assert!(sent.is_ok());

    let cleaned = timeout(Duration::from_secs(8), async {
        let mut saw_slow_user_join = false;
        loop {
            let metrics = &server.state.metrics;
            saw_slow_user_join |= metrics.ws().connections[WsConnectionStage::Joined].get() == 1;
            if saw_slow_user_join
                && server.state.room_manager.room_gauges().await.users == SLOW_READER_PEER_COUNT
            {
                return true;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(
        cleaned.ok(),
        Some(true),
        "startup send timeout should clean the admitted user"
    );
    let metrics = &server.state.metrics;
    assert_eq!(metrics.ws().user_loops_started.get(), 0);
    server.shutdown().await;
}

#[tokio::test]
async fn websocket_authenticates_odoo_internal_session_identity() -> TestResult {
    let server = TestServerBuilder::new().spawn_required().await?;
    let room = require_some(
        create_room(&server, "odoo-internal", CreateRoomQuery::default()).await,
        "test room should be served",
    )?;
    let claims = serde_json::json!({
        "sfu_channel_uuid": room.uuid(),
        "session_id": 170,
        "user_id": 42,
        "label": "Alice",
        "ice_servers": [],
        "permissions": { "audioRecording": true },
        "exp": duration_since_epoch().as_secs() + 8 * 60 * 60,
    });
    let token = sign(&claims, &secrecy::SecretString::from(TEST_ROOM_KEY))?;
    let mut websocket = require_some(
        authenticate_with_jwt(&server, secrecy::ExposeSecret::expose_secret(&token)).await,
        "internal-user websocket should connect",
    )?;
    require_some(
        read_welcome(&mut websocket).await,
        "Odoo internal user should authenticate",
    )?;
    assert!(
        server
            .room_manager
            .test_api()
            .has_session(room.uuid(), &UserId::Integer(170))
            .await
    );
    assert!(
        !server
            .room_manager
            .test_api()
            .has_session(room.uuid(), &UserId::Integer(42))
            .await
    );
    server.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn websocket_authenticates_odoo_guest_session_identity() -> TestResult {
    let server = TestServerBuilder::new().spawn_required().await?;
    let room = require_some(
        create_room(&server, "odoo-guest", CreateRoomQuery::default()).await,
        "test room should be served",
    )?;
    let token = sign(
        &serde_json::json!({
            "sfu_channel_uuid": room.uuid(),
            "session_id": "171",
            "label": "Guest",
            "ice_servers": [],
            "permissions": {},
            "exp": duration_since_epoch().as_secs() + 8 * 60 * 60,
        }),
        &secrecy::SecretString::from(TEST_ROOM_KEY),
    )?;
    let mut websocket = require_some(
        authenticate_with_jwt(&server, secrecy::ExposeSecret::expose_secret(&token)).await,
        "guest websocket should connect",
    )?;
    require_some(
        read_welcome(&mut websocket).await,
        "Odoo guest should authenticate",
    )?;
    assert!(
        server
            .room_manager
            .test_api()
            .has_session(room.uuid(), &UserId::Integer(171))
            .await
    );
    server.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn websocket_rejects_missing_or_malformed_participant_identity() -> TestResult {
    let server = TestServerBuilder::new().spawn_required().await?;
    let room = require_some(
        create_room(&server, "invalid-identity", CreateRoomQuery::default()).await,
        "test room should be served",
    )?;
    for mut claims in [
        serde_json::json!({}),
        serde_json::json!({ "session_id": [] }),
    ] {
        let object = require_some(
            claims.as_object_mut(),
            "credential claims should be an object",
        )?;
        object.insert("room_id".to_owned(), serde_json::json!(room.uuid()));
        object.insert(
            "exp".to_owned(),
            serde_json::json!(duration_since_epoch().as_secs() + 60),
        );
        let token = sign(&claims, &secrecy::SecretString::from(TEST_ROOM_KEY))?;
        let mut websocket = require_some(
            authenticate_with_room(
                &server,
                secrecy::ExposeSecret::expose_secret(&token),
                Some(room.uuid()),
            )
            .await,
            "invalid-identity websocket should connect",
        )?;
        assert_eq!(
            read_close_code_promptly(&mut websocket).await,
            Some(CloseCode::Library(u16::from(
                WebSocketCloseCode::AuthFailed
            )))
        );
    }
    assert_eq!(
        server.state.metrics.ws().connections[WsConnectionStage::Joined].get(),
        0
    );
    server.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn websocket_authenticates_legacy_room_scoped_token_with_explicit_room_id() {
    let server = TestServerBuilder::new().spawn().await;
    assert!(server.is_some());
    let Some(server) = server else {
        return;
    };
    let room = create_room(&server, "issuer-a", CreateRoomQuery::default()).await;
    assert!(room.is_some(), "test room should be served");
    let Some(room) = room else {
        return;
    };
    let token =
        signed_legacy_channel_scoped_connect_claims(TEST_ROOM_KEY, UserId::Integer(17), None);
    assert!(token.is_some());
    let Some(token) = token else {
        return;
    };
    let authenticated = authenticate_with_room(&server, &token, Some(room.uuid())).await;
    assert!(authenticated.is_some());
    let Some(mut websocket) = authenticated else {
        return;
    };

    let welcome = read_welcome(&mut websocket).await;
    assert!(welcome.is_some(), "welcome payload should exist");
    server.shutdown().await;
}

#[tokio::test]
async fn websocket_rejects_explicit_room_id_that_disagrees_with_claims() {
    let server = TestServerBuilder::new().spawn().await;
    assert!(server.is_some());
    let Some(server) = server else {
        return;
    };
    let first_room = create_room(&server, "issuer-a", CreateRoomQuery::default()).await;
    let second_room = create_room(&server, "issuer-b", CreateRoomQuery::default()).await;
    assert!(
        first_room.is_some() && second_room.is_some(),
        "test rooms should be served"
    );
    let (Some(first_room), Some(second_room)) = (first_room, second_room) else {
        return;
    };
    let token = signed_connect_claims(TEST_ROOM_KEY, first_room.uuid(), UserId::Integer(8));
    assert!(token.is_some());
    let Some(token) = token else {
        return;
    };
    let authenticated = authenticate_with_room(&server, &token, Some(second_room.uuid())).await;
    assert!(authenticated.is_some());
    let Some(mut websocket) = authenticated else {
        return;
    };

    assert_eq!(
        read_close_code(&mut websocket).await,
        Some(CloseCode::Library(4106)),
    );
    server.shutdown().await;
}

#[tokio::test]
async fn websocket_rejects_explicit_room_token_signed_with_another_key() {
    let server = TestServerBuilder::new().spawn().await;
    assert!(server.is_some());
    let Some(server) = server else {
        return;
    };
    let room = create_room(&server, "issuer-a", CreateRoomQuery::default()).await;
    assert!(room.is_some(), "test room should be served");
    let Some(room) = room else {
        return;
    };
    let token = signed_connect_claims(OTHER_ROOM_KEY, room.uuid(), UserId::Integer(19));
    assert!(token.is_some());
    let Some(token) = token else {
        return;
    };
    let authenticated = authenticate_with_room(&server, &token, Some(room.uuid())).await;
    assert!(authenticated.is_some());
    let Some(mut websocket) = authenticated else {
        return;
    };

    assert_eq!(
        read_close_code(&mut websocket).await,
        Some(CloseCode::Library(4106)),
    );
    server.shutdown().await;
}

#[tokio::test]
async fn websocket_rejects_oversized_auth_token_with_auth_failure() {
    let server = TestServerBuilder::new().spawn().await;
    assert!(server.is_some());
    let Some(server) = server else {
        return;
    };
    let room = create_room(&server, "issuer-a", CreateRoomQuery::default()).await;
    assert!(room.is_some(), "test room should be served");
    let Some(room) = room else {
        return;
    };
    let token = "a".repeat(MAX_JWT_TOKEN_BYTES + 1);
    let authenticated = authenticate_with_room(&server, &token, Some(room.uuid())).await;
    assert!(authenticated.is_some());
    let Some(mut websocket) = authenticated else {
        return;
    };

    assert_eq!(
        read_close_code(&mut websocket).await,
        Some(CloseCode::Library(4106)),
    );
    server.shutdown().await;
}

#[tokio::test]
async fn websocket_rejects_non_auth_handshake_frame_with_protocol_metric() {
    let server = TestServerBuilder::new().spawn().await;
    assert!(server.is_some());
    let Some(server) = server else {
        return;
    };
    let websocket = connect_websocket(&server).await;
    assert!(websocket.is_some());
    let Some(mut websocket) = websocket else {
        return;
    };

    let send_result = websocket
        .send(tungstenite::Message::Text(
            serde_json::to_string(&vec![serde_json::json!({
                "t": "info",
                "p": {},
            })])
            .unwrap_or_default()
            .into(),
        ))
        .await;
    assert!(send_result.is_ok());

    assert_eq!(
        read_close_code(&mut websocket).await,
        Some(CloseCode::Protocol),
    );

    let rejection_recorded = timeout(Duration::from_secs(2), async {
        loop {
            if server.state.metrics.ws().handshake_rejections[WsHandshakeRejection::ProtocolError]
                .get()
                == 1
            {
                break;
            }
            yield_now().await;
        }
    })
    .await;
    assert!(
        rejection_recorded.is_ok(),
        "protocol rejection metric should be recorded"
    );
    let metrics = &server.state.metrics;
    assert_eq!(
        metrics.ws().connections[WsConnectionStage::CredentialsReceived].get(),
        0
    );
    assert_eq!(
        metrics.ws().handshake_rejections[WsHandshakeRejection::ProtocolError].get(),
        1
    );
    assert_eq!(
        metrics.ws().handshake_rejections[WsHandshakeRejection::Error].get(),
        0
    );
    server.shutdown().await;
}

async fn connect_slow_reader(
    server: &TestServer,
) -> Option<tokio_tungstenite::WebSocketStream<TcpStream>> {
    let socket = if server.addr.is_ipv4() {
        TcpSocket::new_v4().ok()?
    } else {
        TcpSocket::new_v6().ok()?
    };
    socket
        .set_recv_buffer_size(SLOW_READER_RECV_BUFFER_BYTES)
        .ok()?;
    let stream = socket.connect(server.addr).await.ok()?;
    let websocket = tokio_tungstenite::client_async(server.url(), stream)
        .await
        .ok()?;
    Some(websocket.0)
}

async fn join_large_snapshot_peer(
    server: &TestServer,
    room: &Arc<Room>,
    index: usize,
    peer_receivers: &mut Vec<UserOutboundReceiver>,
) -> Option<()> {
    let (sender, receiver) = UserOutboundSender::channel_with_limits(
        UserOutboundQueueLimits::new(1, 1024),
        Arc::clone(&server.state.metrics),
    );
    server
        .room_manager
        .join_user(
            room.uuid(),
            JoinUserRequest {
                user_id: large_user_id(index),
                label: None,
                permissions: UserPermissions::default(),
                sender,
                mid_reuse: true,
            },
        )
        .await
        .ok()?;
    peer_receivers.push(receiver);
    Some(())
}

fn large_user_id(index: usize) -> UserId {
    let mut value = String::with_capacity(SLOW_READER_USER_ID_BYTES + 32);
    value.push_str("slow-reader-peer-");
    value.push_str(&index.to_string());
    value.push('-');
    value.extend(repeat_n('x', SLOW_READER_USER_ID_BYTES));
    UserId::String(value)
}

#[tokio::test]
async fn websocket_requires_unexpired_credentials() -> TestResult {
    let server = TestServerBuilder::new().spawn_required().await?;
    let room = require_some(
        create_room(&server, "expiry-policy", CreateRoomQuery::default()).await,
        "test room should be served",
    )?;
    for exp in [None, Some(0_u64)] {
        let mut claims = serde_json::json!({ "sfu_channel_uuid": room.uuid(), "session_id": 170 });
        if let Some(exp) = exp {
            require_some(
                claims.as_object_mut(),
                "credential claims should be an object",
            )?
            .insert("exp".to_owned(), serde_json::json!(exp));
        }
        let token = sign(&claims, &secrecy::SecretString::from(TEST_ROOM_KEY))?;
        let mut websocket = require_some(
            authenticate_with_jwt(&server, secrecy::ExposeSecret::expose_secret(&token)).await,
            "websocket should connect before auth rejection",
        )?;
        assert_eq!(
            read_close_code_promptly(&mut websocket).await,
            Some(CloseCode::Library(u16::from(
                WebSocketCloseCode::AuthFailed
            )))
        );
    }
    assert_eq!(
        server.state.metrics.ws().connections[WsConnectionStage::Joined].get(),
        0
    );
    server.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn websocket_rejects_seventeenth_trusted_origin_in_same_ipv6_subnet() -> TestResult {
    let server = require_some(
        TestServerBuilder::new()
            .trust_proxy_headers(true)
            .spawn()
            .await,
        "trusted-proxy server must start",
    )?;
    let mut sockets = Vec::new();
    for suffix in 1..=16 {
        sockets.push(require_some(
            connect_websocket_with_forwarded_for(&server, &format!("2001:db8:1::{suffix:x}")).await,
            "the default origin cap must admit sixteen pending authentications",
        )?);
    }
    let mut request = server.url().into_client_request()?;
    request.headers_mut().insert(
        "x-forwarded-for",
        HeaderValue::from_static("2001:db8:1::ffff"),
    );
    let rejected = timeout(Duration::from_secs(2), connect_async(request)).await?;
    assert!(matches!(rejected,
        Err(tungstenite::Error::Http(response)) if response.status() == StatusCode::SERVICE_UNAVAILABLE
    ));
    let metrics = &server.state.metrics;
    assert_eq!(
        metrics.ws().handshake_rejections[WsHandshakeRejection::Error].get(),
        0
    );
    assert_eq!(
        metrics.ws().pre_auth_rejections[WsPreAuthRejection::Origin].get(),
        1
    );
    sockets.push(require_some(
        connect_websocket_with_forwarded_for(&server, "2001:db8:2::1").await,
        "a different IPv6 subnet must retain its own admission capacity",
    )?);
    for mut socket in sockets {
        socket.close(None).await?;
    }
    server.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn websocket_reports_unavailable_workers_as_server_error() -> TestResult {
    let server = TestServerBuilder::new().spawn_required().await?;
    let room = create_room(&server, "issuer-unavailable", CreateRoomQuery::default())
        .await
        .expect("test room should be served");
    let user_id = UserId::Integer(31);
    let token = signed_connect_claims(TEST_ROOM_KEY, room.uuid(), user_id.clone())
        .expect("valid room credentials should sign");
    server.media_transport.shutdown().await;
    let mut socket = authenticate_with_jwt(&server, &token)
        .await
        .expect("valid credentials should reach room admission");
    assert_eq!(
        read_close_code_promptly(&mut socket).await,
        Some(CloseCode::Error)
    );
    assert!(
        !server
            .room_manager
            .test_api()
            .has_session(room.uuid(), &user_id)
            .await
    );
    let metrics = &server.state.metrics;
    assert_eq!(
        metrics.ws().handshake_rejections[WsHandshakeRejection::Error].get(),
        1
    );
    assert_eq!(
        metrics.ws().handshake_rejections[WsHandshakeRejection::AuthFailed].get(),
        0
    );
    server.shutdown().await;
    Ok(())
}
