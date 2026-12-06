use std::collections::BTreeMap;

use o_sfu_protocol::wire::{
    ClientBroadcastPayload, ServerMessage, ServerRequest, TrackBinding, UploadDemand,
};
use o_sfu_router::{
    rtp::MediaStream, test_support::rtp_samples::sample_simulcast_video_rtp_parameters,
};
use secrecy::SecretString;
use serde_json::json;

use super::fixtures::*;
use crate::core::prelude::{SourceSubscriptionIntent, VideoAdaptationTuning};

#[tokio::test]
async fn protocol_user_does_not_overlap_topology_renegotiations() {
    let Some((server, room, mut publisher_socket, mut subscriber_socket)) =
        setup_negotiated_protocol_pair().await
    else {
        return;
    };

    assert!(
        publish_until_ready(&room, &UserId::Integer(81), StreamType::Camera, "cam-queue")
            .await
            .is_some(),
        "publisher should be ready"
    );
    let Some(first_snapshot_renegotiation) = assert_track_snapshot(
        &mut subscriber_socket,
        vec![track_binding("cam-queue", StreamType::Camera)],
    )
    .await
    else {
        panic!("subscriber should receive the first track snapshot");
    };
    let (first_renegotiation_id, first_renegotiation_request) =
        if let Some(renegotiation) = first_snapshot_renegotiation {
            renegotiation
        } else {
            let Some(request) = expect_renegotiation_request(&mut subscriber_socket).await else {
                panic!("subscriber should receive the first renegotiation request");
            };
            request
        };

    assert!(
        publish_until_ready(
            &room,
            &UserId::Integer(81),
            StreamType::Screen,
            "screen-queue"
        )
        .await
        .is_some(),
        "second publish should succeed"
    );
    assert_no_protocol_request_before_idle(&mut subscriber_socket).await;

    assert!(
        respond_to_protocol_negotiation_request_with_test_rtc(
            &mut subscriber_socket,
            first_renegotiation_id,
            first_renegotiation_request,
            "v=0\r\ns=subscriber-renegotiate-1\r\n",
        )
        .await
        .is_some()
    );

    assert!(
        close_socket_and_wait_for_session_cleanup(
            &mut subscriber_socket,
            &room,
            &UserId::Integer(82),
        )
        .await
        .is_some(),
        "subscriber session should clean up after explicit close"
    );
    assert!(
        close_socket_and_wait_for_session_cleanup(
            &mut publisher_socket,
            &room,
            &UserId::Integer(81),
        )
        .await
        .is_some(),
        "publisher session should clean up after explicit close"
    );
    server.shutdown().await;
}

async fn assert_no_protocol_request_before_idle(websocket: &mut TestWebSocket) {
    while let Ok(Some(payload)) =
        timeout(Duration::from_millis(50), read_text_message(websocket)).await
    {
        let Ok(batch) = serde_json::from_str::<EnvelopeBatch>(&payload) else {
            panic!("server text frame should be a protocol envelope batch, payload: {payload}");
        };
        assert!(
            first_protocol_server_request(&batch).is_none(),
            "second publish should not send another subscriber offer while the first answer is pending"
        );
    }
}

async fn setup_negotiated_protocol_pair()
-> Option<(TestServer, Arc<Room>, TestWebSocket, TestWebSocket)> {
    let server = TestServerBuilder::new().spawn().await?;
    let room = create_room(
        &server,
        "issuer-protocol-negotiation",
        CreateRoomQuery::default(),
    )
    .await?;
    let publisher_token = signed_connect_claims(TEST_ROOM_KEY, room.uuid(), UserId::Integer(81))?;
    let subscriber_token = signed_connect_claims(TEST_ROOM_KEY, room.uuid(), UserId::Integer(82))?;
    let mut publisher_socket = authenticate_with_jwt(&server, &publisher_token).await?;
    let mut subscriber_socket = authenticate_with_jwt(&server, &subscriber_token).await?;

    read_welcome(&mut publisher_socket).await?;
    read_welcome(&mut subscriber_socket).await?;
    answer_initial_offer(&mut publisher_socket, "publisher-answer").await?;
    answer_initial_offer(&mut subscriber_socket, "subscriber-answer").await?;

    Some((server, room, publisher_socket, subscriber_socket))
}

async fn answer_initial_offer(websocket: &mut TestWebSocket, answer_name: &str) -> Option<()> {
    let offer_batch = read_protocol_server_batch(websocket).await?;
    let (request_id, request) = first_protocol_server_request(&offer_batch)?;
    assert!(matches!(request, ServerRequest::Offer(_)));
    respond_to_protocol_negotiation_request_with_test_rtc(
        websocket,
        request_id,
        request,
        &format!("v=0\r\ns={answer_name}\r\n"),
    )
    .await
}

async fn publish_until_ready(
    room: &Arc<Room>,
    user_id: &UserId,
    stream_type: StreamType,
    mid: &str,
) -> Option<()> {
    timeout(Duration::from_secs(1), async {
        loop {
            if room
                .test_api()
                .publish_intent(
                    user_id,
                    &source_publish_intent_for_stream_type(stream_type),
                    sample_video_rtp_parameters(mid),
                )
                .await
                .is_some()
            {
                return Some(());
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .ok()
    .flatten()
}

/// The room stops needing both cameras. Only the client that announced
/// `uploadDemand` hears of it.
#[tokio::test]
async fn uploads_reach_only_clients_that_announced_upload_demand() {
    let server = TestServerBuilder::new()
        .spawn()
        .await
        .expect("test server should start");
    let room = create_room(&server, "issuer-upload-demand", CreateRoomQuery::default())
        .await
        .expect("test room should be served");
    let (current_user, legacy_user) = (UserId::Integer(81), UserId::Integer(82));
    let mut current = negotiated_socket(&server, &room, &current_user, true)
        .await
        .expect("current client should negotiate");
    let mut legacy = negotiated_socket(&server, &room, &legacy_user, false)
        .await
        .expect("legacy client should negotiate");
    let camera_off = BTreeMap::from([(
        stream_id_for_stream_type(StreamType::Camera),
        SourceSubscriptionIntent::new(Some(false), None),
    )]);
    for (publisher, receiver) in [(&current_user, &legacy_user), (&legacy_user, &current_user)] {
        publish_until_ready(&room, publisher, StreamType::Camera, "cam-upload")
            .await
            .expect("camera should publish");
        assert!(
            room.test_api()
                .update_subscription(receiver, publisher, &camera_off)
                .await
        );
    }

    room.test_api()
        .update_upload_demand_at(Instant::now() + VideoAdaptationTuning::DEFAULT_UPLOAD_STOP_DWELL)
        .await;
    // The room queues `uploads` before this broadcast reaches the legacy client.
    let broadcast = ClientEnvelope::Message(ClientMessage::Broadcast(ClientBroadcastPayload {
        message: json!("after uploads"),
    }))
    .into_envelope()
    .expect("broadcast should encode");
    current
        .send(tungstenite::Message::Text(
            serde_json::to_string(&vec![broadcast])
                .expect("batch should encode")
                .into(),
        ))
        .await
        .expect("broadcast should send");

    let uploads = loop {
        let batch = read_protocol_server_batch(&mut current)
            .await
            .expect("current client should receive uploads");
        if let Some(ServerMessage::Uploads(uploads)) = server_messages(batch)
            .into_iter()
            .find(|message| matches!(message, ServerMessage::Uploads(_)))
        {
            break uploads;
        }
    };
    assert_eq!(
        uploads,
        vec![UploadDemand {
            stream_type: StreamType::Camera,
            needed: false,
        }]
    );
    loop {
        let messages = server_messages(
            read_protocol_server_batch(&mut legacy)
                .await
                .expect("legacy client should receive the broadcast"),
        );
        assert!(
            !messages
                .iter()
                .any(|message| matches!(message, ServerMessage::Uploads(_)))
        );
        if messages
            .iter()
            .any(|message| matches!(message, ServerMessage::Broadcast(_)))
        {
            break;
        }
    }
    server.shutdown().await;
}

async fn negotiated_socket(
    server: &TestServer,
    room: &Room,
    user_id: &UserId,
    upload_demand: bool,
) -> Option<TestWebSocket> {
    let token = signed_connect_claims(TEST_ROOM_KEY, room.uuid(), user_id.clone())?;
    let auth = encode_protocol_auth(AuthPayload {
        jwt: SecretString::from(token),
        channel: None,
        mid_reuse: true,
        upload_demand,
    })?;
    let mut websocket = connect_websocket(server).await?;
    websocket
        .send(tungstenite::Message::Text(auth.into()))
        .await
        .ok()?;
    read_welcome(&mut websocket).await?;
    answer_initial_offer(&mut websocket, "upload-demand-answer").await?;
    Some(websocket)
}

fn server_messages(batch: EnvelopeBatch) -> Vec<ServerMessage> {
    batch
        .into_iter()
        .filter_map(|envelope| match ServerEnvelope::decode(envelope).ok()? {
            ServerEnvelope::Message(message) => Some(message),
            ServerEnvelope::Request { .. } | ServerEnvelope::Response { .. } => None,
        })
        .collect()
}

type RenegotiationRequest = (RequestId, ServerRequest);

/// Reads until the track snapshot and returns the renegotiation request of its
/// batch. The offer that adds a consumer MID must follow the snapshot naming
/// it, so a request seen first fails.
async fn assert_track_snapshot(
    websocket: &mut TestWebSocket,
    expected_bindings: Vec<TrackBinding>,
) -> Option<Option<RenegotiationRequest>> {
    let (actual_bindings, renegotiation) = loop {
        let batch = read_protocol_server_batch(websocket).await?;
        if let Some(snapshot) = track_snapshot_then_renegotiation(batch) {
            break snapshot;
        }
    };
    assert_eq!(actual_bindings.len(), expected_bindings.len());
    for expected in &expected_bindings {
        let Some(actual) = actual_bindings.iter().find(|binding| {
            binding.user_id == expected.user_id && binding.stream_type == expected.stream_type
        }) else {
            panic!("expected track snapshot binding {}", expected.mid);
        };
        assert!(!actual.mid.is_empty());
        assert_eq!(actual.active, expected.active);
    }
    Some(renegotiation)
}

#[test]
fn track_snapshot_batch_returns_the_renegotiation_that_follows_it() -> TestResult {
    let request_id = "server-0";
    let batch = vec![
        ServerEnvelope::Message(ServerMessage::Tracks(Vec::new())).into_envelope()?,
        ServerEnvelope::Request {
            request_id: RequestId::new(request_id),
            request: ServerRequest::Renegotiate(SessionDescriptionPayload {
                sdp: "v=0\r\ns=renegotiate\r\n".to_owned(),
                upload_slots: Vec::new(),
            }),
        }
        .into_envelope()?,
    ];

    assert!(matches!(
        track_snapshot_then_renegotiation(batch),
        Some((tracks, Some((id, ServerRequest::Renegotiate(_)))))
            if tracks.is_empty() && id.as_str() == request_id
    ));
    Ok(())
}

fn track_snapshot_then_renegotiation(
    batch: EnvelopeBatch,
) -> Option<(Vec<TrackBinding>, Option<RenegotiationRequest>)> {
    let mut tracks = None;
    let mut renegotiation = None;
    for envelope in batch {
        match ServerEnvelope::decode(envelope) {
            Ok(ServerEnvelope::Message(ServerMessage::Tracks(track_bindings))) => {
                assert!(tracks.replace(track_bindings).is_none());
            }
            Ok(ServerEnvelope::Request {
                request_id,
                request,
            }) => {
                assert!(
                    tracks.is_some(),
                    "the offer must follow the track snapshot that names its consumer MIDs"
                );
                assert!(matches!(request, ServerRequest::Renegotiate(_)));
                assert!(
                    renegotiation.replace((request_id, request)).is_none(),
                    "subscriber should not receive overlapping renegotiation requests"
                );
            }
            Ok(ServerEnvelope::Message(_) | ServerEnvelope::Response { .. }) => {}
            Err(error) => panic!("server envelope should decode: {error:?}"),
        }
    }
    tracks.map(|tracks| (tracks, renegotiation))
}

async fn expect_renegotiation_request(
    websocket: &mut TestWebSocket,
) -> Option<(RequestId, ServerRequest)> {
    let batch = read_protocol_server_batch(websocket).await?;
    let (request_id, request) = first_protocol_server_request(&batch)?;
    assert!(matches!(request, ServerRequest::Renegotiate(_)));
    Some((request_id, request))
}

fn track_binding(mid: &str, stream_type: StreamType) -> TrackBinding {
    TrackBinding {
        mid: mid.to_owned(),
        user_id: UserId::Integer(81),
        stream_type,
        active: true,
    }
}

fn sample_video_rtp_parameters(mid: &str) -> MediaStream {
    sample_simulcast_video_rtp_parameters(Some(mid))
}
