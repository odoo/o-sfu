use o_sfu_model::WebSocketCloseCode;

use super::{WsBusDirection, WsBusFailureKind, WsHandshakeRejection, WsMetrics};

#[test]
fn bus_operations_count_batches_envelopes_and_parse_failures() {
    let ws = WsMetrics::default();
    ws.record_bus_batch_received(3);
    ws.record_bus_invalid_input();
    ws.record_bus_unsupported_feature();
    ws.record_bus_batches_sent(1, 2);
    ws.record_bus_batches_sent(2, 65);
    ws.record_bus_batches_sent(0, 9);
    ws.record_bus_send_failure();

    assert_eq!(ws.bus_batches[WsBusDirection::Received].get(), 1);
    assert_eq!(ws.bus_envelopes[WsBusDirection::Received].get(), 3);
    assert_eq!(ws.bus_batches[WsBusDirection::Sent].get(), 3);
    assert_eq!(ws.bus_envelopes[WsBusDirection::Sent].get(), 67);
    assert_eq!(ws.bus_parse_failures.get(), 2);
    for kind in [
        WsBusFailureKind::InvalidInput,
        WsBusFailureKind::UnsupportedFeature,
        WsBusFailureKind::Send,
    ] {
        assert_eq!(ws.bus_failures[kind].get(), 1);
    }
}

#[test]
fn duration_timers_observe_only_their_histogram() {
    let ws = WsMetrics::default();
    let counts = || {
        [
            ws.handshake_duration.count(),
            ws.auth_duration.count(),
            ws.user_initialize_duration.count(),
        ]
    };
    drop(ws.handshake_duration.start_timer());
    assert_eq!(counts(), [1, 0, 0]);
    drop(ws.auth_duration.start_timer());
    assert_eq!(counts(), [1, 1, 0]);
    drop(ws.user_initialize_duration.start_timer());
    assert_eq!(counts(), [1, 1, 1]);
}

#[test]
fn handshake_rejections_keep_distinct_buckets_and_fold_other_codes() {
    for (code, rejection) in [
        (
            WebSocketCloseCode::AuthTimeout,
            WsHandshakeRejection::AuthTimeout,
        ),
        (
            WebSocketCloseCode::AuthFailed,
            WsHandshakeRejection::AuthFailed,
        ),
        (
            WebSocketCloseCode::ProtocolError,
            WsHandshakeRejection::ProtocolError,
        ),
        (WebSocketCloseCode::RoomFull, WsHandshakeRejection::RoomFull),
        (WebSocketCloseCode::Error, WsHandshakeRejection::Error),
        (WebSocketCloseCode::Clean, WsHandshakeRejection::Error),
        (WebSocketCloseCode::Leaving, WsHandshakeRejection::Error),
        (WebSocketCloseCode::Kicked, WsHandshakeRejection::Error),
        (WebSocketCloseCode::Overloaded, WsHandshakeRejection::Error),
    ] {
        assert_eq!(WsHandshakeRejection::from(code), rejection, "{code:?}");
    }
}
