//! WebSocket handshake, session loop and signaling bus metrics.

use o_sfu_model::WebSocketCloseCode;

use super::{
    ControlPlaneBucket, Counter, Histogram, LabelMap, UpDownCounter,
    macros::{metric_families, metric_labels},
};

metric_labels! {
    pub enum WsConnectionStage: "stage" {
        Accepted => "accepted",
        CredentialsReceived => "credentials_received",
        Joined => "joined",
    }
}

metric_labels! {
    /// Pre-authentication admission limit that rejected an upgrade.
    pub enum WsPreAuthRejection: "limit" {
        Global => "global",
        Origin => "origin",
    }
}

metric_labels! {
    /// Close-code bucket of a rejected handshake.
    pub enum WsHandshakeRejection: "close_code" {
        AuthTimeout => "auth_timeout",
        AuthFailed => "auth_failed",
        ProtocolError => "protocol_error",
        RoomFull => "room_full",
        /// Every other close code.
        Error => "error",
    }
}

impl From<WebSocketCloseCode> for WsHandshakeRejection {
    fn from(code: WebSocketCloseCode) -> Self {
        match code {
            WebSocketCloseCode::AuthTimeout => Self::AuthTimeout,
            WebSocketCloseCode::AuthFailed => Self::AuthFailed,
            WebSocketCloseCode::ProtocolError => Self::ProtocolError,
            WebSocketCloseCode::RoomFull => Self::RoomFull,
            WebSocketCloseCode::Error
            | WebSocketCloseCode::Clean
            | WebSocketCloseCode::Leaving
            | WebSocketCloseCode::Kicked
            | WebSocketCloseCode::Overloaded => Self::Error,
        }
    }
}

metric_labels! {
    pub enum WsStartupFailureKind: "kind" {
        StartupSend => "startup_send",
        SessionInitialize => "user_initialize",
    }
}

metric_labels! {
    pub enum WsSessionLoopExitReason: "reason" {
        UserClosed => "user_closed",
        ReaderError => "reader_error",
        BusBreak => "bus_break",
        PingTimeout => "ping_timeout",
        TransportDisconnected => "transport_disconnected",
        OutboundChannelClosed => "outbound_room_closed",
        OutboundCloseSignal => "outbound_close_signal",
        OutboundMessageSendFailure => "outbound_message_send_failure",
        OutboundQueueOverflow => "outbound_queue_overflow",
        RuntimeShutdown => "runtime_shutdown",
    }
}

metric_labels! {
    enum WsBusDirection: "direction" {
        Received => "received",
        Sent => "sent",
    }
}

metric_labels! {
    pub enum WsBusFailureKind: "kind" {
        InvalidInput => "invalid_input",
        UnsupportedFeature => "unsupported_feature",
        Send => "send",
    }
}

metric_labels! {
    pub enum WsBusClientFrameKind: "kind" {
        Request => "request",
        Message => "message",
    }
}

#[derive(Debug, Default)]
pub struct WsMetrics {
    pub connections: LabelMap<WsConnectionStage, Counter>,
    pub pre_auth_rejections: LabelMap<WsPreAuthRejection, Counter>,
    pub handshake_rejections: LabelMap<WsHandshakeRejection, Counter>,
    pub startup_failures: LabelMap<WsStartupFailureKind, Counter>,
    /// Time from upgrade to user readiness or rejection.
    pub handshake_duration: Histogram<ControlPlaneBucket>,
    /// Time from the first authentication wait through token validation.
    pub auth_duration: Histogram<ControlPlaneBucket>,
    /// Time spent initializing a user after room admission.
    pub user_initialize_duration: Histogram<ControlPlaneBucket>,
    pub user_loops_started: Counter,
    pub user_loop_exits: LabelMap<WsSessionLoopExitReason, Counter>,
    bus_batches: LabelMap<WsBusDirection, Counter>,
    bus_envelopes: LabelMap<WsBusDirection, Counter>,
    bus_parse_failures: Counter,
    bus_failures: LabelMap<WsBusFailureKind, Counter>,
    pub bus_client_frames: LabelMap<WsBusClientFrameKind, Counter>,
    /// Room messages waiting in per-user outbound queues.
    pub outbound_queued_messages: UpDownCounter,
    /// Users marked for slow-consumer shutdown after an outbound overflow.
    pub outbound_queue_overflows: Counter,
}

impl WsMetrics {
    pub fn record_bus_batch_received(&self, envelopes: usize) {
        self.bus_batches[WsBusDirection::Received].increment();
        self.bus_envelopes[WsBusDirection::Received].add(envelopes);
    }

    /// Records `envelopes` sent in `batches` frames. Zero batches record nothing.
    pub fn record_bus_batches_sent(&self, batches: usize, envelopes: usize) {
        if batches == 0 {
            return;
        }
        self.bus_batches[WsBusDirection::Sent].add(batches);
        self.bus_envelopes[WsBusDirection::Sent].add(envelopes);
    }

    pub fn record_bus_invalid_input(&self) {
        self.record_bus_parse_failure(WsBusFailureKind::InvalidInput);
    }

    pub fn record_bus_unsupported_feature(&self) {
        self.record_bus_parse_failure(WsBusFailureKind::UnsupportedFeature);
    }

    pub fn record_bus_send_failure(&self) {
        self.bus_failures[WsBusFailureKind::Send].increment();
    }

    /// Invalid-input and unsupported-feature failures together.
    #[must_use]
    pub fn bus_parse_failures(&self) -> u64 {
        self.bus_parse_failures.get()
    }

    #[must_use]
    pub fn bus_failures(&self, kind: WsBusFailureKind) -> u64 {
        self.bus_failures[kind].get()
    }

    fn record_bus_parse_failure(&self, kind: WsBusFailureKind) {
        self.bus_parse_failures.increment();
        self.bus_failures[kind].increment();
    }
}

metric_families! {
    Ws: WsMetrics as ws {
        WsConnectionsTotal(
            Counter,
            "osfu_ws_connections_total",
            "Total websocket connections observed at each handshake stage."
        ) => ws.connections,
        WsPreAuthRejectionsTotal(
            Counter,
            "osfu_ws_pre_auth_rejections_total",
            "Total websocket upgrades rejected by pre-auth admission limit."
        ) => ws.pre_auth_rejections,
        WsHandshakeRejectionsTotal(
            Counter,
            "osfu_ws_handshake_rejections_total",
            "Total websocket handshake rejections by close code bucket."
        ) => ws.handshake_rejections,
        WsStartupFailuresTotal(
            Counter,
            "osfu_ws_startup_failures_total",
            "Total websocket startup failures before the steady-state user loop."
        ) => ws.startup_failures,
        WsHandshakeDurationSeconds(
            Histogram,
            "osfu_ws_handshake_duration_seconds",
            "Websocket handshake duration from upgrade to user readiness or rejection."
        ) => ws.handshake_duration,
        WsAuthDurationSeconds(
            Histogram,
            "osfu_ws_auth_duration_seconds",
            "Websocket authentication duration from first auth wait through token validation."
        ) => ws.auth_duration,
        WsUserInitializeDurationSeconds(
            Histogram,
            "osfu_ws_user_initialize_duration_seconds",
            "Websocket user initialization duration after room admission."
        ) => ws.user_initialize_duration,
        WsUserLoopsStartedTotal(
            Counter,
            "osfu_ws_user_loops_started_total",
            "Total websocket user loops started after a successful join."
        ) => ws.user_loops_started,
        WsUserLoopExitsTotal(
            Counter,
            "osfu_ws_user_loop_exits_total",
            "Total websocket user loop exits by reason."
        ) => ws.user_loop_exits,
        WsBusBatchesTotal(
            Counter,
            "osfu_ws_bus_batches_total",
            "Total websocket signaling batches processed by direction."
        ) => ws.bus_batches,
        WsBusEnvelopesTotal(
            Counter,
            "osfu_ws_bus_envelopes_total",
            "Total websocket signaling envelopes processed by direction."
        ) => ws.bus_envelopes,
        WsBusParseFailuresTotal(
            Counter,
            "osfu_ws_bus_parse_failures_total",
            "Total websocket signaling parse failures."
        ) => ws.bus_parse_failures,
        WsBusFailuresTotal(
            Counter,
            "osfu_ws_bus_failures_total",
            "Total websocket signaling failures by kind."
        ) => ws.bus_failures,
        WsBusClientFramesTotal(
            Counter,
            "osfu_ws_bus_client_frames_total",
            "Total client websocket signaling frames by kind."
        ) => ws.bus_client_frames,
        WsOutboundQueuedMessages(
            Gauge,
            "osfu_ws_outbound_queued_messages",
            "Current websocket outbound room messages waiting in per-user queues."
        ) => ws.outbound_queued_messages,
        WsOutboundQueueOverflowsTotal(
            Counter,
            "osfu_ws_outbound_queue_overflows_total",
            "Total websocket users marked for slow-consumer shutdown after outbound queue overflow."
        ) => ws.outbound_queue_overflows,
    }
}

#[cfg(test)]
#[path = "TESTS/ws.rs"]
mod tests;
