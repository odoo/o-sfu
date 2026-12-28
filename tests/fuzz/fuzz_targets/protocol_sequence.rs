#![no_main]

//! Fuzz target for `ProtocolCore`'s stateful sequencing surface.
//!
//! Runs start with a connect, open and welcome handshake, followed by server
//! batches, client calls and host events, including recovery. `VirtualHost`
//! executes all command batches and reports resource violations.
//!
//! Server frames use protocol envelope types. See `protocol_decode.rs` for
//! arbitrary JSON and `o_sfu_specs::protocol` for exhaustive verification.

use libfuzzer_sys::{
    arbitrary,
    arbitrary::{Arbitrary, Error, Unstructured},
    fuzz_target,
};
use o_sfu_protocol::{
    host::{
        Command, ProtocolCore, RECOVERY_TIMER_ID,
        test_support::{Socket, VirtualHost, encode_server_frame},
    },
    wire::{
        AvailableFeatures, PeerInfoPayload, PeerLeftPayload, PeerSnapshot, RecordingActionResult,
        RecordingOptions, RecordingState, RecordingStateUpdate, RequestId, ServerBroadcastPayload,
        ServerEnvelope, ServerMessage, ServerRequest, ServerResponse, SessionDescriptionPayload,
        StopCode, StreamType, TrackBinding, UserId, UserInfo, WebSocketCloseCode, WelcomePayload,
    },
};
use serde_json::Value;

const MAX_STEPS: usize = 24;
const MAX_BATCH_EVENTS: usize = 4;
const MAX_HANDSHAKE_EVENTS: usize = 2;
const MAX_PEERS: usize = 3;
const MAX_TRACK_BINDINGS: usize = 3;
const MAX_LABEL_LEN: usize = 16;
const TIMER_ID_BATCH_FLUSH: u32 = 2;
const INVALID_TIMER_ID: u32 = 65_535;
const CHANNEL_PATH: &str = "/socket";
const ANSWER_SDP: &str = "v=0\r\ns=answer-seq\r\n";
const UNKNOWN_REQUEST_ID: &str = "unknown";
const ALPHANUMERIC: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";

#[derive(Debug)]
struct Scenario {
    connect: ConnectInput,
    handshake: HandshakeInput,
    steps: Vec<Step>,
}

impl<'a> Arbitrary<'a> for Scenario {
    fn arbitrary(u: &mut Unstructured<'a>) -> Result<Self, Error> {
        Ok(Self {
            connect: u.arbitrary()?,
            handshake: u.arbitrary()?,
            steps: arbitrary_vec(u, MAX_STEPS)?,
        })
    }
}

#[derive(Debug, Arbitrary)]
struct ConnectInput {
    url_room: Label,
    jwt: Label,
    auth_room: Option<Label>,
}

#[derive(Debug)]
struct HandshakeInput {
    welcome: WelcomeInput,
    extra_events: Vec<ServerEventInput>,
    negotiation_followup: NegotiationFollowup,
}

impl<'a> Arbitrary<'a> for HandshakeInput {
    fn arbitrary(u: &mut Unstructured<'a>) -> Result<Self, Error> {
        Ok(Self {
            welcome: u.arbitrary()?,
            extra_events: arbitrary_vec(u, MAX_HANDSHAKE_EVENTS)?,
            negotiation_followup: u.arbitrary()?,
        })
    }
}

#[derive(Debug, Arbitrary)]
enum Step {
    WsOpen,
    ServerBatch {
        batch: BatchInput,
        negotiation_followup: NegotiationFollowup,
    },
    TransportReady,
    Timer(TimerInput),
    WsClose(CloseInput),
    Disconnect,
    StartRecording {
        options: RecordingOptionsInput,
        followup: PendingRequestFollowup,
    },
    StopRecording {
        followup: PendingRequestFollowup,
    },
    Connect(ConnectInput),
}

#[derive(Debug)]
struct BatchInput {
    events: Vec<ServerEventInput>,
}

impl<'a> Arbitrary<'a> for BatchInput {
    fn arbitrary(u: &mut Unstructured<'a>) -> Result<Self, Error> {
        let len = u.int_in_range(1..=MAX_BATCH_EVENTS)?;
        let mut events = Vec::with_capacity(len);
        for _ in 0..len {
            events.push(u.arbitrary()?);
        }
        Ok(Self { events })
    }
}

#[derive(Debug, Clone, Copy, Arbitrary)]
enum NegotiationFollowup {
    Ignore,
    Answer,
}

#[derive(Debug, Clone, Copy, Arbitrary)]
enum PendingRequestFollowup {
    Ignore,
    ResolveFailure,
    ResolveSuccess,
}

#[derive(Debug, Clone, Copy, Arbitrary)]
enum TimerInput {
    Recovery,
    BatchFlush,
    /// Pending request index.
    RequestTimeout(u8),
    Invalid,
}

#[derive(Debug, Clone, Copy, Arbitrary)]
enum CloseInput {
    Clean,
    Leaving,
    ProtocolError,
    Error,
    AuthFailed,
    AuthTimeout,
    Kicked,
    RoomFull,
}

#[derive(Debug, Arbitrary)]
enum ServerEventInput {
    Welcome(WelcomeInput),
    Tracks(TrackBindingsInput),
    PeerInfo(PeerInfoInput),
    PeerJoined(PeerInfoInput),
    PeerLeft(SessionIdInput),
    Broadcast(BroadcastInput),
    RecordingChange(RecordingStateUpdateInput),
    Request(ServerRequestInput),
    Response {
        /// Pending request index.
        request: u8,
        response: ServerResponseInput,
    },
}

#[derive(Debug)]
struct WelcomeInput {
    features: FeatureFlagsInput,
    recording: RecordingStateInput,
    peers: Vec<PeerSnapshotInput>,
}

impl<'a> Arbitrary<'a> for WelcomeInput {
    fn arbitrary(u: &mut Unstructured<'a>) -> Result<Self, Error> {
        Ok(Self {
            features: u.arbitrary()?,
            recording: u.arbitrary()?,
            peers: arbitrary_vec(u, MAX_PEERS)?,
        })
    }
}

#[derive(Debug, Arbitrary)]
struct FeatureFlagsInput {
    rtc: bool,
    transcription: bool,
    audio_recording: bool,
    video_recording: bool,
}

#[derive(Debug, Arbitrary)]
struct PeerSnapshotInput {
    user_id: SessionIdInput,
    info: SessionInfoInput,
}

#[derive(Debug)]
struct TrackBindingsInput {
    bindings: Vec<TrackBindingInput>,
}

impl<'a> Arbitrary<'a> for TrackBindingsInput {
    fn arbitrary(u: &mut Unstructured<'a>) -> Result<Self, Error> {
        Ok(Self {
            bindings: arbitrary_vec(u, MAX_TRACK_BINDINGS)?,
        })
    }
}

#[derive(Debug, Arbitrary)]
struct TrackBindingInput {
    mid: Label,
    user_id: SessionIdInput,
    stream_type: StreamTypeInput,
    active: bool,
}

#[derive(Debug, Arbitrary)]
struct PeerInfoInput {
    user_id: SessionIdInput,
    info: SessionInfoInput,
}

#[derive(Debug, Arbitrary)]
struct BroadcastInput {
    sender_id: SessionIdInput,
    message: JsonPayloadInput,
}

#[derive(Debug, Arbitrary)]
struct RecordingStateUpdateInput {
    state: RecordingStateInput,
    stop_code: Option<StopCodeInput>,
}

#[derive(Debug, Arbitrary)]
enum ServerRequestInput {
    Offer(Label),
    Renegotiate(Label),
}

#[derive(Debug, Arbitrary)]
enum ServerResponseInput {
    StartRecording { ok: bool },
    StopRecording { ok: bool },
}

#[derive(Debug, Arbitrary)]
enum SessionIdInput {
    Integer(i16),
    String(Label),
}

#[derive(Debug, Arbitrary)]
enum StreamTypeInput {
    Audio,
    Camera,
    Screen,
}

#[derive(Debug, Arbitrary)]
struct SessionInfoInput {
    is_talking: Option<bool>,
    is_featured: Option<bool>,
    is_camera_on: Option<bool>,
    is_screen_sharing_on: Option<bool>,
    is_self_muted: Option<bool>,
    is_deaf: Option<bool>,
    is_raising_hand: Option<bool>,
}

#[derive(Debug, Arbitrary)]
struct RecordingStateInput {
    recording: Option<bool>,
    audio: Option<bool>,
    transcription: Option<bool>,
    video: Option<bool>,
}

#[derive(Debug, Clone, Copy, Arbitrary)]
enum StopCodeInput {
    UserRequest,
    ChannelClosed,
    RecordingTimeout,
    RecordingFailed,
    DiskSpaceExhausted,
}

#[derive(Debug, Arbitrary)]
enum JsonPayloadInput {
    Bool(bool),
    Number(u8),
    Text(Label),
    Tagged { kind: Label, value: u8 },
}

#[derive(Debug, Arbitrary)]
struct RecordingOptionsInput {
    audio: Option<bool>,
    video: Option<bool>,
    transcription: Option<bool>,
}

#[derive(Debug)]
struct Label(String);

impl<'a> Arbitrary<'a> for Label {
    fn arbitrary(u: &mut Unstructured<'a>) -> Result<Self, Error> {
        let len = u.int_in_range(0..=MAX_LABEL_LEN)?;
        let mut value = String::with_capacity(len);
        for _ in 0..len {
            let byte = *u.choose(ALPHANUMERIC)?;
            value.push(char::from(byte));
        }
        Ok(Self(value))
    }
}

fuzz_target!(|scenario: Scenario| {
    let mut session = Session::default();
    let HandshakeInput {
        welcome,
        extra_events,
        negotiation_followup,
    } = scenario.handshake;
    let mut events = vec![ServerEventInput::Welcome(welcome)];
    events.extend(extra_events);

    session.connect(&scenario.connect);
    session.open_socket();
    session.receive(events, negotiation_followup);

    for step in scenario.steps {
        match step {
            Step::WsOpen => session.open_socket(),
            Step::ServerBatch {
                batch,
                negotiation_followup,
            } => session.receive(batch.events, negotiation_followup),
            Step::TransportReady => {
                let commands = session.host.on_transport_ready(&mut session.core);
                session.settle(&commands);
            }
            Step::Timer(timer) => {
                let id = session.timer_id(timer);
                let commands = session.host.on_timer(&mut session.core, id);
                session.settle(&commands);
            }
            Step::WsClose(close) => {
                let commands = session.host.on_ws_close(&mut session.core, close.code());
                session.settle(&commands);
            }
            Step::Disconnect => {
                let commands = session.core.disconnect();
                session.settle(&commands);
            }
            Step::StartRecording { options, followup } => {
                let commands = session.core.start_recording(options.into_protocol());
                session.settle_request(&commands, ServerResponse::StartRecording, followup);
            }
            Step::StopRecording { followup } => {
                let commands = session.core.stop_recording();
                session.settle_request(&commands, ServerResponse::StopRecording, followup);
            }
            Step::Connect(connect) => session.connect(&connect),
        }
    }
});

/// Protocol core and virtual host.
#[derive(Default)]
struct Session {
    core: ProtocolCore,
    host: VirtualHost,
    /// Counter for unique server request identifiers.
    server_requests: u32,
}

impl Session {
    fn settle(&mut self, commands: &[Command]) {
        assert_eq!(self.host.settle(&mut self.core, commands), Ok(()));
    }

    fn connect(&mut self, connect: &ConnectInput) {
        let commands = self.core.connect(
            format!(
                "wss://{}.example.test{CHANNEL_PATH}",
                connect.url_room.prefixed("room-")
            ),
            connect.jwt.prefixed("jwt-"),
            connect
                .auth_room
                .as_ref()
                .map(|room| room.prefixed("room-")),
        );
        self.settle(&commands);
    }

    fn open_socket(&mut self) {
        let commands = self.host.on_ws_open(&mut self.core);
        self.settle(&commands);
    }

    fn receive(&mut self, events: Vec<ServerEventInput>, followup: NegotiationFollowup) {
        let envelopes = events
            .into_iter()
            .map(|event| self.envelope(event))
            .collect();
        let commands = self.deliver(envelopes);
        if matches!(followup, NegotiationFollowup::Ignore) {
            return;
        }
        for command in &commands {
            if let Command::ApplyNegotiation {
                request_id, kind, ..
            } = command
            {
                let answer = self
                    .core
                    .submit_negotiation_answer(request_id, *kind, ANSWER_SDP);
                self.settle(&answer);
            }
        }
    }

    fn settle_request(
        &mut self,
        commands: &[Command],
        response: fn(RecordingActionResult) -> ServerResponse,
        followup: PendingRequestFollowup,
    ) {
        self.settle(commands);
        let Some(Command::BeginPendingRequest { request }) = commands.first() else {
            return;
        };
        let ok = match followup {
            PendingRequestFollowup::Ignore => return,
            PendingRequestFollowup::ResolveFailure => false,
            PendingRequestFollowup::ResolveSuccess => true,
        };
        self.deliver(vec![ServerEnvelope::Response {
            response_to: request.request_id.clone(),
            response: response(RecordingActionResult { ok }),
        }]);
    }

    /// Sends a server message batch. Ignored for connecting sockets.
    fn deliver(&mut self, envelopes: Vec<ServerEnvelope>) -> Vec<Command> {
        if self.host.socket == Socket::Connecting {
            return Vec::new();
        }
        let Ok(frame) = encode_server_frame(envelopes) else {
            return Vec::new();
        };
        let commands = self.core.on_ws_message(&frame);
        self.settle(&commands);
        commands
    }

    fn envelope(&mut self, event: ServerEventInput) -> ServerEnvelope {
        ServerEnvelope::Message(match event {
            ServerEventInput::Welcome(welcome) => ServerMessage::Welcome(welcome.into_protocol()),
            ServerEventInput::Tracks(bindings) => ServerMessage::Tracks(bindings.into_protocol()),
            ServerEventInput::PeerInfo(info) => ServerMessage::PeerInfo(info.into_protocol()),
            ServerEventInput::PeerJoined(info) => ServerMessage::PeerJoined(info.into_protocol()),
            ServerEventInput::PeerLeft(user_id) => ServerMessage::PeerLeft(PeerLeftPayload {
                user_id: user_id.into_protocol("peer-"),
            }),
            ServerEventInput::Broadcast(broadcast) => {
                ServerMessage::Broadcast(broadcast.into_protocol())
            }
            ServerEventInput::RecordingChange(update) => {
                ServerMessage::RecordingChange(update.into_protocol())
            }
            ServerEventInput::Request(request) => {
                self.server_requests += 1;
                return ServerEnvelope::Request {
                    request_id: RequestId::new(self.server_requests.to_string()),
                    request: request.into_protocol(),
                };
            }
            ServerEventInput::Response { request, response } => {
                return ServerEnvelope::Response {
                    response_to: self.pending_request(request).map_or_else(
                        || RequestId::new(UNKNOWN_REQUEST_ID),
                        |(request_id, _)| request_id.clone(),
                    ),
                    response: response.into_protocol(),
                };
            }
        })
    }

    fn timer_id(&self, timer: TimerInput) -> u32 {
        match timer {
            TimerInput::Recovery => RECOVERY_TIMER_ID,
            TimerInput::BatchFlush => TIMER_ID_BATCH_FLUSH,
            TimerInput::RequestTimeout(index) => self
                .pending_request(index)
                .map_or(INVALID_TIMER_ID, |(_, timer)| *timer),
            TimerInput::Invalid => INVALID_TIMER_ID,
        }
    }

    fn pending_request(&self, index: u8) -> Option<(&RequestId, &u32)> {
        let pending = &self.host.pending_requests;
        pending
            .iter()
            .nth(usize::from(index).checked_rem(pending.len())?)
    }
}

fn arbitrary_vec<'a, T: Arbitrary<'a>>(
    u: &mut Unstructured<'a>,
    max_len: usize,
) -> Result<Vec<T>, Error> {
    let len = u.int_in_range(0..=max_len)?;
    let mut values = Vec::with_capacity(len);
    for _ in 0..len {
        values.push(u.arbitrary()?);
    }
    Ok(values)
}

impl WelcomeInput {
    fn into_protocol(self) -> WelcomePayload {
        WelcomePayload {
            features: self.features.into_protocol(),
            recording: self.recording.into_protocol(),
            peers: self
                .peers
                .into_iter()
                .map(PeerSnapshotInput::into_protocol)
                .collect(),
        }
    }
}

impl FeatureFlagsInput {
    fn into_protocol(self) -> AvailableFeatures {
        AvailableFeatures {
            rtc: self.rtc,
            transcription: self.transcription,
            audio_recording: self.audio_recording,
            video_recording: self.video_recording,
        }
    }
}

impl PeerSnapshotInput {
    fn into_protocol(self) -> PeerSnapshot {
        PeerSnapshot {
            user_id: self.user_id.into_protocol("peer-"),
            info: self.info.into_protocol(),
        }
    }
}

impl TrackBindingsInput {
    fn into_protocol(self) -> Vec<TrackBinding> {
        self.bindings
            .into_iter()
            .map(TrackBindingInput::into_protocol)
            .collect()
    }
}

impl TrackBindingInput {
    fn into_protocol(self) -> TrackBinding {
        TrackBinding {
            mid: self.mid.prefixed("mid-"),
            user_id: self.user_id.into_protocol("peer-"),
            stream_type: self.stream_type.into_protocol(),
            active: self.active,
        }
    }
}

impl PeerInfoInput {
    fn into_protocol(self) -> PeerInfoPayload {
        PeerInfoPayload {
            user_id: self.user_id.into_protocol("peer-"),
            info: self.info.into_protocol(),
        }
    }
}

impl BroadcastInput {
    fn into_protocol(self) -> ServerBroadcastPayload {
        ServerBroadcastPayload {
            sender_id: self.sender_id.into_protocol("peer-"),
            message: self.message.into_protocol(),
        }
    }
}

impl RecordingStateUpdateInput {
    fn into_protocol(self) -> RecordingStateUpdate {
        RecordingStateUpdate {
            state: self.state.into_protocol(),
            stop_code: self.stop_code.map(StopCodeInput::into_protocol),
        }
    }
}

impl ServerRequestInput {
    fn into_protocol(self) -> ServerRequest {
        match self {
            Self::Offer(label) => ServerRequest::Offer(SessionDescriptionPayload {
                sdp: label.into_sdp("offer-"),
                upload_slots: Vec::new(),
            }),
            Self::Renegotiate(label) => ServerRequest::Renegotiate(SessionDescriptionPayload {
                sdp: label.into_sdp("renegotiate-"),
                upload_slots: Vec::new(),
            }),
        }
    }
}

impl ServerResponseInput {
    fn into_protocol(self) -> ServerResponse {
        match self {
            Self::StartRecording { ok } => {
                ServerResponse::StartRecording(RecordingActionResult { ok })
            }
            Self::StopRecording { ok } => {
                ServerResponse::StopRecording(RecordingActionResult { ok })
            }
        }
    }
}

impl SessionIdInput {
    fn into_protocol(self, prefix: &str) -> UserId {
        match self {
            Self::Integer(value) => UserId::Integer(i64::from(value)),
            Self::String(value) => UserId::String(value.prefixed(prefix)),
        }
    }
}

impl StreamTypeInput {
    fn into_protocol(self) -> StreamType {
        match self {
            Self::Audio => StreamType::Audio,
            Self::Camera => StreamType::Camera,
            Self::Screen => StreamType::Screen,
        }
    }
}

impl SessionInfoInput {
    fn into_protocol(self) -> UserInfo {
        UserInfo {
            is_talking: self.is_talking,
            is_featured: self.is_featured,
            is_camera_on: self.is_camera_on,
            is_screen_sharing_on: self.is_screen_sharing_on,
            is_self_muted: self.is_self_muted,
            is_deaf: self.is_deaf,
            is_raising_hand: self.is_raising_hand,
        }
    }
}

impl RecordingStateInput {
    fn into_protocol(self) -> RecordingState {
        RecordingState {
            recording: self.recording,
            audio: self.audio,
            transcription: self.transcription,
            video: self.video,
        }
    }
}

impl StopCodeInput {
    fn into_protocol(self) -> StopCode {
        match self {
            Self::UserRequest => StopCode::UserRequest,
            Self::ChannelClosed => StopCode::ChannelClosed,
            Self::RecordingTimeout => StopCode::RecordingTimeout,
            Self::RecordingFailed => StopCode::RecordingFailed,
            Self::DiskSpaceExhausted => StopCode::DiskSpaceExhausted,
        }
    }
}

impl JsonPayloadInput {
    fn into_protocol(self) -> Value {
        match self {
            Self::Bool(value) => Value::Bool(value),
            Self::Number(value) => Value::Number(serde_json::Number::from(u64::from(value))),
            Self::Text(value) => Value::String(value.prefixed("msg-")),
            Self::Tagged { kind, value } => serde_json::json!({
                "kind": kind.prefixed("kind-"),
                "value": value,
            }),
        }
    }
}

impl RecordingOptionsInput {
    fn into_protocol(self) -> RecordingOptions {
        RecordingOptions {
            audio: self.audio,
            video: self.video,
            transcription: self.transcription,
        }
    }
}

impl Label {
    fn prefixed(&self, prefix: &str) -> String {
        format!("{prefix}{}", self.0)
    }

    fn into_sdp(self, prefix: &str) -> String {
        format!("v=0\r\ns={}\r\n", self.prefixed(prefix))
    }
}

impl CloseInput {
    fn code(self) -> u16 {
        match self {
            Self::Clean => u16::from(WebSocketCloseCode::Clean),
            Self::Leaving => u16::from(WebSocketCloseCode::Leaving),
            Self::ProtocolError => u16::from(WebSocketCloseCode::ProtocolError),
            Self::Error => u16::from(WebSocketCloseCode::Error),
            Self::AuthFailed => u16::from(WebSocketCloseCode::AuthFailed),
            Self::AuthTimeout => u16::from(WebSocketCloseCode::AuthTimeout),
            Self::Kicked => u16::from(WebSocketCloseCode::Kicked),
            Self::RoomFull => u16::from(WebSocketCloseCode::RoomFull),
        }
    }
}
