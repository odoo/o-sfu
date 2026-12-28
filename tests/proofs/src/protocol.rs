//! Client signaling and timer lifecycle specification.
//!
//! Part of the [o-sfu specification index](crate).
//!
//! [`ProtocolCore`] is the client signaling state machine. Hosts manage the
//! WebSocket, peer connection and timers, execute returned [`Command`] batches and
//! report events. Commands for missing resources break browser sessions and leaked
//! recovery timers reconnect ended calls.
//!
//! ```text
//! Disconnected | Closed | Recovering
//!   `-- connect                     --> Connecting, new intent and credentials
//!
//! Connecting
//!   |-- socket opens                --> sends auth
//!   `-- Welcome                     --> Authenticated, replays subscriptions and info
//!
//! Authenticated
//!   |-- Offer, then its answer      --> unchanged, opens the peer connection
//!   `-- transport ready, no Offer pending
//!                                   --> Connected, replays publications
//!
//! Connected
//!   `-- Renegotiate, then its answer --> unchanged
//!
//! Connecting | Authenticated | Connected
//!   |-- socket lost                 --> Recovering, keeps intent and credentials
//!   `-- forbidden envelope          --> CloseWebSocket(1002), then Closed
//!
//! Recovering
//!   |-- recovery timer              --> Connecting, same credentials
//!   `-- any envelope                --> CloseWebSocket(1002), unchanged without a socket
//!
//! any state with an attempt
//!   |-- terminal close code         --> Closed
//!   `-- disconnect                  --> Disconnected
//! ```
//!
//! Host resources between batches:
//!
//! | State | WebSocket | Peer connection | Scheduled timers |
//! | --- | --- | --- | --- |
//! | `Disconnected`, `Closed` | closed | closed | none |
//! | `Connecting` | connecting or open | closed | none |
//! | `Authenticated` | open | open once offered | flush, request timeouts |
//! | `Connected` | open | open | flush, request timeouts |
//! | `Recovering` | closed | closed | recovery |
//!
//! Timer identifiers by [`ProtocolCore`] component:
//!
//! | Identifier | Component | Scheduled on |
//! | --- | --- | --- |
//! | [`RECOVERY_TIMER_ID`] (`1`) | connection recovery | socket loss |
//! | `2` | outbound batch flush | initial queued envelope |
//! | `10_000` and higher | recording request timeouts | [`Command::BeginPendingRequest`] |
//!
//! # Assumptions
//!
//! - Hosts execute batches before reporting other events and report socket closure
//!   immediately after [`Command::CloseWebSocket`] closes an active socket.
//! - Hosts use a single socket and detach replaced sockets. Connecting sockets
//!   cannot deliver frames. Other events, including late frames after socket
//!   closure, can occur or repeat in all states.
//! - Transport readiness requires an open peer connection.
//!
//! # Bounds
//!
//! - Maximum of 2 recording requests per core and 2 queued envelopes. Reconnects
//!   are unbounded because retry backoff has a 30 second maximum.
//! - Frames contain a single envelope or end with a negotiation request after
//!   `Welcome`, after `Tracks` and a response or after an identical request.
//! - Payloads and negotiation identifiers are fixed samples. Responses always
//!   include `ok: true`.
//! - Socket losses without a terminal close code use 1006. Timer events use only
//!   identifiers that the core schedules within these bounds.
//! - Intent includes a single stream, subscription and info update. Track snapshots
//!   use the same MID for 2 peers.
//!
//! # Exclusions
//!
//! - Payload decoding, partial intent merging and full batch flushes.
//! - Server messages without core state changes, except recording changes.
//! - Elapsed time. Scheduled timers can fire in any order.
//! - Browser, network and server behavior.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    mem,
};

use o_sfu_protocol::{
    host::{
        Command, ConnectionState, NegotiationKind, PendingRequest, ProtocolCore, ProtocolEvent,
        RECOVERY_TIMER_ID,
        test_support::{Socket, VirtualHost},
    },
    wire::{RecordingOptions, RecordingStateUpdate, RequestId, WebSocketCloseCode},
};

/// Reference signaling state.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
struct Model {
    phase: Phase,
    /// Arguments for retries.
    credentials: Option<Credentials>,
    /// Socket losses after the latest welcome, limited to the maximum backoff.
    lost_sockets: usize,
    /// Queued envelopes. Non-empty queues require a scheduled flush timer.
    queue: Vec<String>,
    /// Requests started by this core, including previous connections.
    requests: u32,
    /// Unsettled requests in start order.
    pending: Vec<Request>,
    /// Whether the latest track snapshot includes connected peers.
    tracks: bool,
    intent: Intent,
    /// Whether the host received welcome features and recording state.
    welcomed: bool,
}

/// Client calls replayed after reconnecting.
///
/// Terminal closes preserve intent until [`Event::Connect`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
struct Intent {
    publishes: bool,
    subscribes: bool,
    has_info: bool,
}

/// Connection state, including socket and negotiation progress.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
enum Phase {
    #[default]
    Disconnected,
    Connecting {
        socket_open: bool,
    },
    Authenticated(Offer),
    Connected {
        renegotiating: bool,
    },
    Recovering,
    Closed,
}

/// Initial negotiation progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Offer {
    Expected,
    Pending,
    Answered,
}

/// Distinct arguments for [`ProtocolCore::connect`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Credentials {
    First,
    Second,
}

/// Recording request with a sequential index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Request {
    index: u32,
    action: Recording,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Recording {
    Start,
    Stop,
}

/// Host event or client call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    Connect(Credentials),
    Disconnect,
    SocketOpened,
    SocketClosed(u16),
    TimerFired(u32),
    TransportReady,
    /// Answer to the `answered` request using `kind`, including mismatches.
    Answer {
        answered: NegotiationKind,
        kind: NegotiationKind,
    },
    Publish(bool),
    Subscribe,
    UpdateInfo,
    Broadcast,
    Record(Recording),
    Frame(&'static [Envelope]),
}

/// Server envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Envelope {
    Welcome,
    Tracks,
    PeerLeft(i64),
    RecordingChange,
    Negotiate(NegotiationKind),
    Response(Request),
}

/// Production core and host with the corresponding [`Model`].
#[doc(hidden)] // Rustdoc excludes `VirtualHost` pages.
#[derive(Debug, Clone, Default)]
struct World {
    core: ProtocolCore,
    host: VirtualHost,
    model: Model,
}

/// Exhaustive finite-model proof for [`ProtocolCore`] using breadth-first search.
///
/// Applies [`Event`] values within the [bounds](self#bounds) to all reachable
/// [`Model`] states. Each step compares commands with [`Model::apply`] and host
/// state with `Model::snapshot`, and `VirtualHost::execute` validates resource use.
/// Equal models require equal [`ProtocolCore`] values, so states require only a
/// single visit. Failures include the shortest event sequence.
#[cfg_attr(test, test)]
fn proves_signaling_matches_reference_model() {
    let events = support::events();
    let mut visits = vec![support::Visit::default()];
    let mut seen = HashMap::from([(Model::default(), 0)]);
    let mut unreached = support::WITNESSES.to_vec();
    let mut next = 0;
    while let Some(world) = visits.get(next).map(|visit| visit.world.clone()) {
        for &event in events.iter().filter(|event| world.model.admits(**event)) {
            let after = world.step(event).unwrap_or_else(|violation| {
                panic!("{violation}\n{}", support::trace(&visits, next, event))
            });
            unreached.retain(|(_, reached)| !reached(&world.model, event, &after.model));
            if let Some(known) = seen.get(&after.model).and_then(|index| visits.get(*index)) {
                assert!(
                    known.world.core == after.core,
                    "the core keeps state outside its model: {:#?}\n{:#?}\n{}",
                    known.world.core,
                    after.core,
                    support::trace(&visits, next, event)
                );
                continue;
            }
            seen.insert(after.model.clone(), visits.len());
            visits.push(support::Visit {
                world: after,
                cause: Some((next, event)),
            });
        }
        next += 1;
    }
    let unreached: Vec<_> = unreached.iter().map(|(label, _)| label).collect();
    assert!(unreached.is_empty(), "never reached: {unreached:?}");
}

impl Model {
    /// Returns expected commands for `event`.
    fn apply(&mut self, event: Event) -> Vec<Command> {
        let mut out = Vec::new();
        match event {
            Event::Connect(credentials) => self.connect(credentials, &mut out),
            Event::Disconnect => self.disconnect(&mut out),
            Event::SocketOpened => {
                if let Phase::Connecting { socket_open } = &mut self.phase {
                    *socket_open = true;
                    let auth = self.credentials.map(Credentials::auth);
                    self.send_now(auth, &mut out);
                }
            }
            Event::SocketClosed(close_code) => self.lose_socket(close_code, &mut out),
            Event::TimerFired(id) => self.fire_timer(id, &mut out),
            Event::TransportReady => {
                if self.phase == Phase::Authenticated(Offer::Answered) {
                    let renegotiating = false;
                    self.enter(Phase::Connected { renegotiating }, None, &mut out);
                    if self.intent.publishes {
                        self.send_now([support::publish(true)], &mut out);
                    }
                }
            }
            Event::Answer { answered, kind } => {
                if answered == kind && self.negotiate(kind, true) {
                    self.send_now([support::answer(kind)], &mut out);
                }
            }
            Event::Publish(active) => {
                self.intent.publishes = active;
                if matches!(self.phase, Phase::Connected { .. }) {
                    self.enqueue(support::publish(active), &mut out);
                }
            }
            Event::Subscribe => {
                self.intent.subscribes = true;
                self.enqueue(support::SUBSCRIBE.to_owned(), &mut out);
            }
            Event::UpdateInfo => {
                self.intent.has_info = true;
                self.enqueue(support::INFO.to_owned(), &mut out);
            }
            Event::Broadcast => self.enqueue(support::BROADCAST.to_owned(), &mut out),
            Event::Record(action) => {
                if self.phase.is_joined() {
                    let index = self.requests;
                    let request = Request { index, action };
                    self.requests += 1;
                    self.pending.push(request);
                    out.push(request.begin());
                    self.enqueue(request.json(), &mut out);
                }
            }
            Event::Frame(envelopes) => {
                let unchanged = self.clone();
                let accepted = envelopes
                    .iter()
                    .all(|envelope| self.receive(*envelope, &mut out));
                if !accepted {
                    *self = unchanged;
                    out = vec![support::close_socket(WebSocketCloseCode::ProtocolError)];
                }
            }
        }
        out
    }

    fn connect(&mut self, credentials: Credentials, out: &mut Vec<Command>) {
        match self.phase {
            Phase::Disconnected | Phase::Closed => {}
            Phase::Recovering => out.push(support::cancel(RECOVERY_TIMER_ID)),
            Phase::Connecting { .. } | Phase::Authenticated(_) | Phase::Connected { .. } => return,
        }
        *self = Self {
            credentials: Some(credentials),
            requests: self.requests,
            ..Self::default()
        };
        out.extend(support::reset_announcements());
        self.enter(Phase::Connecting { socket_open: false }, None, out);
        out.push(credentials.connect());
    }

    fn disconnect(&mut self, out: &mut Vec<Command>) {
        if matches!(self.phase, Phase::Disconnected | Phase::Closed) {
            return;
        }
        out.push(support::cancel(RECOVERY_TIMER_ID));
        self.abandon_session(out);
        *self = Self {
            requests: self.requests,
            ..Self::default()
        };
        out.push(support::close_socket(WebSocketCloseCode::Clean));
        out.push(Command::ClosePeerConnection);
        out.extend(support::reset_announcements());
        self.enter(Phase::Disconnected, None, out);
    }

    fn lose_socket(&mut self, close_code: u16, out: &mut Vec<Command>) {
        let terminal = support::TERMINAL_CLOSES
            .into_iter()
            .find(|(terminal, _)| u16::from(*terminal) == close_code);
        match (self.phase, terminal) {
            (Phase::Disconnected | Phase::Closed, _) | (Phase::Recovering, None) => {}
            (_, Some((_, cause))) => {
                self.abandon_session(out);
                *self = Self {
                    requests: self.requests,
                    intent: self.intent,
                    ..Self::default()
                };
                out.push(support::cancel(RECOVERY_TIMER_ID));
                out.push(Command::ClosePeerConnection);
                out.extend(support::reset_announcements());
                self.enter(Phase::Closed, cause, out);
            }
            (_, None) => {
                self.abandon_session(out);
                out.push(Command::ClosePeerConnection);
                self.enter(Phase::Recovering, None, out);
                let retry_ms = support::RETRY_MS.get(self.lost_sockets).copied();
                out.extend(retry_ms.map(|ms| support::schedule(RECOVERY_TIMER_ID, ms)));
                self.lost_sockets = (self.lost_sockets + 1).min(support::RETRY_MS.len() - 1);
            }
        }
    }

    fn fire_timer(&mut self, id: u32, out: &mut Vec<Command>) {
        if id == RECOVERY_TIMER_ID && self.phase == Phase::Recovering {
            self.enter(Phase::Connecting { socket_open: false }, None, out);
            out.extend(self.credentials.map(Credentials::connect));
        } else if id == support::FLUSH_TIMER_ID {
            out.extend(support::send(&mem::take(&mut self.queue)));
        } else if let Some(request) = self.settle(|request| request.timeout() == id) {
            out.push(request.reject("bus request timed out"));
        }
    }

    /// Applies a server envelope. Returns `false` for protocol violations.
    fn receive(&mut self, envelope: Envelope, out: &mut Vec<Command>) -> bool {
        match (envelope, self.phase) {
            (_, Phase::Disconnected | Phase::Closed) => {}
            (Envelope::Welcome, Phase::Connecting { .. }) => {
                self.lost_sockets = 0;
                self.welcomed = true;
                out.extend(support::announcements(
                    support::features(),
                    support::recording(),
                ));
                self.enter(Phase::Authenticated(Offer::Expected), None, out);
                out.push(support::emit(ProtocolEvent::PeerSnapshot {
                    peers: vec![support::peer()],
                }));
                let subscription = self.intent.subscribes.then_some(support::SUBSCRIBE);
                let info = self.intent.has_info.then_some(support::INFO);
                let replayed = subscription.into_iter().chain(info).map(str::to_owned);
                self.send_now(replayed, out);
            }
            (_, Phase::Connecting { .. } | Phase::Recovering) => return false,
            (Envelope::Negotiate(kind), _) => {
                if !self.negotiate(kind, false) {
                    return false;
                }
                out.push(Command::ApplyNegotiation {
                    request_id: RequestId::new(support::negotiation_id(kind)),
                    kind,
                    sdp: support::OFFER_SDP.to_owned(),
                    upload_slots: Vec::new(),
                });
            }
            (Envelope::Welcome, _) => {}
            (Envelope::Tracks, _) => {
                self.tracks = true;
                out.push(support::track_snapshot(support::bindings()));
            }
            (Envelope::PeerLeft(peer), _) => {
                self.tracks &= peer != support::BOUND_PEER;
                let user_id = peer.into();
                out.push(support::emit(ProtocolEvent::PeerLeft { user_id }));
            }
            (Envelope::RecordingChange, _) => {
                let state = support::recording();
                out.push(Command::SetRecordingState {
                    state: state.clone(),
                });
                let stop_code = None;
                let state = RecordingStateUpdate { state, stop_code };
                out.push(support::emit(ProtocolEvent::RecordingStateChanged {
                    state,
                }));
            }
            (Envelope::Response(response), _) => {
                let settled = self.settle(|request| *request == response);
                out.extend(settled.map(Request::complete));
            }
        }
        true
    }

    /// Updates negotiation state. Returns `false` for invalid transitions.
    fn negotiate(&mut self, kind: NegotiationKind, answer: bool) -> bool {
        let next = match (kind, self.phase, answer) {
            (
                NegotiationKind::Offer,
                Phase::Authenticated(Offer::Expected | Offer::Answered),
                false,
            ) => Phase::Authenticated(Offer::Pending),
            (NegotiationKind::Offer, Phase::Authenticated(Offer::Pending), true) => {
                Phase::Authenticated(Offer::Answered)
            }
            (NegotiationKind::Renegotiate, Phase::Connected { renegotiating }, _)
                if renegotiating == answer =>
            {
                Phase::Connected {
                    renegotiating: !answer,
                }
            }
            _ => return false,
        };
        self.phase = next;
        true
    }

    /// Discards session work using production command order.
    fn abandon_session(&mut self, out: &mut Vec<Command>) {
        if !mem::take(&mut self.queue).is_empty() {
            out.push(support::cancel(support::FLUSH_TIMER_ID));
        }
        let pending = mem::take(&mut self.pending);
        out.extend(
            pending
                .into_iter()
                .map(|request| request.reject("bus closed")),
        );
        if mem::take(&mut self.tracks) {
            out.push(support::track_snapshot(Vec::new()));
        }
    }

    fn settle(&mut self, matches: impl Fn(&Request) -> bool) -> Option<Request> {
        let index = self.pending.iter().position(matches)?;
        Some(self.pending.remove(index))
    }

    /// Adds `envelope` to the queue. Ignored before welcome.
    fn enqueue(&mut self, envelope: String, out: &mut Vec<Command>) {
        if !self.phase.is_joined() {
            return;
        }
        if self.queue.is_empty() {
            out.push(support::schedule(support::FLUSH_TIMER_ID, 100));
        }
        self.queue.push(envelope);
    }

    /// Flushes queued envelopes, including `envelopes`.
    fn send_now(&mut self, envelopes: impl IntoIterator<Item = String>, out: &mut Vec<Command>) {
        let mut batch = mem::take(&mut self.queue);
        if !batch.is_empty() {
            out.push(support::cancel(support::FLUSH_TIMER_ID));
        }
        batch.extend(envelopes);
        out.extend(support::send(&batch));
    }

    fn enter(&mut self, phase: Phase, cause: Option<&str>, out: &mut Vec<Command>) {
        self.phase = phase;
        out.push(Command::EmitStateChange {
            state: phase.state(),
            cause: cause.map(str::to_owned),
        });
    }

    /// Expected host state between batches.
    ///
    /// [`ProtocolCore`] fields are private. The proof compares host state and
    /// requires equal cores for equal models.
    #[doc(hidden)] // Rustdoc excludes `VirtualHost` pages.
    fn snapshot(&self) -> VirtualHost {
        let (socket, peer_connection_open) = match self.phase {
            Phase::Disconnected | Phase::Recovering | Phase::Closed => (Socket::Closed, false),
            Phase::Connecting { socket_open: false } => (Socket::Connecting, false),
            Phase::Connecting { socket_open: true } => (Socket::Open, false),
            Phase::Authenticated(offer) => (Socket::Open, offer != Offer::Expected),
            Phase::Connected { .. } => (Socket::Open, true),
        };
        let pending_requests: BTreeMap<_, _> = self
            .pending
            .iter()
            .map(|request| (request.id(), request.timeout()))
            .collect();
        let mut timers: BTreeSet<_> = pending_requests.values().copied().collect();
        timers.extend((self.phase == Phase::Recovering).then_some(RECOVERY_TIMER_ID));
        timers.extend((!self.queue.is_empty()).then_some(support::FLUSH_TIMER_ID));
        let mut host = VirtualHost {
            state: self.phase.state(),
            socket,
            peer_connection_open,
            timers,
            pending_requests,
            ..VirtualHost::default()
        };
        if self.welcomed {
            host.features = support::features();
            host.recording = support::recording();
        }
        host
    }

    /// Checks chapter assumptions and bounds for `event`.
    fn admits(&self, event: Event) -> bool {
        let joined = self.phase.is_joined();
        let has_room = self.queue.len() < support::MAX_QUEUED;
        match event {
            Event::Frame(_) => self.phase != Phase::Connecting { socket_open: false },
            Event::Publish(_) => has_room || !matches!(self.phase, Phase::Connected { .. }),
            Event::Subscribe | Event::UpdateInfo | Event::Broadcast => has_room || !joined,
            Event::Record(_) => (has_room && self.requests < support::MAX_REQUESTS) || !joined,
            Event::Connect(_)
            | Event::Disconnect
            | Event::SocketOpened
            | Event::SocketClosed(_)
            | Event::TimerFired(_)
            | Event::TransportReady
            | Event::Answer { .. } => true,
        }
    }
}

impl Phase {
    const fn state(self) -> ConnectionState {
        match self {
            Self::Disconnected => ConnectionState::Disconnected,
            Self::Connecting { .. } => ConnectionState::Connecting,
            Self::Authenticated(_) => ConnectionState::Authenticated,
            Self::Connected { .. } => ConnectionState::Connected,
            Self::Recovering => ConnectionState::Recovering,
            Self::Closed => ConnectionState::Closed,
        }
    }

    const fn is_joined(self) -> bool {
        matches!(self, Self::Authenticated(_) | Self::Connected { .. })
    }
}

impl Credentials {
    const fn arguments(self) -> (&'static str, &'static str, Option<&'static str>) {
        match self {
            Self::First => ("wss://first", "jwt-1", None),
            Self::Second => ("wss://second", "jwt-2", Some("room-2")),
        }
    }

    fn connect(self) -> Command {
        Command::Connect {
            url: self.arguments().0.to_owned(),
        }
    }

    fn auth(self) -> String {
        let (_, jwt, room) = self.arguments();
        let channel = room.map_or_else(String::new, |room| format!(r#""channel":"{room}","#));
        format!(
            r#"{{"t":"auth","p":{{{channel}"jwt":"{jwt}","midReuse":true,"uploadDemand":true}}}}"#
        )
    }
}

impl Request {
    fn id(self) -> RequestId {
        RequestId::new(self.index.to_string())
    }

    const fn timeout(self) -> u32 {
        support::FIRST_TIMEOUT_TIMER_ID + self.index
    }

    fn begin(self) -> Command {
        Command::BeginPendingRequest {
            request: PendingRequest {
                request_id: self.id(),
                timeout_timer_id: self.timeout(),
                timeout_ms: 5_000,
            },
        }
    }

    fn complete(self) -> Command {
        Command::CompletePendingRequest {
            request_id: self.id(),
            timeout_timer_id: self.timeout(),
            ok: true,
        }
    }

    fn reject(self, error: &str) -> Command {
        Command::RejectPendingRequest {
            request_id: self.id(),
            timeout_timer_id: self.timeout(),
            error: error.to_owned(),
        }
    }

    fn json(self) -> String {
        let index = self.index;
        match self.action {
            Recording::Start => format!(r#"{{"t":"startrecording","p":{{}},"q":"{index}"}}"#),
            Recording::Stop => format!(r#"{{"t":"stoprecording","q":"{index}"}}"#),
        }
    }
}

impl Envelope {
    fn json(self) -> String {
        match self {
            Self::Welcome => support::WELCOME.to_owned(),
            Self::Tracks => support::TRACKS.to_owned(),
            Self::PeerLeft(peer) => format!(r#"{{"t":"peerleft","p":{{"sessionId":{peer}}}}}"#),
            Self::RecordingChange => support::RECORDING_CHANGE.to_owned(),
            Self::Negotiate(kind) => {
                let (id, sdp) = (support::negotiation_id(kind), support::OFFER_SDP);
                format!(r#"{{"t":"{id}","q":"{id}","p":{{"sdp":"{sdp}"}}}}"#)
            }
            Self::Response(Request { index, action }) => {
                let tag = match action {
                    Recording::Start => "startrecording",
                    Recording::Stop => "stoprecording",
                };
                format!(r#"{{"t":"{tag}","r":"{index}","p":{{"ok":true}}}}"#)
            }
        }
    }
}

impl World {
    /// Executes `event` and resulting socket closes in production and model state.
    fn step(&self, event: Event) -> Result<Self, String> {
        let mut after = self.clone();
        let mut next = Some(event);
        while let Some(event) = next {
            let expected = after.model.apply(event);
            let commands = after.deliver(event);
            if commands != expected {
                return Err(format!(
                    "{event:?} returned {commands:#?}, expected {expected:#?}"
                ));
            }
            // Socket closes reset state, which would hide changes from rejected frames.
            if after.model == self.model && after.core != self.core {
                return Err(format!(
                    "{event:?} changed {:#?} to {:#?}",
                    self.core, after.core
                ));
            }
            next = after
                .host
                .execute(&commands, after.core.state())?
                .map(Event::SocketClosed);
        }
        let expected = after.model.snapshot();
        if after.host == expected {
            Ok(after)
        } else {
            Err(format!("host is {:#?}, expected {expected:#?}", after.host))
        }
    }

    fn deliver(&mut self, event: Event) -> Vec<Command> {
        let Self { core, host, .. } = self;
        match event {
            Event::Connect(credentials) => {
                let (url, jwt, room) = credentials.arguments();
                core.connect(url, jwt, room.map(str::to_owned))
            }
            Event::Disconnect => core.disconnect(),
            Event::SocketOpened => host.on_ws_open(core),
            Event::SocketClosed(close_code) => host.on_ws_close(core, close_code),
            Event::TimerFired(id) => host.on_timer(core, id),
            Event::TransportReady => host.on_transport_ready(core),
            Event::Answer { answered, kind } => core.submit_negotiation_answer(
                &RequestId::new(support::negotiation_id(answered)),
                kind,
                support::ANSWER_SDP,
            ),
            Event::Publish(active) => core.publish(support::STREAM, active),
            Event::Subscribe => core.subscribe(support::BOUND_PEER.into(), support::download()),
            Event::UpdateInfo => core.update_info(support::info()),
            Event::Broadcast => core.broadcast(support::MESSAGE.into()),
            Event::Record(Recording::Start) => core.start_recording(RecordingOptions::default()),
            Event::Record(Recording::Stop) => core.stop_recording(),
            Event::Frame(envelopes) => {
                let envelopes: Vec<_> = envelopes.iter().map(|envelope| envelope.json()).collect();
                core.on_ws_message(&support::frame(&envelopes))
            }
        }
    }
}

#[doc(hidden)]
mod support {
    use o_sfu_protocol::{
        host::{Command, ConnectionState, NegotiationKind, ProtocolEvent, RECOVERY_TIMER_ID},
        wire::{
            AvailableFeatures, DownloadStates, PeerSnapshot, RecordingState, StreamType,
            TrackBinding, UserInfo, WebSocketCloseCode,
        },
    };

    use super::{Credentials, Envelope, Event, Model, Offer, Phase, Recording, Request, World};

    pub(super) const MAX_REQUESTS: u32 = 2;
    pub(super) const MAX_QUEUED: usize = 2;
    pub(super) const FLUSH_TIMER_ID: u32 = 2;
    pub(super) const FIRST_TIMEOUT_TIMER_ID: u32 = 10_000;
    pub(super) const RETRY_MS: [u32; 10] = [
        1_000, 1_500, 2_250, 3_375, 5_062, 7_593, 11_389, 17_083, 25_624, 30_000,
    ];
    const LOST_SOCKET: u16 = 1006;
    pub(super) const TERMINAL_CLOSES: [(WebSocketCloseCode, Option<&str>); 4] = [
        (WebSocketCloseCode::ProtocolError, None),
        (WebSocketCloseCode::AuthFailed, Some("auth_failed")),
        (WebSocketCloseCode::Kicked, Some("kicked")),
        (WebSocketCloseCode::RoomFull, Some("full")),
    ];

    /// Replaced by [`BOUND_PEER`] in track snapshots with the same MID.
    const SHADOWED_PEER: i64 = 1;
    pub(super) const BOUND_PEER: i64 = 2;
    pub(super) const STREAM: StreamType = StreamType::Camera;
    pub(super) const MESSAGE: &str = "hi";
    pub(super) const OFFER_SDP: &str = "remote";
    pub(super) const ANSWER_SDP: &str = "local";
    pub(super) const SUBSCRIBE: &str = r#"{"t":"subscribe","p":{"audio":true,"sessionId":2}}"#;
    pub(super) const INFO: &str = r#"{"t":"info","p":{"isSelfMuted":true}}"#;
    pub(super) const BROADCAST: &str = r#"{"t":"broadcast","p":{"message":"hi"}}"#;
    pub(super) const RECORDING_CHANGE: &str =
        r#"{"t":"recordingchange","p":{"state":{"recording":true}}}"#;
    pub(super) const WELCOME: &str = concat!(
        r#"{"t":"welcome","p":{"features":{"rtc":true,"transcription":false,"#,
        r#""audioRecording":true,"videoRecording":false},"recording":{"recording":true},"#,
        r#""peers":[{"sessionId":2,"info":{"isSelfMuted":true}}]}}"#,
    );
    pub(super) const TRACKS: &str = concat!(
        r#"{"t":"tracks","p":[{"mid":"0","sessionId":1,"type":"camera","active":true},"#,
        r#"{"mid":"0","sessionId":2,"type":"camera","active":true}]}"#,
    );

    const START: Envelope = Envelope::Response(Request {
        index: 0,
        action: Recording::Start,
    });
    const STOP: Envelope = Envelope::Response(Request {
        index: 0,
        action: Recording::Stop,
    });
    const SECOND_START: Envelope = Envelope::Response(Request {
        index: 1,
        action: Recording::Start,
    });
    const SECOND_STOP: Envelope = Envelope::Response(Request {
        index: 1,
        action: Recording::Stop,
    });
    const OFFER: Envelope = Envelope::Negotiate(NegotiationKind::Offer);
    const RENEGOTIATE: Envelope = Envelope::Negotiate(NegotiationKind::Renegotiate);
    const FRAMES: &[&[Envelope]] = &[
        &[Envelope::Welcome],
        &[Envelope::Tracks],
        &[Envelope::PeerLeft(SHADOWED_PEER)],
        &[Envelope::PeerLeft(BOUND_PEER)],
        &[Envelope::RecordingChange],
        &[OFFER],
        &[RENEGOTIATE],
        &[START],
        &[STOP],
        &[SECOND_START],
        &[SECOND_STOP],
        &[Envelope::Welcome, OFFER],
        &[Envelope::Welcome, RENEGOTIATE],
        &[Envelope::Tracks, START, OFFER],
        &[Envelope::Tracks, START, RENEGOTIATE],
        &[OFFER, OFFER],
        &[RENEGOTIATE, RENEGOTIATE],
    ];

    type Witness = (&'static str, fn(&Model, Event, &Model) -> bool);

    /// Required transitions to prevent vacuous proofs.
    pub(super) const WITNESSES: [Witness; 13] = [
        ("disconnected", |before, event, after| {
            event == Event::Disconnect
                && before.phase != Phase::Disconnected
                && after.phase == Phase::Disconnected
        }),
        ("connecting", |_, _, after| {
            after.phase.state() == ConnectionState::Connecting
        }),
        ("authenticated", |_, _, after| {
            after.phase.state() == ConnectionState::Authenticated
        }),
        ("connected", |_, _, after| {
            after.phase.state() == ConnectionState::Connected
        }),
        ("recovering at the longest backoff", |before, _, after| {
            matches!(before.phase, Phase::Connecting { .. })
                && before.lost_sockets == RETRY_MS.len() - 1
                && after.phase == Phase::Recovering
        }),
        ("closed", |_, _, after| after.phase == Phase::Closed),
        ("offer", |_, _, after| {
            after.phase == Phase::Authenticated(Offer::Pending)
        }),
        ("renegotiation", |_, _, after| {
            after.phase
                == Phase::Connected {
                    renegotiating: true,
                }
        }),
        (
            "response settles one of two requests",
            |before, event, after| {
                matches!(event, Event::Frame([Envelope::Response(_)]))
                    && (before.pending.len(), after.pending.len()) == (2, 1)
            },
        ),
        (
            "timeout settles one of two requests",
            |before, event, after| {
                matches!(event, Event::TimerFired(_))
                    && (before.pending.len(), after.pending.len()) == (2, 1)
            },
        ),
        // This state also provides publication intent for the next check.
        (
            "retry replays subscriptions and info",
            |before, _, after| {
                before.lost_sockets > 0
                    && before.intent.subscribes
                    && before.intent.has_info
                    && before.intent.publishes
                    && after.phase == Phase::Authenticated(Offer::Expected)
            },
        ),
        ("readiness replays the publication", |before, event, _| {
            event == Event::TransportReady
                && before.intent.publishes
                && before.phase == Phase::Authenticated(Offer::Answered)
        }),
        (
            "forbidden envelope discards a batch",
            |before, event, after| {
                matches!(event, Event::Frame([Envelope::Tracks, START, _]))
                    && before.pending.contains(&Request {
                        index: 0,
                        action: Recording::Start,
                    })
                    && !before.tracks
                    && after.phase == Phase::Closed
            },
        ),
    ];

    #[derive(Default)]
    pub(super) struct Visit {
        pub(super) world: World,
        // Previous visit index and event.
        pub(super) cause: Option<(usize, Event)>,
    }

    pub(super) fn trace(visits: &[Visit], last: usize, event: Event) -> String {
        let mut lines = vec![format!("{event:?}")];
        let mut cursor = visits.get(last);
        while let Some(visit) = cursor {
            lines.push(format!("    {:?}", visit.world.model));
            cursor = visit.cause.and_then(|(previous, event)| {
                lines.push(format!("{event:?}"));
                visits.get(previous)
            });
        }
        lines.reverse();
        lines.join("\n")
    }

    pub(super) fn events() -> Vec<Event> {
        use NegotiationKind::{Offer, Renegotiate};
        let closes = TERMINAL_CLOSES.map(|(close_code, _)| close_code.into());
        let timers = [
            RECOVERY_TIMER_ID,
            FLUSH_TIMER_ID,
            FIRST_TIMEOUT_TIMER_ID,
            FIRST_TIMEOUT_TIMER_ID + 1,
        ];
        let answers = [
            (Offer, Offer),
            (Offer, Renegotiate),
            (Renegotiate, Offer),
            (Renegotiate, Renegotiate),
        ];
        let mut events = vec![
            Event::Connect(Credentials::First),
            Event::Connect(Credentials::Second),
            Event::Disconnect,
            Event::SocketOpened,
            Event::SocketClosed(LOST_SOCKET),
            Event::TransportReady,
            Event::Publish(true),
            Event::Publish(false),
            Event::Subscribe,
            Event::UpdateInfo,
            Event::Broadcast,
            Event::Record(Recording::Start),
            Event::Record(Recording::Stop),
        ];
        events.extend(closes.map(Event::SocketClosed));
        events.extend(timers.map(Event::TimerFired));
        events.extend(answers.map(|(answered, kind)| Event::Answer { answered, kind }));
        events.extend(FRAMES.iter().copied().map(Event::Frame));
        events
    }

    pub(super) fn frame(envelopes: &[String]) -> String {
        format!("[{}]", envelopes.join(","))
    }

    pub(super) fn send(envelopes: &[String]) -> Option<Command> {
        let frame = frame(envelopes);
        (!envelopes.is_empty()).then_some(Command::SendWebSocket { frame })
    }

    pub(super) const fn cancel(id: u32) -> Command {
        Command::CancelTimer { id }
    }

    pub(super) const fn schedule(id: u32, ms: u32) -> Command {
        Command::ScheduleTimer { id, ms }
    }

    pub(super) fn close_socket(close_code: WebSocketCloseCode) -> Command {
        Command::CloseWebSocket {
            code: close_code.into(),
        }
    }

    pub(super) fn reset_announcements() -> [Command; 2] {
        let features = AvailableFeatures {
            rtc: false,
            transcription: false,
            audio_recording: false,
            video_recording: false,
        };
        announcements(features, RecordingState::default())
    }

    pub(super) const fn announcements(
        features: AvailableFeatures,
        state: RecordingState,
    ) -> [Command; 2] {
        [
            Command::SetAvailableFeatures { features },
            Command::SetRecordingState { state },
        ]
    }

    pub(super) const fn emit(event: ProtocolEvent) -> Command {
        Command::EmitEvent { event }
    }

    pub(super) const fn track_snapshot(bindings: Vec<TrackBinding>) -> Command {
        emit(ProtocolEvent::TrackSnapshot { bindings })
    }

    pub(super) fn publish(active: bool) -> String {
        let tag = if active { "publish" } else { "unpublish" };
        format!(r#"{{"t":"{tag}","p":{{"type":"camera"}}}}"#)
    }

    pub(super) const fn negotiation_id(kind: NegotiationKind) -> &'static str {
        match kind {
            NegotiationKind::Offer => "offer",
            NegotiationKind::Renegotiate => "renegotiate",
        }
    }

    pub(super) fn answer(kind: NegotiationKind) -> String {
        let id = negotiation_id(kind);
        format!(r#"{{"t":"{id}","p":{{"sdp":"{ANSWER_SDP}"}},"r":"{id}"}}"#)
    }

    pub(super) const fn features() -> AvailableFeatures {
        AvailableFeatures {
            rtc: true,
            transcription: false,
            audio_recording: true,
            video_recording: false,
        }
    }

    pub(super) fn recording() -> RecordingState {
        RecordingState {
            recording: Some(true),
            ..RecordingState::default()
        }
    }

    pub(super) fn info() -> UserInfo {
        UserInfo {
            is_self_muted: Some(true),
            ..UserInfo::default()
        }
    }

    pub(super) fn download() -> DownloadStates {
        DownloadStates {
            audio: Some(true),
            ..DownloadStates::default()
        }
    }

    pub(super) fn peer() -> PeerSnapshot {
        PeerSnapshot {
            user_id: BOUND_PEER.into(),
            info: info(),
        }
    }

    pub(super) fn bindings() -> Vec<TrackBinding> {
        [SHADOWED_PEER, BOUND_PEER]
            .map(|peer| TrackBinding {
                mid: "0".to_owned(),
                user_id: peer.into(),
                stream_type: STREAM,
                active: true,
            })
            .into()
    }
}
