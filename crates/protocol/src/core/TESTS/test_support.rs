//! Virtual host for [`Command`] batch validation and server frame encoding.

use std::collections::{BTreeMap, BTreeSet};

use super::{
    BATCH_FLUSH_TIMER_ID, Command, ConnectionState, NegotiationKind, ProtocolCore,
    RECOVERY_TIMER_ID, RequestTimeoutId, empty_features,
};
use crate::{
    shared::{AvailableFeatures, RecordingState},
    signaling::{RequestId, ServerEnvelope},
};

/// [`VirtualHost`] WebSocket state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Socket {
    Closed,
    Connecting,
    Open,
}

/// Host resources for [`ProtocolCore`].
///
/// Event methods update host resources before calling the core. Returned
/// commands require [`Self::settle`], or [`Self::execute`] for manual close
/// handling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VirtualHost {
    /// Latest [`Command::EmitStateChange`] value.
    pub state: ConnectionState,
    pub socket: Socket,
    pub peer_connection_open: bool,
    /// Scheduled timers, including request timeouts.
    pub timers: BTreeSet<u32>,
    /// Timeout timers by request.
    pub pending_requests: BTreeMap<RequestId, u32>,
    pub features: AvailableFeatures,
    pub recording: RecordingState,
}

impl Default for VirtualHost {
    fn default() -> Self {
        Self {
            state: ConnectionState::Disconnected,
            socket: Socket::Closed,
            peer_connection_open: false,
            timers: BTreeSet::new(),
            pending_requests: BTreeMap::new(),
            features: empty_features(),
            recording: RecordingState::default(),
        }
    }
}

impl VirtualHost {
    pub fn on_ws_open(&mut self, core: &mut ProtocolCore) -> Vec<Command> {
        if self.socket == Socket::Connecting {
            self.socket = Socket::Open;
        }
        core.on_ws_open()
    }

    pub fn on_ws_close(&mut self, core: &mut ProtocolCore, close_code: u16) -> Vec<Command> {
        self.socket = Socket::Closed;
        core.on_ws_close(close_code)
    }

    pub fn on_timer(&mut self, core: &mut ProtocolCore, id: u32) -> Vec<Command> {
        self.timers.remove(&id);
        core.on_timer(id)
    }

    /// Requires an open peer connection. Otherwise returns no commands.
    pub fn on_transport_ready(&self, core: &mut ProtocolCore) -> Vec<Command> {
        if self.peer_connection_open {
            core.on_transport_ready()
        } else {
            Vec::new()
        }
    }

    /// Executes `commands` and processes resulting socket closes.
    ///
    /// # Errors
    ///
    /// Returns [`Self::execute`] errors.
    pub fn settle(&mut self, core: &mut ProtocolCore, commands: &[Command]) -> Result<(), String> {
        let mut closed = self.execute(commands, core.state())?;
        while let Some(close_code) = closed {
            let commands = self.on_ws_close(core, close_code);
            closed = self.execute(&commands, core.state())?;
        }
        Ok(())
    }

    /// Executes a command batch and validates resources for the core `state`.
    ///
    /// Returns the close code for [`Self::on_ws_close`] after closing an active
    /// socket.
    ///
    /// # Errors
    ///
    /// Returns a description of invalid commands or remaining resources.
    pub fn execute(
        &mut self,
        commands: &[Command],
        state: ConnectionState,
    ) -> Result<Option<u16>, String> {
        // Closing an active socket triggers `on_ws_close`, and browser hosts discard
        // remaining commands. `disconnect` is an exception because the core is
        // already `Disconnected` and `on_ws_close` returns no commands.
        let close = commands
            .iter()
            .position(|command| matches!(command, Command::CloseWebSocket { .. }));
        ensure(
            state == ConnectionState::Disconnected
                || close.is_none_or(|index| index + 1 == commands.len()),
            || format!("commands trail CloseWebSocket in {commands:?}"),
        )?;
        let mut closed = None;
        for command in commands {
            closed = self.run(command)?.or(closed);
        }
        self.check_resources(state, closed.is_some())?;
        Ok(closed)
    }

    fn run(&mut self, command: &Command) -> Result<Option<u16>, String> {
        let permitted = match command {
            Command::SendWebSocket { .. } => self.socket == Socket::Open,
            Command::Connect { .. } => {
                let vacant = self.socket == Socket::Closed;
                self.socket = Socket::Connecting;
                vacant
            }
            Command::CloseWebSocket { code } => {
                let active = self.socket != Socket::Closed;
                self.socket = Socket::Closed;
                return Ok(active.then_some(*code));
            }
            Command::ApplyNegotiation { kind, .. } => {
                self.peer_connection_open |= *kind == NegotiationKind::Offer;
                self.peer_connection_open
            }
            Command::ClosePeerConnection => {
                self.peer_connection_open = false;
                true
            }
            Command::ScheduleTimer { id, .. } => self.timers.insert(*id),
            Command::CancelTimer { id } => {
                self.timers.remove(id);
                true
            }
            Command::BeginPendingRequest { request } => {
                let timer = request.timeout_timer_id;
                RequestTimeoutId::try_from_raw(timer).is_some()
                    && self.pending_requests.values().all(|used| *used != timer)
                    && self.timers.insert(timer)
                    && self
                        .pending_requests
                        .insert(request.request_id.clone(), timer)
                        .is_none()
            }
            Command::CompletePendingRequest {
                request_id,
                timeout_timer_id,
                ..
            }
            | Command::RejectPendingRequest {
                request_id,
                timeout_timer_id,
                ..
            } => {
                self.timers.remove(timeout_timer_id);
                self.pending_requests.remove(request_id) == Some(*timeout_timer_id)
            }
            Command::EmitStateChange { state, .. } => {
                self.state = *state;
                true
            }
            Command::SetAvailableFeatures { features } => {
                self.features = features.clone();
                true
            }
            Command::SetRecordingState { state } => {
                self.recording = state.clone();
                true
            }
            Command::SetUploadDemand { .. } | Command::EmitEvent { .. } => true,
        };
        ensure(permitted, || format!("{command:?} is illegal for {self:?}"))?;
        Ok(None)
    }

    /// `closing` allows closed sockets before [`Self::on_ws_close`].
    fn check_resources(&self, state: ConnectionState, closing: bool) -> Result<(), String> {
        let (socket_matches, peer_connection_matches) = match state {
            ConnectionState::Disconnected
            | ConnectionState::Recovering
            | ConnectionState::Closed => {
                (self.socket == Socket::Closed, !self.peer_connection_open)
            }
            ConnectionState::Connecting => {
                (self.socket != Socket::Closed, !self.peer_connection_open)
            }
            ConnectionState::Authenticated => (self.socket == Socket::Open, true),
            ConnectionState::Connected => (self.socket == Socket::Open, self.peer_connection_open),
        };
        let joined = matches!(
            state,
            ConnectionState::Authenticated | ConnectionState::Connected
        );
        let mut expected_timers: BTreeSet<_> = self.pending_requests.values().copied().collect();
        if joined && self.timers.contains(&BATCH_FLUSH_TIMER_ID) {
            expected_timers.insert(BATCH_FLUSH_TIMER_ID);
        }
        if state == ConnectionState::Recovering {
            expected_timers.insert(RECOVERY_TIMER_ID);
        }
        let ended = matches!(
            state,
            ConnectionState::Disconnected | ConnectionState::Closed
        );
        let rules = [
            (self.state == state, "the announced state is stale"),
            (
                socket_matches || (closing && self.socket == Socket::Closed),
                "the WebSocket does not match the state",
            ),
            (
                peer_connection_matches,
                "the peer connection does not match the state",
            ),
            (
                self.timers == expected_timers,
                "armed timers do not match the state and pending requests",
            ),
            (
                joined || self.pending_requests.is_empty(),
                "a request outlived its session",
            ),
            (
                !ended
                    || (&self.features, &self.recording)
                        == (&empty_features(), &RecordingState::default()),
                "an ended attempt keeps features or recording state",
            ),
        ];
        rules.into_iter().try_for_each(|(holds, rule)| {
            ensure(holds, || format!("{rule} in {state:?}: {self:?}"))
        })
    }
}

/// Encodes `envelopes` as a single WebSocket frame.
///
/// # Errors
///
/// Returns a description of envelope or JSON encoding errors.
pub fn encode_server_frame(envelopes: Vec<ServerEnvelope>) -> Result<String, String> {
    let batch = envelopes
        .into_iter()
        .map(ServerEnvelope::into_envelope)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    serde_json::to_string(&batch).map_err(|error| error.to_string())
}

fn ensure(holds: bool, violation: impl FnOnce() -> String) -> Result<(), String> {
    if holds { Ok(()) } else { Err(violation()) }
}
