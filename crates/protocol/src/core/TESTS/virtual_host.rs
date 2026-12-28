use super::{
    super::{
        PendingRequest, empty_features,
        test_support::{Socket, VirtualHost},
    },
    *,
};

type Event<'a> = &'a dyn Fn(&mut VirtualHost, &mut ProtocolCore) -> Vec<Command>;

const FLUSH: Command = Command::ScheduleTimer {
    id: BATCH_FLUSH_TIMER_ID,
    ms: 100,
};

fn host(state: ConnectionState, socket: Socket, peer_connection_open: bool) -> VirtualHost {
    VirtualHost {
        state,
        socket,
        peer_connection_open,
        ..VirtualHost::default()
    }
}

/// Executes `commands` for the core state they announce.
fn assert_violation(host: &VirtualHost, commands: &[Command], rule: &str) {
    let state = commands
        .iter()
        .find_map(|command| match command {
            Command::EmitStateChange { state, .. } => Some(*state),
            _ => None,
        })
        .unwrap_or(host.state);
    let violation = host.clone().execute(commands, state);
    assert!(
        violation
            .as_ref()
            .is_err_and(|error| error.starts_with(rule)),
        "{rule}: {violation:?}"
    );
}

#[test]
fn virtual_host_drives_requests_recovery_and_protocol_error_close() -> Result<(), String> {
    let welcome = encode_server_batch(ServerEnvelope::Message(ServerMessage::Welcome(
        sample_welcome_payload(),
    )))?;
    let offer = encode_server_batch(server_offer("offer-1"))?;
    let connect: Event<'_> =
        &|_, core| core.connect("wss://sfu.example.com/socket", "signed-token", None);
    let open: Event<'_> = &|host, core| host.on_ws_open(core);
    let welcome: Event<'_> = &|_, core| core.on_ws_message(&welcome);
    let offer: Event<'_> = &|_, core| core.on_ws_message(&offer);
    let answer: Event<'_> = &|_, core| {
        core.submit_negotiation_answer(&RequestId::new("offer-1"), NegotiationKind::Offer, "v=0")
    };
    let ready: Event<'_> = &|host, core| host.on_transport_ready(core);
    let publish: Event<'_> = &|_, core| core.publish(StreamType::Camera, true);
    let request: Event<'_> = &|_, core| core.stop_recording();
    let flush: Event<'_> = &|host, core| host.on_timer(core, BATCH_FLUSH_TIMER_ID);
    let oldest_timeout: Event<'_> = &|host, core| {
        let timer = host.pending_requests.values().next().copied();
        host.on_timer(core, timer.unwrap_or_default())
    };
    let lose_socket: Event<'_> = &|host, core| host.on_ws_close(core, 1006);
    let disconnect: Event<'_> = &|_, core| core.disconnect();
    let retry: Event<'_> = &|host, core| host.on_timer(core, RECOVERY_TIMER_ID);

    let mut core = ProtocolCore::new();
    let mut host = VirtualHost::default();
    let steps = [
        (connect, ConnectionState::Connecting, 0),
        (open, ConnectionState::Connecting, 0),
        (welcome, ConnectionState::Authenticated, 0),
        (ready, ConnectionState::Authenticated, 0),
        (offer, ConnectionState::Authenticated, 0),
        (ready, ConnectionState::Authenticated, 0),
        (answer, ConnectionState::Authenticated, 0),
        (ready, ConnectionState::Connected, 0),
        (request, ConnectionState::Connected, 1),
        (request, ConnectionState::Connected, 2),
        (flush, ConnectionState::Connected, 2),
        (oldest_timeout, ConnectionState::Connected, 1),
        (publish, ConnectionState::Connected, 1),
        (lose_socket, ConnectionState::Recovering, 0),
        (retry, ConnectionState::Connecting, 0),
        (open, ConnectionState::Connecting, 0),
        (welcome, ConnectionState::Authenticated, 0),
        (offer, ConnectionState::Authenticated, 0),
        (answer, ConnectionState::Authenticated, 0),
        (request, ConnectionState::Authenticated, 1),
        (ready, ConnectionState::Connected, 1),
        // Protocol error: `Connected` requires `Renegotiate`.
        (offer, ConnectionState::Closed, 0),
        (connect, ConnectionState::Connecting, 0),
        (disconnect, ConnectionState::Disconnected, 0),
    ];
    for (index, (event, state, pending_requests)) in steps.into_iter().enumerate() {
        let commands = event(&mut host, &mut core);
        host.settle(&mut core, &commands)
            .map_err(|violation| format!("step {index}: {violation}"))?;
        assert_eq!(
            (core.state(), host.pending_requests.len()),
            (state, pending_requests),
            "step {index}"
        );
    }
    Ok(())
}

#[test]
fn virtual_host_reports_broken_command_batches() {
    let send = || Command::SendWebSocket {
        frame: String::from("[]"),
    };
    let emit = |state| Command::EmitStateChange { state, cause: None };
    let begin = |id: &str, timeout_timer_id| Command::BeginPendingRequest {
        request: PendingRequest {
            request_id: RequestId::new(id),
            timeout_timer_id,
            timeout_ms: REQUEST_TIMEOUT_MS,
        },
    };
    let complete = |timeout_timer_id| Command::CompletePendingRequest {
        request_id: RequestId::new("0"),
        timeout_timer_id,
        ok: true,
    };
    let disconnect = || {
        vec![
            Command::CloseWebSocket { code: 1000 },
            Command::ClosePeerConnection,
            emit(ConnectionState::Disconnected),
        ]
    };
    let connected = host(ConnectionState::Connected, Socket::Open, true);
    let connecting = host(ConnectionState::Connecting, Socket::Connecting, false);
    let without_peer = host(ConnectionState::Connected, Socket::Open, false);
    let with_features = VirtualHost {
        features: AvailableFeatures {
            rtc: true,
            ..empty_features()
        },
        ..connected.clone()
    };
    let renegotiate = Command::ApplyNegotiation {
        request_id: RequestId::new("renegotiate-1"),
        kind: NegotiationKind::Renegotiate,
        sdp: String::new(),
        upload_slots: Vec::new(),
    };
    let connect = || Command::Connect {
        url: String::from("wss://sfu.example.com/socket"),
    };
    let teardown_after = |command| [vec![command], disconnect()].concat();
    let trailing = "commands trail CloseWebSocket";
    let timers = "armed timers do not match";
    let idle = VirtualHost::default();
    for (rule, host, commands) in [
        ("SendWebSocket", &connecting, vec![send()]),
        ("ApplyNegotiation", &without_peer, vec![renegotiate]),
        ("Connect", &connected, vec![connect()]),
        (
            "the WebSocket does not match",
            &connected,
            [disconnect(), vec![connect()]].concat(),
        ),
        ("ScheduleTimer", &connected, vec![FLUSH, FLUSH]),
        (
            "BeginPendingRequest",
            &connected,
            vec![begin("0", 10_000), begin("0", 10_001)],
        ),
        (
            "BeginPendingRequest",
            &connected,
            vec![
                begin("0", 10_000),
                Command::CancelTimer { id: 10_000 },
                begin("1", 10_000),
            ],
        ),
        (
            "BeginPendingRequest",
            &connected,
            vec![begin("0", RECOVERY_TIMER_ID)],
        ),
        ("CompletePendingRequest", &connected, vec![complete(10_000)]),
        (
            "CompletePendingRequest",
            &connected,
            vec![begin("0", 10_000), complete(10_001)],
        ),
        (
            trailing,
            &connected,
            vec![
                Command::CloseWebSocket { code: 1002 },
                Command::ClosePeerConnection,
            ],
        ),
        (timers, &connected, teardown_after(FLUSH)),
        (timers, &idle, vec![emit(ConnectionState::Recovering)]),
        (
            "a request outlived",
            &connected,
            teardown_after(begin("0", 10_000)),
        ),
        ("an ended attempt", &with_features, disconnect()),
    ] {
        assert_violation(host, &commands, rule);
    }
}

#[test]
fn virtual_host_reports_resources_outside_their_phase() {
    let sockets = [
        host(ConnectionState::Disconnected, Socket::Open, false),
        host(ConnectionState::Connecting, Socket::Closed, false),
        host(ConnectionState::Authenticated, Socket::Connecting, false),
        host(ConnectionState::Connected, Socket::Closed, true),
        host(ConnectionState::Recovering, Socket::Open, false),
    ];
    let peer_connections = [
        host(ConnectionState::Disconnected, Socket::Closed, true),
        host(ConnectionState::Connecting, Socket::Open, true),
        host(ConnectionState::Connected, Socket::Open, false),
        host(ConnectionState::Recovering, Socket::Closed, true),
        host(ConnectionState::Closed, Socket::Closed, true),
    ];
    for (rule, hosts) in [
        ("the WebSocket does not match", sockets),
        ("the peer connection does not match", peer_connections),
    ] {
        for host in &hosts {
            assert_violation(host, &[], rule);
        }
    }
}
