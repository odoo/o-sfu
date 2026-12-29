//! RTC relayed through the real TURN listener.

use std::{
    collections::HashSet,
    net::{SocketAddr, TcpListener},
    time::{Duration, Instant},
};

use is::stun::{Class, Method, StunMessage, StunMessageBuilder, TransId};
use o_sfu_rfc::turn_framing::{ChannelData, TurnFrame, TurnFrameDecoder};
use secrecy::SecretString;
use str0m::{
    Candidate, Input, Rtc,
    net::{Protocol, Receive, Transmit},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    select,
    time::{self, sleep_until, timeout},
};

use super::tcp::{
    CLOSURE_DEADLINE, HANDSHAKE_DEADLINE, UNREACHED, assert_closed_at_deadline, closed_within,
    create_session_offer,
};
use crate::{
    MediaTransport, RtcTurnConfig, RtcTurnDeadlines, TransportSessionKey, TransportTeardown,
    test_support::{
        Peer, serialize_stun_message, test_media_transport_config, test_media_transport_deps,
        test_rtc_port_range,
    },
};

/// `MD5("user:o-sfu:pass")`, computed with `printf %s user:o-sfu:pass | md5sum`.
const KEY: [u8; 16] = [
    0x30, 0xff, 0xdd, 0x96, 0x1c, 0xc6, 0x59, 0x9d, 0xa8, 0xf0, 0xc3, 0x56, 0xe2, 0x8b, 0x49, 0xbf,
];
const WRONG_KEY: [u8; 16] = [0; 16];
const CHANNEL: u16 = 0x4001;
const UNREACHED_DEADLINES: RtcTurnDeadlines = RtcTurnDeadlines {
    allocate: UNREACHED,
    resolve_ufrag: UNREACHED,
    stalled_write: UNREACHED,
};

/// Creates a `MediaTransport` with the TURN listener enabled and started.
///
/// Returns the address clients connect to. The caller must keep the transport alive:
/// dropping it closes every connection.
fn turn_transport(deadlines: RtcTurnDeadlines) -> (SocketAddr, MediaTransport) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .expect("should be able to bind listener to available port");
    let bind_addr = listener
        .local_addr()
        .expect("should be able to access local addr of the listener");
    drop(listener);
    let mut config = test_media_transport_config(1, test_rtc_port_range());
    config.rtc_turn_config = Some(RtcTurnConfig {
        bind_addr,
        max_conn: 1024,
        username: "user".to_owned(),
        password: SecretString::from("pass"),
        deadlines,
    });
    let transport = MediaTransport::build(config, test_media_transport_deps())
        .expect("should be able to start test media transport");
    (bind_addr, transport)
}

/// How a client wraps the packets it relays.
#[derive(Debug, Clone, Copy)]
enum Wrapping {
    Indications,
    Channel,
}

/// Minimal TURN client. It learns the realm and nonce from the challenge, like a browser.
struct TurnClient {
    stream: TcpStream,
    decoder: TurnFrameDecoder,
    key: [u8; 16],
    realm: String,
    nonce: String,
}

impl TurnClient {
    async fn connect(turn_addr: SocketAddr, key: [u8; 16]) -> Self {
        Self {
            stream: TcpStream::connect(turn_addr)
                .await
                .expect("should be able to create test stream"),
            decoder: TurnFrameDecoder::new(),
            key,
            realm: String::new(),
            nonce: String::new(),
        }
    }

    async fn write(&mut self, bytes: &[u8]) {
        self.stream
            .write_all(bytes)
            .await
            .expect("should be able to send bytes on the stream");
    }

    /// Reads one frame, `None` when the server closed the connection.
    async fn read_frame(&mut self) -> Option<TurnFrame> {
        loop {
            if let Some(frame) = self.decoder.next() {
                return Some(frame.expect("server frames should be valid"));
            }
            let mut chunk = [0_u8; 4096];
            let length = self
                .stream
                .read(&mut chunk)
                .await
                .expect("client stream should be readable");
            if length == 0 {
                return None;
            }
            let read = chunk.get(..length).unwrap_or_default();
            self.decoder
                .feed_with(|buffer| {
                    buffer
                        .get_mut(..length)
                        .expect("the decoder lends a whole chunk")
                        .copy_from_slice(read);
                    Ok(length)
                })
                .expect("copying cannot fail");
        }
    }

    async fn request(&mut self, message: &StunMessage<'_>, key: Option<[u8; 16]>) -> Vec<u8> {
        let bytes = serialize_stun_message(message, key.as_ref().map(<[u8; 16]>::as_slice))
            .expect("request should serialize");
        self.write(&bytes).await;
        match self.read_frame().await {
            Some(TurnFrame::Stun(reply)) => reply,
            other => panic!("a request should get a STUN reply, got {other:?}"),
        }
    }

    /// Allocates after being challenged. Returns the bytes of the final reply.
    async fn allocate(&mut self) -> Vec<u8> {
        let request = StunMessageBuilder::new()
            .allocate()
            .request()
            .build(TransId::new());
        let reply = self.request(&request, None).await;
        let challenge = StunMessage::parse(&reply).expect("reply should parse");
        assert_eq!(challenge.error_code(), Some((401, "Unauthorized")));
        challenge
            .realm()
            .expect("a challenge carries a realm")
            .clone_into(&mut self.realm);
        challenge
            .nonce()
            .expect("a challenge carries a nonce")
            .clone_into(&mut self.nonce);
        let (realm, nonce) = (self.realm.clone(), self.nonce.clone());
        let request = StunMessageBuilder::new()
            .allocate()
            .request()
            .username("user")
            .realm(&realm)
            .nonce(&nonce)
            .build(TransId::new());
        self.request(&request, Some(self.key)).await
    }

    async fn allocate_relayed_addr(&mut self) -> SocketAddr {
        let reply = self.allocate().await;
        StunMessage::parse(&reply)
            .expect("reply should parse")
            .xor_relayed_address()
            .expect("the allocation should succeed")
    }

    async fn bind_channel(&mut self, sfu_addr: SocketAddr) {
        let (realm, nonce) = (self.realm.clone(), self.nonce.clone());
        let request = StunMessageBuilder::new()
            .channel_bind()
            .request()
            .username("user")
            .realm(&realm)
            .nonce(&nonce)
            .channel_number(CHANNEL)
            .xor_peer_address(sfu_addr)
            .build(TransId::new());
        let reply = self.request(&request, Some(self.key)).await;
        let reply = StunMessage::parse(&reply).expect("reply should parse");
        assert_eq!(reply.class(), Class::Success);
    }

    async fn relay(&mut self, sfu_addr: SocketAddr, packet: &[u8], wrapping: Wrapping) {
        let bytes = match wrapping {
            Wrapping::Indications => {
                let indication = StunMessageBuilder::new()
                    .send()
                    .indication()
                    .xor_peer_address(sfu_addr)
                    .data(packet)
                    .build(TransId::new());
                // Larger than the buffer of `serialize_stun_message`: DTLS flights are.
                let mut buffer = [0_u8; 4096];
                let length = indication
                    .to_bytes(None, &mut buffer, |_key, _payloads| [0; 20])
                    .expect("indication should serialize");
                buffer.get(..length).unwrap_or_default().to_vec()
            }
            Wrapping::Channel => ChannelData::try_new(CHANNEL, packet.to_vec())
                .expect("packet should fit in a frame")
                .io_slices()
                .iter()
                .flat_map(|slice| slice.to_vec())
                .collect(),
        };
        self.write(&bytes).await;
    }
}

/// Unwraps a packet from the SFU, checking the server wrapped it as the client asked.
fn unwrap_packet(frame: TurnFrame, sfu_addr: SocketAddr, wrapping: Wrapping) -> Vec<u8> {
    match (frame, wrapping) {
        (TurnFrame::Stun(bytes), Wrapping::Indications) => {
            let message = StunMessage::parse(&bytes).expect("indication should parse");
            assert_eq!(message.method(), Method::Data);
            assert_eq!(message.xor_peer_address(), Some(sfu_addr));
            message
                .data()
                .expect("a data indication carries data")
                .to_vec()
        }
        (TurnFrame::ChannelData(message), Wrapping::Channel) => {
            assert_eq!(message.channel(), CHANNEL);
            message.into_payload()
        }
        (frame, wrapping) => panic!("unexpected {frame:?} for a client using {wrapping:?}"),
    }
}

async fn relay_until_connected(
    client: &mut Peer,
    turn: &mut TurnClient,
    relayed_addr: SocketAddr,
    sfu_addr: SocketAddr,
    wrapping: Wrapping,
) {
    loop {
        for Transmit {
            destination,
            contents,
            ..
        } in client.drain(Instant::now())
        {
            turn.relay(destination, &contents, wrapping).await;
        }
        if client.ice.is_connected() && client.connected {
            return;
        }
        select! {
            () = sleep_until(time::Instant::from_std(client.deadline)) => {}
            frame = turn.read_frame() => {
                let frame = frame.expect("server closed the TURN connection");
                let packet = unwrap_packet(frame, sfu_addr, wrapping);
                let receive = Receive::new(Protocol::Udp, sfu_addr, relayed_addr, &packet)
                    .expect("server frame should hold a valid packet");
                client
                    .rtc
                    .handle_input(Input::Receive(Instant::now(), receive))
                    .expect("client should accept the server packet");
            }
        }
    }
}

/// Address of the UDP candidate in an offer, which a relayed client sends to.
fn offered_udp_addr(offer: &str) -> SocketAddr {
    offer
        .lines()
        .filter_map(|line| line.trim().strip_prefix("a=candidate:"))
        .find_map(|candidate| {
            let mut fields = candidate.split(' ');
            let protocol = fields.nth(2)?;
            let ip = fields.nth(1)?.parse().ok()?;
            let port = fields.next()?.parse().ok()?;
            protocol
                .eq_ignore_ascii_case("udp")
                .then_some(SocketAddr::new(ip, port))
        })
        .expect("the offer should carry a UDP candidate")
}

struct ConnectedClient {
    session_key: TransportSessionKey,
    turn: TurnClient,
    client: Peer,
    relayed_addr: SocketAddr,
    sfu_addr: SocketAddr,
}

/// Connects a str0m client through the TURN listener and waits for ICE and DTLS to complete.
///
/// # Panics
///
/// Panics when the handshake doesn't complete within [`HANDSHAKE_DEADLINE`].
async fn connect_client_over_turn(
    turn_addr: SocketAddr,
    transport: &MediaTransport,
    wrapping: Wrapping,
) -> ConnectedClient {
    let (session_key, offer) = create_session_offer(transport).await;
    let sfu_addr = offered_udp_addr(&offer);
    let mut client = Peer::new(
        Rtc::builder().set_ice_lite(false).build(Instant::now()),
        Instant::now(),
    );
    let sdp_answer = client.answer_offer(&offer);
    transport
        .apply_session_answer(&session_key, &sdp_answer)
        .await
        .expect("should be able to register the session");
    let mut turn = TurnClient::connect(turn_addr, KEY).await;
    let relayed_addr = turn.allocate_relayed_addr().await;
    if let Wrapping::Channel = wrapping {
        turn.bind_channel(sfu_addr).await;
    }
    client
        .rtc
        .add_local_candidate(
            Candidate::host(relayed_addr, Protocol::Udp)
                .expect("should be able to build candidate"),
        )
        .expect("should be able to add the candidate");
    // str0m only starts checking a new pair on its next timeout input.
    client
        .rtc
        .handle_input(Input::Timeout(Instant::now()))
        .expect("client should accept a timeout input");
    let handshake = timeout(
        HANDSHAKE_DEADLINE,
        relay_until_connected(&mut client, &mut turn, relayed_addr, sfu_addr, wrapping),
    )
    .await;
    assert!(
        handshake.is_ok(),
        "TURN handshake stalled: ICE {:?}, DTLS connected {}",
        client.ice,
        client.connected,
    );
    ConnectedClient {
        session_key,
        turn,
        client,
        relayed_addr,
        sfu_addr,
    }
}

#[tokio::test]
async fn client_connects_over_turn() {
    for wrapping in [Wrapping::Indications, Wrapping::Channel] {
        let (turn_addr, transport) = turn_transport(RtcTurnDeadlines::default());
        let connected = connect_client_over_turn(turn_addr, &transport, wrapping).await;
        assert!(!connected.client.nominated_routes.is_empty());
        for route in &connected.client.nominated_routes {
            assert_eq!(
                *route,
                (Protocol::Udp, connected.relayed_addr, connected.sfu_addr),
                "{wrapping:?}"
            );
        }
    }
}

#[tokio::test]
async fn connections_get_distinct_relayed_addresses() {
    let (turn_addr, _transport) = turn_transport(UNREACHED_DEADLINES);
    let mut relayed_addrs = HashSet::new();
    for _ in 0..3 {
        let mut turn = TurnClient::connect(turn_addr, KEY).await;
        assert!(relayed_addrs.insert(turn.allocate_relayed_addr().await));
    }
}

#[tokio::test]
async fn wrong_password_is_answered_then_closes_the_connection() {
    let (turn_addr, _transport) = turn_transport(UNREACHED_DEADLINES);
    let mut turn = TurnClient::connect(turn_addr, WRONG_KEY).await;
    let reply = turn.allocate().await;
    let reply = StunMessage::parse(&reply).expect("reply should parse");
    assert_eq!(reply.error_code(), Some((401, "Unauthorized")));
    assert!(closed_within(&mut turn.stream, CLOSURE_DEADLINE).await);
}

#[tokio::test]
async fn connection_without_allocation_closes_at_its_deadline() {
    let deadlines = RtcTurnDeadlines {
        allocate: Duration::from_millis(500),
        ..UNREACHED_DEADLINES
    };
    let (turn_addr, _transport) = turn_transport(deadlines);
    let started = Instant::now();
    let mut turn = TurnClient::connect(turn_addr, KEY).await;
    assert_closed_at_deadline(&mut turn.stream, started, deadlines.allocate).await;
}

#[tokio::test]
async fn allocation_that_reaches_no_session_closes_at_its_deadline() {
    let deadlines = RtcTurnDeadlines {
        resolve_ufrag: Duration::from_millis(500),
        ..UNREACHED_DEADLINES
    };
    let (turn_addr, _transport) = turn_transport(deadlines);
    let started = Instant::now();
    let mut turn = TurnClient::connect(turn_addr, KEY).await;
    turn.allocate_relayed_addr().await;
    assert_closed_at_deadline(&mut turn.stream, started, deadlines.resolve_ufrag).await;
}

#[tokio::test]
async fn unknown_ufrag_closes_the_connection() {
    let (turn_addr, transport) = turn_transport(UNREACHED_DEADLINES);
    let (_session_key, offer) = create_session_offer(&transport).await;
    let mut turn = TurnClient::connect(turn_addr, KEY).await;
    turn.allocate_relayed_addr().await;
    let binding_request = serialize_stun_message(
        &StunMessage::binding_request("unknown:client", TransId::new(), true, 1, 1, false),
        Some(b"any-password"),
    )
    .expect("should be able to serialize valid stun message");
    turn.relay(
        offered_udp_addr(&offer),
        &binding_request,
        Wrapping::Indications,
    )
    .await;
    assert!(closed_within(&mut turn.stream, CLOSURE_DEADLINE).await);
}

#[tokio::test]
async fn closing_the_session_closes_its_connection() {
    let (turn_addr, transport) = turn_transport(UNREACHED_DEADLINES);
    let mut connected =
        connect_client_over_turn(turn_addr, &transport, Wrapping::Indications).await;
    transport
        .teardown([TransportTeardown::close_session(connected.session_key)])
        .await;
    assert!(closed_within(&mut connected.turn.stream, CLOSURE_DEADLINE).await);
}
