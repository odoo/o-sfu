//! How the real TURN listener ends connections. Playwright covers media relayed by browsers.

use std::{
    io::ErrorKind,
    net::{IpAddr, Ipv6Addr, SocketAddr, TcpListener},
    time::{Duration, Instant},
};

use is::stun::{Class, Method, StunMessage, TransId};
use o_sfu_rfc::turn_framing::{TurnFrame, TurnFrameDecoder};
use secrecy::SecretString;
use str0m::Candidate;
use tokio::{io::AsyncWriteExt, net::TcpStream, time::timeout};

use super::{
    tcp::{
        CLOSURE_DEADLINE, UNREACHED, assert_closed_at_deadline, closed_within, create_session_offer,
    },
    turn_allocation::{KEY, Request, SIGNED, UNSIGNED, parse, send_indication},
};
use crate::{
    MediaTransport, RtcTurnConfig, RtcTurnDeadlines, TransportSessionKey, TransportTeardown,
    test_support::{
        serialize_stun_message, test_media_transport_config, test_media_transport_deps,
        test_rtc_port_range,
    },
    turn_acceptor::relayed_addr,
};

const UNREACHED_DEADLINES: RtcTurnDeadlines = RtcTurnDeadlines {
    resolve_ufrag: UNREACHED,
    stalled_write: UNREACHED,
};

const REFRESH: Request<'static> = Request {
    method: Method::Refresh,
    ..SIGNED
};

/// Dropping the returned transport closes every connection.
fn turn_transport(deadlines: RtcTurnDeadlines) -> (SocketAddr, MediaTransport) {
    let bind_addr = TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("should be able to find an available port");
    let mut config = test_media_transport_config(1, test_rtc_port_range());
    config.rtc_turn_config = Some(RtcTurnConfig {
        bind_addr,
        max_conn: 1,
        username: "user".to_owned(),
        password: SecretString::from("pass"),
        deadlines,
    });
    let transport = MediaTransport::build(config, test_media_transport_deps())
        .expect("should be able to start test media transport");
    (bind_addr, transport)
}

struct TurnClient {
    stream: TcpStream,
    decoder: TurnFrameDecoder,
    nonce: String,
}

impl TurnClient {
    async fn connect(turn_addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(turn_addr).await;
        Self {
            stream: stream.expect("should be able to create test stream"),
            decoder: TurnFrameDecoder::new(),
            nonce: String::new(),
        }
    }

    async fn write(&mut self, bytes: &[u8]) {
        let written = self.stream.write_all(bytes).await;
        written.expect("should be able to send bytes on the stream");
    }

    async fn read_frame(&mut self) -> TurnFrame {
        loop {
            if let Some(frame) = self.decoder.next() {
                return frame.expect("server frames should be valid");
            }
            let readable = self.stream.readable().await;
            readable.expect("client stream should be ready");
            match self
                .decoder
                .feed_with(|buffer| self.stream.try_read(buffer))
            {
                Ok(0) => panic!("server closed the TURN connection"),
                Ok(_) => {}
                Err(error) if error.kind() == ErrorKind::WouldBlock => {}
                Err(error) => panic!("client read failed: {error}"),
            }
        }
    }

    async fn request(&mut self, request: Request<'_>) -> Vec<u8> {
        let nonce = &self.nonce;
        let request = Request { nonce, ..request }.to_bytes();
        self.write(&request).await;
        match self.read_frame().await {
            TurnFrame::Stun(message) => message,
            frame @ TurnFrame::ChannelData { .. } => panic!("expected a reply, got {frame:?}"),
        }
    }

    async fn allocate(&mut self, key: [u8; 16]) -> Vec<u8> {
        let challenge = self.request(UNSIGNED).await;
        let nonce = parse(&challenge).nonce();
        nonce
            .expect("a challenge carries a nonce")
            .clone_into(&mut self.nonce);
        let key = Some(key);
        self.request(Request { key, ..SIGNED }).await
    }
}

/// Connects a client whose allocation reached the worker of its session.
async fn connect_to_session(
    turn_addr: SocketAddr,
    transport: &MediaTransport,
) -> (TransportSessionKey, TurnClient) {
    let (session_key, offer) = create_session_offer(transport).await;
    let attribute = |name| offer.lines().find_map(|line| line.strip_prefix(name));
    let ufrag = attribute("a=ice-ufrag:").expect("the offer should carry an ICE ufrag");
    let sfu_addr = attribute("a=candidate:")
        .and_then(|line| Candidate::from_sdp_string(&format!("candidate:{line}")).ok())
        .expect("the offer should carry a candidate")
        .addr();
    let username = format!("{ufrag}:client");
    let binding_request = serialize_stun_message(
        &StunMessage::binding_request(&username, TransId::new(), true, 1, 1, false),
        Some(b"any-password"),
    )
    .expect("should be able to serialize valid stun message");
    let mut turn = TurnClient::connect(turn_addr).await;
    turn.allocate(KEY).await;
    turn.write(&send_indication(sfu_addr, &binding_request))
        .await;
    // Frames are handled in order: this reply means the worker was reached.
    turn.request(REFRESH).await;
    (session_key, turn)
}

#[test]
fn relayed_addresses_are_not_shared() {
    let ipv4 = IpAddr::from([203, 0, 113, 10]);
    let ipv6 = IpAddr::from(Ipv6Addr::LOCALHOST);
    for (sfu_ip, connection, expected) in [
        (ipv4, 0, "192.0.2.1:49152"),
        (ipv4, 16383, "192.0.2.1:65535"),
        (ipv4, 16384, "192.0.2.2:49152"),
        (ipv4, 254 * 16384 - 1, "192.0.2.254:65535"),
        (ipv4, 254 * 16384, "192.0.2.1:49152"),
        (ipv6, 16384, "[2001:db8::2]:49152"),
    ] {
        assert_eq!(relayed_addr(sfu_ip, connection).to_string(), expected);
    }
}

#[tokio::test]
async fn wrong_password_is_answered_then_closes_the_connection() {
    let (turn_addr, _transport) = turn_transport(UNREACHED_DEADLINES);
    let mut turn = TurnClient::connect(turn_addr).await;
    let reply = turn.allocate([0; 16]).await;
    assert_eq!(parse(&reply).error_code(), Some((401, "Unauthorized")));
    assert!(closed_within(&mut turn.stream, CLOSURE_DEADLINE).await);
}

#[tokio::test]
async fn client_that_reaches_no_session_is_closed_at_its_deadline() {
    let deadlines = RtcTurnDeadlines {
        resolve_ufrag: Duration::from_millis(500),
        ..UNREACHED_DEADLINES
    };
    let (turn_addr, _transport) = turn_transport(deadlines);
    let started = Instant::now();
    let mut turn = TurnClient::connect(turn_addr).await;
    turn.allocate(KEY).await;
    assert_closed_at_deadline(&mut turn.stream, started, deadlines.resolve_ufrag).await;
}

#[tokio::test]
async fn client_that_does_not_read_is_closed() {
    let (turn_addr, _transport) = turn_transport(RtcTurnDeadlines {
        stalled_write: Duration::from_millis(500),
        ..UNREACHED_DEADLINES
    });
    let mut turn = TurnClient::connect(turn_addr).await;
    let requests = UNSIGNED.to_bytes().repeat(100);
    // Writing fails once the server closed the connection.
    let flood = async { while turn.stream.write_all(&requests).await.is_ok() {} };
    assert!(timeout(CLOSURE_DEADLINE, flood).await.is_ok());
}

#[tokio::test]
async fn closing_the_session_closes_its_connection() {
    let (turn_addr, transport) = turn_transport(UNREACHED_DEADLINES);
    let (session_key, mut turn) = connect_to_session(turn_addr, &transport).await;
    transport
        .teardown([TransportTeardown::close_session(session_key)])
        .await;
    assert!(closed_within(&mut turn.stream, CLOSURE_DEADLINE).await);
}

#[tokio::test]
async fn deleting_the_allocation_is_answered_then_closes_the_connection() {
    let (turn_addr, transport) = turn_transport(UNREACHED_DEADLINES);
    let (_session_key, mut turn) = connect_to_session(turn_addr, &transport).await;
    let lifetime = Some(0);
    let reply = turn
        .request(Request {
            lifetime,
            ..REFRESH
        })
        .await;
    assert_eq!(parse(&reply).class(), Class::Success);
    assert!(closed_within(&mut turn.stream, CLOSURE_DEADLINE).await);
}
