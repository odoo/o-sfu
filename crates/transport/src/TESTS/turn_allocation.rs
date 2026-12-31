use std::{
    collections::VecDeque,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::LazyLock,
    time::{Duration, Instant},
};

use is::stun::{Method, StunMessage, StunMessageBuilder, TransId};
use o_sfu_rfc::turn_framing::TurnFrame;
use secrecy::SecretString;

use crate::{
    test_support::serialize_stun_message,
    turn_allocation::{TurnAllocation, TurnCredential, TurnError},
};

/// `MD5("user:o-sfu:pass")`
pub(super) const KEY: [u8; 16] = [
    0x30, 0xff, 0xdd, 0x96, 0x1c, 0xc6, 0x59, 0x9d, 0xa8, 0xf0, 0xc3, 0x56, 0xe2, 0x8b, 0x49, 0xbf,
];
const CHANNEL: u16 = 0x4001;
const NONCE: &str = "test-nonce";
const SFU_IP: IpAddr = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 10));
const SFU_ADDR: SocketAddr = SocketAddr::new(SFU_IP, 40_000);
const OTHER_PEER_ADDR: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 40_000);
const RELAYED_ADDR: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)), 50_000);
const CLIENT_ADDR: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 7)), 40_000);

#[derive(Debug, Clone, Copy)]
pub(super) struct Request<'a> {
    pub method: Method,
    pub username: Option<&'a str>,
    pub nonce: &'a str,
    pub key: Option<[u8; 16]>,
    pub lifetime: Option<u32>,
    pub peer_addr: Option<SocketAddr>,
    pub channel: Option<u16>,
}

/// First request of a client, which does not know the nonce yet.
pub(super) const UNSIGNED: Request<'static> = Request {
    username: None,
    key: None,
    ..SIGNED
};
pub(super) const SIGNED: Request<'static> = Request {
    method: Method::Allocate,
    username: Some("user"),
    nonce: NONCE,
    key: Some(KEY),
    lifetime: None,
    peer_addr: None,
    channel: None,
};

impl Request<'_> {
    pub(super) fn to_bytes(self) -> Vec<u8> {
        let builder = StunMessageBuilder::new();
        let mut builder = match self.method {
            Method::Allocate => builder.allocate(),
            Method::Refresh => builder.refresh(),
            Method::CreatePermission => builder.create_permission(),
            _ => builder.channel_bind(),
        }
        .request();
        if let Some(username) = self.username {
            builder = builder.username(username).realm("o-sfu").nonce(self.nonce);
        }
        if let Some(lifetime) = self.lifetime {
            builder = builder.lifetime(lifetime);
        }
        if let Some(peer_addr) = self.peer_addr {
            builder = builder.xor_peer_address(peer_addr);
        }
        if let Some(channel) = self.channel {
            builder = builder.channel_number(channel);
        }
        let key = self.key.as_ref().map(<[u8; 16]>::as_slice);
        serialize_stun_message(&builder.build(TransId::new()), key)
            .expect("request should serialize")
    }
}

pub(super) fn send_indication(peer_addr: SocketAddr, data: &[u8]) -> Vec<u8> {
    let message = StunMessageBuilder::new()
        .send()
        .indication()
        .xor_peer_address(peer_addr)
        .data(data)
        .build(TransId::new());
    serialize_stun_message(&message, None).expect("indication should serialize")
}

pub(super) fn parse(bytes: &[u8]) -> StunMessage<'_> {
    StunMessage::parse(bytes).expect("message should parse")
}

fn allocation() -> TurnAllocation<'static> {
    static CREDENTIAL: LazyLock<TurnCredential> =
        LazyLock::new(|| TurnCredential::new("user", &SecretString::from("pass")));
    TurnAllocation::new(
        &CREDENTIAL,
        NONCE.to_owned(),
        RELAYED_ADDR,
        CLIENT_ADDR,
        SFU_IP,
    )
}

/// Sends requests on one new connection, checks the error code of each answer (`None` for a
/// success) and returns the connection.
#[track_caller]
fn assert_answers(name: &str, requests: &[(Request<'_>, Option<u16>)]) -> TurnAllocation<'static> {
    let mut allocation = allocation();
    for (request, expected_code) in requests {
        let mut reply = VecDeque::new();
        let frame = TurnFrame::Stun(request.to_bytes());
        let relayed = allocation.handle_frame(frame, Instant::now(), &mut reply);
        assert!(matches!(relayed, Ok(None)), "case: {name}, {request:?}");
        let code = parse(reply.make_contiguous()).error_code();
        let code = code.map(|(code, _reason)| code);
        assert_eq!(code, *expected_code, "case: {name}, {request:?}");
    }
    allocation
}

const fn to_peer(method: Method, peer_addr: Option<SocketAddr>) -> Request<'static> {
    Request {
        method,
        peer_addr,
        channel: Some(CHANNEL),
        ..SIGNED
    }
}

const BIND: Request<'static> = to_peer(Method::ChannelBind, Some(SFU_ADDR));

#[test]
fn requests_are_answered() {
    let refresh = to_peer(Method::Refresh, None);
    let permission = |peer_addr| to_peer(Method::CreatePermission, peer_addr);
    let bind = |channel| Request { channel, ..BIND };
    assert_answers(
        "Requests before an allocation",
        &[
            (refresh, Some(437)),
            (permission(Some(SFU_ADDR)), Some(437)),
            (BIND, Some(437)),
        ],
    );
    assert_answers("Second allocation", &[(SIGNED, None), (SIGNED, Some(437))]);
    assert_answers(
        "Only the SFU can be a peer",
        &[
            (SIGNED, None),
            (permission(Some(SFU_ADDR)), None),
            (permission(Some(OTHER_PEER_ADDR)), Some(403)),
            (permission(None), Some(400)),
            (
                to_peer(Method::ChannelBind, Some(OTHER_PEER_ADDR)),
                Some(403),
            ),
        ],
    );
    assert_answers(
        "One channel, which browsers bind again to refresh it",
        &[
            (SIGNED, None),
            (bind(None), Some(400)),
            // The parser already rejects numbers outside of the wider range of RFC 5766.
            (bind(Some(0x5000)), Some(400)),
            (BIND, None),
            (BIND, None),
            (bind(Some(CHANNEL + 1)), Some(400)),
        ],
    );
}

#[test]
fn wrong_credentials_are_refused() {
    let key = Some([0; 16]);
    let username = Some("other");
    for (name, request, expected_code, closes) in [
        ("Password", Request { key, ..SIGNED }, 401, true),
        ("Username", Request { username, ..SIGNED }, 401, true),
        (
            "No signature",
            Request {
                key: None,
                ..SIGNED
            },
            401,
            true,
        ),
        (
            "Nonce",
            Request {
                nonce: "other",
                ..SIGNED
            },
            438,
            false,
        ),
    ] {
        let mut allocation = allocation();
        let mut reply = VecDeque::new();
        let frame = TurnFrame::Stun(request.to_bytes());
        let result = allocation.handle_frame(frame, Instant::now(), &mut reply);
        let closed = matches!(result, Err(TurnError::WrongCredential));
        assert_eq!(closed, closes, "case: {name}");
        let code = parse(reply.make_contiguous()).error_code();
        assert_eq!(
            code.map(|(code, _)| code),
            Some(expected_code),
            "case: {name}"
        );
        assert_eq!(allocation.expires_at(), None, "case: {name}");
    }
}

#[test]
fn packets_are_relayed_to_the_sfu_only() {
    let on_channel = |channel| TurnFrame::ChannelData {
        channel,
        payload: b"hello".to_vec(),
    };
    let to = |peer_addr| TurnFrame::Stun(send_indication(peer_addr, b"hello"));
    let allocated = &[(SIGNED, None)][..];
    let bound = &[(SIGNED, None), (BIND, None)][..];
    for (name, requests, frame, relays) in [
        ("Indication, no allocation", &[][..], to(SFU_ADDR), false),
        ("Indication to the SFU", allocated, to(SFU_ADDR), true),
        (
            "Indication elsewhere",
            allocated,
            to(OTHER_PEER_ADDR),
            false,
        ),
        ("Channel not bound", allocated, on_channel(CHANNEL), false),
        ("Channel bound", bound, on_channel(CHANNEL), true),
        ("Other channel bound", bound, on_channel(CHANNEL + 1), false),
    ] {
        let relayed = assert_answers(name, requests)
            .handle_frame(frame, Instant::now(), &mut VecDeque::new())
            .expect("the connection should go on");
        let expected = relays.then(|| (SFU_ADDR, b"hello".to_vec()));
        assert_eq!(relayed, expected, "case: {name}");
    }
}

#[test]
fn repeated_allocate_gets_the_same_answer() {
    let (mut allocation, now) = (allocation(), Instant::now());
    let request = SIGNED.to_bytes();
    // Browsers send it again when the answer takes more than 250 ms.
    let [first, second] = [now, now + Duration::from_millis(250)].map(|now| {
        let mut reply = VecDeque::new();
        let frame = TurnFrame::Stun(request.clone());
        let relayed = allocation.handle_frame(frame, now, &mut reply);
        relayed.expect("the connection should go on");
        reply
    });
    assert_eq!(first, second);
    let expires_at = now + Duration::from_mins(10);
    assert_eq!(allocation.expires_at(), Some(expires_at));
}

#[test]
fn refresh_moves_the_expiry() {
    let mut allocation = assert_answers("Allocate", &[(SIGNED, None)]);
    let now = Instant::now() + Duration::from_mins(1);
    for (lifetime, granted) in [
        (None, 600),
        (Some(1), 600),
        (Some(1200), 1200),
        (Some(u32::MAX), 3600),
        // Deletes the allocation.
        (Some(0), 0),
    ] {
        let method = Method::Refresh;
        let request = Request {
            method,
            lifetime,
            ..SIGNED
        };
        let mut reply = VecDeque::new();
        allocation
            .handle_frame(TurnFrame::Stun(request.to_bytes()), now, &mut reply)
            .expect("the connection should go on");
        assert_eq!(parse(reply.make_contiguous()).lifetime(), Some(granted));
        let expires_at = now + Duration::from_secs(granted.into());
        assert_eq!(allocation.expires_at(), Some(expires_at));
    }
}
