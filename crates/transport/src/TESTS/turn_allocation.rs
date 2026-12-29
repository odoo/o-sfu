use std::{
    net::{IpAddr, SocketAddr},
    time::{Duration, Instant},
};

use is::stun::{Class, Method, StunMessage, StunMessageBuilder, TransId};
use o_sfu_rfc::turn_framing::{ChannelData, TurnFrame};
use secrecy::SecretString;
use str0m::crypto::from_feature_flags;

use crate::{
    test_support::serialize_stun_message,
    turn_allocation::{
        ALLOCATION_LIFETIME_MAX_SECS, ALLOCATION_LIFETIME_SECS, TurnAction, TurnAllocation,
        TurnCredential, data_indication,
    },
};

const NONCE: &str = "test-nonce";
/// `MD5("user:o-sfu:pass")`, computed with `printf %s user:o-sfu:pass | md5sum`.
const KEY: [u8; 16] = [
    0x30, 0xff, 0xdd, 0x96, 0x1c, 0xc6, 0x59, 0x9d, 0xa8, 0xf0, 0xc3, 0x56, 0xe2, 0x8b, 0x49, 0xbf,
];
const CHANNEL: u16 = 0x4001;

fn sfu_addr() -> SocketAddr {
    SocketAddr::from(([203, 0, 113, 10], 40_000))
}

fn other_peer_addr() -> SocketAddr {
    SocketAddr::from(([10, 0, 0, 1], 40_000))
}

fn relayed_addr() -> SocketAddr {
    SocketAddr::from(([192, 0, 2, 1], 50_000))
}

fn client_addr() -> SocketAddr {
    SocketAddr::from(([198, 51, 100, 7], 40_000))
}

fn credential() -> TurnCredential {
    TurnCredential::new("user", &SecretString::from("pass"))
}

fn pending(credential: &TurnCredential) -> TurnAllocation<'_> {
    TurnAllocation::new(
        credential,
        NONCE.to_owned(),
        relayed_addr(),
        client_addr(),
        IpAddr::from([203, 0, 113, 10]),
    )
}

/// Attributes of a request, on top of a valid credential.
#[derive(Default, Clone, Copy)]
struct Attributes {
    lifetime: Option<u32>,
    peer_addr: Option<SocketAddr>,
    channel: Option<u16>,
}

fn request(method: Method, attributes: Attributes) -> Vec<u8> {
    let builder = StunMessageBuilder::new();
    let mut builder = match method {
        Method::Allocate => builder.allocate(),
        Method::Refresh => builder.refresh(),
        Method::CreatePermission => builder.create_permission(),
        Method::ChannelBind => builder.channel_bind(),
        other => panic!("{other:?} is not a TURN request"),
    }
    .request()
    .username("user")
    .realm("o-sfu")
    .nonce(NONCE);
    if let Some(lifetime) = attributes.lifetime {
        builder = builder.lifetime(lifetime);
    }
    if let Some(peer_addr) = attributes.peer_addr {
        builder = builder.xor_peer_address(peer_addr);
    }
    if let Some(channel) = attributes.channel {
        builder = builder.channel_number(channel);
    }
    serialize_stun_message(&builder.build(TransId::new()), Some(&KEY))
        .expect("request should serialize")
}

fn send_indication(peer_addr: SocketAddr, data: &[u8]) -> Vec<u8> {
    let message = StunMessageBuilder::new()
        .send()
        .indication()
        .xor_peer_address(peer_addr)
        .data(data)
        .build(TransId::new());
    serialize_stun_message(&message, None).expect("indication should serialize")
}

fn handle(allocation: &mut TurnAllocation<'_>, bytes: Vec<u8>, now: Instant) -> TurnAction {
    allocation
        .handle_frame(TurnFrame::Stun(bytes), now)
        .expect("a valid message should be handled")
}

/// Sends a request and checks its reply answers it and is signed. Returns the error code, if
/// any, and whether the connection should close.
#[track_caller]
fn outcome(
    allocation: &mut TurnAllocation<'_>,
    method: Method,
    attributes: Attributes,
    now: Instant,
) -> (Option<u16>, bool) {
    let request = request(method, attributes);
    let request_id = StunMessage::parse(&request)
        .expect("request should parse")
        .trans_id();
    let TurnAction::Reply {
        bytes,
        should_close,
    } = handle(allocation, request, now)
    else {
        panic!("a request should get a reply");
    };
    let reply = StunMessage::parse(&bytes).expect("reply should parse");
    assert_eq!(reply.method(), method);
    assert_eq!(reply.trans_id(), request_id);
    assert!(is_signed(&reply), "the reply should be signed");
    let code = reply.error_code().map(|(code, _reason)| code);
    let class = if code.is_some() {
        Class::Failure
    } else {
        Class::Success
    };
    assert_eq!(reply.class(), class);
    (code, should_close)
}

fn is_signed(message: &StunMessage<'_>) -> bool {
    let provider = from_feature_flags();
    message.verify(&KEY, |key, payloads| {
        provider.sha1_hmac_provider.sha1_hmac(key, payloads)
    })
}

fn allocated(credential: &TurnCredential, now: Instant) -> TurnAllocation<'_> {
    let mut allocation = pending(credential);
    assert_eq!(
        outcome(
            &mut allocation,
            Method::Allocate,
            Attributes::default(),
            now
        ),
        (None, false)
    );
    allocation
}

#[test]
fn request_without_credential_is_challenged() {
    let credential = credential();
    let mut allocation = pending(&credential);
    let message = StunMessageBuilder::new()
        .allocate()
        .request()
        .build(TransId::new());
    let bytes = serialize_stun_message(&message, None).expect("request should serialize");
    let TurnAction::Reply {
        bytes,
        should_close,
    } = handle(&mut allocation, bytes, Instant::now())
    else {
        panic!("the request should get a reply");
    };
    assert!(!should_close, "the client needs the challenge to answer it");
    let reply = StunMessage::parse(&bytes).expect("reply should parse");
    assert_eq!(reply.trans_id(), message.trans_id());
    assert_eq!(reply.error_code(), Some((401, "Unauthorized")));
    assert_eq!(reply.realm(), Some("o-sfu"));
    assert_eq!(reply.nonce(), Some(NONCE));
    assert!(!is_signed(&reply));
    assert_eq!(allocation.expires_at(), None);
}

#[test]
fn wrong_credentials_are_refused() {
    let cases = [
        ("wrong password", "user", NONCE, Some([0; 16]), 401, true),
        ("wrong username", "other", NONCE, Some(KEY), 401, true),
        ("missing signature", "user", NONCE, None, 401, true),
        ("wrong nonce", "user", "other", Some(KEY), 438, false),
    ];
    for (name, username, nonce, key, expected_code, expected_close) in cases {
        let credential = credential();
        let mut allocation = pending(&credential);
        let message = StunMessageBuilder::new()
            .allocate()
            .request()
            .username(username)
            .realm("o-sfu")
            .nonce(nonce)
            .build(TransId::new());
        let bytes = serialize_stun_message(&message, key.as_ref().map(<[u8; 16]>::as_slice))
            .expect("request should serialize");
        let TurnAction::Reply {
            bytes,
            should_close,
        } = handle(&mut allocation, bytes, Instant::now())
        else {
            panic!("case: {name}, the request should get a reply");
        };
        let reply = StunMessage::parse(&bytes).expect("reply should parse");
        let code = reply.error_code().map(|(code, _reason)| code);
        assert_eq!(code, Some(expected_code), "case: {name}");
        assert_eq!(should_close, expected_close, "case: {name}");
        assert_eq!(allocation.expires_at(), None, "case: {name}");
    }
}

#[test]
fn allocation_returns_its_addresses_and_lifetime() {
    let credential = credential();
    let mut allocation = pending(&credential);
    let now = Instant::now();
    let TurnAction::Reply {
        bytes,
        should_close,
    } = handle(
        &mut allocation,
        request(Method::Allocate, Attributes::default()),
        now,
    )
    else {
        panic!("the request should get a reply");
    };
    assert!(!should_close);
    let reply = StunMessage::parse(&bytes).expect("reply should parse");
    assert_eq!(reply.class(), Class::Success);
    assert!(is_signed(&reply));
    assert_eq!(reply.xor_relayed_address(), Some(relayed_addr()));
    // `mapped_address` reads the XOR-MAPPED-ADDRESS attribute.
    assert_eq!(reply.mapped_address(), Some(client_addr()));
    assert_eq!(reply.lifetime(), Some(ALLOCATION_LIFETIME_SECS));
    assert_eq!(
        allocation.expires_at(),
        Some(now + Duration::from_secs(ALLOCATION_LIFETIME_SECS.into()))
    );
}

#[test]
fn requests_in_the_wrong_state_are_a_mismatch() {
    let credential = credential();
    let now = Instant::now();
    for method in [
        Method::Refresh,
        Method::CreatePermission,
        Method::ChannelBind,
    ] {
        assert_eq!(
            outcome(
                &mut pending(&credential),
                method,
                Attributes::default(),
                now
            ),
            (Some(437), true),
            "{method:?} before the allocation"
        );
    }
    assert_eq!(
        outcome(
            &mut allocated(&credential, now),
            Method::Allocate,
            Attributes::default(),
            now
        ),
        (Some(437), true),
        "second allocation"
    );
}

#[test]
fn refresh_moves_the_expiry() {
    let credential = credential();
    let now = Instant::now();
    let mut allocation = allocated(&credential, now);
    let later = now + Duration::from_mins(1);
    for (requested, granted) in [
        (None, ALLOCATION_LIFETIME_SECS),
        (Some(1), ALLOCATION_LIFETIME_SECS),
        (Some(1200), 1200),
        (Some(u32::MAX), ALLOCATION_LIFETIME_MAX_SECS),
    ] {
        let attributes = Attributes {
            lifetime: requested,
            ..Attributes::default()
        };
        assert_eq!(
            outcome(&mut allocation, Method::Refresh, attributes, later),
            (None, false)
        );
        assert_eq!(
            allocation.expires_at(),
            Some(later + Duration::from_secs(granted.into())),
            "requested {requested:?}"
        );
    }
}

#[test]
fn zero_lifetime_deletes_the_allocation() {
    let credential = credential();
    let now = Instant::now();
    let mut allocation = allocated(&credential, now);
    let attributes = Attributes {
        lifetime: Some(0),
        ..Attributes::default()
    };
    assert_eq!(
        outcome(&mut allocation, Method::Refresh, attributes, now),
        (None, true)
    );
    assert_eq!(allocation.expires_at(), None);
    assert_eq!(
        handle(&mut allocation, send_indication(sfu_addr(), b"late"), now),
        TurnAction::Ignore
    );
}

#[test]
fn only_the_sfu_can_be_a_peer() {
    let credential = credential();
    let now = Instant::now();
    for method in [Method::CreatePermission, Method::ChannelBind] {
        for (peer_addr, expected) in [
            (Some(sfu_addr()), None),
            (Some(other_peer_addr()), Some(403)),
            (None, Some(400)),
        ] {
            let attributes = Attributes {
                peer_addr,
                channel: Some(CHANNEL),
                ..Attributes::default()
            };
            assert_eq!(
                outcome(&mut allocated(&credential, now), method, attributes, now),
                (expected, false),
                "{method:?} to {peer_addr:?}"
            );
        }
    }
}

#[test]
fn send_indications_are_relayed_to_the_sfu_only() {
    let credential = credential();
    let now = Instant::now();
    assert_eq!(
        handle(
            &mut pending(&credential),
            send_indication(sfu_addr(), b"early"),
            now
        ),
        TurnAction::Ignore,
        "nothing is relayed before the allocation"
    );
    let mut allocation = allocated(&credential, now);
    assert_eq!(
        handle(&mut allocation, send_indication(sfu_addr(), b"hello"), now),
        TurnAction::Relay {
            sfu_addr: sfu_addr(),
            packet: b"hello".to_vec()
        }
    );
    assert_eq!(
        handle(
            &mut allocation,
            send_indication(other_peer_addr(), b"hello"),
            now
        ),
        TurnAction::Ignore
    );
}

#[test]
fn channel_carries_data_once_bound() {
    let credential = credential();
    let now = Instant::now();
    let mut allocation = allocated(&credential, now);
    let channel_data = |channel| {
        TurnFrame::ChannelData(
            ChannelData::try_new(channel, b"hello".to_vec()).expect("payload should fit"),
        )
    };
    let relay = |allocation: &mut TurnAllocation<'_>, channel| {
        allocation
            .handle_frame(channel_data(channel), now)
            .expect("channel data should be handled")
    };
    assert_eq!(relay(&mut allocation, CHANNEL), TurnAction::Ignore);
    assert_eq!(allocation.channel_to(sfu_addr()), None);

    let bind = |channel| Attributes {
        peer_addr: Some(sfu_addr()),
        channel: Some(channel),
        ..Attributes::default()
    };
    // Browsers repeat the binding to refresh it.
    for _ in 0..2 {
        assert_eq!(
            outcome(&mut allocation, Method::ChannelBind, bind(CHANNEL), now),
            (None, false)
        );
    }
    assert_eq!(allocation.channel_to(sfu_addr()), Some(CHANNEL));
    assert_eq!(
        relay(&mut allocation, CHANNEL),
        TurnAction::Relay {
            sfu_addr: sfu_addr(),
            packet: b"hello".to_vec()
        }
    );
    assert_eq!(relay(&mut allocation, CHANNEL + 1), TurnAction::Ignore);
    assert_eq!(
        outcome(&mut allocation, Method::ChannelBind, bind(CHANNEL + 1), now),
        (Some(400), false),
        "the SFU address is already bound to another channel"
    );
}

#[test]
fn channel_numbers_out_of_range_are_refused() {
    // The parser already rejects numbers outside of the wider range of RFC 5766.
    let credential = credential();
    let now = Instant::now();
    for channel in [None, Some(0x5000)] {
        let attributes = Attributes {
            peer_addr: Some(sfu_addr()),
            channel,
            ..Attributes::default()
        };
        assert_eq!(
            outcome(
                &mut allocated(&credential, now),
                Method::ChannelBind,
                attributes,
                now
            ),
            (Some(400), false),
            "{channel:?}"
        );
    }
}

#[test]
fn data_indication_names_its_sender() {
    let bytes = data_indication(sfu_addr(), b"hello").expect("packet should fit");
    let message = StunMessage::parse(&bytes).expect("indication should parse");
    assert_eq!(message.method(), Method::Data);
    assert_eq!(message.class(), Class::Indication);
    assert_eq!(message.xor_peer_address(), Some(sfu_addr()));
    assert_eq!(message.data(), Some(b"hello".as_slice()));
    assert!(data_indication(sfu_addr(), &[0; 4096]).is_err());
}
