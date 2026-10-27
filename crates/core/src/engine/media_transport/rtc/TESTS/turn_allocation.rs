use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};

use is::stun::{Class, Method, StunMessage, StunMessageBuilder, TransId};

use crate::engine::media_transport::rtc::{
    test_support::serialize_stun_message,
    turn_allocation::{
        ALLOCATION_LIFETIME_SECS, ALLOCATION_MISMATCH_CODE, TurnAction, TurnAllocation,
    },
};

const RELAYED_ADDR: SocketAddr =
    SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 50_000));
const CLIENT_ADDR: SocketAddr =
    SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 7), 40_000));

fn stun_message(method: Method, class: Class, trans_id: TransId) -> Vec<u8> {
    let builder = StunMessageBuilder::new();
    let builder = match method {
        Method::Binding => builder.binding(),
        Method::Allocate => builder.allocate(),
        Method::Refresh => builder.refresh(),
        Method::Send => builder.send(),
        Method::Data => builder.data(),
        Method::CreatePermission => builder.create_permission(),
        Method::ChannelBind => builder.channel_bind(),
        Method::Unknown => panic!("cannot build a message with an unknown method"),
    };
    let builder = match class {
        Class::Request => builder.request(),
        Class::Indication => builder.indication(),
        Class::Success => builder.success(),
        Class::Failure => builder.failure(),
        Class::Unknown => panic!("cannot build a message with an unknown class"),
    };
    // Credentials are only checked for presence, the 401 challenge is for requests without.
    serialize_stun_message(&builder.username("u").build(trans_id), None)
        .expect("stun message should have a correct format")
}

/// Bytes of the reply, failing the test for any other action.
fn reply_bytes(action: TurnAction) -> Vec<u8> {
    match action {
        TurnAction::Reply { bytes, .. } => bytes,
        _ => panic!("should return the answer"),
    }
}

#[test]
fn first_allocation_succeeds() {
    let mut allocation = TurnAllocation::new(RELAYED_ADDR, CLIENT_ADDR, "r", "u", "p");
    let trans_id = TransId::new();
    let request = stun_message(Method::Allocate, Class::Request, trans_id);
    let reply_bytes = reply_bytes(
        allocation
            .handle_stun_request(&request)
            .expect("should be able to reply"),
    );
    assert!(allocation.allocated());
    let reply = StunMessage::parse(&reply_bytes).expect("reply should be correctly formed");
    assert_eq!(reply.method(), Method::Allocate);
    assert_eq!(reply.class(), Class::Success);
    assert_eq!(reply.trans_id(), trans_id);
    assert_eq!(reply.xor_relayed_address(), Some(RELAYED_ADDR));
    assert_eq!(reply.xor_peer_address(), None);
    // `mapped_address` reads the XOR-MAPPED-ADDRESS attribute.
    assert_eq!(reply.mapped_address(), Some(CLIENT_ADDR));
    assert_eq!(reply.lifetime(), Some(ALLOCATION_LIFETIME_SECS));
}

#[test]
fn second_allocation_is_rejected_with_mismatch() {
    let mut allocation = TurnAllocation::new(RELAYED_ADDR, CLIENT_ADDR, "r", "u", "p");
    let trans_id = TransId::new();
    let request = stun_message(Method::Allocate, Class::Request, trans_id);
    allocation
        .handle_stun_request(&request)
        .expect("should be able to reply");
    assert!(allocation.allocated());
    let second_trans_id = TransId::new();
    let request = stun_message(Method::Allocate, Class::Request, second_trans_id);
    let reply_bytes = reply_bytes(
        allocation
            .handle_stun_request(&request)
            .expect("should be able to reply"),
    );
    assert!(allocation.allocated());
    let reply = StunMessage::parse(&reply_bytes).expect("reply should be correctly formed");
    assert_eq!(reply.method(), Method::Allocate);
    assert_eq!(reply.class(), Class::Failure);
    assert_eq!(reply.trans_id(), second_trans_id);
    assert_eq!(
        reply.error_code(),
        Some((ALLOCATION_MISMATCH_CODE, "Allocation Mismatch"))
    );
    assert_eq!(reply.xor_relayed_address(), None);
    assert_eq!(reply.lifetime(), None);
}

#[test]
fn request_before_allocation_is_rejected_with_mismatch() {
    let mut allocation = TurnAllocation::new(RELAYED_ADDR, CLIENT_ADDR, "r", "u", "p");
    let trans_id = TransId::new();
    let action = allocation
        .handle_stun_request(&stun_message(Method::ChannelBind, Class::Request, trans_id))
        .expect("should be able to reply");
    let TurnAction::Reply {
        bytes,
        should_close,
        ..
    } = action
    else {
        panic!("should return the answer");
    };
    assert!(should_close);
    assert!(!allocation.allocated());
    let reply = StunMessage::parse(&bytes).expect("reply should be correctly formed");
    assert_eq!(reply.method(), Method::ChannelBind);
    assert_eq!(reply.class(), Class::Failure);
    assert_eq!(reply.trans_id(), trans_id);
    assert_eq!(
        reply.error_code(),
        Some((ALLOCATION_MISMATCH_CODE, "Allocation Mismatch"))
    );
}
