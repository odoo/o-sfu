//! Server side of a TURN allocation, as seen by a client connected over a stream transport.
//! - TURN: <https://www.rfc-editor.org/rfc/rfc8656.html>
//!
//! The SFU is not a real relay: the relayed address is invented, and the media sent through
//! it is handed to the packet loop instead of leaving the host. The SFU is the only peer a
//! client can reach. Only what a browser needs to allocate, bind a channel and relay media to
//! the SFU is answered.
//!
//! One TCP connection carries exactly one allocation, so one [`TurnAllocation`] lives per
//! connection. This module does no I/O and reads no clock.

use std::{
    net::{IpAddr, SocketAddr},
    ops::RangeInclusive,
    time::{Duration, Instant},
};

use is::{
    StunError,
    stun::{Method, StunMessage, StunMessageBuilder, TransId},
};
use md5::{Digest, Md5};
use o_sfu_rfc::turn_framing::{ChannelData, MAX_FRAME_SIZE, TurnFrame, TurnFramingError};
use secrecy::{ExposeSecret, SecretString};
use str0m::crypto::from_feature_flags;
use thiserror::Error;

const REALM: &str = "o-sfu";
/// Default lifetime according to RFC 8656: <https://www.rfc-editor.org/rfc/rfc8656.html#section-3.2-3>.
pub(super) const ALLOCATION_LIFETIME_SECS: u32 = 600;
/// Maximum recommended by RFC 8656: <https://www.rfc-editor.org/rfc/rfc8656.html#section-7.2-8>.
pub(super) const ALLOCATION_LIFETIME_MAX_SECS: u32 = 3600;
/// Channel numbers a client may bind: <https://www.rfc-editor.org/rfc/rfc8656.html#section-12>.
const CHANNEL_NUMBERS: RangeInclusive<u16> = 0x4000..=0x4FFF;

const BAD_REQUEST: (u16, &str) = (400, "Bad Request");
const UNAUTHORIZED: (u16, &str) = (401, "Unauthorized");
const FORBIDDEN: (u16, &str) = (403, "Forbidden");
const ALLOCATION_MISMATCH: (u16, &str) = (437, "Allocation Mismatch");
const STALE_NONCE: (u16, &str) = (438, "Stale Nonce");

/// Why a message could not be answered. Either way the connection cannot go on: close it.
#[derive(Debug, Error)]
pub(super) enum TurnError {
    #[error("client sent an invalid STUN message: {0}")]
    InvalidMessage(#[source] StunError),
    #[error("failed to serialize a STUN message: {0}")]
    Serialization(#[source] StunError),
    #[error("STUN message is above MAX_FRAME_SIZE")]
    MessageTooLarge,
    #[error(transparent)]
    Framing(#[from] TurnFramingError),
}

/// Long term credential every client authenticates with, as described in
/// <https://www.rfc-editor.org/rfc/rfc8489.html#section-9.2.2>.
pub(super) struct TurnCredential {
    username: String,
    key: [u8; 16],
}

impl TurnCredential {
    pub(super) fn new(username: &str, password: &SecretString) -> Self {
        let mut hasher = Md5::new();
        for part in [username, ":", REALM, ":", password.expose_secret()] {
            hasher.update(part);
        }
        Self {
            username: username.to_owned(),
            key: hasher.finalize().into(),
        }
    }
}

/// What the connection must do after a frame was handled by [`TurnAllocation`].
#[derive(Debug, PartialEq)]
pub(super) enum TurnAction {
    /// Hand the packet to the SFU, which the client reaches at `sfu_addr`.
    Relay {
        sfu_addr: SocketAddr,
        packet: Vec<u8>,
    },
    /// Write the serialized STUN reply, then close the connection when `should_close`.
    Reply {
        bytes: Vec<u8>,
        should_close: bool,
    },
    Ignore,
}

/// Where the allocation of a connection is in its life. One connection carries one
/// allocation, so `Deleted` is final: the connection is about to close.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AllocationState {
    Pending,
    Allocated { expires_at: Instant },
    Deleted,
}

/// Channel bound by the client to one SFU address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ChannelBinding {
    number: u16,
    sfu_addr: SocketAddr,
}

/// TURN allocation lifecycle, from the first challenge to its deletion.
///
/// Permissions are not tracked and channel bindings do not expire: both limit which peers
/// may use the allocation, and its only peer is the SFU.
pub(super) struct TurnAllocation<'a> {
    credential: &'a TurnCredential,
    /// Given to the client in the challenge. One connection keeps the same nonce, so it only
    /// has to differ between connections.
    nonce: String,
    /// Invented by the SFU, unique per connection.
    relayed_addr: SocketAddr,
    /// Other end of the stream. A TLS terminator in front of the SFU hides the real client.
    client_addr: SocketAddr,
    /// The only IP a client may reach through the allocation.
    sfu_ip: IpAddr,
    state: AllocationState,
    channel: Option<ChannelBinding>,
}

impl<'a> TurnAllocation<'a> {
    #[must_use]
    pub(super) fn new(
        credential: &'a TurnCredential,
        nonce: String,
        relayed_addr: SocketAddr,
        client_addr: SocketAddr,
        sfu_ip: IpAddr,
    ) -> Self {
        Self {
            credential,
            nonce,
            relayed_addr,
            client_addr,
            sfu_ip,
            state: AllocationState::Pending,
            channel: None,
        }
    }

    /// When the allocation expires unless refreshed, `None` when there is none.
    pub(super) fn expires_at(&self) -> Option<Instant> {
        match self.state {
            AllocationState::Allocated { expires_at } => Some(expires_at),
            AllocationState::Pending | AllocationState::Deleted => None,
        }
    }

    /// Channel to use for packets coming from `sfu_addr`, if the client bound one.
    pub(super) fn channel_to(&self, sfu_addr: SocketAddr) -> Option<u16> {
        self.channel
            .filter(|channel| channel.sfu_addr == sfu_addr)
            .map(|channel| channel.number)
    }

    /// Handles one frame sent by the client.
    ///
    /// Relayed packets are only accepted while allocated. Requests must be authenticated.
    ///
    /// # Errors
    ///
    /// Returns [`TurnError`] when the connection cannot go on.
    pub(super) fn handle_frame(
        &mut self,
        frame: TurnFrame,
        now: Instant,
    ) -> Result<TurnAction, TurnError> {
        match frame {
            TurnFrame::Stun(bytes) => {
                let message = StunMessage::parse(&bytes).map_err(TurnError::InvalidMessage)?;
                if message.is_send_indication() {
                    return Ok(self.handle_send_indication(&message));
                }
                self.handle_request(&message, now)
            }
            TurnFrame::ChannelData(message) => Ok(self.handle_channel_data(message)),
        }
    }

    fn handle_request(
        &mut self,
        message: &StunMessage<'_>,
        now: Instant,
    ) -> Result<TurnAction, TurnError> {
        let reply = if message.is_allocate_request() {
            StunMessageBuilder::new().allocate()
        } else if message.is_refresh_request() {
            StunMessageBuilder::new().refresh()
        } else if message.is_create_permission_request() {
            StunMessageBuilder::new().create_permission()
        } else if message.is_channel_bind_request() {
            StunMessageBuilder::new().channel_bind()
        } else {
            return Ok(TurnAction::Ignore);
        };
        let trans_id = message.trans_id();
        if let Some(((code, reason), should_close)) = self.refuse_credential(message) {
            let challenge = reply
                .failure()
                .error_code(code, reason)
                .realm(REALM)
                .nonce(&self.nonce)
                .build(trans_id);
            // The client may not know the key, so a challenge is never signed.
            return Ok(TurnAction::Reply {
                bytes: serialize(&challenge, None)?,
                should_close,
            });
        }
        let outcome = match (message.method(), self.state) {
            (Method::Allocate, AllocationState::Pending) => Ok(Some(self.allocate(message, now))),
            (Method::Refresh, AllocationState::Allocated { .. }) => {
                Ok(Some(self.refresh(message, now)))
            }
            (Method::CreatePermission, AllocationState::Allocated { .. }) => {
                self.sfu_addr_of(message).map(|_sfu_addr| None)
            }
            (Method::ChannelBind, AllocationState::Allocated { .. }) => {
                self.bind_channel(message).map(|()| None)
            }
            _ => Err(ALLOCATION_MISMATCH),
        };
        let (reply, should_close) = match outcome {
            Ok(None) => (reply.success().build(trans_id), false),
            Ok(Some(lifetime)) if message.is_allocate_request() => {
                let success = reply
                    .success()
                    .xor_relayed_address(self.relayed_addr)
                    .xor_mapped_address(self.client_addr)
                    .lifetime(lifetime);
                (success.build(trans_id), false)
            }
            Ok(Some(lifetime)) => (
                reply.success().lifetime(lifetime).build(trans_id),
                self.state == AllocationState::Deleted,
            ),
            Err((code, reason)) => (
                reply.failure().error_code(code, reason).build(trans_id),
                (code, reason) == ALLOCATION_MISMATCH,
            ),
        };
        Ok(TurnAction::Reply {
            bytes: serialize(&reply, Some(&self.credential.key))?,
            should_close,
        })
    }

    /// Checks the long term credential of a request. Returns the error to answer and whether
    /// the connection should then close, or `None` when the request is authentic.
    ///
    /// Clients only learn the realm and nonce from the first challenge, so a request without
    /// credential is expected. One signed with the wrong key is not worth another try.
    fn refuse_credential(&self, message: &StunMessage<'_>) -> Option<((u16, &'static str), bool)> {
        let Some(username) = message.username() else {
            return Some((UNAUTHORIZED, false));
        };
        if message.nonce() != Some(self.nonce.as_str()) {
            return Some((STALE_NONCE, false));
        }
        let provider = from_feature_flags();
        let authentic = username == self.credential.username
            && message.verify(&self.credential.key, |key, payloads| {
                provider.sha1_hmac_provider.sha1_hmac(key, payloads)
            });
        (!authentic).then_some((UNAUTHORIZED, true))
    }

    fn allocate(&mut self, message: &StunMessage<'_>, now: Instant) -> u32 {
        let lifetime = granted_lifetime(message.lifetime());
        self.state = AllocationState::Allocated {
            expires_at: now + Duration::from_secs(lifetime.into()),
        };
        lifetime
    }

    /// Extends the allocation, or deletes it when the client asks for a zero lifetime.
    fn refresh(&mut self, message: &StunMessage<'_>, now: Instant) -> u32 {
        if message.lifetime() == Some(0) {
            self.state = AllocationState::Deleted;
            return 0;
        }
        self.allocate(message, now)
    }

    /// Binds a channel, or refreshes the binding when the client repeats it. The SFU offers
    /// one address per session, so one channel is enough.
    fn bind_channel(&mut self, message: &StunMessage<'_>) -> Result<(), (u16, &'static str)> {
        let sfu_addr = self.sfu_addr_of(message)?;
        let number = message
            .channel_number()
            .filter(|number| CHANNEL_NUMBERS.contains(number))
            .ok_or(BAD_REQUEST)?;
        let requested = ChannelBinding { number, sfu_addr };
        if self.channel.is_some_and(|channel| channel != requested) {
            return Err(BAD_REQUEST);
        }
        self.channel = Some(requested);
        Ok(())
    }

    /// Returns the peer named by a request when it is the SFU.
    fn sfu_addr_of(&self, message: &StunMessage<'_>) -> Result<SocketAddr, (u16, &'static str)> {
        let peer_addr = message.xor_peer_address().ok_or(BAD_REQUEST)?;
        if peer_addr.ip() != self.sfu_ip {
            return Err(FORBIDDEN);
        }
        Ok(peer_addr)
    }

    fn handle_send_indication(&self, message: &StunMessage<'_>) -> TurnAction {
        let allocated = matches!(self.state, AllocationState::Allocated { .. });
        match (self.sfu_addr_of(message), message.data()) {
            (Ok(sfu_addr), Some(data)) if allocated => TurnAction::Relay {
                sfu_addr,
                packet: data.to_vec(),
            },
            _ => TurnAction::Ignore,
        }
    }

    /// A channel can only be bound while allocated, so the binding is the only check needed.
    fn handle_channel_data(&self, message: ChannelData) -> TurnAction {
        match self.channel {
            Some(channel) if channel.number == message.channel() => TurnAction::Relay {
                sfu_addr: channel.sfu_addr,
                packet: message.into_payload(),
            },
            _ => TurnAction::Ignore,
        }
    }
}

fn granted_lifetime(requested: Option<u32>) -> u32 {
    requested
        .unwrap_or(ALLOCATION_LIFETIME_SECS)
        .clamp(ALLOCATION_LIFETIME_SECS, ALLOCATION_LIFETIME_MAX_SECS)
}

/// Wraps a packet the SFU sends from `sfu_addr`, for a client that bound no channel to it.
///
/// # Errors
///
/// Returns [`TurnError`] when the packet doesn't fit in a frame.
pub(super) fn data_indication(sfu_addr: SocketAddr, packet: &[u8]) -> Result<Vec<u8>, TurnError> {
    let indication = StunMessageBuilder::new()
        .data()
        .indication()
        .xor_peer_address(sfu_addr)
        .data(packet)
        .build(TransId::new());
    serialize(&indication, None)
}

/// Serializes the message, signed when a `key` is given.
fn serialize(message: &StunMessage<'_>, key: Option<&[u8]>) -> Result<Vec<u8>, TurnError> {
    let mut buffer = [0u8; MAX_FRAME_SIZE];
    let provider = from_feature_flags();
    let written = message
        .to_bytes(key, &mut buffer, |key, payloads| {
            provider.sha1_hmac_provider.sha1_hmac(key, payloads)
        })
        .map_err(TurnError::Serialization)?;
    buffer
        .get(..written)
        .map(<[u8]>::to_vec)
        .ok_or(TurnError::MessageTooLarge)
}
