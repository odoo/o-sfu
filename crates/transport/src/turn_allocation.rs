//! Server side of a TURN allocation, as seen by a client connected over a stream transport.
//! - TURN: <https://www.rfc-editor.org/rfc/rfc8656.html>
//!
//! The SFU is not a real relay: the relayed address is invented, and the media sent through
//! it is handed to the packet loop instead of leaving the host. The SFU is the only peer a
//! client can reach.

use std::{
    collections::VecDeque,
    net::{IpAddr, SocketAddr},
    ops::RangeInclusive,
    time::{Duration, Instant},
};

use is::{
    StunError,
    stun::{Class, Method, StunMessage, StunMessageBuilder, TransId},
};
use md5::{Digest, Md5};
use o_sfu_rfc::turn_framing::{MAX_FRAME_SIZE, TurnFrame};
use secrecy::{ExposeSecret, SecretString};
use str0m::crypto::from_feature_flags;
use thiserror::Error;

const REALM: &str = "o-sfu";
/// Default of RFC 8656 section 3.2.
const ALLOCATION_LIFETIME_SECS: u32 = 600;
/// Maximum recommended by RFC 8656 section 7.2.
const ALLOCATION_LIFETIME_MAX_SECS: u32 = 3600;
/// Range of RFC 8656 section 12.
const CHANNEL_NUMBERS: RangeInclusive<u16> = 0x4000..=0x4FFF;

type ErrorCode = (u16, &'static str);
const BAD_REQUEST: ErrorCode = (400, "Bad Request");
const UNAUTHORIZED: ErrorCode = (401, "Unauthorized");
const FORBIDDEN: ErrorCode = (403, "Forbidden");
const ALLOCATION_MISMATCH: ErrorCode = (437, "Allocation Mismatch");
const STALE_NONCE: ErrorCode = (438, "Stale Nonce");

#[derive(Debug, Error)]
pub(super) enum TurnError {
    #[error(transparent)]
    Stun(#[from] StunError),
    #[error("client used a wrong username or password")]
    WrongCredential,
}

/// Long term credential: <https://www.rfc-editor.org/rfc/rfc8489.html#section-9.2.2>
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

    fn signed(&self, message: &StunMessage<'_>) -> bool {
        message.username() == Some(&self.username) && message.verify(&self.key, sha1_hmac)
    }
}

struct Allocated {
    /// Id of the Allocate request, which clients send again when the answer is late.
    trans_id: TransId,
    expires_at: Instant,
    /// Channel number and the SFU address it leads to.
    channel: Option<(u16, SocketAddr)>,
}

/// Permissions are not tracked and channel bindings do not expire: both limit which peers
/// may use the allocation, and its only peer is the SFU.
pub(super) struct TurnAllocation<'a> {
    credential: &'a TurnCredential,
    nonce: String,
    relayed_addr: SocketAddr,
    /// The TLS terminator when there is one, not the real client.
    client_addr: SocketAddr,
    sfu_ip: IpAddr,
    allocated: Option<Allocated>,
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
            allocated: None,
        }
    }

    pub(super) fn expires_at(&self) -> Option<Instant> {
        Some(self.allocated.as_ref()?.expires_at)
    }

    pub(super) fn channel_to(&self, sfu_addr: SocketAddr) -> Option<u16> {
        let (number, bound_addr) = self.allocated.as_ref()?.channel?;
        (bound_addr == sfu_addr).then_some(number)
    }

    /// Handles one frame sent by the client, the answer to a request goes to `outgoing`.
    ///
    /// Returns the packet to hand to the SFU when the frame relays one, with the SFU address
    /// it is for.
    ///
    /// # Errors
    ///
    /// Returns [`TurnError`] when the connection must close, once `outgoing` is written.
    pub(super) fn handle_frame(
        &mut self,
        frame: TurnFrame,
        now: Instant,
        outgoing: &mut VecDeque<u8>,
    ) -> Result<Option<(SocketAddr, Vec<u8>)>, TurnError> {
        let bytes = match frame {
            TurnFrame::Stun(bytes) => bytes,
            TurnFrame::ChannelData { channel, payload } => {
                let bound = self
                    .allocated
                    .as_ref()
                    .and_then(|allocated| allocated.channel);
                return Ok(match bound {
                    Some((number, sfu_addr)) if number == channel => Some((sfu_addr, payload)),
                    _ => None,
                });
            }
        };
        let message = StunMessage::parse(&bytes)?;
        if !message.is_send_indication() {
            self.answer(&message, now, outgoing)?;
            return Ok(None);
        }
        let data = message.data().filter(|_data| self.allocated.is_some());
        Ok(self
            .sfu_addr_of(&message)
            .ok()
            .zip(data.map(<[u8]>::to_vec)))
    }

    fn answer(
        &mut self,
        message: &StunMessage<'_>,
        now: Instant,
        outgoing: &mut VecDeque<u8>,
    ) -> Result<(), TurnError> {
        let builder = StunMessageBuilder::new();
        let reply = match (message.class(), message.method()) {
            (Class::Request, Method::Allocate) => builder.allocate(),
            (Class::Request, Method::Refresh) => builder.refresh(),
            (Class::Request, Method::CreatePermission) => builder.create_permission(),
            (Class::Request, Method::ChannelBind) => builder.channel_bind(),
            _ => return Ok(()),
        };
        let refusal = if message.username().is_none() {
            // Clients learn the realm and nonce from the answer to their first request.
            Some((UNAUTHORIZED, Ok(())))
        } else if message.nonce() != Some(&self.nonce) {
            Some((STALE_NONCE, Ok(())))
        } else if !self.credential.signed(message) {
            Some((UNAUTHORIZED, Err(TurnError::WrongCredential)))
        } else {
            None
        };
        if let Some(((code, reason), outcome)) = refusal {
            let challenge = reply
                .failure()
                .error_code(code, reason)
                .realm(REALM)
                .nonce(&self.nonce)
                .build(message.trans_id());
            // The client may not know the key, so a challenge is never signed.
            write_message(&challenge, None, outgoing)?;
            return outcome;
        }
        let sfu_addr = self.sfu_addr_of(message);
        let success = reply.clone().success();
        let reply = match (message.method(), &mut self.allocated) {
            (Method::Allocate, allocated) => allocate(allocated, message, now).map(|lifetime| {
                success
                    .xor_relayed_address(self.relayed_addr)
                    .xor_mapped_address(self.client_addr)
                    .lifetime(lifetime)
            }),
            (_, None) => Err(ALLOCATION_MISMATCH),
            (Method::Refresh, Some(allocated)) => {
                Ok(success.lifetime(allocated.refresh(message, now)))
            }
            (Method::CreatePermission, Some(_)) => sfu_addr.map(|_sfu_addr| success),
            (_, Some(allocated)) => sfu_addr
                .and_then(|sfu_addr| allocated.bind_channel(message, sfu_addr))
                .map(|()| success),
        }
        .unwrap_or_else(|(code, reason)| reply.failure().error_code(code, reason))
        .build(message.trans_id());
        write_message(&reply, Some(&self.credential.key), outgoing)?;
        Ok(())
    }

    fn sfu_addr_of(&self, message: &StunMessage<'_>) -> Result<SocketAddr, ErrorCode> {
        let peer_addr = message.xor_peer_address().ok_or(BAD_REQUEST)?;
        if peer_addr.ip() != self.sfu_ip {
            return Err(FORBIDDEN);
        }
        Ok(peer_addr)
    }
}

/// Returns the granted lifetime. A request sent twice gets the same answer twice.
fn allocate(
    allocated: &mut Option<Allocated>,
    message: &StunMessage<'_>,
    now: Instant,
) -> Result<u32, ErrorCode> {
    let lifetime = granted_lifetime(message);
    let allocated = allocated.get_or_insert(Allocated {
        trans_id: message.trans_id(),
        expires_at: now + Duration::from_secs(lifetime.into()),
        channel: None,
    });
    if allocated.trans_id != message.trans_id() {
        return Err(ALLOCATION_MISMATCH);
    }
    Ok(lifetime)
}

impl Allocated {
    /// A zero lifetime ends the allocation now.
    fn refresh(&mut self, message: &StunMessage<'_>, now: Instant) -> u32 {
        let lifetime = match message.lifetime() {
            Some(0) => 0,
            _ => granted_lifetime(message),
        };
        self.expires_at = now + Duration::from_secs(lifetime.into());
        lifetime
    }

    /// The SFU offers one address per session, so one channel is enough.
    fn bind_channel(
        &mut self,
        message: &StunMessage<'_>,
        sfu_addr: SocketAddr,
    ) -> Result<(), ErrorCode> {
        let number = message
            .channel_number()
            .filter(|number| CHANNEL_NUMBERS.contains(number))
            .ok_or(BAD_REQUEST)?;
        let requested = (number, sfu_addr);
        if *self.channel.get_or_insert(requested) != requested {
            return Err(BAD_REQUEST);
        }
        Ok(())
    }
}

fn granted_lifetime(message: &StunMessage<'_>) -> u32 {
    message
        .lifetime()
        .unwrap_or(ALLOCATION_LIFETIME_SECS)
        .clamp(ALLOCATION_LIFETIME_SECS, ALLOCATION_LIFETIME_MAX_SECS)
}

fn write_message(
    message: &StunMessage<'_>,
    key: Option<&[u8]>,
    outgoing: &mut VecDeque<u8>,
) -> Result<(), StunError> {
    let mut buffer = [0; MAX_FRAME_SIZE];
    let length = message.to_bytes(key, &mut buffer, sha1_hmac)?;
    outgoing.extend(buffer.iter().take(length));
    Ok(())
}

fn sha1_hmac(key: &[u8], payloads: &[&[u8]]) -> [u8; 20] {
    from_feature_flags()
        .sha1_hmac_provider
        .sha1_hmac(key, payloads)
}
