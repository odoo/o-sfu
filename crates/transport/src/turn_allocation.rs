//! Server side of a TURN allocation, as seen by a client connected over a stream transport.
//! - TURN: <https://www.rfc-editor.org/rfc/rfc8656.html>
//!
//! The SFU is not a real relay: the relayed address is invented, and the media sent through
//! it is handed to the packet loop instead of leaving the host. Only what a browser needs to
//! allocate, bind a channel and relay media to the SFU is answered.
//!
//! One TCP connection carries exactly one allocation, so one [`TurnAllocation`] lives per
//! connection.

use std::net::SocketAddr;

use is::{
    StunError,
    stun::{Method, StunMessage, StunMessageBuilder},
};
use md5::{Digest, Md5};
use o_sfu_rfc::turn_framing::MAX_FRAME_SIZE;
use str0m::crypto::from_feature_flags;
use thiserror::Error;

/// Default lifetime according to RFC 8656: <https://www.rfc-editor.org/rfc/rfc8656.html#section-3.2-3>.
pub(super) const ALLOCATION_LIFETIME_SECS: u32 = 600;
/// Maximum recommended by RFC 8656: <https://www.rfc-editor.org/rfc/rfc8656.html#section-7.2-8>.
pub(super) const ALLOCATION_LIFETIME_MAX_SECS: u32 = 3600;
/// <https://www.rfc-editor.org/rfc/rfc8656.html#section-5-9>
pub(super) const ALLOCATION_MISMATCH_CODE: u16 = 437;

/// Why a message could not be answered. Either way the connection cannot go on: close it.
#[derive(Debug, Error)]
pub(super) enum TurnError {
    #[error("client sent an invalid STUN message")]
    InvalidMessage(#[source] StunError),
    #[error("failed to serialize the STUN reply")]
    Serialization(#[source] StunError),
    #[error("reply is above MAX_FRAME_SIZE")]
    ReplyTooLarge,
}

/// Action to execute following a STUN message handled by [`TurnAllocation`].
pub(super) enum TurnAction {
    ForwardPacket(Vec<u8>),
    Reply {
        /// Serialized and signed STUN reply.
        bytes: Vec<u8>,
        new_lifetime: Option<u32>,
        should_close: bool,
    },
    Ignore,
}

/// Where the allocation of a connection is in its life. One connection carries one
/// allocation, so `Deleted` is final: the caller is expected to close the connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AllocationState {
    Pending,
    Allocated,
    Deleted,
}

/// Turn allocation lifecycle. Provides method to format allocation messages
/// (request/success/error/refresh).
/// Allocation success is described by <https://www.rfc-editor.org/rfc/rfc8656.html#section-7.2-9>.
/// Allocation errors are described by <https://www.rfc-editor.org/rfc/rfc8656.html#name-receiving-an-allocate-error>.
/// Refresh is described by <https://www.rfc-editor.org/rfc/rfc8656.html#section-8.2-3>.
pub(super) struct TurnAllocation {
    /// Determined by the SFU.
    relayed_addr: SocketAddr,
    /// Derived from incoming stream.
    client_addr: SocketAddr,
    state: AllocationState,
    realm: String,
    username: String,
    password: String,
}

impl TurnAllocation {
    #[must_use]
    pub(super) fn new(
        relayed_addr: SocketAddr,
        client_addr: SocketAddr,
        realm: &str,
        username: &str,
        password: &str,
    ) -> Self {
        Self {
            relayed_addr,
            client_addr,
            state: AllocationState::Pending,
            realm: realm.to_owned(),
            username: username.to_owned(),
            password: password.to_owned(),
        }
    }

    #[cfg(test)]
    pub(super) fn allocated(&self) -> bool {
        self.state == AllocationState::Allocated
    }

    /// Handle the given STUN message and return what the caller must do: the reply to write,
    /// the new lifetime to arm and whether to close the connection.
    ///
    /// Messages that are not handled yet are ignored. On error, the caller should close the
    /// connection.
    pub(super) fn handle_stun_request(&mut self, payload: &[u8]) -> Result<TurnAction, TurnError> {
        let message = StunMessage::parse(payload).map_err(TurnError::InvalidMessage)?;
        if let Some(action) = self.check_state(&message)? {
            return Ok(action);
        }
        match message.method() {
            Method::Allocate if message.is_allocate_request() => self.handle_allocate(&message),
            Method::Refresh if message.is_refresh_request() => self.handle_refresh(&message),
            Method::CreatePermission if message.is_create_permission_request() => {
                self.handle_create_permission(&message)
            }
            Method::Send if message.is_send_indication() => {
                Ok(Self::handle_send_indication(&message))
            }
            _ => Ok(TurnAction::Ignore),
        }
    }

    /// Checks whether the allocation is in the expected state for the given message:
    /// Allocate requires a pending allocation, while all other supported requests require
    /// an existing allocation.
    ///
    /// Returns an Allocation Mismatch reply for requests received in an unexpected state.
    /// Indications and unsupported messages are silently ignored.
    fn check_state(&self, message: &StunMessage<'_>) -> Result<Option<TurnAction>, TurnError> {
        if self.state == AllocationState::Deleted {
            return Ok(Some(TurnAction::Ignore));
        }
        let expected = if message.method() == Method::Allocate {
            AllocationState::Pending
        } else {
            AllocationState::Allocated
        };
        if self.state == expected {
            return Ok(None);
        }
        let builder = if message.is_allocate_request() {
            StunMessageBuilder::new().allocate()
        } else if message.is_refresh_request() {
            StunMessageBuilder::new().refresh()
        } else if message.is_create_permission_request() {
            StunMessageBuilder::new().create_permission()
        } else if message.is_channel_bind_request() {
            StunMessageBuilder::new().channel_bind()
        } else {
            return Ok(None);
        };
        let mismatch = builder
            .failure()
            .error_code(ALLOCATION_MISMATCH_CODE, "Allocation Mismatch")
            .build(message.trans_id());
        self.reply(&mismatch, None, true).map(Some)
    }

    /// Returns the reply to the allocation request and the lifetime it grants, if any.
    fn handle_allocate(&mut self, message: &StunMessage<'_>) -> Result<TurnAction, TurnError> {
        let trans_id = message.trans_id();
        if message.username().is_none() {
            let challenge = StunMessageBuilder::new()
                .allocate()
                .failure()
                .error_code(401, "Unauthorized")
                .realm(&self.realm)
                .nonce("1234")
                .build(trans_id);
            return self.reply(&challenge, None, false);
        }
        self.state = AllocationState::Allocated;
        let success = StunMessageBuilder::new()
            .allocate()
            .success()
            .xor_relayed_address(self.relayed_addr)
            .xor_mapped_address(self.client_addr)
            .lifetime(ALLOCATION_LIFETIME_SECS)
            .build(trans_id);
        self.reply(&success, Some(ALLOCATION_LIFETIME_SECS), false)
    }

    fn handle_send_indication(message: &StunMessage<'_>) -> TurnAction {
        message.data().map_or(TurnAction::Ignore, |payload| {
            TurnAction::ForwardPacket(payload.to_vec())
        })
    }

    /// Returns the reply to the create permission request. Always true as long as the
    /// allocation has been accepted as the only peer talking to this client is the SFU
    /// itself.
    fn handle_create_permission(
        &self,
        message: &StunMessage<'_>,
    ) -> Result<TurnAction, TurnError> {
        let success = StunMessageBuilder::new()
            .create_permission()
            .success()
            .build(message.trans_id());
        self.reply(&success, None, false)
    }

    /// Returns the reply to the refresh request and the lifetime it grants, if any.
    fn handle_refresh(&mut self, message: &StunMessage<'_>) -> Result<TurnAction, TurnError> {
        let trans_id = message.trans_id();
        // Zero deletes the allocation, it must not be raised to the default below.
        let lifetime = match message.lifetime() {
            Some(0) => {
                self.state = AllocationState::Deleted;
                0
            }
            Some(desired) => desired.clamp(ALLOCATION_LIFETIME_SECS, ALLOCATION_LIFETIME_MAX_SECS),
            None => ALLOCATION_LIFETIME_SECS,
        };
        let success = StunMessageBuilder::new()
            .refresh()
            .success()
            .lifetime(lifetime)
            .build(trans_id);
        let should_close = self.state == AllocationState::Deleted;
        self.reply(&success, Some(lifetime), should_close)
    }

    /// Serializes the message, signed with the long term credential key as described in
    /// <https://www.rfc-editor.org/info/rfc8489/#section-9.2.2>, into a
    /// [`TurnAction::Reply`].
    fn reply(
        &self,
        message: &StunMessage<'_>,
        new_lifetime: Option<u32>,
        should_close: bool,
    ) -> Result<TurnAction, TurnError> {
        let mut buffer = [0u8; MAX_FRAME_SIZE];
        let provider = from_feature_flags();
        let sha1_hmac =
            |key: &[u8], payloads: &[&[u8]]| provider.sha1_hmac_provider.sha1_hmac(key, payloads);
        let mut hasher = Md5::new();
        hasher.update(&self.username);
        hasher.update(":");
        hasher.update(&self.realm);
        hasher.update(":");
        hasher.update(&self.password);
        let written = message
            .to_bytes(Some(&hasher.finalize()), &mut buffer, sha1_hmac)
            .map_err(TurnError::Serialization)?;
        let bytes = buffer
            .get(..written)
            .map(<[u8]>::to_vec)
            .ok_or(TurnError::ReplyTooLarge)?;
        Ok(TurnAction::Reply {
            bytes,
            new_lifetime,
            should_close,
        })
    }
}
