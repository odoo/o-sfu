//! Output handed to connections that own their socket, instead of the worker's UDP socket.
//!
//! The worker never touches those sockets and does not know what they speak. Each connection
//! registers an outbox for the remote address its client is seen at, and its own task frames
//! the packets and writes them.
//!
//! The egress only keeps weak handles to the outboxes (the session served by the connection
//! owns the strong reference) so that dropping a session cleans up the egress channel.

use std::collections::HashMap;

use str0m::net::Transmit;
use tokio::sync::mpsc::{self, error::TrySendError};
use tracing::debug;

use crate::state::demux::RemoteTransportAddr;

/// Weak outboxes of the connections served by one worker, keyed by remote address.
#[derive(Default)]
pub(crate) struct OutboxEgress {
    outbox_tx_by_remote: HashMap<RemoteTransportAddr, mpsc::WeakSender<Vec<u8>>>,
}

impl OutboxEgress {
    /// Routes output for `remote_addr` to `outbox_tx` without keeping it alive. Reaps the
    /// outboxes whose owner dropped them.
    pub fn register(
        &mut self,
        remote_addr: RemoteTransportAddr,
        outbox_tx: &mpsc::Sender<Vec<u8>>,
    ) {
        self.outbox_tx_by_remote
            .retain(|_, weak_tx| weak_tx.strong_count() > 0);
        self.outbox_tx_by_remote
            .insert(remote_addr, outbox_tx.downgrade());
    }

    /// Whether a connection registered for the destination of `transmit`.
    pub fn serves(&self, transmit: &Transmit) -> bool {
        self.outbox_tx_by_remote
            .contains_key(&destination_of(transmit))
    }

    /// Hands one transmit to the outbox of its destination without waiting.
    ///
    /// A closed outbox stays registered until the next registration, so what is still sent
    /// there is dropped here and does not fall back to the UDP socket.
    pub fn enqueue(&self, transmit: Transmit) {
        let destination = transmit.destination;
        let result = self
            .outbox_tx_by_remote
            .get(&destination_of(&transmit))
            .and_then(mpsc::WeakSender::upgrade)
            .ok_or("no session owns an outbox for it")
            .and_then(|outbox_tx| {
                outbox_tx
                    .try_send(transmit.contents.into())
                    .map_err(|error| match error {
                        TrySendError::Full(_packet) => "outbox full",
                        TrySendError::Closed(_packet) => "connection closed",
                    })
            });
        if let Err(reason) = result {
            debug!(%destination, reason, "dropped transmit");
        }
    }
}

fn destination_of(transmit: &Transmit) -> RemoteTransportAddr {
    RemoteTransportAddr::new(transmit.destination, transmit.proto)
}

#[cfg(test)]
#[path = "TESTS/outbox.rs"]
mod tests;
