//! Complete RTC output dispatched to worker-local network adapters.
//!
//! [`RtcEgress::flush`] dispatches each turn after session rollback and mutable
//! RTC state access finish. UDP transmits retain staging order without a
//! cross-protocol completion order. A successful send means local socket
//! acceptance, not remote delivery.
//!
//! Tuple lookup during flush cannot distinguish output for a replaced connection.

use std::{net::SocketAddr, sync::Arc};

use o_sfu_telemetry::metrics::WorkerMetrics;
use str0m::net::{Protocol, Transmit};
use tracing::warn;

pub(crate) use self::outbox::OutboxEgress;
use self::udp::UdpEgress;
use super::packet_loop::RtcUdpSocket;

mod outbox;
mod udp;

#[cfg(test)]
#[path = "TESTS/mod.rs"]
mod tests;

/// Network output for one RTC worker.
///
/// The UDP socket and the outboxes of connections share this dispatch boundary
/// without moving session state or protocol-specific send mechanics into the
/// worker.
pub(super) struct RtcEgress {
    udp: UdpEgress,
    pub(super) outboxes: OutboxEgress,
}

impl RtcEgress {
    pub fn new(
        socket: RtcUdpSocket,
        candidate_addr: SocketAddr,
        metrics: Arc<WorkerMetrics>,
    ) -> Self {
        Self {
            udp: UdpEgress::new(socket, candidate_addr, metrics),
            outboxes: OutboxEgress::default(),
        }
    }

    /// Dispatches staged instructions and retains the vector capacity.
    ///
    /// Instructions for a remote address with an outbox are handed to it, whatever
    /// their protocol. TCP instructions without one are dropped and other non-UDP
    /// instructions are rejected, all before any UDP socket wait. The
    /// remaining UDP instructions retain their relative order across windows.
    /// UDP sources must match the announced candidate, including its port.
    /// Rejected instructions and socket failures do not suppress later output.
    /// Payloads remain owned until socket I/O completes. No output queue
    /// survives a completed flush.
    ///
    /// # Failure reporting
    ///
    /// Rejections log `reason = "unsupported_protocol"` or
    /// `reason = "source_mismatch"`. Send failures increment worker transport
    /// I/O counters and emit sampled warnings with `category`, `suppressed`
    /// and `destination`. Warnings include `raw_os_error` when available.
    /// Unexpected UDP send lengths use the same reporting without retrying
    /// potentially accepted bytes.
    ///
    /// The worker awaits the entire flush before applying its next input.
    /// Once draining begins, cancellation discards unsubmitted UDP output.
    pub async fn flush(&mut self, transmits: &mut Vec<Transmit>) {
        let outboxes = &self.outboxes;
        for transmit in transmits.extract_if(.., |transmit| {
            transmit.proto != Protocol::Udp || outboxes.serves(transmit)
        }) {
            match transmit.proto {
                Protocol::Udp | Protocol::Tcp => outboxes.enqueue(transmit),
                _ => report_rejection(&transmit, TransmitRejection::UnsupportedProtocol),
            }
        }
        self.udp.flush(transmits.drain(..)).await;
    }
}

#[derive(Clone, Copy)]
enum TransmitRejection {
    UnsupportedProtocol,
    SourceMismatch,
}

fn report_rejection(transmit: &Transmit, rejection: TransmitRejection) {
    let reason = match rejection {
        TransmitRejection::UnsupportedProtocol => "unsupported_protocol",
        TransmitRejection::SourceMismatch => "source_mismatch",
    };
    warn!(
        reason,
        proto = %transmit.proto,
        source = %transmit.source,
        destination = %transmit.destination,
        "rejected packet-loop transport instruction"
    );
}
