//! Ordered UDP windows, announced-source validation and reusable message plans.
//!
//! Protocol dispatch leaves only UDP transmits in their original order. Each
//! window holds at most 64 datagrams and ends before a rejected source.
//! Planning borrows the staging drain directly. Submission retains payloads until
//! completion without copying bytes or retaining work across packet-loop turns.

use std::{net::SocketAddr, sync::Arc, vec::Drain};

use o_sfu_telemetry::metrics::WorkerMetrics;
use str0m::net::Transmit;

use self::plan::{UdpMessage, plan_messages};
use super::{RtcUdpSocket, TransmitRejection, report_rejection};
use crate::packet_loop::io_failures::UdpFailureReporter;

mod plan;
mod submit;

const UDP_TX_WINDOW: usize = 64;

pub(super) struct UdpEgress {
    socket: RtcUdpSocket,
    candidate_addr: SocketAddr,
    failures: UdpFailureReporter,
    messages: Vec<UdpMessage>,
}

impl UdpEgress {
    pub fn new(
        socket: RtcUdpSocket,
        candidate_addr: SocketAddr,
        metrics: Arc<WorkerMetrics>,
    ) -> Self {
        Self {
            socket,
            candidate_addr,
            failures: UdpFailureReporter::new(metrics),
            messages: Vec::with_capacity(UDP_TX_WINDOW),
        }
    }

    /// Completes the UDP batch in bounded windows, preserving datagram order.
    ///
    /// The caller removes other protocols before submission. Source rejection
    /// finishes preceding UDP output and separates future GSO groups.
    pub async fn flush(&mut self, mut transmits: Drain<'_, Transmit>) {
        loop {
            let count = transmits
                .as_slice()
                .iter()
                .take(UDP_TX_WINDOW)
                .take_while(|transmit| transmit.source == self.candidate_addr)
                .count();
            if count == 0 {
                let Some(transmit) = transmits.next() else {
                    break;
                };
                report_rejection(&transmit, TransmitRejection::SourceMismatch);
                continue;
            }
            let (window, _) = transmits.as_slice().split_at(count);
            plan_messages(window, &mut self.messages);
            submit::submit(
                &mut self.socket,
                &mut self.failures,
                &self.messages,
                &mut transmits,
                count,
            )
            .await;
        }
    }
}
