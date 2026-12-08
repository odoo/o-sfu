//! Bounded categories and sampled diagnostics for worker RTC failures.
//!
//! Every failure is counted in [`WorkerMetrics`]. Warnings are rate limited by
//! a [`FailureLog`] owned by the single task that reports those categories:
//! the UDP receive task, UDP egress or the packet loop. Counting therefore
//! stays a relaxed atomic and throttling needs no lock.

use std::{
    io, mem,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use o_sfu_telemetry::metrics::{
    LabelMap, LabelSet, RtcInputFailure, RtcTransportIoFailure, WorkerMetrics,
};
use str0m::RtcError;
use tracing::warn;

use crate::TransportSessionKey;

const FAILURE_LOG_INTERVAL: Duration = Duration::from_secs(5);

/// Admits one warning per category every [`FAILURE_LOG_INTERVAL`] and counts
/// the occurrences it suppresses in between.
#[derive(Debug)]
pub(crate) struct FailureLog<C: LabelSet> {
    slots: LabelMap<C, FailureLogSlot>,
}

#[derive(Debug, Default)]
struct FailureLogSlot {
    last_log: Option<Instant>,
    suppressed: u64,
}

impl<C: LabelSet> Default for FailureLog<C> {
    fn default() -> Self {
        Self {
            slots: LabelMap::default(),
        }
    }
}

impl<C: LabelSet> FailureLog<C> {
    /// Returns the occurrences suppressed since the previous warning when
    /// `category` may warn again at `now`.
    fn admit(&mut self, category: C, now: Instant) -> Option<u64> {
        let slot = &mut self.slots[category];
        if slot
            .last_log
            .is_some_and(|last| now.saturating_duration_since(last) < FAILURE_LOG_INTERVAL)
        {
            slot.suppressed = slot.suppressed.saturating_add(1);
            return None;
        }
        slot.last_log = Some(now);
        Some(mem::take(&mut slot.suppressed))
    }
}

/// Counts the UDP socket failures of one reporter and samples their warnings.
#[derive(Debug)]
pub(crate) struct UdpFailureReporter {
    metrics: Arc<WorkerMetrics>,
    log: FailureLog<RtcTransportIoFailure>,
}

impl UdpFailureReporter {
    pub(crate) fn new(metrics: Arc<WorkerMetrics>) -> Self {
        Self {
            metrics,
            log: FailureLog::default(),
        }
    }

    pub(crate) fn receive(&mut self, error: &io::Error) {
        let category = io_category(error, true);
        if let Some(suppressed) = self.record(category) {
            warn!(
                ?category,
                ?error,
                raw_os_error = error.raw_os_error(),
                suppressed,
                "rtc packet loop failed to receive datagram"
            );
        }
    }

    pub(crate) fn send(&mut self, destination: SocketAddr, error: &io::Error) {
        let category = io_category(error, false);
        if let Some(suppressed) = self.record(category) {
            warn!(
                ?category,
                ?error,
                raw_os_error = error.raw_os_error(),
                suppressed,
                %destination,
                "rtc packet loop failed to send datagram"
            );
        }
    }

    fn record(&mut self, category: RtcTransportIoFailure) -> Option<u64> {
        self.metrics.transport_io_failures[category].increment();
        self.log.admit(category, Instant::now())
    }
}

fn io_category(error: &io::Error, receive: bool) -> RtcTransportIoFailure {
    use RtcTransportIoFailure as Failure;
    use io::ErrorKind;
    match (receive, error.kind()) {
        (true, ErrorKind::PermissionDenied) => Failure::ReceivePermissionDenied,
        (false, ErrorKind::PermissionDenied) => Failure::SendPermissionDenied,
        (
            true,
            ErrorKind::NetworkDown | ErrorKind::NetworkUnreachable | ErrorKind::HostUnreachable,
        ) => Failure::ReceiveNetworkUnavailable,
        (
            false,
            ErrorKind::NetworkDown | ErrorKind::NetworkUnreachable | ErrorKind::HostUnreachable,
        ) => Failure::SendNetworkUnavailable,
        (true, ErrorKind::WouldBlock) => Failure::ReceiveWouldBlock,
        (false, ErrorKind::WouldBlock) => Failure::SendWouldBlock,
        (true, _) => Failure::ReceiveOther,
        (false, _) => Failure::SendOther,
    }
}

fn rtc_input_category(error: &RtcError) -> RtcInputFailure {
    match error {
        RtcError::Io(_) => RtcInputFailure::Io,
        RtcError::Dtls(_) => RtcInputFailure::Dtls,
        RtcError::Net(_) => RtcInputFailure::Net,
        RtcError::Ice(_) => RtcInputFailure::Ice,
        RtcError::Sctp(_) => RtcInputFailure::Sctp,
        _ => RtcInputFailure::Other,
    }
}

pub(crate) fn report_rtc_input_failure(
    metrics: &WorkerMetrics,
    log: &mut FailureLog<RtcInputFailure>,
    session_key: &TransportSessionKey,
    error: &RtcError,
) {
    let category = rtc_input_category(error);
    metrics.input_failures[category].increment();
    if let Some(suppressed) = log.admit(category, Instant::now()) {
        let raw_os_error = match error {
            RtcError::Io(error) => error.raw_os_error(),
            _ => None,
        };
        warn!(
            ?category,
            ?error,
            raw_os_error,
            suppressed,
            user_id = ?session_key.user_id(),
            media_worker_id = session_key.media_worker_id().as_usize(),
            "rtc packet loop failed to feed datagram into session"
        );
    }
}

#[cfg(test)]
#[path = "TESTS/io_failures.rs"]
mod tests;
