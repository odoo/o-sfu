use std::{array, io, net::SocketAddr};

use o_sfu_telemetry::metrics::{RtcTransportIoFailure, RuntimeMetrics};
use rustix::io::Errno;
use str0m::net::{Protocol, Transmit};

use super::{BATCH_SIZE, Completion, Progress, complete};
use crate::packet_loop::io_failures::UdpFailureReporter;

fn datagrams() -> [Transmit; 4] {
    array::from_fn(|index| Transmit {
        proto: Protocol::Udp,
        source: SocketAddr::from(([127, 0, 0, 1], 1000)),
        destination: SocketAddr::from(([127, 0, 0, 1], 2000)),
        contents: vec![42; index].into(),
    })
}

fn failures(metrics: &RuntimeMetrics, category: RtcTransportIoFailure) -> u64 {
    metrics.worker_totals().transport_io_failures[category]
}

#[test]
fn partial_completion_retires_bad_lengths_without_retrying_accepted_datagrams() {
    let metrics = RuntimeMetrics::default();
    let mut reporter = UdpFailureReporter::new(metrics.register_worker(0));
    let transmits = datagrams();
    // The kernel accepted an empty datagram, one short write and one full write.
    // Unaccepted lengths must not contribute failures or retire the final entry.
    let mut lengths = [usize::MAX; BATCH_SIZE];
    for (length, value) in lengths.iter_mut().zip([0, 0, 2]) {
        *length = value;
    }
    assert_eq!(
        complete(
            &mut reporter,
            &transmits,
            Ok(Completion {
                accepted: 3,
                lengths
            }),
        ),
        Progress::Retired(3),
    );
    assert_eq!(failures(&metrics, RtcTransportIoFailure::SendOther), 1);
}

#[test]
fn zero_acceptance_retires_one_datagram_and_reports_an_invariant_failure() {
    let metrics = RuntimeMetrics::default();
    let mut reporter = UdpFailureReporter::new(metrics.register_worker(0));
    assert_eq!(
        complete(
            &mut reporter,
            &datagrams(),
            Ok(Completion {
                accepted: 0,
                lengths: [0; BATCH_SIZE],
            }),
        ),
        Progress::Retired(1),
    );
    assert_eq!(failures(&metrics, RtcTransportIoFailure::SendOther), 1);
}

#[test]
fn retry_and_fallback_preserve_the_first_unsent_datagram_without_reporting() {
    let metrics = RuntimeMetrics::default();
    let mut reporter = UdpFailureReporter::new(metrics.register_worker(0));
    for (error, progress) in [
        (Errno::AGAIN, Progress::WaitWritable),
        (Errno::INTR, Progress::Retry),
        (Errno::NOSYS, Progress::Unsupported),
    ] {
        assert_eq!(
            complete(&mut reporter, &datagrams(), Err(error.into())),
            progress
        );
    }
    for category in [
        RtcTransportIoFailure::SendOther,
        RtcTransportIoFailure::SendWouldBlock,
        RtcTransportIoFailure::SendPermissionDenied,
        RtcTransportIoFailure::SendNetworkUnavailable,
    ] {
        assert_eq!(failures(&metrics, category), 0);
    }
}

#[test]
fn ordinary_errors_retire_and_report_only_the_first_unsent_datagram() {
    for (error, category) in [
        (Errno::PERM, RtcTransportIoFailure::SendPermissionDenied),
        (Errno::ACCESS, RtcTransportIoFailure::SendPermissionDenied),
        (Errno::MSGSIZE, RtcTransportIoFailure::SendOther),
        (
            Errno::NETUNREACH,
            RtcTransportIoFailure::SendNetworkUnavailable,
        ),
    ] {
        let metrics = RuntimeMetrics::default();
        let mut reporter = UdpFailureReporter::new(metrics.register_worker(0));
        assert_eq!(
            complete(&mut reporter, &datagrams(), Err(io::Error::from(error))),
            Progress::Retired(1),
        );
        assert_eq!(failures(&metrics, category), 1);
    }
}
