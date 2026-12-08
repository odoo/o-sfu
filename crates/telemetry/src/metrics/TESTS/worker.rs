use std::{sync::Barrier, thread};

use super::{
    RtcDatagramDropReason, RtcNackDirection, RtcOutputBudgetLimit, RtcRelayEnqueueResult,
    RtcRouteControlOutcome, RtpForwardDestinationKind,
};
use crate::metrics::RuntimeMetrics;

#[test]
fn worker_totals_sum_every_registered_worker() {
    let metrics = RuntimeMetrics::default();
    let first = metrics.register_worker(0);
    let second = metrics.register_worker(1);
    first.datagram_drops[RtcDatagramDropReason::NoUser].increment();
    first.record_datagram_fallback_scan(3);
    first.nacks[RtcNackDirection::SentToPublisher].add_u64(2);
    first.record_rtx_from_publisher(700);
    first.output_budget_exhaustions[RtcOutputBudgetLimit::Packets].increment();
    first.route_control[RtcRouteControlOutcome::Forwarded].increment();
    first.relay_enqueues[RtcRelayEnqueueResult::IntraNodeEnqueued].increment();
    first.record_relay_mailbox_depth(3);
    first.record_relay_drain_batch(2, true);
    second.datagram_drops[RtcDatagramDropReason::NoUser].increment();
    second.nacks[RtcNackDirection::SentToPublisher].add_u64(3);
    second.record_rtx_from_publisher(500);
    second.output_budget_exhaustions[RtcOutputBudgetLimit::Packets].increment();
    second.route_control[RtcRouteControlOutcome::Absorbed].increment();
    second.relay_enqueues[RtcRelayEnqueueResult::IntraNodeClosed].increment();
    second.record_relay_mailbox_depth(4);
    second.record_relay_drain_batch(3, false);
    second.record_relay_drain_batch(0, true);

    let totals = metrics.worker_totals();

    assert_eq!(totals.datagram_drops[RtcDatagramDropReason::NoUser], 2);
    assert_eq!(totals.datagram_fallback_scans, 1);
    assert_eq!(totals.datagram_scan_users, 3);
    assert_eq!(totals.nacks[RtcNackDirection::SentToPublisher], 5);
    assert_eq!(totals.rtx_packets, 2);
    assert_eq!(totals.rtx_payload_bytes, 1200);
    assert_eq!(
        totals.output_budget_exhaustions[RtcOutputBudgetLimit::Packets],
        2
    );
    assert_eq!(totals.route_control[RtcRouteControlOutcome::Forwarded], 1);
    assert_eq!(totals.route_control[RtcRouteControlOutcome::Absorbed], 1);
    assert_eq!(
        totals.relay_enqueues[RtcRelayEnqueueResult::IntraNodeEnqueued],
        1
    );
    assert_eq!(
        totals.relay_enqueues[RtcRelayEnqueueResult::IntraNodeClosed],
        1
    );
    assert_eq!(totals.relay_mailbox_depth_samples, 2);
    assert_eq!(totals.relay_mailbox_depth_total, 7);
    assert_eq!(totals.relay_drain_batches, 2);
    assert_eq!(totals.relay_drained_packets, 5);
    assert_eq!(totals.relay_drain_cap_hits, 1);
}

#[test]
fn worker_totals_keep_counts_after_recorder_drop() {
    let metrics = RuntimeMetrics::default();
    {
        let worker = metrics.register_worker(0);
        worker.record_rtp_ingress(100);
        worker.datagram_drops[RtcDatagramDropReason::NoUser].increment();
    }
    let replacement = metrics.register_worker(0);
    replacement.record_rtp_ingress(50);
    replacement.datagram_drops[RtcDatagramDropReason::NoUser].increment();

    let totals = metrics.worker_totals();

    assert_eq!(totals.ingress_packets, 2);
    assert_eq!(totals.ingress_payload_bytes, 150);
    assert_eq!(totals.datagram_drops[RtcDatagramDropReason::NoUser], 2);
}

#[test]
fn concurrent_local_forwarding_preserves_totals() {
    const EVENTS_PER_WRITER: u64 = 4096;
    let metrics = RuntimeMetrics::default();
    let recorder = metrics.register_worker(7);
    let start = Barrier::new(3);
    thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                start.wait();
                for event in 0..EVENTS_PER_WRITER {
                    recorder.record_rtp_forwarded(RtpForwardDestinationKind::LocalRtc, 5);
                    if event % 64 == 0 {
                        // Concurrent captures must not consume recorded traffic.
                        drop(metrics.worker_totals());
                    }
                }
            });
        }
        start.wait();
    });
    let totals = metrics.worker_totals();
    assert_eq!(
        totals.forwarded_packets[RtpForwardDestinationKind::LocalRtc],
        2 * EVENTS_PER_WRITER
    );
    assert_eq!(
        totals.forwarded_payload_bytes[RtpForwardDestinationKind::LocalRtc],
        10 * EVENTS_PER_WRITER
    );
}
