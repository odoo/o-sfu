//! Worker-local RTP and RTC packet-loop metrics.
//!
//! Each media worker registers one [`WorkerMetrics`] and only that worker's
//! packet loop and its control callers update it. Every counter sits on its own
//! cache line, so packet work never shares a line with another worker or with
//! an export. Exports sum all recorders and also report RTP traffic per
//! `media_worker_id`.

use std::{
    collections::BTreeMap,
    ops::Deref,
    sync::{Arc, Mutex, PoisonError},
};

use super::{
    Counter, Label, LabelMap, LabelSet, LabelValue, MetricSink,
    instrument::{self, ExportSamples, Labeled},
    macros::{metric_families, metric_labels},
};
use crate::schema;

metric_labels! {
    enum RtpFlowDirection: "direction" {
        Ingress => "ingress",
        Egress => "egress",
    }
}

metric_labels! {
    pub enum RtpForwardDestinationKind: "destination" {
        LocalRtc => "local_rtc",
        Recording => "recording",
        IntraNodeRelay => "intra_node_relay",
    }
}

metric_labels! {
    pub enum RtpDecoderRefreshScope: "scope" {
        Rid => "rid",
        Source => "source",
    }
}

metric_labels! {
    pub enum RtpRelayDropKind: "destination" {
        IntraNodeRelay => "intra_node_relay",
    }
}

metric_labels! {
    pub enum RtcDatagramRoutePath: "path" {
        Indexed => "indexed",
        Scan => "scan",
    }
}

metric_labels! {
    pub enum RtcDatagramDropReason: "reason" {
        RecentMissCache => "recent_miss_cache",
        SourceRateLimited => "source_rate_limited",
        NoUser => "no_user",
        Malformed => "malformed",
    }
}

metric_labels! {
    pub enum RtcNackDirection: "direction" {
        SentToPublisher => "sent_to_publisher",
        ReceivedFromSubscriber => "received_from_subscriber",
    }
}

metric_labels! {
    pub enum RtcTransportIoFailure: ("direction", "category") {
        ReceivePermissionDenied => ("receive", "permission_denied"),
        ReceiveNetworkUnavailable => ("receive", "network_unavailable"),
        ReceiveWouldBlock => ("receive", "would_block"),
        ReceiveOther => ("receive", "other"),
        SendPermissionDenied => ("send", "permission_denied"),
        SendNetworkUnavailable => ("send", "network_unavailable"),
        SendWouldBlock => ("send", "would_block"),
        SendOther => ("send", "other"),
    }
}

metric_labels! {
    pub enum RtcInputFailure: "category" {
        Io => "io",
        Dtls => "dtls",
        Net => "net",
        Ice => "ice",
        Sctp => "sctp",
        Other => "other",
    }
}

metric_labels! {
    pub enum RtcDrainFailureStage: "stage" {
        PollOutput => "poll_output",
        TimeoutInput => "timeout_input",
    }
}

metric_labels! {
    pub enum RtcWorkerObservationKind: "kind" {
        ActiveSpeakerSources => "active_speaker_sources",
        SourceDiagnostics => "source_diagnostics",
    }
}

metric_labels! {
    pub enum RtcOutputBudgetLimit: "limit" {
        Packets => "packets",
        PayloadBytes => "payload_bytes",
        PacketsAndPayloadBytes => "packets_and_payload_bytes",
    }
}

metric_labels! {
    /// Outcomes of authenticated producer SSRC binding changes.
    ///
    /// Labels contain no session, media, RID or SSRC identity so source churn
    /// cannot increase the number of exported time series.
    pub enum RtcProducerSsrcBindingOutcome: "outcome" {
        /// A negotiated encoding acquired its first SSRC binding.
        Learned => "learned",
        /// A negotiated encoding replaced an earlier SSRC binding.
        Replaced => "replaced",
        /// A packet could not claim a negotiated encoding or its SSRC was occupied.
        Rejected => "rejected",
    }
}

metric_labels! {
    pub enum RtcRouteControlOutcome: "outcome" {
        Absorbed => "absorbed",
        Forwarded => "forwarded",
        RouteGatedRelayDrop => "route_gated_relay_drop",
        LayerAllowed => "layer_allowed",
        LayerDropped => "layer_dropped",
    }
}

metric_labels! {
    pub enum RtcKeyframeRequestOutcome: "outcome" {
        Forwarded => "forwarded",
        Absorbed => "absorbed",
        Retry => "retry",
        Cleared => "cleared",
        Deferred => "deferred",
    }
}

metric_labels! {
    pub enum RtcRelayEnqueueResult: ("target", "outcome") {
        IntraNodeEnqueued => ("intra_node_relay", "enqueued"),
        IntraNodeOverloaded => ("intra_node_relay", "overloaded"),
        IntraNodeClosed => ("intra_node_relay", "closed"),
    }
}

metric_labels! {
    pub enum RtcRemoteControlDropKind: "kind" {
        Keyframe => "keyframe",
        PacketGate => "packet_gate",
        RelayTarget => "relay_target",
        SourceActivity => "source_activity",
    }
}

metric_labels! {
    pub enum RtcRemotePacketGateConvergence: "outcome" {
        Retry => "retry",
        Flushed => "flushed",
    }
}

/// Counter alone on its cache line.
#[repr(align(64))]
#[derive(Debug, Default)]
pub struct PaddedCounter(Counter);

impl Deref for PaddedCounter {
    type Target = Counter;

    // Packet loops reach every worker counter through this across the crate boundary.
    #[inline]
    fn deref(&self) -> &Counter {
        &self.0
    }
}

/// Worker counter or snapshot value that adds itself into a snapshot total.
trait Accumulate {
    type Total;

    fn accumulate_into(&self, total: &mut Self::Total);
}

impl Accumulate for PaddedCounter {
    type Total = u64;

    fn accumulate_into(&self, total: &mut u64) {
        *total = total.saturating_add(self.get());
    }
}

impl Accumulate for u64 {
    type Total = Self;

    fn accumulate_into(&self, total: &mut Self) {
        *total = total.saturating_add(*self);
    }
}

impl<L: LabelSet, T: Accumulate> Accumulate for LabelMap<L, T> {
    type Total = LabelMap<L, T::Total>;

    fn accumulate_into(&self, total: &mut Self::Total) {
        for (label, value) in self.iter() {
            value.accumulate_into(&mut total[label]);
        }
    }
}

/// Declares [`WorkerMetrics`] and the [`WorkerMetricsSnapshot`] fields it sums into.
macro_rules! worker_metrics {
    (
        $(
            $(#[$meta:meta])*
            $vis:vis $field:ident: $recorder:ident $(<$label:ty, $counter:ident>)?,
        )+
    ) => {
        /// Worker-local packet-loop recorder updated with relaxed atomics.
        #[derive(Debug, Default)]
        pub struct WorkerMetrics {
            $($(#[$meta])* $vis $field: $recorder $(<$label, $counter>)?,)+
        }

        /// Totals read from one or more [`WorkerMetrics`] recorders.
        #[derive(Debug, Default)]
        pub struct WorkerMetricsSnapshot {
            $(
                $(#[$meta])*
                pub $field: worker_metrics!(@total $recorder $(<$label, $counter>)?),
            )+
        }

        impl WorkerMetricsSnapshot {
            /// Adds the current values of `worker`.
            ///
            /// Each counter is loaded once with relaxed ordering, so a snapshot
            /// taken during packet work may mix values from adjacent updates.
            pub fn accumulate_from(&mut self, worker: &WorkerMetrics) {
                $(worker.$field.accumulate_into(&mut self.$field);)+
            }

            /// Adds every total of `other`.
            pub(super) fn merge(&mut self, other: &Self) {
                $(other.$field.accumulate_into(&mut self.$field);)+
            }
        }
    };
    (@total PaddedCounter) => { u64 };
    (@total LabelMap<$label:ty, PaddedCounter>) => { LabelMap<$label, u64> };
}

worker_metrics! {
    ingress_packets: PaddedCounter,
    ingress_payload_bytes: PaddedCounter,
    forwarded_packets: LabelMap<RtpForwardDestinationKind, PaddedCounter>,
    forwarded_payload_bytes: LabelMap<RtpForwardDestinationKind, PaddedCounter>,
    /// Relay packets dropped because the bounded relay mailbox was full.
    pub relay_overload_drops: LabelMap<RtpRelayDropKind, PaddedCounter>,
    pub decoder_refreshes: LabelMap<RtpDecoderRefreshScope, PaddedCounter>,
    pub datagram_routes: LabelMap<RtcDatagramRoutePath, PaddedCounter>,
    pub datagram_drops: LabelMap<RtcDatagramDropReason, PaddedCounter>,
    datagram_fallback_scans: PaddedCounter,
    datagram_scan_users: PaddedCounter,
    pub nacks: LabelMap<RtcNackDirection, PaddedCounter>,
    rtx_packets: PaddedCounter,
    rtx_payload_bytes: PaddedCounter,
    /// Candidate RTCP datagrams dropped by the per-session ingress byte budget.
    pub rtcp_ingress_budget_drops: PaddedCounter,
    pub transport_io_failures: LabelMap<RtcTransportIoFailure, PaddedCounter>,
    pub input_failures: LabelMap<RtcInputFailure, PaddedCounter>,
    pub drain_failures: LabelMap<RtcDrainFailureStage, PaddedCounter>,
    /// Unexpected worker exits and panics.
    pub terminal_failures: PaddedCounter,
    pub observation_timeouts: LabelMap<RtcWorkerObservationKind, PaddedCounter>,
    pub output_budget_exhaustions: LabelMap<RtcOutputBudgetLimit, PaddedCounter>,
    pub output_budget_session_closes: PaddedCounter,
    /// Binding changes and rejections. Packets matching an established
    /// binding change nothing and are not counted.
    pub producer_ssrc_bindings: LabelMap<RtcProducerSsrcBindingOutcome, PaddedCounter>,
    pub route_control: LabelMap<RtcRouteControlOutcome, PaddedCounter>,
    pub keyframe_requests: LabelMap<RtcKeyframeRequestOutcome, PaddedCounter>,
    pub relay_enqueues: LabelMap<RtcRelayEnqueueResult, PaddedCounter>,
    relay_mailbox_depth_samples: PaddedCounter,
    relay_mailbox_depth_total: PaddedCounter,
    relay_drain_batches: PaddedCounter,
    relay_drained_packets: PaddedCounter,
    relay_drain_cap_hits: PaddedCounter,
    /// Cross-worker route control commands dropped before enqueue.
    pub remote_control_drops: LabelMap<RtcRemoteControlDropKind, PaddedCounter>,
    pub remote_packet_gate_convergence: LabelMap<RtcRemotePacketGateConvergence, PaddedCounter>,
}

impl WorkerMetrics {
    pub fn record_rtp_ingress(&self, payload_bytes: usize) {
        self.ingress_packets.increment();
        self.ingress_payload_bytes.add(payload_bytes);
    }

    /// Records one forwarding event.
    ///
    /// `LocalRtc` means successful local RTC queuing and also supplies the
    /// egress series, so pass the payload length the local send returned.
    /// Socket delivery is not counted.
    pub fn record_rtp_forwarded(
        &self,
        destination: RtpForwardDestinationKind,
        payload_bytes: usize,
    ) {
        self.forwarded_packets[destination].increment();
        self.forwarded_payload_bytes[destination].add(payload_bytes);
    }

    /// Records one fallback scan over `examined_users` users.
    pub fn record_datagram_fallback_scan(&self, examined_users: usize) {
        self.datagram_fallback_scans.increment();
        self.datagram_scan_users.add(examined_users);
    }

    /// Records one authenticated RTX packet with its de-RTX payload length.
    pub fn record_rtx_from_publisher(&self, payload_bytes: usize) {
        self.rtx_packets.increment();
        self.rtx_payload_bytes.add(payload_bytes);
    }

    pub fn record_relay_mailbox_depth(&self, depth: usize) {
        self.relay_mailbox_depth_samples.increment();
        self.relay_mailbox_depth_total.add(depth);
    }

    /// Records one relay drain batch. Empty batches record nothing.
    pub fn record_relay_drain_batch(&self, drained_packets: usize, cap_hit: bool) {
        if drained_packets == 0 {
            return;
        }
        self.relay_drain_batches.increment();
        self.relay_drained_packets.add(drained_packets);
        if cap_hit {
            self.relay_drain_cap_hits.increment();
        }
    }
}

impl WorkerMetricsSnapshot {
    fn rtp_packets(&self, direction: RtpFlowDirection) -> u64 {
        match direction {
            RtpFlowDirection::Ingress => self.ingress_packets,
            RtpFlowDirection::Egress => self.forwarded_packets[RtpForwardDestinationKind::LocalRtc],
        }
    }

    fn rtp_payload_bytes(&self, direction: RtpFlowDirection) -> u64 {
        match direction {
            RtpFlowDirection::Ingress => self.ingress_payload_bytes,
            RtpFlowDirection::Egress => {
                self.forwarded_payload_bytes[RtpForwardDestinationKind::LocalRtc]
            }
        }
    }
}

/// Every worker recorder registered since startup, so exports keep the counts
/// of workers that exited.
#[derive(Debug, Default)]
pub(super) struct WorkerRegistry {
    workers: Mutex<Vec<(usize, Arc<WorkerMetrics>)>>,
}

impl WorkerRegistry {
    pub(super) fn register(&self, media_worker_id: usize) -> Arc<WorkerMetrics> {
        let worker = Arc::<WorkerMetrics>::default();
        self.workers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((media_worker_id, Arc::clone(&worker)));
        worker
    }

    pub(super) fn for_each(&self, mut visit: impl FnMut(usize, &WorkerMetrics)) {
        let workers = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
        for (media_worker_id, worker) in workers.iter() {
            visit(*media_worker_id, worker);
        }
    }
}

/// Derived per-worker family labeled first by `media_worker_id`, in ascending id order.
struct ByWorker<'a, L> {
    workers: &'a BTreeMap<usize, WorkerMetricsSnapshot>,
    value: fn(&WorkerMetricsSnapshot, L) -> u64,
}

impl<L: LabelSet> ExportSamples for ByWorker<'_, L> {
    fn export(&self, sink: &mut impl MetricSink) {
        for (&media_worker_id, worker) in self.workers {
            let worker_label = Label {
                name: schema::field::MEDIA_WORKER_ID,
                value: LabelValue::Usize(media_worker_id),
            };
            let values = LabelMap::from_fn(|label| (self.value)(worker, label));
            instrument::export_entries(&values, &[worker_label], sink);
        }
    }
}

const FROM_PUBLISHER: Label = Label::new("direction", "received_from_publisher");

metric_families! {
    Worker: WorkerMetricsSnapshot as totals, by_worker: &BTreeMap<usize, WorkerMetricsSnapshot> {
        RtpPacketsTotal(
            Counter,
            "osfu_rtp_packets_total",
            "Total RTP packets processed by flow direction."
        ) => LabelMap::from_fn(|direction| totals.rtp_packets(direction)),
        RtpPayloadBytesTotal(
            Counter,
            "osfu_rtp_payload_bytes_total",
            "Total RTP payload bytes processed by flow direction."
        ) => LabelMap::from_fn(|direction| totals.rtp_payload_bytes(direction)),
        RtpForwardedPacketsTotal(
            Counter,
            "osfu_rtp_forwarded_packets_total",
            "Total RTP packet fan-out operations by forwarding destination."
        ) => totals.forwarded_packets,
        RtpForwardedPayloadBytesTotal(
            Counter,
            "osfu_rtp_forwarded_payload_bytes_total",
            "Total RTP payload bytes fanned out by forwarding destination."
        ) => totals.forwarded_payload_bytes,
        WorkerRtpPacketsTotal(
            Counter,
            "osfu_worker_rtp_packets_total",
            "Total RTP packets processed by media worker and flow direction."
        ) => ByWorker { workers: by_worker, value: WorkerMetricsSnapshot::rtp_packets },
        WorkerRtpPayloadBytesTotal(
            Counter,
            "osfu_worker_rtp_payload_bytes_total",
            "Total RTP payload bytes processed by media worker and flow direction."
        ) => ByWorker { workers: by_worker, value: WorkerMetricsSnapshot::rtp_payload_bytes },
        WorkerRtpForwardedPacketsTotal(
            Counter,
            "osfu_worker_rtp_forwarded_packets_total",
            "Total RTP packet fan-out operations by media worker and forwarding destination."
        ) => ByWorker {
            workers: by_worker,
            value: |worker, destination| worker.forwarded_packets[destination],
        },
        WorkerRtpForwardedPayloadBytesTotal(
            Counter,
            "osfu_worker_rtp_forwarded_payload_bytes_total",
            "Total RTP payload bytes fanned out by media worker and forwarding destination."
        ) => ByWorker {
            workers: by_worker,
            value: |worker, destination| worker.forwarded_payload_bytes[destination],
        },
        RtpRelayOverloadDropsTotal(
            Counter,
            "osfu_rtp_relay_overload_drops_total",
            "Total RTP relay packets dropped because the bounded relay mailbox was full."
        ) => totals.relay_overload_drops,
        RtpDecoderRefreshesTotal(
            Counter,
            "osfu_rtp_decoder_refreshes_total",
            "Total decoder-refresh RTP packets observed by source scope."
        ) => totals.decoder_refreshes,
        RtcDatagramRoutesTotal(
            Counter,
            "osfu_rtc_datagram_routes_total",
            "Total RTC UDP datagrams accepted by routing path."
        ) => totals.datagram_routes,
        RtcDatagramDropsTotal(
            Counter,
            "osfu_rtc_datagram_drops_total",
            "Total RTC UDP datagrams dropped by ingress routing before session delivery."
        ) => totals.datagram_drops,
        RtcDatagramFallbackScansTotal(
            Counter,
            "osfu_rtc_datagram_fallback_scans_total",
            "Total fallback scans across RTC users for UDP datagram routing."
        ) => totals.datagram_fallback_scans,
        RtcDatagramScanUsersTotal(
            Counter,
            "osfu_rtc_datagram_scan_users_total",
            "Total RTC users examined by UDP fallback scans."
        ) => totals.datagram_scan_users,
        RtcNacksTotal(
            Counter,
            "osfu_rtc_nacks_total",
            "Total Generic NACK feedback events by WebRTC direction."
        ) => totals.nacks,
        RtcRtxPacketsTotal(
            Counter,
            "osfu_rtc_rtx_packets_total",
            "Total authenticated RTX packets accepted from publishers."
        ) => Labeled(&[FROM_PUBLISHER], &totals.rtx_packets),
        RtcRtxPayloadBytesTotal(
            Counter,
            "osfu_rtc_rtx_payload_bytes_total",
            "Total de-RTX media payload bytes accepted from publishers."
        ) => Labeled(&[FROM_PUBLISHER], &totals.rtx_payload_bytes),
        RtcRtcpIngressBudgetDropsTotal(
            Counter,
            "osfu_rtc_rtcp_ingress_budget_drops_total",
            "Total candidate RTCP datagrams dropped by the per-session ingress byte budget."
        ) => totals.rtcp_ingress_budget_drops,
        RtcTransportIoFailuresTotal(
            Counter,
            "osfu_rtc_transport_io_failures_total",
            "Total RTC UDP socket failures by direction and bounded category."
        ) => totals.transport_io_failures,
        RtcInputFailuresTotal(
            Counter,
            "osfu_rtc_input_failures_total",
            "Total RTC datagram input failures by bounded category."
        ) => totals.input_failures,
        RtcDrainFailuresTotal(
            Counter,
            "osfu_rtc_drain_failures_total",
            "Total terminal RTC session drain failures by stage."
        ) => totals.drain_failures,
        RtcWorkerTerminalFailuresTotal(
            Counter,
            "osfu_rtc_worker_terminal_failures_total",
            "Total media workers retired after unexpected terminal failure."
        ) => totals.terminal_failures,
        RtcWorkerObservationTimeoutsTotal(
            Counter,
            "osfu_rtc_worker_observation_timeouts_total",
            "Total bounded media worker observations that timed out by command kind."
        ) => totals.observation_timeouts,
        RtcOutputBudgetExhaustionsTotal(
            Counter,
            "osfu_rtc_output_budget_exhaustions_total",
            "Total RTC session drains that exhausted the output budget by limit."
        ) => totals.output_budget_exhaustions,
        RtcOutputBudgetSessionClosesTotal(
            Counter,
            "osfu_rtc_output_budget_session_closes_total",
            "Total RTC sessions closed after output-budget exhaustion."
        ) => totals.output_budget_session_closes,
        RtcProducerSsrcBindingsTotal(
            Counter,
            "osfu_rtc_producer_ssrc_bindings_total",
            "Total packet-triggered producer SSRC binding changes and rejections by outcome."
        ) => totals.producer_ssrc_bindings,
        RtcRouteControlTotal(
            Counter,
            "osfu_rtc_route_control_total",
            "Total RTC route-control decisions observed at the transport boundary."
        ) => totals.route_control,
        RtcKeyframeRequestsTotal(
            Counter,
            "osfu_rtc_keyframe_requests_total",
            "Total RTC keyframe request tracker outcomes."
        ) => totals.keyframe_requests,
        RtcRelayEnqueuesTotal(
            Counter,
            "osfu_rtc_relay_enqueues_total",
            "Total relay enqueue attempts by target kind and outcome."
        ) => totals.relay_enqueues,
        RtcRelayMailboxDepthSamplesTotal(
            Counter,
            "osfu_rtc_relay_mailbox_depth_samples_total",
            "Total sampled intra-node relay mailbox depth observations."
        ) => totals.relay_mailbox_depth_samples,
        RtcRelayMailboxDepthObservedTotal(
            Counter,
            "osfu_rtc_relay_mailbox_depth_observed_total",
            "Sum of sampled intra-node relay mailbox depths."
        ) => totals.relay_mailbox_depth_total,
        RtcRelayDrainBatchesTotal(
            Counter,
            "osfu_rtc_relay_drain_batches_total",
            "Total non-empty packet-loop relay drain batches."
        ) => totals.relay_drain_batches,
        RtcRelayDrainedPacketsTotal(
            Counter,
            "osfu_rtc_relay_drained_packets_total",
            "Total relay packets drained into packet-loop batches."
        ) => totals.relay_drained_packets,
        RtcRelayDrainCapHitsTotal(
            Counter,
            "osfu_rtc_relay_drain_cap_hits_total",
            "Total relay drain batches that left queued relay packets behind after hitting the per-turn cap."
        ) => totals.relay_drain_cap_hits,
        RtcRemoteControlDropsTotal(
            Counter,
            "osfu_rtc_remote_control_drops_total",
            "Total cross-worker route control commands dropped before enqueue by command kind."
        ) => totals.remote_control_drops,
        RtcRemotePacketGateConvergenceTotal(
            Counter,
            "osfu_rtc_remote_packet_gate_convergence_total",
            "Total remote packet-gate convergence retry attempts and successful pending flushes."
        ) => totals.remote_packet_gate_convergence,
    }
}

#[cfg(test)]
#[path = "TESTS/worker.rs"]
mod tests;
