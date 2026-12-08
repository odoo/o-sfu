//! Process-local metric groups exported as Prometheus families.
//!
//! Each domain module declares its label sets, storage, family metadata and
//! export order together. [`RuntimeMetrics`] owns one group per domain and
//! hands standalone instruments to callers as typed handles. Updates that
//! must stay consistent across several families go through one closed
//! operation on their group, such as [`HttpMetrics::track_request`].
//!
//! Media workers record into their own [`WorkerMetrics`], registered once per
//! worker, so packet work touches no shared cache line. Exports sum every
//! registered worker.

pub mod http;
mod instrument;
mod macros;
pub mod recording;
pub mod room;
pub mod transport;
pub mod worker;
pub mod ws;

#[cfg(test)]
#[expect(non_snake_case, reason = "test modules map to local TESTS directories")]
mod TESTS;

use std::{collections::BTreeMap, sync::Arc};

pub(crate) use self::instrument::ExportSamples;
use self::worker::WorkerRegistry;
pub use self::{
    http::{
        ControlPlaneBucket, HttpDisconnectResponseStatus, HttpMetrics, HttpRoomResponseStatus,
        HttpRoute,
    },
    instrument::{
        Counter, DurationBuckets, Histogram, Label, LabelMap, LabelSet, LabelValue, UpDownCounter,
    },
    recording::{RecordingActionOutcome, RecordingMetrics},
    room::{BudgetSolverOutcome, RoomGaugeValues, RoomMetrics, SourceSelectionKind},
    transport::{
        MediaQualityLossDirection, MediaQualityRttBucket, MediaQualitySample, TransportHealthState,
        TransportIceState, TransportLifetimeBucket, TransportMetrics,
    },
    worker::{
        PaddedCounter, RtcDatagramDropReason, RtcDatagramRoutePath, RtcDrainFailureStage,
        RtcInputFailure, RtcKeyframeRequestOutcome, RtcNackDirection, RtcOutputBudgetLimit,
        RtcProducerSsrcBindingOutcome, RtcRelayEnqueueResult, RtcRemoteControlDropKind,
        RtcRemotePacketGateConvergence, RtcRouteControlOutcome, RtcTransportIoFailure,
        RtcWorkerObservationKind, RtpDecoderRefreshScope, RtpForwardDestinationKind,
        RtpRelayDropKind, WorkerMetrics, WorkerMetricsSnapshot,
    },
    ws::{
        WsBusClientFrameKind, WsBusFailureKind, WsConnectionStage, WsHandshakeRejection, WsMetrics,
        WsPreAuthRejection, WsSessionLoopExitReason, WsStartupFailureKind,
    },
};

/// Every exported Prometheus metric family, grouped by domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricName {
    Http(http::MetricName),
    Ws(ws::MetricName),
    Room(room::MetricName),
    Recording(recording::MetricName),
    Transport(transport::MetricName),
    Worker(worker::MetricName),
}

impl MetricName {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Http(name) => name.as_str(),
            Self::Ws(name) => name.as_str(),
            Self::Room(name) => name.as_str(),
            Self::Recording(name) => name.as_str(),
            Self::Transport(name) => name.as_str(),
            Self::Worker(name) => name.as_str(),
        }
    }

    #[must_use]
    pub const fn help(self) -> &'static str {
        match self {
            Self::Http(name) => name.help(),
            Self::Ws(name) => name.help(),
            Self::Room(name) => name.help(),
            Self::Recording(name) => name.help(),
            Self::Transport(name) => name.help(),
            Self::Worker(name) => name.help(),
        }
    }

    #[must_use]
    pub const fn kind(self) -> MetricKind {
        match self {
            Self::Http(name) => name.kind(),
            Self::Ws(name) => name.kind(),
            Self::Room(name) => name.kind(),
            Self::Recording(name) => name.kind(),
            Self::Transport(name) => name.kind(),
            Self::Worker(name) => name.kind(),
        }
    }
}

/// Prometheus metric type of a family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricKind {
    Counter,
    Gauge,
    Histogram,
}

impl MetricKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Counter => "counter",
            Self::Gauge => "gauge",
            Self::Histogram => "histogram",
        }
    }
}

/// Receives families in export order.
///
/// Every sample belongs to the family most recently started with
/// [`Self::family`] and matches its [`MetricKind`]. Label groups are written
/// in order.
pub(crate) trait MetricSink {
    fn family(&mut self, name: MetricName);
    fn counter(&mut self, labels: &[&[Label]], value: u64);
    fn gauge(&mut self, labels: &[&[Label]], value: i64);
    fn histogram<B: DurationBuckets>(&mut self, labels: &[&[Label]], histogram: &Histogram<B>);
}

/// Process-local metrics shared by the runtime, rooms and media transport.
#[derive(Debug, Default)]
pub struct RuntimeMetrics {
    http: HttpMetrics,
    ws: WsMetrics,
    room: RoomMetrics,
    recording: RecordingMetrics,
    transport: TransportMetrics,
    workers: WorkerRegistry,
}

impl RuntimeMetrics {
    #[must_use]
    pub const fn http(&self) -> &HttpMetrics {
        &self.http
    }

    #[must_use]
    pub const fn ws(&self) -> &WsMetrics {
        &self.ws
    }

    #[must_use]
    pub const fn room(&self) -> &RoomMetrics {
        &self.room
    }

    #[must_use]
    pub const fn recording(&self) -> &RecordingMetrics {
        &self.recording
    }

    #[must_use]
    pub const fn transport(&self) -> &TransportMetrics {
        &self.transport
    }

    /// Registers the recorder of one media worker for the runtime lifetime.
    ///
    /// The packet loop keeps the handle for every observation it owns.
    /// `media_worker_id` is exported as a bounded worker label, so it must not
    /// carry room or user identity. Recorders sharing an id are summed.
    pub fn register_worker(&self, media_worker_id: usize) -> Arc<WorkerMetrics> {
        self.workers.register(media_worker_id)
    }

    /// Sums every worker recorder registered since startup, including
    /// recorders of workers that already exited.
    #[must_use]
    pub fn worker_totals(&self) -> WorkerMetricsSnapshot {
        let mut totals = WorkerMetricsSnapshot::default();
        self.workers
            .for_each(|_, worker| totals.accumulate_from(worker));
        totals
    }

    pub(crate) fn export(&self, room_gauges: RoomGaugeValues, sink: &mut impl MetricSink) {
        let mut by_worker = BTreeMap::<usize, WorkerMetricsSnapshot>::new();
        self.workers.for_each(|media_worker_id, worker| {
            by_worker
                .entry(media_worker_id)
                .or_default()
                .accumulate_from(worker);
        });
        // Totals sum the per-worker snapshots rather than loading the counters
        // again, so aggregate families equal the sum of the worker series.
        let mut totals = WorkerMetricsSnapshot::default();
        for worker in by_worker.values() {
            totals.merge(worker);
        }
        self.http.export(sink);
        self.ws.export(sink);
        self.room.export(room_gauges, sink);
        self.recording.export(room_gauges, sink);
        self.transport.export(sink);
        totals.export(&by_worker, sink);
    }
}
