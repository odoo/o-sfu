//! Recording control and capture metrics.

use super::{
    Counter, LabelMap, RoomGaugeValues,
    instrument::CountGauge,
    macros::{metric_families, metric_labels},
};

metric_labels! {
    pub enum RecordingActionOutcome: ("action", "outcome") {
        StartAccepted => ("start", "accepted"),
        StartRejected => ("start", "rejected"),
        StopAccepted => ("stop", "accepted"),
        StopRejected => ("stop", "rejected"),
    }
}

#[derive(Debug, Default)]
pub struct RecordingMetrics {
    pub actions: LabelMap<RecordingActionOutcome, Counter>,
    /// Packets accepted by the capture path.
    pub captured_packets: Counter,
    /// Media streams first seen by the capture path.
    pub captured_streams: Counter,
}

metric_families! {
    Recording: RecordingMetrics as recording, gauges: RoomGaugeValues {
        RecordingActionsTotal(
            Counter,
            "osfu_recording_actions_total",
            "Total recording control actions by action and outcome."
        ) => recording.actions,
        RecordingRoomsActive(
            Gauge,
            "osfu_recording_rooms_active",
            "Current number of rooms with an active recording user."
        ) => CountGauge(gauges.recording_rooms),
        RecordingCapturedPacketsTotal(
            Counter,
            "osfu_recording_captured_packets_total",
            "Total packets accepted by the recording capture path."
        ) => recording.captured_packets,
        RecordingCapturedStreamsTotal(
            Counter,
            "osfu_recording_captured_streams_total",
            "Total unique media streams first seen by the recording capture path."
        ) => recording.captured_streams,
    }
}
