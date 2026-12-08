//! Prometheus text exposition of runtime metrics.
//!
//! The renderer writes `RuntimeMetrics` in the text format served by the
//! server `/metrics` route.
//!
//! ```
//! use o_sfu_telemetry::{
//!     metrics::{HttpRoute, RoomGaugeValues, RuntimeMetrics},
//!     prometheus::render_prometheus,
//! };
//!
//! let metrics = RuntimeMetrics::default();
//! let request = metrics.http().track_request(HttpRoute::Noop);
//! let rendered = render_prometheus(&metrics, RoomGaugeValues::default());
//! drop(request);
//!
//! let expected_lines = [
//!     "# TYPE osfu_http_noop_requests_total counter",
//!     "osfu_http_noop_requests_total 1",
//!     "# TYPE osfu_http_inflight_requests gauge",
//!     "osfu_http_inflight_requests{route=\"noop\"} 1",
//!     "# TYPE osfu_http_request_duration_seconds histogram",
//!     "osfu_http_request_duration_seconds_count{route=\"noop\"} 0",
//! ];
//!
//! for line in expected_lines {
//!     assert!(rendered.contains(line), "missing Prometheus line: {line}");
//! }
//! ```

use std::fmt::{Display, Write as _};

use crate::metrics::{
    DurationBuckets, Histogram, Label, LabelValue, MetricKind, MetricName, MetricSink,
    RoomGaugeValues, RuntimeMetrics,
};

pub const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

#[must_use]
pub fn render_prometheus(metrics: &RuntimeMetrics, room_gauges: RoomGaugeValues) -> String {
    let mut text = PrometheusText::default();
    metrics.export(room_gauges, &mut text);
    text.output
}

const INF_BUCKET: Label = Label::new("le", "+Inf");

#[derive(Default)]
struct PrometheusText {
    output: String,
    family: Option<MetricName>,
}

impl MetricSink for PrometheusText {
    fn family(&mut self, name: MetricName) {
        let metric = name.as_str();
        let _ = write!(
            self.output,
            "# HELP {metric} {}\n# TYPE {metric} {}\n",
            name.help(),
            name.kind().as_str()
        );
        self.family = Some(name);
    }

    fn counter(&mut self, labels: &[&[Label]], value: u64) {
        self.sample(MetricKind::Counter, "", labels, &[], value);
    }

    fn gauge(&mut self, labels: &[&[Label]], value: i64) {
        self.sample(MetricKind::Gauge, "", labels, &[], value);
    }

    fn histogram<B: DurationBuckets>(&mut self, labels: &[&[Label]], histogram: &Histogram<B>) {
        // Bucket loads race with observations, so keep the exported series
        // cumulative even when a later load reads an older value.
        let mut cumulative = 0;
        for &bucket in B::ALL {
            cumulative = cumulative.max(histogram.bucket(bucket));
            self.sample(
                MetricKind::Histogram,
                "_bucket",
                labels,
                bucket.labels(),
                cumulative,
            );
        }
        let count = cumulative.max(histogram.count());
        self.sample(
            MetricKind::Histogram,
            "_bucket",
            labels,
            &[INF_BUCKET],
            count,
        );
        self.series(MetricKind::Histogram, "_sum", labels, &[]);
        self.output.push(' ');
        push_seconds(&mut self.output, histogram.sum_micros());
        self.output.push('\n');
        self.sample(MetricKind::Histogram, "_count", labels, &[], count);
    }
}

impl PrometheusText {
    fn sample(
        &mut self,
        kind: MetricKind,
        suffix: &str,
        labels: &[&[Label]],
        extra: &[Label],
        value: impl Display,
    ) {
        self.series(kind, suffix, labels, extra);
        let _ = writeln!(self.output, " {value}");
    }

    fn series(&mut self, kind: MetricKind, suffix: &str, labels: &[&[Label]], extra: &[Label]) {
        debug_assert_eq!(
            self.family.map(MetricName::kind),
            Some(kind),
            "{:?}",
            self.family
        );
        let Some(family) = self.family else {
            return;
        };
        self.output.push_str(family.as_str());
        self.output.push_str(suffix);
        let mut pairs = labels.iter().copied().flatten().chain(extra);
        let Some(first) = pairs.next() else {
            return;
        };
        self.output.push('{');
        push_label(&mut self.output, first);
        for label in pairs {
            self.output.push(',');
            push_label(&mut self.output, label);
        }
        self.output.push('}');
    }
}

fn push_label(output: &mut String, label: &Label) {
    output.push_str(label.name);
    output.push_str("=\"");
    match label.value {
        LabelValue::Str(value) => output.push_str(value),
        LabelValue::Usize(value) => {
            let _ = write!(output, "{value}");
        }
    }
    output.push('"');
}

/// Writes whole seconds and trims trailing fractional zeros, keeping `.0`.
fn push_seconds(output: &mut String, micros: u64) {
    let whole_seconds = micros / 1_000_000;
    let fractional_micros = micros % 1_000_000;
    let _ = write!(output, "{whole_seconds}");
    if fractional_micros == 0 {
        output.push_str(".0");
        return;
    }
    let _ = write!(output, ".{fractional_micros:06}");
    while output.ends_with('0') {
        output.pop();
    }
}

#[cfg(test)]
#[path = "TESTS/prometheus.rs"]
mod tests;
