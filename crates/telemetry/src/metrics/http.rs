//! HTTP listener and control-route metrics.

use std::time::Duration;

use super::{
    Counter, Histogram, LabelMap, UpDownCounter,
    instrument::start_timer,
    macros::{duration_buckets, metric_families, metric_labels},
};

metric_labels! {
    /// Control route with request counters, an in-flight gauge and durations.
    pub enum HttpRoute: "route" {
        Noop => "noop",
        Stats => "stats",
        Room => "room",
        Disconnect => "disconnect",
        Metrics => "metrics",
    }
}

metric_labels! {
    pub enum HttpRoomResponseStatus: "status" {
        Success => "success",
        Unauthorized => "unauthorized",
        Forbidden => "forbidden",
        BadRequest => "bad_request",
        Conflict => "conflict",
    }
}

metric_labels! {
    pub enum HttpDisconnectResponseStatus: "status" {
        Success => "success",
        BadRequest => "bad_request",
        UnprocessableEntity => "unprocessable_entity",
    }
}

duration_buckets! {
    /// Control-plane latency buckets shared by HTTP and WebSocket histograms.
    pub enum ControlPlaneBucket {
        Le10Millis => (Duration::from_millis(10), "0.01"),
        Le50Millis => (Duration::from_millis(50), "0.05"),
        Le100Millis => (Duration::from_millis(100), "0.1"),
        Le250Millis => (Duration::from_millis(250), "0.25"),
        Le500Millis => (Duration::from_millis(500), "0.5"),
        Le1Second => (Duration::from_secs(1), "1"),
        Le5Seconds => (Duration::from_secs(5), "5"),
    }
}

#[derive(Debug, Default)]
pub struct HttpMetrics {
    /// Sockets closed because the listener reached its connection cap.
    pub connection_rejections: Counter,
    pub room_responses: LabelMap<HttpRoomResponseStatus, Counter>,
    pub disconnect_responses: LabelMap<HttpDisconnectResponseStatus, Counter>,
    requests: LabelMap<HttpRoute, Counter>,
    inflight_requests: LabelMap<HttpRoute, UpDownCounter>,
    request_durations: LabelMap<HttpRoute, Histogram<ControlPlaneBucket>>,
}

impl HttpMetrics {
    /// Counts one request and keeps it in flight until the guard drops, which
    /// records its duration.
    #[must_use = "keep the guard until the HTTP request finishes"]
    pub fn track_request(&self, route: HttpRoute) -> impl Drop + '_ {
        self.requests[route].increment();
        self.inflight_requests[route].add(1);
        start_timer(move |elapsed| {
            self.inflight_requests[route].add(-1);
            self.request_durations[route].observe(elapsed);
        })
    }

    /// Requests counted for `route` since startup.
    #[must_use]
    pub fn requests(&self, route: HttpRoute) -> u64 {
        self.requests[route].get()
    }
}

metric_families! {
    Http: HttpMetrics as http {
        HttpConnectionRejectionsTotal(
            Counter,
            "osfu_http_connection_rejections_total",
            "Total TCP connections rejected at the HTTP listener connection cap."
        ) => http.connection_rejections,
        HttpNoopRequestsTotal(
            Counter,
            "osfu_http_noop_requests_total",
            "Total HTTP requests served by /v1/noop."
        ) => http.requests[HttpRoute::Noop],
        HttpStatsRequestsTotal(
            Counter,
            "osfu_http_stats_requests_total",
            "Total HTTP requests served by /v1/stats."
        ) => http.requests[HttpRoute::Stats],
        HttpRoomRequestsTotal(
            Counter,
            "osfu_http_room_requests_total",
            "Total HTTP requests received by /v1/channel."
        ) => http.requests[HttpRoute::Room],
        HttpRoomResponsesTotal(
            Counter,
            "osfu_http_room_responses_total",
            "Total HTTP /v1/channel responses by status."
        ) => http.room_responses,
        HttpDisconnectRequestsTotal(
            Counter,
            "osfu_http_disconnect_requests_total",
            "Total HTTP requests received by /v1/disconnect."
        ) => http.requests[HttpRoute::Disconnect],
        HttpDisconnectResponsesTotal(
            Counter,
            "osfu_http_disconnect_responses_total",
            "Total HTTP /v1/disconnect responses by status."
        ) => http.disconnect_responses,
        HttpMetricsRequestsTotal(
            Counter,
            "osfu_http_metrics_requests_total",
            "Total HTTP requests served by /metrics."
        ) => http.requests[HttpRoute::Metrics],
        HttpInflightRequests(
            Gauge,
            "osfu_http_inflight_requests",
            "Current in-flight HTTP requests by route."
        ) => http.inflight_requests,
        HttpRequestDurationSeconds(
            Histogram,
            "osfu_http_request_duration_seconds",
            "HTTP request duration by route."
        ) => http.request_durations,
    }
}

#[cfg(test)]
#[path = "TESTS/http.rs"]
mod tests;
