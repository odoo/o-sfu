use super::{HttpMetrics, HttpRoute};

#[test]
fn request_guard_releases_inflight_state_and_records_duration() {
    let http = HttpMetrics::default();
    let request = http.track_request(HttpRoute::Room);
    assert_eq!(http.requests[HttpRoute::Room].get(), 1);
    assert_eq!(http.inflight_requests[HttpRoute::Room].get(), 1);
    assert_eq!(http.request_durations[HttpRoute::Room].count(), 0);

    drop(request);
    assert_eq!(http.requests[HttpRoute::Room].get(), 1);
    assert_eq!(http.inflight_requests[HttpRoute::Room].get(), 0);
    assert_eq!(http.request_durations[HttpRoute::Room].count(), 1);
    assert_eq!(http.requests[HttpRoute::Noop].get(), 0);
}
