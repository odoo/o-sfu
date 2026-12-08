use std::time::Duration;

use super::{
    MediaQualityLossDirection, TransportHealthState, TransportHealthTransition,
    TransportLifetimeBucket, TransportMetrics,
};

#[test]
fn health_transitions_keep_state_gauges_balanced() {
    let transport = TransportMetrics::default();
    transport.record_health_transition(None, Some(TransportHealthState::Connected));
    transport.record_health_transition(
        Some(TransportHealthState::Connected),
        Some(TransportHealthState::Disconnected),
    );
    transport.record_health_transition(
        Some(TransportHealthState::Disconnected),
        Some(TransportHealthState::Disconnected),
    );
    transport.record_health_transition(Some(TransportHealthState::Disconnected), None);

    assert_eq!(
        transport.health_users[TransportHealthState::Connected].get(),
        0
    );
    assert_eq!(
        transport.health_users[TransportHealthState::Disconnected].get(),
        0
    );
    for (transition, expected) in [
        (TransportHealthTransition::UnsetToConnected, 1),
        (TransportHealthTransition::UnsetToDisconnected, 0),
        (TransportHealthTransition::ConnectedToDisconnected, 1),
        (TransportHealthTransition::DisconnectedToConnected, 0),
        (TransportHealthTransition::ConnectedToUnset, 0),
        (TransportHealthTransition::DisconnectedToUnset, 1),
    ] {
        assert_eq!(
            transport.health_transitions[transition].get(),
            expected,
            "{transition:?}"
        );
    }
}

#[test]
fn transport_lifetime_bucket_boundaries_use_supplied_durations() {
    let transport = TransportMetrics::default();
    transport.user_lifetime.observe(Duration::from_secs(1));
    transport
        .user_lifetime
        .observe(Duration::from_secs(1) + Duration::from_micros(1));
    transport.user_lifetime.observe(Duration::from_secs(10));
    let lifetime = &transport.user_lifetime;
    assert_eq!(lifetime.bucket(TransportLifetimeBucket::Le1Second), 1);
    assert_eq!(lifetime.bucket(TransportLifetimeBucket::Le10Seconds), 3);
    assert_eq!(lifetime.count(), 3);
    assert_eq!(lifetime.sum_micros(), 12_000_001);
}

#[test]
fn media_quality_sums_keep_their_observation_counts() {
    let transport = TransportMetrics::default();
    transport.record_loss_ppm(MediaQualityLossDirection::Ingress, 25_000);
    transport.record_loss_ppm(MediaQualityLossDirection::Egress, 40_000);
    transport.record_bwe_bps(1_250_000);
    transport.record_jitter_rtp_timestamp_units(180);

    for (direction, loss_ppm) in [
        (MediaQualityLossDirection::Ingress, 25_000),
        (MediaQualityLossDirection::Egress, 40_000),
    ] {
        assert_eq!(transport.loss_ppm_observed[direction].get(), loss_ppm);
        assert_eq!(transport.loss_observations[direction].get(), 1);
    }
    assert_eq!(transport.bwe_bps_observed.get(), 1_250_000);
    assert_eq!(transport.bwe_observations.get(), 1);
    assert_eq!(transport.jitter_rtp_timestamp_units_observed.get(), 180);
    assert_eq!(transport.jitter_observations.get(), 1);
}
