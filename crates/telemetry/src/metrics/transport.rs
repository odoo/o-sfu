//! RTC transport lifecycle, health and sampled media quality metrics.

use std::time::Duration;

use super::{
    Counter, Histogram, Label, LabelMap, UpDownCounter,
    instrument::Labeled,
    macros::{duration_buckets, metric_families, metric_labels},
};

metric_labels! {
    pub enum TransportHealthState: "state" {
        Connected => "connected",
        Disconnected => "disconnected",
    }
}

metric_labels! {
    enum TransportHealthTransition: ("from", "to") {
        UnsetToConnected => ("unset", "connected"),
        UnsetToDisconnected => ("unset", "disconnected"),
        ConnectedToDisconnected => ("connected", "disconnected"),
        DisconnectedToConnected => ("disconnected", "connected"),
        ConnectedToUnset => ("connected", "unset"),
        DisconnectedToUnset => ("disconnected", "unset"),
    }
}

impl TransportHealthTransition {
    const fn between(
        previous: Option<TransportHealthState>,
        next: Option<TransportHealthState>,
    ) -> Option<Self> {
        use TransportHealthState::{Connected, Disconnected};
        match (previous, next) {
            (None, Some(Connected)) => Some(Self::UnsetToConnected),
            (None, Some(Disconnected)) => Some(Self::UnsetToDisconnected),
            (Some(Connected), Some(Disconnected)) => Some(Self::ConnectedToDisconnected),
            (Some(Disconnected), Some(Connected)) => Some(Self::DisconnectedToConnected),
            (Some(Connected), None) => Some(Self::ConnectedToUnset),
            (Some(Disconnected), None) => Some(Self::DisconnectedToUnset),
            (None, None)
            | (Some(Connected), Some(Connected))
            | (Some(Disconnected), Some(Disconnected)) => None,
        }
    }
}

metric_labels! {
    pub enum TransportIceState: "state" {
        New => "new",
        Checking => "checking",
        Connected => "connected",
        Completed => "completed",
        Disconnected => "disconnected",
    }
}

duration_buckets! {
    pub enum TransportLifetimeBucket {
        Le1Second => (Duration::from_secs(1), "1"),
        Le10Seconds => (Duration::from_secs(10), "10"),
        Le60Seconds => (Duration::from_mins(1), "60"),
        Le300Seconds => (Duration::from_mins(5), "300"),
    }
}

metric_labels! {
    /// str0m stats source of a sampled quality event.
    pub enum MediaQualitySample: "sample" {
        Peer => "peer",
        MediaIngress => "media_ingress",
        MediaEgress => "media_egress",
    }
}

metric_labels! {
    pub enum MediaQualityLossDirection: "direction" {
        Ingress => "ingress",
        Egress => "egress",
    }
}

duration_buckets! {
    pub enum MediaQualityRttBucket {
        Le50Millis => (Duration::from_millis(50), "0.05"),
        Le100Millis => (Duration::from_millis(100), "0.1"),
        Le250Millis => (Duration::from_millis(250), "0.25"),
        Le500Millis => (Duration::from_millis(500), "0.5"),
        Le1Second => (Duration::from_secs(1), "1"),
        Le2Seconds => (Duration::from_secs(2), "2"),
        Le5Seconds => (Duration::from_secs(5), "5"),
    }
}

#[derive(Debug, Default)]
pub struct TransportMetrics {
    pub active_users: UpDownCounter,
    health_users: LabelMap<TransportHealthState, UpDownCounter>,
    health_transitions: LabelMap<TransportHealthTransition, Counter>,
    pub ice_state_changes: LabelMap<TransportIceState, Counter>,
    pub dtls_connected: Counter,
    /// Lifetime of closed transport users, observed at cold-path teardown.
    pub user_lifetime: Histogram<TransportLifetimeBucket>,
    pub media_quality_samples: LabelMap<MediaQualitySample, Counter>,
    pub media_quality_rtt: LabelMap<MediaQualitySample, Histogram<MediaQualityRttBucket>>,
    loss_ppm_observed: LabelMap<MediaQualityLossDirection, Counter>,
    loss_observations: LabelMap<MediaQualityLossDirection, Counter>,
    bwe_bps_observed: Counter,
    bwe_observations: Counter,
    jitter_rtp_timestamp_units_observed: Counter,
    jitter_observations: Counter,
    /// Terminal session closes that failed after cleanup escalated to them.
    pub cleanup_failures: Counter,
}

impl TransportMetrics {
    /// Records one health edge and keeps the per-state user gauge balanced.
    ///
    /// `previous` must be the value recorded by the previous call for the same
    /// user. `None` to `Some` joins the gauge and `Some` to `None` leaves it.
    pub fn record_health_transition(
        &self,
        previous: Option<TransportHealthState>,
        next: Option<TransportHealthState>,
    ) {
        let Some(transition) = TransportHealthTransition::between(previous, next) else {
            return;
        };
        self.health_transitions[transition].increment();
        if let Some(state) = previous {
            self.health_users[state].add(-1);
        }
        if let Some(state) = next {
            self.health_users[state].add(1);
        }
    }

    /// Users whose last recorded health is `state`.
    #[must_use]
    pub fn health_users(&self, state: TransportHealthState) -> i64 {
        self.health_users[state].get()
    }

    pub fn record_loss_ppm(&self, direction: MediaQualityLossDirection, loss_ppm: u64) {
        self.loss_ppm_observed[direction].add_u64(loss_ppm);
        self.loss_observations[direction].increment();
    }

    pub fn record_bwe_bps(&self, bwe_bps: u64) {
        self.bwe_bps_observed.add_u64(bwe_bps);
        self.bwe_observations.increment();
    }

    pub fn record_jitter_rtp_timestamp_units(&self, jitter: u64) {
        self.jitter_rtp_timestamp_units_observed.add_u64(jitter);
        self.jitter_observations.increment();
    }
}

const TERMINAL_CLEANUP: Label = Label::new("kind", "terminal");

metric_families! {
    Transport: TransportMetrics as transport {
        TransportUsersActive(
            Gauge,
            "osfu_transport_users_active",
            "Current number of active RTC transport users on this runtime."
        ) => transport.active_users,
        TransportHealthUsers(
            Gauge,
            "osfu_transport_health_users",
            "Current number of transport users by observed health state."
        ) => transport.health_users,
        TransportHealthTransitionsTotal(
            Counter,
            "osfu_transport_health_transitions_total",
            "Total transport health-state transitions observed from the transport adapter."
        ) => transport.health_transitions,
        TransportIceStateChangesTotal(
            Counter,
            "osfu_transport_ice_state_changes_total",
            "Total RTC ICE state-change events observed from the transport adapter."
        ) => transport.ice_state_changes,
        TransportDtlsConnectedTotal(
            Counter,
            "osfu_transport_dtls_connected_total",
            "Total RTC DTLS-connected events observed from the transport adapter."
        ) => transport.dtls_connected,
        TransportUserLifetimeSeconds(
            Histogram,
            "osfu_transport_user_lifetime_seconds",
            "Lifetime of closed RTC transport users observed at cold-path teardown."
        ) => transport.user_lifetime,
        MediaQualitySamplesTotal(
            Counter,
            "osfu_media_quality_samples_total",
            "Total sampled transport-quality events by str0m stats source."
        ) => transport.media_quality_samples,
        MediaQualityRttSeconds(
            Histogram,
            "osfu_media_quality_rtt_seconds",
            "Sampled RTC round-trip time by str0m stats source."
        ) => transport.media_quality_rtt,
        MediaQualityLossPpmObservedTotal(
            Counter,
            "osfu_media_quality_loss_ppm_observed_total",
            "Sum of sampled packet loss observations in parts per million by direction."
        ) => transport.loss_ppm_observed,
        MediaQualityLossObservationsTotal(
            Counter,
            "osfu_media_quality_loss_observations_total",
            "Total packet loss observations by direction."
        ) => transport.loss_observations,
        MediaQualityBweBpsObservedTotal(
            Counter,
            "osfu_media_quality_bwe_bps_observed_total",
            "Sum of sampled peer egress bandwidth estimates in bits per second."
        ) => transport.bwe_bps_observed,
        MediaQualityBweObservationsTotal(
            Counter,
            "osfu_media_quality_bwe_observations_total",
            "Total peer egress bandwidth estimate observations."
        ) => transport.bwe_observations,
        MediaQualityJitterRtpTimestampUnitsObservedTotal(
            Counter,
            "osfu_media_quality_jitter_rtp_timestamp_units_observed_total",
            "Sum of sampled remote egress jitter observations in RTP timestamp units."
        ) => transport.jitter_rtp_timestamp_units_observed,
        MediaQualityJitterObservationsTotal(
            Counter,
            "osfu_media_quality_jitter_observations_total",
            "Total remote egress jitter observations."
        ) => transport.jitter_observations,
        TransportCleanupFailuresTotal(
            Counter,
            "osfu_transport_cleanup_failures_total",
            "Total terminal transport cleanup failures."
        ) => Labeled(&[TERMINAL_CLEANUP], &transport.cleanup_failures),
    }
}

#[cfg(test)]
#[path = "TESTS/transport.rs"]
mod tests;
