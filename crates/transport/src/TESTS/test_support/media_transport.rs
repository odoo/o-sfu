//! Test hooks and fixtures for the media transport facade.

#[cfg(test)]
use std::sync::Mutex;
use std::{
    net::{IpAddr, Ipv4Addr},
    sync::{Arc, mpsc},
    time::Instant,
};

use o_sfu_rfc::port as rfc_port;
use o_sfu_router::{MediaKind, rtp::MediaStream};
use o_sfu_telemetry::metrics::RuntimeMetrics;
use str0m::media::Mid;

use super::{DebugProbeUnavailable, DebugRouteEntry};
use crate::{
    Bitrate, CodecPreferences, ConsumerActivity, ConsumerRouteControlFailure,
    ConsumerRouteControlOutcome, MediaCodecFlags, MediaTransport, MediaTransportConfig,
    MediaTransportDeps, RtcPortRange, RtcUdpIoBackend, SessionBitrateLimits, SourceSyncPolicy,
    TransportAdapterError, TransportMediaId, TransportQualitySample, TransportSessionHealth,
    TransportSessionKey, TransportSourceKey, TransportTeardown, TransportTeardownAction,
    VideoBitrateLimits, packet_sink_registry::RoomPacketSinkRegistry,
};
#[cfg(test)]
use crate::{RtcWorkerCommand, WorkerMediaControlBatch, sync::lock_unpoisoned};

/// Media-control batches and source-diagnostics reads as `(worker, kind, items)`.
#[cfg(test)]
pub(crate) type WorkerCommandLog = Arc<Mutex<Vec<(usize, &'static str, usize)>>>;

#[derive(Debug, Clone, Copy)]
pub struct MediaTransportTestApi<'a> {
    transport: &'a MediaTransport,
}

impl MediaTransport {
    #[must_use]
    pub fn test_api(&self) -> MediaTransportTestApi<'_> {
        MediaTransportTestApi { transport: self }
    }

    /// Records the commands [`WorkerCommandLog`] lists from now on.
    ///
    /// # Panics
    ///
    /// Panics once a clone or a TCP acceptor shares the worker list.
    #[cfg(test)]
    #[allow(
        clippy::expect_used,
        reason = "recording must start before anything shares the workers"
    )]
    pub(crate) fn record_worker_commands(&mut self) -> WorkerCommandLog {
        let log = WorkerCommandLog::default();
        let workers = Arc::get_mut(&mut self.workers).expect("worker list should not be shared");
        for (worker, rtc_worker) in workers.iter_mut().enumerate() {
            let log = Arc::clone(&log);
            rtc_worker.observe_commands(move |command| {
                if let Some((kind, items)) = command_items(command) {
                    lock_unpoisoned(&log).push((worker, kind, items));
                }
            });
        }
        log
    }
}

#[cfg(test)]
fn command_items(command: &RtcWorkerCommand) -> Option<(&'static str, usize)> {
    use WorkerMediaControlBatch::{ConsumerGates, ProducerActivity, ReceiverBwe};

    match command {
        RtcWorkerCommand::ApplyMediaControlBatch { batch, .. } => Some(match batch {
            ReceiverBwe(updates) => ("bwe", updates.len()),
            ProducerActivity(controls) => ("producer", controls.len()),
            ConsumerGates { updates, .. } => ("gates", updates.len()),
        }),
        RtcWorkerCommand::ApplyConsumerFollowUps { updates, .. } => {
            Some(("consumer", updates.len()))
        }
        RtcWorkerCommand::SourceDiagnosticsSnapshot {
            transport_media_ids,
            ..
        } => Some(("sources", transport_media_ids.len())),
        _ => None,
    }
}

impl ConsumerRouteControlOutcome {
    #[must_use]
    pub const fn keyframe_error(error: TransportAdapterError) -> Self {
        Self(Some(ConsumerRouteControlFailure::Keyframe(error)))
    }
}

impl TransportTeardown {
    #[must_use]
    pub fn action(&self) -> &TransportTeardownAction {
        self.obligation.work()
    }
}

impl MediaTransportTestApi<'_> {
    /// Removes media through the session worker's command queue.
    ///
    /// # Errors
    ///
    /// Returns [`TransportAdapterError`] when the worker is unavailable or
    /// rejects the removal.
    pub async fn remove_media(
        self,
        session: &TransportSessionKey,
        media: TransportMediaId,
    ) -> Result<(), TransportAdapterError> {
        self.transport.remove_media(session, media).await
    }

    /// Creates an active consumer with independent source synchronization.
    ///
    /// # Errors
    ///
    /// Returns [`TransportAdapterError`] when the sessions belong to different
    /// rooms, a worker is unavailable or the worker rejects the consumer.
    pub async fn consume_media(
        self,
        consumer: &TransportSessionKey,
        media_kind: MediaKind,
        source: &TransportSourceKey,
        parameters: &MediaStream,
    ) -> Result<TransportMediaId, TransportAdapterError> {
        self.transport
            .consume_media(
                consumer,
                media_kind,
                source,
                SourceSyncPolicy::Independent,
                parameters,
                ConsumerActivity::Active,
            )
            .await
    }

    /// Pauses the first RTC worker until the returned sender receives a value.
    pub async fn pause_first_worker(self) -> Option<mpsc::Sender<()>> {
        let (release, _probe) = self.transport.workers.first()?.pause_for_test().await?;
        Some(release)
    }

    /// Stops the selected worker and waits for its thread to exit.
    ///
    /// # Panics
    ///
    /// Panics when the fixture requests a nonexistent worker.
    #[allow(
        clippy::expect_used,
        reason = "required test fixture mutations must fail when their worker is absent"
    )]
    pub async fn stop_worker(self, worker_index: usize) {
        let worker = self
            .transport
            .worker_for_index(worker_index)
            .expect("test worker should exist");
        worker.cancel();
        worker.wait_for_shutdown().await;
    }

    /// Overrides packet-loop delay snapshots at the worker boundary.
    ///
    /// # Panics
    ///
    /// Panics when `delays_ms` does not contain one value per worker.
    pub fn set_packet_loop_delays_ms(self, delays_ms: Vec<Option<u64>>) {
        assert_eq!(
            delays_ms.len(),
            self.transport.workers.len(),
            "packet-loop delay overrides must cover every worker"
        );
        for (worker, delay_ms) in self.transport.workers.iter().zip(delays_ms) {
            worker.debug_set_packet_loop_delay_ms(delay_ms);
        }
    }

    /// Returns the MID of a registered media handle.
    ///
    /// `None` means the session worker has no handle for `transport_media_id`.
    ///
    /// # Errors
    ///
    /// Returns `DebugProbeUnavailable` when the session worker is absent or
    /// its probe cannot complete.
    pub async fn transport_media_mid(
        self,
        session_key: &TransportSessionKey,
        transport_media_id: TransportMediaId,
    ) -> Result<Option<Mid>, DebugProbeUnavailable> {
        self.transport
            .worker_for_user(session_key)
            .ok_or(DebugProbeUnavailable)?
            .debug_resolve_mid(transport_media_id)
            .await
    }

    /// Overrides a real RTC session health snapshot in test builds.
    ///
    /// This is a route-test hook for failure injection and is not a production
    /// control-plane operation.
    ///
    /// # Panics
    ///
    /// Panics when the required session worker is absent.
    #[allow(
        clippy::expect_used,
        reason = "required test fixture mutations must fail when their session worker is absent"
    )]
    pub fn set_session_transport_health(
        self,
        session_key: &TransportSessionKey,
        health: TransportSessionHealth,
    ) {
        self.transport
            .worker_for_user(session_key)
            .expect("test session worker must exist")
            .debug_set_session_transport_health(&self.transport.metrics, session_key, health);
    }

    /// Overrides a real RTC session quality snapshot in test builds.
    ///
    /// # Panics
    ///
    /// Panics when the required session worker is absent.
    #[allow(
        clippy::expect_used,
        reason = "required test fixture mutations must fail when their session worker is absent"
    )]
    pub fn set_session_transport_quality(
        self,
        session_key: &TransportSessionKey,
        quality: TransportQualitySample,
    ) {
        self.transport
            .worker_for_user(session_key)
            .expect("test session worker must exist")
            .debug_set_session_transport_quality(session_key, quality);
    }

    /// Records incoming media on the source worker.
    ///
    /// # Errors
    ///
    /// Returns `DebugProbeUnavailable` when the source worker is absent or its
    /// probe cannot complete.
    pub async fn record_incoming_media(
        self,
        source: &TransportSourceKey,
        payload_bytes: usize,
        now: Instant,
    ) -> Result<(), DebugProbeUnavailable> {
        self.transport
            .worker_for_user(source.session_key())
            .ok_or(DebugProbeUnavailable)?
            .debug_record_incoming_media(source.transport_media_id(), payload_bytes, now)
            .await
    }

    /// Returns a source route entry when that route exists.
    ///
    /// # Errors
    ///
    /// Returns `DebugProbeUnavailable` when the source worker is absent or its
    /// probe cannot complete.
    pub async fn route_entry(
        self,
        source_session_key: &TransportSessionKey,
        source_mid: Mid,
    ) -> Result<Option<DebugRouteEntry>, DebugProbeUnavailable> {
        self.transport
            .worker_for_user(source_session_key)
            .ok_or(DebugProbeUnavailable)?
            .debug_route_entry(source_session_key, source_mid)
            .await
    }

    /// Inspects a real RTC route by consumer mid in test builds.
    ///
    /// # Errors
    ///
    /// Returns `DebugProbeUnavailable` when the consumer worker is absent or
    /// its probe cannot complete.
    pub async fn route_entry_by_consumer_mid(
        self,
        consumer_session_key: &TransportSessionKey,
        consumer_mid: Mid,
    ) -> Result<Option<DebugRouteEntry>, DebugProbeUnavailable> {
        self.transport
            .worker_for_user(consumer_session_key)
            .ok_or(DebugProbeUnavailable)?
            .debug_route_entry_by_consumer_mid(consumer_session_key, consumer_mid)
            .await
    }

    /// Searches worker routes for a media ID.
    ///
    /// # Errors
    ///
    /// Returns `DebugProbeUnavailable` when any worker probe cannot complete.
    pub async fn route_entry_by_media_id(
        self,
        source_transport_media_id: TransportMediaId,
    ) -> Result<Option<DebugRouteEntry>, DebugProbeUnavailable> {
        let mut observed_worker = false;
        for worker in self.transport.workers.iter() {
            observed_worker = true;
            if let Some(entry) = worker
                .debug_route_entry_by_media_id(source_transport_media_id)
                .await?
            {
                return Ok(Some(entry));
            }
        }
        if observed_worker {
            Ok(None)
        } else {
            Err(DebugProbeUnavailable)
        }
    }

    /// Returns a session's outbound SSRC pair when it exists.
    ///
    /// # Errors
    ///
    /// Returns `DebugProbeUnavailable` when the session worker is absent or
    /// its probe cannot complete.
    pub async fn session_stream_tx_pair(
        self,
        session_key: &TransportSessionKey,
        mid: Mid,
    ) -> Result<Option<(u32, Option<u32>)>, DebugProbeUnavailable> {
        self.transport
            .worker_for_user(session_key)
            .ok_or(DebugProbeUnavailable)?
            .debug_session_stream_tx_pair(session_key, mid)
            .await
    }

    /// Counts the source's relay targets.
    ///
    /// # Errors
    ///
    /// Returns `DebugProbeUnavailable` when the source worker is absent or
    /// its probe cannot complete.
    pub async fn source_relay_target_count(
        self,
        source: &TransportSourceKey,
    ) -> Result<usize, DebugProbeUnavailable> {
        self.transport
            .worker_for_user(source.session_key())
            .ok_or(DebugProbeUnavailable)?
            .debug_relay_target_count(source.transport_media_id())
            .await
    }

    /// Returns a session's receiver BWE target when one exists.
    ///
    /// # Errors
    ///
    /// Returns `DebugProbeUnavailable` when the session worker is absent or
    /// its probe cannot complete.
    pub async fn session_receiver_bwe_target(
        self,
        session_key: &TransportSessionKey,
    ) -> Result<Option<crate::Bitrate>, DebugProbeUnavailable> {
        self.transport
            .worker_for_user(session_key)
            .ok_or(DebugProbeUnavailable)?
            .debug_session_receiver_bwe_target(session_key)
            .await
    }

    /// Injects speech at `audio_level_dbov` into every worker, enough to promote
    /// the source.
    ///
    /// # Errors
    ///
    /// Returns `DebugProbeUnavailable` when a worker probe cannot complete.
    pub async fn observe_audio_activity_with_level(
        self,
        transport_media_id: TransportMediaId,
        audio_level_dbov: i8,
        now: Instant,
    ) -> Result<(), DebugProbeUnavailable> {
        let mut observed_worker = false;
        for worker in self.transport.workers.iter() {
            observed_worker = true;
            worker
                .debug_observe_audio_activity(transport_media_id, audio_level_dbov, now)
                .await?;
        }
        if observed_worker {
            Ok(())
        } else {
            Err(DebugProbeUnavailable)
        }
    }
}

/// returns the RFC 6335 dynamic UDP port range for RTC tests and benchmarks
///
/// each RTC worker binds the first available port in its assigned subrange
///
/// # Panics
///
/// Panics if the RFC dynamic range constants stop forming a valid range.
#[allow(
    clippy::expect_used,
    reason = "the RFC dynamic range constants are a valid RTC port range"
)]
#[must_use]
pub fn test_rtc_port_range() -> RtcPortRange {
    RtcPortRange::try_new(rfc_port::DYNAMIC_RANGE_START, rfc_port::DYNAMIC_RANGE_END)
        .expect("RFC dynamic port range should be a valid RTC range")
}

/// Builds a test transport on [`test_rtc_port_range`] with default metrics.
///
/// # Panics
///
/// Panics if config validation or worker startup fails.
#[must_use]
pub fn test_media_transport(worker_count: usize) -> MediaTransport {
    test_media_transport_with_metrics(worker_count, Arc::new(RuntimeMetrics::default()))
}

/// Builds a test transport on [`test_rtc_port_range`] with custom `metrics`.
///
/// # Panics
///
/// Panics if config validation or worker startup fails.
#[allow(
    clippy::expect_used,
    reason = "test media transport config and worker startup must succeed"
)]
#[must_use]
pub fn test_media_transport_with_metrics(
    worker_count: usize,
    metrics: Arc<RuntimeMetrics>,
) -> MediaTransport {
    MediaTransport::build(
        test_media_transport_config(worker_count, test_rtc_port_range()),
        test_media_transport_deps_with_metrics(metrics),
    )
    .expect("test media transport should build")
}

#[must_use]
pub fn test_media_transport_config(
    worker_count: usize,
    rtc_port_range: RtcPortRange,
) -> MediaTransportConfig {
    MediaTransportConfig {
        worker_count,
        announced_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
        bitrate_limits: SessionBitrateLimits::new(Bitrate::from_mbps(8), Bitrate::from_mbps(10)),
        video_bitrate_limits: VideoBitrateLimits::default(),
        rtc_port_range,
        rtc_udp_io_backend: RtcUdpIoBackend::Tokio,
        rtc_tcp_config: None,
        rtc_turn_config: None,
        codec_flags: MediaCodecFlags::default(),
        codec_preferences: CodecPreferences::default(),
        media_quality_interval: None,
    }
}

#[must_use]
pub fn test_media_transport_deps() -> MediaTransportDeps {
    test_media_transport_deps_with_metrics(Arc::new(RuntimeMetrics::default()))
}

fn test_media_transport_deps_with_metrics(metrics: Arc<RuntimeMetrics>) -> MediaTransportDeps {
    MediaTransportDeps {
        packet_sink_registry: Arc::new(RoomPacketSinkRegistry::default()),
        metrics,
    }
}

#[cfg(test)]
mod tests;
