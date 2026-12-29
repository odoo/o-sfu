//! media transport construction and startup validation

use std::{io, sync::Arc};

use thiserror::Error;
use tracing::info;

use super::{
    MediaTransport, RtcWorker, RtpProfile, SourcePolicySignal,
    config::{MediaTransportConfig, MediaTransportDeps},
};
use crate::{
    MediaWorkerId, RtcUdpIoBackend, UfragWorkerMap, WorkerAssignment, tcp_acceptor, turn_acceptor,
};

/// Per-worker [`TransportMediaId`](crate::TransportMediaId)
/// allocation stride.
///
/// IDs have no worker namespace. Each `RtcWorker` may allocate at most this
/// many IDs during its lifetime within one `MediaTransport`.
const MEDIA_ID_STRIDE: u64 = 1_000_000_000;

impl MediaTransport {
    /// builds the runtime media transport from owner configuration and process services
    ///
    /// validation completes before worker startup and every worker has a bound
    /// socket when this function returns
    ///
    /// # Errors
    ///
    /// returns [`MediaTransportBuildError`] when worker topology or the
    /// code-controlled RTP profile is invalid, the selected UDP backend is
    /// unavailable, the media-quality interval exceeds 24 hours or a worker
    /// cannot start
    pub fn build(
        mut config: MediaTransportConfig,
        deps: MediaTransportDeps,
    ) -> Result<Self, MediaTransportBuildError> {
        if config.rtc_udp_io_backend != RtcUdpIoBackend::Tokio && !cfg!(target_os = "linux") {
            return Err(MediaTransportBuildError::UnsupportedUdpIoBackend {
                backend: config.rtc_udp_io_backend,
            });
        }
        if config.worker_count == 0 {
            return Err(MediaTransportBuildError::InvalidWorkerCount);
        }
        // str0m adds the stats interval to Instant, so validate before starting workers.
        if config
            .media_quality_interval
            .is_some_and(|interval| interval > MediaTransportConfig::MAX_MEDIA_QUALITY_INTERVAL)
        {
            return Err(MediaTransportBuildError::InvalidMediaQualityInterval);
        }
        config.media_quality_interval = config
            .media_quality_interval
            .filter(|value| !value.is_zero());
        let worker_ranges = config
            .rtc_port_range
            .split_for_workers(config.worker_count)
            .ok_or(MediaTransportBuildError::InvalidPortSplit {
                worker_count: config.worker_count,
                port_count: config.rtc_port_range.port_count(),
            })?;
        let profile = Arc::new(
            RtpProfile::compile(config.codec_flags, config.codec_preferences)
                .map_err(|_error| MediaTransportBuildError::InvalidRtpProfile)?,
        );
        let source_policy_signal = SourcePolicySignal::default();
        let ufrag_worker_map = UfragWorkerMap::default();
        let workers: Arc<[_]> = (0_u16..u16::MAX)
            .zip(worker_ranges)
            .map(|(worker_index, range)| {
                // `start` returns only after socket binding, so the completed
                // transport cannot publish a worker whose first command races I/O setup.
                RtcWorker::start(
                    &config,
                    Arc::clone(&profile),
                    WorkerAssignment {
                        rtc_port_range: range,
                        media_id_base: u64::from(worker_index) * MEDIA_ID_STRIDE,
                        media_worker_id: MediaWorkerId::from_raw(usize::from(worker_index)),
                    },
                    &deps,
                    source_policy_signal.clone(),
                    ufrag_worker_map.clone(),
                )
                .map_err(|_error| MediaTransportBuildError::WorkerStartup {
                    worker_index: usize::from(worker_index),
                })
            })
            .collect::<Result<_, _>>()?;
        let mut connection_listeners = Vec::new();
        if let Some(tcp_config) = config.rtc_tcp_config {
            let listener =
                tcp_acceptor::spawn(tcp_config, ufrag_worker_map.clone(), Arc::clone(&workers))
                    .map_err(|error| MediaTransportBuildError::TcpAcceptorStartup {
                        kind: error.kind(),
                    })?;
            info!(
                "booted rtc TCP listener bind_addr={} candidate_addr={}",
                tcp_config.bind_addr, tcp_config.announced_addr,
            );
            connection_listeners.push(listener);
        }
        if let Some(turn_config) = &config.rtc_turn_config {
            let listener = turn_acceptor::spawn(
                turn_config,
                config.announced_ip,
                ufrag_worker_map,
                Arc::clone(&workers),
            )
            .map_err(|error| MediaTransportBuildError::TurnAcceptorStartup {
                kind: error.kind(),
            })?;
            info!(
                "booted rtc TURN listener bind_addr={}",
                turn_config.bind_addr
            );
            connection_listeners.push(listener);
        }
        Ok(Self {
            workers,
            profile,
            metrics: deps.metrics,
            source_policy_signal,
            packet_sinks: deps.packet_sink_registry,
            _connection_listeners: connection_listeners.into(),
        })
    }
}

/// invalid construction inputs for the media transport
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum MediaTransportBuildError {
    /// a transport cannot be built without at least one RTC worker
    #[error("media transport worker count must be at least one")]
    InvalidWorkerCount,
    /// the configured UDP range cannot provide one port to every worker
    #[error(
        "media transport cannot split {port_count} UDP ports across {worker_count} media workers"
    )]
    InvalidPortSplit {
        worker_count: usize,
        port_count: u16,
    },
    /// the sampling interval exceeds the operational deadline bound
    #[error("media-quality interval must not exceed 24 hours")]
    InvalidMediaQualityInterval,
    /// the selected UDP I/O backend is not available on this build target
    #[error("rtc UDP I/O backend `{backend}` is not supported on this target")]
    UnsupportedUdpIoBackend { backend: RtcUdpIoBackend },
    /// the code-controlled RTC profile cannot be projected for router policy
    #[error("media transport RTP profile is invalid")]
    InvalidRtpProfile,
    /// one worker could not create its runtime or bind its assigned UDP range
    #[error("media transport worker {worker_index} failed to start")]
    WorkerStartup { worker_index: usize },
    /// the TCP listener could not be bound or the acceptor thread could not start
    #[error("media transport failed to start the TCP acceptor: {kind}")]
    TcpAcceptorStartup { kind: io::ErrorKind },
    /// the TURN listener could not be bound or its thread could not start
    #[error("media transport failed to start the TURN listener: {kind}")]
    TurnAcceptorStartup { kind: io::ErrorKind },
}
