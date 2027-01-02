use std::{
    net::{IpAddr, SocketAddr},
    num::{NonZeroU64, NonZeroUsize},
    thread,
    time::Duration,
};

use anyhow::{Result, anyhow, ensure};
use o_sfu_core::{
    Bitrate,
    prelude::{
        RoomMediaLimits, RoomWorkerPolicy, RtcPortRange, RtcUdpIoBackend, VideoAdaptationTuning,
        VideoAdaptationTuningError, VideoBitrateLimits,
    },
};
use secrecy::{ExposeSecret, SecretString};
use tokio::sync::Semaphore;

use super::{
    RtcTcpConfig, RtcTcpDeadlines, RtcTurnConfig, RtcTurnDeadlines, TransportConfig,
    env::{Env, EnvParse, EnvValue, non_empty, positive},
};

impl EnvParse for RtcUdpIoBackend {
    fn parse(value: EnvValue) -> Result<Self> {
        let key = value.key;
        match value.raw.as_str() {
            "tokio" => Ok(Self::Tokio),
            "tokio_batch" => Ok(Self::TokioBatch),
            "io_uring" => Ok(Self::IoUring),
            other => Err(anyhow!(
                "{key} must be one of tokio, tokio_batch or io_uring, got {other}"
            )),
        }
    }
}

impl TransportConfig {
    pub(super) fn from_env(env: &Env<'_>) -> Result<Self> {
        let announced_ip = env
            .var::<IpAddr>("ANNOUNCED_IP")
            .alias("PUBLIC_IP")
            .check(advertised_ip)
            .required()?;
        let rtc_min_port = env.var("RTC_MIN_PORT").default(40_000)?;
        let max_bitrate_in = env
            .var("MAX_BITRATE_IN")
            .check(positive)
            .default(Bitrate::from_mbps(8))?;
        let max_bitrate_out = env
            .var("MAX_BITRATE_OUT")
            .check(positive)
            .default(Bitrate::from_mbps(10))?;
        let max_video_bitrate = env
            .var("MAX_VIDEO_BITRATE")
            .check(positive)
            .default(VideoBitrateLimits::DEFAULT_MAX_VIDEO_BITRATE)?;
        let rtc_max_port = env
            .var("RTC_MAX_PORT")
            .check(|key, value| {
                ensure!(
                    value >= rtc_min_port,
                    "{key} must be greater than or equal to RTC_MIN_PORT"
                );
                Ok(value)
            })
            .default(49_999)?;
        let rtc_port_range = RtcPortRange::try_new(rtc_min_port, rtc_max_port)?;
        let rtc_udp_io_backend = env
            .var("RTC_UDP_IO_BACKEND")
            .check(supported_udp_io_backend)
            .default(RtcUdpIoBackend::Tokio)?;
        let rtc_media_worker_count = env
            .var("RTC_MEDIA_WORKER_COUNT")
            .check(positive)
            .check(|key, value| {
                ensure!(
                    value <= usize::from(rtc_port_range.port_count()),
                    "{key} must be less than or equal to the available RTC port count"
                );
                Ok(value)
            })
            .default(default_rtc_media_worker_count())?;
        let room_max_local_routers = env
            .var::<NonZeroUsize>("ROOM_MAX_LOCAL_ROUTERS")
            .check(|key, value| {
                ensure!(
                    value.get() <= rtc_media_worker_count,
                    "{key} must be less than or equal to RTC_MEDIA_WORKER_COUNT"
                );
                Ok(value)
            })
            .default(NonZeroUsize::MIN)?;
        let default_packet_loop_delay_threshold =
            NonZeroU64::try_from(RoomWorkerPolicy::DEFAULT_PACKET_LOOP_DELAY_THRESHOLD_MS)?;
        let packet_loop_delay_threshold = env
            .var("ROOM_SPILLOVER_PACKET_LOOP_DELAY_MS")
            .default(default_packet_loop_delay_threshold)?;
        let room_media_limits = room_media_limits_from_env(env)?;
        let video_adaptation_tuning = video_adaptation_tuning_from_env(env)?;
        let room_worker_policy =
            RoomWorkerPolicy::new(room_max_local_routers, packet_loop_delay_threshold);
        let tcp_bind_addr = bind_addr_from_env(env, "TCP_BIND_ADDRESS", rtc_udp_io_backend)?;
        let turn_bind_addr = bind_addr_from_env(env, "TURN_BIND_ADDRESS", rtc_udp_io_backend)?;
        let max_conn = max_connections_from_env(env, tcp_bind_addr, turn_bind_addr)?;
        Ok(Self {
            announced_ip,
            max_bitrate_in,
            max_bitrate_out,
            video_bitrate_limits: VideoBitrateLimits::new(max_video_bitrate),
            rtc_port_range,
            rtc_udp_io_backend,
            rtc_media_worker_count,
            rtc_tcp_config: rtc_tcp_config_from_env(env, announced_ip, tcp_bind_addr, max_conn)?,
            rtc_turn_config: rtc_turn_config_from_env(env, turn_bind_addr, max_conn)?,
            room_worker_policy,
            room_media_limits,
            video_adaptation_tuning,
        })
    }
}

fn advertised_ip(key: &'static str, value: IpAddr) -> Result<IpAddr> {
    ensure!(
        !value.is_unspecified(),
        "{key} must be a concrete advertised address"
    );
    ensure!(!value.is_multicast(), "{key} cannot be a multicast address");
    Ok(value)
}

fn supported_udp_io_backend(key: &'static str, value: RtcUdpIoBackend) -> Result<RtcUdpIoBackend> {
    ensure!(
        value == RtcUdpIoBackend::Tokio || cfg!(target_os = "linux"),
        "{key}={value} is only supported on Linux"
    );
    Ok(value)
}

fn room_media_limits_from_env(env: &Env<'_>) -> Result<RoomMediaLimits> {
    let active_audio_speakers = env
        .var("ROOM_MAX_ACTIVE_AUDIO_SPEAKERS")
        .check(positive)
        .default(RoomMediaLimits::DEFAULT_MAX_ACTIVE_AUDIO_SPEAKERS)?;
    let video_downloads_per_receiver = env
        .var("ROOM_MAX_VIDEO_DOWNLOADS_PER_RECEIVER")
        .check(positive)
        .default(RoomMediaLimits::DEFAULT_MAX_VIDEO_DOWNLOADS_PER_RECEIVER)?;
    Ok(RoomMediaLimits::try_new(
        active_audio_speakers,
        video_downloads_per_receiver,
    )?)
}

fn requires_listener<T>(
    bind_addr: Option<SocketAddr>,
    bind_addr_key: &'static str,
) -> impl Fn(&'static str, T) -> Result<T> {
    move |key, value| {
        ensure!(bind_addr.is_some(), "{key} requires {bind_addr_key}");
        Ok(value)
    }
}

fn bind_addr_from_env(
    env: &Env<'_>,
    key: &'static str,
    io_backend: RtcUdpIoBackend,
) -> Result<Option<SocketAddr>> {
    env.var::<SocketAddr>(key)
        .check(|key, value| {
            ensure!(
                io_backend != RtcUdpIoBackend::IoUring,
                "{key} is not supported with RTC_UDP_IO_BACKEND=io_uring"
            );
            ensure!(value.port() > 0, "{key} must use a non-zero port");
            Ok(value)
        })
        .optional()
}

fn max_connections_from_env(
    env: &Env<'_>,
    tcp_bind_addr: Option<SocketAddr>,
    turn_bind_addr: Option<SocketAddr>,
) -> Result<usize> {
    Ok(env
        .var::<usize>("TCP_MAX_CONNECTIONS")
        .check(requires_listener(
            tcp_bind_addr.or(turn_bind_addr),
            "TCP_BIND_ADDRESS or TURN_BIND_ADDRESS",
        ))
        .check(|key, value| {
            ensure!(
                (1..=Semaphore::MAX_PERMITS).contains(&value),
                "{key} must be between 1 and {}",
                Semaphore::MAX_PERMITS
            );
            Ok(value)
        })
        .optional()?
        .unwrap_or(1024))
}

fn rtc_tcp_config_from_env(
    env: &Env<'_>,
    announced_ip: IpAddr,
    bind_addr: Option<SocketAddr>,
    max_conn: usize,
) -> Result<Option<RtcTcpConfig>> {
    let announced_addr = env
        .var::<SocketAddr>("TCP_ANNOUNCED_ADDRESS")
        .check(requires_listener(bind_addr, "TCP_BIND_ADDRESS"))
        .check(|key, value| {
            advertised_ip(key, value.ip())?;
            Ok(value)
        })
        .optional()?;
    Ok(bind_addr.map(|addr| RtcTcpConfig {
        announced_addr: announced_addr.unwrap_or(SocketAddr::from((announced_ip, addr.port()))),
        bind_addr: addr,
        max_conn,
        deadlines: RtcTcpDeadlines::default(),
    }))
}

fn rtc_turn_config_from_env(
    env: &Env<'_>,
    bind_addr: Option<SocketAddr>,
    max_conn: usize,
) -> Result<Option<RtcTurnConfig>> {
    let username = env
        .var::<String>("TURN_USERNAME")
        .check(requires_listener(bind_addr, "TURN_BIND_ADDRESS"))
        .check(non_empty);
    let password = env
        .var::<SecretString>("TURN_PASSWORD")
        .exclusive_file("TURN_PASSWORD_FILE")
        .check(requires_listener(bind_addr, "TURN_BIND_ADDRESS"))
        .check(|key, value| {
            let password = value.expose_secret().trim();
            ensure!(!password.is_empty(), "{key} must not be empty");
            Ok(SecretString::from(password))
        });
    let Some(bind_addr) = bind_addr else {
        // Runs `requires_listener` on a credential set without a listener.
        username.optional()?;
        password.optional()?;
        return Ok(None);
    };
    Ok(Some(RtcTurnConfig {
        bind_addr,
        max_conn,
        username: username.required()?,
        password: password.required()?,
        deadlines: RtcTurnDeadlines::default(),
    }))
}

fn video_adaptation_tuning_from_env(env: &Env<'_>) -> Result<VideoAdaptationTuning> {
    let multiparty_scalable_video_threshold = env
        .var("ROOM_MULTIPARTY_SCALABLE_VIDEO_THRESHOLD")
        .check(positive)
        .default(VideoAdaptationTuning::DEFAULT_MULTIPARTY_SCALABLE_VIDEO_THRESHOLD)?;
    let thumbnail_budget_divisor = env
        .var("ROOM_THUMBNAIL_BUDGET_DIVISOR")
        .check(positive)
        .default(VideoAdaptationTuning::DEFAULT_THUMBNAIL_BUDGET_DIVISOR)?;
    let soft_pause_dwell = env
        .var("ROOM_SOFT_PAUSE_DWELL_MS")
        .check(positive)
        .optional()?
        .map_or(
            VideoAdaptationTuning::DEFAULT_SOFT_PAUSE_DWELL,
            Duration::from_millis,
        );
    let upgrade_dwell = env
        .var("ROOM_UPGRADE_DWELL_MS")
        .check(positive)
        .optional()?
        .map_or(
            VideoAdaptationTuning::DEFAULT_UPGRADE_DWELL,
            Duration::from_millis,
        );
    let upload_stop_dwell = env
        .var("ROOM_UPLOAD_STOP_DWELL_MS")
        .check(positive)
        .optional()?
        .map_or(
            VideoAdaptationTuning::DEFAULT_UPLOAD_STOP_DWELL,
            Duration::from_millis,
        );
    let receiver_budget_headroom_percent = env
        .var("ROOM_RECEIVER_BUDGET_HEADROOM_PERCENT")
        .default(VideoAdaptationTuning::DEFAULT_RECEIVER_BUDGET_HEADROOM_PERCENT)?;
    let audio_reserve_per_speaker = env
        .var("ROOM_AUDIO_RESERVE_PER_SPEAKER_BPS")
        .default(VideoAdaptationTuning::DEFAULT_AUDIO_RESERVE_PER_SPEAKER)?;
    VideoAdaptationTuning::try_new(
        multiparty_scalable_video_threshold,
        thumbnail_budget_divisor,
        soft_pause_dwell,
        upgrade_dwell,
        receiver_budget_headroom_percent,
        audio_reserve_per_speaker,
    )
    .and_then(|tuning| tuning.with_upload_stop_dwell(upload_stop_dwell))
    .map_err(video_adaptation_tuning_error)
}

pub fn default_rtc_media_worker_count() -> usize {
    thread::available_parallelism().map_or(1, NonZeroUsize::get)
}

fn video_adaptation_tuning_error(error: VideoAdaptationTuningError) -> anyhow::Error {
    match error {
        VideoAdaptationTuningError::MultipartyScalableVideoThresholdZero => {
            anyhow!("ROOM_MULTIPARTY_SCALABLE_VIDEO_THRESHOLD must be greater than zero")
        }
        VideoAdaptationTuningError::ThumbnailBudgetDivisorZero => {
            anyhow!("ROOM_THUMBNAIL_BUDGET_DIVISOR must be greater than zero")
        }
        VideoAdaptationTuningError::SoftPauseDwellZero => {
            anyhow!("ROOM_SOFT_PAUSE_DWELL_MS must be greater than zero")
        }
        VideoAdaptationTuningError::UpgradeDwellZero => {
            anyhow!("ROOM_UPGRADE_DWELL_MS must be greater than zero")
        }
        VideoAdaptationTuningError::SoftPauseDwellTooLong => {
            anyhow!(
                "ROOM_SOFT_PAUSE_DWELL_MS must not exceed {}",
                VideoAdaptationTuning::MAX_DWELL.as_millis()
            )
        }
        VideoAdaptationTuningError::UpgradeDwellTooLong => {
            anyhow!(
                "ROOM_UPGRADE_DWELL_MS must not exceed {}",
                VideoAdaptationTuning::MAX_DWELL.as_millis()
            )
        }
        VideoAdaptationTuningError::UploadStopDwellZero => {
            anyhow!("ROOM_UPLOAD_STOP_DWELL_MS must be greater than zero")
        }
        VideoAdaptationTuningError::UploadStopDwellTooLong => {
            anyhow!(
                "ROOM_UPLOAD_STOP_DWELL_MS must not exceed {}",
                VideoAdaptationTuning::MAX_DWELL.as_millis()
            )
        }
        VideoAdaptationTuningError::ReceiverBudgetHeadroomPercentTooHigh => {
            anyhow!("ROOM_RECEIVER_BUDGET_HEADROOM_PERCENT must not exceed 100")
        }
    }
}

#[cfg(test)]
#[path = "TESTS/transport.rs"]
mod tests;
