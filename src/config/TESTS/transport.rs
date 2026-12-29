use std::{
    io,
    net::{IpAddr, Ipv4Addr},
    path::Path,
    time::Duration,
};

use anyhow::{Context, Result};
use secrecy::ExposeSecret;
use tokio::sync::Semaphore;

use super::{
    Bitrate, Env, RoomMediaLimits, RoomWorkerPolicy, RtcPortRange, RtcUdpIoBackend,
    TransportConfig, VideoAdaptationTuning, VideoBitrateLimits, default_rtc_media_worker_count,
};
use crate::config::{RtcTcpConfig, RtcTcpDeadlines, RtcTurnDeadlines};

/// Content of `SECRET_FILE`, the only file tests can read.
const SECRET_FILE: &str = "/run/secrets/test";
const SECRET_FILE_CONTENT: &str = "from-file\n";

fn load_transport_config(get_var: impl Fn(&str) -> Option<String>) -> Result<TransportConfig> {
    let env = Env::new(get_var, |path| {
        if path == Path::new(SECRET_FILE) {
            return Ok(SECRET_FILE_CONTENT.to_owned());
        }
        Err(io::Error::new(io::ErrorKind::NotFound, "file not found"))
    });
    TransportConfig::from_env(&env)
}

fn load_transport_config_with_defaults(overrides: &[(&str, &str)]) -> Result<TransportConfig> {
    load_transport_config(|key| {
        overrides
            .iter()
            .find(|(name, _value)| *name == key)
            .map(|(_name, value)| (*value).to_owned())
            .or_else(|| match key {
                "ANNOUNCED_IP" => Some("127.0.0.1".to_owned()),
                _ => None,
            })
    })
}

struct InvalidTransportCase<'a> {
    overrides: &'a [(&'a str, &'a str)],
    message: &'a str,
}

fn assert_invalid_transport_cases(cases: &[InvalidTransportCase<'_>]) {
    for case in cases {
        let error = load_transport_config_with_defaults(case.overrides)
            .err()
            .map(|error| error.to_string());
        assert_eq!(error.as_deref(), Some(case.message), "{:?}", case.overrides);
    }
}

#[test]
fn load_transport_config_accepts_public_ip_and_defaults() -> Result<()> {
    let TransportConfig {
        announced_ip,
        max_bitrate_in,
        max_bitrate_out,
        video_bitrate_limits,
        rtc_port_range,
        rtc_tcp_config,
        rtc_turn_config,
        rtc_udp_io_backend,
        rtc_media_worker_count,
        room_worker_policy,
        room_media_limits,
        video_adaptation_tuning,
    } = load_transport_config(|key| match key {
        "ANNOUNCED_IP" => Some("203.0.113.10".to_owned()),
        _ => None,
    })?;
    assert_eq!(announced_ip, IpAddr::V4(Ipv4Addr::new(203, 0, 113, 10)));
    assert_eq!(max_bitrate_in, Bitrate::from_mbps(8));
    assert_eq!(max_bitrate_out, Bitrate::from_mbps(10));
    assert_eq!(video_bitrate_limits, VideoBitrateLimits::default());
    assert_eq!(rtc_port_range, RtcPortRange::try_new(40_000, 49_999)?);
    assert_eq!(rtc_tcp_config, None);
    assert!(rtc_turn_config.is_none());
    assert_eq!(rtc_udp_io_backend, RtcUdpIoBackend::Tokio);
    assert_eq!(rtc_media_worker_count, default_rtc_media_worker_count());
    assert_eq!(room_worker_policy, RoomWorkerPolicy::strict_single_router());
    assert_eq!(room_media_limits, RoomMediaLimits::default());
    assert_eq!(video_adaptation_tuning, VideoAdaptationTuning::default());
    Ok(())
}

#[test]
fn load_transport_config_accepts_explicit_bitrate_limits() -> Result<()> {
    let config = load_transport_config_with_defaults(&[
        ("MAX_BITRATE_IN", "1234567"),
        ("MAX_BITRATE_OUT", "7654321"),
        ("MAX_VIDEO_BITRATE", "2345678"),
    ])?;
    assert_eq!(config.max_bitrate_in, Bitrate::from_bps(1_234_567));
    assert_eq!(config.max_bitrate_out, Bitrate::from_bps(7_654_321));
    assert_eq!(
        config.video_bitrate_limits,
        VideoBitrateLimits::new(Bitrate::from_bps(2_345_678))
    );
    Ok(())
}

#[test]
fn load_transport_config_accepts_explicit_rtc_udp_io_backend() -> Result<()> {
    let config = load_transport_config_with_defaults(&[("RTC_UDP_IO_BACKEND", "tokio")])?;
    assert_eq!(config.rtc_udp_io_backend, RtcUdpIoBackend::Tokio);
    #[cfg(target_os = "linux")]
    for (name, backend) in [
        ("tokio_batch", RtcUdpIoBackend::TokioBatch),
        ("io_uring", RtcUdpIoBackend::IoUring),
    ] {
        let config = load_transport_config_with_defaults(&[("RTC_UDP_IO_BACKEND", name)])?;
        assert_eq!(config.rtc_udp_io_backend, backend);
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
#[test]
fn load_transport_config_rejects_linux_backends_on_non_linux() {
    assert_invalid_transport_cases(&[
        InvalidTransportCase {
            overrides: &[("RTC_UDP_IO_BACKEND", "tokio_batch")],
            message: "RTC_UDP_IO_BACKEND=tokio_batch is only supported on Linux",
        },
        InvalidTransportCase {
            overrides: &[("RTC_UDP_IO_BACKEND", "io_uring")],
            message: "RTC_UDP_IO_BACKEND=io_uring is only supported on Linux",
        },
    ]);
}

#[test]
fn load_transport_config_requires_public_ip() {
    let config = load_transport_config(|_| None);
    assert!(config.is_err());
}

#[test]
fn load_transport_config_validates_public_ip_alias() -> Result<()> {
    let config =
        load_transport_config(|key| (key == "PUBLIC_IP").then(|| "203.0.113.10".to_owned()))?;
    assert_eq!(config.announced_ip, IpAddr::from([203, 0, 113, 10]));
    for (address, message) in [
        ("0.0.0.0", "PUBLIC_IP must be a concrete advertised address"),
        ("::", "PUBLIC_IP must be a concrete advertised address"),
        ("239.1.1.1", "PUBLIC_IP cannot be a multicast address"),
        ("ff02::1", "PUBLIC_IP cannot be a multicast address"),
    ] {
        let error = load_transport_config(|key| (key == "PUBLIC_IP").then(|| address.to_owned()))
            .err()
            .map(|error| error.to_string());
        assert_eq!(error.as_deref(), Some(message), "{address}");
    }
    let error = load_transport_config_with_defaults(&[
        ("ANNOUNCED_IP", "0.0.0.0"),
        ("PUBLIC_IP", "203.0.113.10"),
    ])
    .err()
    .map(|error| error.to_string());
    assert_eq!(
        error.as_deref(),
        Some("ANNOUNCED_IP must be a concrete advertised address")
    );
    Ok(())
}

#[test]
fn load_transport_config_accepts_capacity_boundaries() -> Result<()> {
    for (max_port, worker_count) in [("4000", "1"), ("4001", "2")] {
        let config = load_transport_config_with_defaults(&[
            ("RTC_MIN_PORT", "4000"),
            ("RTC_MAX_PORT", max_port),
            ("RTC_MEDIA_WORKER_COUNT", worker_count),
            ("ROOM_MAX_LOCAL_ROUTERS", worker_count),
        ])?;
        assert_eq!(
            config.rtc_media_worker_count,
            usize::from(config.rtc_port_range.port_count())
        );
        assert_eq!(
            config.room_worker_policy.max_local_routers(),
            config.rtc_media_worker_count
        );
    }
    Ok(())
}

#[test]
fn load_transport_config_accepts_room_spillover_policy() -> Result<()> {
    let config = load_transport_config_with_defaults(&[
        ("RTC_MEDIA_WORKER_COUNT", "3"),
        ("ROOM_MAX_LOCAL_ROUTERS", "2"),
        ("ROOM_SPILLOVER_PACKET_LOOP_DELAY_MS", "7"),
    ])?;

    assert_eq!(config.room_worker_policy.max_local_routers(), 2);
    assert_eq!(
        config.room_worker_policy.packet_loop_delay_threshold_ms(),
        7
    );
    Ok(())
}

#[test]
fn load_transport_config_accepts_room_media_limits() -> Result<()> {
    let config = load_transport_config_with_defaults(&[
        ("ROOM_MAX_ACTIVE_AUDIO_SPEAKERS", "3"),
        ("ROOM_MAX_VIDEO_DOWNLOADS_PER_RECEIVER", "8"),
    ])?;

    assert_eq!(config.room_media_limits.max_active_audio_speakers(), 3);
    assert_eq!(
        config.room_media_limits.max_video_downloads_per_receiver(),
        8
    );
    Ok(())
}

#[test]
fn load_transport_config_accepts_video_adaptation_tuning() -> Result<()> {
    let config = load_transport_config_with_defaults(&[
        ("ROOM_MULTIPARTY_SCALABLE_VIDEO_THRESHOLD", "5"),
        ("ROOM_THUMBNAIL_BUDGET_DIVISOR", "3"),
        ("ROOM_SOFT_PAUSE_DWELL_MS", "250"),
        ("ROOM_UPGRADE_DWELL_MS", "1250"),
        ("ROOM_UPLOAD_STOP_DWELL_MS", "2500"),
        ("ROOM_RECEIVER_BUDGET_HEADROOM_PERCENT", "15"),
        ("ROOM_AUDIO_RESERVE_PER_SPEAKER_BPS", "40000"),
    ])?;

    assert_eq!(
        config.video_adaptation_tuning,
        VideoAdaptationTuning::try_new(
            5,
            3,
            Duration::from_millis(250),
            Duration::from_millis(1250),
            15,
            Bitrate::from_bps(40_000)
        )?
        .with_upload_stop_dwell(Duration::from_millis(2500))?
    );
    Ok(())
}

#[test]
fn load_transport_config_accepts_zero_audio_reserve() -> Result<()> {
    let config =
        load_transport_config_with_defaults(&[("ROOM_AUDIO_RESERVE_PER_SPEAKER_BPS", "0")])?;
    assert_eq!(
        config.video_adaptation_tuning,
        VideoAdaptationTuning::default()
    );
    Ok(())
}

#[test]
fn load_transport_config_rejects_invalid_video_adaptation_tuning() {
    assert_invalid_transport_cases(&[
        InvalidTransportCase {
            overrides: &[("ROOM_SOFT_PAUSE_DWELL_MS", "0")],
            message: "ROOM_SOFT_PAUSE_DWELL_MS must be greater than zero",
        },
        InvalidTransportCase {
            overrides: &[("ROOM_UPGRADE_DWELL_MS", "0")],
            message: "ROOM_UPGRADE_DWELL_MS must be greater than zero",
        },
        InvalidTransportCase {
            overrides: &[("ROOM_UPLOAD_STOP_DWELL_MS", "0")],
            message: "ROOM_UPLOAD_STOP_DWELL_MS must be greater than zero",
        },
        InvalidTransportCase {
            overrides: &[("ROOM_RECEIVER_BUDGET_HEADROOM_PERCENT", "150")],
            message: "ROOM_RECEIVER_BUDGET_HEADROOM_PERCENT must not exceed 100",
        },
    ]);
}

#[test]
fn load_transport_config_uses_default_spillover_delay() -> Result<()> {
    let config = load_transport_config_with_defaults(&[
        ("RTC_MEDIA_WORKER_COUNT", "2"),
        ("ROOM_MAX_LOCAL_ROUTERS", "2"),
    ])?;

    assert_eq!(
        config.room_worker_policy.packet_loop_delay_threshold_ms(),
        RoomWorkerPolicy::DEFAULT_PACKET_LOOP_DELAY_THRESHOLD_MS
    );
    Ok(())
}

#[test]
fn load_transport_config_keeps_explicit_single_router_strict() -> Result<()> {
    let config = load_transport_config_with_defaults(&[
        ("RTC_MEDIA_WORKER_COUNT", "2"),
        ("ROOM_MAX_LOCAL_ROUTERS", "1"),
    ])?;

    assert_eq!(
        config.room_worker_policy,
        RoomWorkerPolicy::strict_single_router()
    );
    Ok(())
}

#[test]
fn load_transport_config_rejects_invalid_transport_values() {
    assert_invalid_transport_cases(&[
        InvalidTransportCase {
            overrides: &[("RTC_UDP_IO_BACKEND", "epoll")],
            message: "RTC_UDP_IO_BACKEND must be one of tokio, tokio_batch or io_uring, got epoll",
        },
        InvalidTransportCase {
            overrides: &[("ANNOUNCED_IP", "0.0.0.0")],
            message: "ANNOUNCED_IP must be a concrete advertised address",
        },
        InvalidTransportCase {
            overrides: &[("ANNOUNCED_IP", "239.1.1.1")],
            message: "ANNOUNCED_IP cannot be a multicast address",
        },
        InvalidTransportCase {
            overrides: &[("RTC_MIN_PORT", "5000"), ("RTC_MAX_PORT", "4000")],
            message: "RTC_MAX_PORT must be greater than or equal to RTC_MIN_PORT",
        },
        InvalidTransportCase {
            overrides: &[("RTC_MIN_PORT", "50000")],
            message: "RTC_MAX_PORT must be greater than or equal to RTC_MIN_PORT",
        },
        InvalidTransportCase {
            overrides: &[("RTC_MEDIA_WORKER_COUNT", "0")],
            message: "RTC_MEDIA_WORKER_COUNT must be greater than zero",
        },
        InvalidTransportCase {
            overrides: &[
                ("RTC_MIN_PORT", "4000"),
                ("RTC_MAX_PORT", "4001"),
                ("RTC_MEDIA_WORKER_COUNT", "3"),
            ],
            message: "RTC_MEDIA_WORKER_COUNT must be less than or equal to the available RTC port count",
        },
    ]);
}

#[test]
fn load_transport_config_rejects_invalid_room_policy_values() {
    assert_invalid_transport_cases(&[
        InvalidTransportCase {
            overrides: &[("ROOM_SPILLOVER_PACKET_LOOP_DELAY_MS", "0")],
            message: "ROOM_SPILLOVER_PACKET_LOOP_DELAY_MS must be greater than zero",
        },
        InvalidTransportCase {
            overrides: &[
                ("RTC_MEDIA_WORKER_COUNT", "2"),
                ("ROOM_MAX_LOCAL_ROUTERS", "0"),
            ],
            message: "ROOM_MAX_LOCAL_ROUTERS must be greater than zero",
        },
        InvalidTransportCase {
            overrides: &[
                ("RTC_MEDIA_WORKER_COUNT", "2"),
                ("ROOM_MAX_LOCAL_ROUTERS", "3"),
            ],
            message: "ROOM_MAX_LOCAL_ROUTERS must be less than or equal to RTC_MEDIA_WORKER_COUNT",
        },
    ]);
}

#[test]
fn load_transport_config_rejects_invalid_bitrate_and_media_limit_values() {
    assert_invalid_transport_cases(&[
        InvalidTransportCase {
            overrides: &[("MAX_BITRATE_IN", "0")],
            message: "MAX_BITRATE_IN must be greater than zero",
        },
        InvalidTransportCase {
            overrides: &[("MAX_BITRATE_OUT", "0")],
            message: "MAX_BITRATE_OUT must be greater than zero",
        },
        InvalidTransportCase {
            overrides: &[("MAX_VIDEO_BITRATE", "0")],
            message: "MAX_VIDEO_BITRATE must be greater than zero",
        },
        InvalidTransportCase {
            overrides: &[("ROOM_MAX_ACTIVE_AUDIO_SPEAKERS", "0")],
            message: "ROOM_MAX_ACTIVE_AUDIO_SPEAKERS must be greater than zero",
        },
        InvalidTransportCase {
            overrides: &[("ROOM_MAX_VIDEO_DOWNLOADS_PER_RECEIVER", "0")],
            message: "ROOM_MAX_VIDEO_DOWNLOADS_PER_RECEIVER must be greater than zero",
        },
    ]);
}

#[test]
fn load_transport_config_validates_values_in_read_order() {
    let error =
        load_transport_config_with_defaults(&[("MAX_BITRATE_IN", "0"), ("RTC_MAX_PORT", "abc")])
            .err()
            .map(|error| error.to_string());

    assert_eq!(
        error.as_deref(),
        Some("MAX_BITRATE_IN must be greater than zero")
    );

    let error = load_transport_config_with_defaults(&[
        ("RTC_MIN_PORT", "5000"),
        ("RTC_MAX_PORT", "4000"),
        ("ROOM_SPILLOVER_PACKET_LOOP_DELAY_MS", "0"),
    ])
    .err()
    .map(|error| error.to_string());

    assert_eq!(
        error.as_deref(),
        Some("RTC_MAX_PORT must be greater than or equal to RTC_MIN_PORT")
    );
}

#[test]
fn load_transport_config_preserves_numeric_parse_errors() {
    assert_invalid_transport_cases(&[
        InvalidTransportCase {
            overrides: &[("RTC_MIN_PORT", "abc")],
            message: "RTC_MIN_PORT must be a valid u16",
        },
        InvalidTransportCase {
            overrides: &[("MAX_BITRATE_IN", "abc")],
            message: "MAX_BITRATE_IN must be a valid u64",
        },
        InvalidTransportCase {
            overrides: &[("ROOM_MAX_LOCAL_ROUTERS", "abc")],
            message: "ROOM_MAX_LOCAL_ROUTERS must be a valid usize",
        },
        InvalidTransportCase {
            overrides: &[("ROOM_SPILLOVER_PACKET_LOOP_DELAY_MS", "abc")],
            message: "ROOM_SPILLOVER_PACKET_LOOP_DELAY_MS must be a valid u64",
        },
        InvalidTransportCase {
            overrides: &[("ROOM_MAX_ACTIVE_AUDIO_SPEAKERS", "abc")],
            message: "ROOM_MAX_ACTIVE_AUDIO_SPEAKERS must be a valid usize",
        },
        InvalidTransportCase {
            overrides: &[("ROOM_MAX_VIDEO_DOWNLOADS_PER_RECEIVER", "abc")],
            message: "ROOM_MAX_VIDEO_DOWNLOADS_PER_RECEIVER must be a valid usize",
        },
    ]);
}

#[test]
fn load_transport_config_rejects_unrepresentable_policy_deadlines() {
    assert_invalid_transport_cases(&[
        InvalidTransportCase {
            overrides: &[("ROOM_SOFT_PAUSE_DWELL_MS", "18446744073709551615")],
            message: "ROOM_SOFT_PAUSE_DWELL_MS must not exceed 3153600000000",
        },
        InvalidTransportCase {
            overrides: &[("ROOM_UPGRADE_DWELL_MS", "18446744073709551615")],
            message: "ROOM_UPGRADE_DWELL_MS must not exceed 3153600000000",
        },
        InvalidTransportCase {
            overrides: &[("ROOM_UPLOAD_STOP_DWELL_MS", "18446744073709551615")],
            message: "ROOM_UPLOAD_STOP_DWELL_MS must not exceed 3153600000000",
        },
    ]);
}

#[test]
fn load_transport_config_resolves_tcp_settings() -> Result<()> {
    let cases = [
        (vec![], None),
        (
            vec![
                ("TCP_BIND_ADDRESS", "0.0.0.0:4242"),
                ("TCP_ANNOUNCED_ADDRESS", "192.168.172.1:443"),
                ("TCP_MAX_CONNECTIONS", "1111"),
            ],
            Some(RtcTcpConfig {
                bind_addr: "0.0.0.0:4242".parse()?,
                announced_addr: "192.168.172.1:443".parse()?,
                max_conn: 1111,
                deadlines: RtcTcpDeadlines::default(),
            }),
        ),
        (
            vec![
                ("ANNOUNCED_IP", "203.0.113.10"),
                ("TCP_BIND_ADDRESS", "0.0.0.0:4242"),
            ],
            Some(RtcTcpConfig {
                bind_addr: "0.0.0.0:4242".parse()?,
                announced_addr: "203.0.113.10:4242".parse()?,
                max_conn: 1024,
                deadlines: RtcTcpDeadlines::default(),
            }),
        ),
    ];
    for (overrides, expected) in cases {
        let config = load_transport_config_with_defaults(&overrides)?;
        assert_eq!(config.rtc_tcp_config, expected, "{overrides:?}");
    }
    Ok(())
}

#[test]
fn load_transport_config_rejects_invalid_tcp_settings() {
    assert_invalid_transport_cases(&[
        InvalidTransportCase {
            overrides: &[("TCP_ANNOUNCED_ADDRESS", "192.168.172.1:443")],
            message: "TCP_ANNOUNCED_ADDRESS requires TCP_BIND_ADDRESS",
        },
        InvalidTransportCase {
            overrides: &[("TCP_BIND_ADDRESS", "nonsense")],
            message: "TCP_BIND_ADDRESS must be a valid socket address",
        },
        InvalidTransportCase {
            overrides: &[
                ("TCP_BIND_ADDRESS", "0.0.0.0:4242"),
                ("TCP_ANNOUNCED_ADDRESS", "nonsense"),
            ],
            message: "TCP_ANNOUNCED_ADDRESS must be a valid socket address",
        },
        InvalidTransportCase {
            overrides: &[
                ("TCP_BIND_ADDRESS", "0.0.0.0:4242"),
                ("TCP_ANNOUNCED_ADDRESS", "0.0.0.0:443"),
            ],
            message: "TCP_ANNOUNCED_ADDRESS must be a concrete advertised address",
        },
        InvalidTransportCase {
            overrides: &[
                ("TCP_BIND_ADDRESS", "0.0.0.0:4242"),
                ("TCP_ANNOUNCED_ADDRESS", "239.1.1.1:443"),
            ],
            message: "TCP_ANNOUNCED_ADDRESS cannot be a multicast address",
        },
        InvalidTransportCase {
            overrides: &[("TCP_BIND_ADDRESS", "0.0.0.0:0")],
            message: "TCP_BIND_ADDRESS must use a non-zero port",
        },
        InvalidTransportCase {
            overrides: &[("TCP_MAX_CONNECTIONS", "0")],
            message: "TCP_MAX_CONNECTIONS requires TCP_BIND_ADDRESS or TURN_BIND_ADDRESS",
        },
        InvalidTransportCase {
            overrides: &[
                ("TCP_BIND_ADDRESS", "0.0.0.0:4242"),
                ("TCP_MAX_CONNECTIONS", "0"),
            ],
            message: &format!(
                "TCP_MAX_CONNECTIONS must be between 1 and {}",
                Semaphore::MAX_PERMITS
            ),
        },
        InvalidTransportCase {
            overrides: &[
                ("TCP_BIND_ADDRESS", "0.0.0.0:4242"),
                (
                    "TCP_MAX_CONNECTIONS",
                    &format!("{}", Semaphore::MAX_PERMITS + 1),
                ),
            ],
            message: &format!(
                "TCP_MAX_CONNECTIONS must be between 1 and {}",
                Semaphore::MAX_PERMITS
            ),
        },
    ]);
}

#[test]
fn load_transport_config_resolves_turn_settings() -> Result<()> {
    let password_sources = [
        ("TURN_PASSWORD", "secret", "secret"),
        ("TURN_PASSWORD_FILE", SECRET_FILE, "from-file"),
    ];
    for (key, value, expected_password) in password_sources {
        let config = load_transport_config_with_defaults(&[
            ("TURN_BIND_ADDRESS", "127.0.0.1:3478"),
            ("TURN_USERNAME", "sfu"),
            (key, value),
            ("TCP_MAX_CONNECTIONS", "1111"),
        ])?;
        let turn = config
            .rtc_turn_config
            .context("the TURN listener should be enabled")?;
        assert_eq!(turn.bind_addr, "127.0.0.1:3478".parse()?);
        assert_eq!(turn.max_conn, 1111);
        assert_eq!(turn.username, "sfu");
        assert_eq!(turn.password.expose_secret(), expected_password, "{key}");
        assert_eq!(turn.deadlines, RtcTurnDeadlines::default());
        assert_eq!(config.rtc_tcp_config, None);
    }
    Ok(())
}

#[test]
fn load_transport_config_rejects_invalid_turn_settings() {
    const BIND: (&str, &str) = ("TURN_BIND_ADDRESS", "127.0.0.1:3478");
    const USERNAME: (&str, &str) = ("TURN_USERNAME", "sfu");
    const PASSWORD: (&str, &str) = ("TURN_PASSWORD", "secret");
    assert_invalid_transport_cases(&[
        InvalidTransportCase {
            overrides: &[BIND, PASSWORD],
            message: "TURN_USERNAME env variable is required",
        },
        InvalidTransportCase {
            overrides: &[BIND, USERNAME],
            message: "TURN_PASSWORD env variable is required",
        },
        InvalidTransportCase {
            overrides: &[BIND, ("TURN_USERNAME", " "), PASSWORD],
            message: "TURN_USERNAME must not be empty",
        },
        InvalidTransportCase {
            overrides: &[BIND, USERNAME, ("TURN_PASSWORD", "")],
            message: "TURN_PASSWORD must not be empty",
        },
        InvalidTransportCase {
            overrides: &[
                BIND,
                USERNAME,
                PASSWORD,
                ("TURN_PASSWORD_FILE", SECRET_FILE),
            ],
            message: "TURN_PASSWORD conflicts with TURN_PASSWORD_FILE",
        },
        InvalidTransportCase {
            overrides: &[USERNAME],
            message: "TURN_USERNAME requires TURN_BIND_ADDRESS",
        },
        InvalidTransportCase {
            overrides: &[PASSWORD],
            message: "TURN_PASSWORD requires TURN_BIND_ADDRESS",
        },
    ]);
}

#[cfg(target_os = "linux")]
#[test]
fn load_transport_config_rejects_stream_listeners_with_io_uring() {
    assert_invalid_transport_cases(&[
        InvalidTransportCase {
            overrides: &[
                ("TCP_BIND_ADDRESS", "0.0.0.0:4242"),
                ("RTC_UDP_IO_BACKEND", "io_uring"),
            ],
            message: "TCP_BIND_ADDRESS is not supported with RTC_UDP_IO_BACKEND=io_uring",
        },
        InvalidTransportCase {
            overrides: &[
                ("TURN_BIND_ADDRESS", "127.0.0.1:3478"),
                ("RTC_UDP_IO_BACKEND", "io_uring"),
            ],
            message: "TURN_BIND_ADDRESS is not supported with RTC_UDP_IO_BACKEND=io_uring",
        },
    ]);
}
