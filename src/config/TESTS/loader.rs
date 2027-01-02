use std::{num::NonZeroUsize, thread, time::Duration};

use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use secrecy::ExposeSecret;

use crate::{
    config::{
        CodecPreferences, Config, DEFAULT_AUTHENTICATION_TIMEOUT_MS,
        DEFAULT_MAX_PRE_AUTH_WEBSOCKET_SESSIONS,
        DEFAULT_MAX_PRE_AUTH_WEBSOCKET_SESSIONS_PER_ORIGIN, MediaCodecFlags, RuntimeFeatureFlags,
        TelemetryConfig,
    },
    core::server::room::{
        DEFAULT_USER_OUTBOUND_QUEUE_BYTE_CAPACITY, DEFAULT_USER_OUTBOUND_QUEUE_CAPACITY,
    },
};

const TEST_AUTH_KEY: &str = "u6bsUQEWrHdKIuYplirRnbBmLbrKV5PxKG7DtA71mng=";

fn config_from(overrides: &[(&str, &str)]) -> anyhow::Result<Config> {
    Config::from_var_lookup(|key| {
        overrides
            .iter()
            .find(|(name, _value)| *name == key)
            .map(|(_name, value)| (*value).to_owned())
            .or_else(|| match key {
                "OSFU_AUTH_KEY" => Some(TEST_AUTH_KEY.to_owned()),
                "OSFU_ANNOUNCED_IP" => Some("127.0.0.1".to_owned()),
                _ => None,
            })
    })
}

fn config_error_from(overrides: &[(&str, &str)]) -> Option<String> {
    config_from(overrides).err().map(|error| error.to_string())
}

#[test]
fn config_requires_auth_key() {
    let error = Config::from_var_lookup(|key| match key {
        "OSFU_ANNOUNCED_IP" => Some("127.0.0.1".to_owned()),
        _ => None,
    })
    .err()
    .map(|error| error.to_string());

    assert_eq!(
        error.as_deref(),
        Some("OSFU_AUTH_KEY env variable is required")
    );
}

#[test]
fn config_validates_auth_key_material() -> anyhow::Result<()> {
    let short = STANDARD.encode([0xff; 31]);
    let error = config_error_from(&[("OSFU_AUTH_KEY", &short)]);
    assert_eq!(
        error.as_deref(),
        Some("OSFU_AUTH_KEY: HS256 key must contain at least 32 decoded bytes")
    );

    let standard = STANDARD.encode([0xff; 32]);
    assert_eq!(
        config_from(&[("OSFU_AUTH_KEY", &standard)])?
            .auth
            .key
            .expose_secret(),
        standard
    );

    let jose = URL_SAFE_NO_PAD.encode([0xff; 32]);
    assert_eq!(
        config_from(&[("OSFU_AUTH_KEY", &jose)])?
            .auth
            .key
            .expose_secret(),
        jose
    );

    let error = config_error_from(&[("OSFU_AUTH_KEY", "not base64")]);
    assert_eq!(
        error.as_deref(),
        Some("OSFU_AUTH_KEY: invalid base64 encoding")
    );
    Ok(())
}

#[test]
fn config_uses_defaults_and_explicit_values() -> anyhow::Result<()> {
    let config = config_from(&[])?;
    assert_eq!(
        config.runtime_thread_count,
        thread::available_parallelism()
            .map_or(1, NonZeroUsize::get)
            .min(4)
    );
    assert_eq!(config.http.bind_address.to_string(), "0.0.0.0:8070");
    assert_eq!(
        config.http.shutdown_timeout.as_duration(),
        Duration::from_secs(10)
    );
    assert_eq!(config.auth.key.expose_secret(), TEST_AUTH_KEY);
    assert_eq!(
        config.auth.authentication_timeout.as_duration(),
        Duration::from_millis(DEFAULT_AUTHENTICATION_TIMEOUT_MS)
    );
    assert_eq!(
        config.auth.max_pre_auth_websocket_sessions,
        DEFAULT_MAX_PRE_AUTH_WEBSOCKET_SESSIONS
    );
    assert_eq!(
        config.auth.max_pre_auth_websocket_sessions_per_origin,
        DEFAULT_MAX_PRE_AUTH_WEBSOCKET_SESSIONS_PER_ORIGIN
    );
    assert_eq!(config.user.room_size, 100);
    assert_eq!(config.user.timeout.as_duration(), Duration::from_secs(10));
    assert_eq!(
        config.user.ping_interval.as_duration(),
        Duration::from_mins(1)
    );
    assert_eq!(
        config.user.outbound_queue_capacity,
        DEFAULT_USER_OUTBOUND_QUEUE_CAPACITY
    );
    assert_eq!(
        config.user.outbound_queue_byte_capacity,
        DEFAULT_USER_OUTBOUND_QUEUE_BYTE_CAPACITY
    );
    assert_eq!(config.user.room_reservation_ttl, Duration::from_mins(1));
    assert_eq!(config.user.departure_grace, Duration::from_mins(1));
    assert!(!config.http.trust_proxy_headers);
    assert_eq!(config.features, RuntimeFeatureFlags::default());
    assert_eq!(config.codecs.flags, MediaCodecFlags::default());
    assert_eq!(config.codecs.preferences, CodecPreferences::default());
    assert!(config.diagnostics.auth_token.is_none());
    assert_eq!(config.telemetry, TelemetryConfig::default());
    assert_eq!(config.transport.announced_ip.to_string(), "127.0.0.1");
    Ok(())
}

#[test]
fn config_accepts_explicit_http_auth_and_user_settings() -> anyhow::Result<()> {
    let config = config_from(&[
        ("OSFU_RUNTIME_THREAD_COUNT", "8"),
        ("OSFU_RTC_MEDIA_WORKER_COUNT", "12"),
        ("OSFU_HTTP_INTERFACE", "127.0.0.1:9000"),
        ("OSFU_PROXY", "true"),
        ("OSFU_TRUSTED_PROXIES", "127.0.0.1/32, ::1/128"),
        ("OSFU_SHUTDOWN_TIMEOUT_MS", "2500"),
        ("OSFU_AUTHENTICATION_TIMEOUT_MS", "1500"),
        ("OSFU_MAX_PRE_AUTH_WEBSOCKET_SESSIONS", "12"),
        ("OSFU_MAX_PRE_AUTH_WEBSOCKET_SESSIONS_PER_ORIGIN", "3"),
        ("OSFU_ROOM_SIZE", "4"),
        ("OSFU_USER_TIMEOUT_MS", "5000"),
        ("OSFU_PING_INTERVAL_MS", "1000"),
        ("OSFU_USER_OUTBOUND_QUEUE_CAPACITY", "16"),
        ("OSFU_USER_OUTBOUND_QUEUE_BYTE_CAPACITY", "8192"),
        ("OSFU_ROOM_RESERVATION_TTL", "120"),
        ("OSFU_ROOM_DEPARTURE_GRACE", "0"),
    ])?;
    assert_eq!(config.runtime_thread_count, 8);
    assert_eq!(config.transport.rtc_media_worker_count, 12);
    assert_eq!(config.http.bind_address.to_string(), "127.0.0.1:9000");
    assert_eq!(
        config.http.shutdown_timeout.as_duration(),
        Duration::from_millis(2500)
    );
    assert!(config.http.trust_proxy_headers);
    assert_eq!(
        config.auth.authentication_timeout.as_duration(),
        Duration::from_millis(1500)
    );
    assert_eq!(config.auth.max_pre_auth_websocket_sessions, 12);
    assert_eq!(config.auth.max_pre_auth_websocket_sessions_per_origin, 3);
    assert_eq!(config.user.room_size, 4);
    assert_eq!(config.user.timeout.as_duration(), Duration::from_secs(5));
    assert_eq!(
        config.user.ping_interval.as_duration(),
        Duration::from_secs(1)
    );
    assert_eq!(config.user.outbound_queue_capacity, 16);
    assert_eq!(config.user.outbound_queue_byte_capacity, 8192);
    assert_eq!(config.user.room_reservation_ttl, Duration::from_mins(2));
    // zero is a supported setting: it restores immediate empty-room removal
    assert_eq!(config.user.departure_grace, Duration::ZERO);
    Ok(())
}

#[test]
fn config_rejects_invalid_room_lifecycle_durations() {
    for key in ["OSFU_ROOM_RESERVATION_TTL", "OSFU_ROOM_DEPARTURE_GRACE"] {
        let error = config_error_from(&[(key, "1m")]);
        assert_eq!(
            error.as_deref(),
            Some(format!("{key} must be a valid duration in seconds").as_str()),
            "{key}"
        );
    }
}

#[test]
fn config_rejects_room_lifecycle_durations_above_the_maximum() {
    for key in ["OSFU_ROOM_RESERVATION_TTL", "OSFU_ROOM_DEPARTURE_GRACE"] {
        // the second value would overflow the deadline computed from `Instant::now()`
        for raw in ["86401", "10000000000000000000"] {
            let error = config_error_from(&[(key, raw)]);
            assert_eq!(
                error.as_deref(),
                Some(format!("{key} must not exceed 86400 seconds").as_str()),
                "{key}={raw}"
            );
        }
    }
}

#[test]
fn config_rejects_invalid_proxy_flag() {
    let error = config_error_from(&[("OSFU_PROXY", "maybe")]);

    assert_eq!(
        error.as_deref(),
        Some("OSFU_PROXY must be either `true` or `false`")
    );
}

#[test]
fn config_rejects_zero_runtime_limits() {
    let cases = [
        "OSFU_RUNTIME_THREAD_COUNT",
        "OSFU_ROOM_SIZE",
        "OSFU_MAX_PRE_AUTH_WEBSOCKET_SESSIONS",
        "OSFU_MAX_PRE_AUTH_WEBSOCKET_SESSIONS_PER_ORIGIN",
        "OSFU_USER_OUTBOUND_QUEUE_CAPACITY",
        "OSFU_USER_OUTBOUND_QUEUE_BYTE_CAPACITY",
    ];

    for key in cases {
        let error = config_error_from(&[(key, "0")]);
        assert_eq!(
            error.as_deref(),
            Some(format!("{key} must be greater than zero").as_str()),
            "{key}"
        );
    }
}

#[test]
fn proxy_mode_requires_an_explicit_trusted_proxy_network() -> anyhow::Result<()> {
    assert!(config_error_from(&[("OSFU_PROXY", "true")]).is_some());
    for value in [
        "",
        " ",
        "127.0.0.1",
        "127.0.0.1/33",
        "127.0.0.1/32,",
        "localhost/32",
    ] {
        assert!(
            config_error_from(&[("OSFU_PROXY", "true"), ("OSFU_TRUSTED_PROXIES", value)]).is_some(),
            "{value}"
        );
    }
    let config = config_from(&[
        ("OSFU_PROXY", "true"),
        ("OSFU_TRUSTED_PROXIES", "127.0.0.1/32, ::1/128"),
    ])?;
    assert_eq!(config.http.trusted_proxies.len(), 2);
    assert_eq!(
        config.auth.authentication_timeout.as_duration(),
        Duration::from_secs(10)
    );
    Ok(())
}

#[test]
fn config_rejects_deadlines_outside_one_day() {
    // Huge millisecond values previously reached unchecked runtime deadline arithmetic.
    for key in [
        "OSFU_USER_TIMEOUT_MS",
        "OSFU_PING_INTERVAL_MS",
        "OSFU_AUTHENTICATION_TIMEOUT_MS",
        "OSFU_SHUTDOWN_TIMEOUT_MS",
    ] {
        for raw in ["0", "86400001", "18446744073709551615"] {
            assert_eq!(
                config_error_from(&[(key, raw)]),
                Some(format!("{key} must be between 1 and 86400000 milliseconds")),
                "{key}={raw}"
            );
        }
    }
}

#[test]
fn config_accepts_deadline_boundaries() -> anyhow::Result<()> {
    for milliseconds in [1, 86_400_000] {
        let raw = milliseconds.to_string();
        let config = config_from(&[
            ("OSFU_USER_TIMEOUT_MS", &raw),
            ("OSFU_PING_INTERVAL_MS", &raw),
            ("OSFU_AUTHENTICATION_TIMEOUT_MS", &raw),
            ("OSFU_SHUTDOWN_TIMEOUT_MS", &raw),
            ("OSFU_ROOM_RESERVATION_TTL", "0"),
            ("OSFU_ROOM_DEPARTURE_GRACE", "0"),
        ])?;
        let expected = Duration::from_millis(milliseconds);
        assert_eq!(config.user.timeout.as_duration(), expected);
        assert_eq!(config.user.ping_interval.as_duration(), expected);
        assert_eq!(config.auth.authentication_timeout.as_duration(), expected);
        assert_eq!(config.http.shutdown_timeout.as_duration(), expected);
        assert_eq!(config.user.room_reservation_ttl, Duration::ZERO);
        assert_eq!(config.user.departure_grace, Duration::ZERO);
    }
    Ok(())
}

#[test]
fn http_listener_limits_are_bounded() -> anyhow::Result<()> {
    let defaults = config_from(&[])?;
    assert_eq!(defaults.http.max_http_connections, 4096);
    assert_eq!(defaults.http.header_read_timeout, Duration::from_secs(10));
    for timeout in ["1", "86400"] {
        assert!(config_from(&[("OSFU_HEADER_READ_TIMEOUT", timeout)]).is_ok());
    }
    for timeout in ["0", "86401", "18446744073709551615"] {
        assert_eq!(
            config_error_from(&[("OSFU_HEADER_READ_TIMEOUT", timeout)]).as_deref(),
            Some("OSFU_HEADER_READ_TIMEOUT must be between 1 and 86400 seconds")
        );
    }
    for limit in ["0".to_owned(), usize::MAX.to_string()] {
        assert!(
            config_error_from(&[("OSFU_MAX_HTTP_CONNECTIONS", &limit)])
                .is_some_and(|error| error.starts_with("OSFU_MAX_HTTP_CONNECTIONS must be between"))
        );
    }
    let explicit = config_from(&[
        ("OSFU_MAX_HTTP_CONNECTIONS", "123"),
        ("OSFU_HEADER_READ_TIMEOUT", "7"),
    ])?;
    assert_eq!(explicit.http.max_http_connections, 123);
    assert_eq!(explicit.http.header_read_timeout, Duration::from_secs(7));
    let mut http = defaults.http;
    http.max_http_connections = 0;
    assert!(http.validate().is_err());
    http.max_http_connections = 1;
    http.header_read_timeout = Duration::MAX;
    assert!(http.validate().is_err());
    Ok(())
}

#[test]
fn config_bounds_media_quality_interval() -> anyhow::Result<()> {
    let key = "OSFU_TELEMETRY_MEDIA_QUALITY_INTERVAL_MS";
    for milliseconds in [0, 1, 86_400_000] {
        let config = config_from(&[(key, &milliseconds.to_string())])?;
        assert_eq!(
            config.telemetry.media_quality_interval,
            (milliseconds > 0).then(|| Duration::from_millis(milliseconds))
        );
    }
    for raw in ["86400001", "18446744073709551615"] {
        assert_eq!(
            config_error_from(&[(key, raw)]),
            Some(format!("{key} must not exceed 86400000 milliseconds"))
        );
    }
    Ok(())
}
