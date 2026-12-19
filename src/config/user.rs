use std::time::Duration;

use anyhow::{Result, ensure};

use super::{
    DeadlineDuration, UserConfig,
    env::{Env, positive},
};
use crate::core::server::room::{
    DEFAULT_USER_OUTBOUND_QUEUE_BYTE_CAPACITY, DEFAULT_USER_OUTBOUND_QUEUE_CAPACITY,
};

/// Upper bound for duration settings. Past a day, a deadline derived from
/// `Instant::now()` stops being operationally meaningful, and a value this
/// large is far likelier a unit mistake than intent.
const MAX_DURATION_SECS: u64 = 24 * 60 * 60;

impl UserConfig {
    pub(super) fn from_env(env: &Env<'_>) -> Result<Self> {
        Ok(Self {
            room_size: env.var("OSFU_ROOM_SIZE").check(positive).default(100)?,
            timeout: env
                .var("OSFU_USER_TIMEOUT_MS")
                .default(DeadlineDuration::from_millis(10_000)?)?,
            ping_interval: env
                .var("OSFU_PING_INTERVAL_MS")
                .default(DeadlineDuration::from_millis(60_000)?)?,
            outbound_queue_capacity: env
                .var("OSFU_USER_OUTBOUND_QUEUE_CAPACITY")
                .check(positive)
                .default(DEFAULT_USER_OUTBOUND_QUEUE_CAPACITY)?,
            outbound_queue_byte_capacity: env
                .var("OSFU_USER_OUTBOUND_QUEUE_BYTE_CAPACITY")
                .check(positive)
                .default(DEFAULT_USER_OUTBOUND_QUEUE_BYTE_CAPACITY)?,
            room_reservation_ttl: env
                .var("OSFU_ROOM_RESERVATION_TTL")
                .check(bounded_duration)
                .default(Duration::from_mins(1))?,
            departure_grace: env
                .var("OSFU_ROOM_DEPARTURE_GRACE")
                .check(bounded_duration)
                .default(Duration::from_mins(1))?,
        })
    }
}

fn bounded_duration(key: &'static str, value: Duration) -> Result<Duration> {
    ensure!(
        value.as_secs() <= MAX_DURATION_SECS,
        "{key} must not exceed {MAX_DURATION_SECS} seconds"
    );
    Ok(value)
}
