use std::{fmt, net::SocketAddr, time::Duration};

use secrecy::SecretString;

use crate::Bitrate;

/// RTC packet-loop UDP I/O backend.
///
/// [`TokioBatch`](Self::TokioBatch) and [`IoUring`](Self::IoUring) are available
/// only on Linux. Selecting either on another target makes transport
/// construction return
/// [`MediaTransportBuildError::UnsupportedUdpIoBackend`].
///
/// [`MediaTransportBuildError::UnsupportedUdpIoBackend`]:
///     crate::MediaTransportBuildError::UnsupportedUdpIoBackend
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RtcUdpIoBackend {
    #[default]
    Tokio,
    /// Tokio UDP receives with `sendmmsg` batches for outgoing datagrams.
    TokioBatch,
    IoUring,
}

impl RtcUdpIoBackend {
    #[must_use]
    pub const fn wire_name(self) -> &'static str {
        match self {
            Self::Tokio => "tokio",
            Self::TokioBatch => "tokio_batch",
            Self::IoUring => "io_uring",
        }
    }
}

impl fmt::Display for RtcUdpIoBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.wire_name())
    }
}

/// Invalid RTC port range bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RtcPortRangeError {
    #[error("RTC port range minimum must be greater than zero")]
    MinZero,
    #[error("RTC port range maximum must be greater than or equal to the minimum")]
    MinAboveMax,
}

/// RTC TCP listener shared by all workers. Sessions also get passive TCP
/// candidate at `announced_addr`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RtcTcpConfig {
    /// Listener bind address.
    pub bind_addr: SocketAddr,
    /// Client-routable address advertised in TCP candidates. Misconfigured
    /// value makes TCP sessions unreachable even when `bind_addr` accepts.
    pub announced_addr: SocketAddr,
    /// Maximum concurrent TCP connections. Listener closes excess connections
    /// on accept.
    pub max_conn: usize,
    /// Deadlines the listener applies to each accepted connection.
    pub deadlines: RtcTcpDeadlines,
}

/// Deadlines after which the RTC TCP acceptor closes a stream.
///
/// `resolve_ufrag` and `auth` both run from the accept. Keep `resolve_ufrag`
/// shorter, or which of the two closes a peer that never sent a ufrag is a race.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RtcTcpDeadlines {
    /// Wait for a STUN binding request naming a known ICE ufrag.
    pub resolve_ufrag: Duration,
    /// Wait for the first frame the worker sends back, which answers a binding
    /// request signed with the session's ICE password.
    pub auth: Duration,
    /// Longest silence between two reads from the peer.
    pub stall_peer: Duration,
}

impl Default for RtcTcpDeadlines {
    fn default() -> Self {
        Self {
            resolve_ufrag: Duration::from_millis(2500),
            auth: Duration::from_secs(15),
            // An ICE-lite server only answers consent freshness checks. RFC 7675
            // has peers send them every 4 to 6 seconds and expires consent after
            // 30 seconds. 35 seconds avoids false positives.
            stall_peer: Duration::from_secs(35),
        }
    }
}

/// TURN listener shared by all workers, for clients that can only reach the SFU
/// through TCP or TLS. The caller gives clients its URL and credential in
/// their `iceServers`.
#[derive(Debug, Clone)]
pub struct RtcTurnConfig {
    /// Listener bind address.
    pub bind_addr: SocketAddr,
    /// Maximum concurrent TURN connections. Listener closes excess connections
    /// on accept.
    pub max_conn: usize,
    /// Long term credential (RFC 8489 section 9.2) clients must prove they know.
    pub username: String,
    pub password: SecretString,
    /// Deadlines the listener applies to each accepted connection.
    pub deadlines: RtcTurnDeadlines,
}

/// Deadlines after which the TURN listener closes a connection. Allocations also expire on
/// their own unless the client refreshes them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RtcTurnDeadlines {
    /// Wait for an authenticated Allocate request, from the accept.
    pub allocate: Duration,
    /// Wait for a relayed STUN binding request naming a known ICE ufrag, from the
    /// allocation. Browsers allocate while gathering candidates, before their first check.
    pub resolve_ufrag: Duration,
    /// Longest time one write may wait for the client to read.
    pub stalled_write: Duration,
}

impl Default for RtcTurnDeadlines {
    fn default() -> Self {
        Self {
            allocate: Duration::from_secs(15),
            resolve_ufrag: Duration::from_secs(30),
            stalled_write: Duration::from_secs(35),
        }
    }
}

/// Inclusive UDP port range assigned across RTC workers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RtcPortRange {
    min: u16,
    max: u16,
}

impl RtcPortRange {
    /// Builds a port range from its inclusive bounds.
    ///
    /// # Errors
    ///
    /// Returns [`RtcPortRangeError::MinZero`] when `min` is zero, or
    /// [`RtcPortRangeError::MinAboveMax`] when `max` is lower than `min`.
    pub const fn try_new(min: u16, max: u16) -> Result<Self, RtcPortRangeError> {
        if min == 0 {
            return Err(RtcPortRangeError::MinZero);
        }
        if max < min {
            return Err(RtcPortRangeError::MinAboveMax);
        }
        Ok(Self { min, max })
    }

    #[must_use]
    pub const fn min(self) -> u16 {
        self.min
    }

    #[must_use]
    pub const fn max(self) -> u16 {
        self.max
    }

    /// Returns the number of ports in the range.
    #[must_use]
    pub const fn port_count(self) -> u16 {
        self.max - self.min + 1
    }

    pub fn ports(self) -> impl Iterator<Item = u16> {
        self.min..=self.max
    }

    /// Splits the range into contiguous worker ranges.
    ///
    /// Earlier workers receive one extra port when the range does not divide
    /// evenly. Returns `None` for zero workers or more workers than ports.
    #[must_use]
    pub fn split_for_workers(self, worker_count: usize) -> Option<Vec<Self>> {
        if worker_count == 0 || worker_count > usize::from(self.port_count()) {
            return None;
        }
        let total_ports = usize::from(self.port_count());
        let base_ports_per_worker = total_ports / worker_count;
        let extra_ports = total_ports % worker_count;
        let mut next_min = u32::from(self.min);
        let mut ranges = Vec::with_capacity(worker_count);
        for worker_idx in 0..worker_count {
            let worker_port_count = base_ports_per_worker + usize::from(worker_idx < extra_ports);
            let worker_port_count = u32::try_from(worker_port_count).ok()?;
            let max_inclusive = next_min + worker_port_count - 1;
            ranges.push(
                Self::try_new(
                    u16::try_from(next_min).ok()?,
                    u16::try_from(max_inclusive).ok()?,
                )
                .ok()?,
            );
            next_min = max_inclusive + 1;
        }
        Some(ranges)
    }
}

/// Per-session bandwidth policy applied by RTC workers.
///
/// `max_bitrate_in` sets REMB requests on producer receive streams.
/// `max_bitrate_out` seeds str0m send-side BWE and caps room-selected desired
/// bitrate updates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionBitrateLimits {
    max_bitrate_in: Bitrate,
    max_bitrate_out: Bitrate,
}

impl SessionBitrateLimits {
    #[must_use]
    pub const fn new(max_bitrate_in: Bitrate, max_bitrate_out: Bitrate) -> Self {
        Self {
            max_bitrate_in,
            max_bitrate_out,
        }
    }

    #[must_use]
    pub const fn max_bitrate_in(self) -> Bitrate {
        self.max_bitrate_in
    }

    #[must_use]
    pub const fn max_bitrate_out(self) -> Bitrate {
        self.max_bitrate_out
    }
}

/// Bitrate limit used by generated VP8 and H.264 simulcast upload profiles.
///
/// The high RID uses `max_video_bitrate`. The low RID uses the lower of
/// `max_video_bitrate` and 150 kbps. The middle RID uses one fifth of
/// `max_video_bitrate`, raised to the low RID's limit when necessary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VideoBitrateLimits {
    max_video_bitrate: Bitrate,
}

impl VideoBitrateLimits {
    pub const DEFAULT_MAX_VIDEO_BITRATE: Bitrate = Bitrate::from_mbps(4);

    #[must_use]
    pub const fn new(max_video_bitrate: Bitrate) -> Self {
        Self { max_video_bitrate }
    }

    #[must_use]
    pub const fn max_video_bitrate(self) -> Bitrate {
        self.max_video_bitrate
    }
}

impl Default for VideoBitrateLimits {
    fn default() -> Self {
        Self::new(Self::DEFAULT_MAX_VIDEO_BITRATE)
    }
}

#[cfg(test)]
#[path = "TESTS/rtc.rs"]
mod tests;
