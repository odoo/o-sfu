use std::num::{NonZeroU64, NonZeroUsize};

/// Same-room router cap and packet-loop health threshold.
///
/// Initial join picks first healthy worker in cyclic order starting from
/// instance-id-selected worker, else least-delayed running worker. Later joins
/// pick first match, where hosting workers already run same-room routers:
///
/// 1. least-delayed healthy hosting worker
/// 2. new router on healthy non-hosting worker
/// 3. least-delayed running hosting worker
/// 4. new router on running non-hosting worker
///
/// If no worker is running, admission returns
/// [`RoomManagerJoinError::NoUsableWorker`](crate::server::room::RoomManagerJoinError::NoUsableWorker).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RoomWorkerPolicy {
    /// Maximum same-room routers on running workers.
    /// Same-room routers use distinct workers, which means worker total also
    /// bounds router total. Routers on failed workers are excluded from this
    /// maximum, so under [`Self::strict_single_router`] failure of all hosting
    /// workers still allows one new router on running workers.
    max_local_routers: usize,
    /// Packet-loop delay from which running workers are unhealthy.
    /// Running workers without delay samples are also unhealthy.
    packet_loop_delay_threshold_ms: u64,
}

impl RoomWorkerPolicy {
    pub const DEFAULT_PACKET_LOOP_DELAY_THRESHOLD_MS: u64 = 20;

    #[must_use]
    pub const fn strict_single_router() -> Self {
        Self {
            max_local_routers: 1,
            packet_loop_delay_threshold_ms: Self::DEFAULT_PACKET_LOOP_DELAY_THRESHOLD_MS,
        }
    }

    #[must_use]
    pub const fn new(
        max_local_routers: NonZeroUsize,
        packet_loop_delay_threshold_ms: NonZeroU64,
    ) -> Self {
        Self {
            max_local_routers: max_local_routers.get(),
            packet_loop_delay_threshold_ms: packet_loop_delay_threshold_ms.get(),
        }
    }

    #[must_use]
    pub const fn max_local_routers(self) -> usize {
        self.max_local_routers
    }

    #[must_use]
    pub const fn packet_loop_delay_threshold_ms(self) -> u64 {
        self.packet_loop_delay_threshold_ms
    }
}

impl Default for RoomWorkerPolicy {
    fn default() -> Self {
        Self::strict_single_router()
    }
}
