#[cfg(test)]
use std::future::Future;
use std::{sync::Arc, time::Duration};

use o_sfu_router::test_support::rtp_samples::sample_client_rtp_capabilities;
use o_sfu_telemetry::metrics::RuntimeMetrics;
use o_sfu_transport::MediaTransport;
use tokio::task;

use super::{
    super::{RoomAdmissionPolicy, RoomRuntimePolicy},
    RoomManager,
};
#[cfg(test)]
use crate::engine::room::{Room, directory::RoomLifecycle};
use crate::{RoomMediaLimits, RuntimeFeatureFlags, VideoAdaptationTuning};

const DEFAULT_TEST_MAX_SESSIONS: usize = 100;
const DEFAULT_TEST_RESERVATION_TTL: Duration = Duration::from_mins(1);
const DEFAULT_TEST_DEPARTURE_GRACE: Duration = Duration::from_mins(1);

impl RoomManager {
    #[cfg(test)]
    pub(in crate::engine::room) async fn with_current_room<T, F, Fut>(
        &self,
        room_id: &str,
        action: F,
    ) -> Option<T>
    where
        F: FnOnce(Arc<Room>) -> Fut,
        Fut: Future<Output = T>,
    {
        self.run_current_room_mutation(room_id, action, None).await
    }

    #[cfg(test)]
    pub(in crate::engine::room) async fn room_lifecycle_for_test(
        &self,
        room_id: &str,
    ) -> Option<RoomLifecycle> {
        self.entry(room_id).await.map(|entry| entry.lifecycle)
    }

    #[must_use]
    pub fn for_test(media_transport: MediaTransport) -> Self {
        Self::for_test_with_runtime_policy(
            media_transport,
            test_runtime_policy(RoomAdmissionPolicy::new(DEFAULT_TEST_MAX_SESSIONS)),
        )
    }

    #[must_use]
    pub fn for_test_with_admission_policy(
        media_transport: MediaTransport,
        admission_policy: RoomAdmissionPolicy,
    ) -> Self {
        Self::for_test_with_runtime_policy(media_transport, test_runtime_policy(admission_policy))
    }

    #[must_use]
    pub fn for_test_with_media_limits(
        media_transport: MediaTransport,
        media_limits: RoomMediaLimits,
    ) -> Self {
        Self::for_test_with_runtime_policy(
            media_transport,
            test_runtime_policy(RoomAdmissionPolicy::new(DEFAULT_TEST_MAX_SESSIONS))
                .with_media_limits(media_limits),
        )
    }

    #[must_use]
    pub fn for_test_with_video_adaptation_tuning(
        media_transport: MediaTransport,
        tuning: VideoAdaptationTuning,
    ) -> Self {
        Self::for_test_with_runtime_policy(
            media_transport,
            test_runtime_policy(RoomAdmissionPolicy::new(DEFAULT_TEST_MAX_SESSIONS))
                .with_video_adaptation_tuning(tuning),
        )
    }

    #[must_use]
    pub fn for_test_with_runtime_policy(
        media_transport: MediaTransport,
        runtime_policy: RoomRuntimePolicy,
    ) -> Self {
        Self::for_test_with_runtime_policy_and_reservation_ttl(
            media_transport,
            runtime_policy,
            DEFAULT_TEST_RESERVATION_TTL,
        )
    }

    /// builds a manager whose new rooms expire after `reservation_ttl`
    ///
    /// [`Duration::ZERO`] publishes rooms that are already past their deadline,
    /// which lets reservation tests exercise expiry without touching a clock
    #[must_use]
    pub fn for_test_with_reservation_ttl(
        media_transport: MediaTransport,
        reservation_ttl: Duration,
    ) -> Self {
        Self::for_test_with_runtime_policy_and_reservation_ttl(
            media_transport,
            test_runtime_policy(RoomAdmissionPolicy::new(DEFAULT_TEST_MAX_SESSIONS)),
            reservation_ttl,
        )
    }

    #[must_use]
    pub fn for_test_with_runtime_policy_and_reservation_ttl(
        media_transport: MediaTransport,
        runtime_policy: RoomRuntimePolicy,
        reservation_ttl: Duration,
    ) -> Self {
        Self::new(
            runtime_policy,
            Arc::new(RuntimeMetrics::default()),
            media_transport,
            reservation_ttl,
            DEFAULT_TEST_DEPARTURE_GRACE,
        )
    }

    /// builds a manager whose emptied rooms wait `departure_grace` for a rejoin
    ///
    /// [`Duration::ZERO`] restores removal by the departure that empties the
    /// room, which lets tests exercise that path without touching a clock
    #[must_use]
    pub fn for_test_with_departure_grace(
        media_transport: MediaTransport,
        departure_grace: Duration,
    ) -> Self {
        Self::new(
            test_runtime_policy(RoomAdmissionPolicy::new(DEFAULT_TEST_MAX_SESSIONS)),
            Arc::new(RuntimeMetrics::default()),
            media_transport,
            DEFAULT_TEST_RESERVATION_TTL,
            departure_grace,
        )
    }

    pub async fn expire_room_reservation_now_for_test(&self, room_id: &str) -> bool {
        let Some(entry) = self.entry(room_id).await else {
            return false;
        };
        entry.lifecycle.expire_reservation_now_for_test();
        true
    }

    pub async fn has_room_reservation_deadline_for_test(&self, room_id: &str) -> bool {
        self.entry(room_id)
            .await
            .is_some_and(|entry| entry.lifecycle.has_reservation_deadline_for_test())
    }

    pub async fn has_room_departure_grace_for_test(&self, room_id: &str) -> bool {
        self.entry(room_id)
            .await
            .is_some_and(|entry| entry.lifecycle.has_departure_grace_for_test())
    }

    pub async fn expire_room_departure_grace_now_for_test(&self, room_id: &str) -> bool {
        let Some(entry) = self.entry(room_id).await else {
            return false;
        };
        entry.lifecycle.expire_departure_grace_now_for_test()
    }

    /// Waits until `count` accepted mutations, such as joins, hold leases on
    /// the current room `room_id`.
    pub async fn wait_for_room_mutations_for_test(&self, room_id: &str, count: usize) {
        while self
            .entry(room_id)
            .await
            .is_none_or(|entry| entry.lifecycle.active_mutations_for_test() < count)
        {
            task::yield_now().await;
        }
    }
}

fn test_runtime_policy(admission_policy: RoomAdmissionPolicy) -> RoomRuntimePolicy {
    RoomRuntimePolicy::new(
        admission_policy,
        RuntimeFeatureFlags::default(),
        sample_client_rtp_capabilities(),
    )
}
