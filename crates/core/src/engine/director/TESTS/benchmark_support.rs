use std::time::Instant;

use o_sfu_transport::{ActiveSpeakerSource, ReceiverBandwidthSnapshot};

use super::SourcePolicyTurn;
use crate::engine::room::Room;

/// Runs policy with injected bandwidth and optional prebuilt speaker observations.
pub async fn run_source_policy_turn_for_benchmark(
    room: &Room,
    bandwidth: &ReceiverBandwidthSnapshot,
    active_speakers: Option<&[ActiveSpeakerSource]>,
    now: Instant,
) -> bool {
    let guard = room.lock_source_policy().await;
    SourcePolicyTurn::packet_selection()
        .execute_observed(&guard, active_speakers, Some(bandwidth), now)
        .await
}
