//! receiver-side bandwidth-estimation target updates.
//!
//! Room policy owns the receiver send demand (eventual admitted video plus the
//! audio delivered to that receiver). The RTC worker only applies that demand to
//! the session-local str0m BWE controller after capping it to the configured
//! outgoing ceiling.

use str0m::bwe::Bitrate as Str0mBitrate;

use super::super::state::slots::SessionStore;
use crate::{Bitrate, ReceiverBweTargetUpdate, TransportAdapterError, TransportResult};

/// Room demand is a probing goal, with no next-layer rate to sustain.
/// Zero leaves padding at str0m's automatic target, capped by its estimate.
const SUSTAINED_SEND_MINIMUM: Str0mBitrate = Str0mBitrate::ZERO;

pub(super) fn apply_receiver_bwe_target(
    sessions: &mut SessionStore,
    max_bitrate_out: Bitrate,
    update: &ReceiverBweTargetUpdate,
) -> TransportResult<()> {
    let target = update.target().min(max_bitrate_out);
    let Some(session_state) = sessions.get_mut(update.session_key()) else {
        return Err(TransportAdapterError::InvalidInput);
    };
    let previous = session_state.receiver_bwe_target.replace(target);
    if writes_bwe_target(previous, target) {
        session_state
            .rtc
            .bwe()
            .set_bitrate(SUSTAINED_SEND_MINIMUM, Str0mBitrate::bps(target.as_bps()));
    }
    Ok(())
}

/// Checks whether `target` requires str0m BWE update after `previous` target.
///
/// Missing `previous` counts as zero target. Initial zero target carries no
/// send demand, keeping configured str0m BWE seed instead of zero desired rate.
fn writes_bwe_target(previous: Option<Bitrate>, target: Bitrate) -> bool {
    previous.unwrap_or(Bitrate::zero()) != target
}

#[cfg(test)]
#[path = "TESTS/bwe.rs"]
mod tests;
