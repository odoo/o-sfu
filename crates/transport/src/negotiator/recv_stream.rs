use str0m::{
    bwe::Bitrate as Str0mBitrate,
    change::DirectApi,
    media::{Mid, Rid},
    rtp::Ssrc,
};
use tracing::debug;

use crate::Bitrate;

#[derive(Clone, Copy)]
pub(super) struct RecvStreamRepair {
    pub ssrc: Option<Ssrc>,
    pub nack_enabled: bool,
}

/// Reconciles one receive binding and reapplies its inbound REMB cap.
///
/// Uses `ssrc` to declare a missing `(mid, rid)` binding. An existing binding
/// preserves str0m's primary SSRC, recreating `StreamRx` only when the repair
/// SSRC changes because [`DirectApi`] cannot update RTX identity in place.
/// Every retained or recreated binding receives `max_bitrate_in` in the same
/// pass, while Generic NACK follows the negotiated repair mapping rather than
/// repair SSRC discovery because the first NACK can discover dynamic RTX.
pub(super) fn apply_recv_stream(
    api: &mut DirectApi<'_>,
    mid: Mid,
    rid: Option<Rid>,
    ssrc: Ssrc,
    repair: RecvStreamRepair,
    max_bitrate_in: Bitrate,
) {
    let repair_ssrc = repair.ssrc;
    let next_ssrc = if let Some(stream_rx) = api.stream_rx_by_mid(mid, rid) {
        let existing_ssrc = stream_rx.ssrc();
        let existing_repair_ssrc = stream_rx.rtx();
        if existing_repair_ssrc == repair_ssrc {
            stream_rx.suppress_nack(!repair.nack_enabled);
            stream_rx.request_remb(Str0mBitrate::bps(max_bitrate_in.as_bps()));
            return;
        }
        api.remove_stream_rx(existing_ssrc);
        debug!(
            ?mid,
            rid = ?rid,
            ssrc = ?existing_ssrc,
            previous_repair_ssrc = ?existing_repair_ssrc,
            next_repair_ssrc = ?repair_ssrc,
            "recreated recv stream to update repair identity while applying answer"
        );
        existing_ssrc
    } else {
        ssrc
    };
    let stream_rx = api.expect_stream_rx(next_ssrc, repair_ssrc, mid, rid);
    stream_rx.suppress_nack(!repair.nack_enabled);
    stream_rx.request_remb(Str0mBitrate::bps(max_bitrate_in.as_bps()));
}

#[cfg(test)]
#[path = "TESTS/recv_stream.rs"]
mod tests;
