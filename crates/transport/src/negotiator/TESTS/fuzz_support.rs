use o_sfu_router::rtp::MediaCapabilities;
use str0m::change::SdpAnswer;

use super::{capabilities, retransmission};

#[must_use]
pub fn client_rtp_capabilities_from_answer(answer_sdp: &str) -> Option<MediaCapabilities> {
    retransmission::validate_answer_sdp(answer_sdp).ok()?;
    let answer = SdpAnswer::from_sdp_string(answer_sdp).ok()?;
    capabilities::client_rtp_capabilities_from_sdp_answer(&answer).unwrap_or_default()
}
