//! SDP projections and direct str0m media declarations for one session.

use o_sfu_router::rtp::MediaStream as RouterRtpParameters;
use str0m::{
    Rtc,
    bwe::Bitrate as Str0mBitrate,
    change::DirectApi,
    media::{MediaKind, Mid},
    rtp::Ssrc,
};
use tracing::debug;

use super::{PendingRecvStream, RtpProfile, retransmission, simulcast, to_protocol_media_kind};
use crate::{Bitrate, SessionUploadSlot, VideoBitrateLimits};

/// Declares recv-only media and receive streams directly in str0m before the
/// first answer has been applied.
pub(super) fn declare_direct_recv_media(
    rtc: &mut Rtc,
    media_kind: MediaKind,
    rtp_parameters: &RouterRtpParameters,
    max_bitrate_in: Bitrate,
) -> Mid {
    let (mid, mut api) = declare_direct_media(rtc, media_kind, rtp_parameters);
    for stream in recv_encoding_identities(rtp_parameters) {
        let stream_rx = api.expect_stream_rx(stream.ssrc, stream.repair_ssrc, mid, stream.rid);
        stream_rx.suppress_nack(stream.repair_ssrc.is_none());
        stream_rx.request_remb(Str0mBitrate::bps(max_bitrate_in.as_bps()));
    }
    mid
}

/// Declares one RID-less downstream stream directly in str0m before the first
/// answer has been applied.
///
/// Simulcast selection remains in `packet_gate`. Every selected producer RID is
/// rewritten onto this one browser-visible RTP identity.
pub(super) fn declare_direct_send_media(
    rtc: &mut Rtc,
    media_kind: MediaKind,
    consumer_rtp_parameters: &RouterRtpParameters,
) -> Mid {
    let (mid, mut api) = declare_direct_media(rtc, media_kind, consumer_rtp_parameters);
    let (ssrc, repair_ssrc) = declare_send_stream(
        &mut api,
        mid,
        retransmission::repair_enabled(consumer_rtp_parameters),
    );
    debug!(
        ?mid,
        ?media_kind,
        ?ssrc,
        ?repair_ssrc,
        downstream_rid_policy = "single_ridless_stream",
        "declared browser consumer RTP stream"
    );
    mid
}

fn declare_direct_media<'a>(
    rtc: &'a mut Rtc,
    media_kind: MediaKind,
    rtp_parameters: &RouterRtpParameters,
) -> (Mid, DirectApi<'a>) {
    let mid = rtp_parameters.mid().map(Into::into).unwrap_or_default();
    let has_media = rtc.media(mid).is_some();
    let mut api = rtc.direct_api();
    if !has_media {
        api.declare_media(mid, media_kind);
    }
    (mid, api)
}

/// Declares the RID-less transmit stream of the send section `mid`, with an
/// RTX stream when `repair`.
pub(super) fn declare_send_stream(
    api: &mut DirectApi<'_>,
    mid: Mid,
    repair: bool,
) -> (Ssrc, Option<Ssrc>) {
    let ssrc = api.new_ssrc();
    // SSRC-multiplexed RTX uses a different SSRC from the primary stream.
    // https://www.rfc-editor.org/rfc/rfc4588.html#section-4
    let repair_ssrc = repair.then(|| {
        loop {
            let repair_ssrc = api.new_ssrc();
            if repair_ssrc != ssrc {
                break repair_ssrc;
            }
        }
    });
    api.declare_stream_tx(ssrc, repair_ssrc, mid, None);
    (ssrc, repair_ssrc)
}

/// Removes the RID-less transmit streams of the send section `mid`.
///
/// Besides the stream its consumer declared, the section may hold one str0m
/// created: every answer gives a sending section without a stream a new one.
pub(crate) fn remove_send_streams(api: &mut DirectApi<'_>, mid: Mid) {
    while let Some(ssrc) = api.stream_tx_by_mid(mid, None).map(|stream| stream.ssrc()) {
        api.remove_stream_tx(ssrc);
    }
}

pub(super) fn recv_encoding_identities(
    rtp_parameters: &RouterRtpParameters,
) -> impl Iterator<Item = PendingRecvStream> + '_ {
    rtp_parameters.bindings().filter_map(|encoding| {
        encoding.ssrc().map(|ssrc| PendingRecvStream {
            ssrc: Ssrc::from(ssrc),
            repair_ssrc: encoding.repair_ssrc().map(Ssrc::from),
            rid: encoding.rid().map(Into::into),
        })
    })
}

pub(super) fn upload_slot(
    mid: Mid,
    media_kind: MediaKind,
    rtp_parameters: &RouterRtpParameters,
    profile: &RtpProfile,
    video_bitrate_limits: VideoBitrateLimits,
) -> SessionUploadSlot {
    SessionUploadSlot {
        mid: mid.to_string(),
        kind: to_protocol_media_kind(media_kind),
        codecs: upload_codecs(media_kind, rtp_parameters, profile),
        simulcast_encodings: simulcast::publish_upload_encodings_or_default(
            media_kind,
            rtp_parameters,
            profile,
            video_bitrate_limits,
        ),
    }
}

fn upload_codecs(
    media_kind: MediaKind,
    rtp_parameters: &RouterRtpParameters,
    profile: &RtpProfile,
) -> Vec<String> {
    let mut codecs = Vec::new();
    for format in rtp_parameters.formats() {
        let codec = format.codec_name();
        if !codecs
            .iter()
            .any(|existing: &String| existing.as_str() == codec)
        {
            codecs.push(codec.to_owned());
        }
    }
    if codecs.is_empty() {
        profile.codec_names(media_kind).to_vec()
    } else {
        codecs
    }
}
