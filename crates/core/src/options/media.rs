use std::time::Duration;

use crate::Bitrate;

/// Room media activation limits.
///
/// These limits control receiver delivery. They do not erase publication state
/// or user subscription intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RoomMediaLimits {
    /// Maximum active speakers with audio delivered to receivers. Admission
    /// ranks screen-sharers first, then most recently observed and loudest
    /// sources. Audio routes of sources beyond this limit pause with
    /// `AudioSpeakerLimit`.
    max_active_audio_speakers: usize,
    /// Maximum active video routes per receiver. Lowest-ranked routes beyond
    /// this limit pause with `VideoDownloadLimit` and new video setups beyond
    /// this limit start paused.
    max_video_downloads_per_receiver: usize,
}

/// Invalid room media limit input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RoomMediaLimitsError {
    #[error("maximum active audio speakers must be greater than zero")]
    MaxActiveAudioSpeakersZero,
    #[error("maximum video downloads per receiver must be greater than zero")]
    MaxVideoDownloadsPerReceiverZero,
}

impl RoomMediaLimits {
    pub const DEFAULT_MAX_ACTIVE_AUDIO_SPEAKERS: usize = 4;
    pub const DEFAULT_MAX_VIDEO_DOWNLOADS_PER_RECEIVER: usize = 10;

    /// Build room media limits after validating their invariants.
    ///
    /// # Errors
    ///
    /// Returns [`RoomMediaLimitsError`] when a limit is zero.
    pub const fn try_new(
        max_active_audio_speakers: usize,
        max_video_downloads_per_receiver: usize,
    ) -> Result<Self, RoomMediaLimitsError> {
        if max_active_audio_speakers == 0 {
            return Err(RoomMediaLimitsError::MaxActiveAudioSpeakersZero);
        }
        if max_video_downloads_per_receiver == 0 {
            return Err(RoomMediaLimitsError::MaxVideoDownloadsPerReceiverZero);
        }
        Ok(Self {
            max_active_audio_speakers,
            max_video_downloads_per_receiver,
        })
    }

    #[must_use]
    pub const fn conservative() -> Self {
        Self {
            max_active_audio_speakers: Self::DEFAULT_MAX_ACTIVE_AUDIO_SPEAKERS,
            max_video_downloads_per_receiver: Self::DEFAULT_MAX_VIDEO_DOWNLOADS_PER_RECEIVER,
        }
    }

    #[must_use]
    pub const fn max_active_audio_speakers(self) -> usize {
        self.max_active_audio_speakers
    }

    #[must_use]
    pub const fn max_video_downloads_per_receiver(self) -> usize {
        self.max_video_downloads_per_receiver
    }
}

impl Default for RoomMediaLimits {
    fn default() -> Self {
        Self::conservative()
    }
}

/// Room-wide video budget and adaptation dwell.
///
/// Per-receiver video budget equals downlink bandwidth estimate, reduced by
/// `receiver_budget_headroom_percent` and then by `audio_reserve_per_speaker`
/// for each audio route consumed inside the active speaker limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VideoAdaptationTuning {
    /// Member count from which scalable-video routes adapt to video budget and
    /// layout role.
    /// Below this count, scalable routes use their highest allowed encoding.
    pub(crate) multiparty_scalable_video_threshold: usize,
    /// Bias of secondary scalable routes toward thumbnail quality.
    /// With more than one visible scalable route on a receiver, routes outside
    /// pinned, featured, readable-detail and active-speaker roles target video
    /// budget divided by the product of visible scalable route count and
    /// `thumbnail_budget_divisor`. Routes in those roles skip this division.
    pub(crate) thumbnail_budget_divisor: u64,
    /// Grace period before budget pressure, hidden tiles or overflow tiles
    /// pause sending routes.
    /// Per-receiver timer runs while any route needs soft pausing and restarts
    /// once no route does.
    pub(crate) soft_pause_dwell: Duration,
    /// Delay before routes switch to more expensive encodings or resume from
    /// policy pauses.
    /// Target changes restart this delay. Routes paused by the video download
    /// limit resume immediately.
    pub(crate) upgrade_dwell: Duration,
    /// Duration an audio or video source must remain unneeded by all consumers
    /// before publisher upload of this source stops.
    pub(crate) upload_stop_dwell: Duration,
    /// Percent of downlink bandwidth estimate excluded from video.
    pub(crate) receiver_budget_headroom_percent: u8,
    /// Bitrate reserved for each consumed audio route inside the active speaker
    /// limit.
    /// Deafened receivers reserve no bitrate. Zero disables the reservation.
    pub(crate) audio_reserve_per_speaker: Bitrate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum VideoAdaptationTuningError {
    #[error("multiparty scalable video threshold must be greater than zero")]
    MultipartyScalableVideoThresholdZero,
    #[error("thumbnail budget divisor must be greater than zero")]
    ThumbnailBudgetDivisorZero,
    #[error("soft pause dwell must be greater than zero")]
    SoftPauseDwellZero,
    #[error("upgrade dwell must be greater than zero")]
    UpgradeDwellZero,
    #[error("soft pause dwell exceeds the portable deadline range")]
    SoftPauseDwellTooLong,
    #[error("upgrade dwell exceeds the portable deadline range")]
    UpgradeDwellTooLong,
    #[error("upload stop dwell must be greater than zero")]
    UploadStopDwellZero,
    #[error("upload stop dwell exceeds the portable deadline range")]
    UploadStopDwellTooLong,
    #[error("receiver budget headroom percent must not exceed 100")]
    ReceiverBudgetHeadroomPercentTooHigh,
}

impl VideoAdaptationTuning {
    pub const DEFAULT_MULTIPARTY_SCALABLE_VIDEO_THRESHOLD: usize = 3;
    pub const DEFAULT_THUMBNAIL_BUDGET_DIVISOR: u64 = 2;
    pub const DEFAULT_SOFT_PAUSE_DWELL: Duration = Duration::from_millis(750);
    pub const DEFAULT_UPGRADE_DWELL: Duration = Duration::from_millis(750);
    /// Spans a client reconnect, whose first retry waits one second, so the
    /// routes it recreates find the upload still running.
    pub const DEFAULT_UPLOAD_STOP_DWELL: Duration = Duration::from_secs(5);
    /// Bounds deadline addition to the roughly 100-year portable `Instant` range.
    ///
    /// See [`Instant` OS-specific behavior](std::time::Instant#os-specific-behaviors).
    pub const MAX_DWELL: Duration = Duration::from_hours(100 * 365 * 24);
    pub const DEFAULT_RECEIVER_BUDGET_HEADROOM_PERCENT: u8 = 0;
    pub const DEFAULT_AUDIO_RESERVE_PER_SPEAKER: Bitrate = Bitrate::zero();

    /// Builds validated video adaptation tuning.
    ///
    /// # Errors
    ///
    /// Returns [`VideoAdaptationTuningError`] when the scalable-video threshold,
    /// the thumbnail budget divisor or either dwell is zero, either dwell exceeds
    /// [`Self::MAX_DWELL`] or the headroom percent exceeds 100.
    pub const fn try_new(
        multiparty_scalable_video_threshold: usize,
        thumbnail_budget_divisor: u64,
        soft_pause_dwell: Duration,
        upgrade_dwell: Duration,
        receiver_budget_headroom_percent: u8,
        audio_reserve_per_speaker: Bitrate,
    ) -> Result<Self, VideoAdaptationTuningError> {
        if multiparty_scalable_video_threshold == 0 {
            return Err(VideoAdaptationTuningError::MultipartyScalableVideoThresholdZero);
        }
        if thumbnail_budget_divisor == 0 {
            return Err(VideoAdaptationTuningError::ThumbnailBudgetDivisorZero);
        }
        if soft_pause_dwell.is_zero() {
            return Err(VideoAdaptationTuningError::SoftPauseDwellZero);
        }
        if upgrade_dwell.is_zero() {
            return Err(VideoAdaptationTuningError::UpgradeDwellZero);
        }
        if soft_pause_dwell.as_nanos() > Self::MAX_DWELL.as_nanos() {
            return Err(VideoAdaptationTuningError::SoftPauseDwellTooLong);
        }
        if upgrade_dwell.as_nanos() > Self::MAX_DWELL.as_nanos() {
            return Err(VideoAdaptationTuningError::UpgradeDwellTooLong);
        }
        if receiver_budget_headroom_percent > 100 {
            return Err(VideoAdaptationTuningError::ReceiverBudgetHeadroomPercentTooHigh);
        }
        Ok(Self {
            multiparty_scalable_video_threshold,
            thumbnail_budget_divisor,
            soft_pause_dwell,
            upgrade_dwell,
            upload_stop_dwell: Self::DEFAULT_UPLOAD_STOP_DWELL,
            receiver_budget_headroom_percent,
            audio_reserve_per_speaker,
        })
    }

    /// Replaces [`Self::DEFAULT_UPLOAD_STOP_DWELL`].
    ///
    /// # Errors
    ///
    /// Returns [`VideoAdaptationTuningError::UploadStopDwellZero`] when
    /// `upload_stop_dwell` is zero and
    /// [`VideoAdaptationTuningError::UploadStopDwellTooLong`] when it exceeds
    /// [`Self::MAX_DWELL`].
    pub const fn with_upload_stop_dwell(
        self,
        upload_stop_dwell: Duration,
    ) -> Result<Self, VideoAdaptationTuningError> {
        if upload_stop_dwell.is_zero() {
            return Err(VideoAdaptationTuningError::UploadStopDwellZero);
        }
        if upload_stop_dwell.as_nanos() > Self::MAX_DWELL.as_nanos() {
            return Err(VideoAdaptationTuningError::UploadStopDwellTooLong);
        }
        Ok(Self {
            upload_stop_dwell,
            ..self
        })
    }
}

impl Default for VideoAdaptationTuning {
    fn default() -> Self {
        Self {
            multiparty_scalable_video_threshold: Self::DEFAULT_MULTIPARTY_SCALABLE_VIDEO_THRESHOLD,
            thumbnail_budget_divisor: Self::DEFAULT_THUMBNAIL_BUDGET_DIVISOR,
            soft_pause_dwell: Self::DEFAULT_SOFT_PAUSE_DWELL,
            upgrade_dwell: Self::DEFAULT_UPGRADE_DWELL,
            upload_stop_dwell: Self::DEFAULT_UPLOAD_STOP_DWELL,
            receiver_budget_headroom_percent: Self::DEFAULT_RECEIVER_BUDGET_HEADROOM_PERCENT,
            audio_reserve_per_speaker: Self::DEFAULT_AUDIO_RESERVE_PER_SPEAKER,
        }
    }
}

#[cfg(test)]
#[path = "TESTS/media.rs"]
mod tests;
