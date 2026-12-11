//! Packet-level active-speaker observation state.
//!
//! The RTC engine reads the RFC 6464 audio level of each packet while it routes
//! it. This module turns those levels into a bounded transport-owned
//! active-speaker signal and a packet gate for silent audio sources. Room policy
//! later maps the active audio sources into room layout intent.
//!
//! The V bit of the same extension takes no part. libwebrtc sets it whenever
//! Opus is outside DTX, and neither o-SFU nor Discuss negotiates `usedtx`, so
//! browsers send V = 1 on every packet, including tracks disabled through
//! `enabled = false` that report -127 dBov. RFC 6464 section 4 also makes V
//! meaningless under `vad=off`, which `str0m` does not expose.

use std::time::{Duration, Instant};

use super::packet_gate::PacketLayerGate;
use crate::{
    ActiveSpeakerActivityReason, ActiveSpeakerActivityState, ActiveSpeakerSource,
    ActiveSpeakerSourceDiagnostic, TransportMediaId,
};

/// Keeps the gate open across pauses between words after the last promotion.
const ACTIVE_SPEAKER_HOLD_WINDOW: Duration = Duration::from_millis(250);
/// Lowest level that counts as speech, just above the -50 dBFS ceiling under
/// which Chrome's AGC2 keeps amplified noise.
pub(crate) const ACTIVE_SPEAKER_AUDIO_LEVEL_SPEECH_THRESHOLD_DBOV: i8 = -48;
/// Separates low noise from near-speech levels in diagnostics. Both block.
const ACTIVE_SPEAKER_AUDIO_LEVEL_NOISE_FLOOR_DBOV: i8 = -56;
pub(crate) const AUDIO_LEVEL_PROMOTION_OBSERVATIONS: u8 = 2;
const AUDIO_LEVEL_PROMOTION_WINDOW: Duration = Duration::from_millis(120);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceAudioPolicyState {
    active_until: Option<Instant>,
    last_spoke_at: Option<Instant>,
    inactive_state: ActiveSpeakerActivityState,
    inactive_reason: ActiveSpeakerActivityReason,
    promotion_started_at: Option<Instant>,
    promotion_observations: u8,
    last_audio_level_dbov: Option<i8>,
    packet_gate: PacketLayerGate,
}

impl Default for SourceAudioPolicyState {
    fn default() -> Self {
        Self {
            active_until: None,
            last_spoke_at: None,
            inactive_state: ActiveSpeakerActivityState::Idle,
            inactive_reason: ActiveSpeakerActivityReason::NoMetadata,
            promotion_started_at: None,
            promotion_observations: 0,
            last_audio_level_dbov: None,
            packet_gate: PacketLayerGate::default(),
        }
    }
}

impl SourceAudioPolicyState {
    /// Applies one packet's RFC 6464 level, in dBov, to activity and the packet gate.
    ///
    /// A level at or above the speech threshold opens the gate for its packet and
    /// promotes the source once `AUDIO_LEVEL_PROMOTION_OBSERVATIONS` such levels
    /// arrive within `AUDIO_LEVEL_PROMOTION_WINDOW`. While the source is active,
    /// each such level refreshes its hold directly. A lower or missing level
    /// blocks the gate once the hold window of the last refresh has passed.
    pub fn observe_packet(&mut self, audio_level_dbov: Option<i8>, now: Instant) {
        self.last_audio_level_dbov = audio_level_dbov;
        let reason = match audio_level_dbov {
            None => ActiveSpeakerActivityReason::MissingAudioMetadata,
            Some(level) if level < ACTIVE_SPEAKER_AUDIO_LEVEL_NOISE_FLOOR_DBOV => {
                ActiveSpeakerActivityReason::LowNoise
            }
            Some(level) if level < ACTIVE_SPEAKER_AUDIO_LEVEL_SPEECH_THRESHOLD_DBOV => {
                ActiveSpeakerActivityReason::BelowSpeechThreshold
            }
            Some(_) => return self.observe_speech(now),
        };
        self.observe_inactive(now, reason);
    }

    pub fn packet_gate(&self) -> PacketLayerGate {
        self.packet_gate
    }

    pub fn active_speaker_source(
        &self,
        transport_media_id: TransportMediaId,
        now: Instant,
    ) -> Option<ActiveSpeakerSource> {
        self.last_spoke_at
            .filter(|_| self.active_until.is_some_and(|deadline| now < deadline))
            .map(|observed_at| {
                ActiveSpeakerSource::with_audio_level(
                    transport_media_id,
                    observed_at,
                    self.last_audio_level_dbov,
                )
            })
    }

    pub fn active_deadline_after(&self, now: Instant) -> Option<Instant> {
        self.active_until.filter(|deadline| *deadline > now)
    }

    pub fn diagnostic(
        &self,
        transport_media_id: TransportMediaId,
        now: Instant,
    ) -> ActiveSpeakerSourceDiagnostic {
        let (state, reason, hold_remaining) = match self.active_until {
            Some(deadline) if deadline > now => (
                ActiveSpeakerActivityState::Active,
                ActiveSpeakerActivityReason::AudioLevel,
                Some(deadline.duration_since(now)),
            ),
            Some(_) => (
                ActiveSpeakerActivityState::RecentlyExpired,
                ActiveSpeakerActivityReason::Expired,
                None,
            ),
            None => (self.inactive_state, self.inactive_reason, None),
        };
        ActiveSpeakerSourceDiagnostic::new(
            transport_media_id,
            state,
            reason,
            self.last_audio_level_dbov,
            self.promotion_observations,
            hold_remaining,
        )
    }

    fn observe_speech(&mut self, now: Instant) {
        self.packet_gate = PacketLayerGate::Open;
        // the window only gates onset, so an active source skips its time
        // arithmetic on every packet of continuous speech
        if self.active_until.is_none_or(|deadline| deadline <= now) {
            self.record_promotion_observation(now);
            if self.promotion_observations < AUDIO_LEVEL_PROMOTION_OBSERVATIONS {
                self.active_until = None;
                self.inactive_state = ActiveSpeakerActivityState::Idle;
                self.inactive_reason = ActiveSpeakerActivityReason::AudioLevelWarmup;
                return;
            }
        }
        self.active_until = Some(now + ACTIVE_SPEAKER_HOLD_WINDOW);
        self.last_spoke_at = Some(now);
    }

    fn observe_inactive(&mut self, now: Instant, reason: ActiveSpeakerActivityReason) {
        // during the active hold window keep the gate open so a brief pause does
        // not clip audio forwarding. The promotion counters survive for
        // diagnostics: the hold outlasts AUDIO_LEVEL_PROMOTION_WINDOW, so they
        // cannot promote the source once it ends
        if self.active_until.is_some_and(|deadline| now < deadline) {
            self.packet_gate = PacketLayerGate::Open;
            return;
        }
        self.promotion_started_at = None;
        self.promotion_observations = 0;
        self.active_until = None;
        self.inactive_state = ActiveSpeakerActivityState::Blocked;
        self.inactive_reason = reason;
        self.packet_gate = PacketLayerGate::Block;
    }

    fn record_promotion_observation(&mut self, now: Instant) {
        let extends_window = self
            .promotion_started_at
            .and_then(|started_at| now.checked_duration_since(started_at))
            .is_some_and(|elapsed| elapsed <= AUDIO_LEVEL_PROMOTION_WINDOW);
        if extends_window {
            self.promotion_observations = self
                .promotion_observations
                .saturating_add(1)
                .min(AUDIO_LEVEL_PROMOTION_OBSERVATIONS);
            return;
        }
        self.promotion_started_at = Some(now);
        self.promotion_observations = 1;
    }
}
