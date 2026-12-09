/// Recording features rooms may advertise. Flags apply only when the room has
/// a recording address and a persistent recording backend exists.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub struct RuntimeFeatureFlags {
    /// Enables transcription advertisement.
    pub transcription: bool,
    /// Enables audio recording advertisement.
    pub audio_recording: bool,
    /// Enables video recording advertisement.
    pub video_recording: bool,
}
