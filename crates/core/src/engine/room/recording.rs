use o_sfu_model::{RecordingOptions, UserId};
use o_sfu_telemetry::metrics::RecordingActionOutcome;

use super::Room;
use crate::ConnectionId;

impl Room {
    pub(crate) fn apply_recording_start(
        &self,
        _user_id: &UserId,
        _connection_id: ConnectionId,
        _options: RecordingOptions,
    ) -> bool {
        self.metrics.recording().actions[RecordingActionOutcome::StartRejected].increment();
        false
    }

    pub(crate) fn apply_recording_stop(
        &self,
        _user_id: &UserId,
        _connection_id: ConnectionId,
    ) -> bool {
        self.metrics.recording().actions[RecordingActionOutcome::StopRejected].increment();
        false
    }
}
