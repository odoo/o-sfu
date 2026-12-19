use o_sfu_transport::{MediaTransport, TransportTeardownAction};

use super::RoomTransportPlan;
use crate::engine::room::state::ConnectionCloseCommit;

impl RoomTransportPlan {
    pub(in crate::engine::room) fn teardown(&self) -> &[TransportTeardownAction] {
        &self.0.work().0
    }

    /// Runs a teardown-only plan for a state-level test that owns no room.
    pub(in crate::engine::room) async fn execute_teardown(self, media_transport: &MediaTransport) {
        self.0.complete(media_transport).await;
    }
}

impl ConnectionCloseCommit {
    /// Runs the close teardown for a state-level test that owns no room.
    pub(in crate::engine::room) async fn execute_teardown(self, media_transport: &MediaTransport) {
        match self {
            Self::Current {
                session_teardown,
                transport_plan,
                ..
            } => {
                transport_plan.execute_teardown(media_transport).await;
                media_transport.teardown(session_teardown).await;
            }
            Self::StalePlacement { session_teardown } => {
                media_transport.teardown([session_teardown]).await;
            }
        }
    }
}
