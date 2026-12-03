use o_sfu_transport::{MediaTransport, TransportTeardown};

use super::{RoomTransportPlan, RoomTransportWork};
use crate::engine::{obligation::Execute, room::state::ConnectionCloseCommit};

impl RoomTransportPlan {
    pub(in crate::engine::room) fn teardown(&self) -> &[TransportTeardown] {
        &self.0.work().teardown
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

impl Execute<&MediaTransport> for RoomTransportWork {
    type Output = ();

    async fn execute(self, media_transport: &MediaTransport) {
        assert!(
            self.route_control.is_empty() && self.setup_turns.is_empty(),
            "route control and consumer setup need a room"
        );
        media_transport.teardown(self.teardown).await;
    }
}
