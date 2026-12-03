use tracing::warn;

use super::{
    MediaTransport, RtcWorkerCommand, TransportAdapterError, TransportMediaId, TransportSessionKey,
};
#[cfg(any(test, feature = "test-support"))]
use crate::obligation::Simulate;
use crate::obligation::{Execute, Obligation, Work};

#[derive(Debug)]
#[must_use = "transport cleanup must execute or transfer its obligation"]
pub struct TransportTeardown {
    obligation: Obligation<TransportTeardownAction>,
}

#[derive(Debug)]
pub enum TransportTeardownAction {
    CloseSession {
        session_key: TransportSessionKey,
    },
    RemoveMedia {
        session_key: TransportSessionKey,
        transport_media_id: TransportMediaId,
    },
}

impl TransportTeardown {
    pub fn close_session(session_key: TransportSessionKey) -> Self {
        Self {
            obligation: Obligation::new(TransportTeardownAction::CloseSession { session_key }),
        }
    }

    pub fn remove_media(
        session_key: TransportSessionKey,
        transport_media_id: TransportMediaId,
    ) -> Self {
        Self {
            obligation: Obligation::new(TransportTeardownAction::RemoveMedia {
                session_key,
                transport_media_id,
            }),
        }
    }

    /// Keeps transferred work guarded until transport cleanup finishes.
    pub fn from_obligation(obligation: Obligation<TransportTeardownAction>) -> Self {
        Self { obligation }
    }

    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn action(&self) -> &TransportTeardownAction {
        self.obligation.work()
    }

    /// Discards cleanup that a state-only test skips, without sending a worker command.
    #[cfg(any(test, feature = "test-support"))]
    pub fn discard_for_test(self) {
        self.obligation.simulate();
    }

    #[must_use]
    pub fn session_key(&self) -> &TransportSessionKey {
        match self.obligation.work() {
            TransportTeardownAction::CloseSession { session_key }
            | TransportTeardownAction::RemoveMedia { session_key, .. } => session_key,
        }
    }
}

impl MediaTransport {
    /// Runs teardown idempotently and continues after terminal failures.
    ///
    /// Each failed media item escalates once to its session because
    /// partial worker state may remain. Errors are consumed so one failure cannot
    /// suppress later cleanup. Obligations remain unfinished across worker awaits
    /// so dropping the future diagnoses cancellation before the terminal outcome.
    pub async fn teardown(&self, teardowns: impl IntoIterator<Item = TransportTeardown>) {
        for teardown in teardowns {
            teardown.obligation.complete(self).await;
        }
    }

    async fn close_session(
        &self,
        session_key: &TransportSessionKey,
    ) -> Result<(), TransportAdapterError> {
        let worker = self.require_worker_for_user(session_key)?;
        worker
            .request_worker(|response| RtcWorkerCommand::CloseSession {
                session_key: session_key.clone(),
                response,
            })
            .await
    }

    pub(super) async fn remove_media(
        &self,
        session_key: &TransportSessionKey,
        transport_media_id: TransportMediaId,
    ) -> Result<(), TransportAdapterError> {
        let worker = self.require_worker_for_user(session_key)?;
        worker
            .request_worker(|response| RtcWorkerCommand::RemoveMedia {
                session_key: session_key.clone(),
                transport_media_id,
                response,
            })
            .await
    }
}

impl Work for TransportTeardownAction {
    fn label(&self) -> &'static str {
        match self {
            Self::CloseSession { .. } => "transport session teardown",
            Self::RemoveMedia { .. } => "transport media teardown",
        }
    }
}

impl Execute<&MediaTransport> for TransportTeardownAction {
    type Output = ();

    async fn execute(self, transport: &MediaTransport) {
        let (session_key, result, transport_media_id) = match &self {
            Self::CloseSession { session_key } => (
                session_key,
                transport.close_session(session_key).await,
                None,
            ),
            Self::RemoveMedia {
                session_key,
                transport_media_id,
            } => (
                session_key,
                transport
                    .remove_media(session_key, *transport_media_id)
                    .await,
                Some(*transport_media_id),
            ),
        };
        if let Err(error) = result {
            transport.metrics.record_transport_cleanup_failure();
            warn!(
                ?session_key,
                ?transport_media_id,
                ?error,
                "media transport teardown reached terminal failure"
            );
            // `RemoveMedia` failure may leave worker state behind. Escalate
            // once to `CloseSession`, whose own failure is already terminal.
            if transport_media_id.is_some()
                && let Err(fallback_error) = transport.close_session(session_key).await
            {
                warn!(
                    ?session_key,
                    ?transport_media_id,
                    ?fallback_error,
                    "media transport teardown session fallback failed"
                );
            }
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
impl Simulate for TransportTeardownAction {
    fn simulate(self) {}
}
