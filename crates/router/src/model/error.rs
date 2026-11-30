use o_sfu_model::UserId;

use super::{ConnectionId, MediaWorkerId, RouterId};

/// router mutation errors
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RouterError {
    #[error("primary router {actual:?} does not match {expected:?}")]
    PrimaryRouterMismatch {
        expected: RouterId,
        actual: RouterId,
    },
    #[error("router {router:?} is assigned to media worker {expected:?}, not {actual:?}")]
    MediaWorkerMismatch {
        router: RouterId,
        expected: MediaWorkerId,
        actual: MediaWorkerId,
    },
    #[error("connection {0:?} is already committed")]
    DuplicateConnection(ConnectionId),
    #[error("missing session for {0:?}")]
    MissingSession(UserId),
}
