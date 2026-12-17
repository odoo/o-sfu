//! RTC command workflows for one worker.
//!
//! [`dispatcher`] applies mailbox commands during the [`worker`](super::worker)
//! turn. Handlers coordinate str0m changes with
//! [`PacketLoopState`](super::state::PacketLoopState) operations that keep
//! session, media and route indexes consistent.
//!
//! [`negotiator`](super::negotiator) owns offer/answer exchange and answer
//! projection. [`media`] handles media declaration, removal and controls for
//! existing routes.
//!
//! Decoder recovery is shared with [`packet_loop`](super::packet_loop) through
//! [`recovery`](super::recovery).

mod bwe;
mod dispatcher;
pub(super) mod media;
mod session;

pub use self::dispatcher::{WorkerCommandContext, handle_worker_command};
pub(crate) use self::session::{SessionCloseDisposition, worker_close_session};
