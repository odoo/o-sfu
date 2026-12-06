//! Receiver media policy: decides which audio and which video encoding each
//! receiver gets within its bandwidth and when to decide again.
//!
//! Director reads committed room facts, worker observations (active speakers,
//! receiver bandwidth and source bitrate) and the time. It decides audio
//! admission, the encoding each video route forwards, route pauses, receiver
//! BWE targets, the room's featured user and the next decision deadline. It
//! never changes membership or publications, never creates or removes routes
//! and never handles packets.
//!
//! Director owns the values it decides into. Room records embed them and hand
//! `&mut` to Director, which alone changes their fields:
//! [`RouteAllocation`] per consumer, [`ReceiverAllocation`] per receiver and
//! [`PendingUpgrade`] per committed consumer.
//!
//! A [`SourcePolicyTurn`] runs in workflow order:
//!
//! ```text
//! capture  room facts and observations, under the read guard
//! planner  pure: facts and time in, allocations and wakeups out
//! turn     transport controls, after the guard is released
//! commit   accepted allocations, under the write lock
//! ```
//!
//! Before any worker observation read, each turn advances the room's upload
//! demand, which needs none. A failed read cannot delay an upload stop or
//! resume, and its retry comes no later than the next upload stop.
//!
//! Turns serialize with publication activity so their transport effects cannot
//! overtake each other. Gate and activity controls must be accepted before the
//! matching allocation commits. Each turn replaces or cancels its earliest
//! receiver-pressure, exact-target upgrade or upload stop deadline.

mod action;
mod allocation;
#[cfg(feature = "internal-benchmarks")]
#[path = "TESTS/benchmark_support.rs"]
pub mod benchmark_support;
mod capture;
mod commit;
mod layout;
mod planner;
#[cfg(test)]
#[path = "TESTS/test_support.rs"]
pub(super) mod test_support;
mod turn;

pub(super) use self::{
    action::ConsumerPacketSelectionUpdate,
    allocation::{
        PendingUpgrade, ReceiverAllocation, ReceiverVideoBudgetDiagnostics, RouteAllocation,
    },
    layout::{diagnostics_video_layout_role, initial_video_admission_rank},
    turn::{SourcePolicyTurn, policy_worker_indices},
};
