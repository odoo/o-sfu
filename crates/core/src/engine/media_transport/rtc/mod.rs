//! Private WebRTC backend below [`MediaTransport`](super::MediaTransport).
//!
//! Each [`RtcWorker`] drives its sessions through one shared UDP socket and
//! bounded mailboxes. [`control`] and [`packet_loop`] share [`recovery`]:
//!
//! ```text
//! worker
//!   +-- commands ------> control ------+
//!   |                                  +--> recovery
//!   `-- media packets -> packet_loop --+
//!                            |
//!                            `--> consumer_egress
//! ```
//!
//! [`state::PacketLoopState`] holds the sessions, media identity, routes and
//! scheduling indexes used by these operations. Its lifecycle methods keep
//! dependent indexes and stream retirement together. [`state::RtcSnapshotState`]
//! exposes observations without granting access to that mutable state.
//!
//! [`worker::loop_driver`] governs turn ordering. [`consumer_egress`] provides
//! receiver RTP writes. [`egress`] dispatches encoded transmits to network adapters
//! after the worker releases mutable RTC state. Packet processing and recovery
//! do not call command handlers.
//!
//! [`commands`] defines shared mailbox contracts, [`codec`] provides codec rules
//! and [`bootstrap`] initializes sockets and sessions.

use std::{sync::Arc, time::Duration};

use crate::{RtcTcpConfig, SessionBitrateLimits, VideoBitrateLimits};

#[cfg(test)]
#[expect(non_snake_case, reason = "test modules map to local TESTS directories")]
mod TESTS;
#[cfg(feature = "internal-benchmarks")]
#[path = "TESTS/benchmark_support/mod.rs"]
pub mod benchmark_support;
mod bootstrap;
mod codec;
mod commands;
mod consumer_egress;
mod control;
mod egress;
#[cfg(any(test, fuzzing))]
#[path = "TESTS/fuzz_support.rs"]
pub mod fuzz_support;
mod negotiation;
mod packet_loop;
mod recovery;
mod state;
mod tcp_acceptor;
#[cfg(any(test, feature = "testing-transport"))]
#[path = "TESTS/test_support/mod.rs"]
pub mod test_support;
mod worker;

pub(super) use codec::RtpProfile;
pub(super) use commands::{ParsedSessionAnswer, RtcSessionOffer};
pub use commands::{
    RtcWorkerCommand, RtcWorkerResponse, WorkerMediaControlBatch, WorkerMediaControlBatchOutcome,
};
pub(super) use tcp_acceptor::TcpAcceptor;
pub use worker::{RtcWorker, WorkerAssignment};

pub(super) use self::state::{route_control::PacketLayerGate, ufrag_worker_map::UfragWorkerMap};

#[derive(Clone, Debug)]
struct RtcWorkerConfig {
    bitrate_limits: SessionBitrateLimits,
    video_bitrate_limits: VideoBitrateLimits,
    profile: Arc<RtpProfile>,
    media_quality_interval: Option<Duration>,
    media_id_base: u64,
    rtc_tcp_config: Option<RtcTcpConfig>,
}
