//! Private media engine implementation tree.
//!
//! This tree owns the room engine, Director's receiver media policy, media
//! transport facade, RTC worker implementation, recording hooks, diagnostics
//! projections and metrics bridge used below the public `o-sfu-core` front door.
//!
//! The media engine has to coordinate state that is too concrete for the pure
//! router and too low level for the server shell: room membership, publish or
//! subscribe transactions, transport cleanup, packet sinks, relay setup, packet-
//! loop observations and receiver media policy. Keeping those pieces together
//! lets them share media-engine state without making the server crate import
//! RTC workers or room-state internals.

pub(crate) mod director;
mod observability;
pub mod room;
pub mod source_model;

pub(crate) use o_sfu_transport::{obligation, sync};
