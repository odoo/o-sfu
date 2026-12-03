//! Private media engine implementation tree.
//!
//! This tree owns the room engine, Director's receiver media policy,
//! diagnostics projections and metrics bridge used below the public
//! `o-sfu-core` front door. Media transport and RTC workers live in
//! `o-sfu-transport`.
//!
//! The media engine has to coordinate state that is too concrete for the pure
//! router and too low level for the server shell: room membership, publish or
//! subscribe transactions, transport cleanup and receiver media policy. It
//! applies them through [`o_sfu_transport::MediaTransport`], so the server
//! crate imports neither RTC workers nor room-state internals.

pub(crate) mod director;
mod observability;
pub mod room;
pub mod source_model;

pub(crate) use o_sfu_transport::{obligation, sync};
