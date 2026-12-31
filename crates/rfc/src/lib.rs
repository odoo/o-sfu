//! RFC helpers for protocol tokens and media constraints
//!
//! higher crates use these  when needs canonical token
//! spelling, constrained numeric ranges or spec-defined parsing behavior

#![doc(html_root_url = "https://odoo.github.io/o-sfu/")]

mod dtls;
pub mod jwt;
pub mod port;
pub mod rtp;
pub mod stream_decoder;
mod stun;
pub mod tcp_framing;
pub mod turn_framing;
pub mod webrtc;
pub mod websocket;
