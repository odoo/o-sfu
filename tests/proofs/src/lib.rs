//! Formal specifications and machine-checked proofs for `o-sfu` subsystems.
//!
//! This crate publishes the Rustdoc specification index for `o-sfu` and holds
//! chapters that verify public crate APIs. Specifications that inspect private
//! state live beside their production modules under `PROOFS/` inside the
//! owning crate so no production crate depends on `o-sfu-specs` (coding
//! guideline R3).
//!
//! Default production builds (`cargo build --release`) compile zero `PROOFS/`
//! or `o-sfu-specs` proof modules.
//!
//! # Specification chapters
//!
//! | Chapter | Target | Guarantee | Verification class |
//! | --- | --- | --- | --- |
//! | [`protocol`] | [`o_sfu_protocol::host::ProtocolCore`] | Requires open sockets for messages, cleans up timers and pending requests after connection loss and replays client intent after reconnecting. | Exhaustive finite-model proof (2 requests, 2 queued envelopes, unbounded reconnects) |
//! | [`rfc::h264`] | [`o_sfu_rfc::rtp::h264::ProfileLevelId::parse_ascii_bytes`] | Parses all six-byte lowercase hex tokens per RFC 6184 Table 5 and section 8.1 Level 1b rules. | Kani symbolic exhaustive-input proof (`2^24` lowercase hex tokens) |
//! | [`rfc::vp8`] | [`o_sfu_rfc::rtp::vp8::payload_starts_keyframe`] | Matches RFC 7741 descriptor parsing and RFC 6386 10-byte keyframe prefix checks across lengths `0..=16`. | Kani symbolic exhaustive-input proof (`0..=16` byte window) |
//! | [VP8 identity projection](../o_sfu_transport/codec/vp8/proofs/index.html) | `o_sfu_transport::codec::vp8::Projection` | Preserves 15-bit `PictureID` and 8-bit `TL0PICIDX` modular deltas, steps previously observed counters by 1 after reanchor (seeding unseen ones from input) and maintains `last == dst_anchor`. | Kani 1-step symbolic inductive proof |
//! | [Consumer RTP identity projection](../o_sfu_transport/consumer_egress/streams/proofs/index.html) | `o_sfu_transport::consumer_egress::streams::RtpMapping` | Preserves widened affine sequence and timestamp arithmetic, restricts repairs to `[src_seq_anchor, highest_src_seq)` and leaves state unchanged on rejection. | Kani 1-step symbolic inductive proof |
//! | [Room admission and removal](../o_sfu_core/engine/room/directory/proofs/index.html): [lifecycle transitions](../o_sfu_core/engine/room/directory/proofs/fn.proves_lifecycle_transitions_match_admission_model.html) | `o_sfu_core::engine::room::directory::RoomLifecycleState` | Refuses work only when closing or on lease count overflow, preserves occupied rooms and records removal requests after cancellation. | Kani 1-step symbolic inductive proof |
//! | [Room admission and removal](../o_sfu_core/engine/room/directory/proofs/index.html): [removal schedules](../o_sfu_core/engine/room/directory/proofs/fn.proves_three_call_schedules_remove_only_empty_rooms.html) | `o_sfu_core::engine::room::directory::RoomLifecycleState` | Removes idle empty rooms and preserves occupied rooms across concurrent calls, including cancelled calls without later joins. | Exhaustive finite-model proof (three-call schedules) |
//!
//! # Chapter structure
//!
//! Each chapter follows four parts:
//!
//! 1. Module rationale (`//!`) with ASCII diagrams, assumptions and exclusions.
//! 2. Independent reference `Model` types and pure specification functions.
//! 3. An explicit `snapshot` mapping between production types and the `Model`.
//! 4. Machine-checked theorems stating their verification class.
//!
//! # Verification classes
//!
//! - **Kani symbolic proof** (exhaustive-input or 1-step inductive): runs in
//!   CI under `cfg(kani)` via `.github/workflows/formal-verification-pr.yml`
//!   and `.github/workflows/formal-verification.yml`, which also enforce each
//!   harness's `kani::cover` count (see coding guideline R3 for `specs` and
//!   `doc` build gates).
//! - **Exhaustive finite-model proof**: explores every reachable state or
//!   bounded domain configuration deterministically under `cargo test` and
//!   reports a failing trace on violation.
//! - **Randomized property suites and fuzz targets**: live in `TESTS/` and
//!   `tests/fuzz/` rather than `PROOFS/` and are not labeled as proofs.
//!
//! # Local checks
//!
//! Run the `specs` Clippy and Rustdoc commands documented in `tests/README.md`
//! (the published crate list is maintained in `.github/workflows/rustdoc.yml`).

#![doc(html_root_url = "https://odoo.github.io/o-sfu/")]

#[cfg(all(not(kani), any(doc, specs)))]
#[doc(hidden)]
mod kani_stub;

#[cfg(any(test, doc))]
pub mod protocol;
#[cfg(any(kani, doc, specs))]
pub mod rfc;
