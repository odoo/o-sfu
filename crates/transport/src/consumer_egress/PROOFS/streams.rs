//! Consumer RTP identity projection specification.
//!
//! Part of the [o-sfu specification index](../../../../o_sfu_specs/index.html).
//!
//! [`RtpMapping`] projects publisher RTP extended sequence numbers (`u64`) and
//! 32-bit timestamps into one continuous receiver-facing RTP line per consumer
//! route. Same-source packets preserve sequence deltas so receiver NACKs name
//! the publisher's actual gaps. Source switches and delivery-generation
//! reanchors compact filtered gaps by starting a new anchor at `next_seq_no`
//! with a caller-supplied switch timestamp. RFC 4588 repairs are admitted only
//! inside `[src_seq_anchor, highest_src_seq)` of the active SSRC.
//!
//! ```text
//! Invariant on Active(line):
//!   line.source <= line.highest_source
//!   line.destination + (line.highest_source - line.source) + 1 == next <= u64::MAX
//!
//! Empty(next)
//!   |-- primary, next < u64::MAX --> Active(ssrc, src, dst=next, hi=src), next+1
//!   `-- repair or next == u64::MAX -> None (state unchanged)
//!
//! Active(line, next)
//!   |-- same ssrc, !reanchor, repair outside [line.source, hi) -> None (state unchanged)
//!   |-- same ssrc, !reanchor, src < line.source                -> None (state unchanged)
//!   |-- same ssrc, !reanchor, src <= hi (Observed)             -> affine (seq, ts), state unchanged
//!   |-- same ssrc, !reanchor, src > hi, dst_seq >= MAX         -> None (state unchanged)
//!   |-- same ssrc, !reanchor, src > hi, dst_seq < MAX          -> Advanced: affine (seq, ts), hi=src, next=seq+1
//!   |-- ssrc change or reanchor, primary, next < MAX           -> new anchor at next, ts_anchor, next+1
//!   `-- ssrc change or reanchor, repair or next == MAX         -> None (state unchanged)
//!
//! Affine formulas:
//!   dst_seq = line.destination + (src_seq - line.source)
//!   dst_ts  = (line.destination_timestamp + (src_ts - line.source_timestamp)) mod 2^32
//! ```
//!
//! # Assumptions and exclusions
//!
//! - Every empty state `Empty(next)` satisfies [`Model::valid`] because
//!   `valid()` only bounds `next` by `u64::MAX`, which `u64` guarantees. The
//!   harness assumes `before.valid()` for the inductive step and
//!   `!packet.repair || !packet.reanchor` (enforced by
//!   [`super::ConsumerStream::project`], which rejects repairs on delivery
//!   generation changes).
//! - The proof exercises [`RtpMapping::start`] and [`RtpMapping::project`]
//!   through the hidden `support::Projection` driver rather than production
//!   [`super::RtpProjection`]. Excludes empty-versus-active dispatch and first
//!   timestamp anchor selection in [`super::RtpProjection::project`],
//!   delivery-generation admission in [`super::ConsumerStream::project`],
//!   wallclock estimation and switch-timestamp calculation in
//!   [`super::SourceClock`], codec projection commits, RTX cache accounting
//!   and `str0m` RTC I/O.

use str0m::rtp::SeqNo;

use super::{ProjectedRtp, RtpMapping, RtpPacket, RtpProjectionOutcome};
#[cfg(not(kani))]
use crate::kani_stub as kani;

/// Symbolic packet and transition input applied to one projection step.
#[derive(Clone, Copy)]
struct Packet {
    ssrc: u32,
    sequence: u64,
    timestamp: u32,
    reanchor: bool,
    repair: bool,
    timestamp_anchor: u32,
}

/// Widened reference anchors for an active receiver RTP line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Mapping {
    ssrc: u32,
    source: u128,
    destination: u128,
    highest_source: u128,
    source_timestamp: u64,
    destination_timestamp: u64,
}

/// Widened reference state paired with production `SeqNo` and
/// `Option<RtpMapping>` via [`Model::snapshot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Model {
    next: u128,
    mapping: Option<Mapping>,
}

/// Widened reference output paired with [`ProjectedRtp`] via
/// [`Projected::snapshot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Projected {
    sequence: u128,
    timestamp: u64,
    advances: bool,
    previous_ssrc: Option<u32>,
}

/// Kani 1-step symbolic inductive proof for [`RtpMapping::start`] and
/// [`RtpMapping::project`] over full-width 64-bit extended sequence numbers,
/// 32-bit SSRCs and 32-bit timestamps.
///
/// Assumes an arbitrary valid pre-state and non-reanchoring repair
/// precondition, applies one symbolic [`Packet`] through the hidden
/// `support::Projection` driver and checks both consecutive fast and delta
/// paths against widened `u128`/`u64` [`Model::project`] through
/// [`Model::snapshot`] and [`Projected::snapshot`]. Confirms switch timing is
/// requested only on admitted replacements and state stays unchanged on
/// rejection or non-advancing observation, with `kani::cover` reachability
/// checks.
#[cfg_attr(kani, kani::proof)]
#[cfg_attr(not(kani), expect(dead_code, reason = "only Kani calls this harness"))]
fn proves_rtp_projection_matches_affine_model() {
    let mut projection = support::arbitrary_projection();
    let before = Model::snapshot(projection.next_seq_no, projection.mapping);
    kani::assume(before.valid());
    let packet = Packet {
        ssrc: kani::any(),
        sequence: kani::any(),
        timestamp: kani::any(),
        reanchor: kani::any(),
        repair: kani::any(),
        timestamp_anchor: kani::any(),
    };
    kani::assume(!packet.repair || !packet.reanchor);
    let mut expected_state = before;
    let expected = expected_state.project(packet);
    let mut requested_switch_time = false;
    let actual = projection
        .project(
            RtpPacket {
                ssrc: packet.ssrc.into(),
                seq_no: packet.sequence.into(),
                timestamp: packet.timestamp,
                was_repair: packet.repair,
            },
            packet.reanchor,
            |_| {
                requested_switch_time = true;
                packet.timestamp_anchor
            },
        )
        .map(Projected::snapshot);
    let after = Model::snapshot(projection.next_seq_no, projection.mapping);
    assert_eq!(actual, expected);
    assert_eq!(after, expected_state);
    assert!(after.valid());
    let replaces = before
        .mapping
        .is_some_and(|line| packet.ssrc != line.ssrc || packet.reanchor);
    assert_eq!(requested_switch_time, actual.is_some() && replaces);
    if actual.is_none_or(|output| !output.advances) {
        assert_eq!(after, before);
    }
    support::cover_transitions(before, after, packet, actual);
}

impl Projected {
    /// Maps production [`ProjectedRtp`] into the widened reference [`Projected`].
    fn snapshot(projected: ProjectedRtp) -> Self {
        let (advances, previous_ssrc) = match projected.outcome {
            RtpProjectionOutcome::Advanced => (true, None),
            RtpProjectionOutcome::Observed => (false, None),
            RtpProjectionOutcome::Switched { previous_ssrc } => (true, Some(*previous_ssrc)),
        };
        Self {
            sequence: u128::from(*projected.seq_no),
            timestamp: u64::from(projected.rtp_timestamp),
            advances,
            previous_ssrc,
        }
    }
}

impl Model {
    /// Maps production `SeqNo` and `Option<RtpMapping>` into [`Model`].
    fn snapshot(next_seq_no: SeqNo, mapping: Option<RtpMapping>) -> Self {
        let mapping = mapping.map(|line| Mapping {
            ssrc: *line.ssrc,
            source: u128::from(*line.src_seq_anchor),
            destination: u128::from(*line.dst_seq_anchor),
            highest_source: u128::from(*line.highest_src_seq),
            source_timestamp: u64::from(line.src_timestamp_anchor),
            destination_timestamp: u64::from(line.dst_timestamp_anchor),
        });
        Self {
            next: u128::from(*next_seq_no),
            mapping,
        }
    }

    /// Inductive state invariant linking `next`, `source`, `destination` and
    /// `highest_source`.
    fn valid(self) -> bool {
        self.next <= support::SEQUENCE_LIMIT
            && self.mapping.is_none_or(|line| {
                line.source <= line.highest_source
                    && line.destination + (line.highest_source - line.source) + 1 == self.next
            })
    }

    /// Pure reference transition in widened `u128`/`u64` affine arithmetic.
    fn project(&mut self, packet: Packet) -> Option<Projected> {
        let source = u128::from(packet.sequence);
        let source_timestamp = u64::from(packet.timestamp);
        if packet.repair
            && !self.mapping.is_some_and(|line| {
                line.ssrc == packet.ssrc && line.source <= source && source < line.highest_source
            })
        {
            return None;
        }
        let continued = self
            .mapping
            .filter(|line| line.ssrc == packet.ssrc && !packet.reanchor);
        let (sequence, timestamp, advances) = if let Some(line) = continued {
            if source < line.source {
                return None;
            }
            (
                line.destination + source - line.source,
                (line.destination_timestamp + support::TIMESTAMP_MODULUS + source_timestamp
                    - line.source_timestamp)
                    % support::TIMESTAMP_MODULUS,
                source > line.highest_source,
            )
        } else {
            (
                self.next,
                self.mapping
                    .map_or(source_timestamp, |_| u64::from(packet.timestamp_anchor)),
                true,
            )
        };
        if sequence + u128::from(advances) > support::SEQUENCE_LIMIT {
            return None;
        }
        let previous_ssrc = self
            .mapping
            .filter(|line| line.ssrc != packet.ssrc)
            .map(|line| line.ssrc);
        if advances {
            self.next = sequence + 1;
            self.mapping = Some(Mapping {
                highest_source: source,
                ..continued.unwrap_or(Mapping {
                    ssrc: packet.ssrc,
                    source,
                    destination: sequence,
                    highest_source: source,
                    source_timestamp,
                    destination_timestamp: timestamp,
                })
            });
        }
        Some(Projected {
            sequence,
            timestamp,
            advances,
            previous_ssrc,
        })
    }
}

#[doc(hidden)]
mod support {
    use str0m::rtp::SeqNo;

    use super::{
        super::{ProjectedRtp, RtpMapping, RtpPacket},
        Mapping, Model, Packet, Projected,
    };
    #[cfg(not(kani))]
    use crate::kani_stub as kani;

    pub(super) const SEQUENCE_LIMIT: u128 = (1_u128 << 64) - 1;
    pub(super) const TIMESTAMP_MODULUS: u64 = 1_u64 << 32;

    // Proof-local storage driver wrapping production RtpMapping and SeqNo
    // without SourceClock.
    #[derive(Clone, Copy)]
    pub(super) struct Projection {
        pub(super) next_seq_no: SeqNo,
        pub(super) mapping: Option<RtpMapping>,
    }

    impl Projection {
        pub(super) fn project(
            &mut self,
            source: RtpPacket,
            reanchor: bool,
            switch_timestamp: impl FnOnce(&RtpMapping) -> u32,
        ) -> Option<ProjectedRtp> {
            if let Some(mapping) = &mut self.mapping {
                return mapping.project(&mut self.next_seq_no, source, reanchor, switch_timestamp);
            }
            let (mapping, projected) =
                RtpMapping::start(&mut self.next_seq_no, source, || source.timestamp)?;
            self.mapping = Some(mapping);
            Some(projected)
        }
    }

    pub(super) fn arbitrary_projection() -> Projection {
        let mapping = if kani::any() {
            Some(RtpMapping {
                ssrc: kani::any::<u32>().into(),
                src_seq_anchor: kani::any::<u64>().into(),
                dst_seq_anchor: kani::any::<u64>().into(),
                highest_src_seq: kani::any::<u64>().into(),
                src_timestamp_anchor: kani::any(),
                dst_timestamp_anchor: kani::any(),
            })
        } else {
            None
        };
        Projection {
            next_seq_no: kani::any::<u64>().into(),
            mapping,
        }
    }

    pub(super) fn cover_transitions(
        before: Model,
        after: Model,
        packet: Packet,
        output: Option<Projected>,
    ) {
        let accepted = output.is_some();
        let Some(line) = before.mapping else {
            kani::cover(accepted, "first primary");
            kani::cover(packet.repair && !accepted, "repair before first primary");
            kani::cover(
                before.next == SEQUENCE_LIMIT && !packet.repair,
                "exhausted seed",
            );
            return;
        };
        let source = u128::from(packet.sequence);
        let continued = packet.ssrc == line.ssrc && !packet.reanchor;
        let primary = !packet.repair;
        let exhausted = before.next == SEQUENCE_LIMIT;
        if continued && primary {
            cover_continued_primary(line, source, exhausted, accepted);
        }
        kani::cover(packet.repair && accepted, "admitted repair");
        kani::cover(
            packet.repair && packet.ssrc != line.ssrc && !accepted,
            "repair from another source",
        );
        kani::cover(
            !exhausted && after.next == SEQUENCE_LIMIT && accepted,
            "last representable primary",
        );
        kani::cover(
            exhausted && packet.repair && accepted,
            "repair after exhaustion",
        );
        kani::cover(
            exhausted && packet.reanchor && packet.ssrc == line.ssrc && !accepted,
            "exhausted reanchor",
        );
        kani::cover(
            exhausted && primary && packet.ssrc != line.ssrc && !accepted,
            "exhausted source switch",
        );
        kani::cover(packet.ssrc != line.ssrc && accepted, "source switch");
        kani::cover(
            packet.reanchor && packet.ssrc == line.ssrc && accepted,
            "same source reanchor",
        );
        kani::cover(
            continued && u64::from(packet.timestamp) < line.source_timestamp && accepted,
            "source timestamp rollover",
        );
        kani::cover(
            !continued
                && packet.timestamp_anchor == 0
                && line.destination_timestamp + 1 == TIMESTAMP_MODULUS
                && accepted,
            "receiver timestamp rollover on reanchor",
        );
        kani::cover(
            !continued && packet.timestamp_anchor == u32::MAX && accepted,
            "maximum receiver timestamp on reanchor",
        );
    }

    fn cover_continued_primary(line: Mapping, source: u128, exhausted: bool, accepted: bool) {
        kani::cover(
            source == line.highest_source + 1 && accepted,
            "consecutive primary",
        );
        kani::cover(
            source > line.highest_source + 1 && accepted,
            "gapped primary",
        );
        kani::cover(
            source == line.highest_source && accepted,
            "duplicate primary",
        );
        kani::cover(
            source < line.highest_source && accepted,
            "reordered primary",
        );
        kani::cover(source < line.source && !accepted, "before source anchor");
        kani::cover(
            source >= line.source
                && line.destination + source > SEQUENCE_LIMIT + line.source
                && !accepted,
            "receiver sequence overflow",
        );
        kani::cover(
            source > line.highest_source
                && line.destination + source == SEQUENCE_LIMIT + line.source
                && !accepted,
            "receiver successor overflow",
        );
        kani::cover(
            exhausted && accepted,
            "primary observation after exhaustion",
        );
        kani::cover(
            exhausted && source == line.highest_source + 1 && !accepted,
            "exhausted consecutive primary",
        );
        kani::cover(
            exhausted && source > line.highest_source + 1 && !accepted,
            "exhausted gapped primary",
        );
        kani::cover(
            line.highest_source == SEQUENCE_LIMIT && source == 0 && !accepted,
            "extended source sequence rollover",
        );
    }
}
