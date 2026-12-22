//! VP8 receiver identity projection specification.
//!
//! Part of the [o-sfu specification index](../../../../o_sfu_specs/index.html).
//!
//! [`Projection`] maps source-local VP8 `PictureID` (15-bit, mod `2^15`) and
//! `TL0PICIDX` (8-bit, mod `2^8`) into continuous receiver numbering.
//! Same-source packets preserve modular deltas from current anchors so loss
//! and reordering stay visible. Source switches and delivery resumes call
//! [`Projection::reanchor`]. Previously observed counters advance by 1 on
//! their next present input (while unseen counters adopt their initial input)
//! to prevent unrelated publisher values from reaching receivers.
//!
//! ```text
//! Per-counter state machine (modulus M = 2^15 for PictureID, 2^8 for TL0PICIDX)
//!
//! Empty            --(present, any)------> Anchored(src, dst = src)
//! Empty            --(absent,  any)------> Empty
//!
//! Anchored(sa, da) --(present, project)--> Anchored(src, (da + src - sa) mod M)
//! Anchored(sa, da) --(absent,  project)--> Anchored(sa, da)
//! Anchored(sa, da) --(present, reanchor)-> Anchored(src, (da + 1) mod M)
//! Anchored(sa, da) --(absent,  reanchor)-> LastOnly(da)
//!
//! LastOnly(last)   --(present, any)------> Anchored(src, (last + 1) mod M)
//! LastOnly(last)   --(absent,  any)------> LastOnly(last)
//! ```
//!
//! # Assumptions and exclusions
//!
//! - Assumes 15-bit `PictureID` inputs (`0..=0x7fff`) and 8-bit `TL0PICIDX`
//!   inputs (`0..=u8::MAX`).
//! - Excludes `str0m` `Vp8Descriptor` parsing and 7-bit short-`PictureID`
//!   masking in [`super::Packet::patch`].
//! - Excludes reanchor trigger policy in [`crate::consumer_egress`] and outer
//!   RTP admission or commits.

use std::fmt::Debug;

use super::{CounterProjection, Identity, Projection};
#[cfg(not(kani))]
use crate::kani_stub as kani;

/// Abstract modular state for `PictureID` or `TL0PICIDX`.
///
/// `Anchored` omits [`CounterProjection::Anchored::last`] because reachable
/// anchored states satisfy `last == dst_anchor`, checked in
/// [`Model::snapshot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Model<T> {
    /// No values observed yet.
    Empty,
    /// Source anchor cleared on reanchor while retaining previous receiver
    /// value.
    LastOnly(T),
    /// Active source and destination anchors for modular delta translation.
    Anchored { src_anchor: T, dst_anchor: T },
}

impl<T> Model<T> {
    fn map<U>(self, mut map: impl FnMut(T) -> U) -> Model<U> {
        match self {
            Self::Empty => Model::Empty,
            Self::LastOnly(last) => Model::LastOnly(map(last)),
            Self::Anchored {
                src_anchor,
                dst_anchor,
            } => Model::Anchored {
                src_anchor: map(src_anchor),
                dst_anchor: map(dst_anchor),
            },
        }
    }

    /// Maps production [`CounterProjection`] into [`Model`] while asserting
    /// `last == dst_anchor`.
    fn snapshot(state: CounterProjection<T>) -> Self
    where
        T: Debug + PartialEq,
    {
        match state {
            CounterProjection::Empty => Self::Empty,
            CounterProjection::LastOnly(last) => Self::LastOnly(last),
            CounterProjection::Anchored {
                src_anchor,
                dst_anchor,
                last,
            } => {
                assert_eq!(last, dst_anchor);
                Self::Anchored {
                    src_anchor,
                    dst_anchor,
                }
            }
        }
    }
}

impl Model<u32> {
    /// Modular reference transition in `u32` arithmetic.
    fn transition(self, source: Option<u32>, reanchor: bool, modulus: u32) -> ModelTransition {
        let Some(source) = source else {
            let state = match (reanchor, self) {
                (true, Self::Anchored { dst_anchor, .. }) => Self::LastOnly(dst_anchor),
                (_, state) => state,
            };
            return ModelTransition {
                output: None,
                state,
            };
        };

        let destination = match self {
            Self::Anchored { dst_anchor, .. } if reanchor => (dst_anchor + 1) % modulus,
            Self::Anchored {
                src_anchor,
                dst_anchor,
            } => (dst_anchor + modulus + source - src_anchor) % modulus,
            Self::LastOnly(last) => (last + 1) % modulus,
            Self::Empty => source,
        };
        ModelTransition {
            output: Some(destination),
            state: Self::Anchored {
                src_anchor: source,
                dst_anchor: destination,
            },
        }
    }
}

/// Single-counter reference transition result in widened `u32` arithmetic.
struct ModelTransition {
    output: Option<u32>,
    state: Model<u32>,
}

/// Kani 1-step symbolic inductive proof for [`Projection::project`] and
/// [`Projection::reanchor`].
///
/// Verifies [`Projection::default`] maps to empty states, builds arbitrary
/// reachable [`Model`] states through `support::reach_state` without
/// constructing private [`CounterProjection`] variants directly, runs symbolic
/// `project` or `reanchor` and checks output and state equivalence against
/// [`Model::transition`] through [`Model::snapshot`] (including
/// `last == dst_anchor` in anchored states). `kani::cover` checks confirm
/// modes, absent inputs and wraparound remain reachable.
#[cfg_attr(kani, kani::proof)]
#[cfg_attr(not(kani), expect(dead_code, reason = "only Kani calls this harness"))]
fn proves_vp8_identity_projection_matches_modular_model() {
    let initial = Projection::default();
    assert_eq!(Model::snapshot(initial.picture_id), Model::Empty);
    assert_eq!(Model::snapshot(initial.tl0_pic_idx), Model::Empty);

    let picture_state = support::arbitrary_picture_state();
    let tl0_state = support::arbitrary_tl0_state();
    let mut projection = support::reach_state(picture_state, tl0_state);
    let reanchor = kani::any::<bool>();
    let identity = Identity {
        picture_id: kani::any::<bool>().then(support::arbitrary_picture_id),
        tl0_pic_idx: kani::any::<bool>().then(kani::any::<u8>),
    };

    let expected_picture = picture_state.map(u32::from).transition(
        identity.picture_id.map(u32::from),
        reanchor,
        support::PICTURE_ID_MODULUS,
    );
    let expected_tl0 = tl0_state.map(u32::from).transition(
        identity.tl0_pic_idx.map(u32::from),
        reanchor,
        support::TL0_PIC_IDX_MODULUS,
    );
    let projected = if reanchor {
        projection.reanchor(identity)
    } else {
        projection.project(identity)
    };

    assert_eq!(projected.picture_id.map(u32::from), expected_picture.output);
    assert_eq!(projected.tl0_pic_idx.map(u32::from), expected_tl0.output);
    assert_eq!(
        Model::snapshot(projection.picture_id).map(u32::from),
        expected_picture.state
    );
    assert_eq!(
        Model::snapshot(projection.tl0_pic_idx).map(u32::from),
        expected_tl0.state
    );

    support::cover_transitions(picture_state, tl0_state, identity, projected, reanchor);
}

#[doc(hidden)]
mod support {
    use super::{
        super::{Identity, Projection},
        Model,
    };
    #[cfg(not(kani))]
    use crate::kani_stub as kani;

    pub(super) const PICTURE_ID_MODULUS: u32 = 1 << 15;
    const PICTURE_ID_MASK: u16 = 0x7fff;
    pub(super) const TL0_PIC_IDX_MODULUS: u32 = 1 << 8;

    pub(super) fn cover_transitions(
        picture_state: Model<u16>,
        tl0_state: Model<u8>,
        identity: Identity,
        projected: Identity,
        reanchor: bool,
    ) {
        let both_present = identity.picture_id.is_some() && identity.tl0_pic_idx.is_some();
        let both_absent = identity.picture_id.is_none() && identity.tl0_pic_idx.is_none();
        let both_empty = matches!(picture_state, Model::Empty) && matches!(tl0_state, Model::Empty);
        let both_anchored = matches!(picture_state, Model::Anchored { .. })
            && matches!(tl0_state, Model::Anchored { .. });
        let both_last_only =
            matches!(picture_state, Model::LastOnly(_)) && matches!(tl0_state, Model::LastOnly(_));

        kani::cover(!reanchor && both_empty && both_present, "first observation");
        kani::cover(
            !reanchor && both_anchored && both_present,
            "anchored continuation",
        );
        kani::cover(
            reanchor && both_anchored && both_present,
            "anchored source switch",
        );
        kani::cover(
            reanchor && both_anchored && both_absent,
            "reanchor with absent counters",
        );
        kani::cover(
            !reanchor && both_last_only && both_present,
            "resume after absent counters",
        );
        kani::cover(
            !reanchor
                && both_anchored
                && identity.picture_id.is_none()
                && identity.tl0_pic_idx.is_some(),
            "PictureID absent with TL0PICIDX present",
        );
        kani::cover(
            !reanchor
                && both_anchored
                && identity.picture_id.is_some()
                && identity.tl0_pic_idx.is_none(),
            "TL0PICIDX absent with PictureID present",
        );
        kani::cover(
            matches!(picture_state, Model::LastOnly(PICTURE_ID_MASK))
                && identity.picture_id.is_some()
                && projected.picture_id == Some(0),
            "PictureID destination rollover",
        );
        kani::cover(
            matches!(tl0_state, Model::LastOnly(u8::MAX))
                && identity.tl0_pic_idx.is_some()
                && projected.tl0_pic_idx == Some(0),
            "TL0PICIDX destination rollover",
        );
        kani::cover(
            !reanchor
                && matches!(
                    picture_state,
                    Model::Anchored {
                        src_anchor: PICTURE_ID_MASK,
                        ..
                    }
                )
                && identity.picture_id == Some(0),
            "PictureID source rollover",
        );
    }

    // Constructs arbitrary valid `Model` values strictly through `Projection`
    // calls. Empty fields stay absent. `LastOnly` fields observe values then
    // drop source anchors via `reanchor`. `Anchored` fields seed predecessor
    // destination values so final `project` arrives at requested anchors.
    pub(super) fn reach_state(picture_state: Model<u16>, tl0_state: Model<u8>) -> Projection {
        let mut projection = Projection::default();
        let _ = projection.project(Identity {
            picture_id: first_input(picture_state, picture_predecessor),
            tl0_pic_idx: first_input(tl0_state, tl0_predecessor),
        });
        let _ = projection.reanchor(Identity::default());
        let _ = projection.project(Identity {
            picture_id: final_input(picture_state),
            tl0_pic_idx: final_input(tl0_state),
        });

        assert_eq!(Model::snapshot(projection.picture_id), picture_state);
        assert_eq!(Model::snapshot(projection.tl0_pic_idx), tl0_state);
        projection
    }

    pub(super) fn arbitrary_picture_state() -> Model<u16> {
        match kani::any::<u8>() % 3 {
            0 => Model::Empty,
            1 => Model::LastOnly(arbitrary_picture_id()),
            _ => Model::Anchored {
                src_anchor: arbitrary_picture_id(),
                dst_anchor: arbitrary_picture_id(),
            },
        }
    }

    pub(super) fn arbitrary_tl0_state() -> Model<u8> {
        match kani::any::<u8>() % 3 {
            0 => Model::Empty,
            1 => Model::LastOnly(kani::any()),
            _ => Model::Anchored {
                src_anchor: kani::any(),
                dst_anchor: kani::any(),
            },
        }
    }

    pub(super) fn arbitrary_picture_id() -> u16 {
        kani::any::<u16>() & PICTURE_ID_MASK
    }

    fn first_input<T>(state: Model<T>, predecessor: impl FnOnce(T) -> T) -> Option<T> {
        match state {
            Model::Empty => None,
            Model::LastOnly(last) => Some(last),
            Model::Anchored { dst_anchor, .. } => Some(predecessor(dst_anchor)),
        }
    }

    fn final_input<T>(state: Model<T>) -> Option<T> {
        match state {
            Model::Anchored { src_anchor, .. } => Some(src_anchor),
            Model::Empty | Model::LastOnly(_) => None,
        }
    }

    fn picture_predecessor(value: u16) -> u16 {
        if value == 0 {
            PICTURE_ID_MASK
        } else {
            value - 1
        }
    }

    fn tl0_predecessor(value: u8) -> u8 {
        value.wrapping_sub(1)
    }
}
