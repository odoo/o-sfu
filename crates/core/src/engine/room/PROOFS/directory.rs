//! Room admission and removal specification.
//!
//! Part of the [o-sfu specification index](../../../../../o_sfu_specs/index.html).
//!
//! [`RoomLifecycleState`] controls work admission, deadlines and removal for
//! directory entries. It cannot read room membership, which requires the room
//! lock. Active leases must provide it instead: joins clear deadlines after
//! commit and finishing leases pass `room_is_empty`. Cancelled leases provide no
//! membership information. Closing or arming grace without it could evict
//! users, so `abandon` may only record a removal request. Later mutations or
//! expiry checks read membership and either apply or discard this request.
//!
//! ```text
//! Reservation | Grace
//!   |-- join commit                   --> Alive
//!   |-- serve                         --> Reservation, renewed deadline
//!   |-- expiry without active leases  --> Closing
//!   |-- AfterGrace                    --> unchanged deadline
//!   `-- Immediately                   --> Closing
//!
//! Alive
//!   |-- AfterGrace                    --> Grace, or Closing for zero duration
//!   `-- Immediately                   --> Closing
//!
//! Closing
//!   `-- refuses leases until claiming callers or expiry checks remove entries
//!
//! Removal request
//!   |-- finish, empty room            --> retain strongest policy, apply without active leases
//!   |-- finish, occupied room         --> discard
//!   `-- cancellation                  --> request at least AfterGrace
//! ```
//!
//! # Assumptions, bounds and exclusions
//!
//! - Kani checks single transitions from arbitrary valid states, including
//!   arbitrary `usize` lease counts, removal policies, durations and timestamps.
//!   `now` may decrease between transitions. Initial `Reservation` states satisfy
//!   [`Model::valid`].
//! - Finite-model schedules contain three calls for a single directory entry.
//!   Initial rooms contain at most one member and use either zero or nonzero
//!   departure grace.
//! - Proofs use [`Duration`] offsets because Kani cannot construct `Instant`.
//!   Both types must provide equivalent ordering and addition. Adding configured
//!   durations to `now` must not overflow.
//! - [`super::RoomLifecycleLease`] and `LeaseWork::released` ensure that each
//!   lease finishes or abandons exactly once.
//! - Calls run concurrently between [`super::super::RoomManager`] locks.
//!   `finish_session_mutation` and expiry checks read membership and release
//!   leases under the same room-state guard. Other calls may run after join
//!   commit and before deadline clearing. Cancellation requires an await and
//!   cannot occur in this window.
//! - `close` removes at most the departing member. `disconnect` can remove any
//!   subset of members. `expire` assumes elapsed deadlines.
//! - Modeled expiry checks can also remove entries created after they start.
//!   Production ignores these replacements. This adds schedules and excludes
//!   none.
//! - `serve` only updates deadlines and can return rooms pending removal.
//! - Modeled cancellation calls `abandon` directly. Real leases also report
//!   unfinished `Obligation` work when dropped and may panic.
//!   `room/TESTS/reservation_tests.rs` covers this report.
//! - Excludes directory indexes, replaced connections and room capacity.

#[cfg(any(test, doc))]
use std::collections::HashSet;
use std::time::Duration;

use super::{ExpiryReason, RoomLifecyclePhase, RoomLifecycleState, RoomRemovalPolicy};
#[cfg(all(not(kani), any(doc, specs)))]
use crate::kani_stub as kani;

/// Reference gate state mapped by [`Model::snapshot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Model {
    leases: usize,
    request: Option<RoomRemovalPolicy>,
    phase: RoomLifecyclePhase<Duration>,
    reservation_ttl: Duration,
    departure_grace: Duration,
}

/// Production gate transitions with their inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Transition {
    Renew,
    Begin,
    ClearExpiration,
    Finish {
        on_empty: Option<RoomRemovalPolicy>,
        room_is_empty: bool,
    },
    Abandon,
    Claim,
}

/// Transition results returned to callers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Admitted,
    RemovalClaimed,
    Expired(ExpiryReason),
}

/// Remaining work for a modeled manager call.
#[cfg(any(test, doc))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Call {
    Waiting,
    Joining,
    /// Committed join with pending deadline update.
    Joined,
    Leaving(RoomRemovalPolicy),
    Finishing(Option<RoomRemovalPolicy>),
    /// Expiry check for pending removal requests.
    Settling,
    /// Expiry check removing expired or claimed entries.
    Sweeping,
    /// Claimed removal pending directory update.
    Removing,
    Done,
}

/// Finite-model state for a single directory entry.
///
/// `row` contains the production gate until directory removal, `members` counts
/// committed members and `calls` tracks remaining work for three concurrent
/// calls.
#[cfg(any(test, doc))]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct World {
    row: Option<RoomLifecycleState<Duration>>,
    members: usize,
    calls: [Call; 3],
    departure_grace: Duration,
    /// Admission or model violation from this transition.
    broken: Option<&'static str>,
}

/// Kani 1-step symbolic inductive proof for all [`RoomLifecycleState`]
/// transitions with arbitrary lease counts, policies, durations and timestamps.
///
/// Assumes valid state and active leases where required, then compares results
/// with [`Model::apply`]. Additional assertions verify that only closing or
/// overflow refuse work, occupied rooms and cancelled leases preserve their
/// phase and cancellation retains a removal request.
#[cfg(any(kani, doc, specs))]
#[cfg_attr(kani, kani::proof)]
#[cfg_attr(not(kani), expect(dead_code, reason = "only Kani calls this harness"))]
fn proves_lifecycle_transitions_match_admission_model() {
    let mut gate = support::arbitrary_gate();
    let transition = support::arbitrary_transition();
    let now = kani::any::<Duration>();
    let before = Model::snapshot(&gate);
    kani::assume(before.valid() && before.permits(transition));
    kani::assume(now.checked_add(before.reservation_ttl).is_some());
    kani::assume(now.checked_add(before.departure_grace).is_some());

    let outcome = transition.run(&mut gate, now);
    let after = Model::snapshot(&gate);

    assert_eq!((after, outcome), before.apply(transition, now));
    assert!(after.valid());
    match transition {
        Transition::Begin => assert_eq!(
            outcome.is_none(),
            before.phase == RoomLifecyclePhase::Closing || before.leases == usize::MAX
        ),
        Transition::Finish {
            room_is_empty: false,
            ..
        } => assert_eq!(after.phase, before.phase),
        Transition::Abandon => {
            assert_eq!(after.phase, before.phase);
            assert!(after.request.is_some());
        }
        Transition::Finish { .. }
        | Transition::Renew
        | Transition::ClearExpiration
        | Transition::Claim => {}
    }
    support::cover_transitions(before, after, transition, outcome, now);
}

/// Exhaustive breadth-first finite-model proof for all three-call schedules
/// using `serve`, `join`, `close`, `disconnect` and `expire`, including
/// cancellation of pending leases and claimed removals.
///
/// Initial states include reserved and occupied rooms, with and without
/// departure grace. Uses production [`RoomLifecycleState`] transitions for each
/// reachable [`World`]. Reports the shortest failing schedule for any
/// [`World::violation`].
#[cfg(any(test, doc))]
#[cfg_attr(test, test)]
fn proves_three_call_schedules_remove_only_empty_rooms() {
    let mut visits = support::initial_visits();
    let mut seen = HashSet::new();
    let mut next = 0;
    while let Some(visit) = visits.get(next) {
        for (call, step, world) in visit.world.successors() {
            if !seen.insert(world.clone()) {
                continue;
            }
            let violation = world.violation();
            visits.push(support::Visit {
                world,
                cause: Some((next, call, step)),
            });
            assert!(
                violation.is_none(),
                "{}\n{}",
                violation.unwrap_or_default(),
                support::trace(&visits)
            );
        }
        next += 1;
    }
    // Require both outcomes to prevent vacuous results.
    assert!(seen.iter().any(|world| world.row.is_none()));
    assert!(
        seen.iter()
            .filter_map(|world| world.row.as_ref())
            .any(RoomLifecycleState::has_unsettled_removal)
    );
}

impl Model {
    /// Maps production [`RoomLifecycleState`] into [`Model`].
    const fn snapshot(gate: &RoomLifecycleState<Duration>) -> Self {
        Self {
            leases: gate.active_mutations,
            request: gate.pending_removal,
            phase: gate.phase,
            reservation_ttl: gate.reservation_ttl,
            departure_grace: gate.departure_grace,
        }
    }

    /// Closing requires zero active leases.
    fn valid(self) -> bool {
        self.phase != RoomLifecyclePhase::Closing || self.leases == 0
    }

    /// Returns whether required leases are active.
    const fn permits(self, transition: Transition) -> bool {
        match transition {
            Transition::Renew | Transition::Begin | Transition::Claim => true,
            Transition::ClearExpiration | Transition::Finish { .. } | Transition::Abandon => {
                self.leases > 0
            }
        }
    }

    /// Reference transition for production comparison.
    fn apply(self, transition: Transition, now: Duration) -> (Self, Option<Outcome>) {
        let deadline = match self.phase {
            RoomLifecyclePhase::Reservation { expires_at } => {
                Some((expires_at, ExpiryReason::ReservationLapsed))
            }
            RoomLifecyclePhase::Grace { expires_at } => {
                Some((expires_at, ExpiryReason::GraceElapsed))
            }
            RoomLifecyclePhase::Alive | RoomLifecyclePhase::Closing => None,
        };
        let mut next = self;
        let outcome = match transition {
            Transition::Renew => {
                if deadline.is_some() {
                    next.phase = RoomLifecyclePhase::Reservation {
                        expires_at: now + self.reservation_ttl,
                    };
                }
                None
            }
            Transition::Begin => {
                let admitted =
                    self.phase != RoomLifecyclePhase::Closing && self.leases < usize::MAX;
                next.leases += usize::from(admitted);
                admitted.then_some(Outcome::Admitted)
            }
            Transition::ClearExpiration => {
                next.phase = RoomLifecyclePhase::Alive;
                None
            }
            Transition::Finish {
                on_empty,
                room_is_empty,
            } => {
                next.leases -= 1;
                let request = self.request.max(on_empty).filter(|_| room_is_empty);
                next.request = request.filter(|_| next.leases > 0);
                let applied = request.filter(|_| next.leases == 0);
                let departed = applied == Some(RoomRemovalPolicy::AfterGrace)
                    && self.phase == RoomLifecyclePhase::Alive;
                let closes = applied == Some(RoomRemovalPolicy::Immediately)
                    || departed && self.departure_grace.is_zero();
                if closes {
                    next.phase = RoomLifecyclePhase::Closing;
                } else if departed {
                    next.phase = RoomLifecyclePhase::Grace {
                        expires_at: now + self.departure_grace,
                    };
                }
                closes.then_some(Outcome::RemovalClaimed)
            }
            Transition::Abandon => {
                next.leases -= 1;
                next.request = self.request.or(Some(RoomRemovalPolicy::AfterGrace));
                None
            }
            Transition::Claim => {
                let closing = self.phase == RoomLifecyclePhase::Closing;
                let reason = deadline
                    .filter(|(expires_at, _)| self.leases == 0 && *expires_at <= now)
                    .map(|(_, reason)| reason)
                    .or(closing.then_some(ExpiryReason::AlreadyClosing));
                if reason.is_some() {
                    next.phase = RoomLifecyclePhase::Closing;
                }
                reason.map(Outcome::Expired)
            }
        };
        (next, outcome)
    }
}

impl Transition {
    fn run(self, gate: &mut RoomLifecycleState<Duration>, now: Duration) -> Option<Outcome> {
        match self {
            Self::Renew => {
                gate.renew_reservation(now);
                None
            }
            Self::Begin => gate.begin().map(|()| Outcome::Admitted),
            Self::ClearExpiration => {
                gate.clear_expiration();
                None
            }
            Self::Finish {
                on_empty,
                room_is_empty,
            } => gate
                .finish(on_empty, room_is_empty, now)
                .then_some(Outcome::RemovalClaimed),
            Self::Abandon => {
                gate.abandon();
                None
            }
            Self::Claim => gate.claim_expired(now).map(Outcome::Expired),
        }
    }
}

#[cfg(any(test, doc))]
impl World {
    /// Provides call index, transition label and next state for each step.
    fn successors(&self) -> Vec<(usize, &'static str, Self)> {
        let mut successors = Vec::new();
        for (index, call) in self.calls.into_iter().enumerate() {
            let mut step = |label, run: &dyn Fn(&mut Self) -> Call| {
                let mut world = self.clone();
                let next = run(&mut world);
                if let Some(call) = world.calls.get_mut(index) {
                    *call = next;
                }
                successors.push((index, label, world));
            };
            match call {
                Call::Waiting => {
                    step("serve", &Self::serve);
                    step("join begins", &|world| world.begin(Call::Joining));
                    step("close begins", &|world| {
                        world.begin(Call::Leaving(RoomRemovalPolicy::AfterGrace))
                    });
                    step("disconnect begins", &|world| {
                        world.begin(Call::Leaving(RoomRemovalPolicy::Immediately))
                    });
                    step("expire begins", &|world| {
                        let unsettled = world
                            .row
                            .as_ref()
                            .is_some_and(RoomLifecycleState::has_unsettled_removal);
                        if unsettled {
                            Call::Settling
                        } else {
                            Call::Sweeping
                        }
                    });
                }
                Call::Joining => {
                    step("join commits", &|world| {
                        world.members += 1;
                        Call::Joined
                    });
                    step("join is rejected", &|_| Call::Finishing(None));
                }
                Call::Joined => step("join clears the deadline", &|world| {
                    world.run(Transition::ClearExpiration);
                    Call::Finishing(None)
                }),
                Call::Leaving(policy) => {
                    let fewest = match policy {
                        RoomRemovalPolicy::AfterGrace => self.members.saturating_sub(1),
                        RoomRemovalPolicy::Immediately => 0,
                    };
                    for remaining in fewest..=self.members {
                        step("departure commits", &|world| {
                            world.members = remaining;
                            Call::Finishing(Some(policy))
                        });
                    }
                }
                Call::Finishing(policy) => {
                    step("lease finishes", &|world| {
                        world.finish(policy).map_or(Call::Done, |_| Call::Removing)
                    });
                }
                Call::Settling => step("reaper settles", &|world| {
                    if world.run(Transition::Begin).is_some() {
                        world.finish(None);
                    }
                    Call::Sweeping
                }),
                Call::Sweeping => step("reaper sweeps", &|world| {
                    if world.run(Transition::Claim).is_some() {
                        world.row = None;
                    }
                    Call::Done
                }),
                Call::Removing => {
                    step("row is removed", &|world| {
                        // Preserve replacement entries created after expiry checks.
                        world
                            .row
                            .take_if(|gate| gate.phase == RoomLifecyclePhase::Closing);
                        Call::Done
                    });
                    step("removal is cancelled", &|_| Call::Done);
                }
                Call::Done => {}
            }
            if call.holds_lease() && call != Call::Joined {
                step("lease drops", &|world| {
                    world.run(Transition::Abandon);
                    Call::Done
                });
            }
        }
        successors
    }

    /// Returns the first violated rule.
    ///
    /// - Open gates accept work and match the active lease count.
    /// - Members and active leases retain their directory entry.
    /// - Occupied rooms must be `Alive`, except between join commit and deadline
    ///   clearing.
    /// - Without active leases, expiry removes empty rooms and preserves
    ///   occupied rooms.
    fn violation(&self) -> Option<&'static str> {
        if self.broken.is_some() {
            return self.broken;
        }
        let leases = self.calls.iter().filter(|call| call.holds_lease()).count();
        let occupied = self.members > 0;
        let Some(gate) = &self.row else {
            return (occupied || leases > 0).then_some("a removed room had members or leases");
        };
        let rules = [
            (
                gate.active_mutations != leases,
                "the gate miscounts the leases held",
            ),
            (
                occupied
                    && gate.phase != RoomLifecyclePhase::Alive
                    && !self.calls.contains(&Call::Joined),
                "an occupied room is closing or holds a deadline",
            ),
            (
                leases == 0 && support::is_reaped(gate.clone(), occupied) == occupied,
                "the reaper would keep an empty room or remove an occupied one",
            ),
        ];
        rules
            .into_iter()
            .find_map(|(broken, rule)| broken.then_some(rule))
    }

    fn serve(&mut self) -> Call {
        if self.row.is_some() {
            self.run(Transition::Renew);
        } else {
            self.row = Some(RoomLifecycleState::new(
                support::TTL,
                self.departure_grace,
                support::NOW,
            ));
        }
        Call::Done
    }

    fn begin(&mut self, admitted: Call) -> Call {
        if self.run(Transition::Begin).is_some() {
            return admitted;
        }
        if self
            .row
            .as_ref()
            .is_some_and(|gate| gate.phase != RoomLifecyclePhase::Closing)
        {
            self.broken = Some("an open gate refused work");
        }
        Call::Done
    }

    fn finish(&mut self, on_empty: Option<RoomRemovalPolicy>) -> Option<Outcome> {
        self.run(Transition::Finish {
            on_empty,
            room_is_empty: self.members == 0,
        })
    }

    /// Runs production transitions and compares results with [`Model::apply`].
    fn run(&mut self, transition: Transition) -> Option<Outcome> {
        let gate = self.row.as_mut()?;
        let now = if transition == Transition::Claim {
            Duration::MAX
        } else {
            support::NOW
        };
        let before = Model::snapshot(gate);
        let outcome = transition.run(gate, now);
        if !before.valid()
            || !before.permits(transition)
            || (Model::snapshot(gate), outcome) != before.apply(transition, now)
        {
            self.broken = Some("the gate left its reference model");
        }
        outcome
    }
}

#[cfg(any(test, doc))]
impl Call {
    const fn holds_lease(self) -> bool {
        match self {
            Self::Joining | Self::Joined | Self::Leaving(_) | Self::Finishing(_) => true,
            Self::Waiting | Self::Settling | Self::Sweeping | Self::Removing | Self::Done => false,
        }
    }
}

#[doc(hidden)]
mod support {
    use std::time::Duration;

    use super::RoomLifecycleState;
    #[cfg(any(test, doc))]
    use super::{Call, World};
    #[cfg(any(kani, doc, specs))]
    use super::{ExpiryReason, Model, Outcome, RoomLifecyclePhase, RoomRemovalPolicy, Transition};
    #[cfg(all(not(kani), any(doc, specs)))]
    use crate::kani_stub as kani;

    #[cfg(any(test, doc))]
    pub(super) const NOW: Duration = Duration::ZERO;
    #[cfg(any(test, doc))]
    pub(super) const TTL: Duration = Duration::from_secs(1);

    #[cfg(any(test, doc))]
    pub(super) struct Visit {
        pub(super) world: World,
        // Previous visit index, call index and transition label.
        pub(super) cause: Option<(usize, usize, &'static str)>,
    }

    #[cfg(any(test, doc))]
    pub(super) fn initial_visits() -> Vec<Visit> {
        [(Duration::ZERO, 0), (Duration::ZERO, 1), (TTL, 0), (TTL, 1)]
            .into_iter()
            .map(|(departure_grace, members)| {
                let mut gate = RoomLifecycleState::new(TTL, departure_grace, NOW);
                if members > 0 {
                    gate.clear_expiration();
                }
                Visit {
                    world: World {
                        row: Some(gate),
                        members,
                        calls: [Call::Waiting; 3],
                        departure_grace,
                        broken: None,
                    },
                    cause: None,
                }
            })
            .collect()
    }

    #[cfg(any(test, doc))]
    pub(super) fn trace(visits: &[Visit]) -> String {
        let mut lines = Vec::new();
        let mut cursor = visits.last();
        while let Some(visit) = cursor {
            let step = visit.cause.map_or_else(
                || String::from("start"),
                |(_, call, step)| format!("call {call}: {step}"),
            );
            lines.push(format!(
                "{step}\n    members={} row={:?}",
                visit.world.members, visit.world.row
            ));
            cursor = visit.cause.and_then(|(previous, ..)| visits.get(previous));
        }
        lines.reverse();
        lines.join("\n")
    }

    // Expiry check with elapsed deadlines.
    #[cfg(any(test, doc))]
    pub(super) fn is_reaped(mut gate: RoomLifecycleState<Duration>, occupied: bool) -> bool {
        if gate.has_unsettled_removal() && gate.begin().is_some() {
            gate.finish(None, !occupied, NOW);
        }
        gate.claim_expired(Duration::MAX).is_some()
    }

    #[cfg(any(kani, doc, specs))]
    pub(super) fn arbitrary_gate() -> RoomLifecycleState<Duration> {
        RoomLifecycleState {
            active_mutations: kani::any(),
            pending_removal: arbitrary_policy(),
            reservation_ttl: kani::any(),
            departure_grace: kani::any(),
            phase: match kani::any::<u8>() {
                0 => RoomLifecyclePhase::Reservation {
                    expires_at: kani::any(),
                },
                1 => RoomLifecyclePhase::Alive,
                2 => RoomLifecyclePhase::Grace {
                    expires_at: kani::any(),
                },
                _ => RoomLifecyclePhase::Closing,
            },
        }
    }

    #[cfg(any(kani, doc, specs))]
    pub(super) fn arbitrary_transition() -> Transition {
        match kani::any::<u8>() {
            0 => Transition::Renew,
            1 => Transition::Begin,
            2 => Transition::ClearExpiration,
            3 => Transition::Finish {
                on_empty: arbitrary_policy(),
                room_is_empty: kani::any(),
            },
            4 => Transition::Abandon,
            _ => Transition::Claim,
        }
    }

    #[cfg(any(kani, doc, specs))]
    fn arbitrary_policy() -> Option<RoomRemovalPolicy> {
        match kani::any::<u8>() {
            0 => None,
            1 => Some(RoomRemovalPolicy::AfterGrace),
            _ => Some(RoomRemovalPolicy::Immediately),
        }
    }

    #[cfg(any(kani, doc, specs))]
    pub(super) fn cover_transitions(
        before: Model,
        after: Model,
        transition: Transition,
        outcome: Option<Outcome>,
        now: Duration,
    ) {
        let begins = transition == Transition::Begin;
        let finishes = matches!(transition, Transition::Finish { .. });
        let closing = before.phase == RoomLifecyclePhase::Closing;
        let armed = matches!(after.phase, RoomLifecyclePhase::Grace { .. })
            && before.phase == RoomLifecyclePhase::Alive;
        kani::cover(
            begins
                && before.request == Some(RoomRemovalPolicy::Immediately)
                && outcome == Some(Outcome::Admitted),
            "admission while immediate removal is requested",
        );
        kani::cover(begins && closing, "refusal by a closing gate");
        kani::cover(
            begins && !closing && outcome.is_none(),
            "refusal by an exhausted lease count",
        );
        kani::cover(
            transition == Transition::Renew
                && matches!(before.phase, RoomLifecyclePhase::Grace { .. })
                && before.request.is_some(),
            "renewal keeps a removal request",
        );
        kani::cover(
            transition == Transition::ClearExpiration
                && matches!(before.phase, RoomLifecyclePhase::Grace { .. }),
            "join during a departure grace",
        );
        kani::cover(finishes && armed, "last lease arms a departure grace");
        kani::cover(
            finishes
                && outcome == Some(Outcome::RemovalClaimed)
                && !before.departure_grace.is_zero(),
            "last lease applies immediate removal",
        );
        kani::cover(
            matches!(
                transition,
                Transition::Finish { on_empty, .. }
                    if before.request.max(on_empty) == Some(RoomRemovalPolicy::AfterGrace)
            ) && outcome == Some(Outcome::RemovalClaimed)
                && before.phase == RoomLifecyclePhase::Alive
                && before.departure_grace.is_zero(),
            "zero grace removes the room at once",
        );
        kani::cover(
            finishes && after.leases > 0 && before.request.is_none() && after.request.is_some(),
            "removal request waits for other leases",
        );
        kani::cover(
            finishes && after.leases > 0 && before.request.is_some() && after.request.is_none(),
            "occupied room voids a removal request",
        );
        kani::cover(
            transition == Transition::Abandon
                && after.leases == 0
                && before.request.is_none()
                && after.request.is_some(),
            "dropped last lease requests removal",
        );
        kani::cover(
            outcome == Some(Outcome::Expired(ExpiryReason::ReservationLapsed)),
            "lapsed reservation",
        );
        kani::cover(
            outcome == Some(Outcome::Expired(ExpiryReason::GraceElapsed)),
            "elapsed departure grace",
        );
        kani::cover(
            outcome == Some(Outcome::Expired(ExpiryReason::AlreadyClosing)),
            "expiry finishes a claimed removal",
        );
        kani::cover(
            transition == Transition::Claim
                && matches!(
                    before.phase,
                    RoomLifecyclePhase::Reservation { expires_at }
                        | RoomLifecyclePhase::Grace { expires_at }
                        if expires_at <= now
                )
                && before.leases > 0
                && outcome.is_none(),
            "expiry waits for a held lease",
        );
    }
}
