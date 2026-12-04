//! Dwell timelines: soft-pause grace, upgrade holds and the wakeups a plan
//! proposes.

use std::time::{Duration, Instant};

use o_sfu_model::VideoLayoutIntent;

use self::Route::{Downsteps, Pauses, Resumes, Sends, StaysPaused};
use super::{CAMERA, Plan, Room, SPEAKER_LEVEL_DBOV, THREE_LAYER_CAMERA};
use crate::{
    Bitrate,
    engine::{
        director::{allocation::PendingUpgrade, planner::VideoRouteTransition},
        source_model::{
            PolicyPauseReason::{self, BudgetPressure},
            PublishedSourceId,
            test_support::TestSourceKind,
        },
    },
};

const RECEIVER: i64 = 2;

/// What one turn plans for a video route of a receiver.
#[derive(Debug, Clone, Copy)]
enum Route {
    /// Delivers the RID without a transition.
    Sends(&'static str),
    /// Delivers a cheaper RID than the committed one.
    Downsteps(&'static str),
    /// Delivers the RID again and clears the pause reason.
    Resumes(&'static str, PolicyPauseReason),
    /// Pauses for the reason in this turn.
    Pauses(PolicyPauseReason),
    /// Stays paused for the reason without a transition.
    StaysPaused(PolicyPauseReason),
}

/// One committed turn of a timeline and what receiver 2 must get from it.
#[derive(Debug, Clone, Copy)]
struct Turn {
    at_ms: u64,
    kbps: u64,
    /// Expected route of each watched source, in watch order.
    routes: &'static [Route],
    /// Upgrade hold of the first watched route as its target RID and deadline.
    hold: Option<(&'static str, u64)>,
    soft_pause_ms: Option<u64>,
    wakeup_ms: Option<u64>,
}

impl Turn {
    const fn at(at_ms: u64, kbps: u64, routes: &'static [Route]) -> Self {
        Self {
            at_ms,
            kbps,
            routes,
            hold: None,
            soft_pause_ms: None,
            wakeup_ms: None,
        }
    }

    const fn hold(mut self, rid: &'static str, deadline_ms: u64) -> Self {
        self.hold = Some((rid, deadline_ms));
        self
    }

    const fn soft_pause(mut self, deadline_ms: u64) -> Self {
        self.soft_pause_ms = Some(deadline_ms);
        self
    }

    const fn wakeup(mut self, deadline_ms: u64) -> Self {
        self.wakeup_ms = Some(deadline_ms);
        self
    }
}

fn at(start: Instant, at_ms: u64) -> Instant {
    start + Duration::from_millis(at_ms)
}

fn after(start: Instant, at_ms: Option<u64>) -> Option<Instant> {
    at_ms.map(|at_ms| at(start, at_ms))
}

/// Runs a turn `at_ms` after `start` while receiver 2 estimates `kbps`.
fn turn_at(room: &mut Room, start: Instant, at_ms: u64, kbps: u64) -> Plan {
    room.now = at(start, at_ms);
    room.user(RECEIVER).bandwidth = Some(Bitrate::from_kbps(kbps));
    room.turn()
}

fn upgrade_hold(
    room: &Room,
    source: PublishedSourceId,
    start: Instant,
    (rid, deadline_ms): (&str, u64),
) -> PendingUpgrade {
    PendingUpgrade {
        selector: room.selector(source, rid),
        deadline: at(start, deadline_ms),
    }
}

fn assert_route(
    room: &Room,
    plan: &Plan,
    receiver: i64,
    source: PublishedSourceId,
    expected: Route,
    context: &str,
) {
    let route = plan.route(receiver, source);
    let (rid, pause_reason, transition) = match expected {
        Sends(rid) => (Some(rid), None, None),
        Downsteps(rid) => (Some(rid), None, Some(VideoRouteTransition::Degraded)),
        Resumes(rid, cleared_reason) => (
            Some(rid),
            None,
            Some(VideoRouteTransition::Resumed { cleared_reason }),
        ),
        Pauses(reason) => (
            None,
            Some(reason),
            Some(VideoRouteTransition::Paused { reason }),
        ),
        StaysPaused(reason) => (None, Some(reason), None),
    };
    assert_eq!(
        route.allocation.pause_reason(),
        pause_reason,
        "{context}: pause reason"
    );
    if let Some(rid) = rid {
        assert_eq!(
            room.rid(source, route.allocation.selector()),
            Some(rid),
            "{context}: selected RID"
        );
    }
    assert_eq!(route.transition, transition, "{context}: route transition");
}

/// Runs `turn` and checks the routes of receiver 2 to `watched` sources.
fn check_turn(
    room: &mut Room,
    start: Instant,
    watched: &[(&str, PublishedSourceId)],
    turn: Turn,
    name: &str,
) {
    let context = format!("{name}: turn at {} ms with {} kbps", turn.at_ms, turn.kbps);
    assert_eq!(
        watched.len(),
        turn.routes.len(),
        "{context}: watched routes"
    );
    let plan = turn_at(room, start, turn.at_ms, turn.kbps);
    let room = &*room;
    for (&(label, source), &expected) in watched.iter().zip(turn.routes) {
        assert_route(
            room,
            &plan,
            RECEIVER,
            source,
            expected,
            &format!("{context}, {label}"),
        );
    }
    if let Some(&(label, source)) = watched.first() {
        let expected = turn
            .hold
            .map(|hold| upgrade_hold(room, source, start, hold));
        assert_eq!(
            plan.route(RECEIVER, source).pending_upgrade,
            expected,
            "{context}, {label}: upgrade hold"
        );
    }
    let receiver = plan.receiver(RECEIVER);
    assert_eq!(
        receiver.allocation.soft_pause_deadline(),
        after(start, turn.soft_pause_ms),
        "{context}: soft-pause deadline"
    );
    assert_eq!(
        receiver.next_deadline,
        after(start, turn.wakeup_ms),
        "{context}: wakeup"
    );
}

/// A step of a timeline where the `lo` floors of the cameras of users 1 and
/// 3 do not fit receiver 2 together.
#[derive(Debug, Clone, Copy)]
enum Step {
    /// User 3 starts speaking, which ranks its camera above the one of user 1.
    User3Speaks,
    /// Drops the committed soft-pause deadline and keeps every committed route.
    ForgetSoftPauseDeadline,
    Turn(Turn),
}

const BOTH_LO: &[Route] = &[Sends("lo"), Sends("lo")];

const SPEAKER_ROTATION: &[Step] = &[
    Step::Turn(Turn::at(0, 200, BOTH_LO).soft_pause(750).wakeup(750)),
    Step::User3Speaks,
    Step::Turn(Turn::at(749, 200, BOTH_LO).soft_pause(750).wakeup(750)),
    Step::Turn(Turn::at(750, 200, &[Pauses(BudgetPressure), Sends("lo")]).soft_pause(750)),
];

const UNCHANGED_FLOORS: &[Step] = &[
    Step::Turn(Turn::at(0, 200, BOTH_LO).soft_pause(750).wakeup(750)),
    Step::ForgetSoftPauseDeadline,
    // Pressure arms again without changing any route.
    Step::Turn(Turn::at(0, 200, BOTH_LO).soft_pause(750).wakeup(750)),
    Step::Turn(Turn::at(300, 400, BOTH_LO)),
    Step::Turn(Turn::at(400, 200, BOTH_LO).soft_pause(1150).wakeup(1150)),
    Step::Turn(Turn::at(1149, 200, BOTH_LO).soft_pause(1150).wakeup(1150)),
    Step::Turn(Turn::at(1150, 200, &[Sends("lo"), Pauses(BudgetPressure)]).soft_pause(1150)),
];

#[test]
fn two_thumbnails_under_pressure_keep_one_soft_pause_deadline() {
    let cases = [
        (
            "speaker rotation changes the victim, not the deadline",
            SPEAKER_ROTATION,
        ),
        (
            "pressure at unchanged floors arms and recovery restarts the full dwell",
            UNCHANGED_FLOORS,
        ),
    ];
    for (name, steps) in cases {
        let mut room = Room::new(&[1, 2, 3]);
        let (_, first_camera) = room.publish_audio_and_camera(1);
        let (third_audio, third_camera) = room.publish_audio_and_camera(3);
        let watched = [
            ("camera of user 1", first_camera),
            ("camera of user 3", third_camera),
        ];
        let start = room.now;
        for &step in steps {
            match step {
                Step::User3Speaks => {
                    let observed_at = room.now;
                    room.speak(third_audio, observed_at, Some(SPEAKER_LEVEL_DBOV));
                }
                Step::ForgetSoftPauseDeadline => {
                    room.user(RECEIVER).allocation.soft_pause_deadline = None;
                }
                Step::Turn(turn) => check_turn(&mut room, start, &watched, turn, name),
            }
        }
    }
}

/// Builds a room and returns the source receiver 2 watches.
type Setup = fn() -> (Room, PublishedSourceId);

/// Receiver 2 pins the three-layer camera of user 1. User 3 does not
/// subscribe to it.
fn pinned_three_layer_camera() -> (Room, PublishedSourceId) {
    let mut room = Room::new(&[1, 2, 3]);
    let camera = room.publish(1, TestSourceKind::ScalableVideo, THREE_LAYER_CAMERA);
    room.subscription(3, camera).active = false;
    room.subscription(RECEIVER, camera).layout = Some(VideoLayoutIntent::Pinned);
    (room, camera)
}

fn two_party_three_layer_camera() -> (Room, PublishedSourceId) {
    let mut room = Room::new(&[1, 2]);
    let camera = room.publish(1, TestSourceKind::ScalableVideo, THREE_LAYER_CAMERA);
    (room, camera)
}

fn two_party_readable_video() -> (Room, PublishedSourceId) {
    let mut room = Room::new(&[1, 2]);
    let video = room.publish(1, TestSourceKind::ReadableVideo, CAMERA);
    (room, video)
}

const EXACT_UPGRADE_TARGET: &[Turn] = &[
    Turn::at(0, 150, &[Sends("lo")]),
    Turn::at(0, 450, &[Sends("lo")])
        .hold("mid", 750)
        .wakeup(750),
    // A different exact target restarts the full dwell.
    Turn::at(400, 900, &[Sends("lo")])
        .hold("hi", 1150)
        .wakeup(1150),
    Turn::at(1149, 900, &[Sends("lo")])
        .hold("hi", 1150)
        .wakeup(1150),
    Turn::at(1150, 900, &[Sends("hi")]),
];

// Probing keeps the pinned demand while pressure pauses the route, and both
// the resume and the later upgrade wait for the upgrade dwell.
const CONSTRAINED_PINNED: &[Turn] = &[
    Turn::at(0, 10_000, &[Sends("hi")]),
    Turn::at(750, 100, &[Downsteps("lo")])
        .soft_pause(1500)
        .wakeup(1500),
    Turn::at(1500, 100, &[Pauses(BudgetPressure)]).soft_pause(1500),
    Turn::at(2250, 90, &[StaysPaused(BudgetPressure)]).soft_pause(1500),
    Turn::at(3000, 200, &[StaysPaused(BudgetPressure)])
        .hold("lo", 3750)
        .wakeup(3750),
    Turn::at(3750, 200, &[Resumes("lo", BudgetPressure)]),
    Turn::at(4500, 450, &[Sends("lo")])
        .hold("mid", 5250)
        .wakeup(5250),
    Turn::at(5250, 450, &[Sends("mid")]),
];

// Two parties always target `hi`, but fitting returns `mid` at 500 kbps.
const FITTED_TARGET: &[Turn] = &[
    Turn::at(0, 500, &[Sends("mid")]),
    Turn::at(749, 500, &[Sends("mid")]),
    Turn::at(750, 500, &[Sends("mid")]),
    Turn::at(1500, 500, &[Sends("mid")]),
];

const READABLE_DETAIL: &[Turn] = &[
    Turn::at(0, 100, &[Sends("hi")]).soft_pause(750).wakeup(750),
    Turn::at(749, 100, &[Sends("hi")])
        .soft_pause(750)
        .wakeup(750),
    Turn::at(750, 100, &[Pauses(BudgetPressure)]).soft_pause(750),
    Turn::at(800, 2000, &[StaysPaused(BudgetPressure)])
        .hold("hi", 1550)
        .wakeup(1550),
    Turn::at(1549, 2000, &[StaysPaused(BudgetPressure)])
        .hold("hi", 1550)
        .wakeup(1550),
    Turn::at(1550, 2000, &[Resumes("hi", BudgetPressure)]),
];

#[test]
fn single_route_dwell_timelines() {
    let cases: [(&str, Setup, &[Turn]); 4] = [
        (
            "an exact upgrade target restarts its dwell",
            pinned_three_layer_camera,
            EXACT_UPGRADE_TARGET,
        ),
        (
            "constrained bandwidth pauses, recovers and upgrades a pinned route",
            pinned_three_layer_camera,
            CONSTRAINED_PINNED,
        ),
        (
            "aggregate fit cancels a pre-fit upgrade target",
            two_party_three_layer_camera,
            FITTED_TARGET,
        ),
        (
            "readable detail holds hi until the pause and resume dwells expire",
            two_party_readable_video,
            READABLE_DETAIL,
        ),
    ];
    for (name, setup, turns) in cases {
        let (mut room, source) = setup();
        let start = room.now;
        for &turn in turns {
            check_turn(&mut room, start, &[("route of user 1", source)], turn, name);
        }
    }
}
