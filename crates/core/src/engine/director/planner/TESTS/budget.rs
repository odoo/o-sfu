//! Receiver video budget: overload fitting, download limits and demand under
//! constrained bandwidth.

use std::time::Duration;

use o_sfu_model::VideoLayoutIntent;

use super::{CAMERA, Ladder, Plan, Room, SPEAKER_LEVEL_DBOV, THREE_LAYER_CAMERA};
use crate::{
    Bitrate, RoomMediaLimits, VideoAdaptationTuning,
    engine::{
        director::{allocation::RouteAllocation, planner::VideoRouteTransition},
        source_model::{PolicyPauseReason, test_support::TestSourceKind},
    },
};

/// Spacing of `apply_policy_turns`, equal to both default dwells.
const TURN_INTERVAL: Duration = Duration::from_millis(750);

const BUDGET_PRESSURE: Option<PolicyPauseReason> = Some(PolicyPauseReason::BudgetPressure);

/// `test_simulcast_video_rtp_parameters` with a `mid` copy of the floor layer.
const REPEATED_FLOOR_CAMERA: Ladder =
    Ladder::Simulcast(&[("lo", Some(150)), ("mid", Some(150)), ("hi", Some(900))]);

/// Tuning whose multiparty threshold no fixture room reaches. Every route
/// targets its top layer, so only aggregate overload fitting steps it down.
fn top_layer_tuning() -> VideoAdaptationTuning {
    VideoAdaptationTuning::try_new(99, 2, TURN_INTERVAL, TURN_INTERVAL, 0, Bitrate::zero())
        .expect("valid tuning should build")
}

/// `apply_policy_turns`: `count` turns with `kbps` of `receiver` bandwidth,
/// advancing the clock after each. Returns the last plan.
fn bandwidth_turns(room: &mut Room, receiver: i64, kbps: u64, count: usize) -> Plan {
    room.user(receiver).bandwidth = Some(Bitrate::from_kbps(kbps));
    let mut last = None;
    for _ in 0..count {
        last = Some(room.turn());
        room.now += TURN_INTERVAL;
    }
    last.expect("at least one policy turn should run")
}

/// Checks the receiver budget a plan commits for `bandwidth_kbps`.
fn assert_budget(plan: &Plan, bandwidth_kbps: u64, active_routes: usize, selected_kbps: u64) {
    let budget = plan.receiver(2).allocation.budget();
    let bandwidth = Some(Bitrate::from_kbps(bandwidth_kbps));
    assert_eq!(
        budget.latest_receiver_bandwidth(),
        bandwidth,
        "{bandwidth_kbps} kbps"
    );
    assert_eq!(
        budget.selected_video_budget(),
        bandwidth,
        "{bandwidth_kbps} kbps"
    );
    assert_eq!(
        budget.active_video_route_count(),
        active_routes,
        "{bandwidth_kbps} kbps"
    );
    assert_eq!(
        budget.selected_video_bitrate(),
        Bitrate::from_kbps(selected_kbps),
        "{bandwidth_kbps} kbps"
    );
}

#[test]
fn overload_steps_the_hidden_route_before_the_visible_thumbnail() {
    struct Case {
        name: &'static str,
        kbps: u64,
        hidden_rid: &'static str,
        thumbnail_rid: &'static str,
        thumbnail_transition: Option<VideoRouteTransition>,
        thumbnail_estimated_kbps: Option<u64>,
        selected_kbps: u64,
    }
    let cases = [
        Case {
            name: "one step on the hidden route fits",
            kbps: 1_350,
            hidden_rid: "mid",
            thumbnail_rid: "hi",
            thumbnail_transition: None,
            thumbnail_estimated_kbps: None,
            selected_kbps: 1_350,
        },
        Case {
            name: "hidden route reaches its floor before the thumbnail steps",
            kbps: 900,
            hidden_rid: "lo",
            thumbnail_rid: "mid",
            thumbnail_transition: Some(VideoRouteTransition::Degraded),
            thumbnail_estimated_kbps: Some(450),
            selected_kbps: 600,
        },
    ];
    for case in cases {
        let name = case.name;
        let mut room = Room::new(&[1, 2, 3]);
        room.tuning = top_layer_tuning();
        let hidden = room.publish(1, TestSourceKind::ScalableVideo, THREE_LAYER_CAMERA);
        let thumbnail = room.publish(3, TestSourceKind::ScalableVideo, THREE_LAYER_CAMERA);
        room.subscription(2, hidden).layout = Some(VideoLayoutIntent::Hidden);
        room.turn();

        let plan = bandwidth_turns(&mut room, 2, case.kbps, 1);

        assert_eq!(
            room.selected_rid(&plan, 2, hidden),
            Some(case.hidden_rid),
            "{name}"
        );
        assert_eq!(
            plan.route(2, hidden).transition,
            Some(VideoRouteTransition::Degraded),
            "{name}"
        );
        let route = plan.route(2, thumbnail);
        assert_eq!(
            room.selected_rid(&plan, 2, thumbnail),
            Some(case.thumbnail_rid),
            "{name}"
        );
        assert_eq!(route.transition, case.thumbnail_transition, "{name}");
        assert_eq!(
            route.selected_estimated_bitrate,
            case.thumbnail_estimated_kbps.map(Bitrate::from_kbps),
            "{name}"
        );
        assert_budget(&plan, case.kbps, 2, case.selected_kbps);
    }
}

#[test]
fn aggregate_pressure_uses_intermediate_quality_before_pausing_thumbnails() {
    for (name, layout) in [
        ("pinned", Some(VideoLayoutIntent::Pinned)),
        ("featured", Some(VideoLayoutIntent::Featured)),
        ("active speaker", None),
    ] {
        let mut room = Room::new(&[1, 2, 3]);
        let important = room.publish(1, TestSourceKind::ScalableVideo, THREE_LAYER_CAMERA);
        let thumbnail = room.publish(3, TestSourceKind::ScalableVideo, CAMERA);
        if let Some(layout) = layout {
            room.subscription(2, important).layout = Some(layout);
        } else {
            let audio = room.publish(1, TestSourceKind::AudioDetector, Ladder::Single);
            let observed_at = room.now;
            room.speak(audio, observed_at, Some(SPEAKER_LEVEL_DBOV));
        }
        room.settle_upgrades();
        let now = room.now;

        // Each important route can afford hi alone. Only the aggregate pass can
        // trade it for mid and keep the thumbnail within this receiver budget.
        let plan = bandwidth_turns(&mut room, 2, 900, 1);
        assert_eq!(
            room.selected_rid(&plan, 2, important),
            Some("mid"),
            "{name}"
        );
        assert_eq!(room.selected_rid(&plan, 2, thumbnail), Some("lo"), "{name}");
        let receiver = plan.receiver(2);
        assert_eq!(
            receiver.allocation.budget().selected_video_bitrate(),
            Bitrate::from_kbps(600),
            "{name}"
        );
        assert_eq!(receiver.allocation.soft_pause_deadline(), None, "{name}");
        assert_eq!(receiver.bwe_target, Bitrate::from_kbps(1_800), "{name}");

        room.now = now;
        let plan = bandwidth_turns(&mut room, 2, 550, 1);
        assert_eq!(
            room.selected_rid(&plan, 2, important),
            Some("mid"),
            "{name}: grace"
        );
        assert_eq!(
            plan.receiver(2).allocation.soft_pause_deadline(),
            Some(now + TURN_INTERVAL),
            "{name}: grace"
        );

        let plan = bandwidth_turns(&mut room, 2, 550, 1);
        assert_eq!(
            room.selected_rid(&plan, 2, important),
            Some("mid"),
            "{name}: pause"
        );
        assert_eq!(
            plan.pause_reason(2, thumbnail),
            BUDGET_PRESSURE,
            "{name}: pause"
        );

        // Floor protection belongs only to aggregate fitting. A receiver that
        // cannot afford mid still selects lo through its per-route budget.
        room.now = now + TURN_INTERVAL + Duration::from_millis(1);
        let plan = bandwidth_turns(&mut room, 2, 300, 1);
        assert_eq!(
            room.selected_rid(&plan, 2, important),
            Some("lo"),
            "{name}: 300 kbps"
        );
    }
}

#[test]
fn aggregate_pressure_preserves_pinned_quality_without_an_intermediate_bitrate() {
    for (name, ladder) in [
        ("two layers", CAMERA),
        ("repeated floor", REPEATED_FLOOR_CAMERA),
    ] {
        let mut room = Room::new(&[1, 2, 3]);
        let pinned = room.publish(1, TestSourceKind::ScalableVideo, ladder);
        let thumbnail = room.publish(3, TestSourceKind::ScalableVideo, CAMERA);
        room.subscription(2, pinned).layout = Some(VideoLayoutIntent::Pinned);
        room.settle_upgrades();

        let grace = bandwidth_turns(&mut room, 2, 900, 1);
        assert_eq!(
            room.selected_rid(&grace, 2, pinned),
            Some("hi"),
            "{name}: grace"
        );

        let paused = bandwidth_turns(&mut room, 2, 900, 1);
        assert_eq!(
            room.selected_rid(&paused, 2, pinned),
            Some("hi"),
            "{name}: pause"
        );
        assert_eq!(
            paused.pause_reason(2, thumbnail),
            BUDGET_PRESSURE,
            "{name}: pause"
        );
    }
}

/// A ridless route has no cheaper layer, so pressure pauses it only after the
/// soft-pause dwell. A pinned route restarts that dwell after a recovery.
#[test]
fn ridless_video_pauses_after_the_soft_pause_dwell() {
    /// Name, source kind, layout and turns as (kbps, elapsed ms).
    type Case = (
        &'static str,
        TestSourceKind,
        Option<VideoLayoutIntent>,
        &'static [(u64, u64)],
    );
    let cases: [Case; 2] = [
        (
            "pinned scalable video",
            TestSourceKind::ScalableVideo,
            Some(VideoLayoutIntent::Pinned),
            &[(1_000, 0), (1_000, 750), (0, 751), (0, 1_501)],
        ),
        (
            "readable video",
            TestSourceKind::ReadableVideo,
            None,
            &[(0, 0), (0, 750)],
        ),
    ];
    for (name, kind, layout, turns) in cases {
        let mut room = Room::new(&[1, 2]);
        let video = room.publish(1, kind, Ladder::Single);
        room.subscription(2, video).layout = layout;
        room.source(video).bitrate = Some(Bitrate::from_kbps(500));
        let start = room.now;
        for (index, &(kbps, elapsed_ms)) in turns.iter().enumerate() {
            room.now = start + Duration::from_millis(elapsed_ms);
            room.user(2).bandwidth = Some(Bitrate::from_kbps(kbps));
            let plan = room.turn();
            let expected = (index + 1 == turns.len()).then_some(PolicyPauseReason::BudgetPressure);
            assert_eq!(
                plan.pause_reason(2, video),
                expected,
                "{name}: {kbps} kbps at {elapsed_ms} ms"
            );
        }
    }
}

#[test]
fn video_download_limit_pauses_the_lowest_ranked_receiver_routes() {
    struct Case {
        name: &'static str,
        users: &'static [i64],
        publishers: &'static [i64],
        speaker: i64,
        /// Camera routes as (receiver, publisher).
        paused: &'static [(i64, i64)],
        delivered: &'static [(i64, i64)],
    }
    let cases = [
        Case {
            name: "one route beyond the limit",
            users: &[1, 2, 3],
            publishers: &[1, 3],
            speaker: 3,
            paused: &[(2, 1)],
            delivered: &[(2, 3), (1, 3), (3, 1)],
        },
        Case {
            name: "every route beyond the limit",
            users: &[1, 2, 3, 4],
            publishers: &[1, 3, 4],
            speaker: 4,
            paused: &[(2, 1), (2, 3)],
            delivered: &[(2, 4)],
        },
    ];
    for case in cases {
        let name = case.name;
        let mut room = Room::new(case.users);
        room.media_limits =
            RoomMediaLimits::try_new(4, 1).expect("valid media limits should build");
        let mut cameras = Vec::new();
        for &publisher in case.publishers {
            let (audio, camera) = room.publish_audio_and_camera(publisher);
            cameras.push((publisher, camera));
            if publisher == case.speaker {
                let observed_at = room.now;
                room.speak(audio, observed_at, Some(SPEAKER_LEVEL_DBOV));
            }
        }
        let camera = |owner: i64| {
            cameras
                .iter()
                .find(|(publisher, _)| *publisher == owner)
                .map(|(_, camera)| *camera)
                .expect("publisher should have a camera")
        };

        let plan = room.settle_upgrades();

        for &(receiver, publisher) in case.paused {
            assert_eq!(
                plan.pause_reason(receiver, camera(publisher)),
                Some(PolicyPauseReason::VideoDownloadLimit),
                "{name}: receiver {receiver} of camera {publisher}"
            );
        }
        for &(receiver, publisher) in case.delivered {
            assert_eq!(
                plan.pause_reason(receiver, camera(publisher)),
                None,
                "{name}: receiver {receiver} of camera {publisher}"
            );
        }
        let receiver = plan.receiver(2);
        assert_eq!(
            receiver.bwe_target,
            receiver.allocation.budget().selected_video_bitrate(),
            "{name}: BWE target"
        );
    }
}

#[test]
fn replacing_a_pause_reason_is_not_a_new_pause_transition() {
    let mut room = Room::new(&[1, 2, 3]);
    room.media_limits = RoomMediaLimits::try_new(4, 1).expect("valid media limits should build");
    let (_, limited) = room.publish_audio_and_camera(1);
    let (_, pinned) = room.publish_audio_and_camera(3);
    room.subscription(2, pinned).layout = Some(VideoLayoutIntent::Pinned);
    room.settle_upgrades();
    let selector = room.subscription(2, limited).allocation.selector();
    room.subscription(2, limited).allocation = RouteAllocation {
        selector,
        pause_reason: BUDGET_PRESSURE,
    };

    let plan = room.turn();

    assert_eq!(
        plan.pause_reason(2, limited),
        Some(PolicyPauseReason::VideoDownloadLimit)
    );
    assert!(
        plan.inner
            .routes
            .iter()
            .all(|route| route.transition.is_none()),
        "no route should report a transition: {:?}",
        plan.inner.routes
    );
}

#[test]
fn constrained_bandwidth_preserves_demand_for_two_paused_routes() {
    let mut room = Room::new(&[1, 2, 3]);
    let cameras = [
        room.publish(1, TestSourceKind::ScalableVideo, THREE_LAYER_CAMERA),
        room.publish(3, TestSourceKind::ScalableVideo, THREE_LAYER_CAMERA),
    ];
    room.turn();
    bandwidth_turns(&mut room, 2, 10_000, 2);

    let constrained = bandwidth_turns(&mut room, 2, 100, 2);
    for camera in cameras {
        assert_eq!(constrained.pause_reason(2, camera), BUDGET_PRESSURE);
    }
    let receiver = constrained.receiver(2);
    assert_eq!(
        receiver.allocation.budget().selected_video_bitrate(),
        Bitrate::zero()
    );
    assert_eq!(receiver.bwe_target, Bitrate::from_kbps(1_800));

    let recovered = bandwidth_turns(&mut room, 2, 300, 2);
    for camera in cameras {
        assert_eq!(room.selected_rid(&recovered, 2, camera), Some("lo"));
        assert_eq!(recovered.pause_reason(2, camera), None);
    }
    assert_eq!(recovered.receiver(2).bwe_target, Bitrate::from_kbps(1_800));
}
