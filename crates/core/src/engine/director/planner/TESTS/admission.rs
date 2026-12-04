//! Source caps, speaker ranking, audio admission, deafness and audio reserve.

use std::{collections::BTreeMap, time::Duration};

use super::{CAMERA, Ladder, Plan, Room, SPEAKER_LEVEL_DBOV};
use crate::{
    Bitrate, RoomMediaLimits,
    engine::source_model::{
        PolicyPauseReason, PublishedSourceId, SourcePolicy,
        test_support::{TestSourceKind, source_publish_intent_for_source},
    },
};

/// Audio detector and simulcast camera of one publisher.
#[derive(Debug, Clone, Copy)]
struct Feeds {
    audio: PublishedSourceId,
    camera: PublishedSourceId,
}

/// Publishes one source and runs the turn the room runs on every publish.
fn publish_and_turn(
    room: &mut Room,
    owner: i64,
    kind: TestSourceKind,
    ladder: Ladder,
) -> PublishedSourceId {
    let source_id = room.publish(owner, kind, ladder);
    room.turn();
    source_id
}

/// Publishes the audio detector then the simulcast camera of each owner.
fn publish_audio_and_cameras(room: &mut Room, owners: &[i64]) -> BTreeMap<i64, Feeds> {
    let mut feeds = BTreeMap::new();
    for &owner in owners {
        let audio = publish_and_turn(room, owner, TestSourceKind::AudioDetector, Ladder::Single);
        let camera = publish_and_turn(room, owner, TestSourceKind::ScalableVideo, CAMERA);
        feeds.insert(owner, Feeds { audio, camera });
    }
    feeds
}

fn publish_audio(room: &mut Room, owner: i64) -> PublishedSourceId {
    publish_and_turn(room, owner, TestSourceKind::AudioDetector, Ladder::Single)
}

fn assert_pause(
    plan: &Plan,
    receiver: i64,
    source_id: PublishedSourceId,
    expected: Option<PolicyPauseReason>,
    context: &str,
) {
    assert_eq!(
        plan.route(receiver, source_id).allocation.pause_reason(),
        expected,
        "{context}: pause reason of receiver {receiver} on {source_id:?}"
    );
}

fn assert_sends(
    room: &Room,
    plan: &Plan,
    receiver: i64,
    source_id: PublishedSourceId,
    rid: &str,
    context: &str,
) {
    let allocation = plan.route(receiver, source_id).allocation;
    assert_eq!(
        allocation.pause_reason(),
        None,
        "{context}: receiver {receiver} should get {source_id:?}"
    );
    assert_eq!(
        room.rid(source_id, allocation.selector()),
        Some(rid),
        "{context}: RID receiver {receiver} gets from {source_id:?}"
    );
}

#[test]
fn two_party_camera_selects_the_highest_layer() {
    let mut room = Room::new(&[1, 2]);
    let camera = room.publish(1, TestSourceKind::ScalableVideo, CAMERA);
    let plan = room.turn();
    let route = plan.route(2, camera);
    assert_eq!(room.rid(camera, route.allocation.selector()), Some("hi"));
    assert_eq!(route.allocation.pause_reason(), None);
    assert_eq!(
        route.transition, None,
        "a first selection is no route change"
    );
    assert!(route.request_keyframe);
    assert_eq!(plan.receiver(2).bwe_target, Bitrate::from_kbps(900));
}

struct CapCase {
    name: &'static str,
    kind: TestSourceKind,
    policy: SourcePolicy,
    ladder: Ladder,
    source_bitrate: Option<Bitrate>,
    rid: Option<&'static str>,
    pause_reason: Option<PolicyPauseReason>,
    bwe_target: Bitrate,
}

fn capped(kind: TestSourceKind, kbps: u64) -> SourcePolicy {
    source_publish_intent_for_source(kind)
        .policy()
        .with_video_bitrate_cap(Bitrate::from_kbps(kbps))
}

#[test]
fn source_bitrate_cap_limits_or_pauses_video_routes() {
    let cases = [
        CapCase {
            name: "cap between layers keeps the layers under it",
            kind: TestSourceKind::ScalableVideo,
            policy: capped(TestSourceKind::ScalableVideo, 200),
            ladder: CAMERA,
            source_bitrate: None,
            rid: Some("lo"),
            pause_reason: None,
            bwe_target: Bitrate::from_kbps(150),
        },
        CapCase {
            name: "cap under every layer pauses",
            kind: TestSourceKind::ScalableVideo,
            policy: capped(TestSourceKind::ScalableVideo, 100),
            ladder: CAMERA,
            source_bitrate: None,
            rid: None,
            pause_reason: Some(PolicyPauseReason::SourceBitrateLimit),
            bwe_target: Bitrate::zero(),
        },
        CapCase {
            name: "cap applies to a source without adaptation",
            kind: TestSourceKind::ScalableVideo,
            policy: SourcePolicy::hidden().with_video_bitrate_cap(Bitrate::from_kbps(200)),
            ladder: CAMERA,
            source_bitrate: None,
            rid: Some("lo"),
            pause_reason: None,
            bwe_target: Bitrate::from_kbps(150),
        },
        CapCase {
            name: "ridless source observed above its cap pauses",
            kind: TestSourceKind::ReadableVideo,
            policy: capped(TestSourceKind::ReadableVideo, 200),
            ladder: Ladder::Single,
            source_bitrate: Some(Bitrate::from_kbps(500)),
            rid: None,
            pause_reason: Some(PolicyPauseReason::SourceBitrateLimit),
            bwe_target: Bitrate::zero(),
        },
    ];
    for case in cases {
        let mut room = Room::new(&[1, 2]);
        let source_id = room.publish_with_policy(1, case.kind, case.policy, case.ladder);
        room.source(source_id).bitrate = case.source_bitrate;
        let plan = room.turn();
        let allocation = plan.route(2, source_id).allocation;
        assert_eq!(
            allocation.pause_reason(),
            case.pause_reason,
            "{}: pause reason",
            case.name
        );
        assert_eq!(
            room.rid(source_id, allocation.selector()),
            case.rid,
            "{}: selected RID",
            case.name
        );
        assert_eq!(
            plan.receiver(2).bwe_target,
            case.bwe_target,
            "{}: BWE target",
            case.name
        );
    }
}

#[test]
fn source_bitrate_cap_pause_survives_receiver_overload() {
    let mut room = Room::new(&[1, 2, 3]);
    let capped_camera = room.publish_with_policy(
        1,
        TestSourceKind::ScalableVideo,
        capped(TestSourceKind::ScalableVideo, 100),
        CAMERA,
    );
    room.turn();
    publish_and_turn(&mut room, 3, TestSourceKind::ScalableVideo, CAMERA);
    room.user(2).bandwidth = Some(Bitrate::from_kbps(100));
    let plan = room.turn();
    assert!(
        plan.receiver(2).allocation.soft_pause_deadline().is_some(),
        "camera 3 alone overloads receiver 2"
    );
    assert_pause(
        &plan,
        2,
        capped_camera,
        Some(PolicyPauseReason::SourceBitrateLimit),
        "overloaded receiver",
    );
}

#[derive(Debug, Clone, Copy)]
enum CameraRoute {
    Sends(&'static str),
    Paused(PolicyPauseReason),
}

struct SpeakerCase {
    name: &'static str,
    publishers: &'static [i64],
    max_video_downloads: usize,
    /// Audio owner, observation age in milliseconds and audio level.
    speakers: &'static [(i64, u64, Option<i8>)],
    featured: &'static [(i64, bool)],
    /// Receiver, camera owner and planned route.
    cameras: &'static [(i64, i64, CameraRoute)],
}

const SPEAKER_CASES: [SpeakerCase; 4] = [
    SpeakerCase {
        name: "observed speaker gets its top camera layer",
        publishers: &[1, 2],
        max_video_downloads: 10,
        speakers: &[(2, 0, Some(SPEAKER_LEVEL_DBOV))],
        featured: &[],
        cameras: &[(1, 2, CameraRoute::Sends("hi"))],
    },
    // The featured limit counts speaker observations before deduplicating owners.
    SpeakerCase {
        name: "four repeated observations leave a featured slot",
        publishers: &[1, 3],
        max_video_downloads: 10,
        speakers: &[
            (1, 0, None),
            (1, 0, None),
            (1, 0, None),
            (1, 0, None),
            (3, 1, None),
        ],
        featured: &[(1, true), (3, false)],
        cameras: &[
            (2, 1, CameraRoute::Sends("hi")),
            (2, 3, CameraRoute::Sends("hi")),
        ],
    },
    SpeakerCase {
        name: "five repeated observations fill the featured limit",
        publishers: &[1, 3],
        max_video_downloads: 10,
        speakers: &[
            (1, 0, None),
            (1, 0, None),
            (1, 0, None),
            (1, 0, None),
            (1, 0, None),
            (3, 1, None),
        ],
        featured: &[(1, true), (3, false)],
        cameras: &[
            (2, 1, CameraRoute::Sends("hi")),
            (2, 3, CameraRoute::Sends("lo")),
        ],
    },
    SpeakerCase {
        name: "louder speaker of one observation wins the single video download",
        publishers: &[1, 3],
        max_video_downloads: 1,
        speakers: &[(1, 0, Some(-30)), (3, 0, Some(-10))],
        featured: &[(1, false), (3, true)],
        cameras: &[
            (
                2,
                1,
                CameraRoute::Paused(PolicyPauseReason::VideoDownloadLimit),
            ),
            (2, 3, CameraRoute::Sends("hi")),
        ],
    },
];

#[test]
fn speaker_ranking_features_users_and_promotes_their_cameras() {
    for case in SPEAKER_CASES {
        let mut room = Room::new(&[1, 2, 3]);
        room.media_limits = RoomMediaLimits::try_new(4, case.max_video_downloads)
            .expect("fixture media limits should be valid");
        let feeds = publish_audio_and_cameras(&mut room, case.publishers);
        for &(owner, age_ms, audio_level_dbov) in case.speakers {
            let observed_at = room
                .now
                .checked_sub(Duration::from_millis(age_ms))
                .expect("fixture instant should allow speaker ordering");
            room.speak(feeds[&owner].audio, observed_at, audio_level_dbov);
        }
        let plan = room.settle_upgrades();
        for &(user, featured) in case.featured {
            assert_eq!(
                plan.receiver(user).featured,
                Some(featured),
                "{}: featured flag of user {user}",
                case.name
            );
        }
        for &(receiver, owner, expected) in case.cameras {
            let camera = feeds[&owner].camera;
            match expected {
                CameraRoute::Sends(rid) => {
                    assert_sends(&room, &plan, receiver, camera, rid, case.name);
                }
                CameraRoute::Paused(reason) => {
                    assert_pause(&plan, receiver, camera, Some(reason), case.name);
                }
            }
        }
    }
}

#[test]
fn audio_speaker_limit_admits_screen_sharers_first() {
    let mut room = Room::new(&[1, 2, 3]);
    room.media_limits =
        RoomMediaLimits::try_new(1, 10).expect("fixture media limits should be valid");
    let sharer_audio = publish_audio(&mut room, 1);
    let louder_audio = publish_audio(&mut room, 3);
    room.user(1).screensharing = true;
    publish_and_turn(&mut room, 1, TestSourceKind::ReadableVideo, Ladder::Single);
    let now = room.now;
    room.speak(louder_audio, now, Some(-10));
    room.speak(sharer_audio, now, Some(-30));
    let plan = room.turn();
    assert_pause(&plan, 2, sharer_audio, None, "quieter screen sharer");
    assert_pause(
        &plan,
        2,
        louder_audio,
        Some(PolicyPauseReason::AudioSpeakerLimit),
        "louder speaker without a screen share",
    );
}

/// Deafness pauses every audio route of the receiver and nothing else.
/// Undeafening recomputes the speaker limit instead of resuming every route.
#[test]
fn deafening_pauses_only_audio_and_undeafening_recomputes_the_speaker_limit() {
    let mut room = Room::new(&[1, 2, 3]);
    room.media_limits =
        RoomMediaLimits::try_new(1, 10).expect("fixture media limits should be valid");
    let feeds = publish_audio_and_cameras(&mut room, &[1, 3]);
    let now = room.now;
    room.speak(feeds[&3].audio, now, Some(-30));
    room.speak(feeds[&1].audio, now, Some(SPEAKER_LEVEL_DBOV));
    room.turn();
    let limited = Some(PolicyPauseReason::AudioSpeakerLimit);
    let deafened = Some(PolicyPauseReason::ReceiverDeafened);
    for (deaf, first_audio, third_audio) in [(true, deafened, deafened), (false, None, limited)] {
        room.user(2).deaf = deaf;
        let plan = room.turn();
        let context = format!("deaf={deaf}");
        assert_pause(&plan, 2, feeds[&1].audio, first_audio, &context);
        assert_pause(&plan, 2, feeds[&3].audio, third_audio, &context);
        assert_pause(&plan, 2, feeds[&1].camera, None, &context);
        assert_pause(&plan, 3, feeds[&1].audio, None, &context);
        assert_pause(&plan, 1, feeds[&3].audio, limited, &context);
    }
}

struct ReserveCase {
    name: &'static str,
    publishers: &'static [i64],
    cameras: bool,
    deaf: bool,
    bandwidth: Option<Bitrate>,
    video_budget: Option<Bitrate>,
    bwe_target: Bitrate,
}

/// Receiver 2 reserves 40 kbps for each admitted speaker it hears, never its own.
#[test]
fn audio_reserve_counts_only_consumed_admitted_audio() {
    let cases = [
        // 900 kbps less two reserves, and a target of both top camera layers
        // plus the reserves.
        ReserveCase {
            name: "receiver with cameras",
            publishers: &[1, 2, 3],
            cameras: true,
            deaf: false,
            bandwidth: Some(Bitrate::from_kbps(900)),
            video_budget: Some(Bitrate::from_kbps(820)),
            bwe_target: Bitrate::from_kbps(1_880),
        },
        ReserveCase {
            name: "audio only receiver",
            publishers: &[1, 3],
            cameras: false,
            deaf: false,
            bandwidth: None,
            video_budget: None,
            bwe_target: Bitrate::from_kbps(80),
        },
        ReserveCase {
            name: "deaf receiver",
            publishers: &[1, 3],
            cameras: false,
            deaf: true,
            bandwidth: None,
            video_budget: None,
            bwe_target: Bitrate::zero(),
        },
    ];
    for case in cases {
        let mut room = Room::new(&[1, 2, 3]);
        room.tuning.audio_reserve_per_speaker = Bitrate::from_kbps(40);
        let mut audio = Vec::with_capacity(case.publishers.len());
        for &owner in case.publishers {
            audio.push(if case.cameras {
                publish_audio_and_cameras(&mut room, &[owner])[&owner].audio
            } else {
                publish_audio(&mut room, owner)
            });
        }
        let now = room.now;
        for source_id in audio {
            room.speak(source_id, now, None);
        }
        room.user(2).bandwidth = case.bandwidth;
        room.user(2).deaf = case.deaf;
        let plan = room.turn();
        let receiver = plan.receiver(2);
        assert_eq!(
            receiver.allocation.budget().selected_video_budget(),
            case.video_budget,
            "{}: video budget",
            case.name
        );
        assert_eq!(
            receiver.bwe_target, case.bwe_target,
            "{}: BWE target",
            case.name
        );
    }
}
