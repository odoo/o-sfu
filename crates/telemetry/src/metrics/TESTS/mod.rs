use std::time::Duration;

use super::{
    ControlPlaneBucket, Histogram, Label, LabelMap, LabelSet, MediaQualityRttBucket,
    macros::metric_labels,
};

#[test]
fn histograms_preserve_inclusive_bounds_and_overflow() {
    let control_plane = Histogram::<ControlPlaneBucket>::default();
    let rtt = Histogram::<MediaQualityRttBucket>::default();
    for duration in [Duration::from_secs(5), Duration::from_secs(6)] {
        control_plane.observe(duration);
        rtt.observe(duration);
    }
    assert_eq!(control_plane.bucket(ControlPlaneBucket::Le1Second), 0);
    assert_eq!(control_plane.bucket(ControlPlaneBucket::Le5Seconds), 1);
    assert_eq!(rtt.bucket(MediaQualityRttBucket::Le5Seconds), 1);
    for (count, sum_micros) in [
        (control_plane.count(), control_plane.sum_micros()),
        (rtt.count(), rtt.sum_micros()),
    ] {
        assert_eq!(count, 2);
        assert_eq!(sum_micros, 11_000_000);
    }
}

/// Stands in for a vocabulary enum owned by another crate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExternalHealth {
    Up,
    Down,
}

metric_labels! {
    impl ExternalHealth: "state" {
        Up => "up",
        Down => "down",
    }
}

#[test]
fn metric_labels_adopt_enums_defined_elsewhere() {
    let mut map = LabelMap::<ExternalHealth, u64>::from_fn(|state| match state {
        ExternalHealth::Up => 1,
        ExternalHealth::Down => 2,
    });
    map[ExternalHealth::Down] += 1;

    assert_eq!(
        ExternalHealth::ALL,
        [ExternalHealth::Up, ExternalHealth::Down]
    );
    assert_eq!(ExternalHealth::Down.labels(), [Label::new("state", "down")]);
    assert_eq!(
        map.iter().collect::<Vec<_>>(),
        [(ExternalHealth::Up, &1), (ExternalHealth::Down, &3)]
    );
}
