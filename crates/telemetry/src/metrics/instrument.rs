//! Lock-free instruments and the label vocabularies that key them.
//!
//! Instruments use relaxed atomics because exports are observational and never
//! synchronize runtime state.

use std::{
    fmt,
    ops::{Index, IndexMut},
    sync::atomic::{AtomicI64, AtomicU64, Ordering},
    time::{Duration, Instant},
};

use super::MetricSink;

/// One exported label pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Label {
    pub name: &'static str,
    pub value: LabelValue,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LabelValue {
    Str(&'static str),
    /// Bounded numeric identity such as `media_worker_id`.
    Usize(usize),
}

impl Label {
    #[must_use]
    pub const fn new(name: &'static str, value: &'static str) -> Self {
        Self {
            name,
            value: LabelValue::Str(value),
        }
    }
}

/// Closed set of label values exported by a metric family.
///
/// `metric_labels!` implements it with one named storage slot per value, so a
/// [`LabelMap`] lookup is a total `match` and needs no index.
pub trait LabelSet: Copy + fmt::Debug + 'static {
    /// One `T` per label value.
    type Slots<T>;
    /// Every value in export order.
    const ALL: &'static [Self];

    /// Label pairs exported for this value.
    fn labels(self) -> &'static [Label];
    fn slots<T>(init: impl FnMut(Self) -> T) -> Self::Slots<T>;
    fn slot<T>(slots: &Self::Slots<T>, label: Self) -> &T;
    fn slot_mut<T>(slots: &mut Self::Slots<T>, label: Self) -> &mut T;
}

/// Histogram buckets whose `le` labels are inclusive bounds in ascending order.
pub trait DurationBuckets: LabelSet {
    fn upper_bound(self) -> Duration;
}

/// Total map holding one `T` for every value of `L`.
pub struct LabelMap<L: LabelSet, T> {
    slots: L::Slots<T>,
}

impl<L: LabelSet, T> LabelMap<L, T> {
    pub fn from_fn(init: impl FnMut(L) -> T) -> Self {
        Self {
            slots: L::slots(init),
        }
    }

    /// Entries in export order.
    pub fn iter(&self) -> impl Iterator<Item = (L, &T)> {
        L::ALL.iter().map(|&label| (label, &self[label]))
    }
}

impl<L: LabelSet, T: Default> Default for LabelMap<L, T> {
    fn default() -> Self {
        Self::from_fn(|_| T::default())
    }
}

impl<L: LabelSet, T: fmt::Debug> fmt::Debug for LabelMap<L, T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_map().entries(self.iter()).finish()
    }
}

impl<L: LabelSet, T> Index<L> for LabelMap<L, T> {
    type Output = T;

    fn index(&self, label: L) -> &T {
        L::slot(&self.slots, label)
    }
}

impl<L: LabelSet, T> IndexMut<L> for LabelMap<L, T> {
    fn index_mut(&mut self, label: L) -> &mut T {
        L::slot_mut(&mut self.slots, label)
    }
}

#[derive(Debug, Default)]
pub struct Counter(AtomicU64);

// Packet loops call these across the crate boundary for every packet.
impl Counter {
    #[inline]
    pub fn increment(&self) {
        self.add_u64(1);
    }

    #[inline]
    pub fn add(&self, value: usize) {
        if let Ok(value) = u64::try_from(value) {
            self.add_u64(value);
        }
    }

    #[inline]
    pub fn add_u64(&self, value: u64) {
        self.0.fetch_add(value, Ordering::Relaxed);
    }

    #[must_use]
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// Current value exported as a gauge.
#[derive(Debug, Default)]
pub struct UpDownCounter(AtomicI64);

impl UpDownCounter {
    pub fn add(&self, delta: i64) {
        self.0.fetch_add(delta, Ordering::Relaxed);
    }

    #[must_use]
    pub fn get(&self) -> i64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// Cumulative duration histogram rendered as Prometheus `_bucket`, `_sum` and
/// `_count` samples.
#[derive(Debug)]
pub struct Histogram<B: DurationBuckets> {
    buckets: LabelMap<B, Counter>,
    count: Counter,
    sum_micros: Counter,
}

impl<B: DurationBuckets> Default for Histogram<B> {
    fn default() -> Self {
        Self {
            buckets: LabelMap::default(),
            count: Counter::default(),
            sum_micros: Counter::default(),
        }
    }
}

impl<B: DurationBuckets> Histogram<B> {
    /// Counts `duration` in every bucket whose bound it does not exceed.
    ///
    /// Durations above every bound still count toward `count`, `sum_micros`
    /// and the exported `+Inf` bucket.
    pub fn observe(&self, duration: Duration) {
        self.count.increment();
        self.sum_micros
            .add_u64(u64::try_from(duration.as_micros()).unwrap_or(u64::MAX));
        for &bucket in B::ALL {
            if duration <= bucket.upper_bound() {
                self.buckets[bucket].increment();
            }
        }
    }

    /// Observes the time until the returned guard drops.
    #[must_use = "keep the guard until the measured operation finishes"]
    pub fn start_timer(&self) -> impl Drop + '_ {
        start_timer(move |elapsed| self.observe(elapsed))
    }

    /// Observations at or below `bucket`.
    #[must_use]
    pub fn bucket(&self, bucket: B) -> u64 {
        self.buckets[bucket].get()
    }

    #[must_use]
    pub fn count(&self) -> u64 {
        self.count.get()
    }

    #[must_use]
    pub fn sum_micros(&self) -> u64 {
        self.sum_micros.get()
    }
}

/// Calls `finish` with the elapsed time when the guard drops.
pub(super) fn start_timer<'a>(finish: impl FnMut(Duration) + 'a) -> impl Drop + 'a {
    struct Timer<F: FnMut(Duration)> {
        started_at: Instant,
        finish: F,
    }

    impl<F: FnMut(Duration)> Drop for Timer<F> {
        fn drop(&mut self) {
            (self.finish)(self.started_at.elapsed());
        }
    }

    Timer {
        started_at: Instant::now(),
        finish,
    }
}

/// Room count exported as a gauge that saturates at `i64::MAX`.
pub(super) struct CountGauge(pub(super) usize);

/// Fixed labels exported before the labels of `value`.
pub(super) struct Labeled<'a, T>(pub(super) &'a [Label], pub(super) &'a T);

/// Value written as one sample, or one histogram, under the given labels.
pub(crate) trait Sample {
    fn write(&self, labels: &[&[Label]], sink: &mut impl MetricSink);
}

impl Sample for Counter {
    fn write(&self, labels: &[&[Label]], sink: &mut impl MetricSink) {
        sink.counter(labels, self.get());
    }
}

impl Sample for u64 {
    fn write(&self, labels: &[&[Label]], sink: &mut impl MetricSink) {
        sink.counter(labels, *self);
    }
}

impl Sample for UpDownCounter {
    fn write(&self, labels: &[&[Label]], sink: &mut impl MetricSink) {
        sink.gauge(labels, self.get());
    }
}

impl Sample for CountGauge {
    fn write(&self, labels: &[&[Label]], sink: &mut impl MetricSink) {
        sink.gauge(labels, i64::try_from(self.0).unwrap_or(i64::MAX));
    }
}

impl<B: DurationBuckets> Sample for Histogram<B> {
    fn write(&self, labels: &[&[Label]], sink: &mut impl MetricSink) {
        sink.histogram(labels, self);
    }
}

/// Every sample of one metric family.
pub(crate) trait ExportSamples {
    fn export(&self, sink: &mut impl MetricSink);
}

impl<T: Sample> ExportSamples for T {
    fn export(&self, sink: &mut impl MetricSink) {
        self.write(&[], sink);
    }
}

impl<T: Sample> ExportSamples for Labeled<'_, T> {
    fn export(&self, sink: &mut impl MetricSink) {
        self.1.write(&[self.0], sink);
    }
}

impl<L: LabelSet, T: Sample> ExportSamples for LabelMap<L, T> {
    fn export(&self, sink: &mut impl MetricSink) {
        export_entries(self, &[], sink);
    }
}

/// Exports every entry of `map` with `prefix` before the entry's own labels.
pub(super) fn export_entries<L: LabelSet, T: Sample>(
    map: &LabelMap<L, T>,
    prefix: &[Label],
    sink: &mut impl MetricSink,
) {
    for (label, value) in map.iter() {
        value.write(&[prefix, label.labels()], sink);
    }
}
