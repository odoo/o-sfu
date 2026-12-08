//! Room counts, receiver intent and source policy metrics.

use super::{
    Counter, LabelMap,
    instrument::CountGauge,
    macros::{metric_families, metric_labels},
};

metric_labels! {
    pub enum SourceSelectionKind: "selector" {
        Open => "open",
        Encoding => "encoding",
    }
}

metric_labels! {
    /// Committed receiver video route transition.
    pub enum BudgetSolverOutcome: "outcome" {
        Degraded => "degraded",
        Paused => "paused",
        Resumed => "resumed",
    }
}

/// Room counts supplied to one export and saturated during gauge encoding.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RoomGaugeValues {
    pub rooms: usize,
    pub users: usize,
    pub publications: usize,
    pub subscriptions: usize,
    pub recording_rooms: usize,
}

#[derive(Debug, Default)]
pub struct RoomMetrics {
    /// Absent publisher targets evicted from bounded receiver intent.
    pub subscription_intent_evictions: Counter,
    pub source_selection_updates: LabelMap<SourceSelectionKind, Counter>,
    pub budget_solver_outcomes: LabelMap<BudgetSolverOutcome, Counter>,
}

metric_families! {
    Room: RoomMetrics as room, gauges: RoomGaugeValues {
        RoomsActive(
            Gauge,
            "osfu_rooms_active",
            "Current number of active rooms owned by this runtime."
        ) => CountGauge(gauges.rooms),
        UsersActive(
            Gauge,
            "osfu_users_active",
            "Current number of active room users owned by this runtime."
        ) => CountGauge(gauges.users),
        PublicationsActive(
            Gauge,
            "osfu_publications_active",
            "Current number of committed or pending published media entries owned by this runtime."
        ) => CountGauge(gauges.publications),
        SubscriptionIntentEvictionsTotal(
            Counter,
            "osfu_subscription_intent_evictions_total",
            "Total absent publisher targets evicted from bounded receiver subscription intent."
        ) => room.subscription_intent_evictions,
        SubscriptionsActive(
            Gauge,
            "osfu_subscriptions_active",
            "Current number of committed or pending consumer subscriptions owned by this runtime."
        ) => CountGauge(gauges.subscriptions),
        SourceSelectionUpdatesTotal(
            Counter,
            "osfu_source_selection_updates_total",
            "Total room-scoped source selector updates accepted by source policy."
        ) => room.source_selection_updates,
        BudgetSolverOutcomesTotal(
            Counter,
            "osfu_budget_solver_outcomes_total",
            "Total committed receiver video route degradation, pause and resume transitions."
        ) => room.budget_solver_outcomes,
    }
}
