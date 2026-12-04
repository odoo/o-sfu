//! One receiver's video plan: budget -> plan -> admit -> fit -> dwell -> route plans.

use std::{cmp::Reverse, time::Instant};

use itertools::Itertools;
use o_sfu_router::MediaKind;

use super::{
    super::{BudgetBitrate, ReceiverPlan, RoutePlan, VideoRouteTransition},
    input::ReceiverVideoRouteInput,
};
use crate::{
    Bitrate, VideoAdaptationTuning,
    engine::{
        director::allocation::{
            PendingUpgrade, ReceiverAllocation, ReceiverVideoBudgetDiagnostics, RouteAllocation,
        },
        source_model::{
            PolicyPauseReason, PublishedSourceDescriptor, PublishedSourceId,
            SourceAdaptationPolicy, SourceEncodingDescriptor, SourceRoomPolicySelector,
            SourceRoutePriority, SourceSelector,
        },
    },
};

/// ordering key shared by policy refresh and pre-setup receiver admission
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct VideoAdmissionRank {
    /// lower values admit more important layout roles first
    priority: u8,
    /// active-speaker order, or `usize::MAX` for non-speakers
    active_speaker_rank: usize,
    /// deterministic tie-breaker after priority and speaker rank
    source_id: u64,
}

impl VideoAdmissionRank {
    pub const fn new(
        priority: SourceRoutePriority,
        active_speaker_rank: Option<usize>,
        source_id: PublishedSourceId,
    ) -> Self {
        Self {
            priority: match priority {
                SourceRoutePriority::PinnedOrFeatured => 0,
                SourceRoutePriority::ReadableDetail => 1,
                SourceRoutePriority::ActiveSpeaker => 2,
                SourceRoutePriority::VisibleThumbnail => 3,
                SourceRoutePriority::HiddenOrOverflow => 4,
            },
            active_speaker_rank: match active_speaker_rank {
                Some(rank) => rank,
                None => usize::MAX,
            },
            source_id: source_id.as_u64(),
        }
    }
}

/// candidate selector and policy pause state before the route plan
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReceiverRouteSelection {
    /// packet selector to commit if the route stays deliverable
    selector: SourceSelector,
    /// policy reason that keeps receiver intent while blocking delivery
    policy_pause_reason: Option<PolicyPauseReason>,
    pending_upgrade: Option<PendingUpgrade>,
    /// decoder refresh requested after selector changes or delivery resumes
    request_keyframe: bool,
}

impl ReceiverRouteSelection {
    fn interrupts_upgrade(self, current: Option<PendingUpgrade>) -> bool {
        current.is_some_and(|current| {
            self.pending_upgrade.map_or_else(
                || self.policy_pause_reason.is_some() || current.selector != self.selector,
                |pending| current.selector != pending.selector,
            )
        })
    }

    const fn send(selector: SourceSelector, request_keyframe: bool) -> Self {
        Self {
            selector,
            policy_pause_reason: None,
            pending_upgrade: None,
            request_keyframe,
        }
    }

    const fn pause(selector: SourceSelector, reason: PolicyPauseReason) -> Self {
        Self {
            selector,
            policy_pause_reason: Some(reason),
            pending_upgrade: None,
            request_keyframe: false,
        }
    }
}

/// planned receiver route after admission and budget pressure
///
/// `selected_bitrate` and `selection` must change together through
/// [`Self::apply_resolved_selection`], [`Self::send`] or [`Self::pause`]
#[derive(Debug, Clone, Copy)]
struct PlannedReceiverRoute<'a> {
    /// immutable route facts captured before policy mutation
    input: &'a ReceiverVideoRouteInput<'a>,
    /// bitrate counted against receiver budget after this policy step
    selected_bitrate: Bitrate,
    /// candidate selector, pause state and exact upgrade target
    selection: ReceiverRouteSelection,
}

impl<'a> PlannedReceiverRoute<'a> {
    fn new(input: &'a ReceiverVideoRouteInput<'a>, selection: ReceiverRouteSelection) -> Self {
        let selected_bitrate = if selection.policy_pause_reason.is_some() {
            Bitrate::zero()
        } else {
            selector_bitrate(input, selection.selector).unwrap_or_default()
        };
        Self {
            input,
            selected_bitrate,
            selection,
        }
    }

    fn apply_resolved_selection(&mut self, selection: ReceiverRouteSelection) {
        *self = Self::new(self.input, selection);
    }

    fn send(&mut self, selector: SourceSelector, selected_bitrate: Bitrate) {
        self.selected_bitrate = selected_bitrate;
        self.selection = ReceiverRouteSelection::send(selector, self.selection.request_keyframe);
    }

    fn pause(&mut self, reason: PolicyPauseReason) {
        self.selected_bitrate = Bitrate::zero();
        self.selection = ReceiverRouteSelection::pause(self.selection.selector, reason);
    }

    fn to_route_plan(self) -> RoutePlan {
        let input = self.input;
        let selection = self.selection;
        let current = input.current;
        let request_keyframe = input.source.media_kind() == MediaKind::Video
            && selection.policy_pause_reason.is_none()
            && (selection.request_keyframe
                || selection.selector != current.selector()
                || !current.allows_delivery());
        let transition = self.transition();
        let captured_bitrate = if current.allows_delivery() {
            selector_bitrate(input, current.selector()).unwrap_or_default()
        } else {
            Bitrate::zero()
        };
        RoutePlan {
            allocation: RouteAllocation {
                selector: selection.selector,
                pause_reason: selection.policy_pause_reason,
            },
            pending_upgrade: selection.pending_upgrade,
            interrupts_upgrade: selection.interrupts_upgrade(input.pending_upgrade),
            request_keyframe,
            transition,
            selected_estimated_bitrate: transition
                .and_then(|_| selector_bitrate(input, selection.selector)),
            budget_bitrate: Some(BudgetBitrate {
                captured: captured_bitrate,
                planned: self.selected_bitrate,
            }),
        }
    }

    fn transition(self) -> Option<VideoRouteTransition> {
        let current = self.input.current;
        match (self.selection.policy_pause_reason, current.pause_reason()) {
            (None, Some(cleared_reason)) => Some(VideoRouteTransition::Resumed { cleared_reason }),
            (Some(reason), None) => Some(VideoRouteTransition::Paused { reason }),
            (Some(_), Some(_)) => None,
            (None, None) if self.selection.selector == current.selector() => None,
            (None, None) => {
                let current_selector @ SourceSelector::Encoding(_) = current.selector() else {
                    return None;
                };
                let selected_selector @ SourceSelector::Encoding(_) = self.selection.selector
                else {
                    return None;
                };
                let current_bitrate = selector_bitrate(self.input, current_selector)?;
                let selected_bitrate = selector_bitrate(self.input, selected_selector)?;
                (selected_bitrate < current_bitrate).then_some(VideoRouteTransition::Degraded)
            }
        }
    }
}

/// Fits hard-admitted targets before applying time-based continuity holds.
///
/// Eligible downsteps commit immediately. Soft overload may exceed the receiver
/// budget during its dwell. Admitted BWE demand remains independent of that hold.
pub(super) fn plan_receiver(
    receiver_routes: &[ReceiverVideoRouteInput<'_>],
    max_video_downloads_per_receiver: usize,
    tuning: VideoAdaptationTuning,
    current_soft_pause_deadline: Option<Instant>,
    now: Instant,
    receiver_plan: &mut ReceiverPlan,
    route_plans: &mut [RoutePlan],
) {
    let Some(first_route) = receiver_routes.first() else {
        return;
    };
    let receiver_bandwidth = first_route.receiver_bandwidth;
    let video_budget = receiver_bandwidth.map(|bandwidth| {
        effective_video_budget(bandwidth, tuning, first_route.audio_budget_reserve)
    });
    let mut planned_routes = receiver_routes
        .iter()
        .map(|route| PlannedReceiverRoute::new(route, route_plan(route, tuning)))
        .collect::<Vec<_>>();
    // Apply the hard route count before sharing bandwidth. Rejected routes must
    // not consume receiver budget or force admitted routes down.
    apply_video_download_limit(&mut planned_routes, max_video_downloads_per_receiver);
    // str0m caps probes from the desired target. Use each hard-admitted route's
    // highest allowed layer so current BWE cannot bound future discovery.
    let eventual_admitted_video_bitrate = admitted_video_bwe_demand(&planned_routes);
    if let Some(video_budget) = video_budget {
        apply_overload_policy(&mut planned_routes, video_budget);
    }
    let soft_pause_deadline = resolve_receiver_dwell(
        &mut planned_routes,
        current_soft_pause_deadline,
        tuning,
        now,
        receiver_plan,
    );
    let budget =
        receiver_video_budget_diagnostics(&planned_routes, receiver_bandwidth, video_budget);
    receiver_plan.allocation = ReceiverAllocation {
        budget,
        soft_pause_deadline,
    };
    // The target includes audio reserve. Add eventual admitted video demand so
    // str0m can probe while overload pauses routes.
    receiver_plan.bwe_target = receiver_plan
        .bwe_target
        .saturating_add(eventual_admitted_video_bitrate.max(budget.selected_video_bitrate));
    for planned_route in &planned_routes {
        if let Some(route_plan) = route_plans.get_mut(planned_route.input.index) {
            *route_plan = planned_route.to_route_plan();
        }
    }
}

/// Resolves post-fit continuity and returns the receiver's soft-pause deadline.
/// Records new and retained receiver wakeups on `receiver_plan`.
fn resolve_receiver_dwell(
    planned_routes: &mut [PlannedReceiverRoute<'_>],
    current_soft_pause_deadline: Option<Instant>,
    tuning: VideoAdaptationTuning,
    now: Instant,
    receiver_plan: &mut ReceiverPlan,
) -> Option<Instant> {
    let soft_pause_deadline = planned_routes
        .iter()
        .any(|route| {
            route
                .selection
                .policy_pause_reason
                .is_some_and(is_soft_pause)
        })
        .then(|| current_soft_pause_deadline.unwrap_or_else(|| now + tuning.soft_pause_dwell));
    let mut next_deadline = soft_pause_deadline.filter(|deadline| *deadline > now);
    let mut retained_deadline =
        next_deadline.filter(|deadline| Some(*deadline) == current_soft_pause_deadline);
    for route in planned_routes.iter_mut() {
        let selection = resolve_dwell(route, tuning, soft_pause_deadline, now);
        if let Some(upgrade) = selection
            .pending_upgrade
            .filter(|upgrade| upgrade.deadline > now)
        {
            next_deadline = Some(
                next_deadline.map_or(upgrade.deadline, |deadline| deadline.min(upgrade.deadline)),
            );
            if route.input.pending_upgrade == Some(upgrade) {
                retained_deadline = Some(
                    retained_deadline
                        .map_or(upgrade.deadline, |deadline| deadline.min(upgrade.deadline)),
                );
            }
        }
        route.apply_resolved_selection(selection);
    }
    receiver_plan.next_deadline = next_deadline;
    receiver_plan.retained_deadline = retained_deadline;
    soft_pause_deadline
}

fn route_plan(
    route: &ReceiverVideoRouteInput<'_>,
    tuning: VideoAdaptationTuning,
) -> ReceiverRouteSelection {
    let policy = route.source.policy().adaptation();
    let source_cap = route.source.policy().video_bitrate_cap();
    if source_cap.is_some_and(|cap| source_exceeds_bitrate_cap(route, cap)) {
        return ReceiverRouteSelection::pause(
            route.current.selector(),
            PolicyPauseReason::SourceBitrateLimit,
        );
    }
    let selection = match policy {
        SourceAdaptationPolicy::ReadableDetail
            if route.source.selectable_encoding_count() < 2 && source_cap.is_none() =>
        {
            None
        }
        SourceAdaptationPolicy::ReadableDetail | SourceAdaptationPolicy::None => {
            highest_allowed_plan(route)
        }
        SourceAdaptationPolicy::ScalableVideo => scalable_plan(route, tuning),
    }
    .unwrap_or_else(|| {
        if source_cap.is_some() {
            ReceiverRouteSelection::pause(
                route.current.selector(),
                PolicyPauseReason::SourceBitrateLimit,
            )
        } else {
            ReceiverRouteSelection::send(route.current.selector(), false)
        }
    });
    if selection.policy_pause_reason.is_none()
        && selector_bitrate(route, selection.selector).is_none()
    {
        return ReceiverRouteSelection::pause(
            route.current.selector(),
            PolicyPauseReason::MissingUsableLayer,
        );
    }
    selection
}

fn source_exceeds_bitrate_cap(route: &ReceiverVideoRouteInput<'_>, cap: Bitrate) -> bool {
    if route.source.selectable_encoding_count() > 1 {
        return false;
    }
    // Missing data cannot prove recovery from a cap violation. Keep the route
    // paused until a measured source rate is at or below the cap.
    route.source_bitrate.map_or_else(
        || route.current.pause_reason() == Some(PolicyPauseReason::SourceBitrateLimit),
        |observed| observed > cap,
    )
}

fn selector_bitrate(
    route: &ReceiverVideoRouteInput<'_>,
    selector: SourceSelector,
) -> Option<Bitrate> {
    let source = route.source;
    let declared = selector.selected_encoding().map_or_else(
        || {
            source
                .selectable_encodings()
                .filter_map(SourceEncodingDescriptor::max_bitrate)
                .max()
        },
        |encoding_id| {
            source
                .selectable_encodings()
                .find(|encoding| encoding.encoding_id() == encoding_id)
                .and_then(SourceEncodingDescriptor::max_bitrate)
        },
    );
    // A per-media observation aggregates every RID. Use it only when policy has
    // at most one selectable encoding and needs no per-RID estimate.
    let observed = route
        .source_bitrate
        .filter(|_| source.selectable_encoding_count() <= 1);
    declared.max(observed)
}

fn highest_allowed_plan(route: &ReceiverVideoRouteInput<'_>) -> Option<ReceiverRouteSelection> {
    let target_selector = highest_allowed_selector(route)?;
    Some(ReceiverRouteSelection::send(
        target_selector,
        target_selector != route.current.selector(),
    ))
}

fn highest_allowed_selector(route: &ReceiverVideoRouteInput<'_>) -> Option<SourceSelector> {
    let source_cap = route.source.policy().video_bitrate_cap();
    if route.source.selectable_encoding_count() == 0 {
        return source_cap
            .is_none_or(|cap| route.source_bitrate.is_some_and(|rate| rate <= cap))
            .then_some(SourceSelector::Open);
    }
    let target_index = allowed_encoding_indices(route.source, source_cap)
        .next_back()
        .or_else(|| {
            (route.source.selectable_encoding_count() == 1
                && source_cap
                    .is_some_and(|cap| route.source_bitrate.is_some_and(|rate| rate <= cap)))
            .then_some(0)
        })?;
    Some(SourceSelector::Encoding(
        route
            .source
            .selectable_encoding_by_rank(target_index)?
            .encoding_id(),
    ))
}

/// Separates configured downlink headroom from audio consumption so receivers
/// reserve audio only for admitted routes they can hear.
fn effective_video_budget(
    receiver_bandwidth: Bitrate,
    tuning: VideoAdaptationTuning,
    audio_reserve: Bitrate,
) -> Bitrate {
    let usable_percent = 100u64.saturating_sub(u64::from(tuning.receiver_budget_headroom_percent));
    let after_overhead =
        Bitrate::from_bps(receiver_bandwidth.as_bps().saturating_mul(usable_percent) / 100);
    after_overhead.saturating_sub(audio_reserve)
}

/// Returns the next cheaper allowed encoding and its bitrate.
///
/// Routes using featured quality retain an intermediate rung during aggregate fitting.
/// Their per-route target may still select the floor when the receiver cannot
/// afford that intermediate quality. Equal bitrate ceilings do not create an
/// intermediate operating point.
fn step_down_selector(route: &PlannedReceiverRoute<'_>) -> Option<(SourceSelector, Bitrate)> {
    let source = route.input.source;
    let source_cap = source.policy().video_bitrate_cap();
    let current_index = selector_index(source, route.selection.selector);
    let mut cheaper_encodings = (0..current_index).rev().filter_map(|index| {
        let encoding = source.selectable_encoding_by_rank(index)?;
        let bitrate = encoding.max_bitrate()?;
        (bitrate < route.selected_bitrate && source_cap.is_none_or(|cap| bitrate <= cap))
            .then_some((SourceSelector::Encoding(encoding.encoding_id()), bitrate))
    });
    let (selector, bitrate) = cheaper_encodings.next()?;
    if route.input.layout_role.uses_featured_quality()
        && !cheaper_encodings.any(|(_selector, lower_bitrate)| lower_bitrate < bitrate)
    {
        return None;
    }
    Some((selector, bitrate))
}

fn scalable_plan(
    route: &ReceiverVideoRouteInput<'_>,
    tuning: VideoAdaptationTuning,
) -> Option<ReceiverRouteSelection> {
    let source_cap = route.source.policy().video_bitrate_cap();
    if route.source.selectable_encoding_count() < 2 && source_cap.is_none() {
        return None;
    }
    let current = route.current;
    let target_index = desired_encoding_index(route, source_cap, tuning)?;
    let target_selector = SourceSelector::Encoding(
        route
            .source
            .selectable_encoding_by_rank(target_index)?
            .encoding_id(),
    );
    Some(ReceiverRouteSelection::send(
        target_selector,
        target_selector != current.selector(),
    ))
}

fn desired_encoding_index(
    route: &ReceiverVideoRouteInput<'_>,
    source_cap: Option<Bitrate>,
    tuning: VideoAdaptationTuning,
) -> Option<usize> {
    if route.user_count < tuning.multiparty_scalable_video_threshold {
        return allowed_encoding_indices(route.source, source_cap).next_back();
    }
    let uses_featured_quality = route.layout_role.uses_featured_quality();
    let Some(receiver_bandwidth) = route.receiver_bandwidth else {
        return if uses_featured_quality {
            allowed_encoding_indices(route.source, source_cap).next_back()
        } else {
            allowed_encoding_indices(route.source, source_cap).next()
        };
    };
    let receiver_bandwidth =
        effective_video_budget(receiver_bandwidth, tuning, route.audio_budget_reserve);
    let budget = if uses_featured_quality || route.visible_scalable_route_count <= 1 {
        receiver_bandwidth
    } else {
        let divisor = u64::try_from(route.visible_scalable_route_count)
            .unwrap_or(u64::MAX)
            // Bias secondary routes toward thumbnail quality before aggregate overload handling.
            .saturating_mul(tuning.thumbnail_budget_divisor);
        receiver_bandwidth.divided_by(divisor)
    };
    highest_affordable_encoding_index(route.source, budget, uses_featured_quality, source_cap)
}

fn highest_affordable_encoding_index(
    source: &PublishedSourceDescriptor,
    budget: Bitrate,
    uses_featured_quality: bool,
    source_cap: Option<Bitrate>,
) -> Option<usize> {
    if source
        .selectable_encodings()
        .all(|encoding| encoding.max_bitrate().is_none())
    {
        return source_cap.is_none().then_some(if uses_featured_quality {
            source.selectable_encoding_count().saturating_sub(1)
        } else {
            0
        });
    }
    allowed_encoding_indices(source, source_cap)
        .rev()
        .find_or_last(|index| {
            source
                .selectable_encoding_by_rank(*index)
                .and_then(SourceEncodingDescriptor::max_bitrate)
                .is_some_and(|bitrate| bitrate <= budget)
        })
}

fn selector_index(source: &PublishedSourceDescriptor, selector: SourceSelector) -> usize {
    selector
        .selected_encoding()
        .and_then(|encoding_id| {
            source
                .selectable_encodings()
                .position(|encoding| encoding.encoding_id() == encoding_id)
        })
        .unwrap_or_else(|| source.selectable_encoding_count().saturating_sub(1))
}

fn allowed_encoding_indices(
    source: &PublishedSourceDescriptor,
    source_cap: Option<Bitrate>,
) -> impl DoubleEndedIterator<Item = usize> + '_ {
    (0..source.selectable_encoding_count()).filter(move |index| {
        source_cap.is_none_or(|source_cap| {
            source
                .selectable_encoding_by_rank(*index)
                .and_then(SourceEncodingDescriptor::max_bitrate)
                .is_some_and(|bitrate| bitrate <= source_cap)
        })
    })
}

/// enforces receiver download limits by pausing the lowest-ranked routes using top-k selection
///
/// ```text
/// all active routes (N)
///   [ R0: rank 2, R1: rank 5, R2: rank 1, R3: rank 8, R4: rank 4 ]
///   limit = 3  ==>  routes_to_pause (K) = 5 - 3 = 2
///                              |
///                              v  .k_largest_by_key(K = 2)
///   +-------------------------------------------------------------+
///   | min-heap of size K=2:                                       |
///   | retains only the 2 highest ranks: [ R1: rank 5, R3: rank 8 ]|
///   +-------------------------------------------------------------+
///                              |
///                              v  .rev()
///   route.pause(VideoDownloadLimit) applied only to [ R3, R1 ]
/// ```
fn apply_video_download_limit(
    routes: &mut [PlannedReceiverRoute<'_>],
    max_video_downloads_per_receiver: usize,
) {
    let routes_to_pause =
        active_route_count(routes).saturating_sub(max_video_downloads_per_receiver);
    if routes_to_pause == 0 {
        return;
    }
    for (_rank_key, route) in routes
        .iter_mut()
        .filter(|route| route.selection.policy_pause_reason.is_none())
        .enumerate()
        .map(|(position, route)| ((video_download_rank(route), position), route))
        .k_largest_by_key(routes_to_pause, |(rank_key, _route)| *rank_key)
        .rev()
    {
        route.pause(PolicyPauseReason::VideoDownloadLimit);
    }
}

fn active_route_count(routes: &[PlannedReceiverRoute<'_>]) -> usize {
    routes
        .iter()
        .filter(|route| route.selection.policy_pause_reason.is_none())
        .count()
}

fn video_download_rank(route: &PlannedReceiverRoute<'_>) -> VideoAdmissionRank {
    let input = route.input;
    VideoAdmissionRank::new(
        input.layout_role.priority(),
        input.active_speaker_rank,
        input.source.source_id(),
    )
}

fn apply_overload_policy(routes: &mut [PlannedReceiverRoute<'_>], video_budget: Bitrate) {
    let mut total_bitrate = selected_active_video_bitrate(routes);
    if total_bitrate <= video_budget {
        return;
    }
    // Missing-layer pauses stay limited to secondary routes. Widening encoding
    // downsteps must not bypass the soft-pause dwell for important fixed video.
    let mut missing_ladders = routes
        .iter_mut()
        .filter(|route| route_needs_missing_layer_pause(route))
        .map(|route| (video_download_rank(route), route))
        .collect::<Vec<_>>();
    missing_ladders.sort_by_key(|(rank, _route)| Reverse(*rank));
    for (_rank, route) in missing_ladders {
        if total_bitrate <= video_budget {
            break;
        }
        let selected_bitrate = route.selected_bitrate;
        route.pause(PolicyPauseReason::MissingUsableLayer);
        total_bitrate = total_bitrate.saturating_sub(selected_bitrate);
    }
    // Step the least important downgradable route down one layer at a time.
    // Preserve intermediate layers and stop as soon as aggregate demand fits.
    while total_bitrate > video_budget {
        let Some((route, selector, bitrate)) = routes
            .iter_mut()
            .filter(|route| route_can_downgrade(route))
            .filter_map(|route| {
                step_down_selector(route).map(|(selector, bitrate)| (route, selector, bitrate))
            })
            .max_by_key(|(route, _selector, _bitrate)| {
                (video_download_rank(route), route.selected_bitrate)
            })
        else {
            break;
        };
        let selected_bitrate = route.selected_bitrate;
        total_bitrate = total_bitrate
            .saturating_sub(selected_bitrate)
            .saturating_add(bitrate);
        route.send(selector, bitrate);
    }
    if total_bitrate <= video_budget {
        return;
    }
    let mut pause_order = Vec::with_capacity(routes.len());
    for route in routes.iter_mut() {
        if route.selection.policy_pause_reason.is_some() {
            continue;
        }
        pause_order.push((video_download_rank(route), route));
    }
    pause_order.sort_by_key(|(rank, _)| Reverse(*rank));
    for (_rank, route) in pause_order {
        if total_bitrate <= video_budget {
            break;
        }
        let selected_bitrate = route.selected_bitrate;
        let pause_reason = pause_reason_for_route(route);
        route.pause(pause_reason);
        total_bitrate = total_bitrate.saturating_sub(selected_bitrate);
    }
}

fn receiver_video_budget_diagnostics(
    routes: &[PlannedReceiverRoute<'_>],
    receiver_bandwidth: Option<Bitrate>,
    video_budget: Option<Bitrate>,
) -> ReceiverVideoBudgetDiagnostics {
    let selected_video_bitrate = selected_active_video_bitrate(routes);
    ReceiverVideoBudgetDiagnostics {
        latest_receiver_bandwidth: receiver_bandwidth,
        selected_video_budget: video_budget,
        active_video_route_count: active_route_count(routes),
        selected_video_bitrate,
    }
}

fn selected_active_video_bitrate(routes: &[PlannedReceiverRoute<'_>]) -> Bitrate {
    routes
        .iter()
        .filter(|route| route.selection.policy_pause_reason.is_none())
        .fold(Bitrate::zero(), |total, route| {
            total.saturating_add(route.selected_bitrate)
        })
}

fn admitted_video_bwe_demand(routes: &[PlannedReceiverRoute<'_>]) -> Bitrate {
    routes
        .iter()
        .filter(|route| route.selection.policy_pause_reason.is_none())
        .fold(Bitrate::zero(), |total, route| {
            let route_demand = highest_allowed_selector(route.input)
                .and_then(|selector| selector_bitrate(route.input, selector))
                .unwrap_or(route.selected_bitrate);
            total.saturating_add(route_demand.max(route.selected_bitrate))
        })
}

fn route_can_downgrade(route: &PlannedReceiverRoute<'_>) -> bool {
    route.selection.policy_pause_reason.is_none()
        && route.input.source.policy().adaptation() == SourceAdaptationPolicy::ScalableVideo
}

fn route_needs_missing_layer_pause(route: &PlannedReceiverRoute<'_>) -> bool {
    let input = route.input;
    let source_cap = input.source.policy().video_bitrate_cap();
    route_can_downgrade(route)
        && !input.layout_role.uses_featured_quality()
        && !input.source.selectable_encodings().any(|encoding| {
            encoding
                .max_bitrate()
                .is_some_and(|bitrate| source_cap.is_none_or(|cap| bitrate <= cap))
        })
}

fn pause_reason_for_route(route: &PlannedReceiverRoute<'_>) -> PolicyPauseReason {
    let role = route.input.layout_role;
    match role.priority() {
        SourceRoutePriority::HiddenOrOverflow => match role {
            SourceRoomPolicySelector::Hidden => PolicyPauseReason::HiddenTile,
            SourceRoomPolicySelector::Overflow => PolicyPauseReason::OverflowTile,
            _ => PolicyPauseReason::BudgetPressure,
        },
        _ => PolicyPauseReason::BudgetPressure,
    }
}

const fn is_soft_pause(reason: PolicyPauseReason) -> bool {
    matches!(
        reason,
        PolicyPauseReason::BudgetPressure
            | PolicyPauseReason::HiddenTile
            | PolicyPauseReason::OverflowTile
    )
}

fn resolve_dwell(
    route: &PlannedReceiverRoute<'_>,
    tuning: VideoAdaptationTuning,
    soft_pause_deadline: Option<Instant>,
    now: Instant,
) -> ReceiverRouteSelection {
    let current = route.input.current;
    let mut selection = route.selection;
    if let Some(reason) = selection.policy_pause_reason {
        if !is_soft_pause(reason)
            || current.pause_reason().is_some()
            || soft_pause_deadline.is_some_and(|deadline| deadline <= now)
        {
            return selection;
        }
        // Preserve a fitted downstep during grace. Rebuilding from `current`
        // used to retain the expensive RID until the whole route paused.
        if selection.selector != current.selector()
            && selector_index(route.input.source, selection.selector)
                > selector_index(route.input.source, current.selector())
        {
            selection.selector = current.selector();
        }
        selection.policy_pause_reason = None;
        return selection;
    }
    let immediate = current.pause_reason() == Some(PolicyPauseReason::VideoDownloadLimit)
        || (current.pause_reason().is_none()
            && (selection.selector == current.selector()
                || current.selector() == SourceSelector::Open
                || selector_index(route.input.source, selection.selector)
                    <= selector_index(route.input.source, current.selector())));
    if immediate {
        return selection;
    }
    // Resolve one exact target after aggregate fitting. A pre-fit upgrade that
    // fitting reverses must not keep restarting its own eligibility deadline.
    let pending = route
        .input
        .pending_upgrade
        .filter(|pending| pending.selector == selection.selector)
        .unwrap_or_else(|| PendingUpgrade {
            selector: selection.selector,
            deadline: now + tuning.upgrade_dwell,
        });
    if pending.deadline <= now {
        selection.request_keyframe = true;
        return selection;
    }
    ReceiverRouteSelection {
        selector: current.selector(),
        policy_pause_reason: current.pause_reason(),
        pending_upgrade: Some(pending),
        request_keyframe: false,
    }
}

#[cfg(test)]
#[path = "TESTS/solver.rs"]
mod tests;
