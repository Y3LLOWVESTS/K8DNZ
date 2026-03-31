use super::types::{
    BodySelectObjective, BridgeObjectKind, ClosureShapeMetrics, OverrideCandidateRef,
    OverrideFrontierCandidate, OverrideFrontierDiagnostics, OverridePathMode, OverridePathPlan,
    OverrideSubsetScore, SelectedFilePlan,
};

const CLOSURE_PER_OVERRIDE_EXACT: usize = 48;
const CLOSURE_PER_RUN_EXACT: usize = 96;
const CLOSURE_PER_PATH_BYTE_EXACT: usize = 2;

const BRIDGE_CLOSURE_PER_SEGMENT_EXACT: usize = 1;
const BRIDGE_CLOSURE_PER_PATH_BYTE_EXACT: usize = 1;
const BRIDGE_CLOSURE_DENSE_ALL_WINDOWS_EXACT: usize = 64;
const BRIDGE_CLOSURE_ORDINAL_MODE_EXACT: usize = 16;

const BRIDGE_OBJECT_CLOSURE_SINGLETON_BASE_EXACT: usize = 4;
const BRIDGE_OBJECT_CLOSURE_RUN_BASE_EXACT: usize = 6;
const BRIDGE_OBJECT_CLOSURE_SPARSE_FAMILY_BASE_EXACT: usize = 10;

const BRIDGE_FIRST_PER_OVERRIDE_EXACT: usize = 12;
const BRIDGE_FIRST_PER_RUN_EXACT: usize = 16;
const BRIDGE_FIRST_PER_PATH_BYTE_EXACT: usize = 2;
const BRIDGE_FIRST_DENSE_ALL_WINDOWS_EXACT: usize = 256;
const BRIDGE_FIRST_EXTRA_WINDOW_CREDIT_EXACT: usize = 10;

const BRIDGE_OBJECT_FIRST_SINGLETON_BASE_EXACT: usize = 2;
const BRIDGE_OBJECT_FIRST_RUN_BASE_EXACT: usize = 4;
const BRIDGE_OBJECT_FIRST_SPARSE_FAMILY_BASE_EXACT: usize = 8;
const BRIDGE_OBJECT_FIRST_DENSE_ALL_WINDOWS_EXACT: usize = 192;

const MAX_STANDARD_EXACT_SUBSET_COUNT: u64 = 1 << 15;
const MAX_BRIDGE_EXACT_SUBSET_COUNT: u64 = 1 << 16;
const BRIDGE_PROMOTE_MAX_GAP_VS_EMPTY_EXACT: i64 = 32;
const BRIDGE_PROMOTE_MAX_SEGMENTS_EXACT: usize = 2;
const BRIDGE_EXACT_SUBSET_FLOOR_CANDIDATES: usize = 16;

#[derive(Clone, Copy)]
enum FrontierLens {
    Selected,
    Closure,
    Bridge,
}

pub(crate) fn bridge_object_kind_from_shape(
    mode: OverridePathMode,
    selected_count: usize,
    bridge_segment_count: usize,
) -> BridgeObjectKind {
    if mode != OverridePathMode::Bridge {
        return BridgeObjectKind::None;
    }

    bridge_object_kind_from_counts(selected_count, bridge_segment_count)
}

pub(crate) fn select_override_plan(
    candidates: &[OverrideCandidateRef],
    exact_subset_limit: usize,
    objective: BodySelectObjective,
    target_window_count: usize,
    closure_bridge_first: bool,
) -> SelectedFilePlan {
    let allow_zero_gain = closure_bridge_first && objective == BodySelectObjective::ClosureTotal;
    let allow_bridge_path = closure_bridge_first && objective == BodySelectObjective::ClosureTotal;

    let filtered = candidates
        .iter()
        .copied()
        .filter(|row| keep_candidate(row.gain_exact, allow_zero_gain))
        .collect::<Vec<_>>();

    if filtered.is_empty() {
        if closure_bridge_first && objective == BodySelectObjective::ClosureTotal {
            return maybe_promote_bridge_plan(
                &empty_plan(target_window_count),
                candidates,
                exact_subset_limit,
                objective,
                target_window_count,
                closure_bridge_first,
            );
        }
        return empty_plan(target_window_count);
    }

    if objective == BodySelectObjective::SelectedTarget {
        return select_override_plan_selected_target(&filtered, target_window_count);
    }

    let subset_count = exact_subset_count(filtered.len());
    let bridge_exact = objective == BodySelectObjective::ClosureTotal && closure_bridge_first;
    let best = if should_use_exact_subset_search(
        filtered.len(),
        subset_count,
        exact_subset_limit,
        bridge_exact,
    ) {
        select_override_plan_exact(
            &filtered,
            subset_count,
            objective,
            target_window_count,
            closure_bridge_first,
            allow_bridge_path,
        )
    } else {
        select_override_plan_greedy(
            &filtered,
            objective,
            target_window_count,
            closure_bridge_first,
            allow_bridge_path,
        )
    };

    maybe_promote_bridge_plan(
        &best,
        candidates,
        exact_subset_limit,
        objective,
        target_window_count,
        closure_bridge_first,
    )
}

pub(crate) fn analyze_override_frontier(
    candidates: &[OverrideCandidateRef],
    exact_subset_limit: usize,
    target_window_count: usize,
    allow_zero_gain: bool,
) -> OverrideFrontierDiagnostics {
    let filtered = candidates
        .iter()
        .copied()
        .filter(|row| keep_candidate(row.gain_exact, allow_zero_gain))
        .collect::<Vec<_>>();

    let best_empty_score = score_override_subset(&[], target_window_count, allow_zero_gain);
    let best_empty = frontier_candidate_from_score(&best_empty_score);

    if filtered.is_empty() {
        return OverrideFrontierDiagnostics {
            search_mode: "empty".to_string(),
            candidate_count: 0,
            best_empty,
            best_non_empty_selected: None,
            best_non_empty_closure: None,
            best_non_empty_bridge: None,
        };
    }

    let subset_count = exact_subset_count(filtered.len());
    if should_use_exact_subset_search(
        filtered.len(),
        subset_count,
        exact_subset_limit,
        allow_zero_gain,
    ) {
        let (best_selected, best_closure, best_bridge) = analyze_override_frontier_exact(
            &filtered,
            subset_count,
            target_window_count,
        );
        return OverrideFrontierDiagnostics {
            search_mode: "exact".to_string(),
            candidate_count: filtered.len(),
            best_empty,
            best_non_empty_selected: best_selected.as_ref().map(frontier_candidate_from_score),
            best_non_empty_closure: best_closure.as_ref().map(frontier_candidate_from_score),
            best_non_empty_bridge: best_bridge.as_ref().map(frontier_candidate_from_score),
        };
    }

    let best_selected = greedy_best_non_empty(
        &filtered,
        target_window_count,
        FrontierLens::Selected,
        allow_zero_gain,
    );
    let best_closure = greedy_best_non_empty(
        &filtered,
        target_window_count,
        FrontierLens::Closure,
        allow_zero_gain,
    );
    let best_bridge = greedy_best_non_empty(
        &filtered,
        target_window_count,
        FrontierLens::Bridge,
        allow_zero_gain,
    );

    OverrideFrontierDiagnostics {
        search_mode: "greedy".to_string(),
        candidate_count: filtered.len(),
        best_empty,
        best_non_empty_selected: best_selected.as_ref().map(frontier_candidate_from_score),
        best_non_empty_closure: best_closure.as_ref().map(frontier_candidate_from_score),
        best_non_empty_bridge: best_bridge.as_ref().map(frontier_candidate_from_score),
    }
}

pub(crate) fn compute_closure_shape_metrics(
    mode: OverridePathMode,
    path_bytes_exact: usize,
    ordinals: &[usize],
    target_window_count: usize,
) -> ClosureShapeMetrics {
    let mut normalized = ordinals.to_vec();
    normalized.sort_unstable();
    normalized.dedup();

    let runs = ordinal_runs(&normalized);
    let override_count = normalized.len();
    let override_run_count = runs.len();
    let max_override_run_length = runs.iter().map(|(_, len)| *len).max().unwrap_or(0);
    let untouched_window_count = target_window_count.saturating_sub(override_count);

    let override_density_ppm = if target_window_count == 0 {
        0
    } else {
        scaled_ppm(override_count, target_window_count)
    };

    let untouched_window_pct_ppm = if target_window_count == 0 {
        1_000_000
    } else {
        scaled_ppm(untouched_window_count, target_window_count)
    };

    let mode_penalty_exact = match mode {
        OverridePathMode::None => 0,
        OverridePathMode::Bridge => 0,
        OverridePathMode::Delta => 0,
        OverridePathMode::Runs => 0,
        OverridePathMode::Ordinals => 64,
    };

    let closure_penalty_exact = override_count
        .saturating_mul(CLOSURE_PER_OVERRIDE_EXACT)
        .saturating_add(override_run_count.saturating_mul(CLOSURE_PER_RUN_EXACT))
        .saturating_add(path_bytes_exact.saturating_mul(CLOSURE_PER_PATH_BYTE_EXACT))
        .saturating_add(mode_penalty_exact);

    ClosureShapeMetrics {
        override_count,
        override_run_count,
        max_override_run_length,
        untouched_window_count,
        override_density_ppm,
        untouched_window_pct_ppm,
        mode_penalty_exact,
        closure_penalty_exact,
    }
}

pub(crate) fn compute_bridge_closure_penalty_exact(
    mode: OverridePathMode,
    selected_count: usize,
    bridge_segment_count: usize,
    path_bytes_exact: usize,
    target_window_count: usize,
) -> usize {
    let kind = bridge_object_kind_from_shape(mode, selected_count, bridge_segment_count);
    if kind != BridgeObjectKind::None {
        return bridge_object_closure_penalty_exact(
            kind,
            selected_count,
            bridge_segment_count,
            target_window_count,
        );
    }

    let dense_all_windows_penalty =
        if selected_count == target_window_count && target_window_count != 0 {
            BRIDGE_CLOSURE_DENSE_ALL_WINDOWS_EXACT
        } else {
            0
        };

    let mode_penalty_exact = match mode {
        OverridePathMode::Ordinals => BRIDGE_CLOSURE_ORDINAL_MODE_EXACT,
        _ => 0,
    };

    bridge_segment_count
        .saturating_mul(BRIDGE_CLOSURE_PER_SEGMENT_EXACT)
        .saturating_add(path_bytes_exact.saturating_mul(BRIDGE_CLOSURE_PER_PATH_BYTE_EXACT))
        .saturating_add(dense_all_windows_penalty)
        .saturating_add(mode_penalty_exact)
}

pub(crate) fn ordinal_runs(ordinals: &[usize]) -> Vec<(usize, usize)> {
    if ordinals.is_empty() {
        return Vec::new();
    }

    let mut runs = Vec::new();
    let mut start = ordinals[0];
    let mut prev = ordinals[0];
    let mut len = 1usize;

    for ordinal in ordinals.iter().copied().skip(1) {
        if ordinal == prev + 1 {
            len += 1;
        } else {
            runs.push((start, len));
            start = ordinal;
            len = 1;
        }
        prev = ordinal;
    }

    runs.push((start, len));
    runs
}

fn maybe_promote_bridge_plan(
    best: &SelectedFilePlan,
    candidates: &[OverrideCandidateRef],
    exact_subset_limit: usize,
    objective: BodySelectObjective,
    target_window_count: usize,
    closure_bridge_first: bool,
) -> SelectedFilePlan {
    if !closure_bridge_first || objective != BodySelectObjective::ClosureTotal {
        return best.clone();
    }

    let frontier =
        analyze_override_frontier(candidates, exact_subset_limit, target_window_count, true);

    let Some(candidate) = frontier.best_non_empty_bridge.as_ref() else {
        return best.clone();
    };

    let Some(bridge_score) =
        score_frontier_candidate(candidate, candidates, target_window_count, true)
    else {
        return best.clone();
    };

    if best.selected_window_ordinals.is_empty() {
        if !should_promote_bridge_candidate(candidate, &frontier, target_window_count) {
            return best.clone();
        }
        return selected_plan_from_score(&bridge_score);
    }

    if best.uses_bridge_object_semantics() {
        return best.clone();
    }

    let Some(current_score) = score_selected_plan(best, candidates, target_window_count, true) else {
        return best.clone();
    };

    if is_better_under_lens(
        &bridge_score,
        &current_score,
        FrontierLens::Bridge,
        target_window_count,
    ) {
        return selected_plan_from_score(&bridge_score);
    }

    best.clone()
}

fn should_promote_bridge_candidate(
    candidate: &OverrideFrontierCandidate,
    frontier: &OverrideFrontierDiagnostics,
    target_window_count: usize,
) -> bool {
    if candidate.selected_count == 0 {
        return false;
    }

    if candidate.bridge_segment_count == 0
        || candidate.bridge_segment_count > BRIDGE_PROMOTE_MAX_SEGMENTS_EXACT
    {
        return false;
    }

    let max_promoted_windows = bridge_promote_max_windows(target_window_count);
    if candidate.bridge_window_count == 0 || candidate.bridge_window_count > max_promoted_windows {
        return false;
    }

    let gap_vs_empty = candidate.bridge_first_net_total_delta_exact
        - frontier.best_empty.bridge_first_net_total_delta_exact;

    gap_vs_empty <= BRIDGE_PROMOTE_MAX_GAP_VS_EMPTY_EXACT
}

fn bridge_promote_max_windows(target_window_count: usize) -> usize {
    let quarter = target_window_count / 4;
    quarter.max(2)
}

fn effective_exact_subset_limit(exact_subset_limit: usize, bridge_aware: bool) -> usize {
    if bridge_aware {
        exact_subset_limit.max(BRIDGE_EXACT_SUBSET_FLOOR_CANDIDATES)
    } else {
        exact_subset_limit
    }
}

fn should_use_exact_subset_search(
    candidate_count: usize,
    subset_count: u64,
    exact_subset_limit: usize,
    bridge_aware: bool,
) -> bool {
    let effective_limit = effective_exact_subset_limit(exact_subset_limit, bridge_aware);
    if candidate_count > effective_limit {
        return false;
    }

    let cap = if bridge_aware {
        MAX_BRIDGE_EXACT_SUBSET_COUNT
    } else {
        MAX_STANDARD_EXACT_SUBSET_COUNT
    };

    subset_count <= cap
}

fn score_frontier_candidate(
    candidate: &OverrideFrontierCandidate,
    candidates: &[OverrideCandidateRef],
    target_window_count: usize,
    allow_bridge_path: bool,
) -> Option<OverrideSubsetScore> {
    let subset = collect_subset_for_ordinals(candidates, &candidate.ordinals)?;
    Some(score_override_subset(
        &subset,
        target_window_count,
        allow_bridge_path,
    ))
}

fn score_selected_plan(
    plan: &SelectedFilePlan,
    candidates: &[OverrideCandidateRef],
    target_window_count: usize,
    allow_bridge_path: bool,
) -> Option<OverrideSubsetScore> {
    let subset = collect_subset_for_ordinals(candidates, &plan.selected_window_ordinals)?;
    Some(score_override_subset(
        &subset,
        target_window_count,
        allow_bridge_path,
    ))
}

fn collect_subset_for_ordinals(
    candidates: &[OverrideCandidateRef],
    ordinals: &[usize],
) -> Option<Vec<OverrideCandidateRef>> {
    let mut out = Vec::with_capacity(ordinals.len());

    for ordinal in ordinals {
        let row = candidates
            .iter()
            .copied()
            .find(|row| row.target_ordinal == *ordinal)?;
        out.push(row);
    }

    Some(out)
}

fn selected_plan_from_frontier_candidate(
    candidate: &OverrideFrontierCandidate,
    target_window_count: usize,
) -> SelectedFilePlan {
    let plan = choose_best_override_path_plan(&candidate.ordinals, true);
    let closure_shape = compute_closure_shape_metrics(
        plan.mode,
        candidate.path_bytes_exact,
        &candidate.ordinals,
        target_window_count,
    );
    let bridge_object_kind = bridge_object_kind_from_shape(
        plan.mode,
        candidate.bridge_window_count,
        candidate.bridge_segment_count,
    );
    let uses_bridge_object = bridge_object_kind != BridgeObjectKind::None;

    SelectedFilePlan {
        mode: plan.mode,
        path_bytes_exact: candidate.path_bytes_exact,
        selected_window_ordinals: candidate.ordinals.clone(),
        bridge_segment_count: candidate.bridge_segment_count,
        bridge_window_count: candidate.bridge_window_count,
        bridge_first_penalty_exact: candidate.bridge_first_penalty_exact,
        bridge_object_kind,
        bridge_object_count: if uses_bridge_object {
            candidate.bridge_segment_count
        } else {
            0
        },
        bridge_object_window_count: if uses_bridge_object {
            candidate.bridge_window_count
        } else {
            0
        },
        bridge_object_path_mode: if uses_bridge_object {
            plan.mode
        } else {
            OverridePathMode::None
        },
        bridge_object_path_bytes_exact: if uses_bridge_object {
            candidate.path_bytes_exact
        } else {
            0
        },
        closure_shape,
    }
}

fn keep_candidate(gain_exact: usize, allow_zero_gain: bool) -> bool {
    gain_exact > 0 || (allow_zero_gain && gain_exact == 0)
}

fn empty_plan(target_window_count: usize) -> SelectedFilePlan {
    let shape = compute_closure_shape_metrics(OverridePathMode::None, 0, &[], target_window_count);
    SelectedFilePlan {
        mode: OverridePathMode::None,
        path_bytes_exact: 0,
        selected_window_ordinals: Vec::new(),
        bridge_segment_count: 0,
        bridge_window_count: 0,
        bridge_first_penalty_exact: bridge_first_penalty_exact(
            OverridePathMode::None,
            0,
            0,
            0,
            target_window_count,
        ),
        bridge_object_kind: BridgeObjectKind::None,
        bridge_object_count: 0,
        bridge_object_window_count: 0,
        bridge_object_path_mode: OverridePathMode::None,
        bridge_object_path_bytes_exact: 0,
        closure_shape: shape,
    }
}

fn select_override_plan_selected_target(
    candidates: &[OverrideCandidateRef],
    target_window_count: usize,
) -> SelectedFilePlan {
    let ordinals = candidates
        .iter()
        .map(|row| row.target_ordinal)
        .collect::<Vec<_>>();
    let plan = choose_best_override_path_plan(&ordinals, false);
    let closure_shape =
        compute_closure_shape_metrics(plan.mode, plan.bytes, &plan.ordinals, target_window_count);
    let bridge_segment_count = ordinal_runs(&plan.ordinals).len();
    let bridge_window_count = plan.ordinals.len();

    SelectedFilePlan {
        mode: plan.mode,
        path_bytes_exact: plan.bytes,
        selected_window_ordinals: plan.ordinals.clone(),
        bridge_segment_count,
        bridge_window_count,
        bridge_first_penalty_exact: bridge_first_penalty_exact(
            plan.mode,
            bridge_window_count,
            bridge_segment_count,
            plan.bytes,
            target_window_count,
        ),
        bridge_object_kind: BridgeObjectKind::None,
        bridge_object_count: 0,
        bridge_object_window_count: 0,
        bridge_object_path_mode: OverridePathMode::None,
        bridge_object_path_bytes_exact: 0,
        closure_shape,
    }
}

fn select_override_plan_exact(
    candidates: &[OverrideCandidateRef],
    subset_count: u64,
    objective: BodySelectObjective,
    target_window_count: usize,
    closure_bridge_first: bool,
    allow_bridge_path: bool,
) -> SelectedFilePlan {
    let mut best = score_override_subset(&[], target_window_count, allow_bridge_path);

    for mask in 1..subset_count {
        let mut subset = Vec::new();
        for (bit, row) in candidates.iter().enumerate() {
            if (mask & (1u64 << bit)) != 0 {
                subset.push(*row);
            }
        }

        let score = score_override_subset(&subset, target_window_count, allow_bridge_path);
        if is_better_override_score(
            &score,
            &best,
            objective,
            closure_bridge_first,
            target_window_count,
        ) {
            best = score;
        }
    }

    selected_plan_from_score(&best)
}

fn select_override_plan_greedy(
    candidates: &[OverrideCandidateRef],
    objective: BodySelectObjective,
    target_window_count: usize,
    closure_bridge_first: bool,
    allow_bridge_path: bool,
) -> SelectedFilePlan {
    let mut remaining = candidates.to_vec();
    remaining.sort_by_key(|row| row.target_ordinal);

    let mut selected = Vec::<OverrideCandidateRef>::new();
    let mut best = score_override_subset(&selected, target_window_count, allow_bridge_path);

    loop {
        let mut best_next = best.clone();
        let mut best_idx = None;

        for (idx, candidate) in remaining.iter().enumerate() {
            let mut trial = selected.clone();
            trial.push(*candidate);
            let score = score_override_subset(&trial, target_window_count, allow_bridge_path);
            if is_better_override_score(
                &score,
                &best_next,
                objective,
                closure_bridge_first,
                target_window_count,
            ) {
                best_next = score;
                best_idx = Some(idx);
            }
        }

        match best_idx {
            Some(idx) => {
                selected.push(remaining.remove(idx));
                best = best_next;
            }
            None => break,
        }
    }

    selected_plan_from_score(&best)
}

fn selected_plan_from_score(score: &OverrideSubsetScore) -> SelectedFilePlan {
    let bridge_object_kind = bridge_object_kind_from_shape(
        score.mode,
        score.bridge_window_count,
        score.bridge_segment_count,
    );
    let uses_bridge_object = bridge_object_kind != BridgeObjectKind::None;

    SelectedFilePlan {
        mode: score.mode,
        path_bytes_exact: score.path_bytes_exact,
        selected_window_ordinals: score.ordinals.clone(),
        bridge_segment_count: score.bridge_segment_count,
        bridge_window_count: score.bridge_window_count,
        bridge_first_penalty_exact: score.bridge_first_penalty_exact,
        bridge_object_kind,
        bridge_object_count: if uses_bridge_object {
            score.bridge_segment_count
        } else {
            0
        },
        bridge_object_window_count: if uses_bridge_object {
            score.bridge_window_count
        } else {
            0
        },
        bridge_object_path_mode: if uses_bridge_object {
            score.mode
        } else {
            OverridePathMode::None
        },
        bridge_object_path_bytes_exact: if uses_bridge_object {
            score.path_bytes_exact
        } else {
            0
        },
        closure_shape: score.closure_shape,
    }
}

fn score_override_subset(
    subset: &[OverrideCandidateRef],
    target_window_count: usize,
    allow_bridge_path: bool,
) -> OverrideSubsetScore {
    let total_gain_exact = subset.iter().map(|row| row.gain_exact as i64).sum::<i64>();
    let ordinals = subset.iter().map(|row| row.target_ordinal).collect::<Vec<_>>();
    let plan = choose_best_override_path_plan(&ordinals, allow_bridge_path);
    let closure_shape =
        compute_closure_shape_metrics(plan.mode, plan.bytes, &plan.ordinals, target_window_count);
    let runs = ordinal_runs(&plan.ordinals);
    let bridge_segment_count = runs.len();
    let bridge_window_count = plan.ordinals.len();
    let bridge_first_penalty_exact = bridge_first_penalty_exact(
        plan.mode,
        bridge_window_count,
        bridge_segment_count,
        plan.bytes,
        target_window_count,
    );

    let codec_net_total_delta_exact = plan.bytes as i64 - total_gain_exact;
    let closure_net_total_delta_exact =
        codec_net_total_delta_exact + closure_shape.closure_penalty_exact as i64;
    let bridge_first_net_total_delta_exact =
        codec_net_total_delta_exact + bridge_first_penalty_exact as i64;

    OverrideSubsetScore {
        mode: plan.mode,
        mode_rank: plan.mode_rank,
        ordinals: plan.ordinals.clone(),
        total_gain_exact,
        path_bytes_exact: plan.bytes,
        selected_count: plan.ordinals.len(),
        run_count: closure_shape.override_run_count,
        max_run_length: closure_shape.max_override_run_length,
        closure_shape,
        codec_net_total_delta_exact,
        closure_net_total_delta_exact,
        bridge_segment_count,
        bridge_window_count,
        bridge_first_penalty_exact,
        bridge_first_net_total_delta_exact,
    }
}

fn is_better_override_score(
    a: &OverrideSubsetScore,
    b: &OverrideSubsetScore,
    objective: BodySelectObjective,
    closure_bridge_first: bool,
    target_window_count: usize,
) -> bool {
    match objective {
        BodySelectObjective::SelectedTotal => (
            a.codec_net_total_delta_exact,
            a.path_bytes_exact,
            a.selected_count,
            a.run_count,
            a.bridge_segment_count,
            std::cmp::Reverse(a.max_run_length),
            a.mode_rank,
            a.ordinals.clone(),
        ) < (
            b.codec_net_total_delta_exact,
            b.path_bytes_exact,
            b.selected_count,
            b.run_count,
            b.bridge_segment_count,
            std::cmp::Reverse(b.max_run_length),
            b.mode_rank,
            b.ordinals.clone(),
        ),
        BodySelectObjective::ClosureTotal => {
            if closure_bridge_first {
                bridge_first_tuple(a, target_window_count) < bridge_first_tuple(b, target_window_count)
            } else {
                (
                    a.closure_net_total_delta_exact,
                    a.codec_net_total_delta_exact,
                    a.selected_count,
                    a.run_count,
                    a.path_bytes_exact,
                    a.bridge_segment_count,
                    std::cmp::Reverse(a.max_run_length),
                    a.mode_rank,
                    a.ordinals.clone(),
                ) < (
                    b.closure_net_total_delta_exact,
                    b.codec_net_total_delta_exact,
                    b.selected_count,
                    b.run_count,
                    b.path_bytes_exact,
                    b.bridge_segment_count,
                    std::cmp::Reverse(b.max_run_length),
                    b.mode_rank,
                    b.ordinals.clone(),
                )
            }
        }
        BodySelectObjective::SelectedTarget => unreachable!("selected-target uses direct selection"),
    }
}

fn analyze_override_frontier_exact(
    candidates: &[OverrideCandidateRef],
    subset_count: u64,
    target_window_count: usize,
) -> (
    Option<OverrideSubsetScore>,
    Option<OverrideSubsetScore>,
    Option<OverrideSubsetScore>,
) {
    let mut best_selected = None::<OverrideSubsetScore>;
    let mut best_closure = None::<OverrideSubsetScore>;
    let mut best_bridge = None::<OverrideSubsetScore>;

    for mask in 1..subset_count {
        let mut subset = Vec::new();
        for (bit, row) in candidates.iter().enumerate() {
            if (mask & (1u64 << bit)) != 0 {
                subset.push(*row);
            }
        }

        let classic_score = score_override_subset(&subset, target_window_count, false);
        update_best_score(
            &mut best_selected,
            &classic_score,
            FrontierLens::Selected,
            target_window_count,
        );
        update_best_score(
            &mut best_closure,
            &classic_score,
            FrontierLens::Closure,
            target_window_count,
        );

        let bridge_score = score_override_subset(&subset, target_window_count, true);
        update_best_score(
            &mut best_bridge,
            &bridge_score,
            FrontierLens::Bridge,
            target_window_count,
        );
    }

    (best_selected, best_closure, best_bridge)
}

fn greedy_best_non_empty(
    candidates: &[OverrideCandidateRef],
    target_window_count: usize,
    lens: FrontierLens,
    allow_bridge_path: bool,
) -> Option<OverrideSubsetScore> {
    let mut remaining = candidates.to_vec();
    remaining.sort_by_key(|row| row.target_ordinal);

    let mut selected = Vec::<OverrideCandidateRef>::new();
    let use_bridge_path = allow_bridge_path || matches!(lens, FrontierLens::Bridge);
    let mut current_best = score_override_subset(&selected, target_window_count, use_bridge_path);
    let mut global_best = None::<OverrideSubsetScore>;

    loop {
        let mut best_extension_idx = None::<usize>;
        let mut best_extension_score = None::<OverrideSubsetScore>;

        for (idx, candidate) in remaining.iter().enumerate() {
            let mut trial = selected.clone();
            trial.push(*candidate);
            let score = score_override_subset(&trial, target_window_count, use_bridge_path);

            update_best_score(&mut global_best, &score, lens, target_window_count);

            match &best_extension_score {
                Some(existing) => {
                    if is_better_under_lens(&score, existing, lens, target_window_count) {
                        best_extension_idx = Some(idx);
                        best_extension_score = Some(score);
                    }
                }
                None => {
                    best_extension_idx = Some(idx);
                    best_extension_score = Some(score);
                }
            }
        }

        let Some(idx) = best_extension_idx else {
            break;
        };
        let Some(best_score) = best_extension_score else {
            break;
        };

        if selected.is_empty()
            || is_better_under_lens(&best_score, &current_best, lens, target_window_count)
        {
            selected.push(remaining.remove(idx));
            current_best = best_score;
        } else {
            break;
        }
    }

    global_best
}

fn frontier_candidate_from_score(score: &OverrideSubsetScore) -> OverrideFrontierCandidate {
    OverrideFrontierCandidate {
        ordinals: score.ordinals.clone(),
        total_gain_exact: score.total_gain_exact,
        selected_count: score.selected_count,
        run_count: score.run_count,
        max_run_length: score.max_run_length,
        path_bytes_exact: score.path_bytes_exact,
        codec_net_total_delta_exact: score.codec_net_total_delta_exact,
        closure_net_total_delta_exact: score.closure_net_total_delta_exact,
        bridge_segment_count: score.bridge_segment_count,
        bridge_window_count: score.bridge_window_count,
        bridge_first_penalty_exact: score.bridge_first_penalty_exact,
        bridge_first_net_total_delta_exact: score.bridge_first_net_total_delta_exact,
    }
}

fn update_best_score(
    slot: &mut Option<OverrideSubsetScore>,
    candidate: &OverrideSubsetScore,
    lens: FrontierLens,
    target_window_count: usize,
) {
    match slot {
        Some(current) => {
            if is_better_under_lens(candidate, current, lens, target_window_count) {
                *slot = Some(candidate.clone());
            }
        }
        None => {
            *slot = Some(candidate.clone());
        }
    }
}

fn is_better_under_lens(
    a: &OverrideSubsetScore,
    b: &OverrideSubsetScore,
    lens: FrontierLens,
    target_window_count: usize,
) -> bool {
    match lens {
        FrontierLens::Selected => (
            a.codec_net_total_delta_exact,
            a.path_bytes_exact,
            a.selected_count,
            a.run_count,
            a.bridge_segment_count,
            std::cmp::Reverse(a.max_run_length),
            a.mode_rank,
            a.ordinals.clone(),
        ) < (
            b.codec_net_total_delta_exact,
            b.path_bytes_exact,
            b.selected_count,
            b.run_count,
            b.bridge_segment_count,
            std::cmp::Reverse(b.max_run_length),
            b.mode_rank,
            b.ordinals.clone(),
        ),
        FrontierLens::Closure => (
            a.closure_net_total_delta_exact,
            a.codec_net_total_delta_exact,
            a.selected_count,
            a.run_count,
            a.path_bytes_exact,
            a.bridge_segment_count,
            std::cmp::Reverse(a.max_run_length),
            a.mode_rank,
            a.ordinals.clone(),
        ) < (
            b.closure_net_total_delta_exact,
            b.codec_net_total_delta_exact,
            b.selected_count,
            b.run_count,
            b.path_bytes_exact,
            b.bridge_segment_count,
            std::cmp::Reverse(b.max_run_length),
            b.mode_rank,
            b.ordinals.clone(),
        ),
        FrontierLens::Bridge => bridge_first_tuple(a, target_window_count)
            < bridge_first_tuple(b, target_window_count),
    }
}

fn bridge_first_penalty_exact(
    mode: OverridePathMode,
    selected_count: usize,
    run_count: usize,
    path_bytes_exact: usize,
    target_window_count: usize,
) -> usize {
    let bridge_kind = bridge_object_kind_from_shape(mode, selected_count, run_count);
    if bridge_kind != BridgeObjectKind::None {
        return bridge_object_first_penalty_exact(
            bridge_kind,
            selected_count,
            run_count,
            target_window_count,
        );
    }

    let dense_all_windows_penalty =
        if selected_count == target_window_count && target_window_count != 0 {
            BRIDGE_FIRST_DENSE_ALL_WINDOWS_EXACT
        } else {
            0
        };

    let extra_windows_inside_runs = selected_count.saturating_sub(run_count);
    let base = selected_count
        .saturating_mul(BRIDGE_FIRST_PER_OVERRIDE_EXACT)
        .saturating_add(run_count.saturating_mul(BRIDGE_FIRST_PER_RUN_EXACT))
        .saturating_add(path_bytes_exact.saturating_mul(BRIDGE_FIRST_PER_PATH_BYTE_EXACT))
        .saturating_add(dense_all_windows_penalty);

    base.saturating_sub(
        extra_windows_inside_runs.saturating_mul(BRIDGE_FIRST_EXTRA_WINDOW_CREDIT_EXACT),
    )
}

fn bridge_first_tuple(
    score: &OverrideSubsetScore,
    _target_window_count: usize,
) -> (i64, usize, usize, usize, usize, std::cmp::Reverse<usize>, u8, Vec<usize>) {
    (
        score.bridge_first_net_total_delta_exact,
        score.bridge_segment_count,
        score.run_count,
        score.path_bytes_exact,
        score.selected_count,
        std::cmp::Reverse(score.max_run_length),
        score.mode_rank,
        score.ordinals.clone(),
    )
}

pub(crate) fn choose_best_override_path_plan(
    ordinals: &[usize],
    allow_bridge_path: bool,
) -> OverridePathPlan {
    if ordinals.is_empty() {
        return OverridePathPlan {
            mode: OverridePathMode::None,
            mode_rank: 0,
            bytes: 0,
            ordinals: Vec::new(),
        };
    }

    let mut normalized = ordinals.to_vec();
    normalized.sort_unstable();
    normalized.dedup();

    let mut plans = vec![
        OverridePathPlan {
            mode: OverridePathMode::Delta,
            mode_rank: path_mode_tie_rank(OverridePathMode::Delta, &normalized, allow_bridge_path),
            bytes: override_path_bytes_delta(&normalized),
            ordinals: normalized.clone(),
        },
        OverridePathPlan {
            mode: OverridePathMode::Runs,
            mode_rank: path_mode_tie_rank(OverridePathMode::Runs, &normalized, allow_bridge_path),
            bytes: override_path_bytes_runs(&normalized),
            ordinals: normalized.clone(),
        },
        OverridePathPlan {
            mode: OverridePathMode::Ordinals,
            mode_rank: path_mode_tie_rank(
                OverridePathMode::Ordinals,
                &normalized,
                allow_bridge_path,
            ),
            bytes: override_path_bytes_ordinals(&normalized),
            ordinals: normalized.clone(),
        },
    ];

    if allow_bridge_path && bridge_candidate_kind_from_ordinals(&normalized) != BridgeObjectKind::None
    {
        plans.push(OverridePathPlan {
            mode: OverridePathMode::Bridge,
            mode_rank: path_mode_tie_rank(OverridePathMode::Bridge, &normalized, allow_bridge_path),
            bytes: override_path_bytes_bridge(&normalized),
            ordinals: normalized.clone(),
        });
    }

    plans
        .into_iter()
        .min_by_key(|plan| {
            (
                plan.bytes,
                plan.mode_rank,
                plan.mode.tie_rank(),
                plan.ordinals.clone(),
            )
        })
        .expect("override path plans should not be empty")
}

fn path_mode_tie_rank(
    mode: OverridePathMode,
    ordinals: &[usize],
    allow_bridge_path: bool,
) -> u8 {
    let bridge_kind = if allow_bridge_path {
        bridge_candidate_kind_from_ordinals(ordinals)
    } else {
        BridgeObjectKind::None
    };

    if bridge_kind != BridgeObjectKind::None {
        return match mode {
            OverridePathMode::Bridge => 0,
            OverridePathMode::Runs => 1,
            OverridePathMode::Delta => 2,
            OverridePathMode::Ordinals => 3,
            OverridePathMode::None => 4,
        };
    }

    let has_contiguous_run = ordinal_runs(ordinals).iter().any(|(_, len)| *len >= 2);

    if has_contiguous_run {
        match mode {
            OverridePathMode::Runs => 0,
            OverridePathMode::Delta => 1,
            OverridePathMode::Ordinals => 2,
            OverridePathMode::Bridge => 3,
            OverridePathMode::None => 4,
        }
    } else {
        mode.tie_rank()
    }
}

fn override_path_bytes_ordinals(ordinals: &[usize]) -> usize {
    1 + varint_len(ordinals.len() as u64)
        + ordinals
            .iter()
            .map(|ordinal| varint_len(*ordinal as u64))
            .sum::<usize>()
}

fn override_path_bytes_delta(ordinals: &[usize]) -> usize {
    let mut bytes = 1 + varint_len(ordinals.len() as u64);
    let mut prev = 0usize;

    for (idx, ordinal) in ordinals.iter().enumerate() {
        let delta = if idx == 0 {
            *ordinal
        } else {
            ordinal.saturating_sub(prev)
        };
        bytes += varint_len(delta as u64);
        prev = *ordinal;
    }

    bytes
}

fn override_path_bytes_runs(ordinals: &[usize]) -> usize {
    let runs = ordinal_runs(ordinals);
    1 + varint_len(runs.len() as u64)
        + runs
            .iter()
            .map(|(start, len)| varint_len(*start as u64) + varint_len(*len as u64))
            .sum::<usize>()
}

fn override_path_bytes_bridge(ordinals: &[usize]) -> usize {
    let runs = ordinal_runs(ordinals);
    let kind = bridge_candidate_kind_from_ordinals(ordinals);

    match kind {
        BridgeObjectKind::None => usize::MAX,
        BridgeObjectKind::Singleton => varint_len(ordinals[0] as u64),
        BridgeObjectKind::Run => {
            let (start, len) = runs[0];
            varint_len(start as u64) + varint_len(len as u64)
        }
        BridgeObjectKind::SparseFamily => {
            varint_len(runs.len() as u64)
                + runs
                    .iter()
                    .map(|(start, len)| varint_len(*start as u64) + varint_len(*len as u64))
                    .sum::<usize>()
        }
    }
}

fn bridge_candidate_kind_from_ordinals(ordinals: &[usize]) -> BridgeObjectKind {
    let runs = ordinal_runs(ordinals);
    bridge_object_kind_from_counts(ordinals.len(), runs.len())
}

fn bridge_object_kind_from_counts(
    selected_count: usize,
    bridge_segment_count: usize,
) -> BridgeObjectKind {
    if selected_count == 0 || bridge_segment_count == 0 {
        return BridgeObjectKind::None;
    }

    if bridge_segment_count == 1 && selected_count == 1 {
        return BridgeObjectKind::Singleton;
    }

    if bridge_segment_count == 1 && selected_count <= 8 {
        return BridgeObjectKind::Run;
    }

    if bridge_segment_count <= 2 && selected_count <= 4 {
        return BridgeObjectKind::SparseFamily;
    }

    BridgeObjectKind::None
}

fn bridge_object_closure_penalty_exact(
    kind: BridgeObjectKind,
    selected_count: usize,
    _bridge_segment_count: usize,
    target_window_count: usize,
) -> usize {
    let dense_all_windows_penalty =
        if selected_count == target_window_count && target_window_count != 0 {
            BRIDGE_CLOSURE_DENSE_ALL_WINDOWS_EXACT
        } else {
            0
        };

    let base = match kind {
        BridgeObjectKind::None => 0,
        BridgeObjectKind::Singleton => BRIDGE_OBJECT_CLOSURE_SINGLETON_BASE_EXACT,
        BridgeObjectKind::Run => BRIDGE_OBJECT_CLOSURE_RUN_BASE_EXACT,
        BridgeObjectKind::SparseFamily => BRIDGE_OBJECT_CLOSURE_SPARSE_FAMILY_BASE_EXACT,
    };

    base.saturating_add(dense_all_windows_penalty)
}

fn bridge_object_first_penalty_exact(
    kind: BridgeObjectKind,
    selected_count: usize,
    _bridge_segment_count: usize,
    target_window_count: usize,
) -> usize {
    let dense_all_windows_penalty =
        if selected_count == target_window_count && target_window_count != 0 {
            BRIDGE_OBJECT_FIRST_DENSE_ALL_WINDOWS_EXACT
        } else {
            0
        };

    let base = match kind {
        BridgeObjectKind::None => 0,
        BridgeObjectKind::Singleton => BRIDGE_OBJECT_FIRST_SINGLETON_BASE_EXACT,
        BridgeObjectKind::Run => BRIDGE_OBJECT_FIRST_RUN_BASE_EXACT,
        BridgeObjectKind::SparseFamily => BRIDGE_OBJECT_FIRST_SPARSE_FAMILY_BASE_EXACT,
    };

    base.saturating_add(dense_all_windows_penalty)
}

fn exact_subset_count(len: usize) -> u64 {
    if len >= 63 {
        u64::MAX
    } else {
        1u64 << len
    }
}

fn scaled_ppm(num: usize, den: usize) -> u32 {
    if den == 0 {
        return 0;
    }
    (((num as u128) * 1_000_000u128) / den as u128) as u32
}

fn varint_len(mut value: u64) -> usize {
    let mut bytes = 1usize;
    while value >= 0x80 {
        value >>= 7;
        bytes += 1;
    }
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn choose_best_override_path_plan_prefers_runs_for_dense_sequence_without_bridge_mode() {
        let plan = choose_best_override_path_plan(&[4, 5, 6, 7], false);
        assert_eq!(plan.mode, OverridePathMode::Runs);
    }

    #[test]
    fn select_override_plan_skips_unprofitable_singleton_codec_total() {
        let candidates = vec![OverrideCandidateRef {
            window_idx: 0,
            target_ordinal: 11,
            gain_exact: 1,
        }];
        let plan = select_override_plan(
            &candidates,
            20,
            BodySelectObjective::SelectedTotal,
            12,
            false,
        );
        assert_eq!(plan.mode, OverridePathMode::None);
        assert_eq!(plan.path_bytes_exact, 0);
        assert!(plan.selected_window_ordinals.is_empty());
    }

    #[test]
    fn selected_target_takes_all_positive_gain_candidates() {
        let candidates = vec![
            OverrideCandidateRef {
                window_idx: 0,
                target_ordinal: 3,
                gain_exact: 2,
            },
            OverrideCandidateRef {
                window_idx: 1,
                target_ordinal: 4,
                gain_exact: 3,
            },
        ];

        let plan = select_override_plan(
            &candidates,
            20,
            BodySelectObjective::SelectedTarget,
            8,
            false,
        );

        assert_eq!(plan.selected_window_ordinals, vec![3, 4]);
        assert_eq!(plan.path_bytes_exact, 4);
        assert_eq!(plan.closure_shape.override_count, 2);
        assert_eq!(plan.closure_shape.override_run_count, 1);
        assert_eq!(plan.closure_shape.max_override_run_length, 2);
        assert_eq!(plan.bridge_segment_count, 1);
        assert_eq!(plan.bridge_window_count, 2);
        assert_eq!(plan.bridge_object_kind, BridgeObjectKind::None);
    }

    #[test]
    fn closure_total_rejects_dense_low_gain_run() {
        let candidates = vec![
            OverrideCandidateRef {
                window_idx: 0,
                target_ordinal: 4,
                gain_exact: 20,
            },
            OverrideCandidateRef {
                window_idx: 1,
                target_ordinal: 5,
                gain_exact: 20,
            },
            OverrideCandidateRef {
                window_idx: 2,
                target_ordinal: 6,
                gain_exact: 20,
            },
            OverrideCandidateRef {
                window_idx: 3,
                target_ordinal: 7,
                gain_exact: 20,
            },
        ];

        let plan = select_override_plan(
            &candidates,
            20,
            BodySelectObjective::ClosureTotal,
            12,
            false,
        );

        assert_eq!(plan.mode, OverridePathMode::None);
        assert!(plan.selected_window_ordinals.is_empty());
    }

    #[test]
    fn closure_bridge_first_prefers_sparse_bridge_run_over_none() {
        let candidates = vec![
            OverrideCandidateRef {
                window_idx: 0,
                target_ordinal: 4,
                gain_exact: 40,
            },
            OverrideCandidateRef {
                window_idx: 1,
                target_ordinal: 5,
                gain_exact: 40,
            },
            OverrideCandidateRef {
                window_idx: 2,
                target_ordinal: 9,
                gain_exact: 3,
            },
            OverrideCandidateRef {
                window_idx: 3,
                target_ordinal: 10,
                gain_exact: 3,
            },
        ];

        let classic = select_override_plan(
            &candidates,
            20,
            BodySelectObjective::ClosureTotal,
            12,
            false,
        );
        assert_eq!(classic.mode, OverridePathMode::None);
        assert!(classic.selected_window_ordinals.is_empty());

        let bridge_first = select_override_plan(
            &candidates,
            20,
            BodySelectObjective::ClosureTotal,
            12,
            true,
        );
        assert_eq!(bridge_first.mode, OverridePathMode::Bridge);
        assert_eq!(bridge_first.selected_window_ordinals, vec![4, 5]);
        assert_eq!(bridge_first.path_bytes_exact, 2);
        assert_eq!(bridge_first.bridge_segment_count, 1);
        assert_eq!(bridge_first.bridge_window_count, 2);
        assert_eq!(bridge_first.bridge_object_kind, BridgeObjectKind::Run);
    }

    #[test]
    fn closure_bridge_first_promotes_near_miss_bridge_singleton() {
        let candidates = vec![OverrideCandidateRef {
            window_idx: 0,
            target_ordinal: 7,
            gain_exact: 5,
        }];

        let classic = select_override_plan(
            &candidates,
            20,
            BodySelectObjective::ClosureTotal,
            11,
            false,
        );
        assert_eq!(classic.mode, OverridePathMode::None);
        assert!(classic.selected_window_ordinals.is_empty());

        let bridge_first = select_override_plan(
            &candidates,
            20,
            BodySelectObjective::ClosureTotal,
            11,
            true,
        );
        assert_eq!(bridge_first.mode, OverridePathMode::Bridge);
        assert_eq!(bridge_first.selected_window_ordinals, vec![7]);
        assert_eq!(bridge_first.bridge_segment_count, 1);
        assert_eq!(bridge_first.bridge_window_count, 1);
        assert_eq!(bridge_first.path_bytes_exact, 1);
        assert_eq!(bridge_first.bridge_object_kind, BridgeObjectKind::Singleton);
    }

    #[test]
    fn closure_bridge_first_can_use_zero_gain_filler_to_merge_bridge_segments() {
        let candidates = vec![
            OverrideCandidateRef {
                window_idx: 0,
                target_ordinal: 7,
                gain_exact: 35,
            },
            OverrideCandidateRef {
                window_idx: 1,
                target_ordinal: 8,
                gain_exact: 0,
            },
            OverrideCandidateRef {
                window_idx: 2,
                target_ordinal: 9,
                gain_exact: 35,
            },
        ];

        let classic = select_override_plan(
            &candidates,
            20,
            BodySelectObjective::ClosureTotal,
            12,
            true,
        );

        assert_eq!(classic.mode, OverridePathMode::Bridge);
        assert_eq!(classic.selected_window_ordinals, vec![7, 8, 9]);
        assert_eq!(classic.bridge_segment_count, 1);
        assert_eq!(classic.bridge_window_count, 3);
        assert!(classic.uses_bridge_object_semantics());
        assert_eq!(classic.bridge_object_kind, BridgeObjectKind::Run);
    }

    #[test]
    fn analyze_override_frontier_distinguishes_closure_from_bridge_first() {
        let candidates = vec![
            OverrideCandidateRef {
                window_idx: 0,
                target_ordinal: 4,
                gain_exact: 40,
            },
            OverrideCandidateRef {
                window_idx: 1,
                target_ordinal: 5,
                gain_exact: 40,
            },
            OverrideCandidateRef {
                window_idx: 2,
                target_ordinal: 9,
                gain_exact: 3,
            },
            OverrideCandidateRef {
                window_idx: 3,
                target_ordinal: 10,
                gain_exact: 3,
            },
        ];

        let diag = analyze_override_frontier(&candidates, 20, 12, false);
        assert_eq!(diag.search_mode, "exact");
        assert_eq!(diag.candidate_count, 4);
        assert!(diag.best_non_empty_closure.is_some());
        assert!(diag.best_non_empty_bridge.is_some());

        let closure = diag.best_non_empty_closure.unwrap();
        let bridge = diag.best_non_empty_bridge.unwrap();

        assert_eq!(closure.ordinals, vec![4]);
        assert_eq!(closure.path_bytes_exact, 3);

        assert_eq!(bridge.ordinals, vec![4, 5]);
        assert_eq!(bridge.path_bytes_exact, 2);
        assert_eq!(bridge.bridge_segment_count, 1);
        assert_eq!(bridge.bridge_window_count, 2);

        assert!(
            closure.closure_net_total_delta_exact > diag.best_empty.closure_net_total_delta_exact
        );
        assert!(
            bridge.bridge_first_net_total_delta_exact
                < diag.best_empty.bridge_first_net_total_delta_exact
        );
    }

    #[test]
    fn analyze_override_frontier_bridge_allows_zero_gain_candidates_when_enabled() {
        let candidates = vec![
            OverrideCandidateRef {
                window_idx: 0,
                target_ordinal: 7,
                gain_exact: 0,
            },
            OverrideCandidateRef {
                window_idx: 1,
                target_ordinal: 8,
                gain_exact: 0,
            },
        ];

        let diag = analyze_override_frontier(&candidates, 20, 12, true);
        assert_eq!(diag.search_mode, "exact");
        assert_eq!(diag.candidate_count, 2);

        let bridge = diag
            .best_non_empty_bridge
            .expect("expected bridge frontier candidate");
        assert_eq!(bridge.ordinals, vec![7]);
        assert_eq!(bridge.bridge_segment_count, 1);
        assert_eq!(bridge.bridge_window_count, 1);
        assert_eq!(bridge.path_bytes_exact, 1);
    }

    #[test]
    fn analyze_override_frontier_uses_exact_search_at_sixteen_bridge_candidates() {
        let candidates = (0usize..16usize)
            .map(|target_ordinal| OverrideCandidateRef {
                window_idx: target_ordinal,
                target_ordinal,
                gain_exact: if target_ordinal % 2 == 0 { 1 } else { 0 },
            })
            .collect::<Vec<_>>();

        let diag = analyze_override_frontier(&candidates, 20, 16, true);
        assert_eq!(diag.search_mode, "exact");
        assert_eq!(diag.candidate_count, 16);
        assert!(diag.best_non_empty_bridge.is_some());
    }

    #[test]
    fn bridge_exact_floor_keeps_sixteen_candidate_bridge_search_exact_even_when_limit_is_lower() {
        let candidates = (0usize..16usize)
            .map(|target_ordinal| OverrideCandidateRef {
                window_idx: target_ordinal,
                target_ordinal,
                gain_exact: if target_ordinal % 2 == 0 { 1 } else { 0 },
            })
            .collect::<Vec<_>>();

        let diag = analyze_override_frontier(&candidates, 8, 16, true);
        assert_eq!(diag.search_mode, "exact");
        assert_eq!(diag.candidate_count, 16);
        assert!(diag.best_non_empty_bridge.is_some());
    }

    #[test]
    fn exact_subset_count_caps_large_candidate_sets() {
        assert_eq!(exact_subset_count(15), 1 << 15);
        assert_eq!(exact_subset_count(63), u64::MAX);
    }
}