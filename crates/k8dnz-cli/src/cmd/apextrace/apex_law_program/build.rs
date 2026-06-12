use anyhow::{anyhow, bail, Context, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::path::Path;

use super::args::BuildArgs;
use super::exec::{run_local_mix, run_manifest_txt, run_surface_scoreboard};
use super::parse::{
    parse_csv_sections, parse_csv_usize_list, parse_manifest_positions, parse_required_i64,
    parse_required_string, parse_required_u64, parse_required_usize, summary_row_map,
};
use super::plan::{
    bridge_object_kind_from_shape, compute_bridge_closure_penalty_exact, ordinal_runs,
    select_override_plan,
};
use super::replay::canonicalize_artifact_selected_payloads;
use super::types::{
    BodyCandidateRole, BodyCandidateScore, BodySelectObjective, BridgeObjectKind,
    BuildMaterialized, LawProgramArtifact, ManifestWindowPos, OverrideCandidateRef,
    ProductionReplayArtifact, ProgramBridgeSegment, ProgramFile, ProgramOverride,
    ProgramSummary, ProgramWindow, ReplayConfig, SurfaceScoreboard,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProductionArtifactMode {
    Compact,
    Retained,
}

fn resolve_production_artifact_mode() -> ProductionArtifactMode {
    match env::var("K8DNZ_PRODUCTION_ARTIFACT_MODE") {
        Ok(raw) => {
            let normalized = raw.trim().to_ascii_lowercase();
            match normalized.as_str() {
                "retained" | "direct" | "oracle" | "full" => ProductionArtifactMode::Retained,
                "compact" | "shipping" | "minimal" | "prod" | "production" | "" => ProductionArtifactMode::Compact,
                _ => {
                    eprintln!(
                        "apex-law-program build: unrecognized K8DNZ_PRODUCTION_ARTIFACT_MODE={} defaulting=compact",
                        raw
                    );
                    ProductionArtifactMode::Compact
                }
            }
        }
        Err(_) => ProductionArtifactMode::Compact,
    }
}

fn build_retained_production_artifact(
    artifact: &LawProgramArtifact,
    stage: &str,
) -> Result<ProductionReplayArtifact> {
    ProductionReplayArtifact::try_from_truth_artifact_retained(artifact).with_context(|| {
        format!(
            "build production artifact chunk_bytes={} target={} {}",
            artifact.summary.default_local_chunk_bytes,
            artifact.summary.target_global_law_id,
            stage,
        )
    })
}

fn build_compact_production_artifact(
    artifact: &LawProgramArtifact,
    stage: &str,
) -> Result<ProductionReplayArtifact> {
    ProductionReplayArtifact::try_from_truth_artifact_compact(artifact).with_context(|| {
        format!(
            "build compact production artifact chunk_bytes={} target={} {}",
            artifact.summary.default_local_chunk_bytes,
            artifact.summary.target_global_law_id,
            stage,
        )
    })
}

fn build_production_artifact(
    artifact: &LawProgramArtifact,
    stage: &str,
) -> Result<ProductionReplayArtifact> {
    match resolve_production_artifact_mode() {
        ProductionArtifactMode::Retained => build_retained_production_artifact(artifact, stage),
        ProductionArtifactMode::Compact => build_compact_production_artifact(artifact, stage),
    }
}

pub(crate) fn materialize_build_public_ark1(
    cli_exe: &Path,
    args: &BuildArgs,
) -> Result<(BuildMaterialized, ProductionReplayArtifact)> {
    let materialized = materialize_build(cli_exe, args)?;
    let production = build_compact_production_artifact(&materialized.artifact, "public_ark1")?;
    Ok((materialized, production))
}

pub(crate) fn materialize_build(cli_exe: &Path, args: &BuildArgs) -> Result<BuildMaterialized> {
    let objective = BodySelectObjective::parse(&args.body_select_objective)?;
    let bridge_closure_comparator = use_bridge_closure_comparator(args, objective);
    let body_candidates = select_body_candidates(args)?;
    let manifest_positions = load_manifest_positions(cli_exe, args)?;
    let bridge_overlay_requested = should_anchor_bridge_after_body_selection(args, objective);
    let mut materials = Vec::<BuildMaterialized>::new();
    let mut baseline_material_indexes = Vec::<usize>::new();

    for (idx, chunk_bytes) in body_candidates.iter().enumerate() {
        let mut trial_args = args.clone();
        trial_args.default_local_chunk_bytes = Some(*chunk_bytes);

        if bridge_overlay_requested {
            trial_args.closure_bridge_first = false;
        }

        eprintln!(
            "apex-law-program build: body candidate {}/{} chunk_bytes={} objective={} bridge_phase={}",
            idx + 1,
            body_candidates.len(),
            chunk_bytes,
            args.body_select_objective,
            if bridge_overlay_requested {
                "anchor-baseline"
            } else {
                "normal"
            },
        );

        let csv_out = run_local_mix(cli_exe, &trial_args, "csv")?;
        let csv_sections = parse_csv_sections(&csv_out.stdout)?;
        let summary_row = summary_row_map(&csv_sections)?;

        let artifact = build_artifact_from_outputs(
            &trial_args,
            objective,
            &summary_row,
            &csv_sections,
            &manifest_positions,
        )?;

        let body_score = body_score_from_artifact(
            &artifact,
            None,
            BodyCandidateRole::BodyCandidate,
        );
        let production_artifact = Some(build_production_artifact(
            &artifact,
            "baseline_candidate",
        )?);
        materials.push(BuildMaterialized {
            artifact,
            production_artifact,
            body_scores: vec![body_score],
            surface_scoreboard: None,
        });
        baseline_material_indexes.push(materials.len() - 1);
    }

    let validate_all = should_validate_all_body_candidates(args, materials.len(), objective);
    let finalist_indexes = if validate_all {
        baseline_material_indexes.clone()
    } else {
        select_finalist_indexes_among(
            &materials,
            &baseline_material_indexes,
            objective,
            resolve_body_validate_top_k(baseline_material_indexes.len()),
            bridge_closure_comparator,
        )?
    };

    eprintln!(
        "apex-law-program build: finalist_count={} finalists={} objective={} validation_scope={}",
        finalist_indexes.len(),
        finalist_indexes
            .iter()
            .map(|idx| materials[*idx].artifact.summary.default_local_chunk_bytes.to_string())
            .collect::<Vec<_>>()
            .join(","),
        args.body_select_objective,
        if validate_all { "all-candidates" } else { "top-k" },
    );

    for &idx in &finalist_indexes {
        let chunk_bytes = materials[idx].artifact.summary.default_local_chunk_bytes;
        eprintln!(
            "apex-law-program build: canonical replay for finalist chunk_bytes={} windows={}",
            chunk_bytes,
            materials[idx].artifact.windows.len()
        );
        canonicalize_artifact_selected_payloads(cli_exe, &mut materials[idx].artifact)
            .with_context(|| {
                format!(
                    "canonicalize artifact selected payloads chunk_bytes={}",
                    chunk_bytes
                )
            })?;
    }

    let baseline_best_idx = if validate_all {
        select_best_materialized_index_among(
            &materials,
            &baseline_material_indexes,
            objective,
            bridge_closure_comparator,
        )?
    } else {
        select_best_materialized_index_among(
            &materials,
            &finalist_indexes,
            objective,
            bridge_closure_comparator,
        )?
    };

    let baseline_best_chunk = materials[baseline_best_idx]
        .artifact
        .summary
        .default_local_chunk_bytes;

    let mut overlay_candidate_indexes = Vec::<usize>::new();

    if bridge_overlay_requested {
        for &idx in &finalist_indexes {
            let chunk_bytes = materials[idx].artifact.summary.default_local_chunk_bytes;
            let overlay = build_bridge_overlay_candidate_for_chunk(
                cli_exe,
                args,
                objective,
                &manifest_positions,
                chunk_bytes,
            )?;
            overlay_candidate_indexes.push(materials.len());
            materials.push(overlay);
        }
    }

    let mut comparison_indexes = finalist_indexes.clone();
    comparison_indexes.extend(overlay_candidate_indexes.iter().copied());
    comparison_indexes.sort_unstable();
    comparison_indexes.dedup();

    if !args.skip_compare_surfaces {
        for &idx in &comparison_indexes {
            if materials[idx].surface_scoreboard.is_none() {
                let chunk_bytes = materials[idx].artifact.summary.default_local_chunk_bytes;
                let surface_scoreboard = run_surface_scoreboard(
                    cli_exe,
                    &materials[idx].artifact,
                    materials[idx]
                        .artifact
                        .summary
                        .selected_total_piecewise_payload_exact,
                )
                .with_context(|| format!("surface scoreboard chunk_bytes={}", chunk_bytes))?;
                materials[idx].surface_scoreboard = Some(surface_scoreboard);
            }
        }
    }

    let best_idx = select_best_materialized_index_among(
        &materials,
        &comparison_indexes,
        objective,
        bridge_closure_comparator,
    )?;

    let best_chunk_bytes = materials[best_idx]
        .artifact
        .summary
        .default_local_chunk_bytes;
    let best_is_overlay = overlay_candidate_indexes.contains(&best_idx);

    let baseline_partner_idx =
        find_materialized_index_for_chunk(&materials, &finalist_indexes, best_chunk_bytes);
    let overlay_partner_idx =
        find_materialized_index_for_chunk(&materials, &overlay_candidate_indexes, best_chunk_bytes);

    let mut anchored_overlay_rows = None;

    match (baseline_partner_idx, overlay_partner_idx) {
        (Some(base_idx), Some(overlay_idx)) => {
            let accepted = best_is_overlay && best_idx == overlay_idx;
            anchored_overlay_rows = Some(build_overlay_diagnostic_rows_from_indexes(
                &materials,
                base_idx,
                overlay_idx,
                objective,
                accepted,
            ));

            if accepted {
                log_overlay_decision(&materials[base_idx], &materials[overlay_idx], objective, true);
                set_overlay_selection_provenance_by_index(
                    &mut materials,
                    overlay_idx,
                    base_idx,
                    objective,
                    true,
                    best_chunk_bytes,
                );
            } else if best_idx == base_idx {
                log_overlay_decision(&materials[base_idx], &materials[overlay_idx], objective, false);
                set_overlay_selection_provenance_by_index(
                    &mut materials,
                    base_idx,
                    overlay_idx,
                    objective,
                    false,
                    best_chunk_bytes,
                );
            } else {
                set_baseline_selection_provenance(&mut materials[best_idx], baseline_best_chunk);
            }
        }
        _ => {
            set_baseline_selection_provenance(&mut materials[best_idx], baseline_best_chunk);
        }
    }

    let mut best = materials.remove(best_idx);

    let mut body_scores = materials
        .into_iter()
        .map(|m| {
            body_score_from_artifact(
                &m.artifact,
                m.surface_scoreboard.as_ref(),
                BodyCandidateRole::BodyCandidate,
            )
        })
        .collect::<Vec<_>>();

    body_scores.push(body_score_from_artifact(
        &best.artifact,
        best.surface_scoreboard.as_ref(),
        BodyCandidateRole::BodyCandidate,
    ));

    if let Some((baseline_row, overlay_row)) = anchored_overlay_rows {
        body_scores.push(baseline_row);
        body_scores.push(overlay_row);
    }

    body_scores.sort_by_key(|row| (row.chunk_bytes, row.role.sort_rank()));
    best.body_scores = body_scores;

    if args.skip_compare_surfaces {
        eprintln!(
            "apex-law-program build: skip compare-surfaces chunk_bytes={} reason=build-flag",
            best.artifact.summary.default_local_chunk_bytes,
        );
    }

    Ok(best)
}

fn build_bridge_overlay_candidate_for_chunk(
    cli_exe: &Path,
    args: &BuildArgs,
    objective: BodySelectObjective,
    manifest_positions: &BTreeMap<(String, usize), ManifestWindowPos>,
    selected_chunk_bytes: usize,
) -> Result<BuildMaterialized> {
    let mut trial_args = args.clone();
    trial_args.default_local_chunk_bytes = Some(selected_chunk_bytes);
    trial_args.closure_bridge_first = true;

    eprintln!(
        "apex-law-program build: anchored bridge overlay chunk_bytes={} objective={}",
        selected_chunk_bytes,
        args.body_select_objective,
    );

    let csv_out = run_local_mix(cli_exe, &trial_args, "csv")?;
    let csv_sections = parse_csv_sections(&csv_out.stdout)?;
    let summary_row = summary_row_map(&csv_sections)?;

    let mut artifact = build_artifact_from_outputs(
        &trial_args,
        objective,
        &summary_row,
        &csv_sections,
        manifest_positions,
    )?;

    canonicalize_artifact_selected_payloads(cli_exe, &mut artifact).with_context(|| {
        format!(
            "canonicalize anchored bridge overlay chunk_bytes={}",
            selected_chunk_bytes
        )
    })?;

    let body_score = body_score_from_artifact(
        &artifact,
        None,
        BodyCandidateRole::AnchoredOverlayCandidate,
    );
    let production_artifact = Some(build_production_artifact(
        &artifact,
        "anchored_overlay",
    )?);
    Ok(BuildMaterialized {
        artifact,
        production_artifact,
        body_scores: vec![body_score],
        surface_scoreboard: None,
    })
}

fn should_anchor_bridge_after_body_selection(
    args: &BuildArgs,
    objective: BodySelectObjective,
) -> bool {
    args.closure_bridge_first && objective == BodySelectObjective::ClosureTotal
}

fn find_materialized_index_for_chunk(
    materials: &[BuildMaterialized],
    indexes: &[usize],
    chunk_bytes: usize,
) -> Option<usize> {
    indexes.iter().copied().find(|idx| {
        materials[*idx]
            .artifact
            .summary
            .default_local_chunk_bytes
            == chunk_bytes
    })
}

fn set_overlay_selection_provenance_by_index(
    materials: &mut [BuildMaterialized],
    target_idx: usize,
    other_idx: usize,
    objective: BodySelectObjective,
    accepted: bool,
    baseline_chunk_bytes: usize,
) {
    if target_idx == other_idx {
        return;
    }

    if target_idx < other_idx {
        let (left, right) = materials.split_at_mut(other_idx);
        let target = &mut left[target_idx];
        let other = &right[0];
        set_overlay_selection_provenance(
            target,
            other,
            objective,
            accepted,
            baseline_chunk_bytes,
        );
    } else {
        let (left, right) = materials.split_at_mut(target_idx);
        let other = &left[other_idx];
        let target = &mut right[0];
        set_overlay_selection_provenance(
            target,
            other,
            objective,
            accepted,
            baseline_chunk_bytes,
        );
    }
}

fn build_overlay_diagnostic_rows_from_indexes(
    materials: &[BuildMaterialized],
    baseline_idx: usize,
    overlay_idx: usize,
    objective: BodySelectObjective,
    accepted: bool,
) -> (BodyCandidateScore, BodyCandidateScore) {
    build_overlay_diagnostic_rows(
        &materials[baseline_idx],
        &materials[overlay_idx],
        objective,
        accepted,
    )
}

fn log_overlay_decision(
    baseline: &BuildMaterialized,
    overlay: &BuildMaterialized,
    objective: BodySelectObjective,
    accepted: bool,
) {
    let baseline_score = body_score_from_artifact(
        &baseline.artifact,
        baseline.surface_scoreboard.as_ref(),
        BodyCandidateRole::BodyCandidate,
    );
    let overlay_score = body_score_from_artifact(
        &overlay.artifact,
        overlay.surface_scoreboard.as_ref(),
        BodyCandidateRole::BodyCandidate,
    );

    let verdict = if accepted { "accepted" } else { "rejected" };

    eprintln!(
        "apex-law-program build: {} anchored bridge overlay chunk_bytes={} comparator={} baseline_total={} baseline_closure={} baseline_bridge_closure={} overlay_total={} overlay_closure={} overlay_bridge_closure={}",
        verdict,
        baseline_score.chunk_bytes,
        overlay_comparator_label(objective),
        baseline.artifact.summary.selected_total_piecewise_payload_exact,
        baseline.artifact.summary.closure_total_exact,
        baseline_score.bridge_closure_total_exact,
        overlay.artifact.summary.selected_total_piecewise_payload_exact,
        overlay.artifact.summary.closure_total_exact,
        overlay_score.bridge_closure_total_exact,
    );
}

fn use_bridge_closure_comparator(
    args: &BuildArgs,
    objective: BodySelectObjective,
) -> bool {
    args.closure_bridge_first && objective == BodySelectObjective::ClosureTotal
}

fn build_overlay_diagnostic_rows(
    baseline: &BuildMaterialized,
    overlay: &BuildMaterialized,
    objective: BodySelectObjective,
    accepted: bool,
) -> (BodyCandidateScore, BodyCandidateScore) {
    let mut baseline_row = body_score_from_artifact(
        &baseline.artifact,
        baseline.surface_scoreboard.as_ref(),
        BodyCandidateRole::AnchoredOverlayBaseline,
    );
    let mut overlay_row = body_score_from_artifact(
        &overlay.artifact,
        overlay.surface_scoreboard.as_ref(),
        BodyCandidateRole::AnchoredOverlayCandidate,
    );

    let status = if accepted { "accepted" } else { "rejected" }.to_string();
    let reason = explain_overlay_decision(&baseline_row, &overlay_row, objective, accepted);
    let comparator = overlay_comparator_label(objective).to_string();

    baseline_row.overlay_decision_status = Some(status.clone());
    baseline_row.overlay_decision_reason = Some(reason.clone());
    baseline_row.overlay_comparator = Some(comparator.clone());
    baseline_row.overlay_pair_chunk_bytes = Some(overlay_row.chunk_bytes);

    overlay_row.overlay_decision_status = Some(status);
    overlay_row.overlay_decision_reason = Some(reason);
    overlay_row.overlay_comparator = Some(comparator);
    overlay_row.overlay_pair_chunk_bytes = Some(baseline_row.chunk_bytes);

    (baseline_row, overlay_row)
}

fn explain_overlay_decision(
    baseline: &BodyCandidateScore,
    overlay: &BodyCandidateScore,
    objective: BodySelectObjective,
    accepted: bool,
) -> String {
    match objective {
        BodySelectObjective::ClosureTotal => {
            if accepted {
                if overlay.bridge_closure_total_exact == baseline.bridge_closure_total_exact
                    && overlay.selected_total_piecewise_payload_exact
                        < baseline.selected_total_piecewise_payload_exact
                {
                    return "bridge_object_total_tied_codec_improved".to_string();
                }
                return "bridge_object_total_exact_better".to_string();
            }
            if overlay.bridge_closure_total_exact != baseline.bridge_closure_total_exact {
                return if overlay.bridge_closure_total_exact > baseline.bridge_closure_total_exact {
                    "bridge_object_total_exact_worse".to_string()
                } else {
                    "bridge_object_total_exact_better_but_lost".to_string()
                };
            }
            if overlay.selected_total_piecewise_payload_exact
                != baseline.selected_total_piecewise_payload_exact
            {
                return if overlay.selected_total_piecewise_payload_exact
                    > baseline.selected_total_piecewise_payload_exact
                {
                    "selected_total_piecewise_payload_exact_worse".to_string()
                } else {
                    "selected_total_piecewise_payload_exact_better_but_lost".to_string()
                };
            }
            if overlay.bridge_object_path_bytes_exact != baseline.bridge_object_path_bytes_exact {
                return if overlay.bridge_object_path_bytes_exact
                    > baseline.bridge_object_path_bytes_exact
                {
                    "bridge_object_path_bytes_exact_worse".to_string()
                } else {
                    "bridge_object_path_bytes_exact_better_but_lost".to_string()
                };
            }
            if overlay.bridge_object_count != baseline.bridge_object_count {
                return if overlay.bridge_object_count > baseline.bridge_object_count {
                    "bridge_object_count_worse".to_string()
                } else {
                    "bridge_object_count_better_but_lost".to_string()
                };
            }
            if overlay.bridge_object_window_count != baseline.bridge_object_window_count {
                return if overlay.bridge_object_window_count > baseline.bridge_object_window_count {
                    "bridge_object_window_count_worse".to_string()
                } else {
                    "bridge_object_window_count_better_but_lost".to_string()
                };
            }
            if bridge_object_kind_sort_rank(&overlay.bridge_object_kind)
                != bridge_object_kind_sort_rank(&baseline.bridge_object_kind)
            {
                return "bridge_object_kind_worse".to_string();
            }
            if overlay.closure_total_exact != baseline.closure_total_exact {
                return if overlay.closure_total_exact > baseline.closure_total_exact {
                    "closure_total_exact_worse".to_string()
                } else {
                    "closure_total_exact_better_but_lost".to_string()
                };
            }
            if overlay.selected_override_window_count != baseline.selected_override_window_count {
                return "selected_override_window_count_worse".to_string();
            }
            if overlay.bridge_segment_count != baseline.bridge_segment_count {
                return "bridge_segment_count_worse".to_string();
            }
            if overlay.bridge_window_count != baseline.bridge_window_count {
                return "bridge_window_count_worse".to_string();
            }
            if overlay.override_run_count != baseline.override_run_count {
                return "override_run_count_worse".to_string();
            }
            if overlay.override_path_bytes_exact != baseline.override_path_bytes_exact {
                return "override_path_bytes_exact_worse".to_string();
            }
            if overlay.max_override_run_length != baseline.max_override_run_length {
                return "max_override_run_length_worse".to_string();
            }
            if overlay.chunk_bytes != baseline.chunk_bytes {
                return "chunk_bytes_tiebreak_worse".to_string();
            }
            "exact_tie_rejected".to_string()
        }
        BodySelectObjective::SelectedTotal => {
            if accepted {
                return "selected_total_piecewise_payload_exact_better".to_string();
            }
            if overlay.selected_total_piecewise_payload_exact
                != baseline.selected_total_piecewise_payload_exact
            {
                return if overlay.selected_total_piecewise_payload_exact
                    > baseline.selected_total_piecewise_payload_exact
                {
                    "selected_total_piecewise_payload_exact_worse".to_string()
                } else {
                    "selected_total_piecewise_payload_exact_better_but_lost".to_string()
                };
            }
            if overlay.projected_default_total_piecewise_payload_exact
                != baseline.projected_default_total_piecewise_payload_exact
            {
                return "projected_default_total_piecewise_payload_exact_worse".to_string();
            }
            if overlay.closure_total_exact != baseline.closure_total_exact {
                return "closure_total_exact_worse".to_string();
            }
            if overlay.selected_target_window_payload_exact
                != baseline.selected_target_window_payload_exact
            {
                return "selected_target_window_payload_exact_worse".to_string();
            }
            if overlay.selected_override_window_count != baseline.selected_override_window_count {
                return "selected_override_window_count_worse".to_string();
            }
            if overlay.chunk_bytes != baseline.chunk_bytes {
                return "chunk_bytes_tiebreak_worse".to_string();
            }
            "exact_tie_rejected".to_string()
        }
        BodySelectObjective::SelectedTarget => {
            if accepted {
                return "selected_target_window_payload_exact_better".to_string();
            }
            if overlay.selected_target_window_payload_exact
                != baseline.selected_target_window_payload_exact
            {
                return if overlay.selected_target_window_payload_exact
                    > baseline.selected_target_window_payload_exact
                {
                    "selected_target_window_payload_exact_worse".to_string()
                } else {
                    "selected_target_window_payload_exact_better_but_lost".to_string()
                };
            }
            if overlay.selected_total_piecewise_payload_exact
                != baseline.selected_total_piecewise_payload_exact
            {
                return "selected_total_piecewise_payload_exact_worse".to_string();
            }
            if overlay.closure_total_exact != baseline.closure_total_exact {
                return "closure_total_exact_worse".to_string();
            }
            if overlay.projected_default_total_piecewise_payload_exact
                != baseline.projected_default_total_piecewise_payload_exact
            {
                return "projected_default_total_piecewise_payload_exact_worse".to_string();
            }
            if overlay.selected_override_window_count != baseline.selected_override_window_count {
                return "selected_override_window_count_worse".to_string();
            }
            if overlay.chunk_bytes != baseline.chunk_bytes {
                return "chunk_bytes_tiebreak_worse".to_string();
            }
            "exact_tie_rejected".to_string()
        }
    }
}

fn overlay_comparator_label(objective: BodySelectObjective) -> &'static str {
    match objective {
        BodySelectObjective::SelectedTotal => "artifact-only-selected-total",
        BodySelectObjective::ClosureTotal => "artifact-only-bridge-object-total",
        BodySelectObjective::SelectedTarget => "artifact-only-selected-target",
    }
}

fn set_baseline_selection_provenance(best: &mut BuildMaterialized, baseline_chunk_bytes: usize) {
    best.artifact.summary.artifact_selection_kind = "baseline".to_string();
    best.artifact.summary.artifact_selection_reason =
        "baseline finalist selected before anchored overlay".to_string();
    best.artifact.summary.artifact_selection_used_bridge_comparator = false;
    best.artifact.summary.artifact_selection_bridge_tie_codec_improved = false;
    best.artifact.summary.artifact_selection_baseline_chunk_bytes = baseline_chunk_bytes;
    best.artifact.summary.artifact_selection_overlay_chunk_bytes = None;
}

fn set_overlay_selection_provenance(
    target: &mut BuildMaterialized,
    other: &BuildMaterialized,
    objective: BodySelectObjective,
    accepted: bool,
    baseline_chunk_bytes: usize,
) {
    let baseline_row = body_score_from_artifact(
        &target.artifact,
        target.surface_scoreboard.as_ref(),
        BodyCandidateRole::AnchoredOverlayBaseline,
    );
    let overlay_row = body_score_from_artifact(
        &other.artifact,
        other.surface_scoreboard.as_ref(),
        BodyCandidateRole::AnchoredOverlayCandidate,
    );

    if accepted {
        let codec_improved = overlay_row.bridge_closure_total_exact
            == baseline_row.bridge_closure_total_exact
            && overlay_row.selected_total_piecewise_payload_exact
                < baseline_row.selected_total_piecewise_payload_exact;

        target.artifact.summary.artifact_selection_kind = "anchored-bridge-overlay".to_string();
        target.artifact.summary.artifact_selection_reason =
            overlay_accept_reason_text(&baseline_row, &overlay_row, objective);
        target.artifact.summary.artifact_selection_used_bridge_comparator =
            objective == BodySelectObjective::ClosureTotal;
        target.artifact.summary.artifact_selection_bridge_tie_codec_improved = codec_improved;
        target.artifact.summary.artifact_selection_baseline_chunk_bytes = baseline_chunk_bytes;
        target.artifact.summary.artifact_selection_overlay_chunk_bytes =
            Some(overlay_row.chunk_bytes);
    } else {
        target.artifact.summary.artifact_selection_kind = "baseline".to_string();
        target.artifact.summary.artifact_selection_reason = format!(
            "anchored bridge overlay rejected: {}",
            overlay_reject_reason_text(&baseline_row, &overlay_row, objective)
        );
        target.artifact.summary.artifact_selection_used_bridge_comparator =
            objective == BodySelectObjective::ClosureTotal;
        target.artifact.summary.artifact_selection_bridge_tie_codec_improved = false;
        target.artifact.summary.artifact_selection_baseline_chunk_bytes = baseline_chunk_bytes;
        target.artifact.summary.artifact_selection_overlay_chunk_bytes =
            Some(overlay_row.chunk_bytes);
    }
}

fn overlay_accept_reason_text(
    baseline: &BodyCandidateScore,
    overlay: &BodyCandidateScore,
    objective: BodySelectObjective,
) -> String {
    match objective {
        BodySelectObjective::ClosureTotal => {
            if overlay.bridge_closure_total_exact == baseline.bridge_closure_total_exact
                && overlay.selected_total_piecewise_payload_exact
                    < baseline.selected_total_piecewise_payload_exact
            {
                "bridge object comparator accepted overlay: bridge total tied, codec improved"
                    .to_string()
            } else if overlay.bridge_closure_total_exact < baseline.bridge_closure_total_exact {
                "bridge object comparator accepted overlay: bridge total improved".to_string()
            } else {
                "bridge object comparator accepted overlay".to_string()
            }
        }
        BodySelectObjective::SelectedTotal => {
            "selected-total comparator accepted overlay".to_string()
        }
        BodySelectObjective::SelectedTarget => {
            "selected-target comparator accepted overlay".to_string()
        }
    }
}

fn overlay_reject_reason_text(
    baseline: &BodyCandidateScore,
    overlay: &BodyCandidateScore,
    objective: BodySelectObjective,
) -> String {
    explain_overlay_decision(baseline, overlay, objective, false)
}

fn override_path_mode_from_str(raw: &str) -> super::types::OverridePathMode {
    let trimmed = raw.trim();
    let inner = trimmed
        .strip_prefix("mixed(")
        .map(|v| v.trim_end_matches(')'))
        .unwrap_or(trimmed);

    let mut has_none = false;
    let mut has_bridge = false;
    let mut has_delta = false;
    let mut has_runs = false;
    let mut has_ordinals = false;

    for token in inner.split(',').map(|v| v.trim()).filter(|v| !v.is_empty()) {
        match token {
            "none" => has_none = true,
            "bridge" => has_bridge = true,
            "delta" => has_delta = true,
            "runs" => has_runs = true,
            "ordinals" => has_ordinals = true,
            _ => has_ordinals = true,
        }
    }

    if has_ordinals {
        super::types::OverridePathMode::Ordinals
    } else if has_bridge {
        super::types::OverridePathMode::Bridge
    } else if has_runs {
        super::types::OverridePathMode::Runs
    } else if has_delta {
        super::types::OverridePathMode::Delta
    } else if has_none {
        super::types::OverridePathMode::None
    } else {
        super::types::OverridePathMode::Ordinals
    }
}

fn bridge_closure_penalty_from_parts(
    override_path_mode: &str,
    selected_override_window_count: usize,
    bridge_segment_count: usize,
    override_path_bytes_exact: usize,
    target_window_count: usize,
) -> usize {
    compute_bridge_closure_penalty_exact(
        override_path_mode_from_str(override_path_mode),
        selected_override_window_count,
        bridge_segment_count,
        override_path_bytes_exact,
        target_window_count,
    )
}

fn bridge_object_fields_from_parts(
    mode: super::types::OverridePathMode,
    selected_override_window_count: usize,
    bridge_segment_count: usize,
    path_bytes_exact: usize,
) -> (String, usize, usize, String, usize) {
    let kind = bridge_object_kind_from_shape(
        mode,
        selected_override_window_count,
        bridge_segment_count,
    );

    if kind == BridgeObjectKind::None {
        return (
            "none".to_string(),
            0,
            0,
            "none".to_string(),
            0,
        );
    }

    (
        kind.as_str().to_string(),
        bridge_segment_count,
        selected_override_window_count,
        mode.as_str().to_string(),
        path_bytes_exact,
    )
}

fn bridge_object_kind_sort_rank(raw: &str) -> u8 {
    match raw {
        "singleton" => 0,
        "run" => 1,
        "sparse-family" => 2,
        "none" => 3,
        _ => 4,
    }
}

fn body_score_from_artifact(
    artifact: &LawProgramArtifact,
    scoreboard: Option<&SurfaceScoreboard>,
    role: BodyCandidateRole,
) -> BodyCandidateScore {
    let summary = &artifact.summary;
    let derived_bridge_segments;
    let bridge_segments: &[ProgramBridgeSegment] = if artifact.bridge_segments.is_empty() {
        derived_bridge_segments = derive_bridge_segments_from_overrides(&artifact.overrides);
        &derived_bridge_segments
    } else {
        &artifact.bridge_segments
    };

    let bridge_segment_count = bridge_segments.len();
    let bridge_window_count = bridge_segments.iter().map(|row| row.window_count).sum::<usize>();
    let bridge_closure_penalty_exact = bridge_closure_penalty_from_parts(
        &summary.override_path_mode,
        summary.selected_override_window_count,
        bridge_segment_count,
        summary.override_path_bytes_exact,
        summary.target_window_count,
    );
    let bridge_closure_total_exact = summary
        .selected_total_piecewise_payload_exact
        .saturating_add(bridge_closure_penalty_exact as i64);

    let override_mode = override_path_mode_from_str(&summary.override_path_mode);
    let (
        derived_bridge_object_kind,
        derived_bridge_object_count,
        derived_bridge_object_window_count,
        derived_bridge_object_path_mode,
        derived_bridge_object_path_bytes_exact,
    ) = bridge_object_fields_from_parts(
        override_mode,
        summary.selected_override_window_count,
        bridge_segment_count,
        summary.override_path_bytes_exact,
    );

    let bridge_object_kind = if summary.bridge_object_kind.trim().is_empty()
        || (summary.bridge_object_kind == "none" && derived_bridge_object_count > 0)
    {
        derived_bridge_object_kind
    } else {
        summary.bridge_object_kind.clone()
    };

    let bridge_object_count = if summary.bridge_object_count == 0 && derived_bridge_object_count > 0
    {
        derived_bridge_object_count
    } else {
        summary.bridge_object_count
    };

    let bridge_object_window_count = if summary.bridge_object_window_count == 0
        && derived_bridge_object_window_count > 0
    {
        derived_bridge_object_window_count
    } else {
        summary.bridge_object_window_count
    };

    let bridge_object_path_mode = if summary.bridge_object_path_mode.trim().is_empty()
        || (summary.bridge_object_path_mode == "none" && derived_bridge_object_count > 0)
    {
        derived_bridge_object_path_mode
    } else {
        summary.bridge_object_path_mode.clone()
    };

    let bridge_object_path_bytes_exact = if summary.bridge_object_path_bytes_exact == 0
        && derived_bridge_object_path_bytes_exact > 0
    {
        derived_bridge_object_path_bytes_exact
    } else {
        summary.bridge_object_path_bytes_exact
    };

    let best_surface = scoreboard
        .map(|row| row.best_surface.clone())
        .unwrap_or_else(|| "artifact".to_string());
    let best_total_piecewise_payload_exact = scoreboard
        .map(|row| row.effective_total_piecewise_payload_exact())
        .unwrap_or(summary.selected_total_piecewise_payload_exact);
    let best_delta_vs_piecewise_exact =
        best_total_piecewise_payload_exact - summary.selected_total_piecewise_payload_exact;

    BodyCandidateScore {
        role,
        chunk_bytes: summary.default_local_chunk_bytes,
        selected_total_piecewise_payload_exact: summary.selected_total_piecewise_payload_exact,
        closure_total_exact: summary.closure_total_exact,
        closure_penalty_exact: summary.closure_penalty_exact,
        bridge_closure_total_exact,
        bridge_closure_penalty_exact,
        mode_penalty_exact: summary.closure_mode_penalty_exact,
        selected_target_window_payload_exact: summary.selected_target_window_payload_exact,
        selected_override_window_count: summary.selected_override_window_count,
        bridge_segment_count,
        bridge_window_count,
        bridge_object_kind,
        bridge_object_count,
        bridge_object_window_count,
        bridge_object_path_mode,
        bridge_object_path_bytes_exact,
        override_run_count: summary.closure_override_run_count,
        max_override_run_length: summary.closure_max_override_run_length,
        override_path_bytes_exact: summary.override_path_bytes_exact,
        projected_default_total_piecewise_payload_exact: summary
            .projected_default_total_piecewise_payload_exact,
        target_window_count: summary.target_window_count,
        untouched_window_count: summary.closure_untouched_window_count,
        override_density_ppm: summary.closure_override_density_ppm,
        untouched_window_pct_ppm: summary.closure_untouched_window_pct_ppm,
        best_surface,
        best_total_piecewise_payload_exact,
        best_delta_vs_piecewise_exact,
        frozen_total_piecewise_payload_exact: scoreboard
            .and_then(|row| row.frozen_total_piecewise_payload_exact),
        split_total_piecewise_payload_exact: scoreboard
            .and_then(|row| row.split_total_piecewise_payload_exact),
        bridge_total_piecewise_payload_exact: scoreboard
            .and_then(|row| row.bridge_total_piecewise_payload_exact),
        surface_beats_piecewise: scoreboard
            .map(|row| row.effective_surface_beats_artifact())
            .unwrap_or(false),
        overlay_decision_status: None,
        overlay_decision_reason: None,
        overlay_comparator: None,
        overlay_pair_chunk_bytes: None,
    }
}

pub(crate) fn select_body_candidates(args: &BuildArgs) -> Result<Vec<usize>> {
    if let Some(chunk) = args.default_local_chunk_bytes {
        return Ok(vec![chunk]);
    }

    if args.tune_default_body {
        let source = args
            .default_body_chunk_sweep
            .as_deref()
            .unwrap_or(&args.local_chunk_sweep);

        let mut out = parse_csv_usize_list(source)
            .with_context(|| format!("parse body candidate sweep {}", source))?;
        out.sort_unstable();
        out.dedup();

        if out.is_empty() {
            bail!("default body candidate sweep resolved to empty set");
        }

        return Ok(out);
    }

    parse_csv_usize_list(&args.local_chunk_sweep)
        .with_context(|| format!("parse local chunk sweep {}", args.local_chunk_sweep))
        .map(|mut v| {
            v.sort_unstable();
            v.dedup();
            v.truncate(1);
            v
        })
}

fn load_manifest_positions(
    cli_exe: &Path,
    args: &BuildArgs,
) -> Result<BTreeMap<(String, usize), ManifestWindowPos>> {
    let mut manifest_positions = BTreeMap::<(String, usize), ManifestWindowPos>::new();

    for input in &args.inputs {
        eprintln!("apex-law-program build: manifest positions for {}", input);
        let manifest_out = run_manifest_txt(cli_exe, args, input)?;
        let positions = parse_manifest_positions(&manifest_out.stdout)?;
        for (window_idx, pos) in positions {
            manifest_positions.insert((input.clone(), window_idx), pos);
        }
    }

    Ok(manifest_positions)
}

fn select_best_materialized_index(
    materials: &[BuildMaterialized],
    objective: BodySelectObjective,
    use_bridge_closure_comparator: bool,
) -> Result<usize> {
    if materials.is_empty() {
        bail!("cannot select best body from empty materialized set");
    }

    materials
        .iter()
        .enumerate()
        .min_by(|(_, a), (_, b)| {
            compare_materialized(a, b, objective, use_bridge_closure_comparator)
        })
        .map(|(idx, _)| idx)
        .ok_or_else(|| anyhow!("failed to select best body"))
}

fn select_best_materialized_index_among(
    materials: &[BuildMaterialized],
    candidate_indexes: &[usize],
    objective: BodySelectObjective,
    use_bridge_closure_comparator: bool,
) -> Result<usize> {
    if materials.is_empty() {
        bail!("cannot select best body from empty materialized set");
    }
    if candidate_indexes.is_empty() {
        bail!("cannot select best body from empty finalist set");
    }

    candidate_indexes
        .iter()
        .copied()
        .min_by(|a, b| {
            compare_materialized(
                &materials[*a],
                &materials[*b],
                objective,
                use_bridge_closure_comparator,
            )
        })
        .ok_or_else(|| anyhow!("failed to select best body from finalists"))
}

fn select_finalist_indexes(
    materials: &[BuildMaterialized],
    objective: BodySelectObjective,
    use_bridge_closure_comparator: bool,
) -> Result<Vec<usize>> {
    let wanted = resolve_body_validate_top_k(materials.len());
    select_finalist_indexes_with_top_k(
        materials,
        objective,
        wanted,
        use_bridge_closure_comparator,
    )
}

fn select_finalist_indexes_among(
    materials: &[BuildMaterialized],
    candidate_indexes: &[usize],
    objective: BodySelectObjective,
    top_k: usize,
    use_bridge_closure_comparator: bool,
) -> Result<Vec<usize>> {
    if materials.is_empty() {
        bail!("cannot select finalists from empty materialized set");
    }
    if candidate_indexes.is_empty() {
        bail!("cannot select finalists from empty candidate subset");
    }

    let mut ranked = candidate_indexes.to_vec();
    ranked.sort_by(|a, b| {
        compare_materialized(
            &materials[*a],
            &materials[*b],
            objective,
            use_bridge_closure_comparator,
        )
    });

    let cutoff = top_k.clamp(1, ranked.len());
    let mut finalists = ranked[..cutoff].to_vec();

    if cutoff < ranked.len() {
        let pivot = ranked[cutoff - 1];
        for &idx in &ranked[cutoff..] {
            if compare_materialized(
                &materials[pivot],
                &materials[idx],
                objective,
                use_bridge_closure_comparator,
            ) == std::cmp::Ordering::Equal
            {
                finalists.push(idx);
            } else {
                break;
            }
        }
    }

    finalists.sort_unstable();
    finalists.dedup();
    Ok(finalists)
}

fn select_finalist_indexes_with_top_k(
    materials: &[BuildMaterialized],
    objective: BodySelectObjective,
    top_k: usize,
    use_bridge_closure_comparator: bool,
) -> Result<Vec<usize>> {
    if materials.is_empty() {
        bail!("cannot select finalists from empty materialized set");
    }

    let mut ranked = (0..materials.len()).collect::<Vec<_>>();
    ranked.sort_by(|a, b| {
        compare_materialized(
            &materials[*a],
            &materials[*b],
            objective,
            use_bridge_closure_comparator,
        )
    });

    let cutoff = top_k.clamp(1, ranked.len());
    let mut finalists = ranked[..cutoff].to_vec();

    if cutoff < ranked.len() {
        let pivot = ranked[cutoff - 1];
        for &idx in &ranked[cutoff..] {
            if compare_materialized(
                &materials[pivot],
                &materials[idx],
                objective,
                use_bridge_closure_comparator,
            ) == std::cmp::Ordering::Equal
            {
                finalists.push(idx);
            } else {
                break;
            }
        }
    }

    finalists.sort_unstable();
    finalists.dedup();
    Ok(finalists)
}

fn resolve_body_validate_top_k(total_candidates: usize) -> usize {
    env::var("K8DNZ_BODY_VALIDATE_TOP_K")
        .ok()
        .and_then(|raw| raw.parse::<usize>().ok())
        .unwrap_or(1)
        .clamp(1, total_candidates.max(1))
}

fn should_validate_all_body_candidates(
    args: &BuildArgs,
    total_candidates: usize,
    objective: BodySelectObjective,
) -> bool {
    if args.skip_compare_surfaces {
        return false;
    }

    match objective {
        BodySelectObjective::ClosureTotal => total_candidates <= 8,
        BodySelectObjective::SelectedTotal => total_candidates <= 6,
        BodySelectObjective::SelectedTarget => total_candidates <= 4,
    }
}

fn compare_materialized(
    a: &BuildMaterialized,
    b: &BuildMaterialized,
    objective: BodySelectObjective,
    use_bridge_closure_comparator: bool,
) -> std::cmp::Ordering {
    compare_materialized_with_surface_mode(
        a,
        b,
        objective,
        true,
        use_bridge_closure_comparator,
    )
}

fn compare_overlay_materialized(
    a: &BuildMaterialized,
    b: &BuildMaterialized,
    objective: BodySelectObjective,
) -> std::cmp::Ordering {
    if objective != BodySelectObjective::ClosureTotal {
        return compare_materialized_with_surface_mode(a, b, objective, false, false);
    }

    let asu = &a.artifact.summary;
    let bsu = &b.artifact.summary;
    let ash = body_score_from_artifact(
        &a.artifact,
        a.surface_scoreboard.as_ref(),
        BodyCandidateRole::BodyCandidate,
    );
    let bsh = body_score_from_artifact(
        &b.artifact,
        b.surface_scoreboard.as_ref(),
        BodyCandidateRole::BodyCandidate,
    );

    (
        (
            ash.bridge_closure_total_exact,
            asu.selected_total_piecewise_payload_exact,
            ash.bridge_object_path_bytes_exact,
            ash.bridge_object_count,
            ash.bridge_object_window_count,
            bridge_object_kind_sort_rank(&ash.bridge_object_kind),
        ),
        (
            ash.selected_override_window_count,
            ash.bridge_segment_count,
            ash.bridge_window_count,
            ash.override_run_count,
            ash.override_path_bytes_exact,
            std::cmp::Reverse(ash.max_override_run_length),
        ),
        (
            ash.best_total_piecewise_payload_exact,
            usize::from(!ash.surface_beats_piecewise),
            asu.default_local_chunk_bytes,
        ),
    )
        .cmp(&(
            (
                bsh.bridge_closure_total_exact,
                bsu.selected_total_piecewise_payload_exact,
                bsh.bridge_object_path_bytes_exact,
                bsh.bridge_object_count,
                bsh.bridge_object_window_count,
                bridge_object_kind_sort_rank(&bsh.bridge_object_kind),
            ),
            (
                bsh.selected_override_window_count,
                bsh.bridge_segment_count,
                bsh.bridge_window_count,
                bsh.override_run_count,
                bsh.override_path_bytes_exact,
                std::cmp::Reverse(bsh.max_override_run_length),
            ),
            (
                bsh.best_total_piecewise_payload_exact,
                usize::from(!bsh.surface_beats_piecewise),
                bsu.default_local_chunk_bytes,
            ),
        ))
}

fn compare_materialized_with_surface_mode(
    a: &BuildMaterialized,
    b: &BuildMaterialized,
    objective: BodySelectObjective,
    allow_surface_frontier: bool,
    use_bridge_closure_comparator: bool,
) -> std::cmp::Ordering {
    if objective == BodySelectObjective::ClosureTotal && use_bridge_closure_comparator {
        return compare_overlay_materialized(a, b, objective);
    }

    let asu = &a.artifact.summary;
    let bsu = &b.artifact.summary;
    let ash = body_score_from_artifact(
        &a.artifact,
        a.surface_scoreboard.as_ref(),
        BodyCandidateRole::BodyCandidate,
    );
    let bsh = body_score_from_artifact(
        &b.artifact,
        b.surface_scoreboard.as_ref(),
        BodyCandidateRole::BodyCandidate,
    );
    let surface_validated =
        allow_surface_frontier && (a.surface_scoreboard.is_some() || b.surface_scoreboard.is_some());

    match objective {
        BodySelectObjective::ClosureTotal if surface_validated => (
            asu.closure_total_exact,
            ash.closure_total_exact,
            asu.selected_total_piecewise_payload_exact,
            ash.selected_override_window_count,
            ash.bridge_segment_count,
            ash.bridge_window_count,
            ash.override_run_count,
            ash.override_path_bytes_exact,
            std::cmp::Reverse(ash.max_override_run_length),
            ash.best_total_piecewise_payload_exact,
            usize::from(!ash.surface_beats_piecewise),
            asu.default_local_chunk_bytes,
        )
            .cmp(&(
                bsu.closure_total_exact,
                bsh.closure_total_exact,
                bsu.selected_total_piecewise_payload_exact,
                bsh.selected_override_window_count,
                bsh.bridge_segment_count,
                bsh.bridge_window_count,
                bsh.override_run_count,
                bsh.override_path_bytes_exact,
                std::cmp::Reverse(bsh.max_override_run_length),
                bsh.best_total_piecewise_payload_exact,
                usize::from(!bsh.surface_beats_piecewise),
                bsu.default_local_chunk_bytes,
            )),
        BodySelectObjective::ClosureTotal => (
            asu.closure_total_exact,
            ash.closure_total_exact,
            asu.selected_total_piecewise_payload_exact,
            ash.selected_override_window_count,
            ash.bridge_segment_count,
            ash.bridge_window_count,
            ash.override_run_count,
            ash.override_path_bytes_exact,
            std::cmp::Reverse(ash.max_override_run_length),
            asu.default_local_chunk_bytes,
        )
            .cmp(&(
                bsu.closure_total_exact,
                bsh.closure_total_exact,
                bsu.selected_total_piecewise_payload_exact,
                bsh.selected_override_window_count,
                bsh.bridge_segment_count,
                bsh.bridge_window_count,
                bsh.override_run_count,
                bsh.override_path_bytes_exact,
                std::cmp::Reverse(bsh.max_override_run_length),
                bsu.default_local_chunk_bytes,
            )),
        BodySelectObjective::SelectedTarget => (
            asu.selected_target_window_payload_exact,
            asu.selected_total_piecewise_payload_exact,
            asu.closure_total_exact,
            bsh.closure_total_exact,
            asu.projected_default_total_piecewise_payload_exact,
            ash.selected_override_window_count,
            asu.default_local_chunk_bytes,
        )
            .cmp(&(
                bsu.selected_target_window_payload_exact,
                bsu.selected_total_piecewise_payload_exact,
                bsu.closure_total_exact,
                bsh.closure_total_exact,
                bsu.projected_default_total_piecewise_payload_exact,
                bsh.selected_override_window_count,
                bsu.default_local_chunk_bytes,
            )),
        BodySelectObjective::SelectedTotal if surface_validated => (
            asu.selected_total_piecewise_payload_exact,
            asu.projected_default_total_piecewise_payload_exact,
            ash.closure_total_exact,
            asu.selected_target_window_payload_exact,
            ash.selected_override_window_count,
            ash.override_run_count,
            ash.override_path_bytes_exact,
            std::cmp::Reverse(ash.max_override_run_length),
            ash.best_total_piecewise_payload_exact,
            usize::from(!ash.surface_beats_piecewise),
            asu.default_local_chunk_bytes,
        )
            .cmp(&(
                bsu.selected_total_piecewise_payload_exact,
                bsu.projected_default_total_piecewise_payload_exact,
                bsh.closure_total_exact,
                bsu.selected_target_window_payload_exact,
                bsh.selected_override_window_count,
                bsh.override_run_count,
                bsh.override_path_bytes_exact,
                std::cmp::Reverse(bsh.max_override_run_length),
                bsh.best_total_piecewise_payload_exact,
                usize::from(!bsh.surface_beats_piecewise),
                bsu.default_local_chunk_bytes,
            )),
        BodySelectObjective::SelectedTotal => (
            asu.selected_total_piecewise_payload_exact,
            asu.projected_default_total_piecewise_payload_exact,
            ash.closure_total_exact,
            asu.selected_target_window_payload_exact,
            ash.selected_override_window_count,
            ash.override_run_count,
            asu.default_local_chunk_bytes,
        )
            .cmp(&(
                bsu.selected_total_piecewise_payload_exact,
                bsu.projected_default_total_piecewise_payload_exact,
                bsh.closure_total_exact,
                bsu.selected_target_window_payload_exact,
                bsh.selected_override_window_count,
                bsh.override_run_count,
                bsu.default_local_chunk_bytes,
            )),
    }
}

fn build_artifact_from_outputs(
    args: &BuildArgs,
    objective: BodySelectObjective,
    summary_row: &BTreeMap<String, String>,
    csv_sections: &super::types::ParsedCsvSections,
    manifest_positions: &BTreeMap<(String, usize), ManifestWindowPos>,
) -> Result<LawProgramArtifact> {
    if csv_sections.summary_rows.len() != 1 {
        bail!(
            "expected exactly one summary row in local mix csv, got {}",
            csv_sections.summary_rows.len()
        );
    }

    let input_order = args
        .inputs
        .iter()
        .enumerate()
        .map(|(idx, path)| (path.clone(), idx))
        .collect::<BTreeMap<_, _>>();

    let mut files = csv_sections
        .file_rows
        .iter()
        .map(|row| {
            Ok(ProgramFile {
                input: parse_required_string(row, "input")?,
                searched_total_piecewise_payload_exact: parse_required_i64(
                    row,
                    "searched_total_piecewise_payload_exact",
                )?,
                projected_default_total_piecewise_payload_exact: parse_required_i64(
                    row,
                    "projected_default_total_piecewise_payload_exact",
                )?,
                projected_unpriced_best_mix_total_piecewise_payload_exact: parse_required_i64(
                    row,
                    "projected_unpriced_best_mix_total_piecewise_payload_exact",
                )?,
                selected_total_piecewise_payload_exact: parse_required_i64(
                    row,
                    "selected_total_piecewise_payload_exact",
                )?,
                target_window_count: parse_required_usize(row, "target_window_count")?,
                override_path_mode: "none".to_string(),
                override_path_bytes_exact: parse_required_usize(
                    row,
                    "override_path_bytes_exact",
                )?,
                selected_override_window_count: parse_required_usize(
                    row,
                    "selected_override_window_count",
                )?,
                bridge_object_kind: "none".to_string(),
                bridge_object_count: 0,
                bridge_object_window_count: 0,
                bridge_object_path_mode: "none".to_string(),
                bridge_object_path_bytes_exact: 0,
                closure_override_count: 0,
                closure_override_run_count: 0,
                closure_max_override_run_length: 0,
                closure_untouched_window_count: 0,
                closure_override_density_ppm: 0,
                closure_untouched_window_pct_ppm: 0,
                closure_mode_penalty_exact: 0,
                closure_penalty_exact: 0,
                closure_total_exact: 0,
            })
        })
        .collect::<Result<Vec<_>>>()?;

    let default_local_chunk_bytes =
        parse_required_usize(summary_row, "default_local_chunk_bytes")?;

    let mut windows = csv_sections
        .window_rows
        .iter()
        .map(|row| {
            let input = parse_required_string(row, "input")?;
            let input_index = *input_order
                .get(&input)
                .ok_or_else(|| anyhow!("window row references unknown input {}", input))?;
            let window_idx = parse_required_usize(row, "window_idx")?;
            let pos = *manifest_positions.get(&(input.clone(), window_idx)).ok_or_else(|| {
                anyhow!(
                    "missing manifest position for input={} window_idx={}",
                    input,
                    window_idx
                )
            })?;

            Ok(ProgramWindow {
                input_index,
                input,
                window_idx,
                target_ordinal: parse_required_usize(row, "target_ordinal")?,
                start: pos.start,
                end: pos.end,
                span_bytes: pos.span_bytes,
                searched_payload_exact: parse_required_usize(row, "searched_payload_exact")?,
                default_payload_exact: parse_required_usize(row, "default_payload_exact")?,
                best_payload_exact: parse_required_usize(row, "best_payload_exact")?,
                selected_payload_exact: parse_required_usize(row, "selected_payload_exact")?,
                searched_chunk_bytes: parse_required_usize(row, "searched_chunk_bytes")?,
                best_chunk_bytes: parse_required_usize(row, "best_chunk_bytes")?,
                selected_chunk_bytes: parse_required_usize(row, "selected_chunk_bytes")?,
                selected_gain_exact: parse_required_i64(row, "selected_gain_exact")?,
            })
        })
        .collect::<Result<Vec<_>>>()?;

    files.sort_by_key(|row| input_order.get(&row.input).copied().unwrap_or(usize::MAX));
    windows.sort_by_key(|row| (row.input_index, row.target_ordinal, row.window_idx));

    let mut windows_by_input = BTreeMap::<String, Vec<usize>>::new();
    for (idx, row) in windows.iter().enumerate() {
        windows_by_input.entry(row.input.clone()).or_default().push(idx);
    }

    let searched_total_piecewise_payload_exact = files
        .iter()
        .map(|row| row.searched_total_piecewise_payload_exact)
        .sum::<i64>();

    let mut projected_default_total_piecewise_payload_exact = 0i64;
    let mut projected_unpriced_best_mix_total_piecewise_payload_exact = 0i64;
    let mut selected_total_piecewise_payload_exact = 0i64;
    let mut searched_target_window_payload_exact = 0usize;
    let mut default_target_window_payload_exact = 0usize;
    let mut best_mix_target_window_payload_exact = 0usize;
    let mut selected_target_window_payload_exact = 0usize;
    let mut override_path_bytes_exact = 0usize;
    let mut selected_override_window_count = 0usize;
    let mut bridge_object_count = 0usize;
    let mut bridge_object_window_count = 0usize;
    let mut bridge_object_path_bytes_exact = 0usize;
    let mut improved_target_window_count = 0usize;
    let mut equal_target_window_count = 0usize;
    let mut worsened_target_window_count = 0usize;
    let mut closure_override_count = 0usize;
    let mut closure_override_run_count = 0usize;
    let mut closure_max_override_run_length = 0usize;
    let mut closure_untouched_window_count = 0usize;
    let mut closure_mode_penalty_exact = 0usize;
    let mut closure_penalty_exact = 0usize;
    let mut overrides = Vec::<ProgramOverride>::new();
    let mut bridge_segments = Vec::<ProgramBridgeSegment>::new();

    let bridge_first_enabled =
        args.closure_bridge_first && objective == BodySelectObjective::ClosureTotal;

    for file in &mut files {
        let window_indexes = windows_by_input.get(&file.input).cloned().unwrap_or_default();

        let searched_target = window_indexes
            .iter()
            .map(|idx| windows[*idx].searched_payload_exact)
            .sum::<usize>();
        let default_target = window_indexes
            .iter()
            .map(|idx| windows[*idx].default_payload_exact)
            .sum::<usize>();
        let best_target = window_indexes
            .iter()
            .map(|idx| windows[*idx].best_payload_exact)
            .sum::<usize>();

        let base_default_total = file.searched_total_piecewise_payload_exact
            + default_target as i64
            - searched_target as i64;
        let base_best_mix_total = file.searched_total_piecewise_payload_exact
            + best_target as i64
            - searched_target as i64;

        let candidates = window_indexes
            .iter()
            .filter_map(|idx| {
                let window = &windows[*idx];
                let gain_exact = window
                    .default_payload_exact
                    .saturating_sub(window.best_payload_exact);
                if gain_exact >= args.min_override_gain_exact
                    || (bridge_first_enabled && gain_exact == 0)
                {
                    Some(OverrideCandidateRef {
                        window_idx: *idx,
                        target_ordinal: window.target_ordinal,
                        gain_exact,
                    })
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();

        let selected_plan = select_override_plan(
            &candidates,
            args.exact_subset_limit,
            objective,
            window_indexes.len(),
            bridge_first_enabled,
        );

        let selected_ordinals = selected_plan
            .selected_window_ordinals
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();

        let mut file_selected_target = 0usize;
        for idx in &window_indexes {
            let window = &mut windows[*idx];
            let gain_exact = window
                .default_payload_exact
                .saturating_sub(window.best_payload_exact);

            if selected_ordinals.contains(&window.target_ordinal) {
                if window.best_payload_exact <= window.default_payload_exact {
                    window.selected_payload_exact = window.best_payload_exact;
                    window.selected_chunk_bytes = window.best_chunk_bytes;
                    window.selected_gain_exact =
                        window.default_payload_exact as i64 - window.best_payload_exact as i64;

                    if gain_exact > 0 {
                        overrides.push(ProgramOverride {
                            input_index: window.input_index,
                            input: window.input.clone(),
                            window_idx: window.window_idx,
                            target_ordinal: window.target_ordinal,
                            best_chunk_bytes: window.best_chunk_bytes,
                            default_payload_exact: window.default_payload_exact,
                            best_payload_exact: window.best_payload_exact,
                            gain_exact,
                        });
                    }
                } else {
                    window.selected_payload_exact = window.default_payload_exact;
                    window.selected_chunk_bytes = default_local_chunk_bytes;
                    window.selected_gain_exact = 0;
                }
            } else {
                window.selected_payload_exact = window.default_payload_exact;
                window.selected_chunk_bytes = default_local_chunk_bytes;
                window.selected_gain_exact = 0;
            }

            file_selected_target += window.selected_payload_exact;
            match window.selected_payload_exact.cmp(&window.searched_payload_exact) {
                std::cmp::Ordering::Less => improved_target_window_count += 1,
                std::cmp::Ordering::Equal => equal_target_window_count += 1,
                std::cmp::Ordering::Greater => worsened_target_window_count += 1,
            }
        }

        bridge_segments.extend(derive_bridge_segments_from_selected_windows(
            &windows,
            &window_indexes,
            &selected_ordinals,
        ));

        let file_selected_total = file.searched_total_piecewise_payload_exact
            + file_selected_target as i64
            - searched_target as i64
            + selected_plan.path_bytes_exact as i64;

        let shape = selected_plan.closure_shape;
        let file_closure_total_exact =
            file_selected_total.saturating_add(shape.closure_penalty_exact as i64);

        file.projected_default_total_piecewise_payload_exact = base_default_total;
        file.projected_unpriced_best_mix_total_piecewise_payload_exact = base_best_mix_total;
        file.selected_total_piecewise_payload_exact = file_selected_total;
        file.target_window_count = window_indexes.len();
        file.override_path_mode = selected_plan.mode.as_str().to_string();
        file.override_path_bytes_exact = selected_plan.path_bytes_exact;
        file.selected_override_window_count = selected_plan.selected_window_ordinals.len();
        file.bridge_object_kind = selected_plan.bridge_object_kind.as_str().to_string();
        file.bridge_object_count = selected_plan.bridge_object_count;
        file.bridge_object_window_count = selected_plan.bridge_object_window_count;
        file.bridge_object_path_mode = selected_plan.bridge_object_path_mode.as_str().to_string();
        file.bridge_object_path_bytes_exact = selected_plan.bridge_object_path_bytes_exact;
        file.closure_override_count = shape.override_count;
        file.closure_override_run_count = shape.override_run_count;
        file.closure_max_override_run_length = shape.max_override_run_length;
        file.closure_untouched_window_count = shape.untouched_window_count;
        file.closure_override_density_ppm = shape.override_density_ppm;
        file.closure_untouched_window_pct_ppm = shape.untouched_window_pct_ppm;
        file.closure_mode_penalty_exact = shape.mode_penalty_exact;
        file.closure_penalty_exact = shape.closure_penalty_exact;
        file.closure_total_exact = file_closure_total_exact;

        projected_default_total_piecewise_payload_exact += base_default_total;
        projected_unpriced_best_mix_total_piecewise_payload_exact += base_best_mix_total;
        selected_total_piecewise_payload_exact += file_selected_total;
        searched_target_window_payload_exact += searched_target;
        default_target_window_payload_exact += default_target;
        best_mix_target_window_payload_exact += best_target;
        selected_target_window_payload_exact += file_selected_target;
        override_path_bytes_exact += selected_plan.path_bytes_exact;
        selected_override_window_count += selected_plan.selected_window_ordinals.len();
        bridge_object_count += selected_plan.bridge_object_count;
        bridge_object_window_count += selected_plan.bridge_object_window_count;
        bridge_object_path_bytes_exact += selected_plan.bridge_object_path_bytes_exact;
        closure_override_count += shape.override_count;
        closure_override_run_count += shape.override_run_count;
        closure_max_override_run_length =
            closure_max_override_run_length.max(shape.max_override_run_length);
        closure_untouched_window_count += shape.untouched_window_count;
        closure_mode_penalty_exact += shape.mode_penalty_exact;
        closure_penalty_exact += shape.closure_penalty_exact;
    }

    overrides.sort_by_key(|row| (row.input_index, row.target_ordinal, row.window_idx));

    let closure_override_density_ppm = if windows.is_empty() {
        0
    } else {
        scaled_ppm(closure_override_count, windows.len())
    };
    let closure_untouched_window_pct_ppm = if windows.is_empty() {
        1_000_000
    } else {
        scaled_ppm(closure_untouched_window_count, windows.len())
    };
    let closure_total_exact =
        selected_total_piecewise_payload_exact.saturating_add(closure_penalty_exact as i64);

    let summary = ProgramSummary {
        recipe: parse_required_string(summary_row, "recipe")?,
        file_count: parse_required_usize(summary_row, "file_count")?,
        honest_file_count: parse_required_usize(summary_row, "honest_file_count")?,
        union_law_count: parse_required_usize(summary_row, "union_law_count")?,
        target_global_law_id: parse_required_string(summary_row, "target_global_law_id")?,
        target_global_law_path_hits: parse_required_usize(
            summary_row,
            "target_global_law_path_hits",
        )?,
        target_global_law_file_count: parse_required_usize(
            summary_row,
            "target_global_law_file_count",
        )?,
        target_global_law_total_window_count: parse_required_usize(
            summary_row,
            "target_global_law_total_window_count",
        )?,
        target_global_law_total_segment_count: parse_required_usize(
            summary_row,
            "target_global_law_total_segment_count",
        )?,
        target_global_law_total_covered_bytes: parse_required_usize(
            summary_row,
            "target_global_law_total_covered_bytes",
        )?,
        target_global_law_dominant_knob_signature: parse_required_string(
            summary_row,
            "target_global_law_dominant_knob_signature",
        )?,
        eval_boundary_band: parse_required_usize(summary_row, "eval_boundary_band")?,
        eval_field_margin: parse_required_u64(summary_row, "eval_field_margin")?,
        eval_newline_demote_margin: parse_required_u64(
            summary_row,
            "eval_newline_demote_margin",
        )?,
        eval_chunk_search_objective: parse_required_string(
            summary_row,
            "eval_chunk_search_objective",
        )?,
        eval_chunk_raw_slack: parse_required_u64(summary_row, "eval_chunk_raw_slack")?,
        eval_chunk_candidates: parse_required_string(summary_row, "eval_chunk_candidates")?,
        eval_chunk_candidate_count: parse_required_usize(
            summary_row,
            "eval_chunk_candidate_count",
        )?,
        default_local_chunk_bytes,
        default_local_chunk_window_wins: parse_required_usize(
            summary_row,
            "default_local_chunk_window_wins",
        )?,
        searched_total_piecewise_payload_exact,
        projected_default_total_piecewise_payload_exact,
        delta_default_total_piecewise_payload_exact: projected_default_total_piecewise_payload_exact
            - searched_total_piecewise_payload_exact,
        projected_unpriced_best_mix_total_piecewise_payload_exact,
        delta_unpriced_best_mix_total_piecewise_payload_exact:
            projected_unpriced_best_mix_total_piecewise_payload_exact
                - searched_total_piecewise_payload_exact,
        selected_total_piecewise_payload_exact,
        delta_selected_total_piecewise_payload_exact: selected_total_piecewise_payload_exact
            - searched_total_piecewise_payload_exact,
        target_window_count: windows.len(),
        searched_target_window_payload_exact,
        default_target_window_payload_exact,
        best_mix_target_window_payload_exact,
        selected_target_window_payload_exact,
        delta_selected_target_window_payload_exact: selected_target_window_payload_exact as i64
            - searched_target_window_payload_exact as i64,
        override_path_mode: aggregate_override_path_mode(&files),
        override_path_bytes_exact,
        selected_override_window_count,
        bridge_object_kind: aggregate_bridge_object_kind(&files),
        bridge_object_count,
        bridge_object_window_count,
        bridge_object_path_mode: aggregate_bridge_object_path_mode(&files),
        bridge_object_path_bytes_exact,
        improved_target_window_count,
        equal_target_window_count,
        worsened_target_window_count,
        closure_override_count,
        closure_override_run_count,
        closure_max_override_run_length,
        closure_untouched_window_count,
        closure_override_density_ppm,
        closure_untouched_window_pct_ppm,
        closure_mode_penalty_exact,
        closure_penalty_exact,
        closure_total_exact,
        artifact_selection_kind: "baseline".to_string(),
        artifact_selection_reason: "baseline finalist selected before anchored overlay".to_string(),
        artifact_selection_used_bridge_comparator: false,
        artifact_selection_bridge_tie_codec_improved: false,
        artifact_selection_baseline_chunk_bytes: default_local_chunk_bytes,
        artifact_selection_overlay_chunk_bytes: None,
    };

    Ok(LawProgramArtifact {
        config: ReplayConfig {
            recipe: args.recipe.clone(),
            inputs: args.inputs.clone(),
            max_ticks: args.max_ticks,
            window_bytes: args.window_bytes,
            step_bytes: args.step_bytes,
            max_windows: args.max_windows,
            seed_from: args.seed_from,
            seed_count: args.seed_count,
            seed_step: args.seed_step,
            recipe_seed: args.recipe_seed,
            chunk_sweep: args.chunk_sweep.clone(),
            chunk_search_objective: args.chunk_search_objective.clone(),
            chunk_raw_slack: args.chunk_raw_slack,
            map_max_depth: args.map_max_depth,
            map_depth_shift: args.map_depth_shift,
            boundary_band_sweep: args.boundary_band_sweep.clone(),
            boundary_delta: args.boundary_delta,
            field_margin_sweep: args.field_margin_sweep.clone(),
            newline_margin_add: args.newline_margin_add,
            space_to_newline_margin_add: args.space_to_newline_margin_add,
            newline_share_ppm_min: args.newline_share_ppm_min,
            newline_override_budget: args.newline_override_budget,
            newline_demote_margin_sweep: args.newline_demote_margin_sweep.clone(),
            newline_demote_keep_ppm_min: args.newline_demote_keep_ppm_min,
            newline_demote_keep_min: args.newline_demote_keep_min,
            newline_only_from_spacelike: args.newline_only_from_spacelike,
            merge_gap_bytes: args.merge_gap_bytes,
            allow_overlap_scout: args.allow_overlap_scout,
            freeze_boundary_band: args.freeze_boundary_band,
            freeze_field_margin: args.freeze_field_margin,
            freeze_newline_demote_margin: args.freeze_newline_demote_margin,
            local_chunk_sweep: args.local_chunk_sweep.clone(),
            local_chunk_search_objective: args.local_chunk_search_objective.clone(),
            local_chunk_raw_slack: args.local_chunk_raw_slack,
            default_local_chunk_bytes_arg: args.default_local_chunk_bytes,
            tune_default_body: args.tune_default_body,
            default_body_chunk_sweep: args.default_body_chunk_sweep.clone(),
            body_select_objective: args.body_select_objective.clone(),
            emit_body_scoreboard: args.emit_body_scoreboard,
            skip_compare_surfaces: args.skip_compare_surfaces,
            closure_bridge_first: args.closure_bridge_first,
            min_override_gain_exact: args.min_override_gain_exact,
            exact_subset_limit: args.exact_subset_limit,
            global_law_id_arg: args.global_law_id.clone(),
        },
        summary,
        files,
        windows,
        overrides,
        bridge_segments,
    })
}

fn derive_bridge_segments_from_selected_windows(
    windows: &[ProgramWindow],
    window_indexes: &[usize],
    selected_ordinals: &BTreeSet<usize>,
) -> Vec<ProgramBridgeSegment> {
    let mut rows = window_indexes
        .iter()
        .filter_map(|idx| {
            let row = &windows[*idx];
            if selected_ordinals.contains(&row.target_ordinal) {
                Some(row)
            } else {
                None
            }
        })
        .collect::<Vec<_>>();

    if rows.is_empty() {
        return Vec::new();
    }

    rows.sort_by_key(|row| (row.target_ordinal, row.window_idx));

    let input_index = rows[0].input_index;
    let input = rows[0].input.clone();
    let ordinals = rows.iter().map(|row| row.target_ordinal).collect::<Vec<_>>();
    let runs = ordinal_runs(&ordinals);

    let mut out = Vec::<ProgramBridgeSegment>::new();
    let mut cursor = 0usize;
    for (segment_idx, (_start, run_len)) in runs.into_iter().enumerate() {
        let chunk = &rows[cursor..cursor + run_len];
        let first = chunk.first().expect("bridge segment should have first row");
        let last = chunk.last().expect("bridge segment should have last row");
        let default_payload_exact = chunk
            .iter()
            .map(|row| row.default_payload_exact)
            .sum::<usize>();
        let best_payload_exact = chunk
            .iter()
            .map(|row| row.selected_payload_exact)
            .sum::<usize>();

        out.push(ProgramBridgeSegment {
            input_index,
            input: input.clone(),
            segment_idx,
            start_window_idx: first.window_idx,
            end_window_idx: last.window_idx,
            start_target_ordinal: first.target_ordinal,
            end_target_ordinal: last.target_ordinal,
            window_count: chunk.len(),
            default_payload_exact,
            best_payload_exact,
            gain_exact: default_payload_exact.saturating_sub(best_payload_exact),
        });

        cursor += run_len;
    }

    out
}

fn derive_bridge_segments_from_overrides(
    overrides: &[ProgramOverride],
) -> Vec<ProgramBridgeSegment> {
    let mut grouped = BTreeMap::<(usize, String), Vec<&ProgramOverride>>::new();
    for row in overrides {
        grouped
            .entry((row.input_index, row.input.clone()))
            .or_default()
            .push(row);
    }

    let mut out = Vec::<ProgramBridgeSegment>::new();
    for ((input_index, input), mut rows) in grouped {
        rows.sort_by_key(|row| (row.target_ordinal, row.window_idx));
        let ordinals = rows.iter().map(|row| row.target_ordinal).collect::<Vec<_>>();
        let runs = ordinal_runs(&ordinals);
        let mut cursor = 0usize;

        for (segment_idx, (_start, run_len)) in runs.into_iter().enumerate() {
            let chunk = &rows[cursor..cursor + run_len];
            let first = chunk.first().expect("bridge segment should have first row");
            let last = chunk.last().expect("bridge segment should have last row");
            let default_payload_exact = chunk
                .iter()
                .map(|row| row.default_payload_exact)
                .sum::<usize>();
            let best_payload_exact = chunk
                .iter()
                .map(|row| row.best_payload_exact)
                .sum::<usize>();

            out.push(ProgramBridgeSegment {
                input_index,
                input: input.clone(),
                segment_idx,
                start_window_idx: first.window_idx,
                end_window_idx: last.window_idx,
                start_target_ordinal: first.target_ordinal,
                end_target_ordinal: last.target_ordinal,
                window_count: chunk.len(),
                default_payload_exact,
                best_payload_exact,
                gain_exact: default_payload_exact.saturating_sub(best_payload_exact),
            });
            cursor += run_len;
        }
    }

    out.sort_by_key(|row| {
        (
            row.input_index,
            row.start_target_ordinal,
            row.end_target_ordinal,
            row.segment_idx,
        )
    });
    out
}

fn scaled_ppm(num: usize, den: usize) -> u32 {
    if den == 0 {
        return 0;
    }
    (((num as u128) * 1_000_000u128) / den as u128) as u32
}

fn aggregate_override_path_mode(files: &[ProgramFile]) -> String {
    let mut modes = files
        .iter()
        .map(|row| row.override_path_mode.as_str())
        .filter(|mode| *mode != "none")
        .collect::<Vec<_>>();

    modes.sort_unstable();
    modes.dedup();

    match modes.len() {
        0 => "none".to_string(),
        1 => modes[0].to_string(),
        _ => format!("mixed({})", modes.join(",")),
    }
}

fn aggregate_bridge_object_kind(files: &[ProgramFile]) -> String {
    let mut kinds = files
        .iter()
        .map(|row| row.bridge_object_kind.as_str())
        .filter(|kind| *kind != "none")
        .collect::<Vec<_>>();

    kinds.sort_unstable();
    kinds.dedup();

    match kinds.len() {
        0 => "none".to_string(),
        1 => kinds[0].to_string(),
        _ => format!("mixed({})", kinds.join(",")),
    }
}

fn aggregate_bridge_object_path_mode(files: &[ProgramFile]) -> String {
    let mut modes = files
        .iter()
        .map(|row| row.bridge_object_path_mode.as_str())
        .filter(|mode| *mode != "none")
        .collect::<Vec<_>>();

    modes.sort_unstable();
    modes.dedup();

    match modes.len() {
        0 => "none".to_string(),
        1 => modes[0].to_string(),
        _ => format!("mixed({})", modes.join(",")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::plan::compute_closure_shape_metrics;
    use super::super::types::OverridePathMode;

    fn override_path_mode_from_str(raw: &str) -> OverridePathMode {
        let trimmed = raw.trim();
        let inner = trimmed
            .strip_prefix("mixed(")
            .map(|v| v.trim_end_matches(')'))
            .unwrap_or(trimmed);

        let mut has_none = false;
        let mut has_bridge = false;
        let mut has_delta = false;
        let mut has_runs = false;
        let mut has_ordinals = false;

        for token in inner.split(',').map(|v| v.trim()).filter(|v| !v.is_empty()) {
            match token {
                "none" => has_none = true,
                "bridge" => has_bridge = true,
                "delta" => has_delta = true,
                "runs" => has_runs = true,
                "ordinals" => has_ordinals = true,
                _ => has_ordinals = true,
            }
        }

        if has_ordinals {
            OverridePathMode::Ordinals
        } else if has_bridge {
            OverridePathMode::Bridge
        } else if has_runs {
            OverridePathMode::Runs
        } else if has_delta {
            OverridePathMode::Delta
        } else if has_none {
            OverridePathMode::None
        } else {
            OverridePathMode::Ordinals
        }
    }

    fn make_test_materialized(
        chunk: usize,
        selected_total: i64,
        default_total: i64,
        selected_target: usize,
        override_path: usize,
        override_mode: &str,
        target_window_count: usize,
        override_ordinals: &[usize],
    ) -> BuildMaterialized {
        let input = "text/Genesis1.txt".to_string();
        let parsed_mode = override_path_mode_from_str(override_mode);
        let shape = compute_closure_shape_metrics(
            parsed_mode,
            override_path,
            override_ordinals,
            target_window_count,
        );

        let overrides = override_ordinals
            .iter()
            .copied()
            .enumerate()
            .map(|(idx, target_ordinal)| ProgramOverride {
                input_index: 0,
                input: input.clone(),
                window_idx: idx,
                target_ordinal,
                best_chunk_bytes: chunk,
                default_payload_exact: 0,
                best_payload_exact: 0,
                gain_exact: 1,
            })
            .collect::<Vec<_>>();

        let bridge_segments = derive_bridge_segments_from_overrides(&overrides);
        let (
            bridge_object_kind,
            bridge_object_count,
            bridge_object_window_count,
            bridge_object_path_mode,
            bridge_object_path_bytes_exact,
        ) = bridge_object_fields_from_parts(
            parsed_mode,
            override_ordinals.len(),
            bridge_segments.len(),
            override_path,
        );

        let artifact = LawProgramArtifact {
                config: ReplayConfig {
                    recipe: String::new(),
                    inputs: vec![input.clone()],
                    max_ticks: 0,
                    window_bytes: 0,
                    step_bytes: 0,
                    max_windows: 0,
                    seed_from: 0,
                    seed_count: 0,
                    seed_step: 0,
                    recipe_seed: 0,
                    chunk_sweep: String::new(),
                    chunk_search_objective: String::new(),
                    chunk_raw_slack: 0,
                    map_max_depth: 0,
                    map_depth_shift: 0,
                    boundary_band_sweep: String::new(),
                    boundary_delta: 0,
                    field_margin_sweep: String::new(),
                    newline_margin_add: 0,
                    space_to_newline_margin_add: 0,
                    newline_share_ppm_min: 0,
                    newline_override_budget: 0,
                    newline_demote_margin_sweep: String::new(),
                    newline_demote_keep_ppm_min: 0,
                    newline_demote_keep_min: 0,
                    newline_only_from_spacelike: false,
                    merge_gap_bytes: 0,
                    allow_overlap_scout: false,
                    freeze_boundary_band: None,
                    freeze_field_margin: None,
                    freeze_newline_demote_margin: None,
                    local_chunk_sweep: String::new(),
                    local_chunk_search_objective: None,
                    local_chunk_raw_slack: None,
                    default_local_chunk_bytes_arg: Some(chunk),
                    tune_default_body: true,
                    default_body_chunk_sweep: None,
                    body_select_objective: "selected-total".to_string(),
                    emit_body_scoreboard: false,
                    skip_compare_surfaces: false,
                    closure_bridge_first: false,
                    min_override_gain_exact: 0,
                    exact_subset_limit: 0,
                    global_law_id_arg: None,
                },
                summary: ProgramSummary {
                    recipe: String::new(),
                    file_count: 1,
                    honest_file_count: 1,
                    union_law_count: 1,
                    target_global_law_id: String::new(),
                    target_global_law_path_hits: 0,
                    target_global_law_file_count: 1,
                    target_global_law_total_window_count: target_window_count,
                    target_global_law_total_segment_count: 0,
                    target_global_law_total_covered_bytes: 0,
                    target_global_law_dominant_knob_signature: String::new(),
                    eval_boundary_band: 0,
                    eval_field_margin: 0,
                    eval_newline_demote_margin: 0,
                    eval_chunk_search_objective: String::new(),
                    eval_chunk_raw_slack: 0,
                    eval_chunk_candidates: String::new(),
                    eval_chunk_candidate_count: 0,
                    default_local_chunk_bytes: chunk,
                    default_local_chunk_window_wins: 0,
                    searched_total_piecewise_payload_exact: 0,
                    projected_default_total_piecewise_payload_exact: default_total,
                    delta_default_total_piecewise_payload_exact: 0,
                    projected_unpriced_best_mix_total_piecewise_payload_exact: 0,
                    delta_unpriced_best_mix_total_piecewise_payload_exact: 0,
                    selected_total_piecewise_payload_exact: selected_total,
                    delta_selected_total_piecewise_payload_exact: 0,
                    target_window_count,
                    searched_target_window_payload_exact: 0,
                    default_target_window_payload_exact: 0,
                    best_mix_target_window_payload_exact: 0,
                    selected_target_window_payload_exact: selected_target,
                    delta_selected_target_window_payload_exact: 0,
                    override_path_mode: override_mode.to_string(),
                    override_path_bytes_exact: override_path,
                    selected_override_window_count: overrides.len(),
                    bridge_object_kind,
                    bridge_object_count,
                    bridge_object_window_count,
                    bridge_object_path_mode,
                    bridge_object_path_bytes_exact,
                    improved_target_window_count: 0,
                    equal_target_window_count: 0,
                    worsened_target_window_count: 0,
                    closure_override_count: shape.override_count,
                    closure_override_run_count: shape.override_run_count,
                    closure_max_override_run_length: shape.max_override_run_length,
                    closure_untouched_window_count: shape.untouched_window_count,
                    closure_override_density_ppm: shape.override_density_ppm,
                    closure_untouched_window_pct_ppm: shape.untouched_window_pct_ppm,
                    closure_mode_penalty_exact: shape.mode_penalty_exact,
                    closure_penalty_exact: shape.closure_penalty_exact,
                    closure_total_exact: selected_total + shape.closure_penalty_exact as i64,
                    artifact_selection_kind: "baseline".to_string(),
                    artifact_selection_reason:
                        "baseline finalist selected before anchored overlay".to_string(),
                    artifact_selection_used_bridge_comparator: false,
                    artifact_selection_bridge_tie_codec_improved: false,
                    artifact_selection_baseline_chunk_bytes: chunk,
                    artifact_selection_overlay_chunk_bytes: None,
                },
                files: vec![ProgramFile {
                    input: input.clone(),
                    searched_total_piecewise_payload_exact: 0,
                    projected_default_total_piecewise_payload_exact: default_total,
                    projected_unpriced_best_mix_total_piecewise_payload_exact: 0,
                    selected_total_piecewise_payload_exact: selected_total,
                    target_window_count,
                    override_path_mode: override_mode.to_string(),
                    override_path_bytes_exact: override_path,
                    selected_override_window_count: overrides.len(),
                    bridge_object_kind: if override_mode == "bridge" {
                        "run".to_string()
                    } else {
                        "none".to_string()
                    },
                    bridge_object_count: if override_mode == "bridge" { 1 } else { 0 },
                    bridge_object_window_count: if override_mode == "bridge" {
                        overrides.len()
                    } else {
                        0
                    },
                    bridge_object_path_mode: if override_mode == "bridge" {
                        "bridge".to_string()
                    } else {
                        "none".to_string()
                    },
                    bridge_object_path_bytes_exact: if override_mode == "bridge" {
                        override_path
                    } else {
                        0
                    },
                    closure_override_count: shape.override_count,
                    closure_override_run_count: shape.override_run_count,
                    closure_max_override_run_length: shape.max_override_run_length,
                    closure_untouched_window_count: shape.untouched_window_count,
                    closure_override_density_ppm: shape.override_density_ppm,
                    closure_untouched_window_pct_ppm: shape.untouched_window_pct_ppm,
                    closure_mode_penalty_exact: shape.mode_penalty_exact,
                    closure_penalty_exact: shape.closure_penalty_exact,
                    closure_total_exact: selected_total + shape.closure_penalty_exact as i64,
                }],
                windows: Vec::new(),
                overrides,
                bridge_segments,
            };

        BuildMaterialized {
            artifact: artifact.clone(),
            production_artifact: Some(ProductionReplayArtifact::from_truth_artifact_compact(&artifact)),
            body_scores: Vec::new(),
            surface_scoreboard: None,
        }
    }

    #[test]
    fn selected_total_breaks_ties_toward_better_default_body() {
        let items = vec![
            make_test_materialized(
                32,
                2123,
                2400,
                507,
                3,
                "runs",
                12,
                &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
            ),
            make_test_materialized(
                64,
                2123,
                2200,
                507,
                3,
                "runs",
                12,
                &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
            ),
            make_test_materialized(96, 2124, 2128, 508, 4, "delta", 12, &[2, 9]),
        ];

        let idx =
            select_best_materialized_index(&items, BodySelectObjective::SelectedTotal, false).unwrap();
        assert_eq!(idx, 1);
    }

    #[test]
    fn closure_total_prefers_sparse_body_over_dense_body() {
        let items = vec![
            make_test_materialized(
                64,
                2123,
                2200,
                507,
                3,
                "runs",
                12,
                &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
            ),
            make_test_materialized(96, 2124, 2128, 508, 4, "delta", 12, &[2, 9]),
        ];

        let idx =
            select_best_materialized_index(&items, BodySelectObjective::ClosureTotal, false).unwrap();
        assert_eq!(idx, 1);
    }

    #[test]
    fn selected_target_breaks_ties_toward_better_default_body() {
        let items = vec![
            make_test_materialized(
                32,
                2123,
                2400,
                507,
                3,
                "runs",
                12,
                &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
            ),
            make_test_materialized(
                64,
                2123,
                2200,
                507,
                3,
                "runs",
                12,
                &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
            ),
        ];

        let idx =
            select_best_materialized_index(&items, BodySelectObjective::SelectedTarget, false).unwrap();
        assert_eq!(idx, 1);
    }

    #[test]
    fn selected_total_keeps_artifact_total_priority_even_with_surface_frontier() {
        let mut codec_best = make_test_materialized(
            64,
            2123,
            2200,
            507,
            3,
            "runs",
            12,
            &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        );
        codec_best.surface_scoreboard = Some(SurfaceScoreboard {
            searched_total_piecewise_payload_exact: 2200,
            artifact_selected_total_piecewise_payload_exact: 2123,
            replay_selected_total_piecewise_payload_exact: 2123,
            frozen_total_piecewise_payload_exact: Some(2191),
            split_total_piecewise_payload_exact: Some(2200),
            bridge_total_piecewise_payload_exact: Some(2191),
            best_surface: "artifact".to_string(),
            best_total_piecewise_payload_exact: 2123,
            best_delta_vs_artifact_exact: 0,
        });

        let mut frontier_best = make_test_materialized(96, 2128, 2128, 508, 0, "none", 12, &[]);
        frontier_best.surface_scoreboard = Some(SurfaceScoreboard {
            searched_total_piecewise_payload_exact: 2128,
            artifact_selected_total_piecewise_payload_exact: 2128,
            replay_selected_total_piecewise_payload_exact: 2128,
            frozen_total_piecewise_payload_exact: Some(2115),
            split_total_piecewise_payload_exact: Some(2128),
            bridge_total_piecewise_payload_exact: Some(2115),
            best_surface: "freeze".to_string(),
            best_total_piecewise_payload_exact: 2115,
            best_delta_vs_artifact_exact: -13,
        });

        let items = vec![codec_best, frontier_best];
        let idx =
            select_best_materialized_index(&items, BodySelectObjective::SelectedTotal, false).unwrap();
        assert_eq!(idx, 0);
    }

    #[test]
    fn closure_total_prefers_lower_closure_total_without_surface_frontier() {
        let mut dense_piecewise_best = make_test_materialized(
            64,
            2123,
            2200,
            507,
            3,
            "runs",
            12,
            &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        );
        dense_piecewise_best.surface_scoreboard = Some(SurfaceScoreboard {
            searched_total_piecewise_payload_exact: 2200,
            artifact_selected_total_piecewise_payload_exact: 2123,
            replay_selected_total_piecewise_payload_exact: 2123,
            frozen_total_piecewise_payload_exact: Some(2191),
            split_total_piecewise_payload_exact: Some(2200),
            bridge_total_piecewise_payload_exact: Some(2191),
            best_surface: "artifact".to_string(),
            best_total_piecewise_payload_exact: 2123,
            best_delta_vs_artifact_exact: 0,
        });

        let mut sparse_frontier_best = make_test_materialized(96, 2128, 2128, 508, 0, "none", 12, &[]);
        sparse_frontier_best.surface_scoreboard = Some(SurfaceScoreboard {
            searched_total_piecewise_payload_exact: 2128,
            artifact_selected_total_piecewise_payload_exact: 2128,
            replay_selected_total_piecewise_payload_exact: 2128,
            frozen_total_piecewise_payload_exact: Some(2115),
            split_total_piecewise_payload_exact: Some(2128),
            bridge_total_piecewise_payload_exact: Some(2115),
            best_surface: "freeze".to_string(),
            best_total_piecewise_payload_exact: 2115,
            best_delta_vs_artifact_exact: -13,
        });

        let items = vec![dense_piecewise_best, sparse_frontier_best];
        let idx =
            select_best_materialized_index(&items, BodySelectObjective::ClosureTotal, false).unwrap();
        assert_eq!(idx, 1);
    }

    #[test]
    fn closure_total_prefers_surface_frontier_only_after_closure_and_codec_totals_agree() {
        let mut codec_best = make_test_materialized(
            64,
            2123,
            2200,
            507,
            3,
            "runs",
            12,
            &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        );
        codec_best.surface_scoreboard = Some(SurfaceScoreboard {
            searched_total_piecewise_payload_exact: 2200,
            artifact_selected_total_piecewise_payload_exact: 2123,
            replay_selected_total_piecewise_payload_exact: 2123,
            frozen_total_piecewise_payload_exact: Some(2191),
            split_total_piecewise_payload_exact: Some(2200),
            bridge_total_piecewise_payload_exact: Some(2191),
            best_surface: "artifact".to_string(),
            best_total_piecewise_payload_exact: 2123,
            best_delta_vs_artifact_exact: 0,
        });

        let mut bridge_ready = make_test_materialized(96, 2128, 2128, 508, 0, "none", 12, &[]);
        bridge_ready.surface_scoreboard = Some(SurfaceScoreboard {
            searched_total_piecewise_payload_exact: 2128,
            artifact_selected_total_piecewise_payload_exact: 2128,
            replay_selected_total_piecewise_payload_exact: 2128,
            frozen_total_piecewise_payload_exact: Some(2115),
            split_total_piecewise_payload_exact: Some(2128),
            bridge_total_piecewise_payload_exact: Some(2115),
            best_surface: "freeze".to_string(),
            best_total_piecewise_payload_exact: 2115,
            best_delta_vs_artifact_exact: -13,
        });

        let items = vec![codec_best, bridge_ready];
        let idx =
            select_best_materialized_index(&items, BodySelectObjective::ClosureTotal, false).unwrap();
        assert_eq!(idx, 1);
    }

    #[test]
    fn closure_total_uses_surface_frontier_as_tiebreak_after_closure_and_artifact_totals_tie() {
        let mut baseline = make_test_materialized(96, 2128, 2128, 508, 0, "none", 12, &[]);
        baseline.surface_scoreboard = Some(SurfaceScoreboard {
            searched_total_piecewise_payload_exact: 2128,
            artifact_selected_total_piecewise_payload_exact: 2128,
            replay_selected_total_piecewise_payload_exact: 2128,
            frozen_total_piecewise_payload_exact: Some(2128),
            split_total_piecewise_payload_exact: Some(2128),
            bridge_total_piecewise_payload_exact: Some(2128),
            best_surface: "artifact".to_string(),
            best_total_piecewise_payload_exact: 2128,
            best_delta_vs_artifact_exact: 0,
        });

        let mut frontier_tie = make_test_materialized(96, 2128, 2128, 508, 0, "none", 12, &[]);
        frontier_tie.surface_scoreboard = Some(SurfaceScoreboard {
            searched_total_piecewise_payload_exact: 2128,
            artifact_selected_total_piecewise_payload_exact: 2128,
            replay_selected_total_piecewise_payload_exact: 2128,
            frozen_total_piecewise_payload_exact: Some(2115),
            split_total_piecewise_payload_exact: Some(2128),
            bridge_total_piecewise_payload_exact: Some(2115),
            best_surface: "freeze".to_string(),
            best_total_piecewise_payload_exact: 2115,
            best_delta_vs_artifact_exact: -13,
        });

        assert_eq!(
            compare_materialized(&frontier_tie, &baseline, BodySelectObjective::ClosureTotal, false),
            std::cmp::Ordering::Less
        );
    }

    #[test]
    fn overlay_acceptance_ignores_surface_frontier_when_closure_total_is_worse() {
        let mut baseline = make_test_materialized(96, 2128, 2128, 508, 0, "none", 12, &[]);
        baseline.surface_scoreboard = Some(SurfaceScoreboard {
            searched_total_piecewise_payload_exact: 2128,
            artifact_selected_total_piecewise_payload_exact: 2128,
            replay_selected_total_piecewise_payload_exact: 2128,
            frozen_total_piecewise_payload_exact: Some(2115),
            split_total_piecewise_payload_exact: Some(2128),
            bridge_total_piecewise_payload_exact: Some(2115),
            best_surface: "freeze".to_string(),
            best_total_piecewise_payload_exact: 2115,
            best_delta_vs_artifact_exact: -13,
        });

        let mut overlay = make_test_materialized(96, 2126, 2128, 507, 2, "delta", 12, &[7]);
        overlay.surface_scoreboard = Some(SurfaceScoreboard {
            searched_total_piecewise_payload_exact: 2128,
            artifact_selected_total_piecewise_payload_exact: 2126,
            replay_selected_total_piecewise_payload_exact: 2126,
            frozen_total_piecewise_payload_exact: Some(2100),
            split_total_piecewise_payload_exact: Some(2126),
            bridge_total_piecewise_payload_exact: Some(2100),
            best_surface: "freeze".to_string(),
            best_total_piecewise_payload_exact: 2100,
            best_delta_vs_artifact_exact: -26,
        });

        assert_eq!(
            compare_materialized(&overlay, &baseline, BodySelectObjective::ClosureTotal, false),
            std::cmp::Ordering::Greater
        );
        assert_eq!(
            compare_overlay_materialized(&overlay, &baseline, BodySelectObjective::ClosureTotal),
            std::cmp::Ordering::Greater
        );
    }

    #[test]
    fn bridge_first_body_selection_matches_overlay_bridge_comparator() {
        let baseline = make_test_materialized(96, 2128, 2128, 508, 0, "none", 12, &[]);
        let overlay = make_test_materialized(96, 2124, 2128, 507, 1, "bridge", 12, &[7]);

        assert_eq!(
            compare_materialized(&overlay, &baseline, BodySelectObjective::ClosureTotal, false),
            std::cmp::Ordering::Greater
        );
        assert_eq!(
            compare_overlay_materialized(&overlay, &baseline, BodySelectObjective::ClosureTotal),
            std::cmp::Ordering::Less
        );
        assert_eq!(
            compare_materialized(&overlay, &baseline, BodySelectObjective::ClosureTotal, true),
            std::cmp::Ordering::Less
        );
    }

    #[test]
    fn closure_total_main_selection_can_choose_overlay_candidate_from_finalists() {
        let baseline = make_test_materialized(96, 2128, 2128, 508, 0, "none", 12, &[]);
        let overlay = make_test_materialized(96, 2124, 2128, 507, 1, "bridge", 12, &[7]);

        let materials = vec![baseline, overlay];
        let idx = select_best_materialized_index_among(
            &materials,
            &[0, 1],
            BodySelectObjective::ClosureTotal,
            true,
        )
        .unwrap();

        assert_eq!(idx, 1);
    }

    #[test]
    fn select_finalist_indexes_defaults_to_single_best_candidate() {
        let items = vec![
            make_test_materialized(64, 2123, 2200, 507, 3, "runs", 12, &[0, 1, 2]),
            make_test_materialized(96, 2128, 2128, 508, 0, "none", 12, &[]),
            make_test_materialized(128, 2135, 2140, 509, 0, "none", 12, &[]),
        ];

        let finalists = select_finalist_indexes_with_top_k(
            &items,
            BodySelectObjective::SelectedTotal,
            1,
            false,
        )
        .unwrap();
        assert_eq!(finalists, vec![0]);
    }

    #[test]
    fn select_finalist_indexes_honors_top_k_env() {
        let items = vec![
            make_test_materialized(64, 2123, 2200, 507, 3, "runs", 12, &[0, 1, 2]),
            make_test_materialized(96, 2128, 2128, 508, 0, "none", 12, &[]),
            make_test_materialized(128, 2135, 2140, 509, 0, "none", 12, &[]),
        ];

        let finalists = select_finalist_indexes_with_top_k(
            &items,
            BodySelectObjective::SelectedTotal,
            2,
            false,
        )
        .unwrap();
        assert_eq!(finalists, vec![0, 1]);
    }

    #[test]
    fn select_body_candidates_uses_tuned_sweep() {
        let args = BuildArgs {
            recipe: "r".to_string(),
            inputs: vec!["text/Genesis1.txt".to_string()],
            max_ticks: 1,
            window_bytes: 256,
            step_bytes: 256,
            max_windows: 1,
            seed_from: 0,
            seed_count: 1,
            seed_step: 1,
            recipe_seed: 1,
            chunk_sweep: "32,64".to_string(),
            chunk_search_objective: "raw".to_string(),
            chunk_raw_slack: 1,
            map_max_depth: 0,
            map_depth_shift: 1,
            boundary_band_sweep: "8,12".to_string(),
            boundary_delta: 1,
            field_margin_sweep: "4,8".to_string(),
            newline_margin_add: 0,
            space_to_newline_margin_add: 0,
            newline_share_ppm_min: 0,
            newline_override_budget: 0,
            newline_demote_margin_sweep: "0,4".to_string(),
            newline_demote_keep_ppm_min: 0,
            newline_demote_keep_min: 0,
            newline_only_from_spacelike: true,
            merge_gap_bytes: 0,
            allow_overlap_scout: false,
            freeze_boundary_band: None,
            freeze_field_margin: None,
            freeze_newline_demote_margin: None,
            local_chunk_sweep: "32,64,96,128".to_string(),
            local_chunk_search_objective: None,
            local_chunk_raw_slack: None,
            default_local_chunk_bytes: None,
            tune_default_body: true,
            default_body_chunk_sweep: Some("128,64,64,96".to_string()),
            body_select_objective: "selected-total".to_string(),
            emit_body_scoreboard: false,
            skip_compare_surfaces: false,
            closure_bridge_first: false,
            min_override_gain_exact: 1,
            exact_subset_limit: 20,
            global_law_id: None,
            top_rows: 10,
            out: "/tmp/out.aklp".to_string(),
            out_report: None,
            out_ark2: None,
        };

        assert_eq!(select_body_candidates(&args).unwrap(), vec![64, 96, 128]);
    }
}
