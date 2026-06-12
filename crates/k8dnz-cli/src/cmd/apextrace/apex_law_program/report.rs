use crc32fast::Hasher;
use k8dnz_core::recipe::{ark_key, format as recipe_format};
use std::fs;

use super::bincodec::{ArtifactByteLedger, ProductionArtifactByteLedger};
use super::replay::{
    production_replay_missing_fields, production_replay_next_step,
    production_recipe_reference_mode, ProductionReplayOutcome,
};
use super::plan::{
    analyze_override_frontier, choose_best_override_path_plan, compute_bridge_closure_penalty_exact,
};
use super::types::{
    BodyCandidateRole, BodyCandidateScore, BodySelectObjective, LawProgramArtifact,
    OverrideCandidateRef, OverrideFrontierCandidate, OverrideFrontierDiagnostics,
    ProductionReplayArtifact, ProgramBridgeSegment, ReplayEvalRow, ReplayFileSummary,
    SurfaceScoreboard,
};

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

fn bridge_closure_penalty_exact_for_mode(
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

#[derive(Clone, Copy, Debug)]
struct ParsedOverridePathMode {
    has_none: bool,
    has_bridge: bool,
    has_delta: bool,
    has_runs: bool,
    has_ordinals: bool,
}

fn parse_override_path_mode(raw: &str) -> ParsedOverridePathMode {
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

    ParsedOverridePathMode {
        has_none,
        has_bridge,
        has_delta,
        has_runs,
        has_ordinals,
    }
}

fn bridge_object_kind_from_parts(
    raw_mode: &str,
    bridge_segment_count: usize,
    bridge_window_count: usize,
) -> String {
    let mode = parse_override_path_mode(raw_mode);
    if !mode.has_bridge || bridge_segment_count == 0 || bridge_window_count == 0 {
        return "none".to_string();
    }

    if bridge_segment_count == 1 && bridge_window_count == 1 {
        return "singleton".to_string();
    }

    if bridge_segment_count == 1 && bridge_window_count <= 8 {
        return "run".to_string();
    }

    if bridge_segment_count <= 2 && bridge_window_count <= 4 {
        return "sparse-family".to_string();
    }

    "none".to_string()
}

fn bridge_object_fields(
    raw_mode: &str,
    explicit_kind: &str,
    explicit_count: usize,
    explicit_window_count: usize,
    explicit_path_mode: &str,
    explicit_path_bytes_exact: usize,
    bridge_segment_count: usize,
    bridge_window_count: usize,
    override_path_bytes_exact: usize,
) -> (String, usize, usize, String, usize) {
    let derived_kind =
        bridge_object_kind_from_parts(raw_mode, bridge_segment_count, bridge_window_count);

    let kind = if !explicit_kind.is_empty() && explicit_kind != "none" {
        explicit_kind.to_string()
    } else {
        derived_kind.clone()
    };

    if kind == "none" {
        return ("none".to_string(), 0, 0, "none".to_string(), 0);
    }

    let object_count = if explicit_count != 0 {
        explicit_count
    } else {
        bridge_segment_count
    };

    let object_window_count = if explicit_window_count != 0 {
        explicit_window_count
    } else {
        bridge_window_count
    };

    let path_mode = if !explicit_path_mode.is_empty() && explicit_path_mode != "none" {
        explicit_path_mode.to_string()
    } else if parse_override_path_mode(raw_mode).has_bridge {
        "bridge".to_string()
    } else {
        "none".to_string()
    };

    let path_bytes_exact = if explicit_path_bytes_exact != 0 {
        explicit_path_bytes_exact
    } else if path_mode == "bridge" {
        override_path_bytes_exact
    } else {
        0
    };

    (
        kind,
        object_count,
        object_window_count,
        path_mode,
        path_bytes_exact,
    )
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct RecipeMetrics {
    standard_k8r1_bytes: usize,
    minimal_production_bytes: usize,
    minimal_savings_bytes: usize,
    ark1s_chars: usize,
}

fn load_recipe_metrics(recipe_ref: &str) -> Option<RecipeMetrics> {
    if recipe_ref.trim().is_empty() {
        return None;
    }

    let recipe = if recipe_ref.starts_with("ARK1S:") {
        ark_key::decode_ark1s(recipe_ref).ok()?
    } else {
        let bytes = fs::read(recipe_ref).ok()?;
        recipe_format::decode(&bytes).ok()?
    };

    let breakdown = recipe_format::recipe_byte_breakdown(&recipe);
    Some(RecipeMetrics {
        standard_k8r1_bytes: breakdown.standard_k8r1_bytes,
        minimal_production_bytes: breakdown.minimal_production_bytes,
        minimal_savings_bytes: breakdown.minimal_savings_bytes,
        ark1s_chars: ark_key::ark1s_char_len(&recipe),
    })
}

fn production_window_manifest_status(artifact: &ProductionReplayArtifact) -> &'static str {
    if artifact.window_manifest.is_empty() {
        "absent"
    } else {
        "present"
    }
}

fn production_selected_window_materialization_status(
    artifact: &ProductionReplayArtifact,
) -> &'static str {
    if !artifact.selected_window_materialization.is_empty() {
        "present"
    } else if artifact.has_compact_selected_window_materialization_zstd() {
        "reconstructive-blob"
    } else {
        "missing"
    }
}

fn production_decoded_output_status(outcome: &ProductionReplayOutcome) -> &'static str {
    match outcome.decode_path.as_str() {
        "artifact_direct" => "exact_materialized_bytes",
        "artifact_via_compact_materialization_blob" => "exact_compact_reconstructive_blob_bytes",
        "artifact_via_reconstructed_aklp" => "exact_reconstructed_artifact_bytes",
        _ => "exact_decoded_bytes",
    }
}

fn production_standalone_decode_mode(artifact: &ProductionReplayArtifact) -> &'static str {
    if artifact.is_compact_shipping_artifact() {
        if artifact.has_compact_selected_window_materialization_zstd() {
            "compact_reconstructive_blob"
        } else {
            "compact_decoder_gap"
        }
    } else if artifact.has_selected_window_materialization() {
        "retained_materialized"
    } else {
        "decoder_gap"
    }
}

fn production_compact_blob_uncompressed_bytes(artifact: &ProductionReplayArtifact) -> usize {
    artifact
        .window_manifest
        .iter()
        .map(|row| row.span_bytes)
        .sum::<usize>()
}


pub(crate) fn render_production_artifact_report(
    artifact: &ProductionReplayArtifact,
    bytes: &[u8],
    path: &str,
) -> String {
    let mut hasher = Hasher::new();
    hasher.update(bytes);
    let crc32 = hasher.finalize();
    let ledger: ProductionArtifactByteLedger = artifact.byte_ledger();
    let recipe_metrics = load_recipe_metrics(&artifact.config.recipe);

    let mut out = String::new();
    out.push_str(&format!("artifact_path={}\n", path));
    out.push_str("artifact_kind=ark2\n");
    out.push_str(&format!("artifact_bytes={}\n", bytes.len()));
    out.push_str(&format!("artifact_crc32=0x{:08X}\n", crc32));
    out.push_str(&format!("artifact_header_bytes={}\n", ledger.header_bytes));
    out.push_str(&format!("artifact_config_bytes={}\n", ledger.config_bytes));
    out.push_str(&format!("artifact_summary_bytes={}\n", ledger.summary_bytes));
    out.push_str(&format!("artifact_window_manifest_bytes={}\n", ledger.window_manifest_bytes));
    out.push_str(&format!("artifact_window_manifest_count={}\n", artifact.window_manifest.len()));
    out.push_str(&format!(
        "artifact_selected_window_materialization_bytes={}\n",
        ledger.selected_window_materialization_bytes
    ));
    out.push_str(&format!(
        "artifact_selected_window_materialization_count={}\n",
        artifact.selected_window_materialization.len()
    ));
    out.push_str(&format!("artifact_chunk_overrides_bytes={}\n", ledger.chunk_override_bytes));
    out.push_str(&format!("artifact_bridge_segments_bytes={}\n", ledger.bridge_segment_bytes));
    out.push_str(&format!("artifact_control_bytes={}\n", ledger.control_bytes()));
    out.push_str(&format!("artifact_override_bytes={}\n", ledger.override_bytes()));
    out.push_str(&format!("artifact_total_bytes_accounted={}\n", ledger.total_bytes));
    out.push_str(&format!("artifact_unaccounted_bytes={}\n", bytes.len().saturating_sub(ledger.total_bytes)));
    if let Some(metrics) = recipe_metrics {
        out.push_str(&format!("recipe_bytes_k8r1={}\n", metrics.standard_k8r1_bytes));
        out.push_str(&format!("recipe_bytes_minimal_production={}\n", metrics.minimal_production_bytes));
        out.push_str(&format!("recipe_bytes_saved_exact={}\n", metrics.minimal_savings_bytes));
        out.push_str(&format!("recipe_ark1s_chars={}\n", metrics.ark1s_chars));
    } else {
        out.push_str("recipe_bytes_k8r1=na\n");
        out.push_str("recipe_bytes_minimal_production=na\n");
        out.push_str("recipe_bytes_saved_exact=na\n");
        out.push_str("recipe_ark1s_chars=na\n");
    }
    out.push_str(&format!("recipe={}\n", artifact.config.recipe));
    out.push_str(&format!(
        "recipe_reference_mode={}\n",
        production_recipe_reference_mode(artifact)
    ));
    out.push_str(&format!(
        "recipe_reference_standalone_ready={}\n",
        production_recipe_reference_mode(artifact) == "ark1s-inline"
    ));
    out.push_str(&format!(
        "window_manifest_status={}\n",
        if artifact.window_manifest.is_empty() { "absent" } else { "present" }
    ));
    out.push_str(&format!(
        "selected_window_materialization_status={}\n",
        production_selected_window_materialization_status(artifact)
    ));
    out.push_str(&format!("input_count={}\n", artifact.config.inputs.len()));
    out.push_str(&format!("target_global_law_id={}\n", artifact.summary.target_global_law_id));
    out.push_str(&format!("default_local_chunk_bytes={}\n", artifact.summary.default_local_chunk_bytes));
    out.push_str(&format!("target_window_count={}\n", artifact.summary.target_window_count));
    out.push_str(&format!("override_path_mode={}\n", artifact.summary.override_path_mode));
    out.push_str(&format!("override_path_bytes_exact={}\n", artifact.summary.override_path_bytes_exact));
    out.push_str(&format!("selected_override_window_count={}\n", artifact.summary.selected_override_window_count));
    out.push_str(&format!("bridge_object_kind={}\n", artifact.summary.bridge_object_kind));
    out.push_str(&format!("bridge_object_count={}\n", artifact.summary.bridge_object_count));
    out.push_str(&format!("bridge_object_window_count={}\n", artifact.summary.bridge_object_window_count));
    out.push_str(&format!("bridge_object_path_mode={}\n", artifact.summary.bridge_object_path_mode));
    out.push_str(&format!("bridge_object_path_bytes_exact={}\n", artifact.summary.bridge_object_path_bytes_exact));
    out.push_str(&format!("chunk_override_count={}\n", artifact.chunk_overrides.len()));
    out.push_str(&format!("bridge_segment_count={}\n", artifact.bridge_segments.len()));
    let standalone_decode_ready = production_replay_missing_fields(artifact)
        .map(|missing| missing.is_empty())
        .unwrap_or(false);
    out.push_str(&format!("standalone_decode_ready={}\n", standalone_decode_ready));
    out
}

pub(crate) fn render_production_replay_report(
    artifact: &ProductionReplayArtifact,
    artifact_path: &str,
    outcome: &ProductionReplayOutcome,
) -> String {
    let recipe_reference_standalone_ready = outcome.recipe_reference_mode == "ark1s-inline";

    let mut out = String::new();
    out.push_str(&format!("artifact_path={}\n", artifact_path));
    out.push_str("artifact_kind=ark2\n");
    out.push_str("replay_status=ok\n");
    out.push_str("replay_mode=artifact-only\n");
    out.push_str(&format!("decode_path={}\n", outcome.decode_path));
    out.push_str(&format!("used_source_slices={}\n", outcome.used_source_slices));
    out.push_str(&format!(
        "recipe_reference_mode={}\n",
        outcome.recipe_reference_mode
    ));
    out.push_str(&format!(
        "recipe_reference_standalone_ready={}\n",
        recipe_reference_standalone_ready
    ));
    out.push_str(&format!(
        "window_manifest_status={}\n",
        production_window_manifest_status(artifact)
    ));
    out.push_str(&format!(
        "window_manifest_count={}\n",
        artifact.window_manifest.len()
    ));
    out.push_str(&format!(
        "selected_window_materialization_status={}\n",
        production_selected_window_materialization_status(artifact)
    ));
    out.push_str(&format!(
        "selected_window_materialization_count={}\n",
        artifact.selected_window_materialization.len()
    ));
    out.push_str("decoder_gap_missing_fields=none\n");
    out.push_str("standalone_decode_ready=true\n");
    out.push_str("next_step=none\n");
    out.push_str(&format!(
        "decoded_output_status={}\n",
        production_decoded_output_status(outcome)
    ));
    out.push_str(&format!("decoded_input_count={}\n", outcome.inputs.len()));
    out.push_str(&format!(
        "decoded_output_bytes={}\n",
        outcome.total_output_bytes()
    ));
    out.push_str(&format!(
        "target_global_law_id={}\n",
        artifact.summary.target_global_law_id
    ));
    out.push_str(&format!(
        "target_window_count={}\n",
        artifact.summary.target_window_count
    ));
    out.push_str(&format!(
        "selected_override_window_count={}\n",
        artifact.summary.selected_override_window_count
    ));
    out.push_str(&format!("bridge_segment_count={}\n", artifact.bridge_segments.len()));
    out.push_str(&format!("chunk_override_count={}\n", artifact.chunk_overrides.len()));

    for input in &outcome.inputs {
        let mut hasher = Hasher::new();
        hasher.update(&input.bytes);
        let crc32 = hasher.finalize();
        out.push_str(&format!(
            "decoded_input={} input_index={} decoded_bytes={} decoded_crc32=0x{:08X}\n",
            input.input,
            input.input_index,
            input.bytes.len(),
            crc32,
        ));
    }

    out
}

pub(crate) fn render_production_replay_gap_report(
    artifact: &ProductionReplayArtifact,
    artifact_path: &str,
) -> String {
    let recipe_reference_mode = production_recipe_reference_mode(artifact);
    let recipe_reference_standalone_ready = recipe_reference_mode == "ark1s-inline";

    let mut validation_error = None::<String>;
    let decoder_gap_missing_fields = match production_replay_missing_fields(artifact) {
        Ok(missing) => {
            if missing.is_empty() {
                "none".to_string()
            } else {
                missing.join(",")
            }
        }
        Err(err) => {
            validation_error = Some(format!("{err:#}"));
            "validation-error".to_string()
        }
    };
    let standalone_decode_ready = decoder_gap_missing_fields == "none";
    let next_step = production_replay_next_step(artifact)
        .unwrap_or_else(|_| "inspect_production_decode_validation_error".to_string());

    let mut out = String::new();
    out.push_str(&format!("artifact_path={}\n", artifact_path));
    out.push_str("artifact_kind=ark2\n");
    out.push_str("replay_status=decoder_gap\n");
    out.push_str("replay_mode=artifact-only\n");
    out.push_str("reason=production_artifact_decode_preconditions_not_met\n");
    out.push_str("decoder_gap=production_replay_helper_could_not_complete_standalone_decode\n");
    out.push_str(&format!("recipe_reference_mode={}\n", recipe_reference_mode));
    out.push_str(&format!(
        "recipe_reference_standalone_ready={}\n",
        recipe_reference_standalone_ready
    ));
    out.push_str(&format!(
        "window_manifest_status={}\n",
        production_window_manifest_status(artifact)
    ));
    out.push_str(&format!("window_manifest_count={}\n", artifact.window_manifest.len()));
    out.push_str(&format!(
        "selected_window_materialization_status={}\n",
        production_selected_window_materialization_status(artifact)
    ));
    out.push_str(&format!(
        "selected_window_materialization_count={}\n",
        artifact.selected_window_materialization.len()
    ));
    out.push_str(&format!("decoder_gap_missing_fields={}\n", decoder_gap_missing_fields));
    out.push_str(&format!("standalone_decode_ready={}\n", standalone_decode_ready));
    out.push_str(&format!("target_global_law_id={}\n", artifact.summary.target_global_law_id));
    out.push_str(&format!("target_window_count={}\n", artifact.summary.target_window_count));
    out.push_str(&format!(
        "selected_override_window_count={}\n",
        artifact.summary.selected_override_window_count
    ));
    out.push_str(&format!("bridge_segment_count={}\n", artifact.bridge_segments.len()));
    out.push_str(&format!("chunk_override_count={}\n", artifact.chunk_overrides.len()));
    out.push_str(&format!("next_step={}\n", next_step));
    if let Some(err) = validation_error {
        out.push_str(&format!(
            "production_decode_validation_error={}\n",
            err.replace("\n", " ").replace("\r", " ")
        ));
    }
    out
}

pub(crate) fn render_artifact_report(
    artifact: &LawProgramArtifact,
    bytes: &[u8],
    path: &str,
    body_scores: Option<&[BodyCandidateScore]>,
    surface_scoreboard: Option<&SurfaceScoreboard>,
) -> String {
    let mut hasher = Hasher::new();
    hasher.update(bytes);
    let crc32 = hasher.finalize();
    let ledger: ArtifactByteLedger = artifact.byte_ledger();
    let recipe_metrics =
        load_recipe_metrics(&artifact.config.recipe).or_else(|| load_recipe_metrics(&artifact.summary.recipe));
    let summary = &artifact.summary;
    let derived_bridge_segments;
    let bridge_segments: &[ProgramBridgeSegment] = if artifact.bridge_segments.is_empty() {
        derived_bridge_segments = derive_bridge_segments_from_overrides(&artifact.overrides);
        &derived_bridge_segments
    } else {
        &artifact.bridge_segments
    };
    let bridge_window_count = bridge_segments.iter().map(|row| row.window_count).sum::<usize>();
    let (
        effective_bridge_object_kind,
        effective_bridge_object_count,
        effective_bridge_object_window_count,
        effective_bridge_object_path_mode,
        effective_bridge_object_path_bytes_exact,
    ) = bridge_object_fields(
        &summary.override_path_mode,
        &summary.bridge_object_kind,
        summary.bridge_object_count,
        summary.bridge_object_window_count,
        &summary.bridge_object_path_mode,
        summary.bridge_object_path_bytes_exact,
        bridge_segments.len(),
        bridge_window_count,
        summary.override_path_bytes_exact,
    );

    let effective_surface = surface_scoreboard
        .map(|row| row.best_surface.as_str())
        .unwrap_or("artifact");
    let effective_total_piecewise_payload_exact = surface_scoreboard
        .map(|row| row.effective_total_piecewise_payload_exact())
        .unwrap_or(summary.selected_total_piecewise_payload_exact);
    let effective_delta_vs_piecewise_exact =
        effective_total_piecewise_payload_exact - summary.selected_total_piecewise_payload_exact;
    let effective_surface_beats_piecewise = surface_scoreboard
        .map(|row| row.effective_surface_beats_artifact())
        .unwrap_or(false);

    let mut out = String::new();
    out.push_str(&format!("artifact_path={}\n", path));
    out.push_str(&format!("artifact_bytes={}\n", bytes.len()));
    out.push_str(&format!("artifact_crc32=0x{:08X}\n", crc32));
    out.push_str(&format!("artifact_header_bytes={}\n", ledger.header_bytes));
    out.push_str(&format!("artifact_config_bytes={}\n", ledger.config_bytes));
    out.push_str(&format!("artifact_summary_bytes={}\n", ledger.summary_bytes));
    out.push_str(&format!("artifact_files_bytes={}\n", ledger.files_bytes));
    out.push_str(&format!("artifact_windows_bytes={}\n", ledger.windows_bytes));
    out.push_str(&format!("artifact_overrides_bytes={}\n", ledger.overrides_bytes));
    out.push_str(&format!(
        "artifact_bridge_segments_bytes={}\n",
        ledger.bridge_segments_bytes
    ));
    out.push_str(&format!(
        "artifact_provenance_bytes={}\n",
        ledger.provenance_bytes()
    ));
    out.push_str(&format!(
        "artifact_closure_table_bytes={}\n",
        ledger.closure_table_bytes()
    ));
    out.push_str(&format!(
        "artifact_total_bytes_accounted={}\n",
        ledger.total_bytes
    ));
    out.push_str(&format!(
        "artifact_unaccounted_bytes={}\n",
        bytes.len().saturating_sub(ledger.total_bytes)
    ));
    if let Some(metrics) = recipe_metrics {
        out.push_str(&format!(
            "recipe_bytes_k8r1={}\n",
            metrics.standard_k8r1_bytes
        ));
        out.push_str(&format!(
            "recipe_bytes_minimal_production={}\n",
            metrics.minimal_production_bytes
        ));
        out.push_str(&format!(
            "recipe_bytes_saved_exact={}\n",
            metrics.minimal_savings_bytes
        ));
        out.push_str(&format!("recipe_ark1s_chars={}\n", metrics.ark1s_chars));
    } else {
        out.push_str("recipe_bytes_k8r1=na\n");
        out.push_str("recipe_bytes_minimal_production=na\n");
        out.push_str("recipe_bytes_saved_exact=na\n");
        out.push_str("recipe_ark1s_chars=na\n");
    }
    out.push_str(&format!("recipe={}\n", summary.recipe));
    out.push_str(&format!("file_count={}\n", summary.file_count));
    out.push_str(&format!("honest_file_count={}\n", summary.honest_file_count));
    out.push_str(&format!("union_law_count={}\n", summary.union_law_count));
    out.push_str(&format!("target_global_law_id={}\n", summary.target_global_law_id));
    out.push_str(&format!(
        "body_select_objective={}\n",
        artifact.config.body_select_objective
    ));
    out.push_str(&format!(
        "default_local_chunk_bytes={}\n",
        summary.default_local_chunk_bytes
    ));
    out.push_str(&format!(
        "searched_total_piecewise_payload_exact={}\n",
        summary.searched_total_piecewise_payload_exact
    ));
    out.push_str(&format!(
        "projected_default_total_piecewise_payload_exact={}\n",
        summary.projected_default_total_piecewise_payload_exact
    ));
    out.push_str(&format!(
        "projected_unpriced_best_mix_total_piecewise_payload_exact={}\n",
        summary.projected_unpriced_best_mix_total_piecewise_payload_exact
    ));
    out.push_str(&format!(
        "selected_total_piecewise_payload_exact={}\n",
        summary.selected_total_piecewise_payload_exact
    ));
    out.push_str("selected_total_semantics=canonical-fixed-replay\n");
    out.push_str(&format!(
        "artifact_selection_kind={}\n",
        summary.artifact_selection_kind
    ));
    out.push_str(&format!(
        "artifact_selection_reason={}\n",
        summary.artifact_selection_reason
    ));
    out.push_str(&format!(
        "artifact_selection_used_bridge_comparator={}\n",
        summary.artifact_selection_used_bridge_comparator
    ));
    out.push_str(&format!(
        "artifact_selection_bridge_tie_codec_improved={}\n",
        summary.artifact_selection_bridge_tie_codec_improved
    ));
    out.push_str(&format!(
        "artifact_selection_baseline_chunk_bytes={}\n",
        summary.artifact_selection_baseline_chunk_bytes
    ));
    out.push_str(&format!(
        "artifact_selection_overlay_chunk_bytes={}\n",
        opt_usize(summary.artifact_selection_overlay_chunk_bytes)
    ));
    out.push_str(&format!(
        "effective_selected_surface={}\n",
        effective_surface
    ));
    out.push_str(&format!(
        "effective_selected_total_piecewise_payload_exact={}\n",
        effective_total_piecewise_payload_exact
    ));
    out.push_str(&format!(
        "effective_delta_vs_piecewise_exact={}\n",
        effective_delta_vs_piecewise_exact
    ));
    out.push_str(&format!(
        "effective_surface_beats_piecewise={}\n",
        effective_surface_beats_piecewise
    ));

    if let Some(scoreboard) = surface_scoreboard {
        out.push_str(&format!(
            "build_frontier_best_surface={}\n",
            scoreboard.best_surface
        ));
        out.push_str(&format!(
            "build_frontier_best_total_piecewise_payload_exact={}\n",
            scoreboard.best_total_piecewise_payload_exact
        ));
        out.push_str(&format!(
            "build_frontier_best_delta_vs_piecewise_exact={}\n",
            scoreboard.best_delta_vs_artifact_exact
        ));
        out.push_str(&format!("surface_best_surface={}\n", scoreboard.best_surface));
        out.push_str(&format!(
            "surface_best_total_piecewise_payload_exact={}\n",
            scoreboard.best_total_piecewise_payload_exact
        ));
        out.push_str(&format!(
            "surface_gap_vs_codec_exact={}\n",
            scoreboard.best_total_piecewise_payload_exact
                - summary.selected_total_piecewise_payload_exact
        ));
        out.push_str(&format!(
            "surface_gap_vs_closure_exact={}\n",
            scoreboard.best_total_piecewise_payload_exact - summary.closure_total_exact
        ));
        if let Some(v) = scoreboard.frozen_total_piecewise_payload_exact {
            out.push_str(&format!(
                "build_frontier_frozen_total_piecewise_payload_exact={}\n",
                v
            ));
            out.push_str(&format!(
                "surface_freeze_total_piecewise_payload_exact={}\n",
                v
            ));
        }
        if let Some(v) = scoreboard.split_total_piecewise_payload_exact {
            out.push_str(&format!(
                "build_frontier_split_total_piecewise_payload_exact={}\n",
                v
            ));
            out.push_str(&format!(
                "surface_split_freeze_total_piecewise_payload_exact={}\n",
                v
            ));
        }
        if let Some(v) = scoreboard.bridge_total_piecewise_payload_exact {
            out.push_str(&format!(
                "build_frontier_bridge_total_piecewise_payload_exact={}\n",
                v
            ));
            out.push_str(&format!(
                "surface_bridge_freeze_total_piecewise_payload_exact={}\n",
                v
            ));
        }
    }

    let bridge_closure_penalty_exact = bridge_closure_penalty_exact_for_mode(
        &summary.override_path_mode,
        summary.selected_override_window_count,
        bridge_segments.len(),
        summary.override_path_bytes_exact,
        summary.target_window_count,
    );
    let bridge_closure_total_exact = summary
        .selected_total_piecewise_payload_exact
        .saturating_add(bridge_closure_penalty_exact as i64);

    out.push_str(&format!("closure_penalty_exact={}\n", summary.closure_penalty_exact));
    out.push_str(&format!("closure_total_exact={}\n", summary.closure_total_exact));
    out.push_str(&format!(
        "bridge_closure_penalty_exact={}\n",
        bridge_closure_penalty_exact
    ));
    out.push_str(&format!(
        "bridge_closure_total_exact={}\n",
        bridge_closure_total_exact
    ));
    out.push_str(&format!("override_path_mode={}\n", summary.override_path_mode));
    out.push_str(&format!(
        "override_path_bytes_exact={}\n",
        summary.override_path_bytes_exact
    ));
    out.push_str(&format!(
        "selected_override_window_count={}\n",
        summary.selected_override_window_count
    ));
    out.push_str(&format!(
        "bridge_object_kind={}\n",
        effective_bridge_object_kind
    ));
    out.push_str(&format!(
        "bridge_object_count={}\n",
        effective_bridge_object_count
    ));
    out.push_str(&format!(
        "bridge_object_window_count={}\n",
        effective_bridge_object_window_count
    ));
    out.push_str(&format!(
        "bridge_object_path_mode={}\n",
        effective_bridge_object_path_mode
    ));
    out.push_str(&format!(
        "bridge_object_path_bytes_exact={}\n",
        effective_bridge_object_path_bytes_exact
    ));
    out.push_str(&format!("target_window_count={}\n", summary.target_window_count));
    out.push_str(&format!("window_count={}\n", artifact.windows.len()));
    out.push_str(&format!(
        "override_count={}\n",
        summary.selected_override_window_count
    ));
    out.push_str(&format!("bridge_segment_count={}\n", bridge_segments.len()));
    out.push_str(&format!("bridge_window_count={}\n", bridge_window_count));
    out.push_str(&format!(
        "closure_override_count={}\n",
        summary.closure_override_count
    ));
    out.push_str(&format!(
        "closure_override_run_count={}\n",
        summary.closure_override_run_count
    ));
    out.push_str(&format!(
        "closure_max_override_run_length={}\n",
        summary.closure_max_override_run_length
    ));
    out.push_str(&format!(
        "closure_untouched_window_count={}\n",
        summary.closure_untouched_window_count
    ));
    out.push_str(&format!(
        "closure_override_density_ppm={}\n",
        summary.closure_override_density_ppm
    ));
    out.push_str(&format!(
        "closure_untouched_window_pct_ppm={}\n",
        summary.closure_untouched_window_pct_ppm
    ));
    out.push_str(&format!(
        "closure_override_density_pct={:.6}\n",
        ppm_to_pct(summary.closure_override_density_ppm)
    ));
    out.push_str(&format!(
        "closure_untouched_window_pct={:.6}\n",
        ppm_to_pct(summary.closure_untouched_window_pct_ppm)
    ));
    out.push_str(&format!(
        "closure_mode_penalty_exact={}\n",
        summary.closure_mode_penalty_exact
    ));

    out.push_str(&format!(
        "override_run_count={}\n",
        summary.closure_override_run_count
    ));
    out.push_str(&format!(
        "max_override_run_length={}\n",
        summary.closure_max_override_run_length
    ));
    out.push_str(&format!(
        "untouched_window_count={}\n",
        summary.closure_untouched_window_count
    ));
    out.push_str(&format!(
        "override_density_ppm={}\n",
        summary.closure_override_density_ppm
    ));
    out.push_str(&format!(
        "untouched_window_pct_ppm={}\n",
        summary.closure_untouched_window_pct_ppm
    ));
    out.push_str(&format!(
        "override_density_pct={:.6}\n",
        ppm_to_pct(summary.closure_override_density_ppm)
    ));
    out.push_str(&format!(
        "untouched_window_pct={:.6}\n",
        ppm_to_pct(summary.closure_untouched_window_pct_ppm)
    ));

    if let Some(rows) = body_scores {
        if let Some((baseline_row, overlay_row)) = find_anchored_overlay_rows(rows) {
            let accepted = overlay_row
                .overlay_decision_status
                .as_deref()
                .unwrap_or("rejected")
                == "accepted";

            out.push_str("anchored_overlay_attempted=true\n");
            out.push_str(&format!("anchored_overlay_accepted={}\n", accepted));
            out.push_str(&format!(
                "anchored_overlay_comparator={}\n",
                opt_string_ref(overlay_row.overlay_comparator.as_ref())
            ));
            out.push_str(&format!(
                "anchored_overlay_rejection_reason={}\n",
                opt_string_ref(overlay_row.overlay_decision_reason.as_ref())
            ));

            out.push_str(&format!(
                "anchored_overlay_baseline_chunk_bytes={}\n",
                baseline_row.chunk_bytes
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_selected_total_piecewise_payload_exact={}\n",
                baseline_row.selected_total_piecewise_payload_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_closure_total_exact={}\n",
                baseline_row.closure_total_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_selected_override_window_count={}\n",
                baseline_row.selected_override_window_count
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_bridge_segment_count={}\n",
                baseline_row.bridge_segment_count
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_bridge_window_count={}\n",
                baseline_row.bridge_window_count
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_bridge_object_kind={}\n",
                baseline_row.bridge_object_kind
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_bridge_object_count={}\n",
                baseline_row.bridge_object_count
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_bridge_object_window_count={}\n",
                baseline_row.bridge_object_window_count
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_bridge_object_path_mode={}\n",
                baseline_row.bridge_object_path_mode
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_bridge_object_path_bytes_exact={}\n",
                baseline_row.bridge_object_path_bytes_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_override_run_count={}\n",
                baseline_row.override_run_count
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_max_override_run_length={}\n",
                baseline_row.max_override_run_length
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_override_path_bytes_exact={}\n",
                baseline_row.override_path_bytes_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_best_surface={}\n",
                baseline_row.best_surface
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_best_total_piecewise_payload_exact={}\n",
                baseline_row.best_total_piecewise_payload_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_best_delta_vs_piecewise_exact={}\n",
                baseline_row.best_delta_vs_piecewise_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_surface_beats_piecewise={}\n",
                baseline_row.surface_beats_piecewise
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_closure_penalty_exact={}\n",
                baseline_row.closure_penalty_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_bridge_closure_penalty_exact={}\n",
                baseline_row.bridge_closure_penalty_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_bridge_closure_total_exact={}\n",
                baseline_row.bridge_closure_total_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_mode_penalty_exact={}\n",
                baseline_row.mode_penalty_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_untouched_window_count={}\n",
                baseline_row.untouched_window_count
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_override_density_ppm={}\n",
                baseline_row.override_density_ppm
            ));
            out.push_str(&format!(
                "anchored_overlay_baseline_untouched_window_pct_ppm={}\n",
                baseline_row.untouched_window_pct_ppm
            ));

            out.push_str(&format!(
                "anchored_overlay_overlay_chunk_bytes={}\n",
                overlay_row.chunk_bytes
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_selected_total_piecewise_payload_exact={}\n",
                overlay_row.selected_total_piecewise_payload_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_closure_total_exact={}\n",
                overlay_row.closure_total_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_selected_override_window_count={}\n",
                overlay_row.selected_override_window_count
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_bridge_segment_count={}\n",
                overlay_row.bridge_segment_count
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_bridge_window_count={}\n",
                overlay_row.bridge_window_count
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_bridge_object_kind={}\n",
                overlay_row.bridge_object_kind
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_bridge_object_count={}\n",
                overlay_row.bridge_object_count
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_bridge_object_window_count={}\n",
                overlay_row.bridge_object_window_count
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_bridge_object_path_mode={}\n",
                overlay_row.bridge_object_path_mode
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_bridge_object_path_bytes_exact={}\n",
                overlay_row.bridge_object_path_bytes_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_override_run_count={}\n",
                overlay_row.override_run_count
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_max_override_run_length={}\n",
                overlay_row.max_override_run_length
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_override_path_bytes_exact={}\n",
                overlay_row.override_path_bytes_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_best_surface={}\n",
                overlay_row.best_surface
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_best_total_piecewise_payload_exact={}\n",
                overlay_row.best_total_piecewise_payload_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_best_delta_vs_piecewise_exact={}\n",
                overlay_row.best_delta_vs_piecewise_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_surface_beats_piecewise={}\n",
                overlay_row.surface_beats_piecewise
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_closure_penalty_exact={}\n",
                overlay_row.closure_penalty_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_bridge_closure_penalty_exact={}\n",
                overlay_row.bridge_closure_penalty_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_bridge_closure_total_exact={}\n",
                overlay_row.bridge_closure_total_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_mode_penalty_exact={}\n",
                overlay_row.mode_penalty_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_untouched_window_count={}\n",
                overlay_row.untouched_window_count
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_override_density_ppm={}\n",
                overlay_row.override_density_ppm
            ));
            out.push_str(&format!(
                "anchored_overlay_overlay_untouched_window_pct_ppm={}\n",
                overlay_row.untouched_window_pct_ppm
            ));

            out.push_str(&format!(
                "anchored_overlay_selected_total_delta_exact={}\n",
                overlay_row.selected_total_piecewise_payload_exact
                    - baseline_row.selected_total_piecewise_payload_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_closure_total_delta_exact={}\n",
                overlay_row.closure_total_exact - baseline_row.closure_total_exact
            ));
            out.push_str(&format!(
                "anchored_overlay_bridge_closure_total_delta_exact={}\n",
                overlay_row.bridge_closure_total_exact - baseline_row.bridge_closure_total_exact
            ));
        }
    }

    if artifact.files.len() == 1 {
        if let Some(diag) =
            derive_frontier_diagnostics_for_input(artifact, &artifact.files[0].input)
        {
            let file = &artifact.files[0];
            let current_ordinals = selected_ordinals_for_input(artifact, &file.input);
            let raw_current_kind = classify_current_candidate(&current_ordinals, &diag);
            let raw_current_reason = explain_current_candidate(
                artifact,
                &current_ordinals,
                &diag,
                file.closure_total_exact,
                file.selected_total_piecewise_payload_exact,
            );
            let reported_current_kind =
                effective_frontier_current_winner_kind(artifact, raw_current_kind);
            let reported_current_reason = effective_frontier_current_winner_reason(
                artifact,
                raw_current_kind,
                &raw_current_reason,
            );

            out.push_str(&format!("frontier_search_mode={}\n", diag.search_mode));
            out.push_str(&format!("frontier_candidate_count={}\n", diag.candidate_count));
            out.push_str(&format!(
                "frontier_raw_current_winner_kind={}\n",
                raw_current_kind
            ));
            out.push_str(&format!(
                "frontier_raw_current_winner_reason={}\n",
                raw_current_reason
            ));
            out.push_str(&format!(
                "frontier_current_winner_kind={}\n",
                reported_current_kind
            ));
            out.push_str(&format!(
                "frontier_current_winner_reason={}\n",
                reported_current_reason
            ));
            out.push_str(&format!(
                "frontier_best_empty_codec_net_total_delta_exact={}\n",
                diag.best_empty.codec_net_total_delta_exact
            ));
            out.push_str(&format!(
                "frontier_best_empty_closure_net_total_delta_exact={}\n",
                diag.best_empty.closure_net_total_delta_exact
            ));
            out.push_str(&format!(
                "frontier_best_empty_bridge_net_total_delta_exact={}\n",
                diag.best_empty.bridge_first_net_total_delta_exact
            ));
            out.push_str(&format!(
                "frontier_best_empty_bridge_first_penalty_exact={}\n",
                diag.best_empty.bridge_first_penalty_exact
            ));
            append_frontier_candidate_lines(
                &mut out,
                "frontier_best_non_empty_selected",
                diag.best_non_empty_selected.as_ref(),
                &diag.best_empty,
            );
            append_frontier_candidate_lines(
                &mut out,
                "frontier_best_non_empty_closure",
                diag.best_non_empty_closure.as_ref(),
                &diag.best_empty,
            );
            append_frontier_candidate_lines(
                &mut out,
                "frontier_best_non_empty_bridge",
                diag.best_non_empty_bridge.as_ref(),
                &diag.best_empty,
            );
        }
    }

    if let Some(body_scores) = body_scores {
        out.push_str("\n--- body-scoreboard ---\n");
        for row in body_scores {
            out.push_str(&format!(
                "role={} chunk_bytes={} selected_total_piecewise_payload_exact={} effective_total_piecewise_payload_exact={} best_surface={} best_total_piecewise_payload_exact={} best_delta_vs_piecewise_exact={} surface_beats_piecewise={} frozen_total_piecewise_payload_exact={} split_total_piecewise_payload_exact={} bridge_total_piecewise_payload_exact={} closure_total_exact={} closure_penalty_exact={} bridge_closure_total_exact={} bridge_closure_penalty_exact={} mode_penalty_exact={} selected_target_window_payload_exact={} selected_override_window_count={} bridge_segment_count={} bridge_window_count={} bridge_object_kind={} bridge_object_count={} bridge_object_window_count={} bridge_object_path_mode={} bridge_object_path_bytes_exact={} override_run_count={} max_override_run_length={} untouched_window_count={} override_density_ppm={} untouched_window_pct_ppm={} override_density_pct={:.6} untouched_window_pct={:.6} override_path_bytes_exact={} projected_default_total_piecewise_payload_exact={} target_window_count={} overlay_decision_status={} overlay_decision_reason={} overlay_comparator={} overlay_pair_chunk_bytes={}\n",
                row.role.as_str(),
                row.chunk_bytes,
                row.selected_total_piecewise_payload_exact,
                row.effective_total_piecewise_payload_exact(),
                row.best_surface,
                row.best_total_piecewise_payload_exact,
                row.best_delta_vs_piecewise_exact,
                row.surface_beats_piecewise,
                opt_i64(row.frozen_total_piecewise_payload_exact),
                opt_i64(row.split_total_piecewise_payload_exact),
                opt_i64(row.bridge_total_piecewise_payload_exact),
                row.closure_total_exact,
                row.closure_penalty_exact,
                row.bridge_closure_total_exact,
                row.bridge_closure_penalty_exact,
                row.mode_penalty_exact,
                row.selected_target_window_payload_exact,
                row.selected_override_window_count,
                row.bridge_segment_count,
                row.bridge_window_count,
                row.bridge_object_kind,
                row.bridge_object_count,
                row.bridge_object_window_count,
                row.bridge_object_path_mode,
                row.bridge_object_path_bytes_exact,
                row.override_run_count,
                row.max_override_run_length,
                row.untouched_window_count,
                row.override_density_ppm,
                row.untouched_window_pct_ppm,
                ppm_to_pct(row.override_density_ppm),
                ppm_to_pct(row.untouched_window_pct_ppm),
                row.override_path_bytes_exact,
                row.projected_default_total_piecewise_payload_exact,
                row.target_window_count,
                opt_string_ref(row.overlay_decision_status.as_ref()),
                opt_string_ref(row.overlay_decision_reason.as_ref()),
                opt_string_ref(row.overlay_comparator.as_ref()),
                opt_usize(row.overlay_pair_chunk_bytes),
            ));
        }
    }

    out.push_str("\n--- files ---\n");
    for file in &artifact.files {
        let file_bridge_segment_count = bridge_segments
            .iter()
            .filter(|row| row.input == file.input)
            .count();
        let file_bridge_window_count = bridge_segments
            .iter()
            .filter(|row| row.input == file.input)
            .map(|row| row.window_count)
            .sum::<usize>();
        let file_bridge_closure_penalty_exact = bridge_closure_penalty_exact_for_mode(
            &file.override_path_mode,
            file.selected_override_window_count,
            file_bridge_segment_count,
            file.override_path_bytes_exact,
            file.target_window_count,
        );
        let file_bridge_closure_total_exact = file
            .selected_total_piecewise_payload_exact
            .saturating_add(file_bridge_closure_penalty_exact as i64);
        let (
            file_bridge_object_kind,
            file_bridge_object_count,
            file_bridge_object_window_count,
            file_bridge_object_path_mode,
            file_bridge_object_path_bytes_exact,
        ) = bridge_object_fields(
            &file.override_path_mode,
            &file.bridge_object_kind,
            file.bridge_object_count,
            file.bridge_object_window_count,
            &file.bridge_object_path_mode,
            file.bridge_object_path_bytes_exact,
            file_bridge_segment_count,
            file_bridge_window_count,
            file.override_path_bytes_exact,
        );

        out.push_str(&format!(
            "input={} searched_total_piecewise_payload_exact={} projected_default_total_piecewise_payload_exact={} projected_unpriced_best_mix_total_piecewise_payload_exact={} selected_total_piecewise_payload_exact={} closure_total_exact={} bridge_closure_total_exact={} target_window_count={} override_path_mode={} override_path_bytes_exact={} selected_override_window_count={} bridge_segment_count={} bridge_window_count={} bridge_object_kind={} bridge_object_count={} bridge_object_window_count={} bridge_object_path_mode={} bridge_object_path_bytes_exact={} closure_override_count={} closure_override_run_count={} closure_max_override_run_length={} closure_untouched_window_count={} closure_override_density_ppm={} closure_untouched_window_pct_ppm={} closure_override_density_pct={:.6} closure_untouched_window_pct={:.6} closure_mode_penalty_exact={} closure_penalty_exact={} bridge_closure_penalty_exact={}\n",
            file.input,
            file.searched_total_piecewise_payload_exact,
            file.projected_default_total_piecewise_payload_exact,
            file.projected_unpriced_best_mix_total_piecewise_payload_exact,
            file.selected_total_piecewise_payload_exact,
            file.closure_total_exact,
            file_bridge_closure_total_exact,
            file.target_window_count,
            file.override_path_mode,
            file.override_path_bytes_exact,
            file.selected_override_window_count,
            file_bridge_segment_count,
            file_bridge_window_count,
            file_bridge_object_kind,
            file_bridge_object_count,
            file_bridge_object_window_count,
            file_bridge_object_path_mode,
            file_bridge_object_path_bytes_exact,
            file.closure_override_count,
            file.closure_override_run_count,
            file.closure_max_override_run_length,
            file.closure_untouched_window_count,
            file.closure_override_density_ppm,
            file.closure_untouched_window_pct_ppm,
            ppm_to_pct(file.closure_override_density_ppm),
            ppm_to_pct(file.closure_untouched_window_pct_ppm),
            file.closure_mode_penalty_exact,
            file.closure_penalty_exact,
            file_bridge_closure_penalty_exact,
        ));
    }

    out.push_str("\n--- file-frontier ---\n");
    for file in &artifact.files {
        if let Some(diag) = derive_frontier_diagnostics_for_input(artifact, &file.input) {
            let current_ordinals = selected_ordinals_for_input(artifact, &file.input);
            let current_kind = classify_current_candidate(&current_ordinals, &diag);
            let current_reason = explain_current_candidate(
                artifact,
                &current_ordinals,
                &diag,
                file.closure_total_exact,
                file.selected_total_piecewise_payload_exact,
            );

            out.push_str(&format!(
                "input={} frontier_search_mode={} frontier_candidate_count={} frontier_current_winner_kind={} frontier_current_winner_reason={} frontier_current_ordinals={} frontier_best_empty_codec_net_total_delta_exact={} frontier_best_empty_closure_net_total_delta_exact={} frontier_best_empty_bridge_net_total_delta_exact={} frontier_best_empty_bridge_first_penalty_exact={}\n",
                file.input,
                diag.search_mode,
                diag.candidate_count,
                current_kind,
                current_reason,
                ordinals_to_string(&current_ordinals),
                diag.best_empty.codec_net_total_delta_exact,
                diag.best_empty.closure_net_total_delta_exact,
                diag.best_empty.bridge_first_net_total_delta_exact,
                diag.best_empty.bridge_first_penalty_exact,
            ));
            append_frontier_candidate_lines(
                &mut out,
                &format!("file_frontier_selected_{}", sanitize_key(&file.input)),
                diag.best_non_empty_selected.as_ref(),
                &diag.best_empty,
            );
            append_frontier_candidate_lines(
                &mut out,
                &format!("file_frontier_closure_{}", sanitize_key(&file.input)),
                diag.best_non_empty_closure.as_ref(),
                &diag.best_empty,
            );
            append_frontier_candidate_lines(
                &mut out,
                &format!("file_frontier_bridge_{}", sanitize_key(&file.input)),
                diag.best_non_empty_bridge.as_ref(),
                &diag.best_empty,
            );
        }
    }

    out.push_str("\n--- bridge-segments ---\n");
    for row in bridge_segments {
        out.push_str(&format!(
            "input={} segment_idx={} start_window_idx={} end_window_idx={} start_target_ordinal={} end_target_ordinal={} window_count={} default_payload_exact={} best_payload_exact={} gain_exact={}\n",
            row.input,
            row.segment_idx,
            row.start_window_idx,
            row.end_window_idx,
            row.start_target_ordinal,
            row.end_target_ordinal,
            row.window_count,
            row.default_payload_exact,
            row.best_payload_exact,
            row.gain_exact,
        ));
    }

    out.push_str("\n--- selected-overrides ---\n");
    for row in &artifact.overrides {
        out.push_str(&format!(
            "input={} window_idx={} target_ordinal={} best_chunk_bytes={} default_payload_exact={} best_payload_exact={} gain_exact={}\n",
            row.input,
            row.window_idx,
            row.target_ordinal,
            row.best_chunk_bytes,
            row.default_payload_exact,
            row.best_payload_exact,
            row.gain_exact,
        ));
    }

    out
}

pub(crate) fn render_replay_report(
    artifact_path: &str,
    artifact: &LawProgramArtifact,
    rows: &[ReplayEvalRow],
    file_summaries: &[ReplayFileSummary],
    replay_selected_total_piecewise_payload_exact: i64,
    drift_exact: i64,
    collapse_90_failures: usize,
    newline_extinct_failures: usize,
    scoreboard: Option<&SurfaceScoreboard>,
) -> String {
    let effective_surface = scoreboard
        .map(|row| row.best_surface.as_str())
        .unwrap_or("artifact");
    let effective_total_piecewise_payload_exact = scoreboard
        .map(|row| row.effective_total_piecewise_payload_exact())
        .unwrap_or(artifact.summary.selected_total_piecewise_payload_exact);

    let mut out = String::new();
    out.push_str(&format!("artifact_path={}\n", artifact_path));
    out.push_str(&format!(
        "target_global_law_id={}\n",
        artifact.summary.target_global_law_id
    ));
    out.push_str(&format!(
        "artifact_selected_total_piecewise_payload_exact={}\n",
        artifact.summary.selected_total_piecewise_payload_exact
    ));
    out.push_str("artifact_selected_total_semantics=canonical-fixed-replay\n");
    out.push_str(&format!(
        "artifact_selection_kind={}\n",
        artifact.summary.artifact_selection_kind
    ));
    out.push_str(&format!(
        "artifact_selection_reason={}\n",
        artifact.summary.artifact_selection_reason
    ));
    out.push_str(&format!(
        "artifact_selection_used_bridge_comparator={}\n",
        artifact.summary.artifact_selection_used_bridge_comparator
    ));
    out.push_str(&format!(
        "artifact_selection_bridge_tie_codec_improved={}\n",
        artifact.summary.artifact_selection_bridge_tie_codec_improved
    ));
    out.push_str(&format!(
        "artifact_selection_baseline_chunk_bytes={}\n",
        artifact.summary.artifact_selection_baseline_chunk_bytes
    ));
    out.push_str(&format!(
        "artifact_selection_overlay_chunk_bytes={}\n",
        opt_usize(artifact.summary.artifact_selection_overlay_chunk_bytes)
    ));
    out.push_str(&format!(
        "effective_selected_surface={}\n",
        effective_surface
    ));
    out.push_str(&format!(
        "effective_selected_total_piecewise_payload_exact={}\n",
        effective_total_piecewise_payload_exact
    ));
    out.push_str(&format!(
        "artifact_closure_total_exact={}\n",
        artifact.summary.closure_total_exact
    ));
    out.push_str(&format!(
        "artifact_closure_penalty_exact={}\n",
        artifact.summary.closure_penalty_exact
    ));
    out.push_str(&format!(
        "artifact_closure_override_count={}\n",
        artifact.summary.closure_override_count
    ));
    out.push_str(&format!(
        "artifact_closure_override_run_count={}\n",
        artifact.summary.closure_override_run_count
    ));
    out.push_str(&format!(
        "artifact_closure_max_override_run_length={}\n",
        artifact.summary.closure_max_override_run_length
    ));
    out.push_str(&format!(
        "artifact_closure_untouched_window_count={}\n",
        artifact.summary.closure_untouched_window_count
    ));
    out.push_str(&format!(
        "artifact_closure_override_density_ppm={}\n",
        artifact.summary.closure_override_density_ppm
    ));
    out.push_str(&format!(
        "artifact_closure_untouched_window_pct_ppm={}\n",
        artifact.summary.closure_untouched_window_pct_ppm
    ));
    out.push_str(&format!(
        "artifact_override_path_mode={}\n",
        artifact.summary.override_path_mode
    ));
    out.push_str(&format!(
        "artifact_override_path_bytes_exact={}\n",
        artifact.summary.override_path_bytes_exact
    ));
    out.push_str(&format!(
        "replay_selected_total_piecewise_payload_exact={}\n",
        replay_selected_total_piecewise_payload_exact
    ));
    out.push_str(&format!("drift_exact={}\n", drift_exact));
    out.push_str(&format!("collapse_90_failures={}\n", collapse_90_failures));
    out.push_str(&format!(
        "newline_extinct_failures={}\n",
        newline_extinct_failures
    ));

    if let Some(scoreboard) = scoreboard {
        out.push_str("\n--- scoreboard ---\n");
        out.push_str(&format!(
            "searched_total_piecewise_payload_exact={}\n",
            scoreboard.searched_total_piecewise_payload_exact
        ));
        out.push_str(&format!(
            "artifact_selected_total_piecewise_payload_exact={}\n",
            scoreboard.artifact_selected_total_piecewise_payload_exact
        ));
        out.push_str(&format!(
            "replay_selected_total_piecewise_payload_exact={}\n",
            scoreboard.replay_selected_total_piecewise_payload_exact
        ));
        if let Some(v) = scoreboard.frozen_total_piecewise_payload_exact {
            out.push_str(&format!("frozen_total_piecewise_payload_exact={}\n", v));
        }
        if let Some(v) = scoreboard.split_total_piecewise_payload_exact {
            out.push_str(&format!("split_total_piecewise_payload_exact={}\n", v));
        }
        if let Some(v) = scoreboard.bridge_total_piecewise_payload_exact {
            out.push_str(&format!("bridge_total_piecewise_payload_exact={}\n", v));
        }
        out.push_str(&format!("best_surface={}\n", scoreboard.best_surface));
        out.push_str(&format!(
            "best_total_piecewise_payload_exact={}\n",
            scoreboard.best_total_piecewise_payload_exact
        ));
        out.push_str(&format!(
            "best_delta_vs_artifact_exact={}\n",
            scoreboard.best_delta_vs_artifact_exact
        ));
    }

    out.push_str("\n--- files ---\n");
    for file in file_summaries {
        out.push_str(&format!(
            "input={} searched_total_piecewise_payload_exact={} artifact_selected_total_piecewise_payload_exact={} replay_selected_total_piecewise_payload_exact={} searched_target_window_payload_exact={} artifact_selected_target_window_payload_exact={} replay_target_window_payload_exact={} override_path_bytes_exact={} target_window_count={} drift_exact={} improved_vs_searched_count={} equal_vs_searched_count={} worsened_vs_searched_count={}\n",
            file.input,
            file.searched_total_piecewise_payload_exact,
            file.artifact_selected_total_piecewise_payload_exact,
            file.replay_selected_total_piecewise_payload_exact,
            file.searched_target_window_payload_exact,
            file.artifact_selected_target_window_payload_exact,
            file.replay_target_window_payload_exact,
            file.override_path_bytes_exact,
            file.target_window_count,
            file.drift_exact,
            file.improved_vs_searched_count,
            file.equal_vs_searched_count,
            file.worsened_vs_searched_count,
        ));
    }

    let mut drifts = rows.to_vec();
    drifts.sort_by_key(|row| {
        (
            std::cmp::Reverse(row.delta_vs_artifact_exact.abs()),
            row.input_index,
            row.window_idx,
        )
    });

    out.push_str("\n--- largest-window-drifts ---\n");
    for row in drifts.into_iter().take(12) {
        out.push_str(&format!(
            "input={} window_idx={} target_ordinal={} start={} end={} selected_chunk_bytes={} searched_payload_exact={} artifact_selected_payload_exact={} replay_payload_exact={} delta_vs_artifact_exact={} delta_vs_searched_exact={} field_match_pct={:.6} collapse_90_flag={} newline_extinct_flag={} newline_floor_used={}\n",
            row.input,
            row.window_idx,
            row.target_ordinal,
            row.start,
            row.end,
            row.selected_chunk_bytes,
            row.searched_payload_exact,
            row.artifact_selected_payload_exact,
            row.replay_payload_exact,
            row.delta_vs_artifact_exact,
            row.delta_vs_searched_exact,
            row.field_match_pct,
            row.collapse_90_flag,
            row.newline_extinct_flag,
            row.newline_floor_used,
        ));
    }

    let mut ordered = rows.to_vec();
    ordered.sort_by_key(|row| (row.input_index, row.target_ordinal, row.window_idx));
    out.push_str("\n--- all-window-reconciliation ---\n");
    for row in ordered {
        out.push_str(&format!(
            "input={} window_idx={} target_ordinal={} start={} end={} selected_chunk_bytes={} searched_payload_exact={} artifact_selected_payload_exact={} replay_payload_exact={} delta_vs_artifact_exact={} delta_vs_searched_exact={} field_match_pct={:.6} collapse_90_flag={} newline_extinct_flag={} newline_floor_used={}\n",
            row.input,
            row.window_idx,
            row.target_ordinal,
            row.start,
            row.end,
            row.selected_chunk_bytes,
            row.searched_payload_exact,
            row.artifact_selected_payload_exact,
            row.replay_payload_exact,
            row.delta_vs_artifact_exact,
            row.delta_vs_searched_exact,
            row.field_match_pct,
            row.collapse_90_flag,
            row.newline_extinct_flag,
            row.newline_floor_used,
        ));
    }

    out
}

fn derive_frontier_diagnostics_for_input(
    artifact: &LawProgramArtifact,
    input: &str,
) -> Option<OverrideFrontierDiagnostics> {
    let objective = BodySelectObjective::parse(&artifact.config.body_select_objective).ok()?;
    if objective == BodySelectObjective::SelectedTarget {
        return None;
    }

    let candidates = artifact
        .windows
        .iter()
        .filter(|row| row.input == input)
        .filter_map(|row| {
            let gain_exact = row.default_payload_exact.saturating_sub(row.best_payload_exact);
            if gain_exact >= artifact.config.min_override_gain_exact
                || (artifact.config.closure_bridge_first
                    && objective == BodySelectObjective::ClosureTotal
                    && gain_exact == 0)
            {
                Some(OverrideCandidateRef {
                    window_idx: row.window_idx,
                    target_ordinal: row.target_ordinal,
                    gain_exact,
                })
            } else {
                None
            }
        })
        .collect::<Vec<_>>();

    let target_window_count = artifact.windows.iter().filter(|row| row.input == input).count();

    Some(analyze_override_frontier(
        &candidates,
        artifact.config.exact_subset_limit,
        target_window_count,
        artifact.config.closure_bridge_first && objective == BodySelectObjective::ClosureTotal,
    ))
}

fn selected_ordinals_for_input(artifact: &LawProgramArtifact, input: &str) -> Vec<usize> {
    let mut ordinals = artifact
        .overrides
        .iter()
        .filter(|row| row.input == input)
        .map(|row| row.target_ordinal)
        .collect::<Vec<_>>();

    for segment in artifact.bridge_segments.iter().filter(|row| row.input == input) {
        for ordinal in segment.start_target_ordinal..=segment.end_target_ordinal {
            ordinals.push(ordinal);
        }
    }

    ordinals.sort_unstable();
    ordinals.dedup();
    ordinals
}

fn classify_current_candidate(
    current_ordinals: &[usize],
    diag: &OverrideFrontierDiagnostics,
) -> &'static str {
    if current_ordinals.is_empty() {
        return "none";
    }

    if diag
        .best_non_empty_selected
        .as_ref()
        .map(|row| row.ordinals.as_slice() == current_ordinals)
        .unwrap_or(false)
    {
        return "selected-non-empty";
    }

    if diag
        .best_non_empty_closure
        .as_ref()
        .map(|row| row.ordinals.as_slice() == current_ordinals)
        .unwrap_or(false)
    {
        return "closure-non-empty";
    }

    if diag
        .best_non_empty_bridge
        .as_ref()
        .map(|row| row.ordinals.as_slice() == current_ordinals)
        .unwrap_or(false)
    {
        return "bridge-non-empty";
    }

    "other-non-empty"
}

fn explain_current_candidate(
    artifact: &LawProgramArtifact,
    current_ordinals: &[usize],
    diag: &OverrideFrontierDiagnostics,
    current_closure_total_exact: i64,
    current_selected_total_piecewise_payload_exact: i64,
) -> String {
    let objective = artifact.config.body_select_objective.as_str();
    let current_kind = classify_current_candidate(current_ordinals, diag);

    match objective {
        "selected-total" => match current_kind {
            "none" => format!(
                "artifact chose none; best_selected_non_empty_codec_gap_vs_empty_exact={} ordinals={}",
                codec_gap_vs_empty(diag.best_non_empty_selected.as_ref(), &diag.best_empty),
                diag.best_non_empty_selected
                    .as_ref()
                    .map(|row| ordinals_to_string(&row.ordinals))
                    .unwrap_or_else(|| "none".to_string()),
            ),
            "selected-non-empty" => {
                "artifact matches best selected-total non-empty frontier".to_string()
            }
            _ => format!(
                "artifact chose {} under selected-total objective; current_selected_total_piecewise_payload_exact={}",
                current_kind, current_selected_total_piecewise_payload_exact
            ),
        },
        "closure-total" | "default-total" => match current_kind {
            "none" => format!(
                "artifact chose none; best_closure_non_empty_closure_gap_vs_empty_exact={} ordinals={} best_bridge_non_empty_bridge_gap_vs_empty_exact={} ordinals={}",
                closure_gap_vs_empty(diag.best_non_empty_closure.as_ref(), &diag.best_empty),
                diag.best_non_empty_closure
                    .as_ref()
                    .map(|row| ordinals_to_string(&row.ordinals))
                    .unwrap_or_else(|| "none".to_string()),
                bridge_gap_vs_empty(diag.best_non_empty_bridge.as_ref(), &diag.best_empty),
                diag.best_non_empty_bridge
                    .as_ref()
                    .map(|row| ordinals_to_string(&row.ordinals))
                    .unwrap_or_else(|| "none".to_string()),
            ),
            "closure-non-empty" => {
                "artifact matches best classic closure non-empty frontier".to_string()
            }
            "bridge-non-empty" => {
                "artifact matches best bridge-first non-empty frontier".to_string()
            }
            _ => format!(
                "artifact chose {} under closure objective; current_closure_total_exact={}",
                current_kind, current_closure_total_exact
            ),
        },
        other => format!("unsupported frontier explanation objective={}", other),
    }
}

fn effective_frontier_current_winner_kind(
    artifact: &LawProgramArtifact,
    raw_current_kind: &str,
) -> String {
    if artifact.summary.artifact_selection_kind == "anchored-bridge-overlay" {
        return "anchored-bridge-overlay".to_string();
    }
    raw_current_kind.to_string()
}

fn effective_frontier_current_winner_reason(
    artifact: &LawProgramArtifact,
    raw_current_kind: &str,
    raw_current_reason: &str,
) -> String {
    if artifact.summary.artifact_selection_kind == "anchored-bridge-overlay" {
        return format!(
            "artifact selected via anchored bridge overlay: {}; raw_frontier_kind={}; raw_frontier_reason={}",
            artifact.summary.artifact_selection_reason,
            raw_current_kind,
            raw_current_reason
        );
    }
    raw_current_reason.to_string()
}

fn append_frontier_candidate_lines(
    out: &mut String,
    prefix: &str,
    candidate: Option<&OverrideFrontierCandidate>,
    best_empty: &OverrideFrontierDiagnosticsCandidateAlias,
) {
    out.push_str(&format!("{}_present={}\n", prefix, candidate.is_some()));
    out.push_str(&format!(
        "{}_ordinals={}\n",
        prefix,
        candidate
            .map(|row| ordinals_to_string(&row.ordinals))
            .unwrap_or_else(|| "none".to_string())
    ));
    out.push_str(&format!(
        "{}_mode={}\n",
        prefix,
        candidate
            .map(frontier_candidate_mode_string)
            .unwrap_or_else(|| "none".to_string())
    ));
    out.push_str(&format!(
        "{}_path_bytes_exact={}\n",
        prefix,
        candidate.map(|row| row.path_bytes_exact).unwrap_or(0)
    ));
    out.push_str(&format!(
        "{}_selected_count={}\n",
        prefix,
        candidate.map(|row| row.selected_count).unwrap_or(0)
    ));
    out.push_str(&format!(
        "{}_run_count={}\n",
        prefix,
        candidate.map(|row| row.run_count).unwrap_or(0)
    ));
    out.push_str(&format!(
        "{}_bridge_segment_count={}\n",
        prefix,
        candidate.map(|row| row.bridge_segment_count).unwrap_or(0)
    ));
    out.push_str(&format!(
        "{}_bridge_window_count={}\n",
        prefix,
        candidate.map(|row| row.bridge_window_count).unwrap_or(0)
    ));
    out.push_str(&format!(
        "{}_max_run_length={}\n",
        prefix,
        candidate.map(|row| row.max_run_length).unwrap_or(0)
    ));
    out.push_str(&format!(
        "{}_codec_net_total_delta_exact={}\n",
        prefix,
        candidate
            .map(|row| row.codec_net_total_delta_exact)
            .unwrap_or(best_empty.codec_net_total_delta_exact)
    ));
    out.push_str(&format!(
        "{}_closure_net_total_delta_exact={}\n",
        prefix,
        candidate
            .map(|row| row.closure_net_total_delta_exact)
            .unwrap_or(best_empty.closure_net_total_delta_exact)
    ));
    out.push_str(&format!(
        "{}_bridge_first_net_total_delta_exact={}\n",
        prefix,
        candidate
            .map(|row| row.bridge_first_net_total_delta_exact)
            .unwrap_or(best_empty.bridge_first_net_total_delta_exact)
    ));
    out.push_str(&format!(
        "{}_bridge_first_penalty_exact={}\n",
        prefix,
        candidate
            .map(|row| row.bridge_first_penalty_exact)
            .unwrap_or(best_empty.bridge_first_penalty_exact)
    ));
    out.push_str(&format!(
        "{}_codec_gap_vs_empty_exact={}\n",
        prefix,
        candidate
            .map(|row| row.codec_net_total_delta_exact - best_empty.codec_net_total_delta_exact)
            .unwrap_or(0)
    ));
    out.push_str(&format!(
        "{}_closure_gap_vs_empty_exact={}\n",
        prefix,
        candidate
            .map(|row| row.closure_net_total_delta_exact - best_empty.closure_net_total_delta_exact)
            .unwrap_or(0)
    ));
    out.push_str(&format!(
        "{}_bridge_gap_vs_empty_exact={}\n",
        prefix,
        candidate
            .map(|row| {
                row.bridge_first_net_total_delta_exact
                    - best_empty.bridge_first_net_total_delta_exact
            })
            .unwrap_or(0)
    ));
}

fn frontier_candidate_mode_string(candidate: &OverrideFrontierCandidate) -> String {
    if candidate.ordinals.is_empty() {
        "none".to_string()
    } else {
        choose_best_override_path_plan(&candidate.ordinals, true)
            .mode
            .as_str()
            .to_string()
    }
}

fn derive_bridge_segments_from_overrides(
    overrides: &[super::types::ProgramOverride],
) -> Vec<ProgramBridgeSegment> {
    let mut grouped =
        std::collections::BTreeMap::<(usize, String), Vec<&super::types::ProgramOverride>>::new();
    for row in overrides {
        grouped
            .entry((row.input_index, row.input.clone()))
            .or_default()
            .push(row);
    }

    let mut out = Vec::<ProgramBridgeSegment>::new();
    for ((input_index, input), mut rows) in grouped {
        rows.sort_by_key(|row| (row.target_ordinal, row.window_idx));
        let runs = ordinal_runs_for_rows(&rows);
        let mut cursor = 0usize;

        for (segment_idx, (_start, run_len)) in runs.into_iter().enumerate() {
            let chunk = &rows[cursor..cursor + run_len];
            let first = chunk.first().expect("bridge segment should have first row");
            let last = chunk.last().expect("bridge segment should have last row");
            let default_payload_exact = chunk
                .iter()
                .map(|row| row.default_payload_exact)
                .sum::<usize>();
            let best_payload_exact = chunk.iter().map(|row| row.best_payload_exact).sum::<usize>();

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

fn ordinal_runs_for_rows(rows: &[&super::types::ProgramOverride]) -> Vec<(usize, usize)> {
    let ordinals = rows.iter().map(|row| row.target_ordinal).collect::<Vec<_>>();
    if ordinals.is_empty() {
        return Vec::new();
    }

    let mut out = Vec::new();
    let mut start = ordinals[0];
    let mut len = 1usize;
    let mut prev = ordinals[0];

    for &ordinal in &ordinals[1..] {
        if ordinal == prev + 1 {
            len += 1;
        } else {
            out.push((start, len));
            start = ordinal;
            len = 1;
        }
        prev = ordinal;
    }

    out.push((start, len));
    out
}

fn codec_gap_vs_empty(
    candidate: Option<&OverrideFrontierCandidate>,
    best_empty: &OverrideFrontierDiagnosticsCandidateAlias,
) -> i64 {
    candidate
        .map(|row| row.codec_net_total_delta_exact - best_empty.codec_net_total_delta_exact)
        .unwrap_or(0)
}

fn closure_gap_vs_empty(
    candidate: Option<&OverrideFrontierCandidate>,
    best_empty: &OverrideFrontierDiagnosticsCandidateAlias,
) -> i64 {
    candidate
        .map(|row| row.closure_net_total_delta_exact - best_empty.closure_net_total_delta_exact)
        .unwrap_or(0)
}

fn bridge_gap_vs_empty(
    candidate: Option<&OverrideFrontierCandidate>,
    best_empty: &OverrideFrontierDiagnosticsCandidateAlias,
) -> i64 {
    candidate
        .map(|row| {
            row.bridge_first_net_total_delta_exact - best_empty.bridge_first_net_total_delta_exact
        })
        .unwrap_or(0)
}

type OverrideFrontierDiagnosticsCandidateAlias = OverrideFrontierCandidate;

fn find_anchored_overlay_rows(
    rows: &[BodyCandidateScore],
) -> Option<(&BodyCandidateScore, &BodyCandidateScore)> {
    let baseline = rows
        .iter()
        .rev()
        .find(|row| row.role == BodyCandidateRole::AnchoredOverlayBaseline)?;
    let overlay = rows
        .iter()
        .rev()
        .find(|row| row.role == BodyCandidateRole::AnchoredOverlayCandidate)?;
    Some((baseline, overlay))
}

fn ordinals_to_string(ordinals: &[usize]) -> String {
    if ordinals.is_empty() {
        return "none".to_string();
    }
    ordinals
        .iter()
        .map(|v| v.to_string())
        .collect::<Vec<_>>()
        .join(",")
}

fn sanitize_key(raw: &str) -> String {
    raw.chars()
        .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '_' })
        .collect()
}

fn ppm_to_pct(ppm: u32) -> f64 {
    ppm as f64 / 10_000.0
}

fn opt_i64(value: Option<i64>) -> String {
    value.map(|v| v.to_string()).unwrap_or_else(|| "na".to_string())
}

fn opt_usize(value: Option<usize>) -> String {
    value
        .map(|v| v.to_string())
        .unwrap_or_else(|| "na".to_string())
}

fn opt_string_ref(value: Option<&String>) -> String {
    value.cloned().unwrap_or_else(|| "na".to_string())
}

