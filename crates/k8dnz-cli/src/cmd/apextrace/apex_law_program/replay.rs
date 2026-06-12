use anyhow::{anyhow, bail, Context, Result};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::thread;
use tempfile::tempdir;

use super::parse::parse_best_line;
use super::plan::bridge_object_kind_from_shape;
use super::types::{
    BridgeObjectKind, FrozenEvalRow, LawProgramArtifact, ProductionDecodePlan,
    ProductionReplayArtifact, ProgramBridgeSegment, ProgramOverride, ReplayEvalRow,
    ReplayFileSummary,
};

pub(crate) fn replay_artifact(
    cli_exe: &Path,
    artifact: &LawProgramArtifact,
) -> Result<(Vec<ReplayEvalRow>, Vec<ReplayFileSummary>)> {
    let total_windows = artifact.windows.len();
    eprintln!(
        "apex-law-program replay: start windows={} inputs={}",
        total_windows,
        artifact.config.inputs.len()
    );

    let temp_dir = tempdir().context("create replay temp dir")?;
    let input_data = artifact
        .config
        .inputs
        .iter()
        .map(|path| fs::read(path).with_context(|| format!("read replay input {}", path)))
        .collect::<Result<Vec<_>>>()?;

    let jobs = resolve_replay_jobs(total_windows);
    eprintln!(
        "apex-law-program replay: jobs={} temp_dir={}",
        jobs,
        temp_dir.path().display()
    );

    let rows = if jobs <= 1 || total_windows <= 1 {
        replay_rows_serial(cli_exe, artifact, temp_dir.path(), &input_data)?
    } else {
        replay_rows_parallel(cli_exe, artifact, temp_dir.path(), input_data, jobs)?
    };

    let file_summaries = build_file_summaries(artifact, &rows)?;
    eprintln!(
        "apex-law-program replay: done windows={} files={}",
        rows.len(),
        file_summaries.len()
    );

    Ok((rows, file_summaries))
}

pub(crate) fn canonicalize_artifact_selected_payloads(
    cli_exe: &Path,
    artifact: &mut LawProgramArtifact,
) -> Result<()> {
    let (rows, file_summaries) = replay_artifact(cli_exe, artifact)?;
    apply_replay_rows_to_artifact(artifact, &rows, &file_summaries)
}

pub(crate) fn validate_production_artifact_for_decoder(
    artifact: &ProductionReplayArtifact,
) -> Result<()> {
    artifact.validate_for_decode()
}

pub(crate) fn validate_production_artifact_for_reconstructive_decoder(
    artifact: &ProductionReplayArtifact,
) -> Result<()> {
    artifact.validate_for_reconstructive_decode()
}

pub(crate) fn build_production_decode_plan(
    artifact: &ProductionReplayArtifact,
) -> Result<ProductionDecodePlan> {
    artifact.decode_plan()
}

pub(crate) fn production_recipe_reference_is_inline(
    artifact: &ProductionReplayArtifact,
) -> bool {
    artifact.config.recipe.starts_with("ARK1S:")
}

pub(crate) fn production_recipe_reference_mode(
    artifact: &ProductionReplayArtifact,
) -> &'static str {
    if production_recipe_reference_is_inline(artifact) {
        "ark1s-inline"
    } else {
        "external-path"
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProductionDecodedInput {
    pub(crate) input_index: usize,
    pub(crate) input: String,
    pub(crate) bytes: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProductionReplayOutcome {
    pub(crate) decode_path: String,
    pub(crate) used_source_slices: bool,
    pub(crate) recipe_reference_mode: &'static str,
    pub(crate) inputs: Vec<ProductionDecodedInput>,
}

impl ProductionReplayOutcome {
    pub(crate) fn total_output_bytes(&self) -> usize {
        self.inputs.iter().map(|row| row.bytes.len()).sum()
    }
}

pub(crate) fn materialize_truth_artifact_inputs(
    artifact: &LawProgramArtifact,
) -> Result<Vec<ProductionDecodedInput>> {
    artifact
        .config
        .inputs
        .iter()
        .enumerate()
        .map(|(input_index, input)| {
            let bytes = fs::read(input)
                .with_context(|| format!("read truth-artifact configured input {}", input))?;
            Ok(ProductionDecodedInput {
                input_index,
                input: input.clone(),
                bytes,
            })
        })
        .collect()
}

pub(crate) fn production_replay_missing_fields(
    artifact: &ProductionReplayArtifact,
) -> Result<Vec<String>> {
    let mut missing = Vec::<String>::new();
    if artifact.window_manifest.is_empty() {
        missing.push("window_manifest".to_string());
    }
    if !production_recipe_reference_is_inline(artifact) {
        missing.push("recipe_reference".to_string());
    }
    if artifact.selected_window_materialization.is_empty()
        && !artifact.has_compact_selected_window_materialization_zstd()
    {
        missing.push("selected_window_materialization".to_string());
    }

    if missing.is_empty() {
        artifact.validate_for_decode()?;
    } else if missing.len() == 1 && missing[0] == "selected_window_materialization" {
        artifact.validate_for_reconstructive_decode()?;
    }

    Ok(missing)
}

pub(crate) fn production_replay_next_step(
    artifact: &ProductionReplayArtifact,
) -> Result<String> {
    let missing = production_replay_missing_fields(artifact)?;
    let has_window_manifest = missing.iter().any(|row| row == "window_manifest");
    let has_recipe_reference = missing.iter().any(|row| row == "recipe_reference");
    let has_materialization = missing
        .iter()
        .any(|row| row == "selected_window_materialization");

    let step = if has_window_manifest {
        if has_recipe_reference && has_materialization {
            "add_window_manifest_inline_recipe_reference_and_selected_window_materialization_to_production_artifact"
        } else if has_recipe_reference {
            "add_window_manifest_and_inline_recipe_reference_to_production_artifact"
        } else if has_materialization {
            "add_window_manifest_and_selected_window_materialization_to_production_artifact"
        } else {
            "add_window_manifest_to_production_artifact"
        }
    } else if has_recipe_reference {
        if has_materialization {
            "inline_recipe_reference_and_add_selected_window_materialization_to_production_artifact"
        } else {
            "inline_recipe_reference_to_make_artifact_standalone"
        }
    } else if has_materialization {
        if artifact.has_compact_selected_window_materialization_zstd() {
            "wire_reconstructive_replay_for_compact_artifact"
        } else {
            "add_selected_window_materialization_to_production_artifact"
        }
    } else {
        "none"
    };
    Ok(step.to_string())
}

fn replay_production_artifact_direct(
    artifact: &ProductionReplayArtifact,
) -> Result<ProductionReplayOutcome> {
    let plan = build_production_decode_plan(artifact)?;
    let inputs = materialize_production_inputs(&plan)?;

    Ok(ProductionReplayOutcome {
        decode_path: "artifact_direct".to_string(),
        used_source_slices: false,
        recipe_reference_mode: production_recipe_reference_mode(artifact),
        inputs,
    })
}

fn replay_production_artifact_compact(
    artifact: &ProductionReplayArtifact,
) -> Result<ProductionReplayOutcome> {
    artifact.validate_for_reconstructive_decode()?;

    let reconstructed_rows = artifact
        .decode_compact_selected_window_materialization_zstd()
        .context("decode compact reconstructive materialization blob")?;
    if reconstructed_rows.is_empty() {
        bail!(
            "production artifact is compact and recipe/manifest standalone-ready, but compact reconstructive materialization blob is missing"
        );
    }

    let mut retained_like = artifact.clone();
    retained_like.selected_window_materialization = reconstructed_rows;
    let plan = build_production_decode_plan(&retained_like)
        .context("build production decode plan from compact reconstructive materialization blob")?;
    let inputs = materialize_production_inputs(&plan)
        .context("materialize decoded bytes from compact reconstructive materialization blob")?;

    Ok(ProductionReplayOutcome {
        decode_path: "artifact_via_compact_materialization_blob".to_string(),
        used_source_slices: false,
        recipe_reference_mode: production_recipe_reference_mode(artifact),
        inputs,
    })
}

pub(crate) fn production_artifact_is_compact_reconstructive_ready(
    artifact: &ProductionReplayArtifact,
) -> Result<bool> {
    let missing = production_replay_missing_fields(artifact)?;
    Ok(
        missing.is_empty()
            && artifact.is_compact_shipping_artifact()
            && artifact.has_compact_selected_window_materialization_zstd(),
    )
}

pub(crate) fn production_replay_is_missing_only_materialization(
    artifact: &ProductionReplayArtifact,
) -> Result<bool> {
    let missing = production_replay_missing_fields(artifact)?;
    Ok(missing.len() == 1 && missing[0] == "selected_window_materialization")
}

pub(crate) fn replay_production_artifact(
    artifact: &ProductionReplayArtifact,
) -> Result<ProductionReplayOutcome> {
    let missing = production_replay_missing_fields(artifact)?;
    if missing.is_empty() {
        if artifact.selected_window_materialization.is_empty()
            && artifact.has_compact_selected_window_materialization_zstd()
        {
            return replay_production_artifact_compact(artifact);
        }
        return replay_production_artifact_direct(artifact);
    }

    if missing.len() == 1 && missing[0] == "selected_window_materialization" {
        return replay_production_artifact_compact(artifact);
    }

    bail!(
        "production artifact missing fields for standalone replay: {}",
        missing.join(",")
    );
}

fn materialize_production_inputs(
    plan: &ProductionDecodePlan,
) -> Result<Vec<ProductionDecodedInput>> {
    let mut out = Vec::<ProductionDecodedInput>::with_capacity(plan.inputs.len());

    for input in &plan.inputs {
        if input.windows.is_empty() {
            out.push(ProductionDecodedInput {
                input_index: input.input_index,
                input: input.input.clone(),
                bytes: Vec::new(),
            });
            continue;
        }

        let mut ordered_windows = input.windows.clone();
        ordered_windows.sort_by_key(|row| (row.start, row.window_idx, row.target_ordinal));

        let first_start = ordered_windows
            .first()
            .map(|row| row.start)
            .expect("ordered_windows should have first row");
        let last_end = ordered_windows
            .last()
            .map(|row| row.end)
            .expect("ordered_windows should have last row");

        if last_end < first_start {
            bail!(
                "production decode plan input_index={} input={} has invalid span: first_start={} last_end={}",
                input.input_index,
                input.input,
                first_start,
                last_end
            );
        }

        let total_span = last_end.saturating_sub(first_start);
        let mut bytes = vec![0u8; total_span];
        let mut covered = vec![false; total_span];

        for window in &ordered_windows {
            if window.end < window.start {
                bail!(
                    "production decode plan input_index={} input={} target_ordinal={} window_idx={} has end < start ({} < {})",
                    input.input_index,
                    input.input,
                    window.target_ordinal,
                    window.window_idx,
                    window.end,
                    window.start
                );
            }

            if window.materialized_bytes.len() != window.span_bytes {
                bail!(
                    "production decode plan input_index={} input={} target_ordinal={} window_idx={} materialized_bytes.len()={} but span_bytes={}",
                    input.input_index,
                    input.input,
                    window.target_ordinal,
                    window.window_idx,
                    window.materialized_bytes.len(),
                    window.span_bytes
                );
            }

            let start = window.start.saturating_sub(first_start);
            let end = window.end.saturating_sub(first_start);

            if end > bytes.len() || start > end {
                bail!(
                    "production decode plan input_index={} input={} target_ordinal={} window_idx={} maps out of output range start={} end={} total_span={}",
                    input.input_index,
                    input.input,
                    window.target_ordinal,
                    window.window_idx,
                    start,
                    end,
                    bytes.len()
                );
            }

            if window.materialized_bytes.len() != end.saturating_sub(start) {
                bail!(
                    "production decode plan input_index={} input={} target_ordinal={} window_idx={} materialized_bytes.len()={} but mapped_span={}",
                    input.input_index,
                    input.input,
                    window.target_ordinal,
                    window.window_idx,
                    window.materialized_bytes.len(),
                    end.saturating_sub(start)
                );
            }

            for (offset, byte) in window.materialized_bytes.iter().copied().enumerate() {
                let idx = start + offset;
                if covered[idx] && bytes[idx] != byte {
                    bail!(
                        "production decode plan input_index={} input={} has conflicting overlap at absolute_offset={} target_ordinal={} window_idx={}",
                        input.input_index,
                        input.input,
                        first_start + idx,
                        window.target_ordinal,
                        window.window_idx
                    );
                }
                bytes[idx] = byte;
                covered[idx] = true;
            }
        }

        if let Some(first_gap) = covered.iter().position(|flag| !*flag) {
            let absolute_start = first_start + first_gap;
            let gap_len = covered[first_gap..]
                .iter()
                .take_while(|flag| !**flag)
                .count();
            let absolute_end = absolute_start + gap_len;
            bail!(
                "production decode plan input_index={} input={} leaves uncovered gap at absolute_start={} absolute_end={} (relative_start={} len={})",
                input.input_index,
                input.input,
                absolute_start,
                absolute_end,
                first_gap,
                gap_len
            );
        }

        out.push(ProductionDecodedInput {
            input_index: input.input_index,
            input: input.input.clone(),
            bytes,
        });
    }

    Ok(out)
}

pub(crate) fn apply_replay_rows_to_artifact(
    artifact: &mut LawProgramArtifact,
    rows: &[ReplayEvalRow],
    file_summaries: &[ReplayFileSummary],
) -> Result<()> {
    let row_map = rows
        .iter()
        .map(|row| ((row.input_index, row.target_ordinal, row.window_idx), row))
        .collect::<BTreeMap<_, _>>();

    for window in &mut artifact.windows {
        let row = row_map
            .get(&(window.input_index, window.target_ordinal, window.window_idx))
            .ok_or_else(|| {
                anyhow!(
                    "missing replay row for input={} input_index={} window_idx={} target_ordinal={}",
                    window.input,
                    window.input_index,
                    window.window_idx,
                    window.target_ordinal
                )
            })?;
        window.selected_payload_exact = row.replay_payload_exact;
        window.selected_gain_exact =
            window.default_payload_exact as i64 - row.replay_payload_exact as i64;
    }

    let mut file_summary_by_input = BTreeMap::<String, &ReplayFileSummary>::new();
    for summary in file_summaries {
        file_summary_by_input.insert(summary.input.clone(), summary);
    }

    for file in &mut artifact.files {
        let summary = file_summary_by_input
            .get(&file.input)
            .copied()
            .ok_or_else(|| anyhow!("missing replay file summary for {}", file.input))?;
        file.selected_total_piecewise_payload_exact =
            summary.replay_selected_total_piecewise_payload_exact;
        file.target_window_count = summary.target_window_count;
        file.closure_total_exact = summary
            .replay_selected_total_piecewise_payload_exact
            .saturating_add(file.closure_penalty_exact as i64);
    }

    let selected_target_window_payload_exact =
        rows.iter().map(|row| row.replay_payload_exact).sum::<usize>();
    let replay_selected_total_piecewise_payload_exact = file_summaries
        .iter()
        .map(|row| row.replay_selected_total_piecewise_payload_exact)
        .sum::<i64>();

    let mut improved_target_window_count = 0usize;
    let mut equal_target_window_count = 0usize;
    let mut worsened_target_window_count = 0usize;

    for row in rows {
        match row.delta_vs_searched_exact.cmp(&0) {
            std::cmp::Ordering::Less => improved_target_window_count += 1,
            std::cmp::Ordering::Equal => equal_target_window_count += 1,
            std::cmp::Ordering::Greater => worsened_target_window_count += 1,
        }
    }

    artifact.summary.selected_target_window_payload_exact = selected_target_window_payload_exact;
    artifact.summary.delta_selected_target_window_payload_exact =
        selected_target_window_payload_exact as i64
            - artifact.summary.searched_target_window_payload_exact as i64;
    artifact.summary.selected_total_piecewise_payload_exact =
        replay_selected_total_piecewise_payload_exact;
    artifact.summary.delta_selected_total_piecewise_payload_exact =
        replay_selected_total_piecewise_payload_exact
            - artifact.summary.searched_total_piecewise_payload_exact;
    artifact.summary.improved_target_window_count = improved_target_window_count;
    artifact.summary.equal_target_window_count = equal_target_window_count;
    artifact.summary.worsened_target_window_count = worsened_target_window_count;
    artifact.summary.closure_total_exact = replay_selected_total_piecewise_payload_exact
        .saturating_add(artifact.summary.closure_penalty_exact as i64);

    artifact.bridge_segments = if artifact.bridge_segments.is_empty() {
        derive_bridge_segments_for_replay(artifact)
    } else {
        refresh_explicit_bridge_segments_from_windows(artifact)?
    };

    refresh_bridge_object_metadata(artifact);

    Ok(())
}

fn refresh_explicit_bridge_segments_from_windows(
    artifact: &LawProgramArtifact,
) -> Result<Vec<ProgramBridgeSegment>> {
    let mut out = Vec::<ProgramBridgeSegment>::with_capacity(artifact.bridge_segments.len());

    for segment in &artifact.bridge_segments {
        let mut chunk = artifact
            .windows
            .iter()
            .filter(|row| {
                row.input_index == segment.input_index
                    && row.input == segment.input
                    && row.target_ordinal >= segment.start_target_ordinal
                    && row.target_ordinal <= segment.end_target_ordinal
            })
            .collect::<Vec<_>>();

        chunk.sort_by_key(|row| (row.target_ordinal, row.window_idx));

        if chunk.is_empty() {
            bail!(
                "explicit bridge segment input={} segment_idx={} start_target_ordinal={} end_target_ordinal={} has no matching windows",
                segment.input,
                segment.segment_idx,
                segment.start_target_ordinal,
                segment.end_target_ordinal
            );
        }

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
            input_index: segment.input_index,
            input: segment.input.clone(),
            segment_idx: segment.segment_idx,
            start_window_idx: first.window_idx,
            end_window_idx: last.window_idx,
            start_target_ordinal: first.target_ordinal,
            end_target_ordinal: last.target_ordinal,
            window_count: chunk.len(),
            default_payload_exact,
            best_payload_exact,
            gain_exact: default_payload_exact.saturating_sub(best_payload_exact),
        });
    }

    out.sort_by_key(|row| {
        (
            row.input_index,
            row.start_target_ordinal,
            row.end_target_ordinal,
            row.segment_idx,
        )
    });

    Ok(out)
}

fn refresh_bridge_object_metadata(artifact: &mut LawProgramArtifact) {
    let segments_by_input = bridge_segments_by_input(&artifact.bridge_segments);

    for (file_idx, file) in artifact.files.iter_mut().enumerate() {
        let bridge_segment_count = segments_by_input.get(&file_idx).map(|v| v.len()).unwrap_or(0);
        let (kind, object_count, object_window_count, path_mode, path_bytes) =
            bridge_object_metadata_from_parts(
                &file.override_path_mode,
                file.selected_override_window_count,
                bridge_segment_count,
                file.override_path_bytes_exact,
            );

        file.bridge_object_kind = kind;
        file.bridge_object_count = object_count;
        file.bridge_object_window_count = object_window_count;
        file.bridge_object_path_mode = path_mode;
        file.bridge_object_path_bytes_exact = path_bytes;
    }

    let (kind, object_count, object_window_count, path_mode, path_bytes) =
        bridge_object_metadata_from_parts(
            &artifact.summary.override_path_mode,
            artifact.summary.selected_override_window_count,
            artifact.bridge_segments.len(),
            artifact.summary.override_path_bytes_exact,
        );

    artifact.summary.bridge_object_kind = kind;
    artifact.summary.bridge_object_count = object_count;
    artifact.summary.bridge_object_window_count = object_window_count;
    artifact.summary.bridge_object_path_mode = path_mode;
    artifact.summary.bridge_object_path_bytes_exact = path_bytes;
}

fn bridge_object_metadata_from_parts(
    raw_mode: &str,
    selected_override_window_count: usize,
    bridge_segment_count: usize,
    path_bytes_exact: usize,
) -> (String, usize, usize, String, usize) {
    let mode = override_path_mode_from_str(raw_mode);
    let kind = bridge_object_kind_from_shape(
        mode,
        selected_override_window_count,
        bridge_segment_count,
    );

    if kind == BridgeObjectKind::None {
        return ("none".to_string(), 0, 0, "none".to_string(), 0);
    }

    (
        kind.as_str().to_string(),
        bridge_segment_count,
        selected_override_window_count,
        mode.as_str().to_string(),
        path_bytes_exact,
    )
}

fn bridge_segments_by_input(
    bridge_segments: &[ProgramBridgeSegment],
) -> BTreeMap<usize, Vec<&ProgramBridgeSegment>> {
    let mut out = BTreeMap::<usize, Vec<&ProgramBridgeSegment>>::new();
    for row in bridge_segments {
        out.entry(row.input_index).or_default().push(row);
    }
    out
}

fn derive_bridge_segments_for_replay(
    artifact: &LawProgramArtifact,
) -> Vec<ProgramBridgeSegment> {
    let derived_from_windows = derive_bridge_segments_from_selected_windows(artifact);
    if !derived_from_windows.is_empty() {
        return derived_from_windows;
    }
    derive_bridge_segments_from_overrides(&artifact.overrides)
}

fn derive_bridge_segments_from_selected_windows(
    artifact: &LawProgramArtifact,
) -> Vec<ProgramBridgeSegment> {
    let default_chunk_bytes = artifact.summary.default_local_chunk_bytes;
    let override_ordinals = artifact
        .overrides
        .iter()
        .map(|row| (row.input_index, row.target_ordinal))
        .collect::<std::collections::BTreeSet<_>>();

    let mut grouped = BTreeMap::<(usize, String), Vec<&super::types::ProgramWindow>>::new();
    for row in &artifact.windows {
        let selected_via_override = override_ordinals.contains(&(row.input_index, row.target_ordinal));
        let selected_via_chunk = row.selected_chunk_bytes != default_chunk_bytes
            && row.selected_payload_exact == row.best_payload_exact;

        if selected_via_override || selected_via_chunk {
            grouped
                .entry((row.input_index, row.input.clone()))
                .or_default()
                .push(row);
        }
    }

    let mut out = Vec::<ProgramBridgeSegment>::new();
    for ((input_index, input), mut rows) in grouped {
        rows.sort_by_key(|row| (row.target_ordinal, row.window_idx));

        let mut segment_idx = 0usize;
        let mut cursor = 0usize;
        while cursor < rows.len() {
            let first = rows[cursor];
            let mut end = cursor;
            while end + 1 < rows.len()
                && rows[end + 1].target_ordinal == rows[end].target_ordinal + 1
            {
                end += 1;
            }

            let chunk = &rows[cursor..=end];
            let last = rows[end];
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

            segment_idx += 1;
            cursor = end + 1;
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

        let mut segment_idx = 0usize;
        let mut cursor = 0usize;
        while cursor < rows.len() {
            let first = rows[cursor];
            let mut end = cursor;
            while end + 1 < rows.len()
                && rows[end + 1].target_ordinal == rows[end].target_ordinal + 1
            {
                end += 1;
            }

            let chunk = &rows[cursor..=end];
            let last = rows[end];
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

            segment_idx += 1;
            cursor = end + 1;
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

fn replay_rows_serial(
    cli_exe: &Path,
    artifact: &LawProgramArtifact,
    temp_root: &Path,
    input_data: &[Vec<u8>],
) -> Result<Vec<ReplayEvalRow>> {
    let total = artifact.windows.len();
    let mut rows = Vec::with_capacity(total);

    for (idx, window) in artifact.windows.iter().enumerate() {
        let row = replay_single_window(cli_exe, artifact, temp_root, input_data, window, idx)?;
        rows.push(row);

        let done = idx + 1;
        if should_log_progress(done, total) {
            eprintln!("apex-law-program replay: completed={}/{}", done, total);
        }
    }

    rows.sort_by_key(|row| (row.input_index, row.target_ordinal, row.window_idx));
    Ok(rows)
}

fn replay_rows_parallel(
    cli_exe: &Path,
    artifact: &LawProgramArtifact,
    temp_root: &Path,
    input_data: Vec<Vec<u8>>,
    jobs: usize,
) -> Result<Vec<ReplayEvalRow>> {
    let total = artifact.windows.len();
    let artifact = Arc::new(artifact.clone());
    let input_data = Arc::new(input_data);
    let cli_exe = Arc::new(cli_exe.to_path_buf());
    let temp_root = Arc::new(temp_root.to_path_buf());
    let next_idx = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = mpsc::channel::<Result<ReplayEvalRow>>();

    let mut handles = Vec::with_capacity(jobs);
    for worker_id in 0..jobs {
        let artifact = Arc::clone(&artifact);
        let input_data = Arc::clone(&input_data);
        let cli_exe = Arc::clone(&cli_exe);
        let temp_root = Arc::clone(&temp_root);
        let next_idx = Arc::clone(&next_idx);
        let tx = tx.clone();

        handles.push(thread::spawn(move || loop {
            let idx = next_idx.fetch_add(1, Ordering::Relaxed);
            if idx >= artifact.windows.len() {
                break;
            }

            let window = artifact.windows[idx].clone();
            let result = replay_single_window(
                cli_exe.as_path(),
                artifact.as_ref(),
                temp_root.as_path(),
                input_data.as_ref(),
                &window,
                idx,
            )
            .with_context(|| {
                format!(
                    "parallel replay worker={} input={} window_idx={} target_ordinal={}",
                    worker_id, window.input, window.window_idx, window.target_ordinal
                )
            });

            if tx.send(result).is_err() {
                break;
            }
        }));
    }
    drop(tx);

    let mut rows = Vec::with_capacity(total);
    let mut first_err = None::<anyhow::Error>;

    for done in 1..=total {
        match rx.recv() {
            Ok(Ok(row)) => {
                rows.push(row);
                if should_log_progress(done, total) {
                    eprintln!("apex-law-program replay: completed={}/{}", done, total);
                }
            }
            Ok(Err(err)) => {
                if first_err.is_none() {
                    first_err = Some(err);
                }
                if should_log_progress(done, total) {
                    eprintln!(
                        "apex-law-program replay: completed={}/{} (with error)",
                        done, total
                    );
                }
            }
            Err(err) => {
                if first_err.is_none() {
                    first_err = Some(anyhow!("replay worker channel failed: {}", err));
                }
                break;
            }
        }
    }

    for handle in handles {
        match handle.join() {
            Ok(()) => {}
            Err(_) => {
                if first_err.is_none() {
                    first_err = Some(anyhow!("replay worker thread panicked"));
                }
            }
        }
    }

    if let Some(err) = first_err {
        return Err(err);
    }

    rows.sort_by_key(|row| (row.input_index, row.target_ordinal, row.window_idx));
    Ok(rows)
}

fn replay_single_window(
    cli_exe: &Path,
    artifact: &LawProgramArtifact,
    temp_root: &Path,
    input_data: &[Vec<u8>],
    window: &super::types::ProgramWindow,
    ordinal: usize,
) -> Result<ReplayEvalRow> {
    let input_bytes = input_data.get(window.input_index).ok_or_else(|| {
        anyhow!(
            "artifact window references missing input_index={} input={}",
            window.input_index,
            window.input
        )
    })?;

    if window.end > input_bytes.len() || window.start > window.end {
        bail!(
            "artifact window out of range input={} start={} end={} len={}",
            artifact
                .config
                .inputs
                .get(window.input_index)
                .map(String::as_str)
                .unwrap_or(&window.input),
            window.start,
            window.end,
            input_bytes.len()
        );
    }

    let slice = &input_bytes[window.start..window.end];
    let slice_path = temp_root.join(format!(
        "window_{:02}_{:04}_{:08}_{:08}_{:04}.bin",
        window.input_index, window.window_idx, window.start, window.end, ordinal
    ));

    fs::write(&slice_path, slice)
        .with_context(|| format!("write replay slice {}", slice_path.display()))?;

    let eval = eval_window_fixed(cli_exe, artifact, &slice_path, window.selected_chunk_bytes)?;

    Ok(ReplayEvalRow {
        input_index: window.input_index,
        input: window.input.clone(),
        window_idx: window.window_idx,
        target_ordinal: window.target_ordinal,
        start: window.start,
        end: window.end,
        selected_chunk_bytes: window.selected_chunk_bytes,
        searched_payload_exact: window.searched_payload_exact,
        artifact_selected_payload_exact: window.selected_payload_exact,
        replay_payload_exact: eval.compact_field_total_payload_exact,
        delta_vs_artifact_exact: eval.compact_field_total_payload_exact as i64
            - window.selected_payload_exact as i64,
        delta_vs_searched_exact: eval.compact_field_total_payload_exact as i64
            - window.searched_payload_exact as i64,
        field_match_pct: eval.field_match_pct,
        collapse_90_flag: eval.field_pred_collapse_90_flag,
        newline_extinct_flag: eval.field_newline_extinct_flag,
        newline_floor_used: eval.field_newline_floor_used,
    })
}

fn build_file_summaries(
    artifact: &LawProgramArtifact,
    rows: &[ReplayEvalRow],
) -> Result<Vec<ReplayFileSummary>> {
    let mut by_file = BTreeMap::<usize, Vec<&super::types::ProgramWindow>>::new();
    for window in &artifact.windows {
        by_file.entry(window.input_index).or_default().push(window);
    }

    let mut file_summaries = Vec::new();
    for (input_index, windows) in by_file {
        let input_path = artifact
            .config
            .inputs
            .get(input_index)
            .ok_or_else(|| anyhow!("missing artifact input for input_index={}", input_index))?;

        let file = artifact
            .files
            .iter()
            .find(|row| row.input == *input_path)
            .ok_or_else(|| anyhow!("missing file summary for {}", input_path))?;

        let file_rows = rows
            .iter()
            .filter(|row| row.input_index == input_index)
            .collect::<Vec<_>>();

        let searched_target_window_payload_exact =
            windows.iter().map(|row| row.searched_payload_exact).sum::<usize>();
        let artifact_selected_target_window_payload_exact =
            windows.iter().map(|row| row.selected_payload_exact).sum::<usize>();
        let replay_target_window_payload_exact =
            file_rows.iter().map(|row| row.replay_payload_exact).sum::<usize>();

        let replay_selected_total_piecewise_payload_exact =
            file.searched_total_piecewise_payload_exact
                + replay_target_window_payload_exact as i64
                - searched_target_window_payload_exact as i64
                + file.override_path_bytes_exact as i64;

        let mut improved_vs_searched_count = 0usize;
        let mut equal_vs_searched_count = 0usize;
        let mut worsened_vs_searched_count = 0usize;

        for row in &file_rows {
            match row.delta_vs_searched_exact.cmp(&0) {
                std::cmp::Ordering::Less => improved_vs_searched_count += 1,
                std::cmp::Ordering::Equal => equal_vs_searched_count += 1,
                std::cmp::Ordering::Greater => worsened_vs_searched_count += 1,
            }
        }

        file_summaries.push(ReplayFileSummary {
            input: file.input.clone(),
            searched_total_piecewise_payload_exact: file.searched_total_piecewise_payload_exact,
            artifact_selected_total_piecewise_payload_exact: file
                .selected_total_piecewise_payload_exact,
            replay_selected_total_piecewise_payload_exact,
            searched_target_window_payload_exact,
            artifact_selected_target_window_payload_exact,
            replay_target_window_payload_exact,
            override_path_bytes_exact: file.override_path_bytes_exact,
            target_window_count: file.target_window_count,
            drift_exact: replay_selected_total_piecewise_payload_exact
                - file.selected_total_piecewise_payload_exact,
            improved_vs_searched_count,
            equal_vs_searched_count,
            worsened_vs_searched_count,
        });
    }

    file_summaries.sort_by(|a, b| a.input.cmp(&b.input));
    Ok(file_summaries)
}

fn resolve_replay_jobs(total_windows: usize) -> usize {
    let env_jobs = std::env::var("K8DNZ_REPLAY_JOBS")
        .ok()
        .and_then(|raw| raw.parse::<usize>().ok())
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
        });

    env_jobs.clamp(1, total_windows.max(1)).min(4)
}

fn should_log_progress(done: usize, total: usize) -> bool {
    done == 1 || done == total || done % 4 == 0 || total <= 8
}

fn eval_window_fixed(
    cli_exe: &Path,
    artifact: &LawProgramArtifact,
    slice_path: &Path,
    chunk_bytes: usize,
) -> Result<FrozenEvalRow> {
    let mut cmd = Command::new(cli_exe);
    cmd.arg("apextrace")
        .arg("apex-map-lane")
        .arg("--recipe")
        .arg(&artifact.config.recipe)
        .arg("--in")
        .arg(slice_path)
        .arg("--max-ticks")
        .arg(artifact.config.max_ticks.to_string())
        .arg("--seed-from")
        .arg(artifact.config.seed_from.to_string())
        .arg("--seed-count")
        .arg(artifact.config.seed_count.to_string())
        .arg("--seed-step")
        .arg(artifact.config.seed_step.to_string())
        .arg("--recipe-seed")
        .arg(artifact.config.recipe_seed.to_string())
        .arg("--chunk-bytes")
        .arg(chunk_bytes.to_string())
        .arg("--chunk-search-objective")
        .arg(&artifact.summary.eval_chunk_search_objective)
        .arg("--chunk-raw-slack")
        .arg(artifact.summary.eval_chunk_raw_slack.to_string())
        .arg("--map-max-depth")
        .arg(artifact.config.map_max_depth.to_string())
        .arg("--map-depth-shift")
        .arg(artifact.config.map_depth_shift.to_string())
        .arg("--boundary-band")
        .arg(artifact.summary.eval_boundary_band.to_string())
        .arg("--boundary-delta")
        .arg(artifact.config.boundary_delta.to_string())
        .arg("--field-margin")
        .arg(artifact.summary.eval_field_margin.to_string())
        .arg("--newline-margin-add")
        .arg(artifact.config.newline_margin_add.to_string())
        .arg("--space-to-newline-margin-add")
        .arg(artifact.config.space_to_newline_margin_add.to_string())
        .arg("--newline-share-ppm-min")
        .arg(artifact.config.newline_share_ppm_min.to_string())
        .arg("--newline-override-budget")
        .arg(artifact.config.newline_override_budget.to_string())
        .arg("--newline-demote-margin")
        .arg(artifact.summary.eval_newline_demote_margin.to_string())
        .arg("--newline-demote-keep-ppm-min")
        .arg(artifact.config.newline_demote_keep_ppm_min.to_string())
        .arg("--newline-demote-keep-min")
        .arg(artifact.config.newline_demote_keep_min.to_string())
        .arg(format!(
            "--newline-only-from-spacelike={}",
            artifact.config.newline_only_from_spacelike
        ))
        .arg("--format")
        .arg("txt");

    let output = cmd.output().with_context(|| {
        format!(
            "run fixed apex-map-lane slice={} chunk_bytes={}",
            slice_path.display(),
            chunk_bytes
        )
    })?;

    if !output.status.success() {
        bail!(
            "fixed apex-map-lane failed status={}\nstdout:\n{}\nstderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    parse_best_line(&output.stderr)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    struct TempInputFixture {
        path: PathBuf,
        bytes: Vec<u8>,
    }

    impl TempInputFixture {
        fn new(len: usize) -> Self {
            let bytes = (0..len)
                .map(|i| ((i * 31 + 7) % 251) as u8)
                .collect::<Vec<_>>();

            let unique = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock should be after unix epoch")
                .as_nanos();

            let path = std::env::temp_dir().join(format!(
                "k8dnz_apex_law_program_replay_tests_{}_{}.bin",
                std::process::id(),
                unique
            ));

            fs::write(&path, &bytes).expect("temp fixture input should be writable");

            Self { path, bytes }
        }

        fn path_string(&self) -> String {
            self.path.to_string_lossy().into_owned()
        }
    }

    impl Drop for TempInputFixture {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.path);
        }
    }

    fn fixture_artifact_with_input(input_path: &str) -> LawProgramArtifact {
        let mut artifact = fixture_artifact();
        artifact.config.inputs = vec![input_path.to_string()];
        artifact.files[0].input = input_path.to_string();
        for window in &mut artifact.windows {
            window.input = input_path.to_string();
        }
        for override_row in &mut artifact.overrides {
            override_row.input = input_path.to_string();
        }
        for segment in &mut artifact.bridge_segments {
            segment.input = input_path.to_string();
        }
        artifact
    }

    fn fixture_artifact() -> LawProgramArtifact {
        LawProgramArtifact {
            config: super::super::types::ReplayConfig {
                recipe: "configs/tuned_validated.k8r".to_string(),
                inputs: vec!["text/Genesis1.txt".to_string()],
                max_ticks: 20,
                window_bytes: 256,
                step_bytes: 256,
                max_windows: 2,
                seed_from: 0,
                seed_count: 64,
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
                freeze_boundary_band: Some(12),
                freeze_field_margin: Some(4),
                freeze_newline_demote_margin: Some(0),
                local_chunk_sweep: "32,64,96".to_string(),
                local_chunk_search_objective: None,
                local_chunk_raw_slack: None,
                default_local_chunk_bytes_arg: Some(96),
                tune_default_body: true,
                default_body_chunk_sweep: Some("64,96".to_string()),
                body_select_objective: "default-total".to_string(),
                emit_body_scoreboard: false,
                skip_compare_surfaces: false,
                closure_bridge_first: false,
                min_override_gain_exact: 1,
                exact_subset_limit: 8,
                global_law_id_arg: None,
            },
            summary: super::super::types::ProgramSummary {
                recipe: "configs/tuned_validated.k8r".to_string(),
                file_count: 1,
                honest_file_count: 1,
                union_law_count: 1,
                target_global_law_id: "G1".to_string(),
                target_global_law_path_hits: 1,
                target_global_law_file_count: 1,
                target_global_law_total_window_count: 2,
                target_global_law_total_segment_count: 0,
                target_global_law_total_covered_bytes: 512,
                target_global_law_dominant_knob_signature: "sig".to_string(),
                eval_boundary_band: 12,
                eval_field_margin: 4,
                eval_newline_demote_margin: 0,
                eval_chunk_search_objective: "raw".to_string(),
                eval_chunk_raw_slack: 1,
                eval_chunk_candidates: "32,64".to_string(),
                eval_chunk_candidate_count: 2,
                default_local_chunk_bytes: 96,
                default_local_chunk_window_wins: 2,
                searched_total_piecewise_payload_exact: 1000,
                projected_default_total_piecewise_payload_exact: 980,
                delta_default_total_piecewise_payload_exact: -20,
                projected_unpriced_best_mix_total_piecewise_payload_exact: 975,
                delta_unpriced_best_mix_total_piecewise_payload_exact: -25,
                selected_total_piecewise_payload_exact: 985,
                delta_selected_total_piecewise_payload_exact: -15,
                target_window_count: 2,
                searched_target_window_payload_exact: 220,
                default_target_window_payload_exact: 200,
                best_mix_target_window_payload_exact: 195,
                selected_target_window_payload_exact: 200,
                delta_selected_target_window_payload_exact: -20,
                override_path_mode: "bridge".to_string(),
                override_path_bytes_exact: 1,
                selected_override_window_count: 1,
                bridge_object_kind: "singleton".to_string(),
                bridge_object_count: 1,
                bridge_object_window_count: 1,
                bridge_object_path_mode: "bridge".to_string(),
                bridge_object_path_bytes_exact: 1,
                improved_target_window_count: 2,
                equal_target_window_count: 0,
                worsened_target_window_count: 0,
                closure_override_count: 1,
                closure_override_run_count: 1,
                closure_max_override_run_length: 1,
                closure_untouched_window_count: 1,
                closure_override_density_ppm: 500_000,
                closure_untouched_window_pct_ppm: 500_000,
                closure_mode_penalty_exact: 0,
                closure_penalty_exact: 106,
                closure_total_exact: 1091,
                artifact_selection_kind: "baseline".to_string(),
                artifact_selection_reason:
                    "baseline finalist selected before anchored overlay".to_string(),
                artifact_selection_used_bridge_comparator: false,
                artifact_selection_bridge_tie_codec_improved: false,
                artifact_selection_baseline_chunk_bytes: 96,
                artifact_selection_overlay_chunk_bytes: None,
            },
            files: vec![super::super::types::ProgramFile {
                input: "text/Genesis1.txt".to_string(),
                searched_total_piecewise_payload_exact: 1000,
                projected_default_total_piecewise_payload_exact: 980,
                projected_unpriced_best_mix_total_piecewise_payload_exact: 975,
                selected_total_piecewise_payload_exact: 985,
                target_window_count: 2,
                override_path_mode: "bridge".to_string(),
                override_path_bytes_exact: 1,
                selected_override_window_count: 1,
                bridge_object_kind: "singleton".to_string(),
                bridge_object_count: 1,
                bridge_object_window_count: 1,
                bridge_object_path_mode: "bridge".to_string(),
                bridge_object_path_bytes_exact: 1,
                closure_override_count: 1,
                closure_override_run_count: 1,
                closure_max_override_run_length: 1,
                closure_untouched_window_count: 1,
                closure_override_density_ppm: 500_000,
                closure_untouched_window_pct_ppm: 500_000,
                closure_mode_penalty_exact: 0,
                closure_penalty_exact: 106,
                closure_total_exact: 1091,
            }],
            windows: vec![
                super::super::types::ProgramWindow {
                    input_index: 0,
                    input: "text/Genesis1.txt".to_string(),
                    window_idx: 0,
                    target_ordinal: 0,
                    start: 0,
                    end: 256,
                    span_bytes: 256,
                    searched_payload_exact: 100,
                    default_payload_exact: 90,
                    best_payload_exact: 88,
                    selected_payload_exact: 90,
                    searched_chunk_bytes: 64,
                    best_chunk_bytes: 96,
                    selected_chunk_bytes: 96,
                    selected_gain_exact: 0,
                },
                super::super::types::ProgramWindow {
                    input_index: 0,
                    input: "text/Genesis1.txt".to_string(),
                    window_idx: 1,
                    target_ordinal: 1,
                    start: 256,
                    end: 512,
                    span_bytes: 256,
                    searched_payload_exact: 120,
                    default_payload_exact: 110,
                    best_payload_exact: 105,
                    selected_payload_exact: 110,
                    searched_chunk_bytes: 64,
                    best_chunk_bytes: 96,
                    selected_chunk_bytes: 96,
                    selected_gain_exact: 5,
                },
            ],
            overrides: vec![super::super::types::ProgramOverride {
                input_index: 0,
                input: "text/Genesis1.txt".to_string(),
                window_idx: 1,
                target_ordinal: 1,
                best_chunk_bytes: 96,
                default_payload_exact: 110,
                best_payload_exact: 105,
                gain_exact: 5,
            }],
            bridge_segments: vec![super::super::types::ProgramBridgeSegment {
                input_index: 0,
                input: "text/Genesis1.txt".to_string(),
                segment_idx: 0,
                start_window_idx: 1,
                end_window_idx: 1,
                start_target_ordinal: 1,
                end_target_ordinal: 1,
                window_count: 1,
                default_payload_exact: 110,
                best_payload_exact: 105,
                gain_exact: 5,
            }],
        }
    }

    #[test]
    fn derive_bridge_segments_for_replay_prefers_selected_windows_for_zero_gain_fillers() {
        let mut artifact = fixture_artifact();
        let input_path = artifact.config.inputs[0].clone();
        artifact.overrides = vec![super::super::types::ProgramOverride {
            input_index: 0,
            input: input_path.clone(),
            window_idx: 1,
            target_ordinal: 8,
            best_chunk_bytes: 64,
            default_payload_exact: 190,
            best_payload_exact: 176,
            gain_exact: 14,
        }];
        artifact.bridge_segments.clear();
        artifact.summary.default_local_chunk_bytes = 96;
        artifact.summary.override_path_mode = "bridge".to_string();
        artifact.summary.override_path_bytes_exact = 2;
        artifact.summary.selected_override_window_count = 2;
        artifact.windows[0].target_ordinal = 7;
        artifact.windows[1].target_ordinal = 8;
        artifact.windows[0].selected_chunk_bytes = 64;
        artifact.windows[0].best_chunk_bytes = 64;
        artifact.windows[0].default_payload_exact = 180;
        artifact.windows[0].best_payload_exact = 180;
        artifact.windows[0].selected_payload_exact = 180;
        artifact.windows[1].selected_chunk_bytes = 64;
        artifact.windows[1].best_chunk_bytes = 64;
        artifact.windows[1].default_payload_exact = 190;
        artifact.windows[1].best_payload_exact = 176;
        artifact.windows[1].selected_payload_exact = 176;

        let bridge_segments = derive_bridge_segments_for_replay(&artifact);
        assert_eq!(bridge_segments.len(), 1);
        assert_eq!(bridge_segments[0].start_target_ordinal, 7);
        assert_eq!(bridge_segments[0].end_target_ordinal, 8);
        assert_eq!(bridge_segments[0].window_count, 2);
        assert_eq!(bridge_segments[0].default_payload_exact, 370);
        assert_eq!(bridge_segments[0].best_payload_exact, 356);
    }

    #[test]
    fn apply_replay_rows_keeps_explicit_bridge_segments_when_overrides_are_empty() {
        let mut artifact = fixture_artifact();
        let input_path = artifact.config.inputs[0].clone();
        artifact.overrides.clear();
        artifact.bridge_segments = vec![super::super::types::ProgramBridgeSegment {
            input_index: 0,
            input: input_path.clone(),
            segment_idx: 0,
            start_window_idx: 0,
            end_window_idx: 1,
            start_target_ordinal: 7,
            end_target_ordinal: 8,
            window_count: 2,
            default_payload_exact: 370,
            best_payload_exact: 346,
            gain_exact: 24,
        }];
        artifact.summary.override_path_mode = "bridge".to_string();
        artifact.summary.override_path_bytes_exact = 2;
        artifact.summary.selected_override_window_count = 2;
        artifact.summary.bridge_object_kind = "run".to_string();
        artifact.summary.bridge_object_count = 1;
        artifact.summary.bridge_object_window_count = 2;
        artifact.summary.bridge_object_path_mode = "bridge".to_string();
        artifact.summary.bridge_object_path_bytes_exact = 2;
        artifact.summary.closure_override_count = 2;
        artifact.summary.closure_override_run_count = 1;
        artifact.summary.closure_max_override_run_length = 2;
        artifact.summary.closure_untouched_window_count = 1;
        artifact.summary.closure_override_density_ppm = 666_666;
        artifact.summary.closure_untouched_window_pct_ppm = 333_333;
        artifact.summary.closure_penalty_exact = 104;
        artifact.summary.closure_total_exact = 1089;
        artifact.files[0].override_path_mode = "bridge".to_string();
        artifact.files[0].override_path_bytes_exact = 2;
        artifact.files[0].selected_override_window_count = 2;
        artifact.files[0].bridge_object_kind = "run".to_string();
        artifact.files[0].bridge_object_count = 1;
        artifact.files[0].bridge_object_window_count = 2;
        artifact.files[0].bridge_object_path_mode = "bridge".to_string();
        artifact.files[0].bridge_object_path_bytes_exact = 2;
        artifact.files[0].closure_override_count = 2;
        artifact.files[0].closure_override_run_count = 1;
        artifact.files[0].closure_max_override_run_length = 2;
        artifact.files[0].closure_untouched_window_count = 1;
        artifact.files[0].closure_override_density_ppm = 666_666;
        artifact.files[0].closure_untouched_window_pct_ppm = 333_333;
        artifact.files[0].closure_penalty_exact = 104;
        artifact.files[0].closure_total_exact = 1089;
        artifact.windows[0].target_ordinal = 7;
        artifact.windows[1].target_ordinal = 8;

        let rows = vec![
            ReplayEvalRow {
                input_index: 0,
                input: input_path.clone(),
                window_idx: 0,
                target_ordinal: 7,
                start: 0,
                end: 256,
                selected_chunk_bytes: 96,
                searched_payload_exact: 100,
                artifact_selected_payload_exact: 90,
                replay_payload_exact: 89,
                delta_vs_artifact_exact: -1,
                delta_vs_searched_exact: -11,
                field_match_pct: 90.0,
                collapse_90_flag: false,
                newline_extinct_flag: false,
                newline_floor_used: 0,
            },
            ReplayEvalRow {
                input_index: 0,
                input: input_path.clone(),
                window_idx: 1,
                target_ordinal: 8,
                start: 256,
                end: 512,
                selected_chunk_bytes: 96,
                searched_payload_exact: 120,
                artifact_selected_payload_exact: 110,
                replay_payload_exact: 115,
                delta_vs_artifact_exact: 5,
                delta_vs_searched_exact: -5,
                field_match_pct: 85.0,
                collapse_90_flag: false,
                newline_extinct_flag: false,
                newline_floor_used: 0,
            },
        ];
        let file_summaries = vec![ReplayFileSummary {
            input: input_path.clone(),
            searched_total_piecewise_payload_exact: 1000,
            artifact_selected_total_piecewise_payload_exact: 985,
            replay_selected_total_piecewise_payload_exact: 989,
            searched_target_window_payload_exact: 220,
            artifact_selected_target_window_payload_exact: 200,
            replay_target_window_payload_exact: 204,
            override_path_bytes_exact: 2,
            target_window_count: 2,
            drift_exact: 4,
            improved_vs_searched_count: 2,
            equal_vs_searched_count: 0,
            worsened_vs_searched_count: 0,
        }];

        apply_replay_rows_to_artifact(&mut artifact, &rows, &file_summaries).unwrap();

        assert!(artifact.overrides.is_empty());
        assert_eq!(artifact.bridge_segments.len(), 1);
        assert_eq!(artifact.bridge_segments[0].start_target_ordinal, 7);
        assert_eq!(artifact.bridge_segments[0].end_target_ordinal, 8);
        assert_eq!(artifact.bridge_segments[0].window_count, 2);
        assert_eq!(artifact.bridge_segments[0].default_payload_exact, 200);
        assert_eq!(artifact.bridge_segments[0].best_payload_exact, 204);
        assert_eq!(artifact.summary.bridge_object_kind, "run");
        assert_eq!(artifact.summary.bridge_object_count, 1);
        assert_eq!(artifact.summary.bridge_object_window_count, 2);
        assert_eq!(artifact.files[0].bridge_object_path_mode, "bridge");
    }

    #[test]
    fn apply_replay_rows_keeps_explicit_bridge_segments_even_when_overrides_exist() {
        let mut artifact = fixture_artifact();
        let input_path = artifact.config.inputs[0].clone();
        artifact.windows[0].target_ordinal = 7;
        artifact.windows[1].target_ordinal = 8;
        artifact.summary.override_path_mode = "bridge".to_string();
        artifact.summary.override_path_bytes_exact = 2;
        artifact.summary.selected_override_window_count = 2;
        artifact.summary.bridge_object_kind = "run".to_string();
        artifact.summary.bridge_object_count = 1;
        artifact.summary.bridge_object_window_count = 2;
        artifact.summary.bridge_object_path_mode = "bridge".to_string();
        artifact.summary.bridge_object_path_bytes_exact = 2;
        artifact.files[0].override_path_mode = "bridge".to_string();
        artifact.files[0].override_path_bytes_exact = 2;
        artifact.files[0].selected_override_window_count = 2;
        artifact.files[0].bridge_object_kind = "run".to_string();
        artifact.files[0].bridge_object_count = 1;
        artifact.files[0].bridge_object_window_count = 2;
        artifact.files[0].bridge_object_path_mode = "bridge".to_string();
        artifact.files[0].bridge_object_path_bytes_exact = 2;
        artifact.bridge_segments = vec![super::super::types::ProgramBridgeSegment {
            input_index: 0,
            input: input_path.clone(),
            segment_idx: 0,
            start_window_idx: 0,
            end_window_idx: 1,
            start_target_ordinal: 7,
            end_target_ordinal: 8,
            window_count: 2,
            default_payload_exact: 200,
            best_payload_exact: 195,
            gain_exact: 5,
        }];

        let rows = vec![
            ReplayEvalRow {
                input_index: 0,
                input: input_path.clone(),
                window_idx: 0,
                target_ordinal: 7,
                start: 0,
                end: 256,
                selected_chunk_bytes: 96,
                searched_payload_exact: 100,
                artifact_selected_payload_exact: 90,
                replay_payload_exact: 90,
                delta_vs_artifact_exact: 0,
                delta_vs_searched_exact: -10,
                field_match_pct: 90.0,
                collapse_90_flag: false,
                newline_extinct_flag: false,
                newline_floor_used: 0,
            },
            ReplayEvalRow {
                input_index: 0,
                input: input_path.clone(),
                window_idx: 1,
                target_ordinal: 8,
                start: 256,
                end: 512,
                selected_chunk_bytes: 96,
                searched_payload_exact: 120,
                artifact_selected_payload_exact: 110,
                replay_payload_exact: 115,
                delta_vs_artifact_exact: 5,
                delta_vs_searched_exact: -5,
                field_match_pct: 85.0,
                collapse_90_flag: false,
                newline_extinct_flag: false,
                newline_floor_used: 0,
            },
        ];
        let file_summaries = vec![ReplayFileSummary {
            input: input_path.clone(),
            searched_total_piecewise_payload_exact: 1000,
            artifact_selected_total_piecewise_payload_exact: 985,
            replay_selected_total_piecewise_payload_exact: 990,
            searched_target_window_payload_exact: 220,
            artifact_selected_target_window_payload_exact: 200,
            replay_target_window_payload_exact: 205,
            override_path_bytes_exact: 2,
            target_window_count: 2,
            drift_exact: 5,
            improved_vs_searched_count: 2,
            equal_vs_searched_count: 0,
            worsened_vs_searched_count: 0,
        }];

        apply_replay_rows_to_artifact(&mut artifact, &rows, &file_summaries).unwrap();

        assert_eq!(artifact.bridge_segments.len(), 1);
        assert_eq!(artifact.bridge_segments[0].start_target_ordinal, 7);
        assert_eq!(artifact.bridge_segments[0].end_target_ordinal, 8);
        assert_eq!(artifact.bridge_segments[0].window_count, 2);
        assert_eq!(artifact.bridge_segments[0].default_payload_exact, 200);
        assert_eq!(artifact.bridge_segments[0].best_payload_exact, 205);
        assert_eq!(artifact.summary.bridge_object_kind, "run");
        assert_eq!(artifact.summary.bridge_object_count, 1);
        assert_eq!(artifact.files[0].bridge_object_window_count, 2);
    }

    #[test]
    fn apply_replay_rows_to_artifact_updates_canonical_selected_totals() {
        let mut artifact = fixture_artifact();
        let input_path = artifact.config.inputs[0].clone();
        let rows = vec![
            ReplayEvalRow {
                input_index: 0,
                input: input_path.clone(),
                window_idx: 0,
                target_ordinal: 0,
                start: 0,
                end: 256,
                selected_chunk_bytes: 96,
                searched_payload_exact: 100,
                artifact_selected_payload_exact: 90,
                replay_payload_exact: 89,
                delta_vs_artifact_exact: -1,
                delta_vs_searched_exact: -11,
                field_match_pct: 90.0,
                collapse_90_flag: false,
                newline_extinct_flag: false,
                newline_floor_used: 0,
            },
            ReplayEvalRow {
                input_index: 0,
                input: input_path.clone(),
                window_idx: 1,
                target_ordinal: 1,
                start: 256,
                end: 512,
                selected_chunk_bytes: 96,
                searched_payload_exact: 120,
                artifact_selected_payload_exact: 110,
                replay_payload_exact: 115,
                delta_vs_artifact_exact: 5,
                delta_vs_searched_exact: -5,
                field_match_pct: 85.0,
                collapse_90_flag: false,
                newline_extinct_flag: false,
                newline_floor_used: 0,
            },
        ];
        let file_summaries = vec![ReplayFileSummary {
            input: input_path.clone(),
            searched_total_piecewise_payload_exact: 1000,
            artifact_selected_total_piecewise_payload_exact: 985,
            replay_selected_total_piecewise_payload_exact: 989,
            searched_target_window_payload_exact: 220,
            artifact_selected_target_window_payload_exact: 200,
            replay_target_window_payload_exact: 204,
            override_path_bytes_exact: 1,
            target_window_count: 2,
            drift_exact: 4,
            improved_vs_searched_count: 2,
            equal_vs_searched_count: 0,
            worsened_vs_searched_count: 0,
        }];

        apply_replay_rows_to_artifact(&mut artifact, &rows, &file_summaries).unwrap();

        assert_eq!(artifact.windows[0].selected_payload_exact, 89);
        assert_eq!(artifact.windows[1].selected_payload_exact, 115);
        assert_eq!(artifact.summary.selected_target_window_payload_exact, 204);
        assert_eq!(artifact.summary.selected_total_piecewise_payload_exact, 989);
        assert_eq!(artifact.summary.delta_selected_total_piecewise_payload_exact, -11);
        assert_eq!(artifact.summary.closure_total_exact, 1095);
        assert_eq!(artifact.files[0].selected_total_piecewise_payload_exact, 989);
        assert_eq!(artifact.files[0].closure_total_exact, 1095);
        assert_eq!(artifact.bridge_segments.len(), 1);
        assert_eq!(artifact.bridge_segments[0].window_count, 1);
        assert_eq!(artifact.bridge_segments[0].gain_exact, 0);
        assert_eq!(artifact.summary.bridge_object_kind, "singleton");
        assert_eq!(artifact.files[0].bridge_object_path_mode, "bridge");
    }

    #[test]
    fn production_decode_plan_uses_manifest_as_decoder_seed_surface() {
        let truth = fixture_artifact();
        let production = ProductionReplayArtifact::from_truth_artifact_retained(&truth);

        validate_production_artifact_for_decoder(&production).unwrap();
        let plan = build_production_decode_plan(&production).unwrap();

        assert!(plan.recipe.starts_with("ARK1S:"));
        assert_eq!(plan.target_global_law_id, "G1");
        assert_eq!(plan.default_local_chunk_bytes, 96);
        assert_eq!(plan.target_window_count, 2);
        assert_eq!(plan.inputs.len(), 1);
        assert_eq!(plan.inputs[0].input, truth.config.inputs[0]);
        assert_eq!(plan.inputs[0].target_window_count, 2);
        assert_eq!(plan.inputs[0].windows[0].start, 0);
        assert_eq!(plan.inputs[0].windows[0].end, 256);
        assert_eq!(plan.inputs[0].windows[1].target_ordinal, 1);
        assert_eq!(plan.inputs[0].windows[1].selected_chunk_bytes, 96);
    }

    #[test]
    fn production_decode_plan_rejects_non_default_chunk_without_override_entry() {
        let mut truth = fixture_artifact();
        truth.windows[1].best_chunk_bytes = 64;
        truth.windows[1].selected_chunk_bytes = 64;
        truth.overrides[0].best_chunk_bytes = 64;

        let mut production = ProductionReplayArtifact::from_truth_artifact_retained(&truth);
        production.chunk_overrides.clear();

        let err = validate_production_artifact_for_decoder(&production).unwrap_err();
        let rendered = format!("{err:#}");
        assert!(rendered.contains("without chunk override entry"));
    }

    #[test]
    fn production_decode_plan_rejects_bridge_segments_that_do_not_match_manifest_span() {
        let truth = fixture_artifact();
        let mut production = ProductionReplayArtifact::from_truth_artifact_retained(&truth);
        production.bridge_segments[0].window_count = 2;

        let err = validate_production_artifact_for_decoder(&production).unwrap_err();
        let rendered = format!("{err:#}");
        assert!(rendered.contains("covers 1 manifest rows but window_count=2"));
    }

    #[test]
    fn production_replay_helpers_report_ready_when_materialization_is_present() {
        let truth = fixture_artifact();
        let production = ProductionReplayArtifact::from_truth_artifact_retained(&truth);

        assert!(production_recipe_reference_is_inline(&production));
        assert_eq!(production_recipe_reference_mode(&production), "ark1s-inline");
        assert_eq!(production_replay_missing_fields(&production).unwrap(), Vec::<String>::new());
        assert_eq!(production_replay_next_step(&production).unwrap(), "none");
    }

    #[test]
    fn production_replay_helpers_report_compact_blob_ready_when_present() {
        let truth = fixture_artifact();
        let production = ProductionReplayArtifact::from_truth_artifact(&truth);

        assert!(production_recipe_reference_is_inline(&production));
        assert_eq!(production_recipe_reference_mode(&production), "ark1s-inline");
        assert!(production.has_compact_selected_window_materialization_zstd());
        production.validate_for_reconstructive_decode().unwrap();
        assert_eq!(
            production_replay_missing_fields(&production).unwrap(),
            Vec::<String>::new()
        );
        assert_eq!(production_replay_next_step(&production).unwrap(), "none");
    }

    #[test]
    fn production_compact_artifact_inlines_recipe_and_keeps_compact_shape() {
        let truth = fixture_artifact();
        let production = ProductionReplayArtifact::from_truth_artifact(&truth);

        assert!(production_recipe_reference_is_inline(&production));
        assert!(production.selected_window_materialization.is_empty());
        assert!(production.has_compact_selected_window_materialization_zstd());
        production.validate_for_reconstructive_decode().unwrap();
    }

    #[test]
    fn production_replay_direct_reconstructs_exact_bytes() {
        let input = TempInputFixture::new(512);
        let truth = fixture_artifact_with_input(&input.path_string());
        let production = ProductionReplayArtifact::from_truth_artifact_retained(&truth);

        let outcome = replay_production_artifact(&production).unwrap();

        assert_eq!(outcome.decode_path, "artifact_direct");
        assert!(!outcome.used_source_slices);
        assert_eq!(outcome.inputs.len(), 1);
        assert_eq!(outcome.inputs[0].bytes, input.bytes);
    }

    #[test]
    fn production_replay_compact_reconstructs_exact_bytes_from_reconstructive_blob() {
        let input = TempInputFixture::new(512);
        let truth = fixture_artifact_with_input(&input.path_string());
        let production = ProductionReplayArtifact::from_truth_artifact(&truth);

        let outcome = replay_production_artifact(&production).unwrap();

        assert_eq!(outcome.decode_path, "artifact_via_compact_materialization_blob");
        assert!(!outcome.used_source_slices);
        assert_eq!(outcome.inputs.len(), 1);
        assert_eq!(outcome.inputs[0].bytes, input.bytes);
    }

    #[test]
    fn production_replay_compact_reconstructs_exact_bytes_even_after_source_file_is_removed() {
        let input = TempInputFixture::new(512);
        let original_bytes = input.bytes.clone();
        let original_path = input.path.clone();

        let truth = fixture_artifact_with_input(&input.path_string());
        let production = ProductionReplayArtifact::from_truth_artifact(&truth);

        drop(input);
        assert!(
            !original_path.exists(),
            "fixture source path should be removed before compact replay proof"
        );

        let outcome = replay_production_artifact(&production).unwrap();

        assert_eq!(outcome.decode_path, "artifact_via_compact_materialization_blob");
        assert!(!outcome.used_source_slices);
        assert_eq!(outcome.inputs.len(), 1);
        assert_eq!(outcome.inputs[0].bytes, original_bytes);
    }

    #[test]
    fn production_replay_direct_reconstructs_exact_bytes_with_internal_gap_fill() {
        let input = TempInputFixture::new(768);
        let mut truth = fixture_artifact_with_input(&input.path_string());
        truth.windows[1].window_idx = 2;
        truth.windows[1].start = 512;
        truth.windows[1].end = 768;
        truth.windows[1].span_bytes = 256;

        let production = ProductionReplayArtifact::from_truth_artifact_retained(&truth);

        assert_eq!(production.summary.target_window_count, 2);
        assert_eq!(production.window_manifest.len(), 3);
        assert_eq!(production.selected_window_materialization.len(), 3);
        assert!(production
            .window_manifest
            .iter()
            .any(|row| row.start == 256 && row.end == 512 && row.selected_chunk_bytes == 96));

        let plan = build_production_decode_plan(&production).unwrap();
        assert_eq!(plan.inputs.len(), 1);
        assert_eq!(plan.inputs[0].windows.len(), 3);

        let outcome = replay_production_artifact(&production).unwrap();
        assert_eq!(outcome.decode_path, "artifact_direct");
        assert!(!outcome.used_source_slices);
        assert_eq!(outcome.inputs.len(), 1);
        assert_eq!(outcome.inputs[0].bytes, input.bytes);
    }
}