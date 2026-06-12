use anyhow::{anyhow, bail, Context, Result};
use k8dnz_core::recipe::{ark_key, format as recipe_format};
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ReplayConfig {
    pub(crate) recipe: String,
    pub(crate) inputs: Vec<String>,
    pub(crate) max_ticks: u64,
    pub(crate) window_bytes: usize,
    pub(crate) step_bytes: usize,
    pub(crate) max_windows: usize,
    pub(crate) seed_from: u64,
    pub(crate) seed_count: u64,
    pub(crate) seed_step: u64,
    pub(crate) recipe_seed: u64,
    pub(crate) chunk_sweep: String,
    pub(crate) chunk_search_objective: String,
    pub(crate) chunk_raw_slack: u64,
    pub(crate) map_max_depth: u8,
    pub(crate) map_depth_shift: u8,
    pub(crate) boundary_band_sweep: String,
    pub(crate) boundary_delta: usize,
    pub(crate) field_margin_sweep: String,
    pub(crate) newline_margin_add: u64,
    pub(crate) space_to_newline_margin_add: u64,
    pub(crate) newline_share_ppm_min: u32,
    pub(crate) newline_override_budget: usize,
    pub(crate) newline_demote_margin_sweep: String,
    pub(crate) newline_demote_keep_ppm_min: u32,
    pub(crate) newline_demote_keep_min: usize,
    pub(crate) newline_only_from_spacelike: bool,
    pub(crate) merge_gap_bytes: usize,
    pub(crate) allow_overlap_scout: bool,
    pub(crate) freeze_boundary_band: Option<usize>,
    pub(crate) freeze_field_margin: Option<u64>,
    pub(crate) freeze_newline_demote_margin: Option<u64>,
    pub(crate) local_chunk_sweep: String,
    pub(crate) local_chunk_search_objective: Option<String>,
    pub(crate) local_chunk_raw_slack: Option<u64>,
    pub(crate) default_local_chunk_bytes_arg: Option<usize>,
    pub(crate) tune_default_body: bool,
    pub(crate) default_body_chunk_sweep: Option<String>,
    pub(crate) body_select_objective: String,
    pub(crate) emit_body_scoreboard: bool,
    pub(crate) skip_compare_surfaces: bool,
    pub(crate) closure_bridge_first: bool,
    pub(crate) min_override_gain_exact: usize,
    pub(crate) exact_subset_limit: usize,
    pub(crate) global_law_id_arg: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProgramSummary {
    pub(crate) recipe: String,
    pub(crate) file_count: usize,
    pub(crate) honest_file_count: usize,
    pub(crate) union_law_count: usize,
    pub(crate) target_global_law_id: String,
    pub(crate) target_global_law_path_hits: usize,
    pub(crate) target_global_law_file_count: usize,
    pub(crate) target_global_law_total_window_count: usize,
    pub(crate) target_global_law_total_segment_count: usize,
    pub(crate) target_global_law_total_covered_bytes: usize,
    pub(crate) target_global_law_dominant_knob_signature: String,
    pub(crate) eval_boundary_band: usize,
    pub(crate) eval_field_margin: u64,
    pub(crate) eval_newline_demote_margin: u64,
    pub(crate) eval_chunk_search_objective: String,
    pub(crate) eval_chunk_raw_slack: u64,
    pub(crate) eval_chunk_candidates: String,
    pub(crate) eval_chunk_candidate_count: usize,
    pub(crate) default_local_chunk_bytes: usize,
    pub(crate) default_local_chunk_window_wins: usize,
    pub(crate) searched_total_piecewise_payload_exact: i64,
    pub(crate) projected_default_total_piecewise_payload_exact: i64,
    pub(crate) delta_default_total_piecewise_payload_exact: i64,
    pub(crate) projected_unpriced_best_mix_total_piecewise_payload_exact: i64,
    pub(crate) delta_unpriced_best_mix_total_piecewise_payload_exact: i64,
    pub(crate) selected_total_piecewise_payload_exact: i64,
    pub(crate) delta_selected_total_piecewise_payload_exact: i64,
    pub(crate) target_window_count: usize,
    pub(crate) searched_target_window_payload_exact: usize,
    pub(crate) default_target_window_payload_exact: usize,
    pub(crate) best_mix_target_window_payload_exact: usize,
    pub(crate) selected_target_window_payload_exact: usize,
    pub(crate) delta_selected_target_window_payload_exact: i64,
    pub(crate) override_path_mode: String,
    pub(crate) override_path_bytes_exact: usize,
    pub(crate) selected_override_window_count: usize,
    pub(crate) bridge_object_kind: String,
    pub(crate) bridge_object_count: usize,
    pub(crate) bridge_object_window_count: usize,
    pub(crate) bridge_object_path_mode: String,
    pub(crate) bridge_object_path_bytes_exact: usize,
    pub(crate) improved_target_window_count: usize,
    pub(crate) equal_target_window_count: usize,
    pub(crate) worsened_target_window_count: usize,
    pub(crate) closure_override_count: usize,
    pub(crate) closure_override_run_count: usize,
    pub(crate) closure_max_override_run_length: usize,
    pub(crate) closure_untouched_window_count: usize,
    pub(crate) closure_override_density_ppm: u32,
    pub(crate) closure_untouched_window_pct_ppm: u32,
    pub(crate) closure_mode_penalty_exact: usize,
    pub(crate) closure_penalty_exact: usize,
    pub(crate) closure_total_exact: i64,
    pub(crate) artifact_selection_kind: String,
    pub(crate) artifact_selection_reason: String,
    pub(crate) artifact_selection_used_bridge_comparator: bool,
    pub(crate) artifact_selection_bridge_tie_codec_improved: bool,
    pub(crate) artifact_selection_baseline_chunk_bytes: usize,
    pub(crate) artifact_selection_overlay_chunk_bytes: Option<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProgramFile {
    pub(crate) input: String,
    pub(crate) searched_total_piecewise_payload_exact: i64,
    pub(crate) projected_default_total_piecewise_payload_exact: i64,
    pub(crate) projected_unpriced_best_mix_total_piecewise_payload_exact: i64,
    pub(crate) selected_total_piecewise_payload_exact: i64,
    pub(crate) target_window_count: usize,
    pub(crate) override_path_mode: String,
    pub(crate) override_path_bytes_exact: usize,
    pub(crate) selected_override_window_count: usize,
    pub(crate) bridge_object_kind: String,
    pub(crate) bridge_object_count: usize,
    pub(crate) bridge_object_window_count: usize,
    pub(crate) bridge_object_path_mode: String,
    pub(crate) bridge_object_path_bytes_exact: usize,
    pub(crate) closure_override_count: usize,
    pub(crate) closure_override_run_count: usize,
    pub(crate) closure_max_override_run_length: usize,
    pub(crate) closure_untouched_window_count: usize,
    pub(crate) closure_override_density_ppm: u32,
    pub(crate) closure_untouched_window_pct_ppm: u32,
    pub(crate) closure_mode_penalty_exact: usize,
    pub(crate) closure_penalty_exact: usize,
    pub(crate) closure_total_exact: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProgramWindow {
    pub(crate) input_index: usize,
    pub(crate) input: String,
    pub(crate) window_idx: usize,
    pub(crate) target_ordinal: usize,
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) span_bytes: usize,
    pub(crate) searched_payload_exact: usize,
    pub(crate) default_payload_exact: usize,
    pub(crate) best_payload_exact: usize,
    pub(crate) selected_payload_exact: usize,
    pub(crate) searched_chunk_bytes: usize,
    pub(crate) best_chunk_bytes: usize,
    pub(crate) selected_chunk_bytes: usize,
    pub(crate) selected_gain_exact: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProgramOverride {
    pub(crate) input_index: usize,
    pub(crate) input: String,
    pub(crate) window_idx: usize,
    pub(crate) target_ordinal: usize,
    pub(crate) best_chunk_bytes: usize,
    pub(crate) default_payload_exact: usize,
    pub(crate) best_payload_exact: usize,
    pub(crate) gain_exact: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProgramBridgeSegment {
    pub(crate) input_index: usize,
    pub(crate) input: String,
    pub(crate) segment_idx: usize,
    pub(crate) start_window_idx: usize,
    pub(crate) end_window_idx: usize,
    pub(crate) start_target_ordinal: usize,
    pub(crate) end_target_ordinal: usize,
    pub(crate) window_count: usize,
    pub(crate) default_payload_exact: usize,
    pub(crate) best_payload_exact: usize,
    pub(crate) gain_exact: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LawProgramArtifact {
    pub(crate) config: ReplayConfig,
    pub(crate) summary: ProgramSummary,
    pub(crate) files: Vec<ProgramFile>,
    pub(crate) windows: Vec<ProgramWindow>,
    pub(crate) overrides: Vec<ProgramOverride>,
    pub(crate) bridge_segments: Vec<ProgramBridgeSegment>,
}



#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProductionArtifactSummary {
    pub(crate) target_global_law_id: String,
    pub(crate) default_local_chunk_bytes: usize,
    pub(crate) target_window_count: usize,
    pub(crate) override_path_mode: String,
    pub(crate) override_path_bytes_exact: usize,
    pub(crate) selected_override_window_count: usize,
    pub(crate) bridge_object_kind: String,
    pub(crate) bridge_object_count: usize,
    pub(crate) bridge_object_window_count: usize,
    pub(crate) bridge_object_path_mode: String,
    pub(crate) bridge_object_path_bytes_exact: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProductionChunkOverride {
    pub(crate) input_index: usize,
    pub(crate) target_ordinal: usize,
    pub(crate) selected_chunk_bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProductionBridgeSegment {
    pub(crate) input_index: usize,
    pub(crate) segment_idx: usize,
    pub(crate) start_target_ordinal: usize,
    pub(crate) end_target_ordinal: usize,
    pub(crate) window_count: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProductionWindowManifestRow {
    pub(crate) input_index: usize,
    pub(crate) window_idx: usize,
    pub(crate) target_ordinal: usize,
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) span_bytes: usize,
    pub(crate) selected_chunk_bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProductionSelectedWindowMaterialization {
    pub(crate) input_index: usize,
    pub(crate) window_idx: usize,
    pub(crate) target_ordinal: usize,
    pub(crate) materialized_bytes: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProductionReplayArtifact {
    pub(crate) config: ReplayConfig,
    pub(crate) summary: ProductionArtifactSummary,
    pub(crate) window_manifest: Vec<ProductionWindowManifestRow>,
    pub(crate) selected_window_materialization: Vec<ProductionSelectedWindowMaterialization>,
    pub(crate) compact_selected_window_materialization_zstd: Vec<u8>,
    pub(crate) chunk_overrides: Vec<ProductionChunkOverride>,
    pub(crate) bridge_segments: Vec<ProductionBridgeSegment>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProductionMaterializedWindow {
    pub(crate) input_index: usize,
    pub(crate) window_idx: usize,
    pub(crate) target_ordinal: usize,
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) span_bytes: usize,
    pub(crate) selected_chunk_bytes: usize,
    pub(crate) materialized_bytes: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProductionDecodeInputPlan {
    pub(crate) input_index: usize,
    pub(crate) input: String,
    pub(crate) target_window_count: usize,
    pub(crate) windows: Vec<ProductionMaterializedWindow>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProductionDecodePlan {
    pub(crate) recipe: String,
    pub(crate) target_global_law_id: String,
    pub(crate) default_local_chunk_bytes: usize,
    pub(crate) target_window_count: usize,
    pub(crate) inputs: Vec<ProductionDecodeInputPlan>,
}

impl ProductionReplayArtifact {
    pub(crate) fn try_from_truth_artifact(artifact: &LawProgramArtifact) -> Result<Self> {
        Self::try_from_truth_artifact_compact(artifact)
    }

    pub(crate) fn try_from_truth_artifact_compact(
        artifact: &LawProgramArtifact,
    ) -> Result<Self> {
        let default_local_chunk_bytes = artifact.summary.default_local_chunk_bytes;

        let mut chunk_overrides = artifact
            .windows
            .iter()
            .filter(|row| row.selected_chunk_bytes != default_local_chunk_bytes)
            .map(|row| ProductionChunkOverride {
                input_index: row.input_index,
                target_ordinal: row.target_ordinal,
                selected_chunk_bytes: row.selected_chunk_bytes,
            })
            .collect::<Vec<_>>();
        chunk_overrides.sort_by_key(|row| (row.input_index, row.target_ordinal));
        chunk_overrides.dedup_by_key(|row| (row.input_index, row.target_ordinal));

        let mut bridge_segments = artifact
            .bridge_segments
            .iter()
            .map(|row| ProductionBridgeSegment {
                input_index: row.input_index,
                segment_idx: row.segment_idx,
                start_target_ordinal: row.start_target_ordinal,
                end_target_ordinal: row.end_target_ordinal,
                window_count: row.window_count,
            })
            .collect::<Vec<_>>();
        bridge_segments.sort_by_key(|row| {
            (
                row.input_index,
                row.start_target_ordinal,
                row.end_target_ordinal,
                row.segment_idx,
            )
        });
        bridge_segments.dedup_by_key(|row| {
            (
                row.input_index,
                row.start_target_ordinal,
                row.end_target_ordinal,
                row.segment_idx,
            )
        });

        let mut base_window_manifest = artifact
            .windows
            .iter()
            .map(|row| ProductionWindowManifestRow {
                input_index: row.input_index,
                window_idx: row.window_idx,
                target_ordinal: row.target_ordinal,
                start: row.start,
                end: row.end,
                span_bytes: row.span_bytes,
                selected_chunk_bytes: row.selected_chunk_bytes,
            })
            .collect::<Vec<_>>();
        base_window_manifest.sort_by_key(|row| {
            (
                row.input_index,
                row.target_ordinal,
                row.window_idx,
            )
        });
        base_window_manifest
            .dedup_by_key(|row| (row.input_index, row.target_ordinal, row.window_idx));

        let window_manifest = with_internal_gap_fill_rows(
            &artifact.config,
            default_local_chunk_bytes,
            base_window_manifest,
        )?;

        let compact_selected_window_materialization_rows =
            collect_selected_window_materialization(artifact, &window_manifest)?;
        let compact_selected_window_materialization_zstd =
            Self::encode_compact_selected_window_materialization_zstd(
                &compact_selected_window_materialization_rows,
            )?;

        Ok(Self {
            config: production_compact_replay_config(&artifact.config)?,
            summary: ProductionArtifactSummary {
                target_global_law_id: artifact.summary.target_global_law_id.clone(),
                default_local_chunk_bytes,
                target_window_count: artifact.summary.target_window_count,
                override_path_mode: artifact.summary.override_path_mode.clone(),
                override_path_bytes_exact: artifact.summary.override_path_bytes_exact,
                selected_override_window_count: artifact.summary.selected_override_window_count,
                bridge_object_kind: artifact.summary.bridge_object_kind.clone(),
                bridge_object_count: artifact.summary.bridge_object_count,
                bridge_object_window_count: artifact.summary.bridge_object_window_count,
                bridge_object_path_mode: artifact.summary.bridge_object_path_mode.clone(),
                bridge_object_path_bytes_exact: artifact.summary.bridge_object_path_bytes_exact,
            },
            window_manifest,
            selected_window_materialization: Vec::new(),
            compact_selected_window_materialization_zstd,
            chunk_overrides,
            bridge_segments,
        })
    }

    pub(crate) fn from_truth_artifact(artifact: &LawProgramArtifact) -> Self {
        Self::from_truth_artifact_compact(artifact)
    }

    pub(crate) fn from_truth_artifact_compact(artifact: &LawProgramArtifact) -> Self {
        Self::try_from_truth_artifact_compact(artifact).unwrap_or_else(|_| Self {
            config: artifact.config.clone(),
            summary: ProductionArtifactSummary {
                target_global_law_id: artifact.summary.target_global_law_id.clone(),
                default_local_chunk_bytes: artifact.summary.default_local_chunk_bytes,
                target_window_count: artifact.summary.target_window_count,
                override_path_mode: artifact.summary.override_path_mode.clone(),
                override_path_bytes_exact: artifact.summary.override_path_bytes_exact,
                selected_override_window_count: artifact.summary.selected_override_window_count,
                bridge_object_kind: artifact.summary.bridge_object_kind.clone(),
                bridge_object_count: artifact.summary.bridge_object_count,
                bridge_object_window_count: artifact.summary.bridge_object_window_count,
                bridge_object_path_mode: artifact.summary.bridge_object_path_mode.clone(),
                bridge_object_path_bytes_exact: artifact.summary.bridge_object_path_bytes_exact,
            },
            window_manifest: {
                let mut base_window_manifest = artifact
                    .windows
                    .iter()
                    .map(|row| ProductionWindowManifestRow {
                        input_index: row.input_index,
                        window_idx: row.window_idx,
                        target_ordinal: row.target_ordinal,
                        start: row.start,
                        end: row.end,
                        span_bytes: row.span_bytes,
                        selected_chunk_bytes: row.selected_chunk_bytes,
                    })
                    .collect::<Vec<_>>();
                base_window_manifest.sort_by_key(|row| {
                    (
                        row.input_index,
                        row.target_ordinal,
                        row.window_idx,
                    )
                });
                base_window_manifest
                    .dedup_by_key(|row| (row.input_index, row.target_ordinal, row.window_idx));
                with_internal_gap_fill_rows(
                    &artifact.config,
                    artifact.summary.default_local_chunk_bytes,
                    base_window_manifest,
                )
                .unwrap_or_default()
            },
            selected_window_materialization: Vec::new(),
            compact_selected_window_materialization_zstd: Vec::new(),
            chunk_overrides: artifact
                .windows
                .iter()
                .filter(|row| row.selected_chunk_bytes != artifact.summary.default_local_chunk_bytes)
                .map(|row| ProductionChunkOverride {
                    input_index: row.input_index,
                    target_ordinal: row.target_ordinal,
                    selected_chunk_bytes: row.selected_chunk_bytes,
                })
                .collect::<Vec<_>>(),
            bridge_segments: artifact
                .bridge_segments
                .iter()
                .map(|row| ProductionBridgeSegment {
                    input_index: row.input_index,
                    segment_idx: row.segment_idx,
                    start_target_ordinal: row.start_target_ordinal,
                    end_target_ordinal: row.end_target_ordinal,
                    window_count: row.window_count,
                })
                .collect::<Vec<_>>(),
        })
    }

    pub(crate) fn try_from_truth_artifact_retained(artifact: &LawProgramArtifact) -> Result<Self> {
        let default_local_chunk_bytes = artifact.summary.default_local_chunk_bytes;

        let mut chunk_overrides = artifact
            .windows
            .iter()
            .filter(|row| row.selected_chunk_bytes != default_local_chunk_bytes)
            .map(|row| ProductionChunkOverride {
                input_index: row.input_index,
                target_ordinal: row.target_ordinal,
                selected_chunk_bytes: row.selected_chunk_bytes,
            })
            .collect::<Vec<_>>();
        chunk_overrides.sort_by_key(|row| (row.input_index, row.target_ordinal));

        let mut bridge_segments = artifact
            .bridge_segments
            .iter()
            .map(|row| ProductionBridgeSegment {
                input_index: row.input_index,
                segment_idx: row.segment_idx,
                start_target_ordinal: row.start_target_ordinal,
                end_target_ordinal: row.end_target_ordinal,
                window_count: row.window_count,
            })
            .collect::<Vec<_>>();
        bridge_segments.sort_by_key(|row| {
            (
                row.input_index,
                row.start_target_ordinal,
                row.end_target_ordinal,
                row.segment_idx,
            )
        });

        let base_window_manifest = artifact
            .windows
            .iter()
            .map(|row| ProductionWindowManifestRow {
                input_index: row.input_index,
                window_idx: row.window_idx,
                target_ordinal: row.target_ordinal,
                start: row.start,
                end: row.end,
                span_bytes: row.span_bytes,
                selected_chunk_bytes: row.selected_chunk_bytes,
            })
            .collect::<Vec<_>>();
        let window_manifest = with_internal_gap_fill_rows(
            &artifact.config,
            default_local_chunk_bytes,
            base_window_manifest,
        )?;

        let config = production_retained_replay_config(&artifact.config)?;
        let selected_window_materialization =
            collect_selected_window_materialization(artifact, &window_manifest)?;

        Ok(Self {
            config,
            summary: ProductionArtifactSummary {
                target_global_law_id: artifact.summary.target_global_law_id.clone(),
                default_local_chunk_bytes,
                target_window_count: artifact.summary.target_window_count,
                override_path_mode: artifact.summary.override_path_mode.clone(),
                override_path_bytes_exact: artifact.summary.override_path_bytes_exact,
                selected_override_window_count: artifact.summary.selected_override_window_count,
                bridge_object_kind: artifact.summary.bridge_object_kind.clone(),
                bridge_object_count: artifact.summary.bridge_object_count,
                bridge_object_window_count: artifact.summary.bridge_object_window_count,
                bridge_object_path_mode: artifact.summary.bridge_object_path_mode.clone(),
                bridge_object_path_bytes_exact: artifact.summary.bridge_object_path_bytes_exact,
            },
            window_manifest,
            selected_window_materialization,
            compact_selected_window_materialization_zstd: Vec::new(),
            chunk_overrides,
            bridge_segments,
        })
    }

    pub(crate) fn from_truth_artifact_retained(artifact: &LawProgramArtifact) -> Self {
        Self::try_from_truth_artifact_retained(artifact)
            .unwrap_or_else(|_| Self::from_truth_artifact(artifact))
    }

    pub(crate) fn ordered_window_manifest(&self) -> Vec<ProductionWindowManifestRow> {
        let mut rows = self.window_manifest.clone();
        rows.sort_by_key(|row| (row.input_index, row.target_ordinal, row.window_idx));
        rows
    }

    pub(crate) fn ordered_selected_window_materialization(
        &self,
    ) -> Vec<ProductionSelectedWindowMaterialization> {
        let mut rows = self.selected_window_materialization.clone();
        rows.sort_by_key(|row| (row.input_index, row.target_ordinal, row.window_idx));
        rows
    }

    pub(crate) fn chunk_override_map(&self) -> BTreeMap<(usize, usize), usize> {
        let mut out = BTreeMap::<(usize, usize), usize>::new();
        for row in &self.chunk_overrides {
            out.insert((row.input_index, row.target_ordinal), row.selected_chunk_bytes);
        }

        if out.is_empty() && self.is_compact_shipping_artifact() {
            for row in &self.window_manifest {
                if row.selected_chunk_bytes != self.summary.default_local_chunk_bytes {
                    out.entry((row.input_index, row.target_ordinal))
                        .or_insert(row.selected_chunk_bytes);
                }
            }
        }

        out
    }

    pub(crate) fn selected_window_materialization_map(
        &self,
    ) -> BTreeMap<(usize, usize, usize), Vec<u8>> {
        let mut out = BTreeMap::<(usize, usize, usize), Vec<u8>>::new();
        for row in &self.selected_window_materialization {
            out.insert(
                (row.input_index, row.target_ordinal, row.window_idx),
                row.materialized_bytes.clone(),
            );
        }
        out
    }

    pub(crate) fn has_compact_selected_window_materialization_zstd(&self) -> bool {
        !self.compact_selected_window_materialization_zstd.is_empty()
    }

    pub(crate) fn materialization_rows_for_decode(
        &self,
    ) -> Result<Vec<ProductionSelectedWindowMaterialization>> {
        if !self.selected_window_materialization.is_empty() {
            return Ok(self.ordered_selected_window_materialization());
        }
        self.decode_compact_selected_window_materialization_zstd()
    }

    pub(crate) fn selected_window_materialization_map_for_decode(
        &self,
    ) -> Result<BTreeMap<(usize, usize, usize), Vec<u8>>> {
        let mut out = BTreeMap::<(usize, usize, usize), Vec<u8>>::new();
        for row in self.materialization_rows_for_decode()? {
            out.insert(
                (row.input_index, row.target_ordinal, row.window_idx),
                row.materialized_bytes,
            );
        }
        Ok(out)
    }

    pub(crate) fn validate_for_decode(&self) -> Result<()> {
        self.validate_decode_shape(true)
    }

    pub(crate) fn validate_for_reconstructive_decode(&self) -> Result<()> {
        self.validate_decode_shape(false)
    }


    pub(crate) fn has_selected_window_materialization(&self) -> bool {
        !self.selected_window_materialization.is_empty()
    }

    pub(crate) fn is_compact_shipping_artifact(&self) -> bool {
        !self.window_manifest.is_empty() && self.selected_window_materialization.is_empty()
    }

    fn validate_decode_shape(&self, require_materialization: bool) -> Result<()> {
        if self.summary.target_window_count > self.window_manifest.len() {
            bail!(
                "production artifact target_window_count={} exceeds window_manifest_count={}",
                self.summary.target_window_count,
                self.window_manifest.len()
            );
        }

        let materialization_rows = if require_materialization {
            self.materialization_rows_for_decode()?
        } else {
            self.selected_window_materialization.clone()
        };

        if require_materialization
            && self.window_manifest.len() != materialization_rows.len()
        {
            bail!(
                "production artifact window_manifest_count={} does not match available_materialization_count={}",
                self.window_manifest.len(),
                materialization_rows.len()
            );
        }

        let overrides = self.chunk_override_map();
        let mut materialization_map = BTreeMap::<(usize, usize, usize), Vec<u8>>::new();
        for row in &materialization_rows {
            materialization_map.insert(
                (row.input_index, row.target_ordinal, row.window_idx),
                row.materialized_bytes.clone(),
            );
        }
        let mut seen = BTreeMap::<(usize, usize, usize), &ProductionWindowManifestRow>::new();
        let mut manifest_by_input = BTreeMap::<usize, Vec<&ProductionWindowManifestRow>>::new();

        for row in &self.window_manifest {
            if row.end < row.start {
                bail!(
                    "production manifest row input_index={} target_ordinal={} window_idx={} has end < start ({} < {})",
                    row.input_index,
                    row.target_ordinal,
                    row.window_idx,
                    row.end,
                    row.start
                );
            }

            let expected_span = row.end.saturating_sub(row.start);
            if row.span_bytes != expected_span {
                bail!(
                    "production manifest row input_index={} target_ordinal={} window_idx={} has span_bytes={} but expected {}",
                    row.input_index,
                    row.target_ordinal,
                    row.window_idx,
                    row.span_bytes,
                    expected_span
                );
            }

            let key = (row.input_index, row.target_ordinal, row.window_idx);
            if seen.insert(key, row).is_some() {
                bail!(
                    "production manifest has duplicate row for input_index={} target_ordinal={} window_idx={}",
                    row.input_index,
                    row.target_ordinal,
                    row.window_idx
                );
            }

            let override_key = (row.input_index, row.target_ordinal);
            if let Some(selected_chunk_bytes) = overrides.get(&override_key) {
                if *selected_chunk_bytes != row.selected_chunk_bytes {
                    bail!(
                        "production chunk override mismatch for input_index={} target_ordinal={}: manifest selected_chunk_bytes={} override selected_chunk_bytes={}",
                        row.input_index,
                        row.target_ordinal,
                        row.selected_chunk_bytes,
                        selected_chunk_bytes
                    );
                }
            } else if row.selected_chunk_bytes != self.summary.default_local_chunk_bytes {
                bail!(
                    "production manifest row input_index={} target_ordinal={} window_idx={} uses non-default selected_chunk_bytes={} without chunk override entry",
                    row.input_index,
                    row.target_ordinal,
                    row.window_idx,
                    row.selected_chunk_bytes
                );
            }

            if require_materialization {
                let materialized_bytes = materialization_map.get(&key).ok_or_else(|| {
                    anyhow!(
                        "production manifest row input_index={} target_ordinal={} window_idx={} has no selected_window_materialization entry",
                        row.input_index,
                        row.target_ordinal,
                        row.window_idx
                    )
                })?;

                if materialized_bytes.len() != row.span_bytes {
                    bail!(
                        "production selected_window_materialization input_index={} target_ordinal={} window_idx={} has {} bytes but span_bytes={}",
                        row.input_index,
                        row.target_ordinal,
                        row.window_idx,
                        materialized_bytes.len(),
                        row.span_bytes
                    );
                }
            }

            manifest_by_input.entry(row.input_index).or_default().push(row);
        }

        for row in &materialization_rows {
            let manifest_row = self.window_manifest.iter().find(|candidate| {
                candidate.input_index == row.input_index
                    && candidate.target_ordinal == row.target_ordinal
                    && candidate.window_idx == row.window_idx
            });
            let Some(manifest_row) = manifest_row else {
                bail!(
                    "production selected_window_materialization input_index={} target_ordinal={} window_idx={} has no matching manifest row",
                    row.input_index,
                    row.target_ordinal,
                    row.window_idx
                );
            };

            if row.materialized_bytes.len() != manifest_row.span_bytes {
                bail!(
                    "production selected_window_materialization input_index={} target_ordinal={} window_idx={} has {} bytes but manifest span_bytes={}",
                    row.input_index,
                    row.target_ordinal,
                    row.window_idx,
                    row.materialized_bytes.len(),
                    manifest_row.span_bytes
                );
            }
        }

        for row in &self.chunk_overrides {
            let has_manifest = self.window_manifest.iter().any(|candidate| {
                candidate.input_index == row.input_index
                    && candidate.target_ordinal == row.target_ordinal
            });
            if !has_manifest {
                bail!(
                    "production chunk override input_index={} target_ordinal={} has no matching manifest row",
                    row.input_index,
                    row.target_ordinal
                );
            }
            if row.selected_chunk_bytes == self.summary.default_local_chunk_bytes {
                bail!(
                    "production chunk override input_index={} target_ordinal={} redundantly stores default selected_chunk_bytes={}",
                    row.input_index,
                    row.target_ordinal,
                    row.selected_chunk_bytes
                );
            }
        }

        for rows in manifest_by_input.values_mut() {
            rows.sort_by_key(|row| (row.start, row.window_idx, row.target_ordinal));
        }

        for segment in &self.bridge_segments {
            if segment.end_target_ordinal < segment.start_target_ordinal {
                bail!(
                    "production bridge segment input_index={} segment_idx={} has end_target_ordinal < start_target_ordinal",
                    segment.input_index,
                    segment.segment_idx
                );
            }

            let rows = manifest_by_input
                .get(&segment.input_index)
                .ok_or_else(|| {
                    anyhow!(
                        "production bridge segment input_index={} segment_idx={} has no manifest rows for input",
                        segment.input_index,
                        segment.segment_idx
                    )
                })?;

            let covered = rows
                .iter()
                .filter(|row| {
                    row.target_ordinal >= segment.start_target_ordinal
                        && row.target_ordinal <= segment.end_target_ordinal
                })
                .count();

            if covered != segment.window_count {
                bail!(
                    "production bridge segment input_index={} segment_idx={} covers {} manifest rows but window_count={}",
                    segment.input_index,
                    segment.segment_idx,
                    covered,
                    segment.window_count
                );
            }
        }

        Ok(())
    }

    pub(crate) fn decode_plan(&self) -> Result<ProductionDecodePlan> {
        self.validate_for_decode()?;

        let materialization_map = self.selected_window_materialization_map_for_decode()?;
        let mut grouped = BTreeMap::<usize, Vec<ProductionMaterializedWindow>>::new();
        for row in self.ordered_window_manifest() {
            let key = (row.input_index, row.target_ordinal, row.window_idx);
            let materialized_bytes = materialization_map.get(&key).cloned().ok_or_else(|| {
                anyhow!(
                    "production decode plan missing selected_window_materialization for input_index={} target_ordinal={} window_idx={}",
                    row.input_index,
                    row.target_ordinal,
                    row.window_idx
                )
            })?;

            grouped.entry(row.input_index).or_default().push(ProductionMaterializedWindow {
                input_index: row.input_index,
                window_idx: row.window_idx,
                target_ordinal: row.target_ordinal,
                start: row.start,
                end: row.end,
                span_bytes: row.span_bytes,
                selected_chunk_bytes: row.selected_chunk_bytes,
                materialized_bytes,
            });
        }

        let mut inputs = Vec::<ProductionDecodeInputPlan>::with_capacity(grouped.len());
        for (input_index, mut windows) in grouped {
            windows.sort_by_key(|row| (row.start, row.window_idx, row.target_ordinal));
            let input = self
                .config
                .inputs
                .get(input_index)
                .cloned()
                .ok_or_else(|| anyhow!("production decode plan missing input path for input_index={}", input_index))?;
            inputs.push(ProductionDecodeInputPlan {
                input_index,
                input,
                target_window_count: windows.len(),
                windows,
            });
        }
        inputs.sort_by_key(|row| row.input_index);

        Ok(ProductionDecodePlan {
            recipe: self.config.recipe.clone(),
            target_global_law_id: self.summary.target_global_law_id.clone(),
            default_local_chunk_bytes: self.summary.default_local_chunk_bytes,
            target_window_count: self.summary.target_window_count,
            inputs,
        })
    }
}

fn resolve_existing_path(raw: &str) -> Result<PathBuf> {
    let path = PathBuf::from(raw);
    if path.is_absolute() {
        if path.exists() {
            return Ok(path);
        }
        bail!("path does not exist: {}", raw);
    }

    if let Ok(cwd) = std::env::current_dir() {
        for ancestor in cwd.ancestors() {
            let candidate = ancestor.join(raw);
            if candidate.exists() {
                return Ok(candidate);
            }
        }
    }

    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    for ancestor in manifest_dir.ancestors() {
        let candidate = ancestor.join(raw);
        if candidate.exists() {
            return Ok(candidate);
        }
    }

    bail!("could not resolve path: {}", raw)
}

fn production_compact_replay_config(config: &ReplayConfig) -> Result<ReplayConfig> {
    let mut out = config.clone();
    out.recipe = inline_recipe_reference(&config.recipe)?;
    out.max_ticks = 0;
    out.window_bytes = 0;
    out.step_bytes = 0;
    out.max_windows = 0;
    out.seed_from = 0;
    out.seed_count = 0;
    out.seed_step = 0;
    out.recipe_seed = 0;
    out.chunk_sweep.clear();
    out.chunk_search_objective.clear();
    out.chunk_raw_slack = 0;
    out.map_max_depth = 0;
    out.map_depth_shift = 0;
    out.boundary_band_sweep.clear();
    out.boundary_delta = 0;
    out.field_margin_sweep.clear();
    out.newline_margin_add = 0;
    out.space_to_newline_margin_add = 0;
    out.newline_share_ppm_min = 0;
    out.newline_override_budget = 0;
    out.newline_demote_margin_sweep.clear();
    out.newline_demote_keep_ppm_min = 0;
    out.newline_demote_keep_min = 0;
    out.newline_only_from_spacelike = false;
    out.merge_gap_bytes = 0;
    out.allow_overlap_scout = false;
    out.freeze_boundary_band = None;
    out.freeze_field_margin = None;
    out.freeze_newline_demote_margin = None;
    out.local_chunk_sweep.clear();
    out.local_chunk_search_objective = None;
    out.local_chunk_raw_slack = None;
    out.default_local_chunk_bytes_arg = None;
    out.tune_default_body = false;
    out.default_body_chunk_sweep = None;
    out.body_select_objective.clear();
    out.emit_body_scoreboard = false;
    out.skip_compare_surfaces = false;
    out.closure_bridge_first = false;
    out.min_override_gain_exact = 0;
    out.exact_subset_limit = 0;
    out.global_law_id_arg = None;
    Ok(out)
}

fn production_retained_replay_config(config: &ReplayConfig) -> Result<ReplayConfig> {
    let mut out = config.clone();
    out.recipe = inline_recipe_reference(&config.recipe)?;
    Ok(out)
}

fn inline_recipe_reference(raw: &str) -> Result<String> {
    if raw.starts_with("ARK1S:") {
        return Ok(raw.to_string());
    }

    let resolved = resolve_existing_path(raw)?;
    let bytes = fs::read(&resolved)
        .with_context(|| format!("read recipe {} ({})", raw, resolved.display()))?;
    let recipe = recipe_format::decode(&bytes)
        .with_context(|| format!("decode recipe {} ({})", raw, resolved.display()))?;
    Ok(ark_key::encode_ark1s(&recipe))
}

fn collect_selected_window_materialization(
    artifact: &LawProgramArtifact,
    window_manifest: &[ProductionWindowManifestRow],
) -> Result<Vec<ProductionSelectedWindowMaterialization>> {
    let mut inputs_by_index = BTreeMap::<usize, Vec<u8>>::new();
    let mut rows = Vec::<ProductionSelectedWindowMaterialization>::with_capacity(window_manifest.len());

    for row in window_manifest {
        let input_bytes = if let Some(bytes) = inputs_by_index.get(&row.input_index) {
            bytes
        } else {
            let primary_path = artifact
                .config
                .inputs
                .get(row.input_index)
                .cloned()
                .unwrap_or_default();
            let resolved = resolve_existing_path(&primary_path).or_else(|_| {
                artifact
                    .windows
                    .iter()
                    .find(|candidate| candidate.input_index == row.input_index)
                    .map(|candidate| resolve_existing_path(&candidate.input))
                    .unwrap_or_else(|| Err(anyhow!(
                        "production materialization missing path for input_index={}",
                        row.input_index
                    )))
            })?;
            let bytes = fs::read(&resolved)
                .with_context(|| format!("read input {}", resolved.display()))?;
            inputs_by_index.insert(row.input_index, bytes);
            inputs_by_index
                .get(&row.input_index)
                .expect("inserted input bytes")
        };

        if row.end > input_bytes.len() || row.start > row.end {
            bail!(
                "truth artifact window input_index={} target_ordinal={} window_idx={} out of range start={} end={} len={}",
                row.input_index,
                row.target_ordinal,
                row.window_idx,
                row.start,
                row.end,
                input_bytes.len()
            );
        }

        rows.push(ProductionSelectedWindowMaterialization {
            input_index: row.input_index,
            window_idx: row.window_idx,
            target_ordinal: row.target_ordinal,
            materialized_bytes: input_bytes[row.start..row.end].to_vec(),
        });
    }

    rows.sort_by_key(|row| (row.input_index, row.target_ordinal, row.window_idx));
    Ok(rows)
}

fn with_internal_gap_fill_rows(
    _config: &ReplayConfig,
    default_local_chunk_bytes: usize,
    rows: Vec<ProductionWindowManifestRow>,
) -> Result<Vec<ProductionWindowManifestRow>> {
    let mut grouped = BTreeMap::<usize, Vec<ProductionWindowManifestRow>>::new();
    for row in rows {
        grouped.entry(row.input_index).or_default().push(row);
    }

    let mut out = Vec::<ProductionWindowManifestRow>::new();
    let mut synthetic_target_ordinal = usize::MAX;

    for (input_index, mut input_rows) in grouped {
        input_rows.sort_by_key(|row| (row.start, row.window_idx, row.target_ordinal));

        let mut previous: Option<ProductionWindowManifestRow> = None;
        for row in input_rows {
            if let Some(prev) = previous.as_ref() {
                if row.start > prev.end {
                    let mut gap_start = prev.end;
                    let mut synthetic_window_idx = prev.window_idx.saturating_add(1);

                    while gap_start < row.start {
                        let gap_end = row.start;
                        let span_bytes = gap_end.saturating_sub(gap_start);
                        if span_bytes == 0 {
                            bail!(
                                "production gap fill for input_index={} produced zero-span row between start={} end={}",
                                input_index,
                                gap_start,
                                row.start
                            );
                        }

                        out.push(ProductionWindowManifestRow {
                            input_index,
                            window_idx: synthetic_window_idx,
                            target_ordinal: synthetic_target_ordinal,
                            start: gap_start,
                            end: gap_end,
                            span_bytes,
                            selected_chunk_bytes: default_local_chunk_bytes,
                        });

                        synthetic_target_ordinal = synthetic_target_ordinal.saturating_sub(1);
                        synthetic_window_idx = synthetic_window_idx.saturating_add(1);
                        gap_start = gap_end;
                    }
                }
            }

            out.push(row.clone());
            previous = Some(row);
        }
    }

    out.sort_by_key(|row| (row.input_index, row.target_ordinal, row.window_idx));
    Ok(out)
}


#[derive(Clone, Debug)]
pub(crate) struct ReplayEvalRow {
    pub(crate) input_index: usize,
    pub(crate) input: String,
    pub(crate) window_idx: usize,
    pub(crate) target_ordinal: usize,
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) selected_chunk_bytes: usize,
    pub(crate) searched_payload_exact: usize,
    pub(crate) artifact_selected_payload_exact: usize,
    pub(crate) replay_payload_exact: usize,
    pub(crate) delta_vs_artifact_exact: i64,
    pub(crate) delta_vs_searched_exact: i64,
    pub(crate) field_match_pct: f64,
    pub(crate) collapse_90_flag: bool,
    pub(crate) newline_extinct_flag: bool,
    pub(crate) newline_floor_used: usize,
}

#[derive(Clone, Debug)]
pub(crate) struct ReplayFileSummary {
    pub(crate) input: String,
    pub(crate) searched_total_piecewise_payload_exact: i64,
    pub(crate) artifact_selected_total_piecewise_payload_exact: i64,
    pub(crate) replay_selected_total_piecewise_payload_exact: i64,
    pub(crate) searched_target_window_payload_exact: usize,
    pub(crate) artifact_selected_target_window_payload_exact: usize,
    pub(crate) replay_target_window_payload_exact: usize,
    pub(crate) override_path_bytes_exact: usize,
    pub(crate) target_window_count: usize,
    pub(crate) drift_exact: i64,
    pub(crate) improved_vs_searched_count: usize,
    pub(crate) equal_vs_searched_count: usize,
    pub(crate) worsened_vs_searched_count: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SurfaceScoreboard {
    pub(crate) searched_total_piecewise_payload_exact: i64,
    pub(crate) artifact_selected_total_piecewise_payload_exact: i64,
    pub(crate) replay_selected_total_piecewise_payload_exact: i64,
    pub(crate) frozen_total_piecewise_payload_exact: Option<i64>,
    pub(crate) split_total_piecewise_payload_exact: Option<i64>,
    pub(crate) bridge_total_piecewise_payload_exact: Option<i64>,
    pub(crate) best_surface: String,
    pub(crate) best_total_piecewise_payload_exact: i64,
    pub(crate) best_delta_vs_artifact_exact: i64,
}

impl SurfaceScoreboard {
    pub(crate) fn effective_total_piecewise_payload_exact(&self) -> i64 {
        self.best_total_piecewise_payload_exact
    }

    pub(crate) fn effective_surface_beats_artifact(&self) -> bool {
        self.best_total_piecewise_payload_exact
            < self.artifact_selected_total_piecewise_payload_exact
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BodyCandidateRole {
    BodyCandidate,
    AnchoredOverlayBaseline,
    AnchoredOverlayCandidate,
}

impl BodyCandidateRole {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::BodyCandidate => "body-candidate",
            Self::AnchoredOverlayBaseline => "anchored-overlay-baseline",
            Self::AnchoredOverlayCandidate => "anchored-overlay-candidate",
        }
    }

    pub(crate) fn sort_rank(self) -> u8 {
        match self {
            Self::BodyCandidate => 0,
            Self::AnchoredOverlayBaseline => 1,
            Self::AnchoredOverlayCandidate => 2,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ArtifactByteLedger {
    pub(crate) total_bytes_exact: usize,
    pub(crate) header_bytes_exact: usize,
    pub(crate) config_bytes_exact: usize,
    pub(crate) summary_bytes_exact: usize,
    pub(crate) file_table_count_bytes_exact: usize,
    pub(crate) file_rows_bytes_exact: usize,
    pub(crate) window_table_count_bytes_exact: usize,
    pub(crate) window_rows_bytes_exact: usize,
    pub(crate) override_table_count_bytes_exact: usize,
    pub(crate) override_rows_bytes_exact: usize,
    pub(crate) bridge_table_count_bytes_exact: usize,
    pub(crate) bridge_rows_bytes_exact: usize,
}

impl ArtifactByteLedger {
    pub(crate) fn core_bytes_exact(&self) -> usize {
        self.config_bytes_exact
            .saturating_add(self.summary_bytes_exact)
    }

    pub(crate) fn table_count_bytes_exact(&self) -> usize {
        self.file_table_count_bytes_exact
            .saturating_add(self.window_table_count_bytes_exact)
            .saturating_add(self.override_table_count_bytes_exact)
            .saturating_add(self.bridge_table_count_bytes_exact)
    }

    pub(crate) fn metadata_rows_bytes_exact(&self) -> usize {
        self.file_rows_bytes_exact
            .saturating_add(self.window_rows_bytes_exact)
            .saturating_add(self.override_rows_bytes_exact)
            .saturating_add(self.bridge_rows_bytes_exact)
    }

    pub(crate) fn non_header_bytes_exact(&self) -> usize {
        self.total_bytes_exact
            .saturating_sub(self.header_bytes_exact)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ParsedCsvSections {
    pub(crate) summary_rows: Vec<BTreeMap<String, String>>,
    pub(crate) file_rows: Vec<BTreeMap<String, String>>,
    pub(crate) window_rows: Vec<BTreeMap<String, String>>,
    pub(crate) override_selected_rows: Vec<BTreeMap<String, String>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ManifestWindowPos {
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) span_bytes: usize,
}

#[derive(Clone, Debug)]
pub(crate) struct FrozenEvalRow {
    pub(crate) compact_field_total_payload_exact: usize,
    pub(crate) field_match_pct: f64,
    pub(crate) field_pred_collapse_90_flag: bool,
    pub(crate) field_newline_extinct_flag: bool,
    pub(crate) field_newline_floor_used: usize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ClosureShapeMetrics {
    pub(crate) override_count: usize,
    pub(crate) override_run_count: usize,
    pub(crate) max_override_run_length: usize,
    pub(crate) untouched_window_count: usize,
    pub(crate) override_density_ppm: u32,
    pub(crate) untouched_window_pct_ppm: u32,
    pub(crate) mode_penalty_exact: usize,
    pub(crate) closure_penalty_exact: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BridgeObjectKind {
    None,
    Singleton,
    Run,
    SparseFamily,
}

impl BridgeObjectKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Singleton => "singleton",
            Self::Run => "run",
            Self::SparseFamily => "sparse-family",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BodyCandidateScore {
    pub(crate) role: BodyCandidateRole,
    pub(crate) chunk_bytes: usize,
    pub(crate) selected_total_piecewise_payload_exact: i64,
    pub(crate) closure_total_exact: i64,
    pub(crate) closure_penalty_exact: usize,
    pub(crate) bridge_closure_total_exact: i64,
    pub(crate) bridge_closure_penalty_exact: usize,
    pub(crate) mode_penalty_exact: usize,
    pub(crate) selected_target_window_payload_exact: usize,
    pub(crate) selected_override_window_count: usize,
    pub(crate) bridge_segment_count: usize,
    pub(crate) bridge_window_count: usize,
    pub(crate) bridge_object_kind: String,
    pub(crate) bridge_object_count: usize,
    pub(crate) bridge_object_window_count: usize,
    pub(crate) bridge_object_path_mode: String,
    pub(crate) bridge_object_path_bytes_exact: usize,
    pub(crate) override_run_count: usize,
    pub(crate) max_override_run_length: usize,
    pub(crate) override_path_bytes_exact: usize,
    pub(crate) projected_default_total_piecewise_payload_exact: i64,
    pub(crate) target_window_count: usize,
    pub(crate) untouched_window_count: usize,
    pub(crate) override_density_ppm: u32,
    pub(crate) untouched_window_pct_ppm: u32,
    pub(crate) best_surface: String,
    pub(crate) best_total_piecewise_payload_exact: i64,
    pub(crate) best_delta_vs_piecewise_exact: i64,
    pub(crate) frozen_total_piecewise_payload_exact: Option<i64>,
    pub(crate) split_total_piecewise_payload_exact: Option<i64>,
    pub(crate) bridge_total_piecewise_payload_exact: Option<i64>,
    pub(crate) surface_beats_piecewise: bool,
    pub(crate) overlay_decision_status: Option<String>,
    pub(crate) overlay_decision_reason: Option<String>,
    pub(crate) overlay_comparator: Option<String>,
    pub(crate) overlay_pair_chunk_bytes: Option<usize>,
}

impl BodyCandidateScore {
    pub(crate) fn effective_total_piecewise_payload_exact(&self) -> i64 {
        self.best_total_piecewise_payload_exact
    }

    pub(crate) fn effective_closure_total_exact(&self, use_bridge_closure: bool) -> i64 {
        if use_bridge_closure {
            self.bridge_closure_total_exact
        } else {
            self.closure_total_exact
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BuildMaterialized {
    pub(crate) artifact: LawProgramArtifact,
    pub(crate) production_artifact: Option<ProductionReplayArtifact>,
    pub(crate) body_scores: Vec<BodyCandidateScore>,
    pub(crate) surface_scoreboard: Option<SurfaceScoreboard>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BodySelectObjective {
    SelectedTotal,
    ClosureTotal,
    SelectedTarget,
}

impl BodySelectObjective {
    pub(crate) fn parse(raw: &str) -> Result<Self> {
        match raw {
            "selected-total" => Ok(Self::SelectedTotal),
            "default-total" | "closure-total" => Ok(Self::ClosureTotal),
            "selected-target" => Ok(Self::SelectedTarget),
            other => bail!(
                "unsupported --body-select-objective {}; expected selected-total, closure-total, default-total, or selected-target",
                other
            ),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum OverridePathMode {
    None,
    Bridge,
    Delta,
    Runs,
    Ordinals,
}

impl OverridePathMode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Bridge => "bridge",
            Self::Delta => "delta",
            Self::Runs => "runs",
            Self::Ordinals => "ordinals",
        }
    }

    pub(crate) fn tie_rank(self) -> u8 {
        match self {
            Self::None => 0,
            Self::Bridge => 1,
            Self::Delta => 2,
            Self::Runs => 3,
            Self::Ordinals => 4,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OverridePathPlan {
    pub(crate) mode: OverridePathMode,
    pub(crate) mode_rank: u8,
    pub(crate) bytes: usize,
    pub(crate) ordinals: Vec<usize>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct OverrideCandidateRef {
    pub(crate) window_idx: usize,
    pub(crate) target_ordinal: usize,
    pub(crate) gain_exact: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SelectedFilePlan {
    pub(crate) mode: OverridePathMode,
    pub(crate) path_bytes_exact: usize,
    pub(crate) selected_window_ordinals: Vec<usize>,
    pub(crate) bridge_segment_count: usize,
    pub(crate) bridge_window_count: usize,
    pub(crate) bridge_first_penalty_exact: usize,
    pub(crate) bridge_object_kind: BridgeObjectKind,
    pub(crate) bridge_object_count: usize,
    pub(crate) bridge_object_window_count: usize,
    pub(crate) bridge_object_path_mode: OverridePathMode,
    pub(crate) bridge_object_path_bytes_exact: usize,
    pub(crate) closure_shape: ClosureShapeMetrics,
}

impl SelectedFilePlan {
    pub(crate) fn uses_bridge_object_semantics(&self) -> bool {
        self.bridge_object_kind != BridgeObjectKind::None
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OverrideSubsetScore {
    pub(crate) mode: OverridePathMode,
    pub(crate) mode_rank: u8,
    pub(crate) ordinals: Vec<usize>,
    pub(crate) total_gain_exact: i64,
    pub(crate) path_bytes_exact: usize,
    pub(crate) selected_count: usize,
    pub(crate) run_count: usize,
    pub(crate) max_run_length: usize,
    pub(crate) closure_shape: ClosureShapeMetrics,
    pub(crate) codec_net_total_delta_exact: i64,
    pub(crate) closure_net_total_delta_exact: i64,
    pub(crate) bridge_segment_count: usize,
    pub(crate) bridge_window_count: usize,
    pub(crate) bridge_first_penalty_exact: usize,
    pub(crate) bridge_first_net_total_delta_exact: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OverrideFrontierCandidate {
    pub(crate) ordinals: Vec<usize>,
    pub(crate) total_gain_exact: i64,
    pub(crate) selected_count: usize,
    pub(crate) run_count: usize,
    pub(crate) max_run_length: usize,
    pub(crate) path_bytes_exact: usize,
    pub(crate) codec_net_total_delta_exact: i64,
    pub(crate) closure_net_total_delta_exact: i64,
    pub(crate) bridge_segment_count: usize,
    pub(crate) bridge_window_count: usize,
    pub(crate) bridge_first_penalty_exact: usize,
    pub(crate) bridge_first_net_total_delta_exact: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OverrideFrontierDiagnostics {
    pub(crate) search_mode: String,
    pub(crate) candidate_count: usize,
    pub(crate) best_empty: OverrideFrontierCandidate,
    pub(crate) best_non_empty_selected: Option<OverrideFrontierCandidate>,
    pub(crate) best_non_empty_closure: Option<OverrideFrontierCandidate>,
    pub(crate) best_non_empty_bridge: Option<OverrideFrontierCandidate>,
}