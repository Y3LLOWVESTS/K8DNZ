use std::fs;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use super::replay::{
    build_production_decode_plan, production_artifact_is_compact_reconstructive_ready,
    production_recipe_reference_is_inline, production_replay_missing_fields,
    production_replay_next_step, replay_production_artifact,
    validate_production_artifact_for_decoder,
    validate_production_artifact_for_reconstructive_decoder,
};
use super::types::{
    LawProgramArtifact, ProductionReplayArtifact, ProgramBridgeSegment, ProgramFile,
    ProgramOverride, ProgramSummary, ProgramWindow, ReplayConfig,
};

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
            "k8dnz_apex_law_program_tests_{}_{}.bin",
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
    LawProgramArtifact {
        config: ReplayConfig {
            recipe: "configs/tuned_validated.k8r".to_string(),
            inputs: vec![input_path.to_string()],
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
        summary: ProgramSummary {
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
            artifact_selection_reason: "baseline finalist selected before anchored overlay".to_string(),
            artifact_selection_used_bridge_comparator: false,
            artifact_selection_bridge_tie_codec_improved: false,
            artifact_selection_baseline_chunk_bytes: 96,
            artifact_selection_overlay_chunk_bytes: None,
        },
        files: vec![ProgramFile {
            input: input_path.to_string(),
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
            ProgramWindow {
                input_index: 0,
                input: input_path.to_string(),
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
            ProgramWindow {
                input_index: 0,
                input: input_path.to_string(),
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
        overrides: vec![ProgramOverride {
            input_index: 0,
            input: input_path.to_string(),
            window_idx: 1,
            target_ordinal: 1,
            best_chunk_bytes: 96,
            default_payload_exact: 110,
            best_payload_exact: 105,
            gain_exact: 5,
        }],
        bridge_segments: vec![ProgramBridgeSegment {
            input_index: 0,
            input: input_path.to_string(),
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

fn fixture_artifact() -> LawProgramArtifact {
    fixture_artifact_with_input("text/Genesis1.txt")
}

#[test]
fn production_replay_direct_reconstructs_materialized_bytes() {
    let input = TempInputFixture::new(512);
    let truth = fixture_artifact_with_input(&input.path_string());
    let production = ProductionReplayArtifact::from_truth_artifact_retained(&truth);

    validate_production_artifact_for_decoder(&production).unwrap();
    let plan = build_production_decode_plan(&production).unwrap();
    assert_eq!(plan.inputs.len(), 1);
    assert!(plan.recipe.starts_with("ARK1S:"));
    assert_eq!(plan.inputs[0].input, truth.config.inputs[0]);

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
fn production_compact_artifact_encode_decode_roundtrip_reconstructs_exact_bytes() {
    let input = TempInputFixture::new(512);
    let mut truth = fixture_artifact_with_input(&input.path_string());

    truth.config.default_local_chunk_bytes_arg = Some(64);
    truth.summary.default_local_chunk_bytes = 64;
    truth.summary.artifact_selection_baseline_chunk_bytes = 64;
    truth.files[0].bridge_object_kind = "run".to_string();
    truth.files[0].bridge_object_count = 1;
    truth.files[0].bridge_object_window_count = 1;
    truth.files[0].bridge_object_path_mode = "bridge".to_string();
    truth.files[0].bridge_object_path_bytes_exact = 1;
    truth.windows[0].searched_chunk_bytes = 64;
    truth.windows[0].best_chunk_bytes = 64;
    truth.windows[0].selected_chunk_bytes = 64;
    truth.windows[1].searched_chunk_bytes = 64;
    truth.windows[1].best_chunk_bytes = 96;
    truth.windows[1].selected_chunk_bytes = 96;

    let compact = ProductionReplayArtifact::from_truth_artifact(&truth);
    let bytes = compact.encode().unwrap();
    let decoded = ProductionReplayArtifact::decode(&bytes).unwrap();

    assert!(decoded.selected_window_materialization.is_empty());
    assert!(decoded.has_compact_selected_window_materialization_zstd());
    assert_eq!(decoded.chunk_override_map().get(&(0, 1)), Some(&96usize));

    let outcome = replay_production_artifact(&decoded).unwrap();
    assert_eq!(outcome.decode_path, "artifact_via_compact_materialization_blob");
    assert!(!outcome.used_source_slices);
    assert_eq!(outcome.inputs.len(), 1);
    assert_eq!(outcome.inputs[0].bytes, input.bytes);
}

#[test]
fn production_replay_direct_reconstructs_exact_bytes_even_after_source_file_is_removed() {
    let input = TempInputFixture::new(512);
    let original_bytes = input.bytes.clone();
    let original_path = input.path.clone();

    let truth = fixture_artifact_with_input(&input.path_string());
    let production = ProductionReplayArtifact::from_truth_artifact_retained(&truth);

    drop(input);
    assert!(
        !original_path.exists(),
        "fixture source path should be removed before retained replay proof"
    );

    let outcome = replay_production_artifact(&production).unwrap();

    assert_eq!(outcome.decode_path, "artifact_direct");
    assert!(!outcome.used_source_slices);
    assert_eq!(outcome.inputs.len(), 1);
    assert_eq!(outcome.inputs[0].bytes, original_bytes);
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
fn production_replay_helper_statuses_are_truthful() {
    let truth = fixture_artifact();
    let retained = ProductionReplayArtifact::from_truth_artifact_retained(&truth);

    assert_eq!(production_replay_missing_fields(&retained).unwrap(), Vec::<String>::new());
    assert_eq!(production_replay_next_step(&retained).unwrap(), "none");

    let production = ProductionReplayArtifact::from_truth_artifact(&truth);
    assert!(production_recipe_reference_is_inline(&production));
    validate_production_artifact_for_reconstructive_decoder(&production).unwrap();
    assert!(production.has_compact_selected_window_materialization_zstd());
    assert!(production_artifact_is_compact_reconstructive_ready(&production).unwrap());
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
    validate_production_artifact_for_reconstructive_decoder(&production).unwrap();
}