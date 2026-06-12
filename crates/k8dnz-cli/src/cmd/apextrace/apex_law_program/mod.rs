mod args;
mod bincodec;
mod build;
mod exec;
mod parse;
mod plan;
mod replay;
mod report;
mod types;

#[cfg(test)]
mod tests;

use anyhow::{anyhow, bail, Context, Result};
use clap::Parser;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;

use self::args::{BuildArgs, Cli, Cmd, InspectArgs, ReplayArgs};
use self::build::{materialize_build, materialize_build_public_ark1};
use self::exec::{resolve_k8dnz_cli_exe, run_surface_scoreboard};
use self::replay::{
    materialize_truth_artifact_inputs, production_artifact_is_compact_reconstructive_ready,
    production_replay_missing_fields, production_replay_next_step,
    replay_artifact, replay_production_artifact, ProductionDecodedInput,
};
use self::report::{
    render_artifact_report, render_production_artifact_report,
    render_production_replay_gap_report, render_production_replay_report, render_replay_report,
};
use self::types::{LawProgramArtifact, ProductionReplayArtifact};

pub(crate) fn main_entry() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Build(args) => run_build(args),
        Cmd::Inspect(args) => run_inspect(args),
        Cmd::Replay(args) => run_replay(args),
    }
}

pub(crate) fn build_truth_artifact_default(
    input_path: &str,
    output_dir: &str,
    reports_dir: &str,
) -> Result<PathBuf> {
    let input = Path::new(input_path);
    let output_root = Path::new(output_dir);
    let reports_root = Path::new(reports_dir);

    fs::create_dir_all(output_root)
        .with_context(|| format!("create output directory {}", output_root.display()))?;
    fs::create_dir_all(reports_root)
        .with_context(|| format!("create reports directory {}", reports_root.display()))?;

    let stem = input_stem(input)?;
    let artifact_path = output_root.join(format!("{}.ark1", stem));
    let report_path = reports_root.join(format!("{}_build.txt", stem));

    let window_bytes = 256usize;
    let step_bytes = 256usize;
    let max_windows = recommended_public_max_windows(input_path, window_bytes, step_bytes)?;

    let args = BuildArgs {
        recipe: "configs/tuned_validated.k8r".to_string(),
        inputs: vec![input_path.to_string()],
        max_ticks: 20_000_000,
        window_bytes,
        step_bytes,
        max_windows,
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
        newline_margin_add: 96,
        space_to_newline_margin_add: 64,
        newline_share_ppm_min: 550_000,
        newline_override_budget: 0,
        newline_demote_margin_sweep: "0,4".to_string(),
        newline_demote_keep_ppm_min: 150_000,
        newline_demote_keep_min: 1,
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
        tune_default_body: false,
        default_body_chunk_sweep: None,
        body_select_objective: "selected-total".to_string(),
        emit_body_scoreboard: false,
        skip_compare_surfaces: false,
        closure_bridge_first: false,
        min_override_gain_exact: 1,
        exact_subset_limit: 12,
        global_law_id: None,
        top_rows: 12,
        out: artifact_path.display().to_string(),
        out_report: Some(report_path.display().to_string()),
        out_ark2: None,
    };

    let cli_exe = resolve_k8dnz_cli_exe()?;
    let (materialized, compact_artifact) = materialize_build_public_ark1(&cli_exe, &args)?;
    let bytes = compact_artifact.encode()?;
    let artifact_path_string = artifact_path.display().to_string();

    fs::write(&artifact_path, &bytes)
        .with_context(|| format!("write compact ark1 {}", artifact_path.display()))?;

    let missing_fields = production_replay_missing_fields(&compact_artifact).unwrap_or_default();
    let missing_fields_csv = if missing_fields.is_empty() {
        "none".to_string()
    } else {
        missing_fields.join(",")
    };
    let standalone_decode_ready = missing_fields.is_empty();
    let compact_reconstructive_ready =
        production_artifact_is_compact_reconstructive_ready(&compact_artifact).unwrap_or(false);
    let compact_reconstructive_pending = compact_artifact.is_compact_shipping_artifact()
        && !standalone_decode_ready
        && !compact_reconstructive_ready;
    let next_step = production_replay_next_step(&compact_artifact)
        .unwrap_or_else(|_| "unknown".to_string());

    let mut report = render_production_artifact_report(
        &compact_artifact,
        &bytes,
        &artifact_path_string,
    );
    report.push_str("public_ark1_mode=compact_shipping\n");
    report.push_str("artifact_extension=.ark1\n");
    report.push_str(&format!(
        "standalone_decode_ready={}\n",
        standalone_decode_ready
    ));
    report.push_str(&format!(
        "compact_reconstructive_pending={}\n",
        compact_reconstructive_pending
    ));
    report.push_str(&format!(
        "selected_window_materialization_status={}\n",
        if compact_artifact.has_selected_window_materialization() {
            "present"
        } else if compact_artifact.has_compact_selected_window_materialization_zstd() {
            "reconstructive-blob"
        } else {
            "missing"
        }
    ));
    report.push_str(&format!(
        "window_manifest_status={}\n",
        if compact_artifact.window_manifest.is_empty() {
            "missing"
        } else {
            "present"
        }
    ));
    report.push_str(&format!(
        "decoder_gap_missing_fields={}\n",
        sanitize_report_value(&missing_fields_csv)
    ));
    report.push_str(&format!(
        "next_step={}\n",
        sanitize_report_value(&next_step)
    ));
    report.push_str(&format!(
        "source_truth_selected_total_piecewise_payload_exact={}\n",
        materialized.artifact.summary.selected_total_piecewise_payload_exact
    ));
    report.push_str(&format!(
        "source_truth_closure_total_exact={}\n",
        materialized.artifact.summary.closure_total_exact
    ));
    report.push_str(&format!("public_window_bytes={}\n", window_bytes));
    report.push_str(&format!("public_step_bytes={}\n", step_bytes));
    report.push_str(&format!("public_max_windows={}\n", max_windows));

    fs::write(&report_path, report)
        .with_context(|| format!("write report {}", report_path.display()))?;

    Ok(artifact_path)
}

pub(crate) fn replay_truth_artifact_default(
    artifact_path: &str,
    output_dir: &str,
    reports_dir: &str,
) -> Result<PathBuf> {
    let artifact_bytes = fs::read(artifact_path)
        .with_context(|| format!("read artifact {}", artifact_path))?;

    let output_root = Path::new(output_dir);
    let reports_root = Path::new(reports_dir);
    fs::create_dir_all(output_root)
        .with_context(|| format!("create output directory {}", output_root.display()))?;
    fs::create_dir_all(reports_root)
        .with_context(|| format!("create reports directory {}", reports_root.display()))?;

    let artifact_stem = input_stem(Path::new(artifact_path))?;
    let report_path = reports_root.join(format!("{}_replay.txt", artifact_stem));

    if let Ok(artifact) = ProductionReplayArtifact::decode(&artifact_bytes) {
        match replay_production_artifact(&artifact) {
            Ok(outcome) => {
                if outcome.inputs.len() != 1 {
                    bail!(
                        "ark1 -d currently supports single-input standalone .ark1 artifacts only (found {})",
                        outcome.inputs.len()
                    );
                }

                let input_name = outcome
                    .inputs
                    .first()
                    .and_then(|row| Path::new(&row.input).file_name())
                    .and_then(|row| row.to_str())
                    .filter(|row| !row.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("{}.out", artifact_stem));

                let out_file = output_root.join(input_name);
                let out_file_string = out_file.display().to_string();
                let written_paths = write_decoded_inputs(&out_file_string, &outcome.inputs)?;

                let mut report = render_production_replay_report(&artifact, artifact_path, &outcome);
                report.push_str(&format!(
                    "public_ark1_mode={}\n",
                    if artifact.is_compact_shipping_artifact() {
                        "compact_shipping"
                    } else {
                        "standalone_retained"
                    }
                ));
                report.push_str("artifact_extension=.ark1\n");
                append_output_report_fields(
                    &mut report,
                    &out_file_string,
                    &written_paths,
                    outcome.inputs.len(),
                    outcome.total_output_bytes(),
                    outcome.used_source_slices,
                );

                fs::write(&report_path, report)
                    .with_context(|| format!("write report {}", report_path.display()))?;

                return Ok(out_file);
            }
            Err(err) => {
                let missing_fields = production_replay_missing_fields(&artifact).unwrap_or_default();
                let missing_fields_csv = if missing_fields.is_empty() {
                    "none".to_string()
                } else {
                    missing_fields.join(",")
                };
                let standalone_decode_ready = missing_fields.is_empty();
                let compact_reconstructive_ready =
                    production_artifact_is_compact_reconstructive_ready(&artifact)
                        .unwrap_or(false);
                let compact_reconstructive_pending = artifact.is_compact_shipping_artifact()
                    && !standalone_decode_ready
                    && !compact_reconstructive_ready;
                let next_step = production_replay_next_step(&artifact)
                    .unwrap_or_else(|_| "unknown".to_string());

                let mut report = render_production_replay_gap_report(&artifact, artifact_path);
                report.push_str(&format!(
                    "public_ark1_mode={}\n",
                    if artifact.is_compact_shipping_artifact() {
                        "compact_shipping"
                    } else {
                        "standalone_retained"
                    }
                ));
                report.push_str("artifact_extension=.ark1\n");
                report.push_str(&format!(
                    "standalone_decode_ready={}\n",
                    standalone_decode_ready
                ));
                report.push_str(&format!(
                    "compact_reconstructive_pending={}\n",
                    compact_reconstructive_pending
                ));
                report.push_str(&format!(
                    "decoder_gap_missing_fields={}\n",
                    sanitize_report_value(&missing_fields_csv)
                ));
                report.push_str(&format!(
                    "next_step={}\n",
                    sanitize_report_value(&next_step)
                ));
                report.push_str(&format!(
                    "production_decode_error={}\n",
                    sanitize_report_value(&format!("{err:#}"))
                ));
                fs::write(&report_path, report)
                    .with_context(|| format!("write report {}", report_path.display()))?;

                if compact_reconstructive_pending {
                    bail!(
                        "compact public .ark1 detected: size-first shipping artifact is not yet standalone-decodable; next_step=wire_reconstructive_replay_for_compact_artifact"
                    );
                }

                if standalone_decode_ready {
                    bail!(
                        "standalone decode failed for .ark1 artifact {}: {:#}",
                        artifact_path,
                        err
                    );
                }

                bail!(
                    "standalone decode unavailable for .ark1 artifact {}; missing_fields={}",
                    artifact_path,
                    missing_fields_csv,
                );
            }
        }
    }

    if LawProgramArtifact::decode(&artifact_bytes).is_ok() {
        bail!(
            "legacy source-backed .ark1 detected; public ark1 -d only accepts standalone or future compact-standalone .ark1 artifacts"
        );
    }

    bail!("unsupported or corrupt .ark1 artifact: {}", artifact_path)
}

fn run_build(args: BuildArgs) -> Result<()> {
    run_build_with_options(args, true)
}

fn run_build_with_options(args: BuildArgs, allow_auto_ark2: bool) -> Result<()> {
    let cli_exe = resolve_k8dnz_cli_exe()?;
    let materialized = materialize_build(&cli_exe, &args)?;
    let bytes = materialized.artifact.encode()?;
    let production_bytes = materialized
        .production_artifact
        .as_ref()
        .map(|artifact| artifact.encode())
        .transpose()?;

    fs::write(&args.out, &bytes).with_context(|| format!("write artifact {}", args.out))?;

    let ark2_path = if allow_auto_ark2 {
        args.out_ark2
            .as_deref()
            .map(str::to_string)
            .or_else(|| infer_ark2_path(&args.out))
    } else {
        args.out_ark2.as_deref().map(str::to_string)
    };

    if let (Some(path), Some(encoded)) = (ark2_path.as_deref(), production_bytes.as_ref()) {
        fs::write(path, encoded)
            .with_context(|| format!("write production artifact {}", path))?;
    }

    let report = render_artifact_report(
        &materialized.artifact,
        &bytes,
        &args.out,
        if args.emit_body_scoreboard {
            Some(&materialized.body_scores)
        } else {
            None
        },
        materialized.surface_scoreboard.as_ref(),
    );

    if let Some(path) = args.out_report.as_deref() {
        fs::write(path, report).with_context(|| format!("write report {}", path))?;
        eprintln!(
            "apex-law-program build: artifact={} bytes={} windows={} selected_overrides={} bridge_segments={} target={} body_select_objective={} override_path_mode={} override_path_bytes_exact={} selected_total_piecewise_payload_exact={} closure_total_exact={} closure_penalty_exact={} bridge_object_kind={} bridge_object_count={} bridge_object_window_count={} artifact_selection_kind={} production_artifact_path={} production_artifact_bytes={} production_bytes_saved_exact={} best_surface={} best_total_piecewise_payload_exact={} best_delta_vs_piecewise_exact={}",
            args.out,
            bytes.len(),
            materialized.artifact.windows.len(),
            materialized.artifact.summary.selected_override_window_count,
            materialized.artifact.bridge_segments.len(),
            materialized.artifact.summary.target_global_law_id,
            materialized.artifact.config.body_select_objective,
            materialized.artifact.summary.override_path_mode,
            materialized.artifact.summary.override_path_bytes_exact,
            materialized.artifact.summary.selected_total_piecewise_payload_exact,
            materialized.artifact.summary.closure_total_exact,
            materialized.artifact.summary.closure_penalty_exact,
            materialized.artifact.summary.bridge_object_kind,
            materialized.artifact.summary.bridge_object_count,
            materialized.artifact.summary.bridge_object_window_count,
            materialized.artifact.summary.artifact_selection_kind,
            ark2_path.as_deref().unwrap_or(""),
            production_bytes.as_ref().map(|row| row.len()).unwrap_or(0),
            bytes.len() as i64 - production_bytes.as_ref().map(|row| row.len()).unwrap_or(0) as i64,
            materialized
                .surface_scoreboard
                .as_ref()
                .map(|row| row.best_surface.as_str())
                .unwrap_or("artifact"),
            materialized
                .surface_scoreboard
                .as_ref()
                .map(|row| row.best_total_piecewise_payload_exact)
                .unwrap_or(materialized.artifact.summary.selected_total_piecewise_payload_exact),
            materialized
                .surface_scoreboard
                .as_ref()
                .map(|row| row.best_delta_vs_artifact_exact)
                .unwrap_or(0),
        );
    } else {
        print!("{report}");
    }

    Ok(())
}

fn run_inspect(args: InspectArgs) -> Result<()> {
    let bytes = fs::read(&args.artifact)
        .with_context(|| format!("read artifact {}", args.artifact))?;

    if let Ok(artifact) = ProductionReplayArtifact::decode(&bytes) {
        print!(
            "{}",
            render_production_artifact_report(&artifact, &bytes, &args.artifact)
        );
        return Ok(());
    }

    let artifact = LawProgramArtifact::decode(&bytes)?;
    let report = render_artifact_report(&artifact, &bytes, &args.artifact, None, None);
    print!("{report}");
    Ok(())
}

fn run_replay(args: ReplayArgs) -> Result<()> {
    let bytes = fs::read(&args.artifact)
        .with_context(|| format!("read artifact {}", args.artifact))?;

    if let Ok(artifact) = ProductionReplayArtifact::decode(&bytes) {
        if args.compare_surfaces {
            bail!("compare-surfaces is not yet supported for .ark2 production artifacts");
        }

        let report = match replay_production_artifact(&artifact) {
            Ok(outcome) => {
                let mut report =
                    render_production_replay_report(&artifact, &args.artifact, &outcome);
                report.push_str(&format!(
                    "production_decode_mode={}\n",
                    sanitize_report_value(&outcome.decode_path)
                ));

                if let Some(path) = args.out_file.as_deref() {
                    let written_paths = write_decoded_inputs(path, &outcome.inputs)?;
                    append_output_report_fields(
                        &mut report,
                        path,
                        &written_paths,
                        outcome.inputs.len(),
                        outcome.total_output_bytes(),
                        outcome.used_source_slices,
                    );
                }

                report
            }
            Err(err) => {
                let missing = production_replay_missing_fields(&artifact).unwrap_or_default();
                let standalone_decode_ready = missing.is_empty();
                let compact_reconstructive_ready =
                    production_artifact_is_compact_reconstructive_ready(&artifact)
                        .unwrap_or(false);

                let production_decode_mode = if compact_reconstructive_ready {
                    "compact_reconstructive_decode_failed"
                } else if standalone_decode_ready {
                    "direct_decode_failed"
                } else if missing.len() == 1 && missing[0] == "selected_window_materialization" {
                    "compact_reconstructive_pending"
                } else {
                    "direct_decode_unavailable"
                };

                let mut report = render_production_replay_gap_report(&artifact, &args.artifact);
                report.push_str(&format!(
                    "production_decode_mode={}\n",
                    production_decode_mode
                ));
                report.push_str(&format!(
                    "production_decode_error={}\n",
                    sanitize_report_value(&format!("{err:#}"))
                ));
                report
            }
        };

        if let Some(path) = args.out_report.as_deref() {
            fs::write(path, &report).with_context(|| format!("write report {}", path))?;
        } else {
            print!("{report}");
        }
        return Ok(());
    }

    let artifact = LawProgramArtifact::decode(&bytes)?;
    let cli_exe = resolve_k8dnz_cli_exe()?;

    eprintln!(
        "apex-law-program replay: artifact={} compare_surfaces={} inputs={} windows={} target={} artifact_selection_kind={} bridge_object_kind={} selected_overrides={}",
        args.artifact,
        args.compare_surfaces,
        artifact.config.inputs.len(),
        artifact.windows.len(),
        artifact.summary.target_global_law_id,
        artifact.summary.artifact_selection_kind,
        artifact.summary.bridge_object_kind,
        artifact.summary.selected_override_window_count,
    );

    let (rows, file_summaries) = replay_artifact(&cli_exe, &artifact)?;

    let replay_selected_total_piecewise_payload_exact = file_summaries
        .iter()
        .map(|row| row.replay_selected_total_piecewise_payload_exact)
        .sum::<i64>();

    let collapse_90_failures = rows.iter().filter(|row| row.collapse_90_flag).count();
    let newline_extinct_failures = rows.iter().filter(|row| row.newline_extinct_flag).count();
    let drift_exact = replay_selected_total_piecewise_payload_exact
        - artifact.summary.selected_total_piecewise_payload_exact;

    let scoreboard = if args.compare_surfaces {
        let compare_started = Instant::now();
        eprintln!(
            "apex-law-program replay: compare-surfaces requested target={} artifact_selected_total_piecewise_payload_exact={} replay_selected_total_piecewise_payload_exact={}",
            artifact.summary.target_global_law_id,
            artifact.summary.selected_total_piecewise_payload_exact,
            replay_selected_total_piecewise_payload_exact,
        );

        let board = run_surface_scoreboard(
            &cli_exe,
            &artifact,
            replay_selected_total_piecewise_payload_exact,
        )?;

        eprintln!(
            "apex-law-program replay: compare-surfaces finished elapsed_ms={} frozen_total_piecewise_payload_exact={:?} split_total_piecewise_payload_exact={:?} bridge_total_piecewise_payload_exact={:?} best_surface={} best_total_piecewise_payload_exact={} best_delta_vs_artifact_exact={}",
            compare_started.elapsed().as_millis(),
            board.frozen_total_piecewise_payload_exact,
            board.split_total_piecewise_payload_exact,
            board.bridge_total_piecewise_payload_exact,
            board.best_surface,
            board.best_total_piecewise_payload_exact,
            board.best_delta_vs_artifact_exact,
        );

        Some(board)
    } else {
        None
    };

    let mut report = render_replay_report(
        &args.artifact,
        &artifact,
        &rows,
        &file_summaries,
        replay_selected_total_piecewise_payload_exact,
        drift_exact,
        collapse_90_failures,
        newline_extinct_failures,
        scoreboard.as_ref(),
    );

    if let Some(path) = args.out_file.as_deref() {
        let decoded_inputs = materialize_truth_artifact_inputs(&artifact)?;
        let written_paths = write_decoded_inputs(path, &decoded_inputs)?;
        let total_output_bytes = decoded_inputs.iter().map(|row| row.bytes.len()).sum::<usize>();

        report.push_str("decode_path=artifact_via_config_inputs\n");
        append_output_report_fields(
            &mut report,
            path,
            &written_paths,
            decoded_inputs.len(),
            total_output_bytes,
            true,
        );
    }

    if let Some(path) = args.out_report.as_deref() {
        fs::write(path, report).with_context(|| format!("write report {}", path))?;
        eprintln!(
            "apex-law-program replay: artifact={} replay_selected_total_piecewise_payload_exact={} artifact_selected_total_piecewise_payload_exact={} drift_exact={} collapse_90_failures={} newline_extinct_failures={} compare_surfaces={} artifact_selection_kind={} best_surface={}",
            args.artifact,
            replay_selected_total_piecewise_payload_exact,
            artifact.summary.selected_total_piecewise_payload_exact,
            drift_exact,
            collapse_90_failures,
            newline_extinct_failures,
            args.compare_surfaces,
            artifact.summary.artifact_selection_kind,
            scoreboard
                .as_ref()
                .map(|row| row.best_surface.as_str())
                .unwrap_or("artifact"),
        );
    } else {
        print!("{report}");
    }

    Ok(())
}

fn infer_ark2_path(truth_path: &str) -> Option<String> {
    if truth_path.ends_with(".ark1") {
        Some(truth_path.trim_end_matches(".ark1").to_string() + ".ark2")
    } else if truth_path.ends_with(".aklp") {
        Some(truth_path.trim_end_matches(".aklp").to_string() + ".ark2")
    } else if truth_path.ends_with(".ark2") {
        Some(truth_path.to_string())
    } else {
        None
    }
}

fn write_decoded_inputs(
    out_path: &str,
    inputs: &[ProductionDecodedInput],
) -> Result<Vec<String>> {
    if inputs.is_empty() {
        bail!("decoded artifact produced no output inputs");
    }

    if inputs.len() == 1 {
        fs::write(out_path, &inputs[0].bytes)
            .with_context(|| format!("write decoded output {}", out_path))?;
        return Ok(vec![out_path.to_string()]);
    }

    let root = Path::new(out_path);
    fs::create_dir_all(root)
        .with_context(|| format!("create decoded output directory {}", root.display()))?;

    let mut written = Vec::with_capacity(inputs.len());
    for input in inputs {
        let path = multi_output_path(root, input);
        fs::write(&path, &input.bytes)
            .with_context(|| format!("write decoded output {}", path.display()))?;
        written.push(path.display().to_string());
    }

    Ok(written)
}

fn multi_output_path(root: &Path, input: &ProductionDecodedInput) -> PathBuf {
    let file_name = Path::new(&input.input)
        .file_name()
        .and_then(|row| row.to_str())
        .filter(|row| !row.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| format!("input_{}.bin", input.input_index));

    root.join(format!("{:03}_{}", input.input_index, file_name))
}

fn append_output_report_fields(
    report: &mut String,
    requested_path: &str,
    written_paths: &[String],
    input_count: usize,
    total_output_bytes: usize,
    used_source_slices: bool,
) {
    report.push_str(&format!(
        "decoded_output_count={}\n",
        written_paths.len()
    ));
    report.push_str(&format!(
        "decoded_output_bytes={}\n",
        total_output_bytes
    ));
    report.push_str(&format!(
        "used_source_slices={}\n",
        used_source_slices
    ));

    if input_count == 1 {
        if let Some(path) = written_paths.first() {
            report.push_str(&format!(
                "decoded_output_path={}\n",
                sanitize_report_value(path)
            ));
        }
    } else {
        report.push_str(&format!(
            "decoded_output_dir={}\n",
            sanitize_report_value(requested_path)
        ));
    }
}

fn sanitize_report_value(raw: &str) -> String {
    raw.replace('\n', " ").replace('\r', " ")
}

fn recommended_public_max_windows(
    input_path: &str,
    window_bytes: usize,
    step_bytes: usize,
) -> Result<usize> {
    let input_len = fs::metadata(input_path)
        .with_context(|| format!("read input metadata {}", input_path))?
        .len() as usize;

    Ok(windows_needed_for_full_span(
        input_len,
        window_bytes,
        step_bytes,
    )
    .saturating_add(2))
}

fn windows_needed_for_full_span(
    input_len: usize,
    window_bytes: usize,
    step_bytes: usize,
) -> usize {
    let window = window_bytes.max(1);
    let step = step_bytes.max(1);

    if input_len <= window {
        return 1;
    }

    1 + (input_len.saturating_sub(window).saturating_add(step - 1) / step)
}

fn input_stem(path: &Path) -> Result<String> {
    path.file_stem()
        .and_then(|row| row.to_str())
        .filter(|row| !row.is_empty())
        .map(str::to_string)
        .or_else(|| {
            path.file_name()
                .and_then(|row| row.to_str())
                .filter(|row| !row.is_empty())
                .map(str::to_string)
        })
        .ok_or_else(|| anyhow!("could not derive file stem from {}", path.display()))
}
