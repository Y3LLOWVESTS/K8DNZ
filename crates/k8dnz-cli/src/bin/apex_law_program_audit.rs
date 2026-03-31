use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use anyhow::{anyhow, Context, Result};
use clap::{Parser, ValueEnum};

#[derive(Parser, Debug)]
#[command(name = "apex_law_program_audit")]
#[command(about = "Audit apex_law_program build/replay reports for codec-best vs closure-best")]
struct Args {
    #[arg(
        long = "case",
        required = true,
        help = "Case spec: label|build_report_path|replay_report_path"
    )]
    cases: Vec<String>,

    #[arg(long, value_enum, default_value_t = OutputFormat::Txt)]
    format: OutputFormat,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
enum OutputFormat {
    Txt,
    Csv,
}

#[derive(Clone, Debug)]
struct CaseInput {
    label: String,
    build_report: PathBuf,
    replay_report: PathBuf,
}

#[derive(Clone, Debug)]
struct CaseSummary {
    label: String,
    artifact_path: String,
    target_global_law_id: String,
    body_select_objective: String,
    default_local_chunk_bytes: usize,
    override_path_mode: String,
    artifact_selected_total_piecewise_payload_exact: i64,
    projected_default_total_piecewise_payload_exact: i64,
    default_gain_exact: i64,
    target_window_count: usize,
    override_count: usize,
    bridge_segment_count: usize,
    bridge_window_count: usize,
    bridge_object_kind: String,
    bridge_object_count: usize,
    bridge_object_window_count: usize,
    bridge_object_path_mode: String,
    bridge_object_path_bytes_exact: usize,
    override_run_count: usize,
    max_override_run_length: usize,
    override_density_pct: f64,
    untouched_window_count: usize,
    untouched_window_pct: f64,
    override_path_bytes_exact: usize,
    drift_exact: i64,
    collapse_90_failures: usize,
    newline_extinct_failures: usize,
    replay_selected_total_piecewise_payload_exact: i64,
    replay_gap_exact: i64,
    best_surface: String,
    best_total_piecewise_payload_exact: i64,
    best_delta_vs_artifact_exact: i64,
    stability_failures: usize,
    stable: bool,
    closure_penalty_exact: usize,
    closure_total_exact: i64,
    bridge_closure_penalty_exact: usize,
    bridge_closure_total_exact: i64,
    artifact_selection_kind: String,
    artifact_selection_reason: String,
    artifact_selection_used_bridge_comparator: bool,
    artifact_selection_bridge_tie_codec_improved: bool,
    artifact_selection_baseline_chunk_bytes: usize,
    artifact_selection_overlay_chunk_bytes: usize,
    frontier_search_mode: String,
    frontier_candidate_count: usize,
    frontier_raw_current_winner_kind: String,
    frontier_raw_current_winner_reason: String,
    frontier_current_winner_kind: String,
    frontier_current_winner_reason: String,
    frontier_best_non_empty_closure_ordinals: String,
    frontier_best_non_empty_closure_closure_net_total_delta_exact: i64,
    frontier_best_non_empty_closure_closure_gap_vs_empty_exact: i64,
    frontier_best_non_empty_bridge_ordinals: String,
    frontier_best_non_empty_bridge_bridge_net_total_delta_exact: i64,
    frontier_best_non_empty_bridge_bridge_gap_vs_empty_exact: i64,
    anchored_overlay_attempted: bool,
    anchored_overlay_accepted: bool,
    anchored_overlay_comparator: String,
    anchored_overlay_rejection_reason: String,
    anchored_overlay_baseline_chunk_bytes: usize,
    anchored_overlay_overlay_chunk_bytes: usize,
    anchored_overlay_baseline_selected_total_piecewise_payload_exact: i64,
    anchored_overlay_overlay_selected_total_piecewise_payload_exact: i64,
    anchored_overlay_baseline_closure_total_exact: i64,
    anchored_overlay_overlay_closure_total_exact: i64,
    anchored_overlay_baseline_selected_override_window_count: usize,
    anchored_overlay_overlay_selected_override_window_count: usize,
    anchored_overlay_baseline_bridge_segment_count: usize,
    anchored_overlay_overlay_bridge_segment_count: usize,
    anchored_overlay_baseline_bridge_window_count: usize,
    anchored_overlay_overlay_bridge_window_count: usize,
    anchored_overlay_baseline_bridge_object_kind: String,
    anchored_overlay_overlay_bridge_object_kind: String,
    anchored_overlay_baseline_bridge_object_count: usize,
    anchored_overlay_overlay_bridge_object_count: usize,
    anchored_overlay_baseline_bridge_object_window_count: usize,
    anchored_overlay_overlay_bridge_object_window_count: usize,
    anchored_overlay_baseline_bridge_object_path_mode: String,
    anchored_overlay_overlay_bridge_object_path_mode: String,
    anchored_overlay_baseline_bridge_object_path_bytes_exact: usize,
    anchored_overlay_overlay_bridge_object_path_bytes_exact: usize,
    anchored_overlay_baseline_override_run_count: usize,
    anchored_overlay_overlay_override_run_count: usize,
    anchored_overlay_baseline_max_override_run_length: usize,
    anchored_overlay_overlay_max_override_run_length: usize,
    anchored_overlay_baseline_override_path_bytes_exact: usize,
    anchored_overlay_overlay_override_path_bytes_exact: usize,
    anchored_overlay_baseline_closure_penalty_exact: i64,
    anchored_overlay_overlay_closure_penalty_exact: i64,
    anchored_overlay_baseline_bridge_closure_penalty_exact: i64,
    anchored_overlay_overlay_bridge_closure_penalty_exact: i64,
    anchored_overlay_baseline_bridge_closure_total_exact: i64,
    anchored_overlay_overlay_bridge_closure_total_exact: i64,
    anchored_overlay_baseline_mode_penalty_exact: i64,
    anchored_overlay_overlay_mode_penalty_exact: i64,
    anchored_overlay_baseline_best_surface: String,
    anchored_overlay_overlay_best_surface: String,
    anchored_overlay_baseline_best_total_piecewise_payload_exact: i64,
    anchored_overlay_overlay_best_total_piecewise_payload_exact: i64,
    anchored_overlay_baseline_best_delta_vs_piecewise_exact: i64,
    anchored_overlay_overlay_best_delta_vs_piecewise_exact: i64,
    anchored_overlay_baseline_surface_beats_piecewise: bool,
    anchored_overlay_overlay_surface_beats_piecewise: bool,
    anchored_overlay_selected_total_delta_exact: i64,
    anchored_overlay_closure_total_delta_exact: i64,
    anchored_overlay_bridge_closure_total_delta_exact: i64,
}

impl CaseSummary {
    fn codec_total_exact(&self) -> i64 {
        self.artifact_selected_total_piecewise_payload_exact
    }

    fn surface_beats_artifact(&self) -> bool {
        self.best_delta_vs_artifact_exact < 0
    }

    fn closure_frontier_visible(&self) -> bool {
        self.frontier_best_non_empty_closure_ordinals != "none"
            && !self.frontier_best_non_empty_closure_ordinals.is_empty()
    }

    fn bridge_frontier_visible(&self) -> bool {
        self.frontier_best_non_empty_bridge_ordinals != "none"
            && !self.frontier_best_non_empty_bridge_ordinals.is_empty()
    }

    fn bridge_density_pct(&self) -> f64 {
        if self.target_window_count == 0 {
            return 0.0;
        }
        (self.bridge_window_count as f64 * 100.0) / self.target_window_count as f64
    }

    fn closure_grade(&self) -> &'static str {
        if !self.stable {
            return "UNSTABLE";
        }
        if self.bridge_object_kind != "none" || self.bridge_object_count > 0 {
            return "BRIDGE_OBJECT";
        }
        if self.override_count == 0 {
            return "PURE_BODY";
        }
        if self.override_density_pct <= 15.0 && self.override_run_count <= 3 {
            return "SPARSE";
        }
        if self.override_density_pct <= 40.0 {
            return "MIXED";
        }
        "DENSE"
    }

    fn selected_via_overlay(&self) -> bool {
        self.artifact_selection_kind == "anchored-bridge-overlay" || self.anchored_overlay_accepted
    }
}

fn main() -> Result<()> {
    let args = Args::parse();

    let mut rows = Vec::with_capacity(args.cases.len());
    for raw in &args.cases {
        let spec = parse_case_spec(raw)?;
        rows.push(load_case_summary(&spec)?);
    }

    let body = match args.format {
        OutputFormat::Txt => render_txt(&rows),
        OutputFormat::Csv => render_csv(&rows),
    };
    print!("{body}");
    Ok(())
}

fn parse_case_spec(raw: &str) -> Result<CaseInput> {
    let parts = raw.split('|').map(str::trim).collect::<Vec<_>>();
    if parts.len() != 3 {
        return Err(anyhow!(
            "invalid --case spec {:?}; expected label|build_report|replay_report",
            raw
        ));
    }
    if parts.iter().any(|s| s.is_empty()) {
        return Err(anyhow!(
            "invalid --case spec {:?}; label/build/replay must be non-empty",
            raw
        ));
    }

    Ok(CaseInput {
        label: parts[0].to_string(),
        build_report: PathBuf::from(parts[1]),
        replay_report: PathBuf::from(parts[2]),
    })
}

fn load_case_summary(spec: &CaseInput) -> Result<CaseSummary> {
    let build = parse_key_value_report(&spec.build_report)
        .with_context(|| format!("parse build report {}", spec.build_report.display()))?;
    let replay = parse_key_value_report(&spec.replay_report)
        .with_context(|| format!("parse replay report {}", spec.replay_report.display()))?;

    let artifact_path = get_string(&build, "artifact_path");
    let target_global_law_id = get_string(&build, "target_global_law_id");
    let body_select_objective = get_string(&build, "body_select_objective");
    let default_local_chunk_bytes = get_usize(&build, "default_local_chunk_bytes");
    let artifact_selected_total_piecewise_payload_exact =
        get_i64(&build, "selected_total_piecewise_payload_exact");
    let projected_default_total_piecewise_payload_exact =
        get_i64(&build, "projected_default_total_piecewise_payload_exact");
    let override_path_mode = get_string(&build, "override_path_mode");
    let override_path_bytes_exact = get_usize(&build, "override_path_bytes_exact");
    let target_window_count = get_usize_fallback(
        &build,
        &["target_window_count", "window_count"],
    );
    let override_count = get_usize_fallback(
        &build,
        &["override_count", "selected_override_window_count", "closure_override_count"],
    );
    let bridge_segment_count = get_usize_fallback(
        &build,
        &[
            "bridge_segment_count",
            "artifact_bridge_segment_count",
            "selected_bridge_segment_count",
        ],
    );
    let bridge_window_count = get_usize_fallback(
        &build,
        &[
            "bridge_window_count",
            "artifact_bridge_window_count",
            "selected_bridge_window_count",
        ],
    );

    let explicit_bridge_object_kind = get_string(&build, "bridge_object_kind");
    let explicit_bridge_object_count = get_usize(&build, "bridge_object_count");
    let explicit_bridge_object_window_count = get_usize(&build, "bridge_object_window_count");
    let explicit_bridge_object_path_mode = get_string(&build, "bridge_object_path_mode");
    let explicit_bridge_object_path_bytes_exact = get_usize(&build, "bridge_object_path_bytes_exact");

    let (
        bridge_object_kind,
        bridge_object_count,
        bridge_object_window_count,
        bridge_object_path_mode,
        bridge_object_path_bytes_exact,
    ) = bridge_object_fields(
        &override_path_mode,
        &explicit_bridge_object_kind,
        explicit_bridge_object_count,
        explicit_bridge_object_window_count,
        &explicit_bridge_object_path_mode,
        explicit_bridge_object_path_bytes_exact,
        bridge_segment_count,
        bridge_window_count,
        override_path_bytes_exact,
    );

    let override_run_count = get_usize(&build, "override_run_count");
    let max_override_run_length = get_usize(&build, "max_override_run_length");
    let untouched_window_count = get_usize(&build, "untouched_window_count");

    let override_density_pct =
        get_f64_fallback(&build, &["override_density_pct"], &["override_density_ppm"]);
    let untouched_window_pct =
        get_f64_fallback(&build, &["untouched_window_pct"], &["untouched_window_pct_ppm"]);

    let replay_selected_total_piecewise_payload_exact =
        get_i64(&replay, "replay_selected_total_piecewise_payload_exact");
    let drift_exact = get_i64(&replay, "drift_exact");
    let collapse_90_failures = get_usize(&replay, "collapse_90_failures");
    let newline_extinct_failures = get_usize(&replay, "newline_extinct_failures");

    let default_gain_exact = projected_default_total_piecewise_payload_exact
        - artifact_selected_total_piecewise_payload_exact;

    let replay_gap_exact = replay_selected_total_piecewise_payload_exact
        - artifact_selected_total_piecewise_payload_exact;

    let (best_surface, best_total_piecewise_payload_exact, best_delta_vs_artifact_exact) =
        select_best_surface_from_report(
            &build,
            &replay,
            artifact_selected_total_piecewise_payload_exact,
            replay_selected_total_piecewise_payload_exact,
        );

    let artifact_selection_kind = {
        let raw = get_string(&build, "artifact_selection_kind");
        if !raw.is_empty() {
            raw
        } else if get_bool(&build, "anchored_overlay_accepted") {
            "anchored-bridge-overlay".to_string()
        } else {
            "baseline".to_string()
        }
    };

    let artifact_selection_reason = {
        let raw = get_string(&build, "artifact_selection_reason");
        if !raw.is_empty() {
            raw
        } else if artifact_selection_kind == "anchored-bridge-overlay" {
            "anchored bridge overlay accepted".to_string()
        } else {
            String::new()
        }
    };

    let artifact_selection_used_bridge_comparator = if build
        .contains_key("artifact_selection_used_bridge_comparator")
    {
        get_bool(&build, "artifact_selection_used_bridge_comparator")
    } else {
        body_select_objective == "closure-total" && artifact_selection_kind == "anchored-bridge-overlay"
    };

    let artifact_selection_bridge_tie_codec_improved = get_bool(
        &build,
        "artifact_selection_bridge_tie_codec_improved",
    );

    let artifact_selection_baseline_chunk_bytes = get_usize_fallback(
        &build,
        &[
            "artifact_selection_baseline_chunk_bytes",
            "anchored_overlay_baseline_chunk_bytes",
        ],
    )
    .max(default_local_chunk_bytes);

    let artifact_selection_overlay_chunk_bytes = get_usize_fallback(
        &build,
        &[
            "artifact_selection_overlay_chunk_bytes",
            "anchored_overlay_overlay_chunk_bytes",
        ],
    );

    let frontier_search_mode = {
        let raw = get_string(&build, "frontier_search_mode");
        if raw.is_empty() { "unknown".to_string() } else { raw }
    };

    let frontier_candidate_count = get_usize_fallback(
        &build,
        &["frontier_candidate_count", "frontier_candidate_total"],
    );

    let frontier_raw_current_winner_kind = get_string_fallback(
        &build,
        &["frontier_raw_current_winner_kind", "frontier_current_winner_kind"],
    );

    let frontier_raw_current_winner_reason = get_string_fallback(
        &build,
        &["frontier_raw_current_winner_reason", "frontier_current_winner_reason"],
    );

    let frontier_current_winner_kind = get_string_fallback(
        &build,
        &["frontier_current_winner_kind", "frontier_raw_current_winner_kind"],
    );

    let frontier_current_winner_reason = get_string_fallback(
        &build,
        &["frontier_current_winner_reason", "frontier_raw_current_winner_reason"],
    );

    let anchored_overlay_attempted = if build.contains_key("anchored_overlay_attempted") {
        get_bool(&build, "anchored_overlay_attempted")
    } else {
        artifact_selection_overlay_chunk_bytes != 0
            || !get_string(&build, "anchored_overlay_comparator").is_empty()
    };

    let anchored_overlay_accepted = if build.contains_key("anchored_overlay_accepted") {
        get_bool(&build, "anchored_overlay_accepted")
    } else {
        artifact_selection_kind == "anchored-bridge-overlay"
    };

    let anchored_overlay_comparator = {
        let raw = get_string(&build, "anchored_overlay_comparator");
        if !raw.is_empty() {
            raw
        } else if artifact_selection_used_bridge_comparator {
            overlay_comparator_for_objective(&body_select_objective).to_string()
        } else {
            String::new()
        }
    };

    let anchored_overlay_rejection_reason = {
        let raw = get_string(&build, "anchored_overlay_rejection_reason");
        if !raw.is_empty() {
            raw
        } else if let Some(stripped) =
            artifact_selection_reason.strip_prefix("anchored bridge overlay rejected: ")
        {
            stripped.to_string()
        } else {
            String::new()
        }
    };

    let anchored_overlay_baseline_chunk_bytes = get_usize_fallback(
        &build,
        &[
            "anchored_overlay_baseline_chunk_bytes",
            "artifact_selection_baseline_chunk_bytes",
        ],
    )
    .max(default_local_chunk_bytes);

    let anchored_overlay_overlay_chunk_bytes = get_usize_fallback(
        &build,
        &[
            "anchored_overlay_overlay_chunk_bytes",
            "artifact_selection_overlay_chunk_bytes",
        ],
    );

    let stability_failures =
        usize::from(drift_exact != 0) + collapse_90_failures + newline_extinct_failures;
    let stable = stability_failures == 0;

    let closure_penalty_exact = {
        let parsed = get_usize(&build, "closure_penalty_exact");
        if parsed != 0 || override_count == 0 {
            parsed
        } else {
            let mode_penalty_exact = closure_mode_penalty_exact_from_str(&override_path_mode);
            override_count.saturating_mul(48)
                + override_run_count.saturating_mul(96)
                + override_path_bytes_exact.saturating_mul(2)
                + mode_penalty_exact
        }
    };

    let closure_total_exact = {
        let parsed = get_i64(&build, "closure_total_exact");
        if parsed != 0 || artifact_selected_total_piecewise_payload_exact == 0 {
            parsed
        } else {
            artifact_selected_total_piecewise_payload_exact
                .saturating_add(closure_penalty_exact as i64)
        }
    };

    let bridge_closure_penalty_exact = {
        let parsed = get_usize(&build, "bridge_closure_penalty_exact");
        if parsed != 0 || override_count == 0 {
            parsed
        } else {
            bridge_closure_penalty_exact_from_fields(
                &override_path_mode,
                &bridge_object_kind,
                bridge_object_count,
                bridge_object_window_count,
                bridge_object_path_bytes_exact,
                bridge_segment_count,
                bridge_window_count,
                target_window_count,
            )
        }
    };

    let bridge_closure_total_exact = {
        let parsed = get_i64(&build, "bridge_closure_total_exact");
        if parsed != 0 || artifact_selected_total_piecewise_payload_exact == 0 {
            parsed
        } else {
            artifact_selected_total_piecewise_payload_exact
                .saturating_add(bridge_closure_penalty_exact as i64)
        }
    };

    let anchored_overlay_baseline_bridge_segment_count = get_usize(
        &build,
        "anchored_overlay_baseline_bridge_segment_count",
    );
    let anchored_overlay_overlay_bridge_segment_count = get_usize(
        &build,
        "anchored_overlay_overlay_bridge_segment_count",
    );
    let anchored_overlay_baseline_bridge_window_count = get_usize(
        &build,
        "anchored_overlay_baseline_bridge_window_count",
    );
    let anchored_overlay_overlay_bridge_window_count = get_usize(
        &build,
        "anchored_overlay_overlay_bridge_window_count",
    );
    let anchored_overlay_baseline_override_path_bytes_exact = get_usize(
        &build,
        "anchored_overlay_baseline_override_path_bytes_exact",
    );
    let anchored_overlay_overlay_override_path_bytes_exact = get_usize(
        &build,
        "anchored_overlay_overlay_override_path_bytes_exact",
    );

    let (
        anchored_overlay_baseline_bridge_object_kind,
        anchored_overlay_baseline_bridge_object_count,
        anchored_overlay_baseline_bridge_object_window_count,
        anchored_overlay_baseline_bridge_object_path_mode,
        anchored_overlay_baseline_bridge_object_path_bytes_exact,
    ) = bridge_object_fields(
        &get_string(&build, "anchored_overlay_baseline_override_path_mode"),
        &get_string(&build, "anchored_overlay_baseline_bridge_object_kind"),
        get_usize(&build, "anchored_overlay_baseline_bridge_object_count"),
        get_usize(&build, "anchored_overlay_baseline_bridge_object_window_count"),
        &get_string(&build, "anchored_overlay_baseline_bridge_object_path_mode"),
        get_usize(&build, "anchored_overlay_baseline_bridge_object_path_bytes_exact"),
        anchored_overlay_baseline_bridge_segment_count,
        anchored_overlay_baseline_bridge_window_count,
        anchored_overlay_baseline_override_path_bytes_exact,
    );

    let (
        anchored_overlay_overlay_bridge_object_kind,
        anchored_overlay_overlay_bridge_object_count,
        anchored_overlay_overlay_bridge_object_window_count,
        anchored_overlay_overlay_bridge_object_path_mode,
        anchored_overlay_overlay_bridge_object_path_bytes_exact,
    ) = bridge_object_fields(
        &get_string(&build, "anchored_overlay_overlay_override_path_mode"),
        &get_string(&build, "anchored_overlay_overlay_bridge_object_kind"),
        get_usize(&build, "anchored_overlay_overlay_bridge_object_count"),
        get_usize(&build, "anchored_overlay_overlay_bridge_object_window_count"),
        &get_string(&build, "anchored_overlay_overlay_bridge_object_path_mode"),
        get_usize(&build, "anchored_overlay_overlay_bridge_object_path_bytes_exact"),
        anchored_overlay_overlay_bridge_segment_count,
        anchored_overlay_overlay_bridge_window_count,
        anchored_overlay_overlay_override_path_bytes_exact,
    );

    Ok(CaseSummary {
        label: spec.label.clone(),
        artifact_path,
        target_global_law_id,
        body_select_objective,
        default_local_chunk_bytes,
        override_path_mode,
        artifact_selected_total_piecewise_payload_exact,
        projected_default_total_piecewise_payload_exact,
        default_gain_exact,
        target_window_count,
        override_count,
        bridge_segment_count,
        bridge_window_count,
        bridge_object_kind,
        bridge_object_count,
        bridge_object_window_count,
        bridge_object_path_mode,
        bridge_object_path_bytes_exact,
        override_run_count,
        max_override_run_length,
        override_density_pct,
        untouched_window_count,
        untouched_window_pct,
        override_path_bytes_exact,
        drift_exact,
        collapse_90_failures,
        newline_extinct_failures,
        replay_selected_total_piecewise_payload_exact,
        replay_gap_exact,
        best_surface,
        best_total_piecewise_payload_exact,
        best_delta_vs_artifact_exact,
        stability_failures,
        stable,
        closure_penalty_exact,
        closure_total_exact,
        bridge_closure_penalty_exact,
        bridge_closure_total_exact,
        artifact_selection_kind,
        artifact_selection_reason,
        artifact_selection_used_bridge_comparator,
        artifact_selection_bridge_tie_codec_improved,
        artifact_selection_baseline_chunk_bytes,
        artifact_selection_overlay_chunk_bytes,
        frontier_search_mode,
        frontier_candidate_count,
        frontier_raw_current_winner_kind,
        frontier_raw_current_winner_reason,
        frontier_current_winner_kind,
        frontier_current_winner_reason,
        frontier_best_non_empty_closure_ordinals: get_string(
            &build,
            "frontier_best_non_empty_closure_ordinals",
        ),
        frontier_best_non_empty_closure_closure_net_total_delta_exact: get_i64(
            &build,
            "frontier_best_non_empty_closure_closure_net_total_delta_exact",
        ),
        frontier_best_non_empty_closure_closure_gap_vs_empty_exact: get_i64(
            &build,
            "frontier_best_non_empty_closure_closure_gap_vs_empty_exact",
        ),
        frontier_best_non_empty_bridge_ordinals: get_string(
            &build,
            "frontier_best_non_empty_bridge_ordinals",
        ),
        frontier_best_non_empty_bridge_bridge_net_total_delta_exact: get_i64(
            &build,
            "frontier_best_non_empty_bridge_bridge_net_total_delta_exact",
        ),
        frontier_best_non_empty_bridge_bridge_gap_vs_empty_exact: if build
            .contains_key("frontier_best_non_empty_bridge_bridge_gap_vs_empty_exact")
        {
            get_i64(&build, "frontier_best_non_empty_bridge_bridge_gap_vs_empty_exact")
        } else {
            get_i64(
                &build,
                "frontier_best_non_empty_bridge_bridge_net_total_delta_exact",
            )
        },
        anchored_overlay_attempted,
        anchored_overlay_accepted,
        anchored_overlay_comparator,
        anchored_overlay_rejection_reason,
        anchored_overlay_baseline_chunk_bytes,
        anchored_overlay_overlay_chunk_bytes,
        anchored_overlay_baseline_selected_total_piecewise_payload_exact: get_i64(
            &build,
            "anchored_overlay_baseline_selected_total_piecewise_payload_exact",
        ),
        anchored_overlay_overlay_selected_total_piecewise_payload_exact: get_i64(
            &build,
            "anchored_overlay_overlay_selected_total_piecewise_payload_exact",
        ),
        anchored_overlay_baseline_closure_total_exact: get_i64(
            &build,
            "anchored_overlay_baseline_closure_total_exact",
        ),
        anchored_overlay_overlay_closure_total_exact: get_i64(
            &build,
            "anchored_overlay_overlay_closure_total_exact",
        ),
        anchored_overlay_baseline_selected_override_window_count: get_usize(
            &build,
            "anchored_overlay_baseline_selected_override_window_count",
        ),
        anchored_overlay_overlay_selected_override_window_count: get_usize(
            &build,
            "anchored_overlay_overlay_selected_override_window_count",
        ),
        anchored_overlay_baseline_bridge_segment_count,
        anchored_overlay_overlay_bridge_segment_count,
        anchored_overlay_baseline_bridge_window_count,
        anchored_overlay_overlay_bridge_window_count,
        anchored_overlay_baseline_bridge_object_kind,
        anchored_overlay_overlay_bridge_object_kind,
        anchored_overlay_baseline_bridge_object_count,
        anchored_overlay_overlay_bridge_object_count,
        anchored_overlay_baseline_bridge_object_window_count,
        anchored_overlay_overlay_bridge_object_window_count,
        anchored_overlay_baseline_bridge_object_path_mode,
        anchored_overlay_overlay_bridge_object_path_mode,
        anchored_overlay_baseline_bridge_object_path_bytes_exact,
        anchored_overlay_overlay_bridge_object_path_bytes_exact,
        anchored_overlay_baseline_override_run_count: get_usize(
            &build,
            "anchored_overlay_baseline_override_run_count",
        ),
        anchored_overlay_overlay_override_run_count: get_usize(
            &build,
            "anchored_overlay_overlay_override_run_count",
        ),
        anchored_overlay_baseline_max_override_run_length: get_usize(
            &build,
            "anchored_overlay_baseline_max_override_run_length",
        ),
        anchored_overlay_overlay_max_override_run_length: get_usize(
            &build,
            "anchored_overlay_overlay_max_override_run_length",
        ),
        anchored_overlay_baseline_override_path_bytes_exact,
        anchored_overlay_overlay_override_path_bytes_exact,
        anchored_overlay_baseline_closure_penalty_exact: get_i64(
            &build,
            "anchored_overlay_baseline_closure_penalty_exact",
        ),
        anchored_overlay_overlay_closure_penalty_exact: get_i64(
            &build,
            "anchored_overlay_overlay_closure_penalty_exact",
        ),
        anchored_overlay_baseline_bridge_closure_penalty_exact: get_i64(
            &build,
            "anchored_overlay_baseline_bridge_closure_penalty_exact",
        ),
        anchored_overlay_overlay_bridge_closure_penalty_exact: get_i64(
            &build,
            "anchored_overlay_overlay_bridge_closure_penalty_exact",
        ),
        anchored_overlay_baseline_bridge_closure_total_exact: get_i64(
            &build,
            "anchored_overlay_baseline_bridge_closure_total_exact",
        ),
        anchored_overlay_overlay_bridge_closure_total_exact: get_i64(
            &build,
            "anchored_overlay_overlay_bridge_closure_total_exact",
        ),
        anchored_overlay_baseline_mode_penalty_exact: get_i64(
            &build,
            "anchored_overlay_baseline_mode_penalty_exact",
        ),
        anchored_overlay_overlay_mode_penalty_exact: get_i64(
            &build,
            "anchored_overlay_overlay_mode_penalty_exact",
        ),
        anchored_overlay_baseline_best_surface: get_string(
            &build,
            "anchored_overlay_baseline_best_surface",
        ),
        anchored_overlay_overlay_best_surface: get_string(
            &build,
            "anchored_overlay_overlay_best_surface",
        ),
        anchored_overlay_baseline_best_total_piecewise_payload_exact: get_i64(
            &build,
            "anchored_overlay_baseline_best_total_piecewise_payload_exact",
        ),
        anchored_overlay_overlay_best_total_piecewise_payload_exact: get_i64(
            &build,
            "anchored_overlay_overlay_best_total_piecewise_payload_exact",
        ),
        anchored_overlay_baseline_best_delta_vs_piecewise_exact: get_i64(
            &build,
            "anchored_overlay_baseline_best_delta_vs_piecewise_exact",
        ),
        anchored_overlay_overlay_best_delta_vs_piecewise_exact: get_i64(
            &build,
            "anchored_overlay_overlay_best_delta_vs_piecewise_exact",
        ),
        anchored_overlay_baseline_surface_beats_piecewise: get_bool(
            &build,
            "anchored_overlay_baseline_surface_beats_piecewise",
        ),
        anchored_overlay_overlay_surface_beats_piecewise: get_bool(
            &build,
            "anchored_overlay_overlay_surface_beats_piecewise",
        ),
        anchored_overlay_selected_total_delta_exact: get_i64(
            &build,
            "anchored_overlay_selected_total_delta_exact",
        ),
        anchored_overlay_closure_total_delta_exact: get_i64(
            &build,
            "anchored_overlay_closure_total_delta_exact",
        ),
        anchored_overlay_bridge_closure_total_delta_exact: get_i64(
            &build,
            "anchored_overlay_bridge_closure_total_delta_exact",
        ),
    })
}

fn parse_key_value_report(path: &PathBuf) -> Result<BTreeMap<String, String>> {
    let body = fs::read_to_string(path)
        .with_context(|| format!("read report {}", path.display()))?;
    let mut out = BTreeMap::<String, String>::new();

    for raw in body.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with("--- ") {
            continue;
        }
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        let key = k.trim().to_string();
        let value = v.trim().to_string();
        out.entry(key).or_insert(value);
    }

    Ok(out)
}

fn get_string(map: &BTreeMap<String, String>, key: &str) -> String {
    map.get(key).cloned().unwrap_or_default()
}

fn get_string_fallback(map: &BTreeMap<String, String>, keys: &[&str]) -> String {
    for key in keys {
        let value = get_string(map, key);
        if !value.is_empty() {
            return value;
        }
    }
    String::new()
}

fn get_usize(map: &BTreeMap<String, String>, key: &str) -> usize {
    map.get(key)
        .and_then(|v| {
            if v == "na" || v.is_empty() {
                None
            } else {
                v.parse::<usize>().ok()
            }
        })
        .unwrap_or(0)
}

fn get_i64(map: &BTreeMap<String, String>, key: &str) -> i64 {
    map.get(key)
        .and_then(|v| {
            if v == "na" || v.is_empty() {
                None
            } else {
                v.parse::<i64>().ok()
            }
        })
        .unwrap_or(0)
}

fn get_bool(map: &BTreeMap<String, String>, key: &str) -> bool {
    map.get(key)
        .map(|v| matches!(v.as_str(), "true" | "1" | "yes"))
        .unwrap_or(false)
}

fn overlay_comparator_for_objective(raw: &str) -> &'static str {
    match raw {
        "closure-total" => "artifact-only-bridge-object-total",
        "selected-target" => "artifact-only-selected-target",
        _ => "artifact-only-selected-total",
    }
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

#[derive(Clone, Copy, Debug)]
struct ParsedOverridePathMode {
    has_none: bool,
    has_bridge: bool,
    has_delta: bool,
    has_runs: bool,
    has_ordinals: bool,
}

fn closure_mode_penalty_exact_from_str(raw: &str) -> usize {
    let mode = parse_override_path_mode(raw);
    if mode.has_ordinals {
        64
    } else {
        0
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
    let derived_kind = bridge_object_kind_from_parts(raw_mode, bridge_segment_count, bridge_window_count);

    let kind = if !explicit_kind.is_empty() && explicit_kind != "none" {
        explicit_kind.to_string()
    } else {
        derived_kind.clone()
    };

    if kind == "none" {
        return (
            "none".to_string(),
            0,
            0,
            "none".to_string(),
            0,
        );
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

fn bridge_object_closure_penalty_exact(
    kind: &str,
    _bridge_object_count: usize,
    bridge_object_window_count: usize,
    target_window_count: usize,
) -> usize {
    let dense_all_windows_penalty =
        if bridge_object_window_count == target_window_count && target_window_count != 0 {
            64
        } else {
            0
        };

    let base: usize = match kind {
        "singleton" => 4,
        "run" => 6,
        "sparse-family" => 10,
        _ => 0,
    };

    base.saturating_add(dense_all_windows_penalty)
}

fn bridge_closure_penalty_exact_from_fields(
    raw_mode: &str,
    bridge_object_kind: &str,
    bridge_object_count: usize,
    bridge_object_window_count: usize,
    bridge_object_path_bytes_exact: usize,
    bridge_segment_count: usize,
    bridge_window_count: usize,
    target_window_count: usize,
) -> usize {
    if bridge_object_kind != "none" && bridge_object_count > 0 {
        return bridge_object_closure_penalty_exact(
            bridge_object_kind,
            bridge_object_count,
            bridge_object_window_count,
            target_window_count,
        );
    }

    let mode = parse_override_path_mode(raw_mode);

    let dense_all_windows_penalty =
        if bridge_window_count == target_window_count && target_window_count != 0 {
            64
        } else {
            0
        };

    let mode_penalty_exact = if mode.has_ordinals { 16 } else { 0 };

    bridge_segment_count
        .saturating_mul(1)
        .saturating_add(bridge_object_path_bytes_exact.saturating_mul(1))
        .saturating_add(dense_all_windows_penalty)
        .saturating_add(mode_penalty_exact)
}

fn select_best_surface_from_report(
    build: &BTreeMap<String, String>,
    replay: &BTreeMap<String, String>,
    artifact_selected_total_piecewise_payload_exact: i64,
    replay_selected_total_piecewise_payload_exact: i64,
) -> (String, i64, i64) {
    if replay.contains_key("best_surface")
        && replay.contains_key("best_total_piecewise_payload_exact")
    {
        let best_surface = normalize_surface_label(&get_string(replay, "best_surface"));
        let best_total = get_i64(replay, "best_total_piecewise_payload_exact");
        let best_delta = if replay.contains_key("best_delta_vs_artifact_exact") {
            get_i64(replay, "best_delta_vs_artifact_exact")
        } else {
            best_total - artifact_selected_total_piecewise_payload_exact
        };
        return (best_surface, best_total, best_delta);
    }

    if build.contains_key("surface_best_surface")
        && build.contains_key("surface_best_total_piecewise_payload_exact")
    {
        let best_surface = normalize_surface_label(&get_string(build, "surface_best_surface"));
        let best_total = get_i64(build, "surface_best_total_piecewise_payload_exact");
        let best_delta = if build.contains_key("surface_gap_vs_codec_exact") {
            get_i64(build, "surface_gap_vs_codec_exact")
        } else if build.contains_key("build_frontier_best_delta_vs_piecewise_exact") {
            get_i64(build, "build_frontier_best_delta_vs_piecewise_exact")
        } else {
            best_total - artifact_selected_total_piecewise_payload_exact
        };
        return (best_surface, best_total, best_delta);
    }

    if build.contains_key("build_frontier_best_surface")
        && build.contains_key("build_frontier_best_total_piecewise_payload_exact")
    {
        let best_surface =
            normalize_surface_label(&get_string(build, "build_frontier_best_surface"));
        let best_total = get_i64(build, "build_frontier_best_total_piecewise_payload_exact");
        let best_delta = if build.contains_key("build_frontier_best_delta_vs_piecewise_exact") {
            get_i64(build, "build_frontier_best_delta_vs_piecewise_exact")
        } else {
            best_total - artifact_selected_total_piecewise_payload_exact
        };
        return (best_surface, best_total, best_delta);
    }

    let mut candidates = vec![
        (
            "artifact".to_string(),
            artifact_selected_total_piecewise_payload_exact,
        ),
        (
            "replay".to_string(),
            replay_selected_total_piecewise_payload_exact,
        ),
    ];

    for (key, label) in [
        ("frozen_total_piecewise_payload_exact", "freeze"),
        ("split_total_piecewise_payload_exact", "split-freeze"),
        ("bridge_total_piecewise_payload_exact", "bridge-freeze"),
    ] {
        if replay.contains_key(key) {
            candidates.push((label.to_string(), get_i64(replay, key)));
        }
    }

    candidates.sort_by_key(|(label, total)| (*total, label.clone()));
    let (best_surface, best_total) = candidates.into_iter().next().unwrap_or_else(|| {
        (
            "artifact".to_string(),
            artifact_selected_total_piecewise_payload_exact,
        )
    });
    let best_delta = best_total - artifact_selected_total_piecewise_payload_exact;
    (best_surface, best_total, best_delta)
}

fn normalize_surface_label(raw: &str) -> String {
    match raw {
        "bridge" => "bridge-freeze".to_string(),
        "split" => "split-freeze".to_string(),
        other => other.to_string(),
    }
}

fn get_usize_fallback(map: &BTreeMap<String, String>, keys: &[&str]) -> usize {
    for key in keys {
        let value = get_usize(map, key);
        if value != 0 {
            return value;
        }
    }
    0
}

fn get_f64_fallback(
    map: &BTreeMap<String, String>,
    raw_float_keys: &[&str],
    ppm_keys: &[&str],
) -> f64 {
    for key in raw_float_keys {
        if let Some(v) = map.get(*key).and_then(|v| v.parse::<f64>().ok()) {
            return v;
        }
    }
    for key in ppm_keys {
        if let Some(v) = map.get(*key).and_then(|v| v.parse::<u32>().ok()) {
            return v as f64 / 10_000.0;
        }
    }
    0.0
}

fn render_txt(rows: &[CaseSummary]) -> String {
    let mut out = String::new();

    let mut codec_rank = rows.to_vec();
    codec_rank.sort_by_key(|r| {
        (
            r.codec_total_exact(),
            usize::from(!r.stable),
            r.closure_total_exact,
            r.bridge_closure_total_exact,
            r.bridge_object_count,
            r.override_count,
            r.override_run_count,
            r.override_path_bytes_exact,
            r.default_local_chunk_bytes,
        )
    });

    let mut classic_closure_rank = rows.to_vec();
    classic_closure_rank.sort_by_key(|r| {
        (
            usize::from(!r.stable),
            r.closure_total_exact,
            r.bridge_closure_total_exact,
            r.codec_total_exact(),
            r.bridge_object_count,
            r.bridge_segment_count,
            r.override_count,
            r.override_run_count,
            r.override_path_bytes_exact,
            r.default_local_chunk_bytes,
        )
    });

    let mut bridge_closure_rank = rows.to_vec();
    bridge_closure_rank.sort_by_key(|r| {
        (
            usize::from(!r.stable),
            r.bridge_closure_total_exact,
            r.closure_total_exact,
            r.codec_total_exact(),
            r.bridge_object_count,
            r.bridge_object_window_count,
            r.bridge_segment_count,
            r.bridge_window_count,
            r.override_run_count,
            r.override_path_bytes_exact,
            r.default_local_chunk_bytes,
        )
    });

    let mut surface_rank = rows.to_vec();
    surface_rank.sort_by_key(|r| {
        (
            r.best_total_piecewise_payload_exact,
            usize::from(!r.stable),
            r.codec_total_exact(),
            r.closure_total_exact,
            r.bridge_closure_total_exact,
            r.bridge_object_count,
            r.bridge_segment_count,
            r.override_count,
            r.default_local_chunk_bytes,
        )
    });

    if let Some(best) = codec_rank.first() {
        out.push_str("codec_best_label=");
        out.push_str(&best.label);
        out.push('\n');
        out.push_str("codec_best_total_exact=");
        out.push_str(&best.codec_total_exact().to_string());
        out.push('\n');
    }
    if let Some(best) = classic_closure_rank.first() {
        out.push_str("classic_closure_best_label=");
        out.push_str(&best.label);
        out.push('\n');
        out.push_str("classic_closure_best_total_exact=");
        out.push_str(&best.closure_total_exact.to_string());
        out.push('\n');
    }
    if let Some(best) = bridge_closure_rank.first() {
        out.push_str("bridge_closure_best_label=");
        out.push_str(&best.label);
        out.push('\n');
        out.push_str("bridge_closure_best_total_exact=");
        out.push_str(&best.bridge_closure_total_exact.to_string());
        out.push('\n');
    }
    if let Some(best) = surface_rank.first() {
        out.push_str("surface_best_label=");
        out.push_str(&best.label);
        out.push('\n');
        out.push_str("surface_best_total_exact=");
        out.push_str(&best.best_total_piecewise_payload_exact.to_string());
        out.push('\n');
        out.push_str("surface_best_surface=");
        out.push_str(&best.best_surface);
        out.push('\n');
    }

    out.push_str("\n--- codec-ranking ---\n");
    for (idx, row) in codec_rank.iter().enumerate() {
        out.push_str(&format!(
            "rank={} label={} objective={} codec_total_exact={} classic_closure_total_exact={} bridge_closure_total_exact={} grade={} stable={} law={} chunk={} overrides={} bridge_segments={} bridge_windows={} bridge_object_kind={} bridge_object_count={} bridge_object_window_count={} bridge_object_path_mode={} bridge_object_path_bytes_exact={} runs={} max_run_len={} target_windows={} override_density_pct={:.6} override_path_mode={} override_path_bytes_exact={} frontier_search_mode={} frontier_candidate_count={} frontier_current_winner_kind={} artifact_selection_kind={} selected_via_overlay={} default_gain_exact={} replay_gap_exact={} artifact_path={}\n",
            idx + 1,
            row.label,
            row.body_select_objective,
            row.codec_total_exact(),
            row.closure_total_exact,
            row.bridge_closure_total_exact,
            row.closure_grade(),
            row.stable,
            row.target_global_law_id,
            row.default_local_chunk_bytes,
            row.override_count,
            row.bridge_segment_count,
            row.bridge_window_count,
            row.bridge_object_kind,
            row.bridge_object_count,
            row.bridge_object_window_count,
            row.bridge_object_path_mode,
            row.bridge_object_path_bytes_exact,
            row.override_run_count,
            row.max_override_run_length,
            row.target_window_count,
            row.override_density_pct,
            row.override_path_mode,
            row.override_path_bytes_exact,
            row.frontier_search_mode,
            row.frontier_candidate_count,
            row.frontier_current_winner_kind,
            row.artifact_selection_kind,
            row.selected_via_overlay(),
            row.default_gain_exact,
            row.replay_gap_exact,
            row.artifact_path,
        ));
    }

    out.push_str("\n--- surface-ranking ---\n");
    for (idx, row) in surface_rank.iter().enumerate() {
        out.push_str(&format!(
            "rank={} label={} objective={} best_surface={} best_total_exact={} best_delta_vs_artifact_exact={} surface_beats_artifact={} codec_total_exact={} classic_closure_total_exact={} bridge_closure_total_exact={} stable={} law={} chunk={} overrides={} bridge_segments={} bridge_windows={} bridge_object_kind={} bridge_object_count={} bridge_object_window_count={} runs={} max_run_len={} override_path_mode={} artifact_selection_kind={} artifact_path={}\n",
            idx + 1,
            row.label,
            row.body_select_objective,
            row.best_surface,
            row.best_total_piecewise_payload_exact,
            row.best_delta_vs_artifact_exact,
            row.surface_beats_artifact(),
            row.codec_total_exact(),
            row.closure_total_exact,
            row.bridge_closure_total_exact,
            row.stable,
            row.target_global_law_id,
            row.default_local_chunk_bytes,
            row.override_count,
            row.bridge_segment_count,
            row.bridge_window_count,
            row.bridge_object_kind,
            row.bridge_object_count,
            row.bridge_object_window_count,
            row.override_run_count,
            row.max_override_run_length,
            row.override_path_mode,
            row.artifact_selection_kind,
            row.artifact_path,
        ));
    }

    out.push_str("\n--- classic-closure-ranking ---\n");
    for (idx, row) in classic_closure_rank.iter().enumerate() {
        out.push_str(&format!(
            "rank={} label={} objective={} classic_closure_total_exact={} bridge_closure_total_exact={} codec_total_exact={} closure_penalty_exact={} bridge_closure_penalty_exact={} grade={} stable={} law={} chunk={} overrides={} bridge_segments={} bridge_windows={} bridge_object_kind={} bridge_object_count={} bridge_object_window_count={} bridge_density_pct={:.6} runs={} max_run_len={} target_windows={} untouched_window_count={} untouched_window_pct={:.6} override_density_pct={:.6} override_path_mode={} override_path_bytes_exact={} frontier_current_winner_kind={} artifact_selection_kind={} closure_frontier_visible={} closure_frontier_ordinals={} closure_frontier_gap_vs_empty_exact={} bridge_frontier_visible={} bridge_frontier_ordinals={} bridge_frontier_gap_vs_empty_exact={} anchored_overlay_attempted={} anchored_overlay_accepted={} anchored_overlay_comparator={} anchored_overlay_rejection_reason={} anchored_overlay_selected_total_delta_exact={} anchored_overlay_closure_total_delta_exact={} anchored_overlay_bridge_closure_total_delta_exact={} drift_exact={} collapse_90_failures={} newline_extinct_failures={}\n",
            idx + 1,
            row.label,
            row.body_select_objective,
            row.closure_total_exact,
            row.bridge_closure_total_exact,
            row.codec_total_exact(),
            row.closure_penalty_exact,
            row.bridge_closure_penalty_exact,
            row.closure_grade(),
            row.stable,
            row.target_global_law_id,
            row.default_local_chunk_bytes,
            row.override_count,
            row.bridge_segment_count,
            row.bridge_window_count,
            row.bridge_object_kind,
            row.bridge_object_count,
            row.bridge_object_window_count,
            row.bridge_density_pct(),
            row.override_run_count,
            row.max_override_run_length,
            row.target_window_count,
            row.untouched_window_count,
            row.untouched_window_pct,
            row.override_density_pct,
            row.override_path_mode,
            row.override_path_bytes_exact,
            row.frontier_current_winner_kind,
            row.artifact_selection_kind,
            row.closure_frontier_visible(),
            row.frontier_best_non_empty_closure_ordinals,
            row.frontier_best_non_empty_closure_closure_gap_vs_empty_exact,
            row.bridge_frontier_visible(),
            row.frontier_best_non_empty_bridge_ordinals,
            row.frontier_best_non_empty_bridge_bridge_gap_vs_empty_exact,
            row.anchored_overlay_attempted,
            row.anchored_overlay_accepted,
            row.anchored_overlay_comparator,
            row.anchored_overlay_rejection_reason,
            row.anchored_overlay_selected_total_delta_exact,
            row.anchored_overlay_closure_total_delta_exact,
            row.anchored_overlay_bridge_closure_total_delta_exact,
            row.drift_exact,
            row.collapse_90_failures,
            row.newline_extinct_failures,
        ));
    }

    out.push_str("\n--- bridge-closure-ranking ---\n");
    for (idx, row) in bridge_closure_rank.iter().enumerate() {
        out.push_str(&format!(
            "rank={} label={} objective={} bridge_closure_total_exact={} classic_closure_total_exact={} codec_total_exact={} bridge_closure_penalty_exact={} closure_penalty_exact={} grade={} stable={} law={} chunk={} overrides={} bridge_segments={} bridge_windows={} bridge_object_kind={} bridge_object_count={} bridge_object_window_count={} bridge_object_path_mode={} bridge_object_path_bytes_exact={} bridge_density_pct={:.6} runs={} max_run_len={} target_windows={} untouched_window_count={} untouched_window_pct={:.6} override_density_pct={:.6} override_path_mode={} override_path_bytes_exact={} frontier_current_winner_kind={} artifact_selection_kind={} closure_frontier_visible={} closure_frontier_ordinals={} closure_frontier_gap_vs_empty_exact={} bridge_frontier_visible={} bridge_frontier_ordinals={} bridge_frontier_gap_vs_empty_exact={} anchored_overlay_attempted={} anchored_overlay_accepted={} anchored_overlay_comparator={} anchored_overlay_rejection_reason={} anchored_overlay_selected_total_delta_exact={} anchored_overlay_closure_total_delta_exact={} anchored_overlay_bridge_closure_total_delta_exact={} drift_exact={} collapse_90_failures={} newline_extinct_failures={}\n",
            idx + 1,
            row.label,
            row.body_select_objective,
            row.bridge_closure_total_exact,
            row.closure_total_exact,
            row.codec_total_exact(),
            row.bridge_closure_penalty_exact,
            row.closure_penalty_exact,
            row.closure_grade(),
            row.stable,
            row.target_global_law_id,
            row.default_local_chunk_bytes,
            row.override_count,
            row.bridge_segment_count,
            row.bridge_window_count,
            row.bridge_object_kind,
            row.bridge_object_count,
            row.bridge_object_window_count,
            row.bridge_object_path_mode,
            row.bridge_object_path_bytes_exact,
            row.bridge_density_pct(),
            row.override_run_count,
            row.max_override_run_length,
            row.target_window_count,
            row.untouched_window_count,
            row.untouched_window_pct,
            row.override_density_pct,
            row.override_path_mode,
            row.override_path_bytes_exact,
            row.frontier_current_winner_kind,
            row.artifact_selection_kind,
            row.closure_frontier_visible(),
            row.frontier_best_non_empty_closure_ordinals,
            row.frontier_best_non_empty_closure_closure_gap_vs_empty_exact,
            row.bridge_frontier_visible(),
            row.frontier_best_non_empty_bridge_ordinals,
            row.frontier_best_non_empty_bridge_bridge_gap_vs_empty_exact,
            row.anchored_overlay_attempted,
            row.anchored_overlay_accepted,
            row.anchored_overlay_comparator,
            row.anchored_overlay_rejection_reason,
            row.anchored_overlay_selected_total_delta_exact,
            row.anchored_overlay_closure_total_delta_exact,
            row.anchored_overlay_bridge_closure_total_delta_exact,
            row.drift_exact,
            row.collapse_90_failures,
            row.newline_extinct_failures,
        ));
    }

    out.push_str("\n--- selection-truth ---\n");
    for row in rows {
        out.push_str(&format!(
            "label={} artifact_selection_kind={} artifact_selection_reason={} artifact_selection_used_bridge_comparator={} artifact_selection_bridge_tie_codec_improved={} artifact_selection_baseline_chunk_bytes={} artifact_selection_overlay_chunk_bytes={} frontier_raw_current_winner_kind={} frontier_raw_current_winner_reason={} frontier_current_winner_kind={} frontier_current_winner_reason={}\n",
            row.label,
            row.artifact_selection_kind,
            row.artifact_selection_reason,
            row.artifact_selection_used_bridge_comparator,
            row.artifact_selection_bridge_tie_codec_improved,
            row.artifact_selection_baseline_chunk_bytes,
            row.artifact_selection_overlay_chunk_bytes,
            row.frontier_raw_current_winner_kind,
            row.frontier_raw_current_winner_reason,
            row.frontier_current_winner_kind,
            row.frontier_current_winner_reason,
        ));
    }

    out.push_str("\n--- case-details ---\n");
    for row in rows {
        out.push_str(&format!(
            "label={} artifact_path={} target_global_law_id={} objective={} default_local_chunk_bytes={} codec_total_exact={} projected_default_total_piecewise_payload_exact={} default_gain_exact={} classic_closure_penalty_exact={} classic_closure_total_exact={} bridge_closure_penalty_exact={} bridge_closure_total_exact={} override_count={} bridge_segment_count={} bridge_window_count={} bridge_object_kind={} bridge_object_count={} bridge_object_window_count={} bridge_object_path_mode={} bridge_object_path_bytes_exact={} bridge_density_pct={:.6} override_run_count={} max_override_run_length={} target_window_count={} override_density_pct={:.6} untouched_window_pct={:.6} override_path_mode={} override_path_bytes_exact={} artifact_selection_kind={} artifact_selection_reason={} artifact_selection_used_bridge_comparator={} artifact_selection_bridge_tie_codec_improved={} artifact_selection_baseline_chunk_bytes={} artifact_selection_overlay_chunk_bytes={} frontier_search_mode={} frontier_candidate_count={} frontier_raw_current_winner_kind={} frontier_raw_current_winner_reason={} frontier_current_winner_kind={} frontier_current_winner_reason={} frontier_best_non_empty_closure_ordinals={} frontier_best_non_empty_closure_closure_gap_vs_empty_exact={} frontier_best_non_empty_bridge_ordinals={} frontier_best_non_empty_bridge_bridge_gap_vs_empty_exact={} anchored_overlay_attempted={} anchored_overlay_accepted={} anchored_overlay_comparator={} anchored_overlay_rejection_reason={} anchored_overlay_baseline_chunk_bytes={} anchored_overlay_overlay_chunk_bytes={} anchored_overlay_baseline_selected_total_piecewise_payload_exact={} anchored_overlay_overlay_selected_total_piecewise_payload_exact={} anchored_overlay_baseline_closure_total_exact={} anchored_overlay_overlay_closure_total_exact={} anchored_overlay_baseline_bridge_closure_total_exact={} anchored_overlay_overlay_bridge_closure_total_exact={} anchored_overlay_baseline_selected_override_window_count={} anchored_overlay_overlay_selected_override_window_count={} anchored_overlay_baseline_bridge_segment_count={} anchored_overlay_overlay_bridge_segment_count={} anchored_overlay_baseline_bridge_window_count={} anchored_overlay_overlay_bridge_window_count={} anchored_overlay_baseline_bridge_object_kind={} anchored_overlay_overlay_bridge_object_kind={} anchored_overlay_baseline_bridge_object_count={} anchored_overlay_overlay_bridge_object_count={} anchored_overlay_baseline_bridge_object_window_count={} anchored_overlay_overlay_bridge_object_window_count={} anchored_overlay_baseline_bridge_object_path_mode={} anchored_overlay_overlay_bridge_object_path_mode={} anchored_overlay_baseline_bridge_object_path_bytes_exact={} anchored_overlay_overlay_bridge_object_path_bytes_exact={} anchored_overlay_baseline_override_run_count={} anchored_overlay_overlay_override_run_count={} anchored_overlay_baseline_max_override_run_length={} anchored_overlay_overlay_max_override_run_length={} anchored_overlay_baseline_override_path_bytes_exact={} anchored_overlay_overlay_override_path_bytes_exact={} anchored_overlay_baseline_closure_penalty_exact={} anchored_overlay_overlay_closure_penalty_exact={} anchored_overlay_baseline_bridge_closure_penalty_exact={} anchored_overlay_overlay_bridge_closure_penalty_exact={} anchored_overlay_baseline_mode_penalty_exact={} anchored_overlay_overlay_mode_penalty_exact={} anchored_overlay_baseline_best_surface={} anchored_overlay_overlay_best_surface={} anchored_overlay_baseline_best_total_piecewise_payload_exact={} anchored_overlay_overlay_best_total_piecewise_payload_exact={} anchored_overlay_baseline_best_delta_vs_piecewise_exact={} anchored_overlay_overlay_best_delta_vs_piecewise_exact={} anchored_overlay_baseline_surface_beats_piecewise={} anchored_overlay_overlay_surface_beats_piecewise={} anchored_overlay_selected_total_delta_exact={} anchored_overlay_closure_total_delta_exact={} anchored_overlay_bridge_closure_total_delta_exact={} drift_exact={} replay_selected_total_piecewise_payload_exact={} replay_gap_exact={} best_surface={} best_total_exact={} best_delta_vs_artifact_exact={} surface_beats_artifact={} collapse_90_failures={} newline_extinct_failures={} stable={} grade={}\n",
            row.label,
            row.artifact_path,
            row.target_global_law_id,
            row.body_select_objective,
            row.default_local_chunk_bytes,
            row.codec_total_exact(),
            row.projected_default_total_piecewise_payload_exact,
            row.default_gain_exact,
            row.closure_penalty_exact,
            row.closure_total_exact,
            row.bridge_closure_penalty_exact,
            row.bridge_closure_total_exact,
            row.override_count,
            row.bridge_segment_count,
            row.bridge_window_count,
            row.bridge_object_kind,
            row.bridge_object_count,
            row.bridge_object_window_count,
            row.bridge_object_path_mode,
            row.bridge_object_path_bytes_exact,
            row.bridge_density_pct(),
            row.override_run_count,
            row.max_override_run_length,
            row.target_window_count,
            row.override_density_pct,
            row.untouched_window_pct,
            row.override_path_mode,
            row.override_path_bytes_exact,
            row.artifact_selection_kind,
            row.artifact_selection_reason,
            row.artifact_selection_used_bridge_comparator,
            row.artifact_selection_bridge_tie_codec_improved,
            row.artifact_selection_baseline_chunk_bytes,
            row.artifact_selection_overlay_chunk_bytes,
            row.frontier_search_mode,
            row.frontier_candidate_count,
            row.frontier_raw_current_winner_kind,
            row.frontier_raw_current_winner_reason,
            row.frontier_current_winner_kind,
            row.frontier_current_winner_reason,
            row.frontier_best_non_empty_closure_ordinals,
            row.frontier_best_non_empty_closure_closure_gap_vs_empty_exact,
            row.frontier_best_non_empty_bridge_ordinals,
            row.frontier_best_non_empty_bridge_bridge_gap_vs_empty_exact,
            row.anchored_overlay_attempted,
            row.anchored_overlay_accepted,
            row.anchored_overlay_comparator,
            row.anchored_overlay_rejection_reason,
            row.anchored_overlay_baseline_chunk_bytes,
            row.anchored_overlay_overlay_chunk_bytes,
            row.anchored_overlay_baseline_selected_total_piecewise_payload_exact,
            row.anchored_overlay_overlay_selected_total_piecewise_payload_exact,
            row.anchored_overlay_baseline_closure_total_exact,
            row.anchored_overlay_overlay_closure_total_exact,
            row.anchored_overlay_baseline_bridge_closure_total_exact,
            row.anchored_overlay_overlay_bridge_closure_total_exact,
            row.anchored_overlay_baseline_selected_override_window_count,
            row.anchored_overlay_overlay_selected_override_window_count,
            row.anchored_overlay_baseline_bridge_segment_count,
            row.anchored_overlay_overlay_bridge_segment_count,
            row.anchored_overlay_baseline_bridge_window_count,
            row.anchored_overlay_overlay_bridge_window_count,
            row.anchored_overlay_baseline_bridge_object_kind,
            row.anchored_overlay_overlay_bridge_object_kind,
            row.anchored_overlay_baseline_bridge_object_count,
            row.anchored_overlay_overlay_bridge_object_count,
            row.anchored_overlay_baseline_bridge_object_window_count,
            row.anchored_overlay_overlay_bridge_object_window_count,
            row.anchored_overlay_baseline_bridge_object_path_mode,
            row.anchored_overlay_overlay_bridge_object_path_mode,
            row.anchored_overlay_baseline_bridge_object_path_bytes_exact,
            row.anchored_overlay_overlay_bridge_object_path_bytes_exact,
            row.anchored_overlay_baseline_override_run_count,
            row.anchored_overlay_overlay_override_run_count,
            row.anchored_overlay_baseline_max_override_run_length,
            row.anchored_overlay_overlay_max_override_run_length,
            row.anchored_overlay_baseline_override_path_bytes_exact,
            row.anchored_overlay_overlay_override_path_bytes_exact,
            row.anchored_overlay_baseline_closure_penalty_exact,
            row.anchored_overlay_overlay_closure_penalty_exact,
            row.anchored_overlay_baseline_bridge_closure_penalty_exact,
            row.anchored_overlay_overlay_bridge_closure_penalty_exact,
            row.anchored_overlay_baseline_mode_penalty_exact,
            row.anchored_overlay_overlay_mode_penalty_exact,
            row.anchored_overlay_baseline_best_surface,
            row.anchored_overlay_overlay_best_surface,
            row.anchored_overlay_baseline_best_total_piecewise_payload_exact,
            row.anchored_overlay_overlay_best_total_piecewise_payload_exact,
            row.anchored_overlay_baseline_best_delta_vs_piecewise_exact,
            row.anchored_overlay_overlay_best_delta_vs_piecewise_exact,
            row.anchored_overlay_baseline_surface_beats_piecewise,
            row.anchored_overlay_overlay_surface_beats_piecewise,
            row.anchored_overlay_selected_total_delta_exact,
            row.anchored_overlay_closure_total_delta_exact,
            row.anchored_overlay_bridge_closure_total_delta_exact,
            row.drift_exact,
            row.replay_selected_total_piecewise_payload_exact,
            row.replay_gap_exact,
            row.best_surface,
            row.best_total_piecewise_payload_exact,
            row.best_delta_vs_artifact_exact,
            row.surface_beats_artifact(),
            row.collapse_90_failures,
            row.newline_extinct_failures,
            row.stable,
            row.closure_grade(),
        ));
    }

    out
}

fn render_csv(rows: &[CaseSummary]) -> String {
    let mut out = String::new();
    out.push_str(
        "label,target_global_law_id,body_select_objective,default_local_chunk_bytes,codec_total_exact,projected_default_total_piecewise_payload_exact,default_gain_exact,closure_penalty_exact,closure_total_exact,bridge_closure_penalty_exact,bridge_closure_total_exact,override_count,bridge_segment_count,bridge_window_count,bridge_object_kind,bridge_object_count,bridge_object_window_count,bridge_object_path_mode,bridge_object_path_bytes_exact,override_run_count,max_override_run_length,target_window_count,override_density_pct,untouched_window_pct,override_path_mode,override_path_bytes_exact,artifact_selection_kind,artifact_selection_used_bridge_comparator,artifact_selection_bridge_tie_codec_improved,artifact_selection_baseline_chunk_bytes,artifact_selection_overlay_chunk_bytes,frontier_raw_current_winner_kind,frontier_current_winner_kind,drift_exact,replay_selected_total_piecewise_payload_exact,replay_gap_exact,best_surface,best_total_piecewise_payload_exact,best_delta_vs_artifact_exact,surface_beats_artifact,stable,stability_failures,collapse_90_failures,newline_extinct_failures,grade,frontier_search_mode,frontier_candidate_count,frontier_current_winner_reason,frontier_best_non_empty_closure_ordinals,frontier_best_non_empty_closure_closure_net_total_delta_exact,frontier_best_non_empty_bridge_ordinals,frontier_best_non_empty_bridge_bridge_net_total_delta_exact,anchored_overlay_attempted,anchored_overlay_accepted,anchored_overlay_comparator,anchored_overlay_rejection_reason,anchored_overlay_baseline_chunk_bytes,anchored_overlay_overlay_chunk_bytes,anchored_overlay_baseline_selected_override_window_count,anchored_overlay_overlay_selected_override_window_count,anchored_overlay_baseline_bridge_segment_count,anchored_overlay_overlay_bridge_segment_count,anchored_overlay_baseline_bridge_window_count,anchored_overlay_overlay_bridge_window_count,anchored_overlay_baseline_bridge_object_kind,anchored_overlay_overlay_bridge_object_kind,anchored_overlay_baseline_bridge_object_count,anchored_overlay_overlay_bridge_object_count,anchored_overlay_baseline_bridge_object_window_count,anchored_overlay_overlay_bridge_object_window_count,anchored_overlay_baseline_bridge_object_path_mode,anchored_overlay_overlay_bridge_object_path_mode,anchored_overlay_baseline_bridge_object_path_bytes_exact,anchored_overlay_overlay_bridge_object_path_bytes_exact,anchored_overlay_baseline_override_run_count,anchored_overlay_overlay_override_run_count,anchored_overlay_baseline_override_path_bytes_exact,anchored_overlay_overlay_override_path_bytes_exact,anchored_overlay_baseline_closure_penalty_exact,anchored_overlay_overlay_closure_penalty_exact,anchored_overlay_baseline_bridge_closure_penalty_exact,anchored_overlay_overlay_bridge_closure_penalty_exact,anchored_overlay_baseline_bridge_closure_total_exact,anchored_overlay_overlay_bridge_closure_total_exact,anchored_overlay_selected_total_delta_exact,anchored_overlay_closure_total_delta_exact,anchored_overlay_bridge_closure_total_delta_exact,artifact_path\n",
    );

    for row in rows {
        let cols = vec![
            csv_field(&row.label),
            csv_field(&row.target_global_law_id),
            csv_field(&row.body_select_objective),
            row.default_local_chunk_bytes.to_string(),
            row.codec_total_exact().to_string(),
            row.projected_default_total_piecewise_payload_exact.to_string(),
            row.default_gain_exact.to_string(),
            row.closure_penalty_exact.to_string(),
            row.closure_total_exact.to_string(),
            row.bridge_closure_penalty_exact.to_string(),
            row.bridge_closure_total_exact.to_string(),
            row.override_count.to_string(),
            row.bridge_segment_count.to_string(),
            row.bridge_window_count.to_string(),
            csv_field(&row.bridge_object_kind),
            row.bridge_object_count.to_string(),
            row.bridge_object_window_count.to_string(),
            csv_field(&row.bridge_object_path_mode),
            row.bridge_object_path_bytes_exact.to_string(),
            row.override_run_count.to_string(),
            row.max_override_run_length.to_string(),
            row.target_window_count.to_string(),
            format!("{:.6}", row.override_density_pct),
            format!("{:.6}", row.untouched_window_pct),
            csv_field(&row.override_path_mode),
            row.override_path_bytes_exact.to_string(),
            csv_field(&row.artifact_selection_kind),
            row.artifact_selection_used_bridge_comparator.to_string(),
            row.artifact_selection_bridge_tie_codec_improved.to_string(),
            row.artifact_selection_baseline_chunk_bytes.to_string(),
            row.artifact_selection_overlay_chunk_bytes.to_string(),
            csv_field(&row.frontier_raw_current_winner_kind),
            csv_field(&row.frontier_current_winner_kind),
            row.drift_exact.to_string(),
            row.replay_selected_total_piecewise_payload_exact.to_string(),
            row.replay_gap_exact.to_string(),
            csv_field(&row.best_surface),
            row.best_total_piecewise_payload_exact.to_string(),
            row.best_delta_vs_artifact_exact.to_string(),
            row.surface_beats_artifact().to_string(),
            row.stable.to_string(),
            row.stability_failures.to_string(),
            row.collapse_90_failures.to_string(),
            row.newline_extinct_failures.to_string(),
            csv_field(row.closure_grade()),
            csv_field(&row.frontier_search_mode),
            row.frontier_candidate_count.to_string(),
            csv_field(&row.frontier_current_winner_reason),
            csv_field(&row.frontier_best_non_empty_closure_ordinals),
            row.frontier_best_non_empty_closure_closure_net_total_delta_exact
                .to_string(),
            csv_field(&row.frontier_best_non_empty_bridge_ordinals),
            row.frontier_best_non_empty_bridge_bridge_net_total_delta_exact
                .to_string(),
            row.anchored_overlay_attempted.to_string(),
            row.anchored_overlay_accepted.to_string(),
            csv_field(&row.anchored_overlay_comparator),
            csv_field(&row.anchored_overlay_rejection_reason),
            row.anchored_overlay_baseline_chunk_bytes.to_string(),
            row.anchored_overlay_overlay_chunk_bytes.to_string(),
            row.anchored_overlay_baseline_selected_override_window_count.to_string(),
            row.anchored_overlay_overlay_selected_override_window_count.to_string(),
            row.anchored_overlay_baseline_bridge_segment_count.to_string(),
            row.anchored_overlay_overlay_bridge_segment_count.to_string(),
            row.anchored_overlay_baseline_bridge_window_count.to_string(),
            row.anchored_overlay_overlay_bridge_window_count.to_string(),
            csv_field(&row.anchored_overlay_baseline_bridge_object_kind),
            csv_field(&row.anchored_overlay_overlay_bridge_object_kind),
            row.anchored_overlay_baseline_bridge_object_count.to_string(),
            row.anchored_overlay_overlay_bridge_object_count.to_string(),
            row.anchored_overlay_baseline_bridge_object_window_count.to_string(),
            row.anchored_overlay_overlay_bridge_object_window_count.to_string(),
            csv_field(&row.anchored_overlay_baseline_bridge_object_path_mode),
            csv_field(&row.anchored_overlay_overlay_bridge_object_path_mode),
            row.anchored_overlay_baseline_bridge_object_path_bytes_exact.to_string(),
            row.anchored_overlay_overlay_bridge_object_path_bytes_exact.to_string(),
            row.anchored_overlay_baseline_override_run_count.to_string(),
            row.anchored_overlay_overlay_override_run_count.to_string(),
            row.anchored_overlay_baseline_override_path_bytes_exact.to_string(),
            row.anchored_overlay_overlay_override_path_bytes_exact.to_string(),
            row.anchored_overlay_baseline_closure_penalty_exact.to_string(),
            row.anchored_overlay_overlay_closure_penalty_exact.to_string(),
            row.anchored_overlay_baseline_bridge_closure_penalty_exact.to_string(),
            row.anchored_overlay_overlay_bridge_closure_penalty_exact.to_string(),
            row.anchored_overlay_baseline_bridge_closure_total_exact.to_string(),
            row.anchored_overlay_overlay_bridge_closure_total_exact.to_string(),
            row.anchored_overlay_selected_total_delta_exact.to_string(),
            row.anchored_overlay_closure_total_delta_exact.to_string(),
            row.anchored_overlay_bridge_closure_total_delta_exact.to_string(),
            csv_field(&row.artifact_path),
        ];

        out.push_str(&cols.join(","));
        out.push('\n');
    }

    out
}

fn csv_field(raw: &str) -> String {
    format!("\"{}\"", raw.replace('"', "\"\""))
}