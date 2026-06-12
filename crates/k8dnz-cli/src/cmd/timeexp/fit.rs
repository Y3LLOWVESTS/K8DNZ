use std::path::PathBuf;

use anyhow::{bail, Context, Result};

use super::common::{
    ensure_dir, parse_mode, parse_seed_hex, read_bytes, write_recipe_metadata, write_srtm_csv,
    write_symbol_csv, write_text, write_bytes, RunLayout,
};
use k8dnz_core::timeexp::{
    bytes_to_symbols, encoded_size_estimate, fit_first_future_hits, into_run_artifacts, score_raw,
    symbols_to_bytes, DeterministicRimGenerator, PrimitiveRecipe,
};

pub fn run(args: &[String]) -> Result<()> {
    if args.len() < 3 {
        bail!("usage: timeexp fit <input-file> <mode> <out-dir> [max-ticks] [seed-hex]");
    }

    let input = PathBuf::from(&args[0]);
    let mode =
        parse_mode(&args[1]).ok_or_else(|| anyhow::anyhow!("unsupported mode {}", args[1]))?;
    let out_dir = PathBuf::from(&args[2]);
    let max_ticks = if args.len() >= 4 {
        args[3]
            .parse::<u64>()
            .with_context(|| format!("invalid max-ticks '{}'", args[3]))?
    } else {
        1_000_000
    };

    let mut recipe = PrimitiveRecipe::stub();
    if args.len() >= 5 {
        recipe.seed = parse_seed_hex(&args[4])?;
    }
    if !recipe.seed.is_within_first_pass_budget() {
        bail!(
            "seed exceeds first-pass budget: {} bytes (max 40)",
            recipe.seed.byte_len()
        );
    }

    ensure_dir(&out_dir)?;
    let layout = RunLayout::new(out_dir);

    let bytes = read_bytes(&input)
        .with_context(|| format!("failed to read input {}", input.display()))?;
    let target_symbols = bytes_to_symbols(&bytes, mode);
    let generator = DeterministicRimGenerator::new(recipe.clone(), mode);
    let fit = fit_first_future_hits(&generator, &target_symbols, max_ticks);
    let summary = fit.summary.clone();
    let artifacts = into_run_artifacts(&generator, target_symbols, fit.clone());

    write_recipe_metadata(&layout.recipe_path, &recipe, mode)?;
    write_symbol_csv(&layout.target_symbols_path, &artifacts.target_symbols)?;
    write_srtm_csv(&layout.srtm_csv_path, &fit.entries)?;

    let preview = generator
        .preview(0, 64)
        .into_iter()
        .map(|event| format!("{},{}", event.tick, event.symbol))
        .collect::<Vec<_>>()
        .join("\n");
    write_text(&layout.preview_path, &preview)?;

    let sizes = encoded_size_estimate(&fit.entries);
    let raw_score = score_raw(&recipe, sizes.delta_varint_estimate);
    let coverage = generator.coverage(max_ticks);

    if artifacts.report.exact_replay {
        let replayed_bytes =
            symbols_to_bytes(&artifacts.replayed_symbols, mode).map_err(anyhow::Error::msg)?;
        write_bytes(&layout.replay_bin_path, &replayed_bytes)?;
    }

    let report = format!(
        concat!(
            "input_path={}\n",
            "recipe_id={}\n",
            "mode={}\n",
            "seed_hex={}\n",
            "seed_bytes={}\n",
            "law_bytes_estimate={}\n",
            "input_bytes={}\n",
            "symbol_count={}\n",
            "entries={}\n",
            "exhausted={}\n",
            "max_ticks={}\n",
            "first_tick={}\n",
            "last_tick={}\n",
            "mean_delta_floor={}\n",
            "median_delta={}\n",
            "max_delta={}\n",
            "raw_absolute_u64_bytes={}\n",
            "raw_delta_u64_bytes={}\n",
            "delta_varint_estimate_bytes={}\n",
            "delta_of_delta_varint_estimate_bytes={}\n",
            "raw_score_estimate={}\n",
            "exact_replay={}\n",
            "first_mismatch_index={}\n",
            "coverage_distinct_symbols_seen={}\n",
            "coverage_alphabet_size={}\n",
            "coverage_ppm={}\n",
        ),
        input.display(),
        recipe.recipe_id,
        mode,
        recipe.seed.to_hex(),
        recipe.seed.byte_len(),
        recipe.law_byte_len_estimate(),
        bytes.len(),
        artifacts.target_symbols.len(),
        fit.entries.len(),
        fit.exhausted,
        max_ticks,
        format_opt_u64(summary.first_tick),
        format_opt_u64(summary.last_tick),
        summary.mean_delta_floor,
        summary.median_delta,
        summary.max_delta,
        sizes.raw_absolute_u64,
        sizes.raw_delta_u64,
        sizes.delta_varint_estimate,
        sizes.delta_of_delta_varint_estimate,
        raw_score,
        artifacts.report.exact_replay,
        format_opt_usize(artifacts.report.first_mismatch_index),
        coverage.distinct_symbols_seen,
        coverage.alphabet_size,
        coverage.coverage_ppm,
    );

    write_text(&layout.report_path, &report)?;
    Ok(())
}

fn format_opt_u64(value: Option<u64>) -> String {
    value
        .map(|v| v.to_string())
        .unwrap_or_else(|| "none".to_string())
}

fn format_opt_usize(value: Option<usize>) -> String {
    value
        .map(|v| v.to_string())
        .unwrap_or_else(|| "none".to_string())
}