use std::path::PathBuf;

use anyhow::{bail, Result};

use super::common::{
    append_text, parse_mode, read_bytes, read_recipe_metadata, read_srtm_csv, read_symbol_csv,
    write_bytes, RunLayout,
};
use k8dnz_core::timeexp::{
    bytes_to_symbols, replay_symbols, symbols_to_bytes, DeterministicRimGenerator, PrimitiveRecipe,
};

pub fn run(args: &[String]) -> Result<()> {
    match args.len() {
        1 | 2 => run_from_run_dir(args),
        4 | 5 => run_legacy(args),
        _ => bail!(
            "usage: timeexp replay <run-dir> [out-file]\n   or: timeexp replay <target-file> <mode> <srtm-csv> <out-file> [recipe-file]"
        ),
    }
}

fn run_from_run_dir(args: &[String]) -> Result<()> {
    let run_dir = PathBuf::from(&args[0]);
    let layout = RunLayout::new(run_dir);
    let out_file = if args.len() >= 2 {
        PathBuf::from(&args[1])
    } else {
        layout.replay_bin_path.clone()
    };

    let (recipe, mode) = read_recipe_metadata(&layout.recipe_path)?;
    let target_symbols = read_symbol_csv(&layout.target_symbols_path)?;
    let entries = read_srtm_csv(&layout.srtm_csv_path)?;

    k8dnz_core::timeexp::srtm::validate_entries(&entries).map_err(anyhow::Error::msg)?;

    let generator = DeterministicRimGenerator::new(recipe, mode);
    let replayed_symbols = replay_symbols(&generator, &entries);
    let replayed_bytes = symbols_to_bytes(&replayed_symbols, mode).map_err(anyhow::Error::msg)?;
    write_bytes(&out_file, &replayed_bytes)?;

    let first_mismatch_index = first_mismatch_index(&target_symbols, &replayed_symbols);
    let exact = first_mismatch_index.is_none() && replayed_symbols.len() == target_symbols.len();

    let report_append = format!(
        concat!(
            "replay_output_path={}\n",
            "replay_exact={}\n",
            "replay_first_mismatch_index={}\n",
        ),
        out_file.display(),
        exact,
        format_opt_usize(first_mismatch_index),
    );
    append_text(&layout.report_path, &report_append)?;

    if !exact {
        bail!(
            "replay mismatch for run-dir {} at symbol index {}",
            layout.root.display(),
            format_opt_usize(first_mismatch_index)
        );
    }

    Ok(())
}

fn run_legacy(args: &[String]) -> Result<()> {
    let target_file = PathBuf::from(&args[0]);
    let mode =
        parse_mode(&args[1]).ok_or_else(|| anyhow::anyhow!("unsupported mode {}", args[1]))?;
    let srtm_file = PathBuf::from(&args[2]);
    let out_file = PathBuf::from(&args[3]);

    let target_symbols = bytes_to_symbols(&read_bytes(&target_file)?, mode);
    let entries = read_srtm_csv(&srtm_file)?;
    k8dnz_core::timeexp::srtm::validate_entries(&entries).map_err(anyhow::Error::msg)?;

    let recipe = if args.len() >= 5 {
        let (recipe, recipe_mode) = read_recipe_metadata(&PathBuf::from(&args[4]))?;
        if recipe_mode != mode {
            bail!(
                "recipe mode {} does not match requested replay mode {}",
                recipe_mode,
                mode
            );
        }
        recipe
    } else {
        PrimitiveRecipe::stub()
    };

    let generator = DeterministicRimGenerator::new(recipe, mode);
    let replayed_symbols = replay_symbols(&generator, &entries);
    let replayed_bytes = symbols_to_bytes(&replayed_symbols, mode).map_err(anyhow::Error::msg)?;
    write_bytes(&out_file, &replayed_bytes)?;

    let first_mismatch_index = first_mismatch_index(&target_symbols, &replayed_symbols);
    if first_mismatch_index.is_some() || replayed_symbols.len() != target_symbols.len() {
        bail!(
            "legacy replay mismatch at symbol index {}",
            format_opt_usize(first_mismatch_index)
        );
    }

    Ok(())
}

fn first_mismatch_index(target: &[u16], replayed: &[u16]) -> Option<usize> {
    let common_len = target.len().min(replayed.len());

    for idx in 0..common_len {
        if target[idx] != replayed[idx] {
            return Some(idx);
        }
    }

    if target.len() != replayed.len() {
        return Some(common_len);
    }

    None
}

fn format_opt_usize(value: Option<usize>) -> String {
    value
        .map(|v| v.to_string())
        .unwrap_or_else(|| "none".to_string())
}
