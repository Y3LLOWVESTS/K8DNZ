use std::path::PathBuf;

use anyhow::{bail, Result};

use super::common::{parse_mode, read_bytes, write_text};
use k8dnz_core::timeexp::{analyze_null_runs, bytes_to_symbols, fit_first_future_hits, DeterministicRimGenerator, PrimitiveRecipe};

pub fn run(args: &[String]) -> Result<()> {
    if args.len() < 4 {
        bail!("usage: timeexp null-analyze <input-file> <mode> <null-symbol> <out-file>");
    }

    let input = PathBuf::from(&args[0]);
    let mode = parse_mode(&args[1]).ok_or_else(|| anyhow::anyhow!("unsupported mode {}", args[1]))?;
    let null_symbol: u16 = args[2].parse()?;
    let out_file = PathBuf::from(&args[3]);

    let bytes = read_bytes(&input)?;
    let target_symbols = bytes_to_symbols(&bytes, mode);

    let mut recipe = PrimitiveRecipe::stub();
    recipe.null_symbol = Some(null_symbol);
    let generator = DeterministicRimGenerator::new(recipe, mode);
    let fit = fit_first_future_hits(&generator, &target_symbols, 250_000);
    let analysis = analyze_null_runs(&generator, &fit.entries, 10_000, Some(null_symbol));

    let text = format!(
        "null_symbol={}\nnull_count={}\nnon_null_count={}\nnull_density_ppm={}\nruns={}\n",
        null_symbol,
        analysis.null_count,
        analysis.non_null_count,
        analysis.null_density_ppm,
        analysis.runs.len(),
    );
    write_text(&out_file, &text)?;
    Ok(())
}
