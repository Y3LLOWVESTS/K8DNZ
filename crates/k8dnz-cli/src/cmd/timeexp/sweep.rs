use std::path::PathBuf;

use anyhow::{bail, Result};

use super::common::{ensure_dir, parse_mode, read_bytes, write_text};
use k8dnz_core::timeexp::{bytes_to_symbols, fit_first_future_hits, DeterministicRimGenerator, PrimitiveRecipe};

pub fn run(args: &[String]) -> Result<()> {
    if args.len() < 4 {
        bail!("usage: timeexp sweep <input-file> <mode> <seed-count> <out-dir>");
    }

    let input = PathBuf::from(&args[0]);
    let mode = parse_mode(&args[1]).ok_or_else(|| anyhow::anyhow!("unsupported mode {}", args[1]))?;
    let seed_count: usize = args[2].parse()?;
    let out_dir = PathBuf::from(&args[3]);
    ensure_dir(&out_dir)?;

    let bytes = read_bytes(&input)?;
    let target_symbols = bytes_to_symbols(&bytes, mode);

    let mut rows = Vec::with_capacity(seed_count + 1);
    rows.push("seed_index,matched_entries,exhausted".to_string());

    for seed_index in 0..seed_count {
        let mut recipe = PrimitiveRecipe::stub();
        recipe.seed.bytes = vec![seed_index as u8, (seed_index >> 8) as u8, 0xCA, 0xDE];
        let generator = DeterministicRimGenerator::new(recipe, mode);
        let fit = fit_first_future_hits(&generator, &target_symbols, 250_000);
        rows.push(format!("{seed_index},{},{}", fit.entries.len(), fit.exhausted));
    }

    write_text(&out_dir.join("scoreboard.csv"), &rows.join("\n"))?;
    Ok(())
}
