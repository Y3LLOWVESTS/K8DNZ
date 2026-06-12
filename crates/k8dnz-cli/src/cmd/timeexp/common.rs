use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, Context, Result};
use k8dnz_core::timeexp::{PluralityMode, PrimitiveRecipe, PrimitiveSeed, SrtmEntry};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunLayout {
    pub root: PathBuf,
    pub report_path: PathBuf,
    pub recipe_path: PathBuf,
    pub target_symbols_path: PathBuf,
    pub srtm_csv_path: PathBuf,
    pub replay_bin_path: PathBuf,
    pub preview_path: PathBuf,
}

impl RunLayout {
    pub fn new(root: PathBuf) -> Self {
        Self {
            report_path: root.join("report.txt"),
            recipe_path: root.join("recipe.txt"),
            target_symbols_path: root.join("target.symbols"),
            srtm_csv_path: root.join("srtm.csv"),
            replay_bin_path: root.join("replay.bin"),
            preview_path: root.join("rim_stream.preview"),
            root,
        }
    }
}

pub fn ensure_dir(path: &Path) -> Result<()> {
    fs::create_dir_all(path)
        .with_context(|| format!("failed to create directory {}", path.display()))
}

pub fn write_text(path: &Path, text: &str) -> Result<()> {
    if let Some(parent) = path.parent() {
        ensure_dir(parent)?;
    }
    fs::write(path, text).with_context(|| format!("failed to write {}", path.display()))
}

pub fn append_text(path: &Path, text: &str) -> Result<()> {
    let existing = if path.exists() {
        read_text(path)?
    } else {
        String::new()
    };

    let merged = if existing.is_empty() {
        text.to_string()
    } else if existing.ends_with('\n') {
        format!("{existing}{text}")
    } else {
        format!("{existing}\n{text}")
    };

    write_text(path, &merged)
}

pub fn write_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        ensure_dir(parent)?;
    }
    fs::write(path, bytes).with_context(|| format!("failed to write {}", path.display()))
}

pub fn read_bytes(path: &Path) -> Result<Vec<u8>> {
    fs::read(path).with_context(|| format!("failed to read {}", path.display()))
}

pub fn read_text(path: &Path) -> Result<String> {
    fs::read_to_string(path).with_context(|| format!("failed to read {}", path.display()))
}

pub fn parse_mode(label: &str) -> Option<PluralityMode> {
    PluralityMode::from_label(label)
}

pub fn parse_seed_hex(hex: &str) -> Result<PrimitiveSeed> {
    PrimitiveSeed::from_hex(hex).map_err(anyhow::Error::msg)
}

pub fn write_symbol_csv(path: &Path, symbols: &[u16]) -> Result<()> {
    let text = symbols
        .iter()
        .map(|s| s.to_string())
        .collect::<Vec<_>>()
        .join(",");
    write_text(path, &text)
}

pub fn read_symbol_csv(path: &Path) -> Result<Vec<u16>> {
    let text = read_text(path)?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }

    trimmed
        .split(',')
        .map(|part| {
            part.trim().parse::<u16>().with_context(|| {
                format!(
                    "failed to parse symbol '{}' from {}",
                    part.trim(),
                    path.display()
                )
            })
        })
        .collect()
}

pub fn write_srtm_csv(path: &Path, entries: &[SrtmEntry]) -> Result<()> {
    let csv = entries
        .iter()
        .map(|entry| {
            format!(
                "{},{},{},{}",
                entry.symbol_index, entry.symbol, entry.tick, entry.delta
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    write_text(path, &csv)
}

pub fn read_srtm_csv(path: &Path) -> Result<Vec<SrtmEntry>> {
    let text = read_text(path)?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }

    trimmed
        .lines()
        .map(parse_srtm_entry)
        .collect::<Result<Vec<_>>>()
}

pub fn write_recipe_metadata(
    path: &Path,
    recipe: &PrimitiveRecipe,
    mode: PluralityMode,
) -> Result<()> {
    let null_symbol_text = recipe
        .null_symbol
        .map(|v| v.to_string())
        .unwrap_or_else(|| "none".to_string());

    let text = format!(
        concat!(
            "recipe_id={}\n",
            "mode={}\n",
            "seed_hex={}\n",
            "v_a={}\n",
            "v_c={}\n",
            "epsilon={}\n",
            "v_l={}\n",
            "delta_turns_q32={}\n",
            "phase_bias={}\n",
            "field_seed={}\n",
            "quant_bias={}\n",
            "null_symbol={}\n",
        ),
        recipe.recipe_id,
        mode,
        recipe.seed.to_hex(),
        recipe.v_a,
        recipe.v_c,
        recipe.epsilon,
        recipe.v_l,
        recipe.delta_turns_q32,
        recipe.phase_bias,
        recipe.field_seed,
        recipe.quant_bias,
        null_symbol_text,
    );

    write_text(path, &text)
}

pub fn read_recipe_metadata(path: &Path) -> Result<(PrimitiveRecipe, PluralityMode)> {
    let text = read_text(path)?;
    let kv = parse_key_value_text(&text);

    let recipe_id = required(&kv, "recipe_id")?.to_string();
    let mode_label = required(&kv, "mode")?;
    let mode = parse_mode(mode_label)
        .ok_or_else(|| anyhow!("unsupported mode '{}'", mode_label))?;
    let seed = parse_seed_hex(required(&kv, "seed_hex")?)?;

    let null_symbol = match required(&kv, "null_symbol")? {
        "none" => None,
        value => Some(value.parse::<u16>().with_context(|| {
            format!("failed to parse null_symbol '{}' from {}", value, path.display())
        })?),
    };

    let recipe = PrimitiveRecipe {
        recipe_id,
        seed,
        v_a: parse_required_u32(&kv, "v_a", path)?,
        v_c: parse_required_u32(&kv, "v_c", path)?,
        epsilon: parse_required_u32(&kv, "epsilon", path)?,
        v_l: parse_required_u32(&kv, "v_l", path)?,
        delta_turns_q32: parse_required_u32(&kv, "delta_turns_q32", path)?,
        phase_bias: parse_required_u32(&kv, "phase_bias", path)?,
        field_seed: parse_required_u32(&kv, "field_seed", path)?,
        quant_bias: parse_required_u32(&kv, "quant_bias", path)?,
        null_symbol,
    };

    Ok((recipe, mode))
}

fn parse_srtm_entry(line: &str) -> Result<SrtmEntry> {
    let parts = line.split(',').map(str::trim).collect::<Vec<_>>();
    if parts.len() != 4 {
        bail!("invalid srtm csv row: {line}");
    }

    Ok(SrtmEntry {
        symbol_index: parts[0]
            .parse()
            .with_context(|| format!("invalid symbol_index in row '{line}'"))?,
        symbol: parts[1]
            .parse()
            .with_context(|| format!("invalid symbol in row '{line}'"))?,
        tick: parts[2]
            .parse()
            .with_context(|| format!("invalid tick in row '{line}'"))?,
        delta: parts[3]
            .parse()
            .with_context(|| format!("invalid delta in row '{line}'"))?,
    })
}

fn parse_key_value_text(text: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();

    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some((key, value)) = trimmed.split_once('=') {
            out.insert(key.trim().to_string(), value.trim().to_string());
        }
    }

    out
}

fn required<'a>(kv: &'a BTreeMap<String, String>, key: &str) -> Result<&'a str> {
    kv.get(key)
        .map(|v| v.as_str())
        .ok_or_else(|| anyhow!("missing '{}' in recipe metadata", key))
}

fn parse_required_u32(
    kv: &BTreeMap<String, String>,
    key: &str,
    path: &Path,
) -> Result<u32> {
    let value = required(kv, key)?;
    value.parse::<u32>().with_context(|| {
        format!(
            "failed to parse '{}'='{}' from {}",
            key,
            value,
            path.display()
        )
    })
}
