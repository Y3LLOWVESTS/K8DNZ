use std::path::PathBuf;

use anyhow::{bail, Context, Result};

use super::common::{ensure_dir, read_bytes, write_bytes, write_text};

pub fn run(args: &[String]) -> Result<()> {
    if args.len() < 2 {
        bail!("usage: timeexp freeze <input-file> <output-dir>");
    }

    let input = PathBuf::from(&args[0]);
    let out_dir = PathBuf::from(&args[1]);
    ensure_dir(&out_dir)?;
    let bytes = read_bytes(&input).with_context(|| format!("failed to load {}", input.display()))?;
    let frozen = if bytes.len() > 100 { &bytes[..100] } else { &bytes[..] };
    write_bytes(&out_dir.join("genesis1_first100.bin"), frozen)?;
    let hex = frozen.iter().map(|b| format!("{b:02x}")).collect::<String>();
    write_text(&out_dir.join("genesis1_first100.hex"), &hex)?;
    Ok(())
}
