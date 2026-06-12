use std::path::PathBuf;

use anyhow::{bail, Result};

use super::common::{ensure_dir, write_text};
use k8dnz_core::timeexp::NsgCandidate;

pub fn run(args: &[String]) -> Result<()> {
    if args.len() < 2 {
        bail!("usage: timeexp nsg-fit <raw-bytes> <out-dir>");
    }

    let raw_bytes: usize = args[0].parse()?;
    let out_dir = PathBuf::from(&args[1]);
    ensure_dir(&out_dir)?;

    let candidate = NsgCandidate {
        family_name: "stub.delta_family".to_string(),
        law_bytes_estimate: 24,
        seed_bytes_estimate: 8,
        correction_bytes_estimate: raw_bytes.saturating_sub(16),
    };
    let score = candidate.score_against_raw(raw_bytes);

    let text = format!(
        "family_name={}\ntotal_bytes_estimate={}\nimproves_on_raw={}\n",
        candidate.family_name,
        score.total_bytes_estimate,
        score.improves_on_raw,
    );
    write_text(&out_dir.join("nsg_report.txt"), &text)?;
    Ok(())
}
