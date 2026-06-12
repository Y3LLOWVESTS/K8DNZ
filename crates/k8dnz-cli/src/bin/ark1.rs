use anyhow::{bail, Result};
use clap::Parser;

#[path = "../cmd/apextrace/apex_law_program/mod.rs"]
mod apex_law_program;

#[derive(Parser, Debug)]
#[command(name = "ark1")]
#[command(about = "Friendly standalone .ark1 compressor/decompressor")]
struct Cli {
    #[arg(short = 'c', value_name = "FILE", conflicts_with = "decompress")]
    compress: Option<String>,

    #[arg(short = 'd', value_name = "FILE", conflicts_with = "compress")]
    decompress: Option<String>,

    #[arg(short = 'o', long = "out", value_name = "DIR")]
    out_dir: String,

    #[arg(long = "reports", value_name = "DIR", default_value = "reports")]
    reports_dir: String,
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    match (cli.compress.as_deref(), cli.decompress.as_deref()) {
        (Some(input), None) => {
            let artifact = apex_law_program::build_truth_artifact_default(
                input,
                &cli.out_dir,
                &cli.reports_dir,
            )?;
            println!("{}", artifact.display());
            Ok(())
        }
        (None, Some(artifact)) => {
            let output = apex_law_program::replay_truth_artifact_default(
                artifact,
                &cli.out_dir,
                &cli.reports_dir,
            )?;
            println!("{}", output.display());
            Ok(())
        }
        _ => bail!("use either -c <path_to_file> or -d <path_to_file>"),
    }
}
