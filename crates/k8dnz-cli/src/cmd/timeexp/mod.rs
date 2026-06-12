pub mod common;
pub mod fit;
pub mod freeze;
pub mod nsg_fit;
pub mod null_analyze;
pub mod replay;
pub mod sweep;

use anyhow::{bail, Result};

pub fn dispatch(subcommand: &str, args: &[String]) -> Result<()> {
    match subcommand {
        "freeze" => freeze::run(args),
        "fit" => fit::run(args),
        "replay" => replay::run(args),
        "sweep" => sweep::run(args),
        "null-analyze" => null_analyze::run(args),
        "nsg-fit" => nsg_fit::run(args),
        other => bail!("unsupported timeexp subcommand: {other}"),
    }
}
