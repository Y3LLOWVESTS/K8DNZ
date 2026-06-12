// crates/k8dnz-cli/src/main.rs

use clap::{Args, Parser, Subcommand};

mod cmd;
mod io;

#[derive(Parser)]
#[command(name = "k8dnz-cli")]
#[command(about = "K8DNZ / Cadence Project CLI", long_about = None)]
pub struct Cli {
    #[command(subcommand)]
    pub cmd: Commands,
}

#[derive(Subcommand)]
pub enum Commands {
    /// Run the simulator (tokens/stats/qsearch)
    Sim(cmd::sim::SimArgs),

    /// Regenerate token stream from a recipe (.k8r)
    Regen(cmd::regen::RegenArgs),

    /// Encode a file into .ark using cadence keystream XOR
    Encode(cmd::encode::EncodeArgs),

    /// Decode a .ark back to original bytes
    Decode(cmd::decode_file::DecodeFileArgs),

    /// Inspect a .ark artifact (magic/crc, embedded recipe + id, sizes)
    ArkInspect(cmd::ark_inspect::ArkInspectArgs),

    /// Analyze a file as raw bytes (histogram, entropy, top bytes)
    Analyze(cmd::analyze::AnalyzeArgs),

    /// Tune/search recipes (fit + qsearch + stats)
    Tune(cmd::tune::TuneArgs),

    /// Timing map tools (TM1)
    Timemap(cmd::timemap::TimemapArgs),

    /// Recipe tools (.k8r)
    Recipe(cmd::recipe::RecipeArgs),

    /// ARK string tools (ARK1S)
    ArkKey(cmd::arkkey::ArkKeyArgs),

    /// Orbital experiment engine (closed-form gear math)
    Orbexp(cmd::orbexp::OrbExpArgs),

    /// Lane encoder (K8L1) with hard budget gate
    Encode2kb(cmd::encode2kb::Encode2kbArgs),

    /// Lane decoder (K8L1)
    Decode2kb(cmd::decode2kb::Decode2kbArgs),

    /// Lane sweep CSV (artifact bytes vs size)
    LaneSweep(cmd::lane_sweep::LaneSweepArgs),

    /// Ω sweep CSV (fast skip/stride scan for one lane)
    OmegaSweep(cmd::omega_sweep::OmegaSweepArgs),

    /// Ω hillclimb (multi-lane skip/stride tuning across rounds)
    OmegaHillclimb(cmd::omega_hillclimb::OmegaHillclimbArgs),

    /// ApexTrace generator / fitter
    #[command(name = "apextrace")]
    ApexTrace(cmd::apextrace::ApexTraceArgs),

    /// Time Experiment primitive probe commands
    #[command(name = "timeexp")]
    Timeexp(TimeexpCliArgs),
}

#[derive(Args, Debug)]
pub struct TimeexpCliArgs {
    /// Timeexp subcommand: freeze | fit | replay | sweep | null-analyze | nsg-fit
    pub subcommand: String,

    /// Remaining arguments passed directly to the timeexp subcommand handler
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    pub args: Vec<String>,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    match cli.cmd {
        Commands::Sim(args) => cmd::sim::run(args),
        Commands::Regen(args) => cmd::regen::run(args),
        Commands::Encode(args) => cmd::encode::run(args),
        Commands::Decode(args) => cmd::decode_file::run(args),
        Commands::ArkInspect(args) => cmd::ark_inspect::run(args),
        Commands::Analyze(args) => cmd::analyze::run(args),
        Commands::Tune(args) => cmd::tune::run(args),
        Commands::Timemap(args) => cmd::timemap::run(args),
        Commands::Recipe(args) => cmd::recipe::run(args),
        Commands::ArkKey(args) => cmd::arkkey::run(args),
        Commands::Orbexp(args) => cmd::orbexp::run(args),
        Commands::Encode2kb(args) => cmd::encode2kb::run(args),
        Commands::Decode2kb(args) => cmd::decode2kb::run(args),
        Commands::LaneSweep(args) => cmd::lane_sweep::run(args),
        Commands::OmegaSweep(args) => cmd::omega_sweep::run(args),
        Commands::OmegaHillclimb(args) => cmd::omega_hillclimb::run(args),
        Commands::ApexTrace(args) => cmd::apextrace::run(args),
        Commands::Timeexp(args) => cmd::timeexp::dispatch(&args.subcommand, &args.args),
    }
}
