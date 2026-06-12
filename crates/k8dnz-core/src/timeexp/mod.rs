pub mod generator;
pub mod metrics;
pub mod nsg;
pub mod nulls;
pub mod plurality;
pub mod srtm;
pub mod types;

pub use generator::{DeterministicRimGenerator, GeneratorEvent};
pub use metrics::{
    delta_histogram, encoded_size_estimate, mean_u64, median_u64, score_closure, score_raw,
    DeltaBucket, EncodedSizeEstimate,
};
pub use nsg::{NsgCandidate, NsgScore};
pub use nulls::{analyze_null_runs, NullAnalysis, NullRun};
pub use plurality::{bytes_to_symbols, symbols_to_bytes};
pub use srtm::{fit_first_future_hits, into_run_artifacts, replay_symbols, SrtmFitResult};
pub use types::{
    CoverageStats, PluralityMode, PrimitiveRecipe, PrimitiveSeed, RunArtifacts, RunReport,
    ScheduleEncoding, SrtmEntry, SrtmSummary,
};
