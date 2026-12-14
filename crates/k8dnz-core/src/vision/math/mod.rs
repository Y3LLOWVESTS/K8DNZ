//! Exact mathematical analysis of the Cadence mechanism.

mod alignment;
mod capacity;
mod closed_form;
mod inverse;
mod period;
mod sequence;

pub mod descriptor;
pub mod representation;

pub use alignment::{alignment_for_recipe, solve_alignment, Alignment};

pub use capacity::{
    joint_seed_intervals, prefix_sequence_count, selected_sequence_count, selection_bits,
    JointSeedReport, SeedConstraint, SeedSpan,
};

pub use closed_form::ClosedForm;

pub use inverse::{
    inverse_emissions, pair_for_rank, rank_for_pair, seed_interval, EmissionMatches, SeedInterval,
    UPPER_PAIR_ALPHABET,
};

pub use period::{analyze_period, sampled_hue_period, PeriodReport, FIELD_PERIOD_TICKS};

pub use sequence::{SequenceError, SequenceIndex};

mod wave_sequence;

pub use wave_sequence::{WaveSequenceError, WaveSequenceIndex};

mod wave_inverse;

pub use wave_inverse::{
    inverse_wave_emissions, wave_seed_constraints,
    WaveInverseError, WaveObservation, WaveSeedSet,
    WaveTimingMatches,
};

mod wave_b_sequence;

pub use wave_b_sequence::WaveBSequenceIndex;

mod wave_b_inverse;

pub use wave_b_inverse::{
    inverse_wave_b_emissions, wave_b_seed_constraints,
    WaveBSeedBranch, WaveBSeedSet,
};
