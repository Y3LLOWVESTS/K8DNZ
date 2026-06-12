// crates/k8dnz-cli/src/cmd/mod.rs

pub mod analyze;
pub mod apextrace;
pub mod ark_inspect;
pub mod arkkey;
pub mod decode_file;
pub mod encode;
pub mod recipe;
pub mod regen;
pub mod sim;
pub mod timemap;
pub mod tune;

pub mod orbexp;

pub mod encode2kb;
pub mod decode2kb;
pub mod lane_sweep;

pub mod omega;
pub mod omega_sweep;
pub mod omega_hillclimb;

// NEW (Time Experiment scaffold)
pub mod timeexp;