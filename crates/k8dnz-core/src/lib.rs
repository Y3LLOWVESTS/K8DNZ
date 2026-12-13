// crates/k8dnz-core/src/lib.rs

pub mod error;
pub mod validate;

pub mod dynamics;
pub mod field;
pub mod fixed;
pub mod recipe;
pub mod signal;
pub mod stats;

// NEW
pub mod orbexp;

// NEW (Lane MVP)
pub mod repr;
pub mod symbol;
pub mod lane;

// NEW (Time Experiment scaffold)
pub mod timeexp;

pub use crate::dynamics::engine::Engine;
pub use crate::recipe::recipe::Recipe;
pub use crate::signal::token::{PackedByte, PairToken};
pub mod vision;