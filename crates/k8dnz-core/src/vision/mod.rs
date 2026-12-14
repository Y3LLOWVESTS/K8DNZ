//! Fixed-frustum reconstruction.
//! Patch 2: motion, deterministic color field,
//! ordered RGB emission and continuous cycles.

mod dynamics;
mod emission;
mod field;
mod recipe;

pub use dynamics::{MotionEvent, Stage, TickRecord, VisionMachine};

pub use field::color_at;

pub use recipe::{Geometry, Section, VisionError, VisionRecipe};
pub mod math;
pub mod wave_field;

#[cfg(test)]
mod wave_field_tests;

pub mod wave_b_field;
