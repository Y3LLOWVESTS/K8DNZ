use std::num::NonZeroU64;

use super::{alignment_for_recipe, Alignment};

use crate::fixed::turn32::Turn32;

use crate::vision::{MotionEvent, Stage, TickRecord, VisionError, VisionRecipe};

use crate::vision::emission::sample_pair;

/// Direct mathematical representation of a fixed-frustum recipe.
///
/// No mutable simulation state is required.
#[derive(Clone, Copy, Debug)]
pub struct ClosedForm {
    recipe: VisionRecipe,
    seed: u32,
    alignment: Option<Alignment>,
    landing_phase: Turn32,
}

impl ClosedForm {
    pub fn new(recipe: VisionRecipe, seed: u32) -> Result<Self, VisionError> {
        let alignment = alignment_for_recipe(recipe)?;

        let landing_phase =
            Turn32::HALF.wrapping_add(Turn32(recipe.v_l.0.wrapping_mul(recipe.climb_steps)));

        Ok(Self {
            recipe,
            seed,
            alignment,
            landing_phase,
        })
    }

    pub fn alignment(&self) -> Option<Alignment> {
        self.alignment
    }

    /// First arrival at the upper rim, successful or not.
    pub fn first_rim_tick(&self) -> Option<u64> {
        self.alignment
            .map(|a| a.first_tick + u64::from(self.recipe.climb_steps))
    }

    /// Whether the calculated landing is on the upper diameter.
    pub fn landing_is_valid(&self) -> bool {
        self.landing_phase == Turn32::ZERO || self.landing_phase == Turn32::HALF
    }

    /// Duration of a complete, successful emission cycle.
    ///
    /// None means no simultaneous contact or a terminal rim miss.
    pub fn cycle_ticks(&self) -> Option<u64> {
        if self.landing_is_valid() {
            self.first_rim_tick()
        } else {
            None
        }
    }

    /// Calculate the exact observable record at an absolute tick.
    ///
    /// Tick zero is the initial state.
    /// An emission tick retains the completed climb record.
    /// Requests beyond a terminal rim miss return Finished.
    pub fn record_at(&self, tick: u64) -> Result<TickRecord, VisionError> {
        let (cycle, local_tick) = if tick == 0 {
            (1, 0)
        } else if let Some(length) = self.cycle_ticks() {
            ((tick - 1) / length + 1, (tick - 1) % length + 1)
        } else {
            if let Some(end) = self.first_rim_tick() {
                if tick > end {
                    return Err(VisionError::Finished);
                }
            }

            (1, tick)
        };

        let n = self.recipe.climb_steps;

        let contact = self
            .alignment
            .map(|a| a.first_tick)
            .filter(|&t| local_tick >= t);

        let (stage, a, c, climb_step, event) = if let Some(contact) = contact {
            let j = (local_tick - contact) as u32;

            let a = Turn32::HALF.wrapping_add(Turn32(self.recipe.v_l.0.wrapping_mul(j)));

            let c = a.wrapping_add(Turn32::HALF);

            let event = if j == 0 {
                MotionEvent::Transfer {
                    incoming_a: Turn32::ZERO,
                    incoming_c: Turn32::HALF,
                }
            } else if j < n {
                MotionEvent::Advance
            } else if self.landing_is_valid() {
                let pair =
                    sample_pair(a, c, j, n, tick, self.seed).ok_or(VisionError::ZeroClimbSteps)?;

                MotionEvent::Emit { pair }
            } else {
                MotionEvent::RimMiss
            };

            (Stage::Climb, a, c, Some(j), event)
        } else {
            // Reduction modulo 2^32 is intentional.
            let t = local_tick as u32;

            let a = Turn32(
                self.recipe
                    .a0
                    .0
                    .wrapping_add(self.recipe.v_a.0.wrapping_mul(t)),
            );

            let c = Turn32(
                self.recipe
                    .c0
                    .0
                    .wrapping_sub(self.recipe.v_c.0.wrapping_mul(t)),
            );

            let event = if tick == 0 {
                MotionEvent::Initial
            } else {
                MotionEvent::Advance
            };

            (Stage::Free, a, c, None, event)
        };

        Ok(TickRecord {
            tick,
            cycle,
            stage,
            a,
            c,
            climb_step,
            total_climb_steps: n,
            event,
        })
    }

    /// Direct access to a one-based emission index.
    ///
    /// None means the recipe cannot produce an emission.
    /// ClockOverflow means the requested emission is outside
    /// the supported u64 clock.
    pub fn emission_at(&self, index: NonZeroU64) -> Result<Option<TickRecord>, VisionError> {
        let Some(length) = self.cycle_ticks() else {
            return Ok(None);
        };

        let tick = length
            .checked_mul(index.get())
            .ok_or(VisionError::ClockOverflow)?;

        self.record_at(tick).map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vision::VisionMachine;

    const Q: u64 = 1u64 << 32;
    const U: u32 = 1 << 24;
    const GRID: u32 = 1 << 28;

    fn index(n: u64) -> NonZeroU64 {
        NonZeroU64::new(n).unwrap()
    }

    fn compare(recipe: VisionRecipe, seed: u32, ticks: u64) {
        let direct = ClosedForm::new(recipe, seed).unwrap();

        let mut simulated = VisionMachine::new(recipe, seed).unwrap();

        assert_eq!(direct.record_at(0).unwrap(), simulated.snapshot());

        for tick in 1..=ticks {
            let expected = simulated.step();

            assert_eq!(direct.record_at(tick), expected, "tick={tick} seed={seed}");

            if expected.is_err() {
                break;
            }
        }
    }

    fn bytes(model: &ClosedForm, n: u64) -> [u8; 6] {
        model
            .emission_at(index(n))
            .unwrap()
            .unwrap()
            .event
            .pair()
            .unwrap()
            .to_bytes()
    }

    #[test]
    fn vision_closed_form_reference_trajectory() {
        let recipe = VisionRecipe::fixed_v1();

        for seed in [0, 1, 42, Turn32::HALF.0, u32::MAX] {
            compare(recipe, seed, 17 * 256);
        }

        let model = ClosedForm::new(recipe, 0).unwrap();

        assert_eq!(
            model.alignment(),
            Some(Alignment {
                first_tick: 128,
                period: 256,
            })
        );

        assert_eq!(model.first_rim_tick(), Some(256));
        assert_eq!(model.cycle_ticks(), Some(256));
        assert!(model.landing_is_valid());

        println!(
            "reference trajectory: \
             21760 advancing records matched"
        );
    }

    #[test]
    fn vision_closed_form_shifted_contact() {
        let mut recipe = VisionRecipe::fixed_v1();

        recipe.a0 = recipe.a0.wrapping_add(recipe.v_a);

        recipe.c0 = recipe.c0.wrapping_sub(recipe.v_c);

        let model = ClosedForm::new(recipe, 0).unwrap();

        assert_eq!(model.alignment().unwrap().first_tick, 127);

        assert_eq!(model.cycle_ticks(), Some(255));

        assert_eq!(bytes(&model, 1), [0x00, 0xA2, 0xFF, 0xFF, 0x5D, 0x00]);

        compare(recipe, 0, 1024);
    }

    #[test]
    fn vision_closed_form_swapped_landing() {
        let mut recipe = VisionRecipe::fixed_v1();

        recipe.v_l = Turn32(2 * U);

        let model = ClosedForm::new(recipe, 0).unwrap();

        let record = model.emission_at(index(1)).unwrap().unwrap();

        assert_eq!(record.tick, 256);

        assert_eq!((record.a, record.c), (Turn32::HALF, Turn32::ZERO));

        assert_eq!(bytes(&model, 1), [0xFF, 0x5F, 0x00, 0x00, 0xA0, 0xFF]);

        compare(recipe, 0, 1024);
    }

    #[test]
    fn vision_closed_form_impossible_alignment() {
        let mut recipe = VisionRecipe::fixed_v1();

        recipe.a0 = recipe.a0.wrapping_add(recipe.v_a);

        let model = ClosedForm::new(recipe, 0).unwrap();

        assert_eq!(model.alignment(), None);
        assert_eq!(model.first_rim_tick(), None);
        assert_eq!(model.cycle_ticks(), None);

        assert_eq!(model.emission_at(index(1)), Ok(None));

        compare(recipe, 0, 512);

        let record = model.record_at(u64::MAX).unwrap();

        assert_eq!(record.cycle, 1);
        assert_eq!(record.stage, Stage::Free);
        assert_eq!(record.event, MotionEvent::Advance);

        assert_eq!(record.a, recipe.a0.wrapping_sub(recipe.v_a));

        assert_eq!(record.c, recipe.c0.wrapping_add(recipe.v_c));
    }

    #[test]
    fn vision_closed_form_terminal_rim_miss() {
        let mut recipe = VisionRecipe::fixed_v1();

        recipe.v_l = Turn32(3 * U + 1);

        let model = ClosedForm::new(recipe, 0).unwrap();

        assert_eq!(model.first_rim_tick(), Some(256));
        assert_eq!(model.cycle_ticks(), None);
        assert!(!model.landing_is_valid());

        let record = model.record_at(256).unwrap();

        assert_eq!(record.a, Turn32(128));

        assert_eq!(record.c, Turn32(Turn32::HALF.0 + 128));

        assert_eq!(record.event, MotionEvent::RimMiss);
        assert_eq!(record.event.pair(), None);

        assert_eq!(model.record_at(257), Err(VisionError::Finished));

        assert_eq!(model.emission_at(index(1)), Ok(None));

        compare(recipe, 0, 257);
    }

    #[test]
    fn vision_closed_form_billionth_emission() {
        let model = ClosedForm::new(VisionRecipe::fixed_v1(), 0).unwrap();

        let record = model.emission_at(index(1_000_000_000)).unwrap().unwrap();

        assert_eq!(record.tick, 256_000_000_000);
        assert_eq!(record.cycle, 1_000_000_000);

        assert_eq!(
            bytes(&model, 1_000_000_000),
            [0x80, 0xFF, 0x00, 0x7F, 0x00, 0xFF]
        );

        println!(
            "billionth emission: tick={} bytes={:02X?}",
            record.tick,
            record.event.pair().unwrap().to_bytes()
        );
    }

    #[test]
    fn vision_closed_form_clock_boundary() {
        let model = ClosedForm::new(VisionRecipe::fixed_v1(), 0).unwrap();

        let last_index = u64::MAX / 256;

        let last = model.emission_at(index(last_index)).unwrap().unwrap();

        assert_eq!(last.tick, u64::MAX - 255);

        assert_eq!(
            bytes(&model, last_index),
            [0xFF, 0x00, 0x60, 0x00, 0xFF, 0x9F]
        );

        let final_tick = model.record_at(u64::MAX).unwrap();

        assert_eq!(final_tick.cycle, last_index + 1);
        assert_eq!(final_tick.climb_step, Some(127));
        assert_eq!(final_tick.event, MotionEvent::Advance);

        assert_eq!(
            model.emission_at(index(last_index + 1)),
            Err(VisionError::ClockOverflow)
        );

        println!(
            "last representable emission: \
             index={last_index} tick={}",
            last.tick
        );
    }

    #[test]
    fn vision_closed_form_long_orbit() {
        let mut recipe = VisionRecipe::fixed_v1();

        recipe.v_a = Turn32(u32::MAX);
        recipe.v_c = Turn32(0x8000_0001);

        recipe.a0 = recipe.v_a;

        recipe.c0 = Turn32::HALF.wrapping_sub(recipe.v_c);

        let model = ClosedForm::new(recipe, 0).unwrap();

        assert_eq!(model.alignment().unwrap().first_tick, Q - 1);

        let before = model.record_at(Q - 2).unwrap();

        assert_eq!(before.stage, Stage::Free);

        let transfer = model.record_at(Q - 1).unwrap();

        assert_eq!(
            transfer.event,
            MotionEvent::Transfer {
                incoming_a: Turn32::ZERO,
                incoming_c: Turn32::HALF,
            }
        );

        assert_eq!(model.cycle_ticks(), Some(Q + 127));

        assert_eq!(bytes(&model, 1), [0x00, 0xFF, 0x6D, 0xFF, 0x00, 0x92]);

        let record = model.emission_at(index(1)).unwrap().unwrap();

        println!(
            "long-orbit emission: tick={} bytes={:02X?}",
            record.tick,
            record.event.pair().unwrap().to_bytes()
        );
    }

    #[test]
    fn vision_closed_form_rejects_invalid_recipe() {
        let mut recipe = VisionRecipe::fixed_v1();

        recipe.climb_steps = 0;

        assert!(matches!(
            ClosedForm::new(recipe, 0),
            Err(VisionError::ZeroClimbSteps)
        ));
    }

    #[test]
    fn vision_closed_form_generalized_grid() {
        let mut cases = 0u64;

        for a in 0u32..16 {
            for c in 0u32..16 {
                for va in 1u32..=7 {
                    for vc in 1u32..=7 {
                        if va == vc {
                            continue;
                        }

                        let mut recipe = VisionRecipe::fixed_v1();

                        recipe.a0 = Turn32(a * GRID);
                        recipe.c0 = Turn32(c * GRID);

                        recipe.v_a = Turn32(va * GRID);
                        recipe.v_c = Turn32(vc * GRID);

                        recipe.climb_steps = 4;

                        recipe.v_l = Turn32(1 << 29);

                        compare(recipe, 42, 40);

                        recipe.v_l = Turn32(1);

                        compare(recipe, 42, 40);

                        cases += 2;
                    }
                }
            }
        }

        assert_eq!(cases, 21_504);

        println!(
            "generalized trajectory comparison: \
             {cases} recipes matched"
        );
    }
}
