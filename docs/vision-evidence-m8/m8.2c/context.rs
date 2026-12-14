use std::num::NonZeroU64;

use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::math::ClosedForm;
use k8dnz_core::vision::wave_b_field::WaveBField;

pub type Pair = [u8; 6];

pub const MAX_HORIZON: usize = 128;

#[derive(Clone, Copy, Debug)]
pub struct Context {
    recipe: RecipeId,
    field: WaveBField,
    seed: u32,
    horizon: usize,
}

impl Context {
    pub fn new(
        recipe: RecipeId,
        field: WaveBField,
        seed: u32,
        horizon: usize,
    ) -> Result<Self, String> {
        if horizon > MAX_HORIZON {
            return Err("unsupported horizon".into());
        }

        Ok(Self {
            recipe,
            field,
            seed,
            horizon,
        })
    }

    pub fn generate(&self) -> Result<Vec<Pair>, String> {
        let schedule: Vec<usize> =
            (1..=self.horizon).collect();

        self.replay(&schedule)
    }

    pub fn replay(
        &self,
        schedule: &[usize],
    ) -> Result<Vec<Pair>, String> {
        let mut previous = 0usize;

        for &index in schedule {
            if index <= previous || index > self.horizon {
                return Err("invalid emission schedule".into());
            }

            previous = index;
        }

        let model =
            ClosedForm::new(self.recipe.recipe(), self.seed)
                .map_err(|e| format!("{e:?}"))?;

        let cycle = model
            .cycle_ticks()
            .ok_or_else(|| "no authorized cycle".to_string())?;

        let mut result = Vec::with_capacity(schedule.len());

        for &index in schedule {
            let n = NonZeroU64::new(index as u64)
                .ok_or_else(|| "zero emission index".to_string())?;

            let record = model
                .emission_at(n)
                .map_err(|e| format!("{e:?}"))?
                .ok_or_else(|| "missing authorized emission".to_string())?;

            let expected_tick = cycle
                .checked_mul(n.get())
                .ok_or_else(|| "tick overflow".to_string())?;

            if record.tick != expected_tick {
                return Err("emission tick mismatch".into());
            }

            let pair = self.field
                .sample_landing(&record, self.seed)
                .ok_or_else(|| "missing authorized landing color".to_string())?
                .to_bytes();

            result.push(pair);
        }

        Ok(result)
    }
}
