//! Canonical sequence indexing for the experimental wave-a-v1 field.
//!
//! Ordering is lexicographic in first-landing coordinate classes,
//! excluding class pairs without a common parity.

use std::num::NonZeroU64;

use super::descriptor::RecipeId;
use super::ClosedForm;

use crate::fixed::turn32::Turn32;
use crate::vision::VisionError;

const L: usize = 1 << 16;
const K: usize = 1530;

const EVEN: u8 = 1;
const ODD: u8 = 2;
const BOTH: u8 = EVEN | ODD;

const KERNEL_ALIAS: u32 = 0x8000_8000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaveSequenceError {
    Model(VisionError),
    ModelMismatch,
}

impl From<VisionError> for WaveSequenceError {
    fn from(error: VisionError) -> Self {
        Self::Model(error)
    }
}

fn interval_mask(lo: usize, hi: usize) -> u8 {
    debug_assert!(lo < hi);

    if hi - lo >= 2 {
        BOTH
    } else if lo % 2 == 0 {
        EVEN
    } else {
        ODD
    }
}

fn partition(cycle_ticks: u64, effective: u64) -> Vec<usize> {
    if effective == 0 {
        return vec![0, L];
    }

    let step = (80 * (cycle_ticks % L as u64)) as usize % L;

    let mut present = vec![false; L];

    for i in 0..effective as usize {
        let shift = step * i % L;

        for k in 0..K {
            let boundary = (k * L + K - 1) / K;

            let translated = (boundary + L - shift) % L;

            present[translated] = true;
        }
    }

    let mut starts: Vec<usize> = present
        .iter()
        .enumerate()
        .filter_map(|(x, &yes)| yes.then_some(x))
        .collect();

    assert_eq!(starts.first().copied(), Some(0));

    starts.push(L);

    starts
}

/// One exact index over the observable prefixes of wave-a-v1.
///
/// The requested length is retained even after the coordinate
/// partition has saturated. The final emission must fit in u64.
///
/// Storage is linear in the number of coordinate classes.
pub struct WaveSequenceIndex {
    recipe_id: RecipeId,
    length: u64,
    effective_length: u64,
    cycle_ticks: u64,
    alpha: usize,
    starts: Vec<usize>,
    masks: Vec<u8>,
    even_columns: Vec<usize>,
    odd_columns: Vec<usize>,
    row_start: Vec<u64>,
}

impl WaveSequenceIndex {
    pub fn new(recipe_id: RecipeId, length: u64) -> Result<Self, WaveSequenceError> {
        let (expected_cycle, saturation) = match recipe_id {
            RecipeId::FixedV1 => (256u64, 8u64),
            RecipeId::ShiftedV1 => (255u64, 66u64),
        };

        let model = ClosedForm::new(recipe_id.recipe(), 0)?;

        let cycle_ticks = model
            .cycle_ticks()
            .ok_or(WaveSequenceError::ModelMismatch)?;

        if cycle_ticks != expected_cycle {
            return Err(WaveSequenceError::ModelMismatch);
        }

        cycle_ticks
            .checked_mul(length)
            .ok_or(VisionError::ClockOverflow)?;

        let first = model
            .emission_at(NonZeroU64::new(1).unwrap())?
            .ok_or(WaveSequenceError::ModelMismatch)?;

        if first.tick != cycle_ticks || first.a != Turn32::ZERO || first.c != Turn32::HALF {
            return Err(WaveSequenceError::ModelMismatch);
        }

        let effective_length = length.min(saturation);

        let alpha = (L / 4 + 80 * (cycle_ticks % 4096) as usize) % L;

        let starts = partition(cycle_ticks, effective_length);

        let masks: Vec<u8> = starts
            .windows(2)
            .map(|w| interval_mask(w[0], w[1]))
            .collect();

        let even_columns: Vec<usize> = masks
            .iter()
            .enumerate()
            .filter_map(|(i, &m)| (m & EVEN != 0).then_some(i))
            .collect();

        let odd_columns: Vec<usize> = masks
            .iter()
            .enumerate()
            .filter_map(|(i, &m)| (m & ODD != 0).then_some(i))
            .collect();

        let mut row_start = Vec::with_capacity(masks.len() + 1);

        row_start.push(0u64);

        for &mask in &masks {
            let allowed = match mask {
                EVEN => even_columns.len(),
                ODD => odd_columns.len(),
                BOTH => masks.len(),
                _ => unreachable!(),
            };

            let next = row_start.last().copied().unwrap() + allowed as u64;

            row_start.push(next);
        }

        let m = masks.len() as u64;

        let e = masks.iter().filter(|&&x| x == EVEN).count() as u64;

        let o = masks.iter().filter(|&&x| x == ODD).count() as u64;

        assert_eq!(row_start.last().copied(), Some(m * m - 2 * e * o));

        Ok(Self {
            recipe_id,
            length,
            effective_length,
            cycle_ticks,
            alpha,
            starts,
            masks,
            even_columns,
            odd_columns,
            row_start,
        })
    }

    pub fn recipe_id(&self) -> RecipeId {
        self.recipe_id
    }

    pub fn length(&self) -> u64 {
        self.length
    }

    pub fn effective_length(&self) -> u64 {
        self.effective_length
    }

    pub fn cycle_ticks(&self) -> u64 {
        self.cycle_ticks
    }

    pub fn class_count(&self) -> usize {
        self.masks.len()
    }

    pub fn sequence_count(&self) -> u64 {
        *self.row_start.last().unwrap()
    }

    pub fn selector_bits(&self) -> u32 {
        u64::BITS - (self.sequence_count() - 1).leading_zeros()
    }

    fn coordinates(&self, seed: u32) -> (usize, usize) {
        let u = (seed >> 16) as usize;

        let v = seed as u16 as usize;

        let x = (self.alpha + u + v) % L;

        let y = (self.alpha + u + L - v + L / 2) % L;

        (x, y)
    }

    fn class_for_coordinate(&self, x: usize) -> usize {
        debug_assert!(x < L);

        self.starts.partition_point(|&lo| lo <= x) - 1
    }

    fn allowed_columns(&self, mask: u8) -> Option<&[usize]> {
        match mask {
            EVEN => Some(&self.even_columns),
            ODD => Some(&self.odd_columns),
            BOTH => None,
            _ => unreachable!(),
        }
    }

    /// Rank an arbitrary raw seed by its observable prefix.
    pub fn rank_for_seed(&self, seed: u32) -> u64 {
        if self.length == 0 {
            return 0;
        }

        let (x, y) = self.coordinates(seed);

        debug_assert_eq!(x % 2, y % 2);

        let a = self.class_for_coordinate(x);

        let c = self.class_for_coordinate(y);

        let mask = self.masks[a];

        debug_assert_ne!(mask & self.masks[c], 0);

        let local = match self.allowed_columns(mask) {
            Some(columns) => columns.binary_search(&c).expect("reachable column"),
            None => c,
        };

        self.row_start[a] + local as u64
    }

    /// Return a deterministic representative of a selector.
    ///
    /// This is not a claim of globally minimal numeric seed.
    pub fn seed_for_rank(&self, selector: u64) -> Option<u32> {
        if selector >= self.sequence_count() {
            return None;
        }

        if self.length == 0 {
            return Some(0);
        }

        let a = self.row_start.partition_point(|&start| start <= selector) - 1;

        let local = (selector - self.row_start[a]) as usize;

        let c = match self.allowed_columns(self.masks[a]) {
            Some(columns) => *columns.get(local)?,
            None => local,
        };

        let common = self.masks[a] & self.masks[c];

        if common == 0 {
            return None;
        }

        let parity = if common & EVEN != 0 { 0 } else { 1 };

        let lo_a = self.starts[a];

        let lo_c = self.starts[c];

        let x = lo_a + usize::from(lo_a % 2 != parity);

        let y = lo_c + usize::from(lo_c % 2 != parity);

        if x >= self.starts[a + 1] || y >= self.starts[c + 1] {
            return None;
        }

        let x = x as i64;
        let y = y as i64;
        let l = L as i64;
        let alpha = self.alpha as i64;

        let u = ((x + y - l / 2) / 2 - alpha).rem_euclid(l) as u32;

        let v = ((x - y + l / 2) / 2).rem_euclid(l) as u32;

        let seed = (u << 16) | v;

        let canonical = seed.min(seed ^ KERNEL_ALIAS);

        debug_assert_eq!(self.coordinates(canonical), (x as usize, y as usize));

        debug_assert_eq!(self.rank_for_seed(canonical), selector);

        Some(canonical)
    }

    pub fn canonical_seed(&self, seed: u32) -> u32 {
        self.seed_for_rank(self.rank_for_seed(seed))
            .expect("calculated selector is valid")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vision_m7e_partition_and_row_boundaries() {
        let fixtures = [
            (RecipeId::FixedV1, 1),
            (RecipeId::FixedV1, 8),
            (RecipeId::ShiftedV1, 7),
            (RecipeId::ShiftedV1, 32),
            (RecipeId::ShiftedV1, 65),
            (RecipeId::ShiftedV1, 66),
        ];

        for (recipe, n) in fixtures {
            let index = WaveSequenceIndex::new(recipe, n).unwrap();

            assert_eq!(index.starts[0], 0);
            assert_eq!(index.starts.last().copied(), Some(L));

            let step = 80 * index.cycle_ticks as usize % L;

            for x in 0..L {
                let class = index.class_for_coordinate(x);

                assert!(index.starts[class] <= x);
                assert!(x < index.starts[class + 1]);

                if x == 0 {
                    continue;
                }

                let changed = (0..index.effective_length as usize).any(|i| {
                    let shift = step * i % L;

                    let before = (x - 1 + shift) % L;

                    let after = (x + shift) % L;

                    K * before / L != K * after / L
                });

                let boundary = index.starts[class] == x;

                assert_eq!(boundary, changed);
            }

            for row in 0..index.class_count() {
                let first = index.row_start[row];

                let last = index.row_start[row + 1] - 1;

                for selector in [first, last] {
                    let seed = index.seed_for_rank(selector).unwrap();

                    assert_eq!(index.rank_for_seed(seed), selector);
                }
            }
        }
    }
}
