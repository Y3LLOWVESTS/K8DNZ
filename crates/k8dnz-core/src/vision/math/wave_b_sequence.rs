use std::num::NonZeroU64;

use super::descriptor::RecipeId;
use super::{ClosedForm, WaveSequenceError};

use crate::fixed::turn32::Turn32;
use crate::vision::wave_b_field::{temporal_wave, WaveBField};
use crate::vision::VisionError;

const L: usize = 65536;
const K: usize = 1530;

const EVEN: u8 = 1;
const ODD: u8 = 2;
const BOTH: u8 = EVEN | ODD;

const ALIAS: u32 = 0x80008000;

const BASE_CAPACITY: u64 = 1u64 << 31;
const SPLIT_EMISSION: u64 = 129;

#[derive(Clone, Debug)]
struct Partition {
    starts: Vec<usize>,
    masks: Vec<u8>,
}

impl Partition {
    fn new(cycle: u64, beta: i64, length: u64, side: i64) -> Self {
        if length == 0 {
            return Self {
                starts: vec![0, L],
                masks: vec![BOTH],
            };
        }

        let mut present = vec![false; L];

        let first = offset(cycle, beta, side);

        for n in 1..=length {
            let current = offset(cycle * n, beta, side);

            let shift = (current + L - first) % L;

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

        let masks = starts
            .windows(2)
            .map(|w| {
                if w[1] - w[0] >= 2 {
                    BOTH
                } else if w[0] % 2 == 0 {
                    EVEN
                } else {
                    ODD
                }
            })
            .collect();

        Self { starts, masks }
    }

    fn len(&self) -> usize {
        self.masks.len()
    }

    fn class(&self, coordinate: usize) -> usize {
        self.starts.partition_point(|&x| x <= coordinate) - 1
    }

    fn representative(&self, class: usize, parity: usize) -> usize {
        let lo = self.starts[class];

        let x = lo + ((lo % 2) ^ parity);

        assert!(x < self.starts[class + 1]);

        x
    }
}

fn offset(tick: u64, beta: i64, side: i64) -> usize {
    let r = (tick % L as u64) as i64;

    (80 * r + side * beta * temporal_wave(tick)).rem_euclid(L as i64) as usize
}

fn seed_coordinates(seed: u32, cycle: u64, beta: i64) -> (usize, usize) {
    let u = i64::from(seed >> 16);
    let v = i64::from(seed & 0xffff);

    let alpha = L as i64 / 4 + 80 * (cycle % L as u64) as i64;

    let d = v + beta * temporal_wave(cycle);

    let x = (alpha + u + d).rem_euclid(L as i64);

    let y = (alpha + u - d + L as i64 / 2).rem_euclid(L as i64);

    (x as usize, y as usize)
}

fn seed_from_coordinates(x: usize, y: usize, cycle: u64, beta: i64) -> u32 {
    assert_eq!(x % 2, y % 2);

    let l = L as i64;
    let x = x as i64;
    let y = y as i64;

    let alpha = l / 4 + 80 * (cycle % L as u64) as i64;

    let u = ((x + y - l / 2) / 2 - alpha).rem_euclid(l);

    let v = ((x - y + l / 2) / 2 - beta * temporal_wave(cycle)).rem_euclid(l);

    let seed = ((u as u32) << 16) | v as u32;

    if seed >> 31 == 0 {
        seed
    } else {
        seed ^ ALIAS
    }
}

pub struct WaveBSequenceIndex {
    recipe_id: RecipeId,
    field: WaveBField,
    length: u64,
    effective_length: u64,
    base_length: u64,
    cycle_ticks: u64,
    split: bool,
    a: Partition,
    c: Partition,
    even_columns: Vec<usize>,
    odd_columns: Vec<usize>,
    row_start: Vec<u64>,
}

impl WaveBSequenceIndex {
    pub fn new(
        recipe_id: RecipeId,
        field: WaveBField,
        length: u64,
    ) -> Result<Self, WaveSequenceError> {
        let expected_cycle = match recipe_id {
            RecipeId::FixedV1 => 256,
            RecipeId::ShiftedV1 => 255,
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

        let saturation = match (cycle_ticks, field.beta()) {
            (256, 2) => 64,
            (256, 7) => 77,
            (255, 2) => 57,
            (255, 7) => 53,
            _ => {
                return Err(WaveSequenceError::ModelMismatch);
            }
        };

        let base_length = length.min(saturation);

        let split = field.uses_seed_pulse() && length >= SPLIT_EMISSION;

        let effective_length = if field.uses_seed_pulse() {
            length.min(SPLIT_EMISSION)
        } else {
            base_length
        };

        let a = Partition::new(cycle_ticks, field.beta(), base_length, 1);

        let c = Partition::new(cycle_ticks, field.beta(), base_length, -1);

        let even_columns: Vec<usize> = c
            .masks
            .iter()
            .enumerate()
            .filter_map(|(i, &mask)| (mask & EVEN != 0).then_some(i))
            .collect();

        let odd_columns: Vec<usize> = c
            .masks
            .iter()
            .enumerate()
            .filter_map(|(i, &mask)| (mask & ODD != 0).then_some(i))
            .collect();

        let mut row_start = Vec::with_capacity(a.len() + 1);

        row_start.push(0u64);

        for &mask in &a.masks {
            let columns = match mask {
                EVEN => even_columns.len(),
                ODD => odd_columns.len(),
                BOTH => c.len(),
                _ => unreachable!(),
            };

            row_start.push(row_start.last().copied().unwrap() + columns as u64);
        }

        let base_count = row_start.last().copied().unwrap();

        if base_length == saturation && base_count != BASE_CAPACITY {
            return Err(WaveSequenceError::ModelMismatch);
        }

        Ok(Self {
            recipe_id,
            field,
            length,
            effective_length,
            base_length,
            cycle_ticks,
            split,
            a,
            c,
            even_columns,
            odd_columns,
            row_start,
        })
    }

    pub fn recipe_id(&self) -> RecipeId {
        self.recipe_id
    }

    pub fn field(&self) -> WaveBField {
        self.field
    }

    pub fn length(&self) -> u64 {
        self.length
    }

    pub fn effective_length(&self) -> u64 {
        self.effective_length
    }

    pub fn base_length(&self) -> u64 {
        self.base_length
    }

    pub fn cycle_ticks(&self) -> u64 {
        self.cycle_ticks
    }

    pub fn class_counts(&self) -> (usize, usize) {
        (self.a.len(), self.c.len())
    }

    pub fn seed_bit_observable(&self) -> bool {
        self.split
    }

    pub fn sequence_count(&self) -> u64 {
        let base = self.row_start.last().copied().unwrap();

        if self.split {
            base * 2
        } else {
            base
        }
    }

    pub fn selector_bits(&self) -> u32 {
        u64::BITS - (self.sequence_count() - 1).leading_zeros()
    }

    pub fn rank_for_seed(&self, seed: u32) -> u64 {
        if self.length == 0 {
            return 0;
        }

        let (x, y) = seed_coordinates(seed, self.cycle_ticks, self.field.beta());

        let row = self.a.class(x);
        let col = self.c.class(y);

        let column_rank = match self.a.masks[row] {
            BOTH => col,

            EVEN => self.even_columns.binary_search(&col).unwrap(),

            ODD => self.odd_columns.binary_search(&col).unwrap(),

            _ => unreachable!(),
        };

        let base = self.row_start[row] + column_rank as u64;

        if self.split {
            base * 2 + u64::from(seed >> 31)
        } else {
            base
        }
    }

    pub fn seed_for_rank(&self, selector: u64) -> Option<u32> {
        if selector >= self.sequence_count() {
            return None;
        }

        if self.length == 0 {
            return Some(0);
        }

        let (base, bit) = if self.split {
            (selector / 2, selector % 2)
        } else {
            (selector, 0)
        };

        let row = self.row_start.partition_point(|&x| x <= base) - 1;

        let within = (base - self.row_start[row]) as usize;

        let col = match self.a.masks[row] {
            BOTH => within,
            EVEN => self.even_columns[within],
            ODD => self.odd_columns[within],
            _ => unreachable!(),
        };

        let common = self.a.masks[row] & self.c.masks[col];

        assert_ne!(common, 0);

        let parity = if common & EVEN != 0 { 0 } else { 1 };

        let x = self.a.representative(row, parity);
        let y = self.c.representative(col, parity);

        let seed = seed_from_coordinates(x, y, self.cycle_ticks, self.field.beta());

        Some(if bit == 1 { seed ^ ALIAS } else { seed })
    }

    pub fn canonical_seed(&self, seed: u32) -> u32 {
        self.seed_for_rank(self.rank_for_seed(seed)).unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vision_m7g6b_all_row_boundaries() {
        let mut checked = 0u64;

        for recipe in [RecipeId::FixedV1, RecipeId::ShiftedV1] {
            for field in WaveBField::ALL {
                for n in [1, 129] {
                    let index = WaveBSequenceIndex::new(recipe, field, n).unwrap();

                    let factor = if index.split { 2 } else { 1 };

                    for row in 0..index.a.len() {
                        let lo = index.row_start[row] * factor;

                        let hi = index.row_start[row + 1] * factor - 1;

                        for rank in [lo, hi] {
                            let seed = index.seed_for_rank(rank).unwrap();

                            assert_eq!(index.rank_for_seed(seed), rank);

                            checked += 1;
                        }
                    }
                }
            }
        }

        println!("M7G6B_ROW_BOUNDARY_PROBES={checked}");
    }
}
