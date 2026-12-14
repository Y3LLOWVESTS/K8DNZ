use std::ops::Range;

use super::descriptor::RecipeId;
use super::{
    rank_for_pair, WaveBSequenceIndex, WaveInverseError, WaveObservation, WaveTimingMatches,
};

use crate::vision::wave_b_field::{seed_pulse, temporal_wave, WaveBField, TIME_PERIOD};

const L: u32 = 65536;
const K: u32 = 1530;
const ALIAS: u32 = 0x80008000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WaveBSeedBranch {
    bit: u32,
    a: Vec<Range<u32>>,
    c: Vec<Range<u32>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WaveBSeedSet {
    recipe_id: RecipeId,
    field: WaveBField,
    cycle_ticks: u64,
    branches: [WaveBSeedBranch; 2],
}

fn mod_l(x: i64) -> u32 {
    x.rem_euclid(i64::from(L)) as u32
}

fn offsets(field: WaveBField, tick: u64, bit: u32) -> (u32, u32) {
    let r = (tick % TIME_PERIOD) as i64;

    let common = i64::from(L / 4) + 80 * r;

    let differential = field.beta() * temporal_wave(tick);

    let pulse = if field.uses_seed_pulse() {
        i64::from(bit) * seed_pulse(tick)
    } else {
        0
    };

    (
        mod_l(common + differential + pulse),
        mod_l(common + i64::from(L / 2) - differential + pulse),
    )
}

fn coordinates(seed: u32) -> (u32, u32) {
    let u = i64::from(seed >> 16);
    let v = i64::from(seed & 0xffff);

    (mod_l(u + v), mod_l(u - v))
}

fn seed_from_coordinates(x: u32, y: u32, bit: u32) -> u32 {
    assert_eq!(x % 2, y % 2);

    let x = i64::from(x);
    let y = i64::from(y);

    let u = mod_l((x + y) / 2);
    let v = mod_l((x - y) / 2);

    let seed = (u << 16) | v;

    if seed >> 31 == bit {
        seed
    } else {
        seed ^ ALIAS
    }
}

fn rgb_rank(rgb: [u8; 3]) -> Option<u16> {
    let [r, g, b] = rgb;

    rank_for_pair([r, g, b, 255 - r, 255 - g, 255 - b])
}

fn bounds(rank: u16) -> Range<u32> {
    let k = u32::from(rank);

    let lo = (k * L + K - 1) / K;
    let hi = ((k + 1) * L + K - 1) / K;

    lo..hi
}

fn pair_bounds(pair: [u8; 6]) -> Result<(Range<u32>, Range<u32>), WaveInverseError> {
    let a = [pair[0], pair[1], pair[2]];
    let c = [pair[3], pair[4], pair[5]];

    let ar = rgb_rank(a).ok_or(WaveInverseError::InvalidColor(a))?;

    let cr = rgb_rank(c).ok_or(WaveInverseError::InvalidColor(c))?;

    Ok((bounds(ar), bounds(cr)))
}

fn translate(range: &Range<u32>, shift: u32) -> Vec<Range<u32>> {
    let start = (range.start + L - shift) % L;
    let length = range.end - range.start;

    let end = start + length;

    if end <= L {
        vec![start..end]
    } else {
        vec![0..end - L, start..L]
    }
}

fn intersect(a: &[Range<u32>], b: &[Range<u32>]) -> Vec<Range<u32>> {
    let mut result = Vec::new();

    for x in a {
        for y in b {
            let lo = x.start.max(y.start);
            let hi = x.end.min(y.end);

            if lo < hi {
                result.push(lo..hi);
            }
        }
    }

    result
}

fn parity_counts(ranges: &[Range<u32>]) -> [u64; 2] {
    let mut counts = [0u64; 2];

    for range in ranges {
        let lo = u64::from(range.start);
        let hi = u64::from(range.end);

        let even = (hi + 1) / 2 - (lo + 1) / 2;

        let odd = hi - lo - even;

        counts[0] += even;
        counts[1] += odd;
    }

    counts
}

fn first_with_parity(ranges: &[Range<u32>], parity: u32) -> Option<u32> {
    for range in ranges {
        let x = range.start + ((range.start % 2) ^ parity);

        if x < range.end {
            return Some(x);
        }
    }

    None
}

impl WaveBSeedBranch {
    fn new(bit: u32) -> Self {
        Self {
            bit,
            a: vec![0..L],
            c: vec![0..L],
        }
    }

    pub fn bit(&self) -> u32 {
        self.bit
    }

    pub fn a_ranges(&self) -> &[Range<u32>] {
        &self.a
    }

    pub fn c_ranges(&self) -> &[Range<u32>] {
        &self.c
    }

    pub fn a_parity_counts(&self) -> [u64; 2] {
        parity_counts(&self.a)
    }

    pub fn c_parity_counts(&self) -> [u64; 2] {
        parity_counts(&self.c)
    }

    pub fn seed_count(&self) -> u64 {
        let [ae, ao] = self.a_parity_counts();
        let [ce, co] = self.c_parity_counts();

        ae * ce + ao * co
    }

    pub fn contains(&self, seed: u32) -> bool {
        if seed >> 31 != self.bit {
            return false;
        }

        let (x, y) = coordinates(seed);

        self.a.iter().any(|r| r.contains(&x)) && self.c.iter().any(|r| r.contains(&y))
    }

    pub fn representative_seed(&self) -> Option<u32> {
        for parity in [0, 1] {
            let a = first_with_parity(&self.a, parity);
            let c = first_with_parity(&self.c, parity);

            if let (Some(x), Some(y)) = (a, c) {
                return Some(seed_from_coordinates(x, y, self.bit));
            }
        }

        None
    }
}

impl WaveBSeedSet {
    pub fn recipe_id(&self) -> RecipeId {
        self.recipe_id
    }

    pub fn field(&self) -> WaveBField {
        self.field
    }

    pub fn cycle_ticks(&self) -> u64 {
        self.cycle_ticks
    }

    pub fn branches(&self) -> &[WaveBSeedBranch; 2] {
        &self.branches
    }

    pub fn seed_count(&self) -> u64 {
        self.branches.iter().map(WaveBSeedBranch::seed_count).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.seed_count() == 0
    }

    pub fn contains(&self, seed: u32) -> bool {
        self.branches[(seed >> 31) as usize].contains(seed)
    }

    pub fn representative_seed(&self) -> Option<u32> {
        self.branches
            .iter()
            .find_map(WaveBSeedBranch::representative_seed)
    }
}

pub fn wave_b_seed_constraints(
    recipe_id: RecipeId,
    field: WaveBField,
    observations: &[WaveObservation],
) -> Result<WaveBSeedSet, WaveInverseError> {
    let index = WaveBSequenceIndex::new(recipe_id, field, 0).map_err(WaveInverseError::Index)?;

    let cycle_ticks = index.cycle_ticks();

    let mut branches = [WaveBSeedBranch::new(0), WaveBSeedBranch::new(1)];

    for observation in observations {
        let tick = cycle_ticks
            .checked_mul(observation.emission.get())
            .ok_or(WaveInverseError::ClockOverflow)?;

        let (a, c) = pair_bounds(observation.pair)?;

        for branch in &mut branches {
            let (da, dc) = offsets(field, tick, branch.bit);

            let aa = translate(&a, da);
            let cc = translate(&c, dc);

            branch.a = intersect(&branch.a, &aa);
            branch.c = intersect(&branch.c, &cc);
        }
    }

    Ok(WaveBSeedSet {
        recipe_id,
        field,
        cycle_ticks,
        branches,
    })
}

pub fn inverse_wave_b_emissions(
    recipe_id: RecipeId,
    field: WaveBField,
    seed: u32,
    target: [u8; 6],
) -> Result<WaveTimingMatches, WaveInverseError> {
    let index = WaveBSequenceIndex::new(recipe_id, field, 0).map_err(WaveInverseError::Index)?;

    let cycle_ticks = index.cycle_ticks();

    let period = TIME_PERIOD
        >> cycle_ticks
            .trailing_zeros()
            .min(TIME_PERIOD.trailing_zeros());

    let (a, c) = pair_bounds(target)?;

    let (x, y) = coordinates(seed);

    let bit = seed >> 31;

    let mut indices = Vec::new();

    for n in 1..=period {
        let tick = cycle_ticks * n;

        let (da, dc) = offsets(field, tick, bit);

        let xx = (x + da) % L;
        let yy = (y + dc) % L;

        if a.contains(&xx) && c.contains(&yy) {
            indices.push(n);
        }
    }

    Ok(WaveTimingMatches {
        cycle_ticks,
        period,
        indices,
    })
}
