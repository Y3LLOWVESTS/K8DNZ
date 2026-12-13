use std::num::NonZeroU64;
use std::ops::Range;

use super::descriptor::RecipeId;
use super::{rank_for_pair, WaveSequenceError, WaveSequenceIndex};

const L: u32 = 1 << 16;
const K: u32 = 1530;
const ALIAS: u32 = 0x8000_8000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaveInverseError {
    Index(WaveSequenceError),
    ClockOverflow,
    InvalidColor([u8; 3]),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WaveObservation {
    pub emission: NonZeroU64,
    pub pair: [u8; 6],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WaveSeedSet {
    recipe_id: RecipeId,
    alpha: u32,
    a: Vec<Range<u32>>,
    c: Vec<Range<u32>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WaveTimingMatches {
    pub cycle_ticks: u64,
    pub period: u64,
    pub indices: Vec<u64>,
}

fn model_cycle(recipe: RecipeId) -> Result<u64, WaveInverseError> {
    let index = WaveSequenceIndex::new(recipe, 0).map_err(WaveInverseError::Index)?;

    Ok(index.cycle_ticks())
}

fn alpha_for_cycle(cycle: u64) -> u32 {
    (L / 4 + 80 * (cycle % 4096) as u32) % L
}

fn step_for_cycle(cycle: u64) -> u32 {
    (80 * (cycle % 4096) as u32) % L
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

fn coordinates(alpha: u32, seed: u32) -> (u32, u32) {
    let u = seed >> 16;

    let v = seed & 0xffff;

    let x = (alpha + u + v) % L;

    let y = (alpha + u + L - v + L / 2) % L;

    (x, y)
}

fn seed_from_coordinates(alpha: u32, x: u32, y: u32) -> Option<u32> {
    if x >= L || y >= L || x % 2 != y % 2 {
        return None;
    }

    let x = i64::from(x);
    let y = i64::from(y);
    let l = i64::from(L);

    let u = ((x + y - l / 2) / 2 - i64::from(alpha)).rem_euclid(l) as u32;

    let v = ((x - y + l / 2) / 2).rem_euclid(l) as u32;

    let seed = (u << 16) | v;

    let canonical = seed.min(seed ^ ALIAS);

    debug_assert_eq!(coordinates(alpha, canonical), (x as u32, y as u32));

    Some(canonical)
}

fn translated(interval: Range<u32>, shift: u32) -> Vec<Range<u32>> {
    let width = interval.end - interval.start;

    let start = (interval.start + L - shift) % L;

    let end = start + width;

    if end <= L {
        vec![start..end]
    } else {
        vec![0..end - L, start..L]
    }
}

fn intersect(left: &[Range<u32>], right: &[Range<u32>]) -> Vec<Range<u32>> {
    let mut result = Vec::new();

    for a in left {
        for b in right {
            let lo = a.start.max(b.start);

            let hi = a.end.min(b.end);

            if lo < hi {
                result.push(lo..hi);
            }
        }
    }

    result
}

fn parity_counts(intervals: &[Range<u32>]) -> [u64; 2] {
    let mut counts = [0u64; 2];

    for interval in intervals {
        let width = u64::from(interval.end - interval.start);

        let even = u64::from((interval.end + 1) / 2 - (interval.start + 1) / 2);

        counts[0] += even;

        counts[1] += width - even;
    }

    counts
}

fn first_with_parity(intervals: &[Range<u32>], parity: u32) -> Option<u32> {
    for interval in intervals {
        let x = interval.start + u32::from(interval.start % 2 != parity);

        if x < interval.end {
            return Some(x);
        }
    }

    None
}

impl WaveSeedSet {
    pub fn recipe_id(&self) -> RecipeId {
        self.recipe_id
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

    pub fn coordinate_pair_count(&self) -> u64 {
        let a = self.a_parity_counts();

        let c = self.c_parity_counts();

        a[0] * c[0] + a[1] * c[1]
    }

    pub fn seed_count(&self) -> u64 {
        2 * self.coordinate_pair_count()
    }

    pub fn is_empty(&self) -> bool {
        self.seed_count() == 0
    }

    pub fn contains(&self, seed: u32) -> bool {
        let (x, y) = coordinates(self.alpha, seed);

        self.a.iter().any(|r| r.contains(&x)) && self.c.iter().any(|r| r.contains(&y))
    }

    pub fn representative_seed(&self) -> Option<u32> {
        if self.seed_count() == (1u64 << 32) {
            return Some(0);
        }

        for parity in [0, 1] {
            if let (Some(x), Some(y)) = (
                first_with_parity(&self.a, parity),
                first_with_parity(&self.c, parity),
            ) {
                let seed = seed_from_coordinates(self.alpha, x, y)?;

                debug_assert!(self.contains(seed));

                return Some(seed);
            }
        }

        None
    }
}

pub fn wave_seed_constraints(
    recipe: RecipeId,
    observations: &[WaveObservation],
) -> Result<WaveSeedSet, WaveInverseError> {
    let cycle = model_cycle(recipe)?;

    let alpha = alpha_for_cycle(cycle);

    let step = step_for_cycle(cycle);

    for observation in observations {
        cycle
            .checked_mul(observation.emission.get())
            .ok_or(WaveInverseError::ClockOverflow)?;
    }

    let mut a = vec![0..L];

    let mut c = vec![0..L];

    for observation in observations {
        let (ab, cb) = pair_bounds(observation.pair)?;

        let offset = ((observation.emission.get() - 1) % u64::from(L)) as u32;

        let shift = (u64::from(step) * u64::from(offset) % u64::from(L)) as u32;

        a = intersect(&a, &translated(ab, shift));

        c = intersect(&c, &translated(cb, shift));
    }

    Ok(WaveSeedSet {
        recipe_id: recipe,
        alpha,
        a,
        c,
    })
}

fn inverse_odd(odd: u32) -> u32 {
    debug_assert_eq!(odd % 2, 1);

    let mut inverse = 1u32;

    for _ in 0..5 {
        inverse = inverse.wrapping_mul(2u32.wrapping_sub(odd.wrapping_mul(inverse)));
    }

    debug_assert_eq!(odd.wrapping_mul(inverse), 1);

    inverse
}

pub fn inverse_wave_emissions(
    recipe: RecipeId,
    seed: u32,
    target: [u8; 6],
) -> Result<WaveTimingMatches, WaveInverseError> {
    let cycle = model_cycle(recipe)?;

    let alpha = alpha_for_cycle(cycle);

    let step = step_for_cycle(cycle);

    let gcd = 1u32 << step.trailing_zeros();

    let period = L / gcd;

    let inverse = inverse_odd(step / gcd) % period;

    let (ab, cb) = pair_bounds(target)?;

    let (x0, y0) = coordinates(alpha, seed);

    let mut indices = Vec::new();

    for x in ab {
        let delta = (x + L - x0) % L;

        if delta % gcd != 0 {
            continue;
        }

        let offset = ((u64::from(delta / gcd) * u64::from(inverse)) % u64::from(period)) as u32;

        let y = ((u64::from(y0) + u64::from(offset) * u64::from(step)) % u64::from(L)) as u32;

        if cb.contains(&y) {
            indices.push(u64::from(offset) + 1);
        }
    }

    indices.sort_unstable();

    Ok(WaveTimingMatches {
        cycle_ticks: cycle,
        period: u64::from(period),
        indices,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vision_m7f_interval_primitives() {
        assert_eq!(translated(10..20, 15), vec![0..5, L - 5..L]);

        assert_eq!(
            intersect(&[0..5, L - 5..L], &[2..8, L - 3..L]),
            vec![2..5, L - 3..L]
        );

        assert_eq!(parity_counts(&[0..L]), [32768, 32768]);

        assert_eq!(parity_counts(&[1..2]), [0, 1]);

        assert_eq!(parity_counts(&[2..3]), [1, 0]);

        assert_eq!(parity_counts(&[0..43]), [22, 21]);

        assert_eq!(first_with_parity(&[1..2], 0), None);

        assert_eq!(seed_from_coordinates(0, 1, 2), None);

        let impossible = WaveSeedSet {
            recipe_id: RecipeId::FixedV1,
            alpha: 0,
            a: vec![0..1],
            c: vec![1..2],
        };

        assert!(impossible.is_empty());
        assert_eq!(impossible.seed_count(), 0);
        assert_eq!(impossible.representative_seed(), None);
    }
}
