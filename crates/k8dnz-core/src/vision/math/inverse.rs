use std::num::NonZeroU64;

use super::{sampled_hue_period, solve_alignment, ClosedForm, FIELD_PERIOD_TICKS};

use crate::fixed::turn32::Turn32;
use crate::vision::{VisionError, VisionRecipe};

const Q: u64 = 1u64 << 32;
const QUARTER: u32 = 1u32 << 30;

pub const UPPER_PAIR_ALPHABET: u16 = 1530;

/// All matching one-based emission indices in one hue period.
///
/// Further matches are obtained by adding integer multiples
/// of period, subject to the supported u64 clock.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EmissionMatches {
    pub cycle_ticks: u64,
    pub period: u64,
    pub indices: Vec<u64>,
}

/// A contiguous modular interval of valid seeds.
///
/// The interval may wrap across the u32 boundary.
/// It includes start and contains exactly len seeds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SeedInterval {
    pub start: u32,
    pub len: u32,
}

impl SeedInterval {
    pub fn contains(&self, seed: u32) -> bool {
        seed.wrapping_sub(self.start) < self.len
    }
}

/// Convert a canonical hue rank into an ordered RGB pair.
pub fn pair_for_rank(rank: u16) -> Option<[u8; 6]> {
    if rank >= UPPER_PAIR_ALPHABET {
        return None;
    }

    let sector = rank / 255;
    let up = (rank % 255) as u8;
    let down = 255 - up;

    let [r, g, b] = match sector {
        0 => [255, up, 0],
        1 => [down, 255, 0],
        2 => [0, 255, up],
        3 => [0, down, 255],
        4 => [up, 0, 255],
        5 => [255, 0, down],
        _ => unreachable!(),
    };

    Some([r, g, b, 255 - r, 255 - g, 255 - b])
}

/// Recover the unique canonical rank of a valid upper-rim pair.
///
/// Invalid or noncomplementary pairs are rejected.
pub fn rank_for_pair(pair: [u8; 6]) -> Option<u16> {
    let [r, g, b, _, _, _] = pair;

    let candidates = [g, 255 - r, b, 255 - g, r, 255 - b];

    for (sector, up) in candidates.into_iter().enumerate() {
        if up == 255 {
            continue;
        }

        let rank = sector as u16 * 255 + u16::from(up);

        if pair_for_rank(rank) == Some(pair) {
            return Some(rank);
        }
    }

    None
}

// Ceiling division for the bounded products used below.
fn ceil_div(n: u64, d: u64) -> u64 {
    (n + d - 1) / d
}

// Half-open raw hue interval [lo, hi).
// hi may equal Q.
fn hue_bounds(rank: u16) -> (u64, u64) {
    let k = u64::from(rank);
    let alphabet = u64::from(UPPER_PAIR_ALPHABET);

    (ceil_div(k * Q, alphabet), ceil_div((k + 1) * Q, alphabet))
}

// Temporal contribution to the fixed-v1 hue.
fn time_shift(tick: u64) -> u32 {
    ((tick % FIELD_PERIOD_TICKS) * 5 * (Q / FIELD_PERIOD_TICKS)) as u32
}

/// Find every matching emission in one complete hue period.
///
/// Ok(None) means the recipe cannot emit.
/// An empty indices vector means the target is unreachable
/// for this particular recipe and seed.
///
/// No full-period scan or orbital simulation is performed.
pub fn inverse_emissions(
    recipe: VisionRecipe,
    seed: u32,
    target: [u8; 6],
) -> Result<Option<EmissionMatches>, VisionError> {
    let model = ClosedForm::new(recipe, seed)?;

    let Some(cycle_ticks) = model.cycle_ticks() else {
        return Ok(None);
    };

    let duration = NonZeroU64::new(cycle_ticks).expect("successful cycle has positive duration");

    let period = sampled_hue_period(duration);

    let mut result = EmissionMatches {
        cycle_ticks,
        period,
        indices: Vec::new(),
    };

    let Some(rank) = rank_for_pair(target) else {
        return Ok(Some(result));
    };

    let first = model
        .emission_at(NonZeroU64::new(1).unwrap())?
        .expect("successful model produces an emission");

    let base = first.a.0.wrapping_add(QUARTER).wrapping_add(seed);

    let step = time_shift(cycle_ticks);

    // All sampled hues lie on this equally spaced lattice.
    let spacing = Q / period;
    let residue = u64::from(base) % spacing;

    let (lo, hi) = hue_bounds(rank);

    let offset = (residue + spacing - lo % spacing) % spacing;

    let mut hue = lo + offset;

    while hue < hi {
        // Solve:
        //
        // base + step * n = hue (mod Q)
        //
        // Reuse the exact M1 solver, with a stationary
        // second dot already at its target.
        let solution = solve_alignment(
            Turn32(base.wrapping_sub(hue as u32)),
            Turn32::HALF,
            Turn32(step),
            Turn32::ZERO,
        )
        .expect("sampled lattice hue is reachable");

        debug_assert_eq!(solution.period, period);

        result.indices.push(solution.first_tick);

        hue += spacing;
    }

    result.indices.sort_unstable();

    Ok(Some(result))
}

/// Calculate every seed that produces target at a given
/// one-based emission index.
///
/// The result is represented by a modular interval rather
/// than enumerating millions of individual seeds.
///
/// None means the recipe cannot emit or the target pair
/// is not part of the fixed-v1 upper-rim alphabet.
pub fn seed_interval(
    recipe: VisionRecipe,
    index: NonZeroU64,
    target: [u8; 6],
) -> Result<Option<SeedInterval>, VisionError> {
    let model = ClosedForm::new(recipe, 0)?;

    let Some(record) = model.emission_at(index)? else {
        return Ok(None);
    };

    let Some(rank) = rank_for_pair(target) else {
        return Ok(None);
    };

    let base = record
        .a
        .0
        .wrapping_add(QUARTER)
        .wrapping_add(time_shift(record.tick));

    let (lo, hi) = hue_bounds(rank);

    Ok(Some(SeedInterval {
        start: (lo as u32).wrapping_sub(base),
        len: (hi - lo) as u32,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::BTreeMap;

    use crate::vision::emission::sample_pair;

    const TARGET: [u8; 6] = [0x00, 0xA0, 0xFF, 0xFF, 0x5F, 0x00];

    fn index(n: u64) -> NonZeroU64 {
        NonZeroU64::new(n).unwrap()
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

    fn shifted_recipe() -> VisionRecipe {
        let mut recipe = VisionRecipe::fixed_v1();

        recipe.a0 = recipe.a0.wrapping_add(recipe.v_a);

        recipe.c0 = recipe.c0.wrapping_sub(recipe.v_c);

        recipe
    }

    fn recipe_for_period(period: u64, reversed: bool) -> VisionRecipe {
        let duration = FIELD_PERIOD_TICKS + FIELD_PERIOD_TICKS / period;

        let contact = (duration - 2) as u32;

        let mut recipe = VisionRecipe::fixed_v1();

        recipe.v_a = Turn32(1);
        recipe.v_c = Turn32(3);

        recipe.a0 = Turn32(0u32.wrapping_sub(contact));

        recipe.c0 = Turn32(Turn32::HALF.0.wrapping_add(3u32.wrapping_mul(contact)));

        recipe.climb_steps = 2;

        recipe.v_l = if reversed {
            Turn32::HALF
        } else {
            Turn32(QUARTER)
        };

        recipe
    }

    fn sample_hue(hue: u64) -> [u8; 6] {
        let seed = (hue as u32).wrapping_sub(QUARTER);

        sample_pair(Turn32::ZERO, Turn32::HALF, 1, 1, 0, seed)
            .unwrap()
            .to_bytes()
    }

    #[test]
    fn vision_inverse_all_rank_boundaries() {
        let mut previous_end = 0u64;

        for rank in 0..UPPER_PAIR_ALPHABET {
            let pair = pair_for_rank(rank).unwrap();

            assert_eq!(rank_for_pair(pair), Some(rank));

            let (lo, hi) = hue_bounds(rank);

            assert_eq!(lo, previous_end);
            assert!(lo < hi);

            assert_eq!(sample_hue(lo), pair);
            assert_eq!(sample_hue(hi - 1), pair);

            assert_ne!(sample_hue(lo.wrapping_sub(1)), pair);

            assert_ne!(sample_hue(hi), pair);

            previous_end = hi;
        }

        assert_eq!(previous_end, Q);

        println!(
            "inverse alphabet: \
             1530 ranks and all boundaries matched"
        );
    }

    #[test]
    fn vision_inverse_invalid_pairs() {
        assert_eq!(pair_for_rank(UPPER_PAIR_ALPHABET), None);

        assert_eq!(pair_for_rank(u16::MAX), None);

        for pair in [
            [0; 6],
            [255; 6],
            [255, 0, 0, 0, 0, 0],
            [127, 127, 127, 128, 128, 128],
        ] {
            assert_eq!(rank_for_pair(pair), None);
        }
    }

    #[test]
    fn vision_inverse_reference_recipe() {
        let recipe = VisionRecipe::fixed_v1();

        let report = inverse_emissions(recipe, 0, TARGET).unwrap().unwrap();

        assert_eq!(report.cycle_ticks, 256);
        assert_eq!(report.period, 16);
        assert_eq!(report.indices, vec![1]);

        assert_eq!(rank_for_pair(TARGET), Some(860));

        let model = ClosedForm::new(recipe, 0).unwrap();

        assert_eq!(bytes(&model, 1), TARGET);
        assert_eq!(bytes(&model, 17), TARGET);

        println!("reference inverse: {report:?}");
    }

    #[test]
    fn vision_inverse_shifted_recipe() {
        let recipe = shifted_recipe();

        let report = inverse_emissions(recipe, 0, TARGET).unwrap().unwrap();

        assert_eq!(report.cycle_ticks, 255);
        assert_eq!(report.period, 4096);

        assert_eq!(report.indices, vec![1331, 2253, 3840]);

        let model = ClosedForm::new(recipe, 0).unwrap();

        let mut ticks = Vec::new();

        for &n in &report.indices {
            let record = model.emission_at(index(n)).unwrap().unwrap();

            assert_eq!(record.event.pair().unwrap().to_bytes(), TARGET);

            assert_eq!(bytes(&model, n + report.period), TARGET);

            ticks.push(record.tick);
        }

        assert_eq!(ticks, vec![339405, 574515, 979200]);

        println!("shifted inverse: {report:?}");
        println!("matching absolute ticks: {ticks:?}");
    }

    #[test]
    fn vision_inverse_exhaustive_periods() {
        let mut queries = 0u64;
        let mut matched_indices = 0u64;

        for exponent in 0..=12 {
            let period = 1u64 << exponent;

            for seed in [0, 1, 42, Turn32::HALF.0, u32::MAX] {
                for reversed in [false, true] {
                    let recipe = recipe_for_period(period, reversed);

                    let model = ClosedForm::new(recipe, seed).unwrap();

                    // Independent forward enumeration.
                    let mut expected = BTreeMap::<[u8; 6], Vec<u64>>::new();

                    for n in 1..=period {
                        expected.entry(bytes(&model, n)).or_default().push(n);
                    }

                    let mut covered = 0usize;

                    for rank in 0..UPPER_PAIR_ALPHABET {
                        let pair = pair_for_rank(rank).unwrap();

                        let report = inverse_emissions(recipe, seed, pair).unwrap().unwrap();

                        let expected_indices =
                            expected.get(&pair).map(Vec::as_slice).unwrap_or(&[]);

                        assert_eq!(
                            report.indices.as_slice(),
                            expected_indices,
                            "period={period} \
                             seed={seed} \
                             reversed={reversed} \
                             rank={rank}"
                        );

                        assert_eq!(report.period, period);

                        assert!(report.indices.len() <= 3);

                        if !report.indices.is_empty() {
                            covered += 1;
                        }

                        matched_indices += report.indices.len() as u64;

                        queries += 1;
                    }

                    assert_eq!(covered, (period as usize).min(UPPER_PAIR_ALPHABET as usize));
                }
            }
        }

        assert_eq!(queries, 198_900);
        assert_eq!(matched_indices, 81_910);

        println!(
            "inverse exhaustive: {queries} queries; \
             {matched_indices} matching indices"
        );
    }

    #[test]
    fn vision_inverse_seed_boundaries() {
        let mut cases = 0u64;

        for recipe in [VisionRecipe::fixed_v1(), shifted_recipe()] {
            for n in [1, 1_000_000_000] {
                let mut total = 0u64;

                for rank in 0..UPPER_PAIR_ALPHABET {
                    let pair = pair_for_rank(rank).unwrap();

                    let interval = seed_interval(recipe, index(n), pair).unwrap().unwrap();

                    total += u64::from(interval.len);

                    assert!(interval.len > 0);

                    let last = interval.start.wrapping_add(interval.len - 1);

                    let before = interval.start.wrapping_sub(1);

                    let after = interval.start.wrapping_add(interval.len);

                    for seed in [interval.start, last] {
                        assert!(interval.contains(seed));

                        let model = ClosedForm::new(recipe, seed).unwrap();

                        assert_eq!(bytes(&model, n), pair);
                    }

                    for seed in [before, after] {
                        assert!(!interval.contains(seed));

                        let model = ClosedForm::new(recipe, seed).unwrap();

                        assert_ne!(bytes(&model, n), pair);
                    }

                    cases += 1;
                }

                assert_eq!(total, Q);
            }
        }

        assert_eq!(cases, 6120);

        println!(
            "seed inversion: \
             {cases} intervals; \
             all boundary checks matched"
        );
    }

    #[test]
    fn vision_inverse_wrapping_seed_interval() {
        let recipe = VisionRecipe::fixed_v1();

        let interval = seed_interval(recipe, index(1), TARGET).unwrap().unwrap();

        assert_eq!(
            interval,
            SeedInterval {
                start: 4_293_212_816,
                len: 2_807_169,
            }
        );

        assert!(interval.contains(0));
        assert!(interval.contains(u32::MAX));
        assert!(!interval.contains(Turn32::HALF.0));

        println!("reference seed interval: {interval:?}");
    }

    #[test]
    fn vision_inverse_unreachable_and_non_emitting() {
        let recipe = VisionRecipe::fixed_v1();

        let unreachable = inverse_emissions(recipe, 0, [0; 6]).unwrap().unwrap();

        assert!(unreachable.indices.is_empty());

        assert_eq!(seed_interval(recipe, index(1), [0; 6]), Ok(None));

        let mut impossible = recipe;

        impossible.a0 = impossible.a0.wrapping_add(impossible.v_a);

        assert_eq!(inverse_emissions(impossible, 0, TARGET), Ok(None));

        assert_eq!(seed_interval(impossible, index(1), TARGET), Ok(None));

        let mut rim_miss = recipe;

        rim_miss.v_l = Turn32(rim_miss.v_l.0.wrapping_add(1));

        assert_eq!(inverse_emissions(rim_miss, 0, TARGET), Ok(None));

        assert_eq!(seed_interval(rim_miss, index(1), TARGET), Ok(None));
    }

    #[test]
    fn vision_inverse_clock_boundary() {
        let recipe = VisionRecipe::fixed_v1();

        let model = ClosedForm::new(recipe, 0).unwrap();

        let n = u64::MAX / 256;
        let pair = bytes(&model, n);

        let report = inverse_emissions(recipe, 0, pair).unwrap().unwrap();

        let reduced = (n - 1) % report.period + 1;

        assert!(report.indices.contains(&reduced));

        let interval = seed_interval(recipe, index(n), pair).unwrap().unwrap();

        assert!(interval.contains(0));

        assert_eq!(
            seed_interval(recipe, index(n + 1), pair),
            Err(VisionError::ClockOverflow)
        );
    }
}
