use std::collections::BTreeMap;
use std::num::NonZeroU64;

use super::ClosedForm;

use crate::vision::VisionError;

/// Temporal period of the fixed-v1 color field.
pub const FIELD_PERIOD_TICKS: u64 = 4096;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeriodReport {
    pub cycle_ticks: u64,
    pub hue_period: u64,
    pub rgb_period: u64,
    pub recurrence_ticks: u64,
    pub distinct_pairs: usize,
    pub repeated_samples: usize,
    pub multiplicity_histogram: BTreeMap<usize, usize>,
    pub half_period_swaps: Option<bool>,
}

/// Exact sampled hue period, measured in emissions.
///
/// P = 4096 / gcd(4096, cycle_ticks).
///
/// Since 4096 is a power of two, the greatest common
/// divisor can be calculated using trailing zero bits.
pub fn sampled_hue_period(cycle_ticks: NonZeroU64) -> u64 {
    let shift = cycle_ticks
        .get()
        .trailing_zeros()
        .min(FIELD_PERIOD_TICKS.trailing_zeros());

    FIELD_PERIOD_TICKS >> shift
}

fn swap_pair(pair: [u8; 6]) -> [u8; 6] {
    let [ar, ag, ab, cr, cg, cb] = pair;

    [cr, cg, cb, ar, ag, ab]
}

/// Find the smallest RGB sequence period.
///
/// The supplied sequence spans one complete hue period,
/// which is always a positive power of two.
///
/// Quantization may introduce collisions without
/// necessarily shortening the complete sequence period.
fn smallest_rgb_period(samples: &[[u8; 6]]) -> usize {
    debug_assert!(samples.len().is_power_of_two());

    let mut period = samples.len();

    while period > 1 {
        let candidate = period / 2;

        let repeats = samples
            .iter()
            .enumerate()
            .all(|(i, pair)| *pair == samples[i % candidate]);

        if !repeats {
            break;
        }

        period = candidate;
    }

    period
}

/// Analyze one complete sampled hue period.
///
/// None means the model cannot produce an emission.
///
/// The analysis is bounded to 4096 direct emission queries.
/// No orbital simulation or unbounded search is performed.
///
/// The histogram maps occurrence count to number of
/// distinct ordered pairs having that occurrence count.
pub fn analyze_period(model: &ClosedForm) -> Result<Option<PeriodReport>, VisionError> {
    let Some(cycle_ticks) = model.cycle_ticks() else {
        return Ok(None);
    };

    let duration = NonZeroU64::new(cycle_ticks).expect("successful cycle has positive duration");

    let hue_period = sampled_hue_period(duration);

    let recurrence_ticks = cycle_ticks
        .checked_mul(hue_period)
        .ok_or(VisionError::ClockOverflow)?;

    let mut samples = Vec::with_capacity(hue_period as usize);

    let mut counts = BTreeMap::<[u8; 6], usize>::new();

    for i in 1..=hue_period {
        let index = NonZeroU64::new(i).expect("positive emission index");

        let record = model
            .emission_at(index)?
            .expect("successful cycle produces an emission");

        let pair = record
            .event
            .pair()
            .expect("indexed emission contains a pair")
            .to_bytes();

        samples.push(pair);

        *counts.entry(pair).or_insert(0) += 1;
    }

    let rgb_period = smallest_rgb_period(&samples) as u64;

    let distinct_pairs = counts.len();

    let repeated_samples = samples.len() - distinct_pairs;

    let mut multiplicity_histogram = BTreeMap::<usize, usize>::new();

    for &count in counts.values() {
        *multiplicity_histogram.entry(count).or_insert(0) += 1;
    }

    let half_period_swaps = if samples.len() == 1 {
        None
    } else {
        let half = samples.len() / 2;

        Some(
            samples[..half]
                .iter()
                .zip(&samples[half..])
                .all(|(&a, &b)| swap_pair(a) == b),
        )
    };

    Ok(Some(PeriodReport {
        cycle_ticks,
        hue_period,
        rgb_period,
        recurrence_ticks,
        distinct_pairs,
        repeated_samples,
        multiplicity_histogram,
        half_period_swaps,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::fixed::turn32::Turn32;
    use crate::vision::VisionRecipe;

    const U: u32 = 1 << 24;
    const ALPHABET: usize = 1530;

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

    // Construct a valid diagnostic recipe with a known
    // cycle duration, positive contact and valid landing.
    fn recipe_for_duration(duration: u64) -> VisionRecipe {
        assert!(duration >= 2);

        let contact = u32::try_from(duration - 1).unwrap();

        let mut recipe = VisionRecipe::fixed_v1();

        recipe.v_a = Turn32(1);
        recipe.v_c = Turn32(3);

        recipe.a0 = Turn32(0u32.wrapping_sub(contact));

        recipe.c0 = Turn32(Turn32::HALF.0.wrapping_add(3u32.wrapping_mul(contact)));

        recipe.climb_steps = 1;
        recipe.v_l = Turn32::HALF;

        recipe
    }

    #[test]
    fn vision_period_reference_recipe() {
        let model = ClosedForm::new(VisionRecipe::fixed_v1(), 0).unwrap();

        let report = analyze_period(&model).unwrap().unwrap();

        assert_eq!(report.cycle_ticks, 256);
        assert_eq!(report.hue_period, 16);
        assert_eq!(report.rgb_period, 16);
        assert_eq!(report.recurrence_ticks, 4096);
        assert_eq!(report.distinct_pairs, 16);
        assert_eq!(report.repeated_samples, 0);

        assert_eq!(report.multiplicity_histogram, BTreeMap::from([(1, 16)]));

        assert_eq!(report.half_period_swaps, Some(true));

        println!("reference period: {report:?}");
    }

    #[test]
    fn vision_period_shifted_recipe_full_alphabet() {
        let model = ClosedForm::new(shifted_recipe(), 0).unwrap();

        let report = analyze_period(&model).unwrap().unwrap();

        assert_eq!(report.cycle_ticks, 255);
        assert_eq!(report.hue_period, 4096);
        assert_eq!(report.rgb_period, 4096);
        assert_eq!(report.recurrence_ticks, 1_044_480);
        assert_eq!(report.distinct_pairs, ALPHABET);
        assert_eq!(report.repeated_samples, 2566);

        assert_eq!(
            report.multiplicity_histogram,
            BTreeMap::from([(2, 494), (3, 1036),])
        );

        assert_eq!(report.half_period_swaps, Some(true));

        println!("shifted period: {report:?}");
    }

    #[test]
    fn vision_period_all_power_of_two_periods() {
        let mut cases = 0u64;

        for exponent in 0..=12 {
            let expected = 1u64 << exponent;

            let duration = FIELD_PERIOD_TICKS + FIELD_PERIOD_TICKS / expected;

            let recipe = recipe_for_duration(duration);

            for seed in [0, 1, 42, Turn32::HALF.0, u32::MAX] {
                let model = ClosedForm::new(recipe, seed).unwrap();

                let report = analyze_period(&model).unwrap().unwrap();

                assert_eq!(report.cycle_ticks, duration);

                assert_eq!(report.hue_period, expected);

                assert_eq!(report.rgb_period, expected);

                assert_eq!(report.distinct_pairs, (expected as usize).min(ALPHABET));

                assert_eq!(
                    report.repeated_samples,
                    expected as usize - report.distinct_pairs
                );

                let expected_histogram = match expected {
                    4096 => BTreeMap::from([(2, 494), (3, 1036)]),

                    2048 => BTreeMap::from([(1, 1012), (2, 518)]),

                    _ => BTreeMap::from([(1, expected as usize)]),
                };

                assert_eq!(report.multiplicity_histogram, expected_histogram);

                assert_eq!(
                    report.half_period_swaps,
                    if expected == 1 { None } else { Some(true) }
                );

                cases += 1;
            }
        }

        assert_eq!(cases, 65);

        println!(
            "period analysis: \
             {cases} recipe/seed cases matched"
        );
    }

    #[test]
    fn vision_period_repeats_beyond_first_period() {
        for recipe in [VisionRecipe::fixed_v1(), shifted_recipe()] {
            let model = ClosedForm::new(recipe, 42).unwrap();

            let report = analyze_period(&model).unwrap().unwrap();

            let p = report.rgb_period;

            for i in 1..=p {
                assert_eq!(bytes(&model, i), bytes(&model, i + p));
            }

            if p > 1 {
                for i in 1..=p {
                    assert_eq!(swap_pair(bytes(&model, i)), bytes(&model, i + p / 2));
                }
            }
        }
    }

    #[test]
    fn vision_period_equivalent_cycle_durations() {
        let a = ClosedForm::new(shifted_recipe(), 42).unwrap();

        let b = ClosedForm::new(recipe_for_duration(255 + 4096), 42).unwrap();

        assert_eq!(a.cycle_ticks(), Some(255));
        assert_eq!(b.cycle_ticks(), Some(4351));

        for i in 1..=4096 {
            assert_eq!(bytes(&a, i), bytes(&b, i), "emission={i}");
        }

        println!(
            "equivalent schedules: \
             255 and 4351 ticks; \
             4096 identical ordered pairs"
        );
    }

    #[test]
    fn vision_period_seed_and_landing_symmetry() {
        let recipe = shifted_recipe();

        let baseline = ClosedForm::new(recipe, 0).unwrap();

        let shifted = ClosedForm::new(recipe, Turn32::HALF.0).unwrap();

        let mut reversed_recipe = recipe;

        reversed_recipe.v_l = Turn32(2 * U);

        let reversed = ClosedForm::new(reversed_recipe, 0).unwrap();

        assert_eq!(baseline.cycle_ticks(), reversed.cycle_ticks());

        for i in 1..=4096 {
            let expected = swap_pair(bytes(&baseline, i));

            assert_eq!(bytes(&shifted, i), expected);

            assert_eq!(bytes(&reversed, i), expected);
        }
    }

    #[test]
    fn vision_period_non_emitting_recipes() {
        let mut recipe = VisionRecipe::fixed_v1();

        recipe.a0 = recipe.a0.wrapping_add(recipe.v_a);

        let impossible = ClosedForm::new(recipe, 0).unwrap();

        assert_eq!(analyze_period(&impossible), Ok(None));

        let mut recipe = VisionRecipe::fixed_v1();

        recipe.v_l = Turn32(3 * U + 1);

        let rim_miss = ClosedForm::new(recipe, 0).unwrap();

        assert_eq!(analyze_period(&rim_miss), Ok(None));
    }

    #[test]
    fn vision_period_collision_is_not_repetition() {
        let a = [0u8; 6];
        let b = [1u8; 6];

        assert_eq!(smallest_rgb_period(&[a]), 1);

        assert_eq!(smallest_rgb_period(&[a, a, a, a]), 1);

        assert_eq!(smallest_rgb_period(&[a, b, a, b]), 2);

        assert_eq!(smallest_rgb_period(&[a, a, b, a]), 4);
    }

    #[test]
    fn vision_period_integer_boundaries() {
        for (duration, expected) in [
            (255, 4096),
            (256, 16),
            (257, 4096),
            (512, 8),
            (1024, 4),
            (4096, 1),
            (4098, 2048),
            (4100, 1024),
            (u64::MAX, 4096),
            (u64::MAX - 4095, 1),
        ] {
            assert_eq!(sampled_hue_period(index(duration)), expected);
        }
    }
}
