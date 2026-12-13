use std::num::NonZeroU64;

use k8dnz_core::fixed::turn32::Turn32;

use k8dnz_core::vision::math::descriptor::RecipeId;

use k8dnz_core::vision::math::{
    inverse_wave_emissions, pair_for_rank, wave_seed_constraints, ClosedForm, WaveInverseError,
    WaveObservation, WaveSequenceIndex,
};

use k8dnz_core::vision::wave_field as wave;

const L: u32 = 65536;
const ALIAS: u32 = 0x8000_8000;

const RECIPES: [RecipeId; 2] = [RecipeId::FixedV1, RecipeId::ShiftedV1];

fn observation(emission: u64, pair: [u8; 6]) -> WaveObservation {
    WaveObservation {
        emission: NonZeroU64::new(emission).unwrap(),
        pair,
    }
}

fn pair_at(model: &ClosedForm, emission: u64, seed: u32) -> [u8; 6] {
    let record = model
        .emission_at(NonZeroU64::new(emission).unwrap())
        .unwrap()
        .unwrap();

    wave::sample_landing(&record, seed).unwrap().to_bytes()
}

fn same_color(rank: u16) -> [u8; 6] {
    let pair = pair_for_rank(rank).unwrap();

    [pair[0], pair[1], pair[2], pair[0], pair[1], pair[2]]
}

#[test]
fn vision_m7f_empty_constraints() {
    for recipe in RECIPES {
        let set = wave_seed_constraints(recipe, &[]).unwrap();

        assert_eq!(set.a_ranges(), &[0..L]);
        assert_eq!(set.c_ranges(), &[0..L]);

        assert_eq!(set.coordinate_pair_count(), 1u64 << 31);

        assert_eq!(set.seed_count(), 1u64 << 32);

        assert_eq!(set.representative_seed(), Some(0));

        assert!(set.contains(0));
        assert!(set.contains(u32::MAX));
        assert!(!set.is_empty());
    }
}

#[test]
fn vision_m7f_exact_single_pair_multiplicity() {
    for recipe in RECIPES {
        let observations = [observation(1, same_color(0))];

        let set = wave_seed_constraints(recipe, &observations).unwrap();

        assert_eq!(set.a_ranges(), &[0..43]);
        assert_eq!(set.c_ranges(), &[0..43]);

        assert_eq!(set.a_parity_counts(), [22, 21]);

        assert_eq!(set.coordinate_pair_count(), 925);
        assert_eq!(set.seed_count(), 1850);

        let seed = set.representative_seed().unwrap();

        assert!(set.contains(seed));
        assert!(set.contains(seed ^ ALIAS));

        let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

        assert_eq!(pair_at(&model, 1, seed), observations[0].pair);

        println!(
            "M7F_SINGLE_PAIR recipe={recipe:?} seeds={}",
            set.seed_count()
        );
    }
}

#[test]
fn vision_m7f_wrapped_intervals() {
    let recipe = RecipeId::ShiftedV1;

    let target = same_color(476);

    let observations = [observation(2, target)];

    let set = wave_seed_constraints(recipe, &observations).unwrap();

    assert_eq!(set.a_ranges().len(), 2);

    assert_eq!(set.a_ranges()[0].start, 0);

    assert_eq!(set.a_ranges()[1].end, L);

    assert_eq!(set.a_ranges(), set.c_ranges());

    let seed = set.representative_seed().unwrap();

    let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

    assert_eq!(pair_at(&model, 2, seed), target);

    println!("M7F_WRAPPED_RANGES={:?}", set.a_ranges());
}

#[test]
fn vision_m7f_sparse_and_duplicate_constraints() {
    for recipe in RECIPES {
        let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

        for seed in [0, 1, 0x1234_5678, 0xabcd_ef01, u32::MAX] {
            let mut observations = Vec::new();

            let mut previous_count = 1u64 << 32;

            for n in [1, 7, 31, 97, 4097, 100_001] {
                observations.push(observation(n, pair_at(&model, n, seed)));

                let set = wave_seed_constraints(recipe, &observations).unwrap();

                assert!(set.contains(seed));
                assert!(set.contains(seed ^ ALIAS));

                assert!(!set.is_empty());

                assert!(set.seed_count() <= previous_count);

                previous_count = set.seed_count();

                let representative = set.representative_seed().unwrap();

                assert!(set.contains(representative));

                for item in &observations {
                    assert_eq!(
                        pair_at(&model, item.emission.get(), representative),
                        item.pair
                    );
                }
            }

            let original = wave_seed_constraints(recipe, &observations).unwrap();

            observations.reverse();

            observations.push(observations[0]);

            let reordered = wave_seed_constraints(recipe, &observations).unwrap();

            assert_eq!(original, reordered);
        }
    }
}

#[test]
fn vision_m7f_impossible_and_invalid_observations() {
    for recipe in RECIPES {
        let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

        let cycle = model.cycle_ticks().unwrap();

        let period = if recipe == RecipeId::FixedV1 {
            16
        } else {
            4096
        };

        let a = observation(1, same_color(0));

        let b = observation(1, same_color(510));

        let impossible = wave_seed_constraints(recipe, &[a, b]).unwrap();

        assert!(impossible.is_empty());
        assert_eq!(impossible.seed_count(), 0);
        assert_eq!(impossible.representative_seed(), None);

        let repeated =
            wave_seed_constraints(recipe, &[a, observation(period + 1, same_color(510))]).unwrap();

        assert!(repeated.is_empty());

        let invalid = observation(1, [0, 0, 0, 255, 0, 0]);

        assert!(matches!(
            wave_seed_constraints(recipe, &[a, b, invalid]),
            Err(WaveInverseError::InvalidColor([0, 0, 0]))
        ));

        let maximum = u64::MAX / cycle;

        let valid_large = observation(maximum, pair_at(&model, maximum, 42));

        assert!(wave_seed_constraints(recipe, &[valid_large])
            .unwrap()
            .contains(42));

        let overflow = observation(maximum + 1, same_color(0));

        assert!(matches!(
            wave_seed_constraints(recipe, &[a, b, overflow]),
            Err(WaveInverseError::ClockOverflow)
        ));
    }
}

#[test]
fn vision_m7f_independent_coordinate_oracle() {
    for recipe in RECIPES {
        let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

        let cycle = model.cycle_ticks().unwrap();

        let first_offset = (L / 4 + 80 * (cycle % 4096) as u32) % L;

        let seed = 0x1234_5678;

        let observations: Vec<_> = [1, 7, 19, 103]
            .into_iter()
            .map(|n| observation(n, pair_at(&model, n, seed)))
            .collect();

        let set = wave_seed_constraints(recipe, &observations).unwrap();

        let mut oracle_counts = [[0u64; 2]; 2];

        for side in 0..2usize {
            let phase = if side == 0 {
                Turn32::ZERO
            } else {
                Turn32::HALF
            };

            let phase_offset = phase.0 >> 16;

            let ranges = if side == 0 {
                set.a_ranges()
            } else {
                set.c_ranges()
            };

            for x in 0..L {
                let common = (x + 2 * L - first_offset - phase_offset) % L;

                let probe_seed = common << 16;

                let expected = observations.iter().all(|obs| {
                    let tick = cycle * obs.emission.get();

                    let rgb = wave::color_at(phase, 128, 128, tick, probe_seed).unwrap();

                    let i = 3 * side;

                    [rgb.r, rgb.g, rgb.b] == [obs.pair[i], obs.pair[i + 1], obs.pair[i + 2]]
                });

                let actual = ranges.iter().any(|r| r.contains(&x));

                assert_eq!(
                    actual, expected,
                    "recipe={recipe:?} side={side} coordinate={x}"
                );

                if expected {
                    oracle_counts[side][(x % 2) as usize] += 1;
                }
            }
        }

        let expected_count = 2
            * (oracle_counts[0][0] * oracle_counts[1][0]
                + oracle_counts[0][1] * oracle_counts[1][1]);

        assert_eq!(set.seed_count(), expected_count);

        assert!(set.contains(seed));

        println!("M7F_COORDINATE_ORACLE recipe={recipe:?} seeds={expected_count}");
    }
}

#[test]
fn vision_m7f_saturated_index_agreement() {
    let fixtures = [(RecipeId::FixedV1, 8u64), (RecipeId::ShiftedV1, 66u64)];

    for (recipe, n) in fixtures {
        let index = WaveSequenceIndex::new(recipe, n).unwrap();

        let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

        for seed in [0, 1, 0x1234_5678, 0xabcd_ef01, u32::MAX] {
            let observations: Vec<_> = (1..=n)
                .map(|i| observation(i, pair_at(&model, i, seed)))
                .collect();

            let set = wave_seed_constraints(recipe, &observations).unwrap();

            let representative = set.representative_seed().unwrap();

            assert!(set.contains(seed));

            assert_eq!(representative, index.canonical_seed(seed));

            if recipe == RecipeId::ShiftedV1 {
                assert_eq!(set.seed_count(), 2);

                assert_eq!(representative, seed.min(seed ^ ALIAS));
            }

            for item in &observations {
                assert_eq!(
                    pair_at(&model, item.emission.get(), representative),
                    item.pair
                );
            }

            println!(
                "M7F_SATURATED recipe={recipe:?} seed={seed:08x} candidates={}",
                set.seed_count()
            );
        }
    }
}

#[test]
fn vision_m7f_temporal_inverse_oracle() {
    for recipe in RECIPES {
        let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

        let period = if recipe == RecipeId::FixedV1 {
            16u64
        } else {
            4096u64
        };

        for seed in [0, 1, 0x0000_4000, 0x1234_5678, u32::MAX] {
            let actual: Vec<[u8; 6]> = (1..=period).map(|n| pair_at(&model, n, seed)).collect();

            let targets = [
                actual[0],
                actual[(period / 2) as usize],
                actual[(period - 1) as usize],
                same_color(0),
                same_color(510),
            ];

            for target in targets {
                let expected: Vec<u64> = actual
                    .iter()
                    .enumerate()
                    .filter_map(|(i, pair)| (*pair == target).then_some(i as u64 + 1))
                    .collect();

                let result = inverse_wave_emissions(recipe, seed, target).unwrap();

                assert_eq!(result.period, period);

                assert_eq!(result.cycle_ticks, model.cycle_ticks().unwrap());

                assert_eq!(result.indices, expected);

                for n in result.indices {
                    assert_eq!(pair_at(&model, n, seed), target);

                    assert_eq!(pair_at(&model, n + period, seed), target);
                }
            }
        }

        assert!(matches!(
            inverse_wave_emissions(recipe, 0, [0, 0, 0, 0, 0, 0]),
            Err(WaveInverseError::InvalidColor(_))
        ));

        println!("M7F_TEMPORAL_ORACLE recipe={recipe:?} period={period}");
    }
}
