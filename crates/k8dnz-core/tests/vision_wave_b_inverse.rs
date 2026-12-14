use std::collections::BTreeSet;
use std::num::NonZeroU64;

use k8dnz_core::vision::math::descriptor::RecipeId;

use k8dnz_core::vision::math::{
    inverse_wave_b_emissions, wave_b_seed_constraints, ClosedForm, WaveBSeedSet, WaveInverseError,
    WaveObservation,
};

use k8dnz_core::vision::wave_b_field::WaveBField;

const L: i64 = 65536;
const ALIAS: u32 = 0x80008000;

const RECIPES: [RecipeId; 2] = [RecipeId::FixedV1, RecipeId::ShiftedV1];

const SEEDS: [u32; 5] = [0, 1, 0x12345678, 0xabcdef01, u32::MAX];

fn observation(model: &ClosedForm, field: WaveBField, seed: u32, n: u64) -> WaveObservation {
    let emission = NonZeroU64::new(n).unwrap();

    let record = model.emission_at(emission).unwrap().unwrap();

    let pair = field.sample_landing(&record, seed).unwrap().to_bytes();

    WaveObservation { emission, pair }
}

fn verify_witness(
    set: &WaveBSeedSet,
    model: &ClosedForm,
    field: WaveBField,
    observations: &[WaveObservation],
) {
    if let Some(seed) = set.representative_seed() {
        assert!(set.contains(seed));
        assert!(!set.is_empty());

        for target in observations {
            let actual = observation(model, field, seed, target.emission.get());

            assert_eq!(actual.pair, target.pair);
        }
    } else {
        assert!(set.is_empty());
    }
}

fn rgb_at_coordinate(x: i64) -> [u8; 3] {
    let rank = 1530 * x / L;
    let up = (rank % 255) as u8;
    let down = 255 - up;

    match rank / 255 {
        0 => [255, up, 0],
        1 => [down, 255, 0],
        2 => [0, 255, up],
        3 => [0, down, 255],
        4 => [up, 0, 255],
        5 => [255, 0, down],
        _ => unreachable!(),
    }
}

fn single_pair_oracle(
    model: &ClosedForm,
    field: WaveBField,
    target: WaveObservation,
) -> BTreeSet<u32> {
    let a = [target.pair[0], target.pair[1], target.pair[2]];

    let c = [target.pair[3], target.pair[4], target.pair[5]];

    let aa: Vec<i64> = (0..L).filter(|&x| rgb_at_coordinate(x) == a).collect();

    let cc: Vec<i64> = (0..L).filter(|&x| rgb_at_coordinate(x) == c).collect();

    let tick = model.cycle_ticks().unwrap() * target.emission.get();

    let r = (tick % 65536) as i64;

    let w = if r <= 32768 { r } else { 65536 - r };

    let j = if r <= 32768 {
        0
    } else if r <= 49152 {
        r - 32768
    } else {
        65536 - r
    };

    let mut seeds = BTreeSet::new();

    for bit in [0u32, 1] {
        let pulse = if field.uses_seed_pulse() {
            i64::from(bit) * j
        } else {
            0
        };

        let common = 16384 + 80 * r + pulse;
        let differential = field.beta() * w;

        for &x in &aa {
            for &y in &cc {
                let p = (x - common - differential).rem_euclid(L);

                let q = (y - common + differential - 32768).rem_euclid(L);

                if p % 2 != q % 2 {
                    continue;
                }

                let u = ((p + q) / 2).rem_euclid(L) as u32;

                let v = ((p - q) / 2).rem_euclid(L) as u32;

                let mut seed = (u << 16) | v;

                if seed >> 31 != bit {
                    seed ^= ALIAS;
                }

                let actual = observation(model, field, seed, target.emission.get());

                assert_eq!(actual.pair, target.pair);

                assert!(seeds.insert(seed));
            }
        }
    }

    seeds
}

fn verify_exact_set(set: &WaveBSeedSet, expected: &BTreeSet<u32>) {
    assert_eq!(set.seed_count(), expected.len() as u64);

    for &seed in expected {
        assert!(set.contains(seed));
    }

    for branch in set.branches() {
        let count = expected
            .iter()
            .filter(|&&seed| seed >> 31 == branch.bit())
            .count();

        assert_eq!(branch.seed_count(), count as u64);
    }

    if let Some(seed) = set.representative_seed() {
        assert!(expected.contains(&seed));
    } else {
        assert!(expected.is_empty());
    }
}

#[test]
fn vision_m7g6c_empty_constraints() {
    for recipe in RECIPES {
        for field in WaveBField::ALL {
            let set = wave_b_seed_constraints(recipe, field, &[]).unwrap();

            assert_eq!(set.seed_count(), 1u64 << 32);

            assert_eq!(set.representative_seed(), Some(0));

            for branch in set.branches() {
                assert_eq!(branch.seed_count(), 1u64 << 31);

                assert_eq!(branch.a_ranges(), &[0..65536]);

                assert_eq!(branch.c_ranges(), &[0..65536]);
            }

            for seed in SEEDS {
                assert!(set.contains(seed));
            }
        }
    }

    println!("M7G6C_EMPTY_CAPACITY=4294967296");
}

#[test]
fn vision_m7g6c_single_and_sparse_oracle() {
    let mut cases = 0u64;
    let mut candidates = 0u64;

    for recipe in RECIPES {
        let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

        for field in WaveBField::ALL {
            for seed in SEEDS {
                for first in [1, 129, 193] {
                    let target = observation(&model, field, seed, first);

                    let expected = single_pair_oracle(&model, field, target);

                    let set = wave_b_seed_constraints(recipe, field, &[target]).unwrap();

                    verify_exact_set(&set, &expected);

                    assert!(set.contains(seed));

                    candidates += expected.len() as u64;

                    if field.uses_seed_pulse() && seed == 0xabcdef01 && first == 129 {
                        assert_eq!(set.seed_count(), 1848);

                        for branch in set.branches() {
                            assert_eq!(branch.seed_count(), 924);
                        }
                    }

                    let observations = [
                        target,
                        observation(&model, field, seed, 65539),
                        observation(&model, field, seed, 257),
                        observation(&model, field, seed, 17),
                    ];

                    let expected: BTreeSet<u32> = expected
                        .into_iter()
                        .filter(|&candidate| {
                            observations.iter().all(|o| {
                                observation(&model, field, candidate, o.emission.get()).pair
                                    == o.pair
                            })
                        })
                        .collect();

                    let set = wave_b_seed_constraints(recipe, field, &observations).unwrap();

                    verify_exact_set(&set, &expected);

                    verify_witness(&set, &model, field, &observations);

                    assert!(set.contains(seed));

                    let mut reversed = observations;
                    reversed.reverse();

                    assert_eq!(
                        set,
                        wave_b_seed_constraints(recipe, field, &reversed).unwrap()
                    );

                    cases += 1;
                }
            }
        }
    }

    assert_eq!(cases, 120);

    println!("M7G6C_SPARSE_ORACLE_CASES={cases}");
    println!("M7G6C_SINGLE_PAIR_WITNESSES={candidates}");
}

#[test]
fn vision_m7g6c_saturated_seed_recovery() {
    let mut checked = 0u64;

    for recipe in RECIPES {
        let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

        for field in WaveBField::ALL {
            for seed in SEEDS {
                let observations: Vec<_> = (1..=129)
                    .map(|n| observation(&model, field, seed, n))
                    .collect();

                let before = wave_b_seed_constraints(recipe, field, &observations[..128]).unwrap();

                assert_eq!(before.seed_count(), 2);

                assert!(before.contains(seed));
                assert!(before.contains(seed ^ ALIAS));

                let after = wave_b_seed_constraints(recipe, field, &observations).unwrap();

                if field.uses_seed_pulse() {
                    assert_eq!(after.seed_count(), 1);

                    assert_eq!(after.representative_seed(), Some(seed));

                    assert!(!after.contains(seed ^ ALIAS));

                    assert_eq!(after.branches()[(seed >> 31) as usize].seed_count(), 1);
                } else {
                    assert_eq!(after.seed_count(), 2);

                    assert!(after.contains(seed ^ ALIAS));
                }

                verify_witness(&after, &model, field, &observations);

                checked += 1;
            }
        }
    }

    assert_eq!(checked, 40);

    println!("M7G6C_SATURATED_RECOVERY_CASES={checked}");
}

#[test]
fn vision_m7g6c_wrap_conflicts_and_validation() {
    let recipe = RecipeId::FixedV1;
    let field = WaveBField::Modulated2;

    let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

    let target = observation(&model, field, 0, 1);

    let set = wave_b_seed_constraints(recipe, field, &[target]).unwrap();

    assert_eq!(set.branches()[0].a_ranges().len(), 2);
    assert_eq!(set.branches()[0].c_ranges().len(), 2);

    assert!(set.contains(0));

    let duplicated = wave_b_seed_constraints(recipe, field, &[target, target]).unwrap();

    assert_eq!(set, duplicated);

    let mut conflicting = target;

    let alternative = if target.pair[..3] == [255, 0, 0] {
        [0, 255, 0]
    } else {
        [255, 0, 0]
    };

    conflicting.pair[..3].copy_from_slice(&alternative);

    let empty = wave_b_seed_constraints(recipe, field, &[target, conflicting]).unwrap();

    assert!(empty.is_empty());
    assert_eq!(empty.seed_count(), 0);
    assert_eq!(empty.representative_seed(), None);

    let invalid = WaveObservation {
        emission: target.emission,
        pair: [0; 6],
    };

    assert!(matches!(
        wave_b_seed_constraints(recipe, field, &[target, conflicting, invalid],),
        Err(WaveInverseError::InvalidColor(_))
    ));

    assert!(matches!(
        inverse_wave_b_emissions(recipe, field, 0, [0; 6]),
        Err(WaveInverseError::InvalidColor(_))
    ));

    for recipe in RECIPES {
        let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

        let cycle = model.cycle_ticks().unwrap();
        let limit = u64::MAX / cycle;

        for field in WaveBField::ALL {
            let target = observation(&model, field, u32::MAX, limit);

            let set = wave_b_seed_constraints(recipe, field, &[target]).unwrap();

            assert!(set.contains(u32::MAX));

            let overflow = WaveObservation {
                emission: NonZeroU64::new(limit + 1).unwrap(),
                pair: target.pair,
            };

            assert!(matches!(
                wave_b_seed_constraints(recipe, field, &[overflow]),
                Err(WaveInverseError::ClockOverflow)
            ));
        }
    }

    println!("M7G6C_WRAP_AND_VALIDATION=PASS");
}

#[test]
fn vision_m7g6c_temporal_inverse_oracle() {
    let mut generated = 0u64;
    let mut queries = 0u64;

    for recipe in RECIPES {
        let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

        let cycle = model.cycle_ticks().unwrap();

        let period = if cycle == 256 { 256 } else { 65536 };

        for field in WaveBField::ALL {
            for seed in SEEDS {
                let samples: Vec<_> = (1..=period)
                    .map(|n| observation(&model, field, seed, n).pair)
                    .collect();

                generated += period;

                for position in [0, 127, 128, (period / 2) as usize, (period - 1) as usize] {
                    let target = samples[position];

                    let expected: Vec<u64> = samples
                        .iter()
                        .enumerate()
                        .filter_map(|(i, pair)| (*pair == target).then_some(i as u64 + 1))
                        .collect();

                    let actual = inverse_wave_b_emissions(recipe, field, seed, target).unwrap();

                    assert_eq!(actual.cycle_ticks, cycle);

                    assert_eq!(actual.period, period);

                    assert_eq!(actual.indices, expected);

                    for n in actual.indices {
                        assert_eq!(observation(&model, field, seed, n + period,).pair, target);
                    }

                    queries += 1;
                }
            }
        }
    }

    assert_eq!(generated, 1315840);
    assert_eq!(queries, 200);

    println!("M7G6C_TEMPORAL_ORACLE_PAIRS={generated}");
    println!("M7G6C_TEMPORAL_QUERIES={queries}");
}
