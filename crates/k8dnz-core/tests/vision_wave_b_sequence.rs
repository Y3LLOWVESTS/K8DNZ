use std::collections::BTreeMap;
use std::num::NonZeroU64;

use k8dnz_core::vision::math::descriptor::RecipeId;

use k8dnz_core::vision::math::{ClosedForm, WaveBSequenceIndex, WaveSequenceError};

use k8dnz_core::vision::wave_b_field::WaveBField;

use k8dnz_core::vision::VisionError;

const HALF: u64 = 1u64 << 31;
const FULL: u64 = 1u64 << 32;

const ALIAS: u32 = 0x80008000;

const RECIPES: [RecipeId; 2] = [RecipeId::FixedV1, RecipeId::ShiftedV1];

fn seed_samples() -> Vec<u32> {
    let mut seeds = vec![
        0,
        1,
        0x0000ffff,
        0x00008000,
        0x12345678,
        0x7fffffff,
        0x80000000,
        ALIAS,
        0xabcdef01,
        u32::MAX,
    ];

    let mut state = 0x31415926u32;

    for _ in 0..128 {
        state = state.wrapping_mul(1664525).wrapping_add(1013904223);

        seeds.push(state);
    }

    seeds
}

fn saturation(cycle: u64, beta: i64) -> u64 {
    match (cycle, beta) {
        (256, 2) => 64,
        (256, 7) => 77,
        (255, 2) => 57,
        (255, 7) => 53,
        _ => unreachable!(),
    }
}

fn expected_prefix(cycle: u64, beta: i64, length: u64) -> u64 {
    let s = saturation(cycle, beta);

    if length == 0 {
        return 1;
    }

    if length == 1 {
        return 2340900;
    }

    if length >= s {
        return HALF;
    }

    match (cycle, beta, length) {
        (256, 2, 8) => 149817600,
        (256, 2, 16) => 546565440,
        (256, 2, 32) => 1580805380,
        (256, 2, 63) => 2147215324,

        (256, 7, 8) => 147150600,
        (256, 7, 16) => 547835400,
        (256, 7, 32) => 1740617440,
        (256, 7, 64) => 2147474756,
        (256, 7, 76) => 2147483396,

        (255, 2, 8) => 140368320,
        (255, 2, 16) => 504777600,
        (255, 2, 32) => 1355077152,
        (255, 2, 56) => 2147295148,

        (255, 7, 8) => 149817600,
        (255, 7, 16) => 540803040,
        (255, 7, 32) => 1476381956,
        (255, 7, 52) => 2143310048,

        _ => unreachable!(),
    }
}

#[test]
fn vision_m7g6b_exact_capacities() {
    let mut checked = 0u64;

    for recipe in RECIPES {
        for field in WaveBField::ALL {
            let empty = WaveBSequenceIndex::new(recipe, field, 0).unwrap();

            let cycle = empty.cycle_ticks();

            let s = saturation(cycle, field.beta());

            let lengths = [0, 1, 8, 16, 32, 64, s - 1, s, 128, 129, 130, 1000000000];

            for n in lengths {
                let index = WaveBSequenceIndex::new(recipe, field, n).unwrap();

                let expected = if field.uses_seed_pulse() && n >= 129 {
                    FULL
                } else {
                    expected_prefix(cycle, field.beta(), n)
                };

                assert_eq!(
                    index.sequence_count(),
                    expected,
                    "cycle={cycle} field={} n={n}",
                    field.id()
                );

                assert_eq!(
                    index.seed_bit_observable(),
                    field.uses_seed_pulse() && n >= 129
                );

                assert_eq!(index.base_length(), n.min(s));

                assert_eq!(index.seed_for_rank(expected), None);

                if n == 0 {
                    assert_eq!(index.selector_bits(), 0);
                    assert_eq!(index.seed_for_rank(0), Some(0));
                }

                if expected == HALF {
                    assert_eq!(index.selector_bits(), 31);
                }

                if expected == FULL {
                    assert_eq!(index.selector_bits(), 32);
                }

                checked += 1;
            }

            let end = WaveBSequenceIndex::new(recipe, field, 129).unwrap();

            println!(
                "M7G6B_CAPACITY cycle={cycle} field={} base_saturation={s} effective={} count={} bits={}",
                field.id(),
                end.effective_length(),
                end.sequence_count(),
                end.selector_bits()
            );
        }
    }

    assert_eq!(checked, 96);

    println!("M7G6B_CAPACITY_CASES={checked}");
}

fn rank_coordinate(x: i64) -> i64 {
    1530 * x.rem_euclid(65536) / 65536
}

fn independent_partition(cycle: u64, beta: i64, side: i64, length: u64) -> (u64, u64, u64) {
    let l = 65536i64;

    let step = (80 + side * beta) * cycle as i64;

    let mut starts = vec![0i64];

    for x in 1..l {
        let changed = (0..length).any(|i| {
            let shift = step * i as i64;

            rank_coordinate(x - 1 + shift) != rank_coordinate(x + shift)
        });

        if changed {
            starts.push(x);
        }
    }

    starts.push(l);

    let mut even = 0u64;
    let mut odd = 0u64;

    for w in starts.windows(2) {
        if w[1] - w[0] == 1 {
            if w[0] % 2 == 0 {
                even += 1;
            } else {
                odd += 1;
            }
        }
    }

    ((starts.len() - 1) as u64, even, odd)
}

#[test]
fn vision_m7g6b_independent_partition_oracle() {
    for recipe in RECIPES {
        for field in [WaveBField::Triangle2, WaveBField::Triangle7] {
            let index = WaveBSequenceIndex::new(recipe, field, 0).unwrap();

            let cycle = index.cycle_ticks();
            let beta = field.beta();
            let s = saturation(cycle, beta);

            for n in [s - 1, s] {
                let (ma, ea, oa) = independent_partition(cycle, beta, 1, n);

                let (mc, ec, oc) = independent_partition(cycle, beta, -1, n);

                let expected = ma * mc - ea * oc - oa * ec;

                let index = WaveBSequenceIndex::new(recipe, field, n).unwrap();

                assert_eq!(index.class_counts(), (ma as usize, mc as usize));

                assert_eq!(index.sequence_count(), expected);

                if n == s {
                    assert_eq!(expected, HALF);
                } else {
                    assert!(expected < HALF);
                }

                println!(
                    "M7G6B_PARTITION cycle={cycle} beta={beta} n={n} a={ma} c={mc} capacity={expected}"
                );
            }
        }
    }
}

#[test]
fn vision_m7g6b_selector_roundtrips() {
    let seeds = seed_samples();

    let mut checked = 0u64;

    for recipe in RECIPES {
        for field in WaveBField::ALL {
            for n in [0, 1, 8, 32, 64, 128, 129] {
                let index = WaveBSequenceIndex::new(recipe, field, n).unwrap();

                let count = index.sequence_count();

                for &seed in &seeds {
                    let rank = index.rank_for_seed(seed);

                    assert!(rank < count);

                    let restored = index.seed_for_rank(rank).unwrap();

                    assert_eq!(index.rank_for_seed(restored), rank);

                    assert_eq!(index.canonical_seed(seed), restored);

                    if n >= 129 && field.uses_seed_pulse() {
                        assert_eq!(restored, seed);
                    } else if n >= 128 {
                        assert_eq!(restored, seed.min(seed ^ ALIAS));
                    }

                    checked += 1;
                }

                let mut state = 0x12345678u32;

                for _ in 0..4096 {
                    state = state.wrapping_mul(1664525).wrapping_add(1013904223);

                    let selector = u64::from(state) % count;

                    let seed = index.seed_for_rank(selector).unwrap();

                    assert_eq!(index.rank_for_seed(seed), selector);

                    checked += 1;
                }

                for selector in [0, count / 2, count - 1] {
                    let seed = index.seed_for_rank(selector).unwrap();

                    assert_eq!(index.rank_for_seed(seed), selector);

                    checked += 1;
                }

                assert_eq!(index.seed_for_rank(count), None);
            }
        }
    }

    assert_eq!(checked, 237272);

    println!("M7G6B_SELECTOR_PROBES={checked}");
}

#[test]
fn vision_m7g6b_actual_sequence_equivalence() {
    let seeds = seed_samples();

    let mut checked = 0u64;

    for recipe in RECIPES {
        let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

        for field in WaveBField::ALL {
            for length in [1, 8, 32, 128, 129, 256] {
                let index = WaveBSequenceIndex::new(recipe, field, length).unwrap();

                let mut by_rank = BTreeMap::new();
                let mut by_sequence = BTreeMap::new();

                for &seed in &seeds {
                    let rank = index.rank_for_seed(seed);

                    let canonical = index.seed_for_rank(rank).unwrap();

                    let mut sequence = Vec::with_capacity(length as usize * 6);

                    for n in 1..=length {
                        let record = model
                            .emission_at(NonZeroU64::new(n).unwrap())
                            .unwrap()
                            .unwrap();

                        let original = field.sample_landing(&record, seed).unwrap();

                        let restored = field.sample_landing(&record, canonical).unwrap();

                        assert_eq!(original, restored);

                        sequence.extend_from_slice(&original.to_bytes());

                        checked += 1;
                    }

                    if let Some(previous) = by_rank.insert(rank, sequence.clone()) {
                        assert_eq!(previous, sequence);
                    }

                    if let Some(previous) = by_sequence.insert(sequence, rank) {
                        assert_eq!(previous, rank);
                    }
                }
            }
        }
    }

    assert_eq!(checked, 611616);

    println!("M7G6B_SEQUENCE_PAIR_CHECKS={checked}");
}

#[test]
fn vision_m7g6b_split_selector_structure() {
    for recipe in RECIPES {
        for field in [WaveBField::Modulated2, WaveBField::Modulated7] {
            let before = WaveBSequenceIndex::new(recipe, field, 128).unwrap();

            let after = WaveBSequenceIndex::new(recipe, field, 129).unwrap();

            assert_eq!(before.sequence_count(), HALF);
            assert_eq!(after.sequence_count(), FULL);

            for seed in seed_samples() {
                let alias = seed ^ ALIAS;

                let base = before.rank_for_seed(seed);

                assert_eq!(before.rank_for_seed(alias), base);

                let a = after.rank_for_seed(seed);

                let b = after.rank_for_seed(alias);

                assert_eq!(a / 2, base);
                assert_eq!(b / 2, base);

                assert_eq!(a ^ b, 1);

                assert_eq!(a % 2, u64::from(seed >> 31));

                assert_eq!(after.seed_for_rank(a), Some(seed));

                assert_eq!(after.seed_for_rank(b), Some(alias));
            }
        }
    }

    println!("M7G6B_SPLIT_STRUCTURE=PASS");
}

#[test]
fn vision_m7g6b_clock_limits() {
    for recipe in RECIPES {
        for field in WaveBField::ALL {
            let empty = WaveBSequenceIndex::new(recipe, field, 0).unwrap();

            let cycle = empty.cycle_ticks();
            let limit = u64::MAX / cycle;

            let index = WaveBSequenceIndex::new(recipe, field, limit).unwrap();

            assert_eq!(index.length(), limit);

            let expected = if field.uses_seed_pulse() { FULL } else { HALF };

            assert_eq!(index.sequence_count(), expected);

            assert!(matches!(
                WaveBSequenceIndex::new(recipe, field, limit + 1),
                Err(WaveSequenceError::Model(VisionError::ClockOverflow))
            ));

            let seed = 0xabcdef01;

            let canonical = index.canonical_seed(seed);

            let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

            let record = model
                .emission_at(NonZeroU64::new(limit).unwrap())
                .unwrap()
                .unwrap();

            assert_eq!(
                field.sample_landing(&record, seed),
                field.sample_landing(&record, canonical)
            );
        }
    }

    println!("M7G6B_CLOCK_LIMITS=PASS");
}
