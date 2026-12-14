#[path = "../../../docs/vision-evidence-m8/m8.1/addressability.rs"]
mod addressability;

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use addressability::{
    canonical_schedule, distinct_count, replay, schedule_count,
    selector_bits, CountError, MAX_HORIZON,
};

use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::math::ClosedForm;
use k8dnz_core::vision::wave_b_field::WaveBField;

type Pair = [u8; 6];

const RECIPES: [RecipeId; 2] = [
    RecipeId::FixedV1,
    RecipeId::ShiftedV1,
];

const SEEDS: [u32; 9] = [
    0x0000_0000,
    0x0000_0001,
    0x0000_FFFF,
    0x0001_0000,
    0x1234_5678,
    0x7FFF_FFFF,
    0x8000_0000,
    0x8000_8000,
    0xFFFF_FFFF,
];

const HORIZONS: [usize; 5] = [8, 16, 32, 64, 128];

const SELECTIONS: [usize; 6] = [0, 1, 2, 4, 8, 16];

fn recipe_name(recipe: RecipeId) -> &'static str {
    match recipe {
        RecipeId::FixedV1 => "fixed-v1",
        RecipeId::ShiftedV1 => "shifted-v1",
    }
}

fn exhaustive_oracle<T: Copy + Ord>(
    stream: &[T],
) -> BTreeMap<Vec<T>, Vec<usize>> {
    assert!(stream.len() <= 8);

    let mut result = BTreeMap::<Vec<T>, Vec<usize>>::new();

    for mask in 0usize..(1usize << stream.len()) {
        let mut output = Vec::new();
        let mut schedule = Vec::new();

        for (offset, &symbol) in stream.iter().enumerate() {
            if mask & (1usize << offset) != 0 {
                output.push(symbol);
                schedule.push(offset + 1);
            }
        }

        match result.get_mut(&output) {
            Some(best) => {
                if schedule.as_slice() < best.as_slice() {
                    *best = schedule;
                }
            }

            None => {
                result.insert(output, schedule);
            }
        }
    }

    result
}

fn binary_word(length: usize, mask: usize) -> Vec<u8> {
    (0..length)
        .map(|i| ((mask >> i) & 1) as u8)
        .collect()
}

fn production_stream(
    recipe: RecipeId,
    field: WaveBField,
    seed: u32,
    horizon: usize,
) -> (Vec<Pair>, u64) {
    let model = ClosedForm::new(recipe.recipe(), seed)
        .expect("accepted recipe must construct");

    let cycle_ticks = model
        .cycle_ticks()
        .expect("accepted recipe must emit");

    let mut stream = Vec::with_capacity(horizon);

    for index in 1..=horizon {
        let emission_index =
            NonZeroU64::new(index as u64).unwrap();

        let record = model
            .emission_at(emission_index)
            .expect("closed-form emission access failed")
            .expect("expected an authorized emission");

        assert_eq!(
            record.tick,
            cycle_ticks.checked_mul(index as u64).unwrap()
        );

        let pair = field
            .sample_landing(&record, seed)
            .expect("field rejected an authorized landing");

        stream.push(pair.to_bytes());
    }

    (stream, cycle_ticks)
}

#[test]
fn known_exact_counts() {
    println!();

    let cases: &[(&[u8], usize, u128)] = &[
        (b"", 0, 1),
        (b"", 1, 0),
        (b"AAAA", 2, 1),
        (b"ABCD", 2, 6),
        (b"ABA", 2, 3),
        (b"ABAB", 2, 4),
        (b"ABAB", 3, 4),
        (b"ABCABC", 3, 17),
        (b"ABC", 3, 1),
        (b"ABC", 4, 0),
    ];

    for &(stream, selected, expected) in cases {
        assert_eq!(
            distinct_count(stream, selected),
            Ok(expected),
            "stream={stream:?}, selected={selected}"
        );
    }

    assert_eq!(schedule_count(6, 3), Ok(20));

    assert_eq!(
        canonical_schedule(b"ABACBA", b"AB"),
        Some(vec![1, 2])
    );

    assert_eq!(
        canonical_schedule(b"ABACBA", b"ACA"),
        Some(vec![1, 4, 6])
    );

    assert_eq!(
        canonical_schedule(b"ABC", b"CA"),
        None
    );

    println!("M8_SYNTHETIC_COUNTS=PASS");
}

#[test]
fn exhaustive_binary_domains() {
    println!();

    let mut sources = 0usize;
    let mut count_checks = 0usize;
    let mut target_checks = 0usize;

    for horizon in 0..=8 {
        for source_mask in 0usize..(1usize << horizon) {
            let stream = binary_word(horizon, source_mask);
            let oracle = exhaustive_oracle(&stream);

            sources += 1;

            for selected in 0..=horizon + 1 {
                let expected = oracle
                    .keys()
                    .filter(|output| output.len() == selected)
                    .count() as u128;

                let actual =
                    distinct_count(&stream, selected).unwrap();

                let schedules =
                    schedule_count(horizon, selected).unwrap();

                assert_eq!(
                    actual,
                    expected,
                    "stream={stream:?}, selected={selected}"
                );

                assert!(actual <= schedules);

                count_checks += 1;

                for target_mask in 0usize..(1usize << selected) {
                    let target =
                        binary_word(selected, target_mask);

                    let actual_schedule =
                        canonical_schedule(&stream, &target);

                    let expected_schedule =
                        oracle.get(&target).cloned();

                    assert_eq!(
                        actual_schedule,
                        expected_schedule,
                        "stream={stream:?}, target={target:?}"
                    );

                    if let Some(schedule) = actual_schedule {
                        assert_eq!(
                            replay(&stream, &schedule),
                            Some(target)
                        );
                    }

                    target_checks += 1;
                }
            }
        }
    }

    assert_eq!(sources, 511);
    assert_eq!(count_checks, 4608);
    assert_eq!(target_checks, 349013);

    println!("M8_EXHAUSTIVE_SOURCE_STREAMS={sources}");
    println!("M8_EXHAUSTIVE_COUNT_CHECKS={count_checks}");
    println!("M8_EXHAUSTIVE_TARGET_CHECKS={target_checks}");
    println!("M8_EXHAUSTIVE_ORACLE=PASS");
}

#[test]
fn arithmetic_and_schedule_boundaries() {
    println!();

    assert_eq!(selector_bits(0), None);
    assert_eq!(selector_bits(1), Some(0));
    assert_eq!(selector_bits(2), Some(1));
    assert_eq!(selector_bits(3), Some(2));
    assert_eq!(selector_bits(4), Some(2));
    assert_eq!(selector_bits(5), Some(3));
    assert_eq!(selector_bits(u128::MAX), Some(128));

    let oversized = vec![0u8; MAX_HORIZON + 1];

    assert_eq!(
        distinct_count(&oversized, 1),
        Err(CountError::UnsupportedHorizon)
    );

    assert_eq!(
        schedule_count(MAX_HORIZON + 1, 1),
        Err(CountError::UnsupportedHorizon)
    );

    let unique: Vec<u16> =
        (0..MAX_HORIZON as u16).collect();

    let middle = MAX_HORIZON / 2;

    let schedules =
        schedule_count(MAX_HORIZON, middle).unwrap();

    assert!(schedules > u64::MAX as u128);

    assert_eq!(
        distinct_count(&unique, middle),
        Ok(schedules)
    );

    let repeated = vec![0u8; MAX_HORIZON];

    assert_eq!(
        distinct_count(&repeated, middle),
        Ok(1)
    );

    assert_eq!(replay(b"ABC", &[0]), None);
    assert_eq!(replay(b"ABC", &[4]), None);
    assert_eq!(replay(b"ABC", &[1, 1]), None);
    assert_eq!(replay(b"ABC", &[2, 1]), None);

    assert_eq!(
        replay(b"ABC", &[1, 3]),
        Some(b"AC".to_vec())
    );

    assert_eq!(
        replay(b"ABC", &[]),
        Some(Vec::<u8>::new())
    );

    println!("M8_BOUNDARY_CHECKS=PASS");
}

#[test]
fn reduced_periodic_addressability() {
    println!();

    let period = b"ABAC";
    let alphabet = b"ABC";
    let selected = 3usize;

    let stream = period.repeat(selected);

    let expected =
        (alphabet.len() as u128).pow(selected as u32);

    assert_eq!(
        distinct_count(&stream, selected),
        Ok(expected)
    );

    let mut checked = 0usize;

    for &a in alphabet {
        for &b in alphabet {
            for &c in alphabet {
                let target = [a, b, c];

                let schedule =
                    canonical_schedule(&stream, &target)
                        .expect("periodic coverage guarantee");

                assert_eq!(
                    replay(&stream, &schedule),
                    Some(target.to_vec())
                );

                assert!(schedule[2] <= stream.len());

                checked += 1;
            }
        }
    }

    assert_eq!(checked, 27);

    println!("M8_PERIODIC_TARGETS={checked}");
    println!("M8_PERIODIC_ADDRESSABILITY=PASS");
}

#[test]
fn production_prefix_oracle() {
    println!();

    let mut configurations = 0usize;
    let mut count_checks = 0usize;
    let mut reachable_checks = 0usize;

    for recipe in RECIPES {
        for field in WaveBField::ALL {
            for seed in SEEDS {
                let (stream, _) =
                    production_stream(recipe, field, seed, 8);

                let oracle = exhaustive_oracle(&stream);

                for selected in 0..=8 {
                    let expected = oracle
                        .keys()
                        .filter(|x| x.len() == selected)
                        .count() as u128;

                    assert_eq!(
                        distinct_count(&stream, selected),
                        Ok(expected),
                        "recipe={}, field={}, seed={seed:08x}",
                        recipe_name(recipe),
                        field.id()
                    );

                    count_checks += 1;
                }

                for (target, expected_schedule) in oracle {
                    let actual =
                        canonical_schedule(&stream, &target)
                            .expect("oracle output must be reachable");

                    assert_eq!(actual, expected_schedule);

                    assert_eq!(
                        replay(&stream, &actual),
                        Some(target)
                    );

                    reachable_checks += 1;
                }

                let black = [0u8; 6];

                assert!(!stream.contains(&black));

                assert_eq!(
                    canonical_schedule(&stream, &[black]),
                    None
                );

                configurations += 1;
            }
        }
    }

    assert_eq!(configurations, 72);
    assert_eq!(count_checks, 648);

    println!("M8_PRODUCTION_ORACLE_CONFIGURATIONS={configurations}");
    println!("M8_PRODUCTION_ORACLE_COUNT_CHECKS={count_checks}");
    println!("M8_PRODUCTION_ORACLE_REPLAY_CHECKS={reachable_checks}");
    println!("M8_PRODUCTION_ORACLE=PASS");
}

#[test]
fn production_matrix() {
    println!();

    let mut rows = 0usize;
    let mut configurations = 0usize;
    let mut collision_rows = 0usize;
    let mut full_schedule_rows = 0usize;
    let mut replay_checks = 0usize;

    println!(
        "M8_HEADER,recipe,field,seed,horizon,selected,\
         cycle_ticks,horizon_tick,unique_pairs,\
         schedules,distinct_outputs,schedule_bits,\
         reachable_bits,direct_block_bits,\
         direct_symbol_bits,raw_rgb_bits"
    );

    for recipe in RECIPES {
        for field in WaveBField::ALL {
            for seed in SEEDS {
                let (stream, cycle_ticks) =
                    production_stream(
                        recipe,
                        field,
                        seed,
                        MAX_HORIZON,
                    );

                configurations += 1;

                for horizon in HORIZONS {
                    let prefix = &stream[..horizon];

                    let alphabet = prefix
                        .iter()
                        .copied()
                        .collect::<BTreeSet<_>>()
                        .len();

                    let horizon_tick = cycle_ticks
                        .checked_mul(horizon as u64)
                        .unwrap();

                    for selected in SELECTIONS {
                        if selected > horizon {
                            continue;
                        }

                        let schedules =
                            schedule_count(horizon, selected)
                                .unwrap();

                        let distinct =
                            distinct_count(prefix, selected)
                                .unwrap();

                        let direct_count = (alphabet as u128)
                            .checked_pow(selected as u32)
                            .unwrap();

                        assert!(distinct > 0);
                        assert!(distinct <= schedules);
                        assert!(distinct <= direct_count);

                        if selected == 0 {
                            assert_eq!(distinct, 1);
                        }

                        if selected == 1 {
                            assert_eq!(distinct, alphabet as u128);
                        }

                        if selected == horizon {
                            assert_eq!(distinct, 1);
                        }

                        if distinct < schedules {
                            collision_rows += 1;
                        } else {
                            full_schedule_rows += 1;
                        }

                        let schedule_bits =
                            selector_bits(schedules).unwrap();

                        let reachable_bits =
                            selector_bits(distinct).unwrap();

                        let direct_block_bits =
                            selector_bits(direct_count).unwrap();

                        let direct_symbol_bits =
                            selector_bits(alphabet as u128)
                                .unwrap()
                                * selected as u32;

                        let raw_rgb_bits =
                            48 * selected as u32;

                        assert!(reachable_bits <= schedule_bits);
                        assert!(reachable_bits <= direct_block_bits);
                        assert!(direct_block_bits <= direct_symbol_bits);

                        let supplied_schedule: Vec<usize> =
                            (horizon - selected + 1..=horizon)
                                .collect();

                        let target =
                            replay(prefix, &supplied_schedule)
                                .unwrap();

                        let canonical =
                            canonical_schedule(prefix, &target)
                                .unwrap();

                        assert!(
                            canonical.as_slice()
                                <= supplied_schedule.as_slice()
                        );

                        assert_eq!(
                            replay(prefix, &canonical),
                            Some(target)
                        );

                        replay_checks += 1;

                        println!(
                            "M8_ROW,{},{},{:08x},{},{},{},{},{},{},{},{},{},{},{},{}",
                            recipe_name(recipe),
                            field.id(),
                            seed,
                            horizon,
                            selected,
                            cycle_ticks,
                            horizon_tick,
                            alphabet,
                            schedules,
                            distinct,
                            schedule_bits,
                            reachable_bits,
                            direct_block_bits,
                            direct_symbol_bits,
                            raw_rgb_bits
                        );

                        rows += 1;
                    }
                }
            }
        }
    }

    assert_eq!(configurations, 72);
    assert_eq!(rows, 2088);
    assert_eq!(replay_checks, rows);
    assert_eq!(collision_rows + full_schedule_rows, rows);

    println!("M8_MATRIX_CONFIGURATIONS={configurations}");
    println!("M8_MATRIX_ROWS={rows}");
    println!("M8_MATRIX_COLLISION_ROWS={collision_rows}");
    println!("M8_MATRIX_FULL_SCHEDULE_ROWS={full_schedule_rows}");
    println!("M8_MATRIX_REPLAY_CHECKS={replay_checks}");
    println!("M8_PRODUCTION_MATRIX=PASS");
}
