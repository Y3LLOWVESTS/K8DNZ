#[path = "../../../docs/vision-evidence-m8/m8.1/addressability.rs"]
mod addressability;

#[path = "../../../docs/vision-evidence-m8/m8.2a/combinatorial.rs"]
mod combinatorial;

#[path = "../../../docs/vision-evidence-m8/m8.2b/output_rank.rs"]
mod output_rank;

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use addressability::{
    canonical_schedule,
    distinct_count,
    replay,
    schedule_count,
    selector_bits,
};

use combinatorial::Colex;

use output_rank::{
    Decoded,
    OutputIndex,
    OutputRankError,
    Ranked,
    MAX_HORIZON,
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

const HORIZONS: [usize; 5] = [
    8, 16, 32, 64, 128,
];

const SELECTIONS: [usize; 6] = [
    0, 1, 2, 4, 8, 16,
];

fn recipe_name(recipe: RecipeId) -> &'static str {
    match recipe {
        RecipeId::FixedV1 => "fixed-v1",
        RecipeId::ShiftedV1 => "shifted-v1",
    }
}

fn sample(
    model: &ClosedForm,
    field: WaveBField,
    seed: u32,
    index: usize,
) -> Pair {
    let n =
        NonZeroU64::new(index as u64).unwrap();

    let record = model
        .emission_at(n)
        .expect("closed-form access failed")
        .expect("expected authorized emission");

    let cycle = model.cycle_ticks().unwrap();

    assert_eq!(
        record.tick,
        cycle.checked_mul(n.get()).unwrap()
    );

    field
        .sample_landing(&record, seed)
        .expect("expected authorized landing")
        .to_bytes()
}

fn generate_prefix(
    recipe: RecipeId,
    field: WaveBField,
    seed: u32,
    horizon: usize,
) -> Vec<Pair> {
    let model =
        ClosedForm::new(recipe.recipe(), seed).unwrap();

    (1..=horizon)
        .map(|n| sample(&model, field, seed, n))
        .collect()
}

fn exhaustive_oracle<T: Copy + Ord>(
    stream: &[T],
) -> BTreeMap<Vec<T>, Vec<usize>> {
    assert!(stream.len() <= 8);

    let mut outputs =
        BTreeMap::<Vec<T>, Vec<usize>>::new();

    for mask in 0usize..(1usize << stream.len()) {
        let mut output = Vec::new();
        let mut schedule = Vec::new();

        for (offset, &symbol) in stream.iter().enumerate() {
            if mask & (1usize << offset) != 0 {
                output.push(symbol);
                schedule.push(offset + 1);
            }
        }

        match outputs.get_mut(&output) {
            Some(best) => {
                if schedule.as_slice() < best.as_slice() {
                    *best = schedule;
                }
            }

            None => {
                outputs.insert(output, schedule);
            }
        }
    }

    outputs
}

fn binary_word(length: usize, mask: usize) -> Vec<u8> {
    (0..length)
        .map(|i| ((mask >> i) & 1) as u8)
        .collect()
}

fn rank_oracle<T: Copy + Ord>(
    oracle: &BTreeMap<Vec<T>, Vec<usize>>,
    selected: usize,
) -> BTreeMap<Vec<T>, Ranked> {
    oracle
        .iter()
        .filter(|(output, _)| output.len() == selected)
        .enumerate()
        .map(|(rank, (output, schedule))| {
            (
                output.clone(),
                Ranked {
                    rank: rank as u128,
                    schedule: schedule.clone(),
                },
            )
        })
        .collect()
}

#[test]
fn known_vectors_and_periodic_controls() {
    println!();

    let stream = b"ABAB";

    let index = OutputIndex::new(stream).unwrap();

    let colex = Colex::new(stream.len()).unwrap();

    assert_eq!(index.horizon(), 4);
    assert_eq!(index.capacity(2), 4);
    assert_eq!(index.selector_bits(2), Some(2));

    assert_eq!(colex.capacity(2), Ok(6));
    assert_eq!(colex.selector_bits(2), Ok(3));

    let cases: &[(&[u8], u128, &[usize])] = &[
        (b"AA", 0, &[1, 3]),
        (b"AB", 1, &[1, 2]),
        (b"BA", 2, &[2, 3]),
        (b"BB", 3, &[2, 4]),
    ];

    for &(target, rank, schedule) in cases {
        assert_eq!(
            index.rank(target),
            Ok(Ranked {
                rank,
                schedule: schedule.to_vec(),
            })
        );

        assert_eq!(
            index.unrank(target.len(), rank),
            Ok(Decoded {
                output: target.to_vec(),
                schedule: schedule.to_vec(),
            })
        );

        assert_eq!(
            replay(stream, schedule),
            Some(target.to_vec())
        );
    }

    assert_ne!(
        colex.rank(&[1, 2]).unwrap(),
        colex.rank(&[3, 4]).unwrap()
    );

    let first =
        replay(stream, &[1, 2]).unwrap();

    let second =
        replay(stream, &[3, 4]).unwrap();

    assert_eq!(first, second);

    assert_eq!(
        index.rank(&first),
        index.rank(&second)
    );

    assert_eq!(
        index.rank(b"AAA"),
        Err(OutputRankError::UnreachableTarget)
    );

    assert_eq!(
        index.rank(b"AC"),
        Err(OutputRankError::UnreachableTarget)
    );

    let unique = b"ABCD";

    let unique_index =
        OutputIndex::new(unique).unwrap();

    let unique_colex =
        Colex::new(unique.len()).unwrap();

    assert_eq!(
        unique_index.rank(b"AD"),
        Ok(Ranked {
            rank: 2,
            schedule: vec![1, 4],
        })
    );

    assert_eq!(
        unique_colex.rank(&[1, 4]),
        Ok(3)
    );

    let reversed =
        OutputIndex::new(b"DCBA").unwrap();

    assert_eq!(
        reversed.unrank(2, 0),
        Ok(Decoded {
            output: b"BA".to_vec(),
            schedule: vec![3, 4],
        })
    );

    let periodic = b"ABAC".repeat(3);

    let periodic_index =
        OutputIndex::new(&periodic).unwrap();

    assert_eq!(periodic_index.capacity(3), 27);

    let mut expected_rank = 0u128;

    for &a in b"ABC" {
        for &b in b"ABC" {
            for &c in b"ABC" {
                let target = [a, b, c];

                let expected_schedule =
                    canonical_schedule(&periodic, &target)
                        .unwrap();

                let ranked =
                    periodic_index.rank(&target).unwrap();

                assert_eq!(
                    ranked.rank,
                    expected_rank
                );

                assert_eq!(
                    ranked.schedule,
                    expected_schedule
                );

                let decoded = periodic_index
                    .unrank(3, expected_rank)
                    .unwrap();

                assert_eq!(
                    decoded.output,
                    target.to_vec()
                );

                assert_eq!(
                    decoded.schedule,
                    expected_schedule
                );

                expected_rank += 1;
            }
        }
    }

    assert_eq!(expected_rank, 27);

    let a: Pair = [0, 0, 0, 0, 0, 1];
    let b: Pair = [0, 0, 0, 0, 0, 2];

    let rgb_stream = [a, b, a, b];

    let rgb_index =
        OutputIndex::new(&rgb_stream).unwrap();

    assert_eq!(rgb_index.capacity(2), 4);

    assert_eq!(
        rgb_index.rank(&[a, b]),
        Ok(Ranked {
            rank: 1,
            schedule: vec![1, 2],
        })
    );

    assert_eq!(
        rgb_index.unrank(2, 1),
        Ok(Decoded {
            output: vec![a, b],
            schedule: vec![1, 2],
        })
    );

    println!("M82B_KNOWN_VECTORS=PASS");
    println!("M82B_COLLISION_DEDUPLICATION=PASS");
    println!("M82B_ORDERING_CONTROL=PASS");
    println!("M82B_RGB_COLLISION_CONTROL=PASS");
    println!("M82B_PERIODIC_TARGETS=27");
}

#[test]
fn exhaustive_binary_oracle() {
    println!();

    let mut sources = 0usize;
    let mut count_checks = 0usize;
    let mut target_checks = 0usize;
    let mut reachable_checks = 0usize;
    let mut unreachable_checks = 0usize;
    let mut collision_domains = 0usize;

    for horizon in 0..=8 {
        for source_mask in 0usize..(1usize << horizon) {
            let stream =
                binary_word(horizon, source_mask);

            let index =
                OutputIndex::new(&stream).unwrap();

            let oracle =
                exhaustive_oracle(&stream);

            sources += 1;

            for selected in 0..=horizon + 1 {
                let ranked_oracle =
                    rank_oracle(&oracle, selected);

                let expected_capacity =
                    ranked_oracle.len() as u128;

                let actual_capacity =
                    index.capacity(selected);

                let schedules =
                    schedule_count(horizon, selected)
                        .unwrap();

                assert_eq!(
                    actual_capacity,
                    expected_capacity
                );

                assert_eq!(
                    distinct_count(&stream, selected),
                    Ok(actual_capacity)
                );

                assert_eq!(
                    index.selector_bits(selected),
                    selector_bits(actual_capacity)
                );

                assert!(actual_capacity <= schedules);

                if actual_capacity < schedules {
                    collision_domains += 1;
                }

                count_checks += 1;

                for target_mask in 0usize..(1usize << selected) {
                    let target =
                        binary_word(selected, target_mask);

                    match ranked_oracle.get(&target) {
                        Some(expected) => {
                            let actual =
                                index.rank(&target).unwrap();

                            assert_eq!(&actual, expected);

                            let decoded = index
                                .unrank(
                                    selected,
                                    expected.rank,
                                )
                                .unwrap();

                            assert_eq!(
                                decoded.output,
                                target
                            );

                            assert_eq!(
                                decoded.schedule,
                                expected.schedule
                            );

                            assert_eq!(
                                canonical_schedule(
                                    &stream,
                                    &target,
                                ),
                                Some(
                                    decoded.schedule.clone()
                                )
                            );

                            assert_eq!(
                                replay(
                                    &stream,
                                    &decoded.schedule,
                                ),
                                Some(target)
                            );

                            reachable_checks += 1;
                        }

                        None => {
                            assert_eq!(
                                index.rank(&target),
                                Err(
                                    OutputRankError::UnreachableTarget
                                )
                            );

                            assert_eq!(
                                canonical_schedule(
                                    &stream,
                                    &target,
                                ),
                                None
                            );

                            unreachable_checks += 1;
                        }
                    }

                    target_checks += 1;
                }

                assert_eq!(
                    index.unrank(
                        selected,
                        actual_capacity,
                    ),
                    Err(
                        OutputRankError::RankOutOfRange
                    )
                );
            }
        }
    }

    assert_eq!(sources, 511);
    assert_eq!(count_checks, 4608);
    assert_eq!(target_checks, 349013);

    assert_eq!(
        reachable_checks + unreachable_checks,
        target_checks
    );

    assert!(collision_domains > 0);
    assert!(reachable_checks > 0);
    assert!(unreachable_checks > 0);

    println!("M82B_EXHAUSTIVE_SOURCES={sources}");
    println!("M82B_EXHAUSTIVE_COUNTS={count_checks}");
    println!("M82B_EXHAUSTIVE_TARGETS={target_checks}");
    println!("M82B_EXHAUSTIVE_REACHABLE={reachable_checks}");
    println!("M82B_EXHAUSTIVE_UNREACHABLE={unreachable_checks}");
    println!("M82B_EXHAUSTIVE_COLLISION_DOMAINS={collision_domains}");
    println!("M82B_EXHAUSTIVE_ORACLE=PASS");
}

#[test]
fn boundaries_and_large_counts() {
    println!();

    let empty =
        OutputIndex::<u8>::new(&[]).unwrap();

    assert_eq!(empty.horizon(), 0);
    assert_eq!(empty.capacity(0), 1);
    assert_eq!(empty.capacity(1), 0);
    assert_eq!(empty.capacity(usize::MAX), 0);

    assert_eq!(empty.selector_bits(0), Some(0));
    assert_eq!(empty.selector_bits(1), None);

    assert_eq!(
        empty.rank(&[]),
        Ok(Ranked {
            rank: 0,
            schedule: Vec::new(),
        })
    );

    assert_eq!(
        empty.unrank(0, 0),
        Ok(Decoded {
            output: Vec::new(),
            schedule: Vec::new(),
        })
    );

    assert_eq!(
        empty.unrank(0, 1),
        Err(OutputRankError::RankOutOfRange)
    );

    assert_eq!(
        empty.rank(b"A"),
        Err(OutputRankError::UnreachableTarget)
    );

    let oversized =
        vec![0u8; MAX_HORIZON + 1];

    assert_eq!(
        OutputIndex::new(&oversized).err(),
        Some(OutputRankError::UnsupportedHorizon)
    );

    let unique: Vec<u16> =
        (0..MAX_HORIZON as u16).collect();

    let repeated =
        vec![7u16; MAX_HORIZON];

    let unique_index =
        OutputIndex::new(&unique).unwrap();

    let repeated_index =
        OutputIndex::new(&repeated).unwrap();

    let colex =
        Colex::new(MAX_HORIZON).unwrap();

    let mut large_checks = 0usize;

    for selected in 0..=MAX_HORIZON {
        let capacity =
            colex.capacity(selected).unwrap();

        assert_eq!(
            unique_index.capacity(selected),
            capacity
        );

        assert_eq!(
            distinct_count(&unique, selected),
            Ok(capacity)
        );

        assert_eq!(
            unique_index.selector_bits(selected),
            Some(
                colex.selector_bits(selected).unwrap()
            )
        );

        let first =
            unique[..selected].to_vec();

        let last =
            unique[MAX_HORIZON - selected..]
                .to_vec();

        let first_rank =
            unique_index.rank(&first).unwrap();

        let last_rank =
            unique_index.rank(&last).unwrap();

        assert_eq!(first_rank.rank, 0);

        assert_eq!(
            last_rank.rank,
            capacity - 1
        );

        assert_eq!(
            unique_index.unrank(selected, 0).unwrap(),
            Decoded {
                output: first,
                schedule: first_rank.schedule,
            }
        );

        assert_eq!(
            unique_index
                .unrank(selected, capacity - 1)
                .unwrap(),
            Decoded {
                output: last,
                schedule: last_rank.schedule,
            }
        );

        let middle = capacity / 2;

        let decoded =
            unique_index.unrank(selected, middle)
                .unwrap();

        assert_eq!(
            unique_index.rank(&decoded.output),
            Ok(Ranked {
                rank: middle,
                schedule: decoded.schedule.clone(),
            })
        );

        assert_eq!(
            replay(&unique, &decoded.schedule),
            Some(decoded.output)
        );

        assert_eq!(
            unique_index.unrank(selected, capacity),
            Err(OutputRankError::RankOutOfRange)
        );

        assert_eq!(
            repeated_index.capacity(selected),
            1
        );

        assert_eq!(
            repeated_index.selector_bits(selected),
            Some(0)
        );

        let repeated_target =
            vec![7u16; selected];

        let earliest: Vec<usize> =
            (1..=selected).collect();

        assert_eq!(
            repeated_index.rank(&repeated_target),
            Ok(Ranked {
                rank: 0,
                schedule: earliest.clone(),
            })
        );

        assert_eq!(
            repeated_index.unrank(selected, 0),
            Ok(Decoded {
                output: repeated_target,
                schedule: earliest,
            })
        );

        assert_eq!(
            repeated_index.unrank(selected, 1),
            Err(OutputRankError::RankOutOfRange)
        );

        large_checks += 1;
    }

    let central =
        unique_index.capacity(64);

    assert_eq!(
        central,
        23_951_146_041_928_082_866_135_587_776_380_551_750u128
    );

    assert_eq!(
        unique_index.selector_bits(64),
        Some(125)
    );

    assert_eq!(
        unique_index.unrank(64, u128::MAX),
        Err(OutputRankError::RankOutOfRange)
    );

    assert_eq!(
        repeated_index.rank(&[8u16]),
        Err(OutputRankError::UnreachableTarget)
    );

    assert_eq!(
        unique_index.capacity(MAX_HORIZON + 1),
        0
    );

    assert_eq!(
        unique_index.unrank(MAX_HORIZON + 1, 0),
        Err(OutputRankError::RankOutOfRange)
    );

    assert_eq!(
        addressability::MAX_HORIZON,
        MAX_HORIZON
    );

    assert_eq!(
        combinatorial::MAX_HORIZON,
        MAX_HORIZON
    );

    assert_eq!(large_checks, 129);

    println!("M82B_MAX_HORIZON={MAX_HORIZON}");
    println!("M82B_CENTRAL_CAPACITY={central}");
    println!("M82B_CENTRAL_SELECTOR_BITS=125");
    println!("M82B_LARGE_CAPACITY_CHECKS={large_checks}");
    println!("M82B_BOUNDARIES=PASS");
}

#[test]
fn production_prefix_oracle() {
    println!();

    let mut configurations = 0usize;
    let mut count_checks = 0usize;
    let mut rank_checks = 0usize;

    for recipe in RECIPES {
        for field in WaveBField::ALL {
            for seed in SEEDS {
                let stream = generate_prefix(
                    recipe,
                    field,
                    seed,
                    8,
                );

                let index =
                    OutputIndex::new(&stream).unwrap();

                let oracle =
                    exhaustive_oracle(&stream);

                for selected in 0..=8 {
                    let ranked_oracle =
                        rank_oracle(&oracle, selected);

                    let expected =
                        ranked_oracle.len() as u128;

                    assert_eq!(
                        index.capacity(selected),
                        expected
                    );

                    assert_eq!(
                        distinct_count(&stream, selected),
                        Ok(expected)
                    );

                    count_checks += 1;

                    for (target, ranked) in ranked_oracle {
                        assert_eq!(
                            index.rank(&target),
                            Ok(ranked.clone())
                        );

                        let decoded = index
                            .unrank(
                                selected,
                                ranked.rank,
                            )
                            .unwrap();

                        assert_eq!(
                            decoded.output,
                            target
                        );

                        assert_eq!(
                            decoded.schedule,
                            ranked.schedule
                        );

                        assert_eq!(
                            replay(
                                &stream,
                                &decoded.schedule,
                            ),
                            Some(target)
                        );

                        rank_checks += 1;
                    }

                    assert_eq!(
                        index.unrank(selected, expected),
                        Err(
                            OutputRankError::RankOutOfRange
                        )
                    );
                }

                let absent = (0u8..=8)
                    .map(|n| [n, 0, 0, 0, 0, 0])
                    .find(|pair| !stream.contains(pair))
                    .unwrap();

                assert_eq!(
                    index.rank(&[absent]),
                    Err(
                        OutputRankError::UnreachableTarget
                    )
                );

                configurations += 1;
            }
        }
    }

    assert_eq!(configurations, 72);
    assert_eq!(count_checks, 648);
    assert_eq!(rank_checks, 18432);

    println!("M82B_PREFIX_CONFIGURATIONS={configurations}");
    println!("M82B_PREFIX_COUNT_CHECKS={count_checks}");
    println!("M82B_PREFIX_RANK_CHECKS={rank_checks}");
    println!("M82B_PRODUCTION_PREFIX_ORACLE=PASS");
}

#[test]
fn production_matrix() {
    println!();

    let mut configurations = 0usize;
    let mut rows = 0usize;
    let mut reconstruction_checks = 0usize;
    let mut rank_probes = 0usize;
    let mut ordering_differences = 0usize;
    let mut collision_rows = 0usize;

    println!(
        "M82B_HEADER,recipe,field,seed,horizon,selected,\
         unique_pairs,schedules,distinct_outputs,schedule_bits,\
         output_bits,example_colex_rank,example_output_rank"
    );

    for recipe in RECIPES {
        for field in WaveBField::ALL {
            for seed in SEEDS {
                let source = generate_prefix(
                    recipe,
                    field,
                    seed,
                    MAX_HORIZON,
                );

                let decoder_source = generate_prefix(
                    recipe,
                    field,
                    seed,
                    MAX_HORIZON,
                );

                assert_eq!(source, decoder_source);

                let decoder_model =
                    ClosedForm::new(
                        recipe.recipe(),
                        seed,
                    )
                    .unwrap();

                configurations += 1;

                for horizon in HORIZONS {
                    let prefix =
                        &source[..horizon];

                    let encoder =
                        OutputIndex::new(prefix).unwrap();

                    let decoder = OutputIndex::new(
                        &decoder_source[..horizon]
                    )
                    .unwrap();

                    let colex =
                        Colex::new(horizon).unwrap();

                    let unique = prefix
                        .iter()
                        .copied()
                        .collect::<BTreeSet<_>>()
                        .len();

                    for selected in SELECTIONS {
                        if selected > horizon {
                            continue;
                        }

                        let schedules =
                            colex.capacity(selected)
                                .unwrap();

                        assert_eq!(
                            schedule_count(horizon, selected),
                            Ok(schedules)
                        );

                        let distinct =
                            encoder.capacity(selected);

                        assert_eq!(
                            distinct_count(prefix, selected),
                            Ok(distinct)
                        );

                        assert_eq!(
                            decoder.capacity(selected),
                            distinct
                        );

                        assert!(distinct <= schedules);

                        if distinct < schedules {
                            collision_rows += 1;
                        }

                        let schedule_bits =
                            colex.selector_bits(selected)
                                .unwrap();

                        let output_bits =
                            encoder.selector_bits(selected)
                                .unwrap();

                        assert_eq!(
                            selector_bits(distinct),
                            Some(output_bits)
                        );

                        assert!(
                            output_bits <= schedule_bits
                        );

                        let supplied: Vec<usize> =
                            if selected == 0 {
                                Vec::new()
                            } else {
                                (1..=selected)
                                    .map(|i| {
                                        i * horizon / selected
                                    })
                                    .collect()
                            };

                        let target =
                            replay(prefix, &supplied)
                                .unwrap();

                        let ranked =
                            encoder.rank(&target).unwrap();

                        assert_eq!(
                            canonical_schedule(
                                prefix,
                                &target,
                            ),
                            Some(ranked.schedule.clone())
                        );

                        let colex_rank =
                            colex.rank(&ranked.schedule)
                                .unwrap();

                        if colex_rank != ranked.rank {
                            ordering_differences += 1;
                        }

                        let decoded = decoder
                            .unrank(selected, ranked.rank)
                            .unwrap();

                        assert_eq!(
                            decoded.output,
                            target
                        );

                        assert_eq!(
                            decoded.schedule,
                            ranked.schedule
                        );

                        let direct: Vec<Pair> = decoded
                            .schedule
                            .iter()
                            .map(|&n| {
                                sample(
                                    &decoder_model,
                                    field,
                                    seed,
                                    n,
                                )
                            })
                            .collect();

                        assert_eq!(
                            direct,
                            decoded.output
                        );

                        reconstruction_checks += 1;

                        let mut probes =
                            BTreeSet::new();

                        probes.insert(0);
                        probes.insert(distinct / 2);
                        probes.insert(distinct - 1);

                        if distinct > 1 {
                            probes.insert(1);
                            probes.insert(distinct - 2);
                        }

                        for probe in probes {
                            let decoded = decoder
                                .unrank(selected, probe)
                                .unwrap();

                            assert_eq!(
                                encoder.rank(&decoded.output),
                                Ok(Ranked {
                                    rank: probe,
                                    schedule:
                                        decoded.schedule.clone(),
                                })
                            );

                            assert_eq!(
                                canonical_schedule(
                                    prefix,
                                    &decoded.output,
                                ),
                                Some(decoded.schedule.clone())
                            );

                            assert_eq!(
                                replay(
                                    prefix,
                                    &decoded.schedule,
                                ),
                                Some(decoded.output.clone())
                            );

                            let direct: Vec<Pair> = decoded
                                .schedule
                                .iter()
                                .map(|&n| {
                                    sample(
                                        &decoder_model,
                                        field,
                                        seed,
                                        n,
                                    )
                                })
                                .collect();

                            assert_eq!(
                                direct,
                                decoded.output
                            );

                            rank_probes += 1;
                        }

                        assert_eq!(
                            decoder.unrank(
                                selected,
                                distinct,
                            ),
                            Err(
                                OutputRankError::RankOutOfRange
                            )
                        );

                        println!(
                            "M82B_ROW,{},{},{:08x},{},{},{},{},{},{},{},{},{}",
                            recipe_name(recipe),
                            field.id(),
                            seed,
                            horizon,
                            selected,
                            unique,
                            schedules,
                            distinct,
                            schedule_bits,
                            output_bits,
                            colex_rank,
                            ranked.rank
                        );

                        rows += 1;
                    }
                }
            }
        }
    }

    assert_eq!(configurations, 72);
    assert_eq!(rows, 2088);
    assert_eq!(reconstruction_checks, 2088);
    assert_eq!(rank_probes, 8424);
    assert_eq!(collision_rows, 0);

    assert!(ordering_differences > 0);

    println!("M82B_CONFIGURATIONS={configurations}");
    println!("M82B_MATRIX_ROWS={rows}");
    println!("M82B_RECONSTRUCTION_CHECKS={reconstruction_checks}");
    println!("M82B_RANK_PROBES={rank_probes}");
    println!("M82B_MATRIX_COLLISION_ROWS={collision_rows}");
    println!("M82B_ORDERING_DIFFERENCE_ROWS={ordering_differences}");
    println!("M82B_PRODUCTION_MATRIX=PASS");
}
