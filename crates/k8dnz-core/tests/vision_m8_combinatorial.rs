#[path = "../../../docs/vision-evidence-m8/m8.1/addressability.rs"]
mod addressability;

#[path = "../../../docs/vision-evidence-m8/m8.2a/combinatorial.rs"]
mod combinatorial;

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use addressability::{
    canonical_schedule, distinct_count, replay,
    schedule_count, selector_bits,
};

use combinatorial::{Colex, RankError, MAX_HORIZON};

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
    let n = NonZeroU64::new(index as u64).unwrap();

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
        .expect("expected authorized landing color")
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

fn reconstruct_from_rank(
    recipe: RecipeId,
    field: WaveBField,
    seed: u32,
    horizon: usize,
    selected: usize,
    rank: u128,
) -> Result<Vec<Pair>, RankError> {
    let index = Colex::new(horizon)?;

    let schedule = index.unrank(selected, rank)?;

    let model =
        ClosedForm::new(recipe.recipe(), seed).unwrap();

    Ok(schedule
        .into_iter()
        .map(|n| sample(&model, field, seed, n))
        .collect())
}

#[test]
fn known_vectors_and_collision_control() {
    println!();

    let index = Colex::new(8).unwrap();

    assert_eq!(index.capacity(3), Ok(56));
    assert_eq!(index.selector_bits(3), Ok(6));

    assert_eq!(
        index.rank(&[1, 2, 3]),
        Ok(0)
    );

    assert_eq!(
        index.rank(&[2, 5, 7]),
        Ok(27)
    );

    assert_eq!(
        index.unrank(3, 27),
        Ok(vec![2, 5, 7])
    );

    assert_eq!(
        index.rank(&[6, 7, 8]),
        Ok(55)
    );

    assert_eq!(
        index.unrank(3, 55),
        Ok(vec![6, 7, 8])
    );

    let repeated = b"ABAB";

    let small = Colex::new(repeated.len()).unwrap();

    let first = [1, 2];
    let second = [3, 4];

    assert_ne!(
        small.rank(&first).unwrap(),
        small.rank(&second).unwrap()
    );

    assert_eq!(
        replay(repeated, &first),
        replay(repeated, &second)
    );

    assert_eq!(small.capacity(2), Ok(6));

    assert_eq!(
        distinct_count(repeated, 2),
        Ok(4)
    );

    assert_eq!(
        canonical_schedule(repeated, b"AB"),
        Some(vec![1, 2])
    );

    println!("M82A_KNOWN_VECTORS=PASS");
    println!("M82A_COLLISION_CONTROL=PASS");
}

#[test]
fn exhaustive_mask_oracle() {
    println!();

    let mut checks = 0usize;
    let mut capacities = 0usize;

    for horizon in 0..=16 {
        let index = Colex::new(horizon).unwrap();

        let mut next_rank = vec![0u128; horizon + 1];

        for mask in 0u32..(1u32 << horizon) {
            let schedule: Vec<usize> = (0..horizon)
                .filter(|&i| mask & (1u32 << i) != 0)
                .map(|i| i + 1)
                .collect();

            let selected = schedule.len();
            let expected = next_rank[selected];

            assert_eq!(
                index.rank(&schedule),
                Ok(expected),
                "horizon={horizon}, mask={mask}"
            );

            assert_eq!(
                index.unrank(selected, expected),
                Ok(schedule),
                "horizon={horizon}, mask={mask}"
            );

            next_rank[selected] += 1;
            checks += 1;
        }

        for selected in 0..=horizon {
            assert_eq!(
                index.capacity(selected),
                Ok(next_rank[selected])
            );

            assert_eq!(
                index.capacity(selected).unwrap(),
                schedule_count(horizon, selected).unwrap()
            );

            assert_eq!(
                index.unrank(selected, next_rank[selected]),
                Err(RankError::RankOutOfRange)
            );

            capacities += 1;
        }
    }

    assert_eq!(checks, 131071);
    assert_eq!(capacities, 153);

    println!("M82A_EXHAUSTIVE_SCHEDULES={checks}");
    println!("M82A_EXHAUSTIVE_CAPACITIES={capacities}");
    println!("M82A_EXHAUSTIVE_ORACLE=PASS");
}

#[test]
fn boundaries_and_invalid_inputs() {
    println!();

    assert_eq!(
        Colex::new(MAX_HORIZON + 1).err(),
        Some(RankError::UnsupportedHorizon)
    );

    let zero = Colex::new(0).unwrap();

    assert_eq!(zero.capacity(0), Ok(1));
    assert_eq!(zero.selector_bits(0), Ok(0));
    assert_eq!(zero.rank(&[]), Ok(0));
    assert_eq!(zero.unrank(0, 0), Ok(Vec::new()));

    assert_eq!(
        zero.unrank(0, 1),
        Err(RankError::RankOutOfRange)
    );

    assert_eq!(
        zero.capacity(1),
        Err(RankError::InvalidSelection)
    );

    let small = Colex::new(8).unwrap();

    assert_eq!(
        small.rank(&[0]),
        Err(RankError::InvalidSchedule)
    );

    assert_eq!(
        small.rank(&[9]),
        Err(RankError::InvalidSchedule)
    );

    assert_eq!(
        small.rank(&[2, 2]),
        Err(RankError::InvalidSchedule)
    );

    assert_eq!(
        small.rank(&[4, 3]),
        Err(RankError::InvalidSchedule)
    );

    assert_eq!(
        small.rank(&[1; 9]),
        Err(RankError::InvalidSelection)
    );

    assert_eq!(
        small.unrank(9, 0),
        Err(RankError::InvalidSelection)
    );

    assert_eq!(
        small.unrank(3, 56),
        Err(RankError::RankOutOfRange)
    );

    assert_eq!(
        small.unrank(3, u128::MAX),
        Err(RankError::RankOutOfRange)
    );

    let full = Colex::new(MAX_HORIZON).unwrap();

    let mut large_checks = 0usize;

    for selected in 0..=MAX_HORIZON {
        let capacity = full.capacity(selected).unwrap();

        assert_eq!(
            capacity,
            schedule_count(MAX_HORIZON, selected).unwrap()
        );

        assert_eq!(
            full.selector_bits(selected).unwrap(),
            selector_bits(capacity).unwrap()
        );

        let first: Vec<usize> =
            (1..=selected).collect();

        let last: Vec<usize> =
            (MAX_HORIZON - selected + 1..=MAX_HORIZON)
                .collect();

        assert_eq!(full.rank(&first), Ok(0));

        assert_eq!(
            full.rank(&last),
            Ok(capacity - 1)
        );

        assert_eq!(
            full.unrank(selected, 0),
            Ok(first)
        );

        assert_eq!(
            full.unrank(selected, capacity - 1),
            Ok(last)
        );

        let middle = capacity / 2;

        let recovered =
            full.unrank(selected, middle).unwrap();

        assert_eq!(
            full.rank(&recovered),
            Ok(middle)
        );

        assert_eq!(
            full.unrank(selected, capacity),
            Err(RankError::RankOutOfRange)
        );

        large_checks += 1;
    }

    let central = full.capacity(64).unwrap();

    assert_eq!(
        central,
        23_951_146_041_928_082_866_135_587_776_380_551_750u128
    );

    assert_eq!(full.selector_bits(64), Ok(125));

    assert_eq!(large_checks, 129);

    println!("M82A_MAX_HORIZON={MAX_HORIZON}");
    println!("M82A_CENTRAL_CAPACITY={central}");
    println!("M82A_CENTRAL_SELECTOR_BITS=125");
    println!("M82A_LARGE_CAPACITY_CHECKS={large_checks}");
    println!("M82A_BOUNDARIES=PASS");
}

#[test]
fn production_matrix() {
    println!();

    let mut rows = 0usize;
    let mut configurations = 0usize;
    let mut reconstruction_checks = 0usize;
    let mut rank_probes = 0usize;

    println!(
        "M82A_HEADER,recipe,field,seed,horizon,selected,\
         unique_pairs,schedules,distinct_outputs,schedule_bits"
    );

    for recipe in RECIPES {
        for field in WaveBField::ALL {
            for seed in SEEDS {
                let stream = generate_prefix(
                    recipe,
                    field,
                    seed,
                    MAX_HORIZON,
                );

                configurations += 1;

                for horizon in HORIZONS {
                    let prefix = &stream[..horizon];

                    let index = Colex::new(horizon).unwrap();

                    let unique = prefix
                        .iter()
                        .copied()
                        .collect::<BTreeSet<_>>()
                        .len();

                    assert_eq!(
                        unique,
                        horizon,
                        "recipe={}, field={}, seed={seed:08x}",
                        recipe_name(recipe),
                        field.id()
                    );

                    for selected in SELECTIONS {
                        if selected > horizon {
                            continue;
                        }

                        let capacity =
                            index.capacity(selected).unwrap();

                        let distinct =
                            distinct_count(prefix, selected)
                                .unwrap();

                        assert_eq!(
                            capacity,
                            schedule_count(horizon, selected)
                                .unwrap()
                        );

                        assert_eq!(capacity, distinct);

                        let bits =
                            index.selector_bits(selected)
                                .unwrap();

                        assert_eq!(
                            bits,
                            selector_bits(distinct).unwrap()
                        );

                        let schedule: Vec<usize> =
                            if selected == 0 {
                                Vec::new()
                            } else {
                                (1..=selected)
                                    .map(|i| i * horizon / selected)
                                    .collect()
                            };

                        let target =
                            replay(prefix, &schedule).unwrap();

                        assert_eq!(
                            canonical_schedule(prefix, &target),
                            Some(schedule.clone())
                        );

                        let rank =
                            index.rank(&schedule).unwrap();

                        assert_eq!(
                            index.unrank(selected, rank),
                            Ok(schedule)
                        );

                        let recovered = reconstruct_from_rank(
                            recipe,
                            field,
                            seed,
                            horizon,
                            selected,
                            rank,
                        )
                        .unwrap();

                        assert_eq!(recovered, target);

                        reconstruction_checks += 1;

                        let mut probes = BTreeSet::new();

                        probes.insert(0);
                        probes.insert(capacity / 2);
                        probes.insert(capacity - 1);

                        if capacity > 1 {
                            probes.insert(1);
                            probes.insert(capacity - 2);
                        }

                        for probe in probes {
                            let decoded = index
                                .unrank(selected, probe)
                                .unwrap();

                            assert_eq!(
                                index.rank(&decoded),
                                Ok(probe)
                            );

                            let expected =
                                replay(prefix, &decoded).unwrap();

                            let actual = reconstruct_from_rank(
                                recipe,
                                field,
                                seed,
                                horizon,
                                selected,
                                probe,
                            )
                            .unwrap();

                            assert_eq!(actual, expected);

                            rank_probes += 1;
                        }

                        assert_eq!(
                            index.unrank(selected, capacity),
                            Err(RankError::RankOutOfRange)
                        );

                        println!(
                            "M82A_ROW,{},{},{:08x},{},{},{},{},{},{}",
                            recipe_name(recipe),
                            field.id(),
                            seed,
                            horizon,
                            selected,
                            unique,
                            capacity,
                            distinct,
                            bits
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

    assert!(rank_probes > rows);

    println!("M82A_CONFIGURATIONS={configurations}");
    println!("M82A_MATRIX_ROWS={rows}");
    println!("M82A_RECONSTRUCTION_CHECKS={reconstruction_checks}");
    println!("M82A_RANK_PROBES={rank_probes}");
    println!("M82A_PRODUCTION_MATRIX=PASS");
}
