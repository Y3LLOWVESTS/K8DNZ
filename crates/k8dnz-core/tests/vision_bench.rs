use std::hint::black_box;
use std::mem::size_of;
use std::num::NonZeroU64;
use std::time::Instant;

use k8dnz_core::vision::{VisionMachine, VisionRecipe};

use k8dnz_core::vision::math::{
    inverse_emissions, joint_seed_intervals, pair_for_rank, sampled_hue_period, ClosedForm,
    SeedConstraint, SequenceIndex,
};

use k8dnz_core::vision::math::descriptor::{
    decode_descriptor, encode_sequence, encode_timing, inspect_descriptor, RecipeId,
};

use k8dnz_core::vision::math::representation::timing_recipe;

const REPEATS: usize = 5;
const SEED: u32 = 0x12345678;

type Pair = [u8; 6];
type Emission = (u64, Pair);

fn nz(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).expect("positive emission index")
}

fn measure<T, F>(name: &str, operations: u64, mut operation: F) -> (T, u128)
where
    F: FnMut() -> T,
{
    assert!(operations > 0);

    // Untimed warm-up.
    black_box(operation());

    let mut samples = Vec::with_capacity(REPEATS);
    let mut last = None;

    for _ in 0..REPEATS {
        let start = Instant::now();

        let output = black_box(operation());

        let elapsed = start.elapsed().as_nanos();

        samples.push(elapsed);

        last = Some(output);
    }

    samples.sort_unstable();

    let median = samples[REPEATS / 2];

    println!(
        "BENCH name={} operations={} repeats={} \
         median_ns={} min_ns={} max_ns={} ns_per_op={}",
        name,
        operations,
        REPEATS,
        median,
        samples[0],
        samples[REPEATS - 1],
        median / u128::from(operations),
    );

    (last.expect("measured output exists"), median)
}

fn comparison(name: &str, baseline_ns: u128, mathematical_ns: u128) {
    let speedup_x1000 = baseline_ns.saturating_mul(1000) / mathematical_ns.max(1);

    println!(
        "COMPARE name={} baseline_ns={} \
         mathematical_ns={} speedup_x1000={}",
        name, baseline_ns, mathematical_ns, speedup_x1000,
    );
}

fn pair_at(model: &ClosedForm, index: u64) -> Pair {
    model
        .emission_at(nz(index))
        .unwrap()
        .unwrap()
        .event
        .pair()
        .unwrap()
        .to_bytes()
}

fn simulate(recipe: VisionRecipe, seed: u32, count: u64) -> Vec<Emission> {
    let mut machine = VisionMachine::new(recipe, seed).unwrap();

    let model = ClosedForm::new(recipe, seed).unwrap();

    let cycle_ticks = model.cycle_ticks().unwrap();

    let budget = cycle_ticks.checked_mul(count).unwrap();

    let mut output = Vec::with_capacity(usize::try_from(count).unwrap());

    for _ in 0..budget {
        let record = machine.step().unwrap();

        if let Some(pair) = record.event.pair() {
            output.push((record.tick, pair.to_bytes()));
        }
    }

    assert_eq!(output.len() as u64, count);

    assert_eq!(machine.emissions(), count);

    assert_eq!(machine.snapshot().tick, budget);

    output
}

fn generate_direct(recipe: VisionRecipe, seed: u32, count: u64) -> Vec<Emission> {
    let model = ClosedForm::new(recipe, seed).unwrap();

    let mut output = Vec::with_capacity(usize::try_from(count).unwrap());

    for n in 1..=count {
        let record = model.emission_at(nz(n)).unwrap().unwrap();

        output.push((record.tick, record.event.pair().unwrap().to_bytes()));
    }

    output
}

fn bench_generation(name: &str, recipe: VisionRecipe) {
    let count = 10_000u64;

    let model = ClosedForm::new(recipe, SEED).unwrap();

    let ticks = model.cycle_ticks().unwrap() * count;

    println!(
        "GENERATION recipe={} emissions={} ticks={}",
        name, count, ticks,
    );

    let (stepped, step_ns) = measure(&format!("{name}_state_machine"), count, || {
        simulate(black_box(recipe), black_box(SEED), black_box(count))
    });

    let (direct, direct_ns) = measure(&format!("{name}_closed_form"), count, || {
        generate_direct(black_box(recipe), black_box(SEED), black_box(count))
    });

    assert_eq!(stepped, direct);

    comparison(&format!("{name}_generation"), step_ns, direct_ns);

    let indices: Vec<u64> = (0..4096u64)
        .map(|i| 1_000_000_000 + i * 1_000_003)
        .collect();

    let (distant, _) = measure(
        &format!("{name}_distant_emissions"),
        indices.len() as u64,
        || {
            indices
                .iter()
                .map(|&n| pair_at(&model, black_box(n)))
                .collect::<Vec<_>>()
        },
    );

    let period = sampled_hue_period(nz(model.cycle_ticks().unwrap()));

    for (&index, &pair) in indices.iter().zip(distant.iter()) {
        let equivalent = (index - 1) % period + 1;

        assert_eq!(pair, pair_at(&model, equivalent),);
    }

    println!(
        "VERIFY generation={} exact=true \
         distant_indices={}",
        name,
        indices.len(),
    );
}

fn bench_inverse(name: &str, recipe: VisionRecipe) {
    let model = ClosedForm::new(recipe, SEED).unwrap();

    let period = sampled_hue_period(nz(model.cycle_ticks().unwrap()));

    // Deterministic targets distributed across
    // the complete 1530-pair alphabet.
    let targets: Vec<Pair> = (0..128u16)
        .map(|i| pair_for_rank((i * 11) % 1530).unwrap())
        .collect();

    let (scanned, scan_ns) = measure(
        &format!("{name}_inverse_scan"),
        targets.len() as u64,
        || {
            targets
                .iter()
                .map(|&target| {
                    let mut indices = Vec::new();

                    for n in 1..=period {
                        if pair_at(&model, n) == black_box(target) {
                            indices.push(n);
                        }
                    }

                    indices
                })
                .collect::<Vec<_>>()
        },
    );

    let (solved, inverse_ns) = measure(
        &format!("{name}_inverse_modular"),
        targets.len() as u64,
        || {
            targets
                .iter()
                .map(|&target| {
                    let report =
                        inverse_emissions(black_box(recipe), black_box(SEED), black_box(target))
                            .unwrap()
                            .unwrap();

                    assert_eq!(report.period, period,);

                    report.indices
                })
                .collect::<Vec<_>>()
        },
    );

    assert_eq!(scanned, solved);

    let matching_indices: usize = solved.iter().map(Vec::len).sum();

    let reachable_targets = solved.iter().filter(|indices| !indices.is_empty()).count();

    comparison(&format!("{name}_inverse"), scan_ns, inverse_ns);

    println!(
        "VERIFY inverse={} exact=true period={} \
         queries={} scanned_candidates={} \
         reachable_targets={} matching_indices={}",
        name,
        period,
        targets.len(),
        period * targets.len() as u64,
        reachable_targets,
        matching_indices,
    );
}

fn bench_joint_seed(name: &str, recipe: VisionRecipe, constraint_count: u64) {
    let source = ClosedForm::new(recipe, SEED).unwrap();

    let constraints: Vec<SeedConstraint> = (1..=constraint_count)
        .map(|n| SeedConstraint {
            index: nz(n),
            pair: pair_at(&source, n),
        })
        .collect();

    // A bounded, reproducible verification grid.
    // This is not an exhaustive 2^32-seed search.
    let mut candidates: Vec<u32> = (0..4096u32).map(|i| i << 20).collect();

    candidates.extend_from_slice(&[SEED.wrapping_sub(1), SEED, SEED.wrapping_add(1), u32::MAX]);

    candidates.sort_unstable();
    candidates.dedup();

    let (scanned, scan_ns) = measure(
        &format!("{name}_joint_grid_scan"),
        candidates.len() as u64,
        || {
            candidates
                .iter()
                .copied()
                .filter(|&seed| {
                    let model = ClosedForm::new(recipe, black_box(seed)).unwrap();

                    constraints.iter().all(|constraint| {
                        pair_at(&model, constraint.index.get()) == constraint.pair
                    })
                })
                .collect::<Vec<_>>()
        },
    );

    let (solved, interval_ns) = measure(
        &format!("{name}_joint_intersection_grid"),
        candidates.len() as u64,
        || {
            let report = joint_seed_intervals(recipe, black_box(&constraints))
                .unwrap()
                .unwrap();

            candidates
                .iter()
                .copied()
                .filter(|&seed| report.contains(black_box(seed)))
                .collect::<Vec<_>>()
        },
    );

    assert_eq!(scanned, solved);

    let report = joint_seed_intervals(recipe, &constraints).unwrap().unwrap();

    assert!(report.contains(SEED));
    assert!(solved.contains(&SEED));

    let witness = report.witness_seed().unwrap();

    let witness_model = ClosedForm::new(recipe, witness).unwrap();

    for constraint in &constraints {
        assert_eq!(
            pair_at(&witness_model, constraint.index.get(),),
            constraint.pair,
        );
    }

    comparison(&format!("{name}_joint_grid"), scan_ns, interval_ns);

    println!(
        "VERIFY joint={} exact_on_grid=true \
         constraints={} grid_candidates={} \
         matching_grid_seeds={} \
         exact_domain_seed_count={} spans={}",
        name,
        constraints.len(),
        candidates.len(),
        solved.len(),
        report.total_seeds(),
        report.spans().len(),
    );
}

fn bench_sequence(name: &str, recipe: VisionRecipe, length: u64, query_count: u64) {
    let (_, _) = measure(&format!("{name}_sequence_index_build"), 1, || {
        SequenceIndex::new(black_box(recipe), black_box(length))
            .unwrap()
            .unwrap()
    });

    let index = SequenceIndex::new(recipe, length).unwrap().unwrap();

    let count = index.sequence_count();

    let selectors: Vec<u64> = (0..query_count)
        .map(|i| (i * 2_654_435_761u64) % count)
        .collect();

    let (seeds, _) = measure(&format!("{name}_sequence_unrank"), query_count, || {
        selectors
            .iter()
            .map(|&selector| index.seed_for_rank(black_box(selector)).unwrap())
            .collect::<Vec<_>>()
    });

    let (ranks, _) = measure(&format!("{name}_sequence_rank"), query_count, || {
        seeds
            .iter()
            .map(|&seed| index.rank_for_seed(black_box(seed)))
            .collect::<Vec<_>>()
    });

    assert_eq!(selectors, ranks);

    for (&selector, &seed) in selectors.iter().zip(seeds.iter()).take(32) {
        let canonical = index.model_for_rank(selector).unwrap().unwrap();

        let original = ClosedForm::new(recipe, seed).unwrap();

        for n in [1, length, length + 1] {
            assert_eq!(pair_at(&canonical, n), pair_at(&original, n),);
        }
    }

    let base_bytes = index.boundary_class_count() * size_of::<u32>();

    println!(
        "VERIFY sequence={} exact=true \
         length={} selectors={} selector_bits={} \
         queries={} boundary_classes={} \
         logical_base_bytes={} \
         inline_index_bytes={}",
        name,
        length,
        count,
        index.selector_bits(),
        query_count,
        index.boundary_class_count(),
        base_bytes,
        size_of::<SequenceIndex>(),
    );
}

fn bench_descriptors() {
    for (name, recipe) in [
        ("fixed", RecipeId::FixedV1),
        ("shifted", RecipeId::ShiftedV1),
    ] {
        let model = ClosedForm::new(recipe.recipe(), SEED).unwrap();

        let count = 4096u64;

        let mut input = Vec::new();

        for n in 1..=count {
            input.extend_from_slice(&pair_at(&model, n));
        }

        let (encoded, _) = measure(&format!("{name}_descriptor_encode"), count, || {
            encode_sequence(recipe, black_box(&input)).unwrap()
        });

        let (decoded, _) = measure(&format!("{name}_descriptor_decode"), count, || {
            decode_descriptor(black_box(&encoded), input.len() as u64).unwrap()
        });

        assert_eq!(decoded, input);

        let ledger = inspect_descriptor(&encoded).unwrap();

        assert_eq!(ledger.total_bits(), encoded.len() as u128 * 8,);

        println!(
            "VERIFY descriptor={} exact=true \
             source_bytes={} descriptor_bytes={} \
             accounted_bits={}",
            name,
            input.len(),
            encoded.len(),
            ledger.total_bits(),
        );
    }

    // Deterministic arbitrary-byte fixture.
    // Not a compression benchmark or random source.
    let mut state = SEED;
    let mut input = Vec::with_capacity(4096);

    for _ in 0..4096 {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;

        input.push(state as u8);
    }

    let (encoded, _) = measure("timing_descriptor_encode", input.len() as u64, || {
        encode_timing(black_box(&input)).unwrap()
    });

    let (decoded, _) = measure("timing_descriptor_decode", input.len() as u64, || {
        decode_descriptor(black_box(&encoded), input.len() as u64).unwrap()
    });

    assert_eq!(decoded, input);

    let ledger = inspect_descriptor(&encoded).unwrap();

    assert_eq!(ledger.total_bits(), encoded.len() as u128 * 8,);

    println!(
        "VERIFY descriptor=timing exact=true \
         source_bytes={} descriptor_bytes={} \
         accounted_bits={}",
        input.len(),
        encoded.len(),
        ledger.total_bits(),
    );
}

#[test]
#[ignore = "explicit release-mode benchmark"]
fn vision_m6_benchmark() {
    assert!(!cfg!(debug_assertions), "run this benchmark with --release",);

    println!("M6_BENCHMARK_BEGIN");
    println!("seed={SEED}");
    println!("repeats={REPEATS}");
    println!("arch={}", std::env::consts::ARCH);
    println!("os={}", std::env::consts::OS);

    let fixed = VisionRecipe::fixed_v1();

    let shifted = timing_recipe();

    bench_generation("fixed", fixed);
    bench_generation("shifted", shifted);

    bench_inverse("fixed", fixed);
    bench_inverse("shifted", shifted);

    bench_joint_seed("fixed", fixed, 8);
    bench_joint_seed("shifted", shifted, 16);

    bench_sequence("fixed", fixed, 8, 4096);
    bench_sequence("shifted", shifted, 2048, 256);

    bench_descriptors();

    println!("M6_BENCHMARK_COMPLETE");
}
