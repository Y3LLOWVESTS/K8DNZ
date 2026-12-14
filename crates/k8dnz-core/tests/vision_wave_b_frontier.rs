use std::collections::BTreeSet;
use std::num::NonZeroU64;

use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::math::{wave_b_seed_constraints, ClosedForm, WaveObservation};
use k8dnz_core::vision::wave_b_field::WaveBField;

const L: i64 = 65_536;
const M: i64 = 32_768;
const K: i64 = 1_530;
const T: u64 = 255;

const SEEDS: [u32; 12] = [
    0,
    1,
    0x0000_4000,
    0x0000_8000,
    0x1234_5678,
    0xabcd_ef01,
    u32::MAX,
    0x8000_8000,
    0x000d_0008,
    0x000d_0009,
    0x0011_0004,
    0x0012_0004,
];

const SCHEDULES: &str =
    include_str!("../../../docs/vision-evidence-m7j/m7j4/certified-schedules.csv");

const FRONTIER: &str = include_str!("../../../docs/vision-evidence-m7j/m7j4/frontier-bounds.csv");

#[derive(Debug)]
struct Schedule {
    beta: i64,
    budget: usize,
    deadline: u64,
    pulse_spread: i64,
    indices: Vec<u64>,
}

fn pulse(n: u64) -> i64 {
    let r = ((n % L as u64) * T % L as u64) as i64;

    (r - M).min(L - r).max(0)
}

fn read_schedules() -> Vec<Schedule> {
    let mut keys = BTreeSet::new();

    let schedules: Vec<Schedule> = SCHEDULES
        .lines()
        .skip(1)
        .map(|line| {
            let p: Vec<&str> = line.split(',').collect();

            assert_eq!(p.len(), 6);

            let beta: i64 = p[0].parse().unwrap();

            let budget: usize = p[1].parse().unwrap();

            let actual: usize = p[2].parse().unwrap();

            let deadline: u64 = p[3].parse().unwrap();

            let pulse_spread: i64 = p[4].parse().unwrap();

            let indices: Vec<u64> = p[5].split(';').map(|x| x.parse().unwrap()).collect();

            assert!(beta == 2 || beta == 7);
            assert!(actual >= 43);
            assert!(actual <= budget);
            assert_eq!(actual, indices.len());

            assert!(indices.iter().all(|&n| n > 0 && n <= 65_536));

            assert!(indices.windows(2).all(|w| w[0] < w[1]));

            assert_eq!(indices.last(), Some(&deadline));

            let lo = indices.iter().map(|&n| pulse(n)).min().unwrap();

            let hi = indices.iter().map(|&n| pulse(n)).max().unwrap();

            assert_eq!(hi - lo, pulse_spread);
            assert!(pulse_spread > 84);

            assert!(keys.insert((beta, budget)));

            Schedule {
                beta,
                budget,
                deadline,
                pulse_spread,
                indices,
            }
        })
        .collect();

    assert_eq!(schedules.len(), 28);

    let expected: BTreeSet<(i64, usize)> = (43..=58)
        .map(|b| (2, b))
        .chain((43..=54).map(|b| (7, b)))
        .collect();

    assert_eq!(keys, expected);

    schedules
}

fn palette(rank: i64) -> [u8; 3] {
    assert!((0..K).contains(&rank));

    let sector = rank / 255;
    let up = (rank % 255) as u8;
    let down = 255 - up;

    match sector {
        0 => [255, up, 0],
        1 => [down, 255, 0],
        2 => [0, 255, up],
        3 => [0, down, 255],
        4 => [up, 0, 255],
        5 => [255, 0, down],
        _ => unreachable!(),
    }
}

fn quantized_color(z: i64) -> [u8; 3] {
    palette(K * z.rem_euclid(L) / L)
}

fn independent_pair(beta: i64, seed: u32, n: u64) -> [u8; 6] {
    let u = (seed >> 16) as i64;
    let v = (seed & 0xffff) as i64;

    let branch = u >> 15;

    let x = (u + v).rem_euclid(L);
    let y = (u - v).rem_euclid(L);

    assert_eq!(x % 2, y % 2);

    let r = ((n % L as u64) * T % L as u64) as i64;

    let wave = r.min(L - r);
    let branch_shift = branch * pulse(n);

    let da = L / 4 + 80 * r + beta * wave + branch_shift;

    let dc = 3 * L / 4 + 80 * r - beta * wave + branch_shift;

    let a = quantized_color(x + da);
    let c = quantized_color(y + dc);

    [a[0], a[1], a[2], c[0], c[1], c[2]]
}

#[test]
fn frontier_metadata_matches_certified_schedules() {
    let schedules = read_schedules();

    let mut rows = 0usize;
    let mut exact = 0usize;

    for line in FRONTIER.lines().skip(1) {
        let p: Vec<&str> = line.split(',').collect();

        assert_eq!(p.len(), 10);

        let beta: i64 = p[0].parse().unwrap();
        let budget: usize = p[1].parse().unwrap();

        let lower: u64 = p[2].parse().unwrap();
        let upper: u64 = p[3].parse().unwrap();

        let lower_tick: u64 = p[4].parse().unwrap();
        let upper_tick: u64 = p[5].parse().unwrap();

        let actual: usize = p[6].parse().unwrap();

        let previous_lower: u64 = p[7].parse().unwrap();

        let previous_upper: u64 = p[8].parse().unwrap();

        let schedule = schedules
            .iter()
            .find(|s| s.beta == beta && s.budget == budget)
            .unwrap();

        assert_eq!(schedule.indices.len(), actual);
        assert_eq!(schedule.deadline, upper);

        assert!(previous_lower <= lower);
        assert!(lower <= upper);
        assert!(upper <= previous_upper);

        assert_eq!(lower_tick, lower * T);
        assert_eq!(upper_tick, upper * T);

        if lower == upper {
            assert_eq!(p[9], "EXACT");
            assert_eq!(upper, 129);

            assert!((beta == 2 && budget == 58) || (beta == 7 && budget == 54));

            exact += 1;
        } else {
            assert_eq!(p[9], "BOUNDED");
        }

        rows += 1;
    }

    assert_eq!(rows, 28);
    assert_eq!(exact, 2);

    println!("M7J5_FRONTIER_METADATA_ROWS={rows}");
    println!("M7J5_EXACT_FRONTIER_ROWS={exact}");
    println!("M7J5_FRONTIER_METADATA=PASS");
}

#[test]
fn certified_frontier_recovers_original_seeds() {
    let schedules = read_schedules();
    let recipe = RecipeId::ShiftedV1;

    let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

    assert_eq!(model.cycle_ticks(), Some(T));

    let mut recoveries = 0usize;
    let mut pair_checks = 0usize;
    let mut alias_checks = 0usize;
    let mut order_checks = 0usize;

    for schedule in &schedules {
        let field = match schedule.beta {
            2 => WaveBField::Modulated2,
            7 => WaveBField::Modulated7,
            _ => unreachable!(),
        };

        for seed in SEEDS {
            let observations: Vec<WaveObservation> = schedule
                .indices
                .iter()
                .map(|&n| {
                    let emission = NonZeroU64::new(n).unwrap();

                    let record = model.emission_at(emission).unwrap().unwrap();

                    let actual = field.sample_landing(&record, seed).unwrap().to_bytes();

                    let expected = independent_pair(schedule.beta, seed, n);

                    assert_eq!(
                        actual, expected,
                        "beta={} budget={} seed={seed:08x} n={n}",
                        schedule.beta, schedule.budget,
                    );

                    pair_checks += 1;

                    WaveObservation {
                        emission,
                        pair: actual,
                    }
                })
                .collect();

            let recovered = wave_b_seed_constraints(recipe, field, &observations).unwrap();

            assert_eq!(
                recovered.seed_count(),
                1,
                "beta={} budget={} seed={seed:08x}",
                schedule.beta,
                schedule.budget,
            );

            assert!(recovered.contains(seed));

            assert_eq!(recovered.representative_seed(), Some(seed));

            assert!(!recovered.contains(seed ^ 0x8000_8000));

            alias_checks += 1;

            let mut reordered = observations.clone();

            reordered.reverse();

            reordered.push(observations[0]);

            let reordered_result = wave_b_seed_constraints(recipe, field, &reordered).unwrap();

            assert_eq!(reordered_result, recovered);

            order_checks += 1;
            recoveries += 1;
        }

        println!(
            "CERTIFICATE beta={} budget={} readings={} deadline={} pulse_spread={} seeds=12 result=PASS",
            schedule.beta,
            schedule.budget,
            schedule.indices.len(),
            schedule.deadline,
            schedule.pulse_spread,
        );
    }

    assert_eq!(recoveries, 336);
    assert_eq!(pair_checks, 16_608);
    assert_eq!(alias_checks, 336);
    assert_eq!(order_checks, 336);

    println!("M7J5_SEED_RECOVERIES={recoveries}");
    println!("M7J5_RGB_PAIR_CHECKS={pair_checks}");
    println!("M7J5_ALIAS_REJECTIONS={alias_checks}");
    println!("M7J5_ORDER_DUPLICATE_CHECKS={order_checks}");
    println!("M7J5_API_RECOVERY=PASS");
}
