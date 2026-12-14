use std::num::NonZeroU64;

use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::math::{wave_b_seed_constraints, ClosedForm, WaveObservation};
use k8dnz_core::vision::wave_b_field::WaveBField;

const L: usize = 65536;
const M: usize = 32768;
const K: usize = 1530;
const ALIAS: u32 = 0x80008000;

const SEEDS: [u32; 12] = [
    0,
    1,
    0x00004000,
    0x00008000,
    0x12345678,
    0xabcdef01,
    u32::MAX,
    0x80008000,
    0x000d0008,
    0x000d0009,
    0x00110004,
    0x00120004,
];

struct Case {
    name: &'static str,
    recipe: RecipeId,
    field: WaveBField,
    ticks: u64,
    times: Vec<u64>,
    expected_a: (usize, usize),
    expected_c: (usize, usize),
}

fn flexible(origin: i64, stride: i64) -> Vec<u64> {
    let mut times: Vec<u64> = (1..=42)
        .map(|i| {
            let r = (origin + i * stride).rem_euclid(M as i64);
            let n = (-257 * r).rem_euclid(L as i64);

            if n == 0 {
                L as u64
            } else {
                n as u64
            }
        })
        .collect();

    times.push(513);
    times.sort_unstable();
    times
}

fn cases() -> Vec<Case> {
    use RecipeId::{FixedV1, ShiftedV1};
    use WaveBField::{Modulated2, Modulated7};

    vec![
        Case {
            name: "fixed-b2-2",
            recipe: FixedV1,
            field: Modulated2,
            ticks: 256,
            times: (1..=64).chain([129]).collect(),
            expected_a: (65536, 1),
            expected_c: (65536, 1),
        },
        Case {
            name: "fixed-b2-7",
            recipe: FixedV1,
            field: Modulated7,
            ticks: 256,
            times: (1..=127).step_by(2).chain([129]).collect(),
            expected_a: (65536, 1),
            expected_c: (65536, 1),
        },
        Case {
            name: "shifted-b2-2-deadline",
            recipe: ShiftedV1,
            field: Modulated2,
            ticks: 255,
            times: (1..=57).chain([129]).collect(),
            expected_a: (65336, 2),
            expected_c: (65536, 1),
        },
        Case {
            name: "shifted-b2-7-deadline",
            recipe: ShiftedV1,
            field: Modulated7,
            ticks: 255,
            times: (1..=53).chain([129]).collect(),
            expected_a: (62576, 2),
            expected_c: (65536, 1),
        },
        Case {
            name: "shifted-b2-2-flexible",
            recipe: ShiftedV1,
            field: Modulated2,
            ticks: 255,
            times: flexible(12753, 23969),
            expected_a: (52472, 2),
            expected_c: (65536, 1),
        },
        Case {
            name: "shifted-b2-7-flexible",
            recipe: ShiftedV1,
            field: Modulated7,
            ticks: 255,
            times: flexible(9569, 17743),
            expected_a: (47944, 2),
            expected_c: (65536, 1),
        },
    ]
}

fn residue(ticks: u64, n: u64) -> i64 {
    (ticks.checked_mul(n).unwrap() % L as u64) as i64
}

fn pulse(ticks: u64, n: u64) -> i64 {
    let r = residue(ticks, n);
    (r - M as i64).max(0).min(L as i64 - r)
}

fn offset(ticks: u64, beta: i64, bit: u32, side: usize, n: u64) -> usize {
    let r = residue(ticks, n);
    let w = r.min(L as i64 - r);
    let p = i64::from(bit) * pulse(ticks, n);

    let d = if side == 0 {
        16384 + 80 * r + beta * w + p
    } else {
        49152 + 80 * r - beta * w + p
    };

    d.rem_euclid(L as i64) as usize
}

fn boundaries(case: &Case, bit: u32, side: usize, times: &[u64]) -> Vec<u16> {
    let mut counts = vec![0u16; L];

    for &n in times {
        let d = offset(case.ticks, case.field.beta(), bit, side, n);

        for rank in 0..K {
            let boundary = (rank * L + K - 1) / K;
            let x = (boundary + L - d) % L;
            counts[x] += 1;
        }
    }

    counts
}

fn partition(counts: &[u16]) -> (usize, usize) {
    let starts: Vec<usize> = counts
        .iter()
        .enumerate()
        .filter_map(|(x, &count)| if count > 0 { Some(x) } else { None })
        .collect();

    if starts.is_empty() {
        return (1, L);
    }

    let mut widest = starts[0] + L - starts[starts.len() - 1];

    for pair in starts.windows(2) {
        widest = widest.max(pair[1] - pair[0]);
    }

    (starts.len(), widest)
}

fn observation(model: &ClosedForm, field: WaveBField, seed: u32, n: u64) -> WaveObservation {
    let emission = NonZeroU64::new(n).unwrap();
    let record = model.emission_at(emission).unwrap().unwrap();
    let pair = field.sample_landing(&record, seed).unwrap().to_bytes();

    WaveObservation { emission, pair }
}

fn observe(case: &Case, model: &ClosedForm, seed: u32, times: &[u64]) -> Vec<WaveObservation> {
    times
        .iter()
        .map(|&n| observation(model, case.field, seed, n))
        .collect()
}

fn rgb(rank: usize) -> [u8; 3] {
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

fn oracle_pair(case: &Case, seed: u32, n: u64) -> [u8; 6] {
    let u = (seed >> 16) as i64;
    let v = (seed & 0xffff) as i64;
    let bit = seed >> 31;

    let x = (u + v).rem_euclid(L as i64) as usize;
    let y = (u - v).rem_euclid(L as i64) as usize;

    let da = offset(case.ticks, case.field.beta(), bit, 0, n);
    let dc = offset(case.ticks, case.field.beta(), bit, 1, n);

    let a = rgb(K * ((x + da) % L) / L);
    let c = rgb(K * ((y + dc) % L) / L);

    [a[0], a[1], a[2], c[0], c[1], c[2]]
}

fn seed_from_xy(x: usize, y: usize, bit: u32) -> u32 {
    assert_eq!(x % 2, y % 2);

    let x = x as i64;
    let y = y as i64;

    let u = ((x + y) / 2).rem_euclid(L as i64) as u32;
    let v = ((x - y) / 2).rem_euclid(L as i64) as u32;

    let mut seed = (u << 16) | v;

    if seed >> 31 != bit {
        seed ^= ALIAS;
    }

    seed
}

fn min_cover(ticks: u64, beta: i64, bit: u32, side: usize, horizon: u64) -> Option<usize> {
    let mut starts: Vec<usize> = (1..=horizon)
        .map(|n| {
            let d = offset(ticks, beta, bit, side, n);
            (-765 * d as i64).rem_euclid(M as i64) as usize
        })
        .collect();

    starts.sort_unstable();
    starts.dedup();

    let h = starts.len();

    if h == 0 {
        return None;
    }

    let tail: Vec<usize> = starts.iter().map(|&x| x + M).collect();

    starts.extend(tail);

    let mut best: Option<usize> = None;

    for anchor in 0..h {
        let end = anchor + h;
        let mut current = anchor;
        let mut count = 1;

        loop {
            if starts[end] - starts[current] <= 765 {
                best = Some(best.map_or(count, |b| b.min(count)));
                break;
            }

            let limit = starts[current] + 765;

            let step = starts[current + 1..end].partition_point(|&x| x <= limit);

            if step == 0 {
                break;
            }

            current += step;
            count += 1;
        }
    }

    best
}

fn augment(
    left: usize,
    edges: &[Vec<usize>],
    matched: &mut [Option<usize>],
    seen: &mut [bool],
    blocked_right: usize,
) -> bool {
    for &right in &edges[left] {
        if right == blocked_right || seen[right] {
            continue;
        }

        seen[right] = true;

        let available = match matched[right] {
            None => true,
            Some(previous) => augment(previous, edges, matched, seen, blocked_right),
        };

        if available {
            matched[right] = Some(left);
            return true;
        }
    }

    false
}

fn forced_perfect_matching(edges: &[Vec<usize>], forced_left: usize, forced_right: usize) -> bool {
    let mut matched = vec![None; 64];

    for left in 0..64 {
        if left == forced_left {
            continue;
        }

        let mut seen = vec![false; 64];

        if !augment(left, edges, &mut matched, &mut seen, forced_right) {
            return false;
        }
    }

    true
}

#[test]
fn m7i_fixed_minimum_65() {
    for beta in [2, 7] {
        for side0 in 0..2 {
            for side1 in 0..2 {
                for parity0 in 0..2 {
                    for parity1 in 0..2 {
                        let mut edges = vec![Vec::new(); 64];
                        let mut active = Vec::new();

                        for n in 1..=256 {
                            let a = (offset(256, beta, 0, side0, n) / 256) % 128;

                            let b = (offset(256, beta, 1, side1, n) / 256) % 128;

                            if a % 2 != parity0 || b % 2 != parity1 {
                                continue;
                            }

                            let left = a / 2;
                            let right = b / 2;

                            edges[left].push(right);

                            if pulse(256, n) > 0 {
                                active.push((left, right));
                            }
                        }

                        for (left, right) in active {
                            assert!(
                                !forced_perfect_matching(&edges, left, right),
                                "beta={beta}, sides={side0},{side1}, \
                                 parities={parity0},{parity1}"
                            );
                        }
                    }
                }
            }
        }
    }

    println!("M7I_FIXED_MINIMUM=65");
}

#[test]
fn m7i_shifted_deadline_bounds() {
    for (beta, expected) in [(2, [58, 58, 57]), (7, [57, 57, 53])] {
        let actual = [
            min_cover(255, beta, 0, 0, 129).unwrap(),
            min_cover(255, beta, 1, 0, 129).unwrap(),
            min_cover(255, beta, 0, 1, 128).unwrap(),
        ];

        assert_eq!(actual, expected);

        for n in 1..=128 {
            assert_eq!(pulse(255, n), 0);
        }

        assert_eq!(pulse(255, 129), 127);

        let displacement = (765 * 127) % M;
        let distance = displacement.min(M - displacement);

        assert_eq!(distance, 1149);
        assert!(distance >= 765);

        println!("M7I_DEADLINE beta={beta} covers={actual:?}");
    }
}

#[test]
fn m7i_all_seed_partition_certificates() {
    assert_eq!((L + K - 1) / K, 43);

    let expected_counts = [65, 65, 58, 54, 43, 43];
    let expected_last = [129, 129, 129, 129, 46789, 58704];

    for (i, case) in cases().iter().enumerate() {
        assert_eq!(case.times.len(), expected_counts[i]);
        assert_eq!(*case.times.last().unwrap(), expected_last[i]);

        assert!(case.times.windows(2).all(|w| w[0] < w[1]));

        for bit in [0, 1] {
            let a = partition(&boundaries(case, bit, 0, &case.times));
            let c = partition(&boundaries(case, bit, 1, &case.times));

            assert_eq!(a, case.expected_a, "{}", case.name);
            assert_eq!(c, case.expected_c, "{}", case.name);

            assert!((a.1 == 1 && c.1 <= 2) || (c.1 == 1 && a.1 <= 2));
        }

        let pulses: Vec<i64> = case.times.iter().map(|&n| pulse(case.ticks, n)).collect();

        let lo = *pulses.iter().min().unwrap();
        let hi = *pulses.iter().max().unwrap();

        let spread = hi - lo;

        assert!(spread > 84);
        assert!(spread <= M as i64);

        println!(
            "M7I_CERTIFICATE {} readings={} last={} \
             a={:?} c={:?} spread={}",
            case.name,
            case.times.len(),
            case.times.last().unwrap(),
            case.expected_a,
            case.expected_c,
            spread
        );
    }

    println!("M7I_ALL_SEED_CERTIFICATES=6");
}

#[test]
fn m7i_public_api_recovery() {
    let mut recovered = 0;
    let mut pairs = 0;

    for case in cases() {
        let model = ClosedForm::new(case.recipe.recipe(), 0).unwrap();

        assert_eq!(model.cycle_ticks(), Some(case.ticks));

        let inactive: Vec<u64> = case
            .times
            .iter()
            .copied()
            .filter(|&n| pulse(case.ticks, n) == 0)
            .collect();

        for seed in SEEDS {
            let observations = observe(&case, &model, seed, &case.times);

            for o in &observations {
                assert_eq!(o.pair, oracle_pair(&case, seed, o.emission.get()));
                pairs += 1;
            }

            let set = wave_b_seed_constraints(case.recipe, case.field, &observations).unwrap();

            assert_eq!(set.seed_count(), 1, "{}", case.name);
            assert_eq!(set.representative_seed(), Some(seed));

            let mut reordered = observations.clone();
            reordered.reverse();
            reordered.push(observations[0]);

            assert_eq!(
                set,
                wave_b_seed_constraints(case.recipe, case.field, &reordered,).unwrap()
            );

            let before = observe(&case, &model, seed, &inactive);

            let ambiguous = wave_b_seed_constraints(case.recipe, case.field, &before).unwrap();

            assert!(ambiguous.contains(seed));
            assert!(ambiguous.contains(seed ^ ALIAS));
            assert!(ambiguous.seed_count() >= 2);

            recovered += 1;
        }
    }

    assert_eq!(recovered, 72);
    assert_eq!(pairs, 3936);

    println!("M7I_UNIQUE_RECOVERIES={recovered}");
    println!("M7I_ORDERED_PAIR_CHECKS={pairs}");
}

fn remove_boundaries(counts: &[u16], case: &Case, bit: u32, side: usize, n: u64) -> Vec<u16> {
    let mut reduced = counts.to_vec();

    let d = offset(case.ticks, case.field.beta(), bit, side, n);

    for rank in 0..K {
        let boundary = (rank * L + K - 1) / K;
        let x = (boundary + L - d) % L;
        reduced[x] -= 1;
    }

    reduced
}

fn missing_pair(counts: &[u16]) -> Option<usize> {
    (0..L).find(|&x| counts[(x + 1) % L] == 0)
}

fn missing_triple(counts: &[u16]) -> Option<usize> {
    (0..L).find(|&x| counts[(x + 1) % L] == 0 && counts[(x + 2) % L] == 0)
}

fn collision(a: &[u16], c: &[u16], bit: u32) -> Option<(u32, u32)> {
    if let Some(x) = missing_triple(a) {
        let y = x % 2;

        return Some((seed_from_xy(x, y, bit), seed_from_xy((x + 2) % L, y, bit)));
    }

    if let Some(y) = missing_triple(c) {
        let x = y % 2;

        return Some((seed_from_xy(x, y, bit), seed_from_xy(x, (y + 2) % L, bit)));
    }

    if let (Some(x), Some(y)) = (missing_pair(a), missing_pair(c)) {
        let x1 = (x + 1) % L;
        let y1 = (y + 1) % L;

        return if x % 2 == y % 2 {
            Some((seed_from_xy(x, y, bit), seed_from_xy(x1, y1, bit)))
        } else {
            Some((seed_from_xy(x, y1, bit), seed_from_xy(x1, y, bit)))
        };
    }

    None
}

#[test]
fn m7i_every_selected_reading_matters() {
    let mut witnesses = 0;

    for case in cases() {
        let model = ClosedForm::new(case.recipe.recipe(), 0).unwrap();

        let full: Vec<(Vec<u16>, Vec<u16>)> = [0, 1]
            .into_iter()
            .map(|bit| {
                (
                    boundaries(&case, bit, 0, &case.times),
                    boundaries(&case, bit, 1, &case.times),
                )
            })
            .collect();

        for &removed in &case.times {
            let reduced: Vec<u64> = case
                .times
                .iter()
                .copied()
                .filter(|&n| n != removed)
                .collect();

            let witness = if reduced.iter().all(|&n| pulse(case.ticks, n) == 0) {
                Some((0, ALIAS))
            } else {
                let mut found = None;

                for bit in [0, 1] {
                    let (a, c) = &full[bit as usize];

                    let aa = remove_boundaries(a, &case, bit, 0, removed);

                    let cc = remove_boundaries(c, &case, bit, 1, removed);

                    if let Some(pair) = collision(&aa, &cc, bit) {
                        found = Some(pair);
                        break;
                    }
                }

                found
            };

            let (s0, s1) = witness
                .unwrap_or_else(|| panic!("No collision witness: {} removed={removed}", case.name));

            assert_ne!(s0, s1);

            let o0 = observe(&case, &model, s0, &reduced);
            let o1 = observe(&case, &model, s1, &reduced);

            for (a, b) in o0.iter().zip(&o1) {
                assert_eq!(a.pair, b.pair);
            }

            let set = wave_b_seed_constraints(case.recipe, case.field, &o0).unwrap();

            assert!(set.contains(s0));
            assert!(set.contains(s1));
            assert!(set.seed_count() >= 2);

            assert_ne!(
                observation(&model, case.field, s0, removed).pair,
                observation(&model, case.field, s1, removed).pair,
            );

            println!(
                "M7I_COLLISION {} removed={} seeds={:08X},{:08X}",
                case.name, removed, s0, s1
            );

            witnesses += 1;
        }
    }

    assert_eq!(witnesses, 328);

    println!("M7I_DELETION_WITNESSES={witnesses}");
}
