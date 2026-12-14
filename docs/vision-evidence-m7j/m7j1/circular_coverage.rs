use std::collections::BTreeMap;

const L: usize = 65_536;
const M: usize = 32_768;
const K: usize = 1_530;
const WIDTH: usize = 765;
const T: usize = 255;

type Minima = [Option<usize>; 4];

fn residue(n: usize) -> i64 {
    ((T * n) % L) as i64
}

fn pulse(n: usize) -> i64 {
    let r = residue(n);
    (r - M as i64).min(L as i64 - r).max(0)
}

fn offset(beta: i64, branch: usize, axis: usize, n: usize) -> i64 {
    let r = residue(n);
    let w = r.min(L as i64 - r);
    let p = branch as i64 * pulse(n);

    match axis {
        0 => (16_384 + 80 * r + beta * w + p).rem_euclid(L as i64),
        1 => (49_152 + 80 * r - beta * w + p).rem_euclid(L as i64),
        _ => panic!("invalid axis"),
    }
}

fn arc_start(d: i64) -> usize {
    (-765 * d).rem_euclid(M as i64) as usize
}

fn direct_boundaries(d: i64) -> Vec<bool> {
    let mut boundaries = vec![false; L];

    for k in 0..K {
        let boundary = (k * L + K - 1) / K;
        let x = (boundary as i64 - d).rem_euclid(L as i64);

        boundaries[x as usize] = true;
    }

    boundaries
}

fn transformed_boundary(x: usize, d: i64) -> bool {
    let z = (WIDTH * x) % M;
    let start = arc_start(d);

    (z + M - start) % M < WIDTH
}

fn verify_single_offset(d: i64) -> usize {
    let boundaries = direct_boundaries(d);

    assert_eq!(boundaries.iter().filter(|&&v| v).count(), K);

    for x in 0..L {
        assert_eq!(
            boundaries[x],
            transformed_boundary(x, d),
            "boundary mismatch: d={d} x={x}"
        );
    }

    L
}

fn verify_reduction() {
    let mut checks = 0usize;

    for d in [0, 1, 42, 43, 127, 765, 32_767, 65_535] {
        checks += verify_single_offset(d);
    }

    for beta in [2, 7] {
        for branch in 0..2 {
            for axis in 0..2 {
                for n in [1, 128, 129, 513, 65_536] {
                    checks += verify_single_offset(offset(beta, branch, axis, n));
                }
            }
        }
    }

    println!("M7J1_BOUNDARY_CHECKS={checks}");
    println!("M7J1_MODULAR_REDUCTION=PASS");
}

fn min_cover(modulus: usize, width: usize, starts: &[usize]) -> Option<usize> {
    assert!(modulus > 0);
    assert!(width > 0 && width <= modulus);
    assert!(starts.iter().all(|&x| x < modulus));

    if starts.is_empty() {
        return None;
    }

    let mut points = starts.to_vec();
    points.sort_unstable();
    points.dedup();

    let n = points.len();

    let mut doubled = points.clone();
    doubled.extend(points.iter().map(|&x| x + modulus));

    for i in 0..n {
        if doubled[i + 1] - doubled[i] > width {
            return None;
        }
    }

    let mut next = vec![0usize; doubled.len()];
    let mut j = 0usize;

    for i in 0..doubled.len() {
        j = j.max(i);

        while j + 1 < doubled.len() && doubled[j + 1] <= doubled[i] + width {
            j += 1;
        }

        next[i] = j;
    }

    let mut best = usize::MAX;

    for anchor in 0..n {
        let target = doubled[anchor] + modulus;
        let mut current = anchor;
        let mut count = 1usize;

        while doubled[current] + width < target {
            let following = next[current];

            assert!(following > current);
            assert!(following < anchor + n);

            current = following;
            count += 1;
        }

        best = best.min(count);
    }

    assert_ne!(best, usize::MAX);
    Some(best)
}

fn brute_min_cover(modulus: usize, width: usize, available: usize) -> Option<usize> {
    let full = (1usize << modulus) - 1;
    let mut best = None;
    let mut subset = available;

    loop {
        let mut covered = 0usize;

        for start in 0..modulus {
            if subset & (1usize << start) != 0 {
                for j in 0..width {
                    covered |= 1usize << ((start + j) % modulus);
                }
            }
        }

        if covered == full {
            let count = subset.count_ones() as usize;

            best = Some(best.map_or(count, |old: usize| old.min(count)));
        }

        if subset == 0 {
            break;
        }

        subset = (subset - 1) & available;
    }

    best
}

fn verify_greedy() {
    let mut cases = 0usize;

    for modulus in 2..=8 {
        for width in 1..=modulus {
            for available in 0..(1usize << modulus) {
                let starts: Vec<usize> = (0..modulus)
                    .filter(|&x| available & (1usize << x) != 0)
                    .collect();

                let exact = brute_min_cover(modulus, width, available);

                let greedy = min_cover(modulus, width, &starts);

                assert_eq!(
                    greedy, exact,
                    "modulus={modulus} width={width} mask={available}"
                );

                cases += 1;
            }
        }
    }

    println!("M7J1_EXHAUSTIVE_COVER_CASES={cases}");
    println!("M7J1_GREEDY_ORACLE=PASS");
}

fn schedule_starts(beta: i64, branch: usize, axis: usize, schedule: &[usize]) -> Vec<usize> {
    schedule
        .iter()
        .map(|&n| arc_start(offset(beta, branch, axis, n)))
        .collect()
}

fn scalar_minimum(beta: i64, branch: usize, axis: usize, horizon: usize) -> Option<usize> {
    let starts: Vec<usize> = (1..=horizon)
        .map(|n| arc_start(offset(beta, branch, axis, n)))
        .collect();

    min_cover(M, WIDTH, &starts)
}

fn scalar_minima(beta: i64, horizon: usize) -> Minima {
    [
        scalar_minimum(beta, 0, 0, horizon),
        scalar_minimum(beta, 0, 1, horizon),
        scalar_minimum(beta, 1, 0, horizon),
        scalar_minimum(beta, 1, 1, horizon),
    ]
}

fn cached_minima(beta: i64, horizon: usize, cache: &mut BTreeMap<usize, Minima>) -> Minima {
    *cache
        .entry(horizon)
        .or_insert_with(|| scalar_minima(beta, horizon))
}

fn scalar_lower_bound(minima: Minima) -> Option<usize> {
    let a0 = minima[0].unwrap_or(usize::MAX);
    let c0 = minima[1].unwrap_or(usize::MAX);
    let a1 = minima[2].unwrap_or(usize::MAX);
    let c1 = minima[3].unwrap_or(usize::MAX);

    let lower = a0.min(c0).max(a1.min(c1));

    if lower == usize::MAX {
        None
    } else {
        Some(lower)
    }
}

fn original_partition(beta: i64, branch: usize, axis: usize, schedule: &[usize]) -> (usize, usize) {
    let mut union = vec![false; L];

    for &n in schedule {
        let d = offset(beta, branch, axis, n);

        for k in 0..K {
            let boundary = (k * L + K - 1) / K;
            let x = (boundary as i64 - d).rem_euclid(L as i64);
            union[x as usize] = true;
        }
    }

    let points: Vec<usize> = union
        .iter()
        .enumerate()
        .filter_map(|(x, &present)| if present { Some(x) } else { None })
        .collect();

    assert!(!points.is_empty());

    let mut max_width = points[0] + L - points[points.len() - 1];

    for pair in points.windows(2) {
        max_width = max_width.max(pair[1] - pair[0]);
    }

    (points.len(), max_width)
}

fn verify_schedule(
    beta: i64,
    name: &str,
    schedule: &[usize],
    expected_a: (usize, usize),
    expected_c: (usize, usize),
) {
    assert!(!schedule.is_empty());
    assert!(schedule.iter().all(|&n| n > 0));
    assert!(schedule.windows(2).all(|w| w[0] < w[1]));

    let pmin = schedule.iter().map(|&n| pulse(n)).min().unwrap();
    let pmax = schedule.iter().map(|&n| pulse(n)).max().unwrap();

    assert!(pmax - pmin > 84);

    for branch in 0..2 {
        let a = original_partition(beta, branch, 0, schedule);
        let c = original_partition(beta, branch, 1, schedule);

        assert_eq!(a, expected_a);
        assert_eq!(c, expected_c);

        let valid = (a.1 == 1 && c.1 <= 2) || (c.1 == 1 && a.1 <= 2);

        assert!(valid);

        for (axis, expected) in [(0, a), (1, c)] {
            let starts = schedule_starts(beta, branch, axis, schedule);

            assert_eq!(min_cover(M, WIDTH, &starts).is_some(), expected.1 == 1);
        }
    }

    println!(
        "CERTIFICATE beta={beta} name={name} readings={} last={} pulse_spread={}",
        schedule.len(),
        schedule.last().unwrap(),
        pmax - pmin
    );
}

fn deadline_schedule(beta: i64) -> Vec<usize> {
    let end = match beta {
        2 => 57,
        7 => 53,
        _ => panic!("unsupported beta"),
    };

    let mut schedule: Vec<usize> = (1..=end).collect();
    schedule.push(129);
    schedule
}

fn flexible_schedule(beta: i64) -> Vec<usize> {
    let (origin, stride): (i64, i64) = match beta {
        2 => (12_753, 23_969),
        7 => (9_569, 17_743),
        _ => panic!("unsupported beta"),
    };

    let mut schedule = Vec::new();

    for i in 1..=42 {
        let r = (origin + i * stride).rem_euclid(M as i64);
        let n = (-257 * r).rem_euclid(L as i64) as usize;

        schedule.push(if n == 0 { L } else { n });
    }

    schedule.push(513);
    schedule.sort_unstable();
    schedule.dedup();

    assert_eq!(schedule.len(), 43);
    schedule
}

fn verify_m7i() {
    assert_eq!(scalar_minimum(2, 0, 0, 129), Some(58));
    assert_eq!(scalar_minimum(2, 1, 0, 129), Some(58));
    assert_eq!(scalar_minimum(2, 0, 1, 128), Some(57));

    assert_eq!(scalar_minimum(7, 0, 0, 129), Some(57));
    assert_eq!(scalar_minimum(7, 1, 0, 129), Some(57));
    assert_eq!(scalar_minimum(7, 0, 1, 128), Some(53));

    assert!((1..=128).all(|n| pulse(n) == 0));
    assert_eq!(pulse(129), 127);

    let displacement = (WIDTH * 127) % M;
    let distance = displacement.min(M - displacement);

    assert_eq!(distance, 1_149);
    assert!(distance > WIDTH);

    let fast2 = deadline_schedule(2);
    let fast7 = deadline_schedule(7);
    let sparse2 = flexible_schedule(2);
    let sparse7 = flexible_schedule(7);

    assert_eq!(fast2.len(), 58);
    assert_eq!(fast7.len(), 54);
    assert_eq!(sparse2.last(), Some(&46_789));
    assert_eq!(sparse7.last(), Some(&58_704));

    verify_schedule(2, "deadline", &fast2, (65_336, 2), (65_536, 1));

    verify_schedule(7, "deadline", &fast7, (62_576, 2), (65_536, 1));

    verify_schedule(2, "flexible", &sparse2, (52_472, 2), (65_536, 1));

    verify_schedule(7, "flexible", &sparse7, (47_944, 2), (65_536, 1));

    println!("M7J1_M7I_SHIFTED_CERTIFICATES=4");
    println!("M7J1_M7I_REPRODUCTION=PASS");
}

fn label(value: Option<usize>) -> String {
    match value {
        Some(n) => n.to_string(),
        None => "NONE".to_string(),
    }
}

fn permitted(
    beta: i64,
    horizon: usize,
    budget: usize,
    cache: &mut BTreeMap<usize, Minima>,
) -> bool {
    scalar_lower_bound(cached_minima(beta, horizon, cache))
        .is_some_and(|required| required <= budget)
}

fn earliest_scalar_deadline(
    beta: i64,
    budget: usize,
    lower: usize,
    upper: usize,
    cache: &mut BTreeMap<usize, Minima>,
) -> usize {
    let mut lo = lower;
    let mut hi = upper;

    assert!(permitted(beta, hi, budget, cache));

    while lo < hi {
        let mid = lo + (hi - lo) / 2;

        if permitted(beta, mid, budget, cache) {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }

    assert!(permitted(beta, lo, budget, cache));

    if lo > lower {
        assert!(!permitted(beta, lo - 1, budget, cache));
    }

    lo
}

fn evaluate_field(beta: i64) -> usize {
    let mut cache = BTreeMap::new();

    let fast = deadline_schedule(beta);
    let sparse = flexible_schedule(beta);

    let maximum_budget = fast.len();
    let certified_upper = *sparse.last().unwrap();

    println!("FIELD beta={beta}");
    println!("HORIZON beta,horizon,a0,c0,a1,c1,scalar_lower_bound");

    for horizon in [
        128,
        129,
        256,
        512,
        1_024,
        2_048,
        4_096,
        8_192,
        16_384,
        32_768,
        certified_upper,
        65_536,
    ] {
        let minima = cached_minima(beta, horizon, &mut cache);

        println!(
            "HORIZON {beta},{horizon},{},{},{},{},{}",
            label(minima[0]),
            label(minima[1]),
            label(minima[2]),
            label(minima[3]),
            label(scalar_lower_bound(minima))
        );
    }

    println!("FRONTIER beta,budget,lower_emission,upper_emission,lower_tick,upper_tick,status");

    let mut previous_lower = usize::MAX;
    let mut rows = 0usize;

    for budget in 43..=maximum_budget {
        let (lower, upper) = if budget == maximum_budget {
            (129, 129)
        } else {
            let lower = earliest_scalar_deadline(beta, budget, 130, certified_upper, &mut cache);

            (lower, certified_upper)
        };

        assert!(lower <= upper);
        assert!(lower <= previous_lower);

        previous_lower = lower;

        let status = if lower == upper { "EXACT" } else { "BOUNDED" };

        println!(
            "FRONTIER {beta},{budget},{lower},{upper},{},{},{status}",
            lower * T,
            upper * T
        );

        rows += 1;
    }

    println!(
        "M7J1_FIELD_COMPLETE beta={beta} rows={rows} horizons_evaluated={}",
        cache.len()
    );

    rows
}

fn main() {
    assert_eq!(2 * M, L);
    assert_eq!(2 * WIDTH, K);
    assert_eq!((M + WIDTH - 1) / WIDTH, 43);

    println!("MILESTONE=M7j.1");
    println!("REDUCED_DOMAIN={M}");
    println!("INTERVAL_WIDTH={WIDTH}");
    println!("MINIMUM_READING_BOUND=43");
    println!("MINIMUM_READING_SLACK={}", 43 * WIDTH - M);

    verify_reduction();
    verify_greedy();
    verify_m7i();

    let rows = evaluate_field(2) + evaluate_field(7);

    assert_eq!(rows, 28);

    println!("M7J1_FRONTIER_ROWS={rows}");
    println!("M7J1_SCALAR_LOWER_BOUNDS=PASS");
    println!("M7J1_COMPLETE=PASS");
}
