use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

#[allow(dead_code)]
mod baseline {
    include!("circular_coverage.rs");

    pub fn start(beta: i64, branch: usize, axis: usize, n: usize) -> usize {
        arc_start(offset(beta, branch, axis, n))
    }

    pub fn pulse_at(n: usize) -> i64 {
        pulse(n)
    }

    pub fn partition_at(
        beta: i64,
        branch: usize,
        axis: usize,
        schedule: &[usize],
    ) -> (usize, usize) {
        original_partition(beta, branch, axis, schedule)
    }

    pub fn fast(beta: i64) -> Vec<usize> {
        deadline_schedule(beta)
    }

    pub fn sparse(beta: i64) -> Vec<usize> {
        flexible_schedule(beta)
    }
}

const M: usize = 32_768;
const W: usize = 765;
const T: usize = 255;
const MIN_BUDGET: usize = 43;
const ANCHOR_LIMIT: usize = 4_096;
const REPAIR_LIMIT: usize = 3;
const REPAIR_SAMPLE: usize = 768;

#[derive(Clone, Copy, Debug)]
struct Arc {
    start: usize,
    end: usize,
    n: usize,
}

#[derive(Clone)]
struct Bound {
    beta: i64,
    budget: usize,
    lower: usize,
    upper: usize,
}

struct Field {
    beta: i64,
    starts: Vec<[usize; 4]>,
    pulses: Vec<i64>,
}

impl Field {
    fn new(beta: i64) -> Self {
        let mut starts = vec![[0; 4]; 65_537];
        let mut pulses = vec![0; 65_537];

        for n in 1..=65_536 {
            for track in 0..4 {
                starts[n][track] = baseline::start(beta, track / 2, track % 2, n);
            }

            pulses[n] = baseline::pulse_at(n);
        }

        Self {
            beta,
            starts,
            pulses,
        }
    }

    fn pulse_spread(&self, schedule: &[usize]) -> i64 {
        let min = schedule.iter().map(|&n| self.pulses[n]).min().unwrap();

        let max = schedule.iter().map(|&n| self.pulses[n]).max().unwrap();

        max - min
    }
}

fn common_arc(a: usize, b: usize, n: usize) -> Option<Arc> {
    let mut delta = ((b + M - a) % M) as i64;

    if delta > M as i64 / 2 {
        delta -= M as i64;
    }

    if delta.unsigned_abs() as usize >= W {
        return None;
    }

    let start = (a + delta.max(0) as usize) % M;
    let width = W - delta.unsigned_abs() as usize;

    Some(Arc {
        start,
        end: start + width,
        n,
    })
}

fn gap_deficit(starts: &mut Vec<usize>) -> usize {
    if starts.is_empty() {
        return M;
    }

    starts.sort_unstable();
    starts.dedup();

    let mut deficit = (starts[0] + M - starts[starts.len() - 1]).saturating_sub(W);

    for pair in starts.windows(2) {
        deficit += (pair[1] - pair[0]).saturating_sub(W);
    }

    deficit
}

fn track_deficits(field: &Field, schedule: &[usize], track: usize) -> (usize, usize) {
    let mut starts: Vec<usize> = schedule.iter().map(|&n| field.starts[n][track]).collect();

    let full = gap_deficit(&mut starts);

    if full == 0 {
        return (0, 0);
    }

    let shifted: Vec<usize> = starts.iter().map(|&a| (a + M - W) % M).collect();

    starts.extend(shifted);

    let weak = gap_deficit(&mut starts);

    (full, weak)
}

fn penalty(field: &Field, schedule: &[usize]) -> usize {
    let tracks = [
        track_deficits(field, schedule, 0),
        track_deficits(field, schedule, 1),
        track_deficits(field, schedule, 2),
        track_deficits(field, schedule, 3),
    ];

    let branch0 = (tracks[0].0 + tracks[1].1).min(tracks[1].0 + tracks[0].1);

    let branch1 = (tracks[2].0 + tracks[3].1).min(tracks[3].0 + tracks[2].1);

    let pulse_missing = (85 - field.pulse_spread(schedule)).max(0) as usize;

    branch0 + branch1 + pulse_missing
}

fn validate(field: &Field, schedule: &[usize]) {
    assert!(schedule.len() >= MIN_BUDGET);
    assert!(schedule.iter().all(|&n| n > 0 && n <= 65_536));
    assert!(schedule.windows(2).all(|w| w[0] < w[1]));
    assert_eq!(penalty(field, schedule), 0);
    assert!(field.pulse_spread(schedule) > 84);

    for branch in 0..2 {
        let a = baseline::partition_at(field.beta, branch, 0, schedule);

        let c = baseline::partition_at(field.beta, branch, 1, schedule);

        let reduced_a = track_deficits(field, schedule, branch * 2);

        let reduced_c = track_deficits(field, schedule, branch * 2 + 1);

        assert_eq!(reduced_a.0 == 0, a.1 == 1);
        assert_eq!(reduced_a.1 == 0, a.1 <= 2);
        assert_eq!(reduced_c.0 == 0, c.1 == 1);
        assert_eq!(reduced_c.1 == 0, c.1 <= 2);

        assert!((a.1 == 1 && c.1 <= 2) || (c.1 == 1 && a.1 <= 2));
    }
}

fn verify_reduced_widths(field: &Field) -> usize {
    let schedules = [
        vec![1],
        (1..=16).collect(),
        (1..=42).collect(),
        (1..=43).collect(),
        (1..=128).collect(),
        baseline::fast(field.beta),
        baseline::sparse(field.beta),
    ];

    let mut checks = 0;

    for schedule in schedules {
        for track in 0..4 {
            let original = baseline::partition_at(field.beta, track / 2, track % 2, &schedule);

            let reduced = track_deficits(field, &schedule, track);

            assert_eq!(reduced.0 == 0, original.1 == 1);
            assert_eq!(reduced.1 == 0, original.1 <= 2);

            checks += 2;
        }
    }

    checks
}

fn contains(arc: Arc, z: usize) -> bool {
    (z + M - arc.start) % M < arc.end - arc.start
}

fn verify_intersections() -> usize {
    let mut checks = 0;

    for a in [0, 1, 16_384, 32_767] {
        for delta in [
            -766i64, -765, -764, -127, -3, -1, 0, 1, 3, 127, 764, 765, 766, 16_384,
        ] {
            let b = (a as i64 + delta).rem_euclid(M as i64) as usize;

            let left = Arc {
                start: a,
                end: a + W,
                n: 1,
            };

            let right = Arc {
                start: b,
                end: b + W,
                n: 1,
            };

            let common = common_arc(a, b, 1);

            for z in 0..M {
                let expected = contains(left, z) && contains(right, z);

                let actual = common.is_some_and(|arc| contains(arc, z));

                assert_eq!(actual, expected);
                checks += 1;
            }
        }
    }

    checks
}

fn better(arcs: &[Arc], a: usize, b: usize) -> usize {
    if a == usize::MAX {
        return b;
    }

    if b == usize::MAX {
        return a;
    }

    let ka = (arcs[a].end, Reverse(arcs[a].n), Reverse(a));
    let kb = (arcs[b].end, Reverse(arcs[b].n), Reverse(b));

    if ka >= kb {
        a
    } else {
        b
    }
}

struct RangeBest {
    size: usize,
    tree: Vec<usize>,
}

impl RangeBest {
    fn new(arcs: &[Arc]) -> Self {
        let size = arcs.len().next_power_of_two();
        let mut tree = vec![usize::MAX; size * 2];

        for i in 0..arcs.len() {
            tree[size + i] = i;
        }

        for i in (1..size).rev() {
            tree[i] = better(arcs, tree[i * 2], tree[i * 2 + 1]);
        }

        Self { size, tree }
    }

    fn query(&self, arcs: &[Arc], mut left: usize, mut right: usize) -> usize {
        left += self.size;
        right += self.size;

        let mut best = usize::MAX;

        while left < right {
            if left & 1 != 0 {
                best = better(arcs, best, self.tree[left]);
                left += 1;
            }

            if right & 1 != 0 {
                right -= 1;
                best = better(arcs, best, self.tree[right]);
            }

            left /= 2;
            right /= 2;
        }

        best
    }
}

fn build_arcs(field: &Field, horizon: usize, system: usize) -> Vec<Arc> {
    let mut arcs = Vec::new();

    for n in 1..=horizon {
        let s = field.starts[n];

        if system < 4 {
            arcs.push(Arc {
                start: s[system],
                end: s[system] + W,
                n,
            });
        } else {
            let axis = system - 4;

            if let Some(arc) = common_arc(s[axis], s[axis + 2], n) {
                arcs.push(arc);
            }
        }
    }

    arcs.sort_unstable_by_key(|a| (a.start, Reverse(a.end), a.n));

    arcs
}

fn cover_candidates<F>(
    field: &Field,
    horizon: usize,
    system: usize,
    max_budget: usize,
    mut visit: F,
) -> usize
where
    F: FnMut(Vec<usize>),
{
    let original = build_arcs(field, horizon, system);

    if original.is_empty() {
        return 0;
    }

    let count = original.len();
    let mut arcs = original.clone();

    arcs.extend(original.iter().map(|a| Arc {
        start: a.start + M,
        end: a.end + M,
        n: a.n,
    }));

    let tree = RangeBest::new(&arcs);
    let mut next = vec![usize::MAX; arcs.len()];

    for i in 0..arcs.len() {
        let upper = arcs.partition_point(|a| a.start <= arcs[i].end);

        if upper <= i + 1 {
            continue;
        }

        let j = tree.query(&arcs, i + 1, upper);

        if j != usize::MAX && arcs[j].end > arcs[i].end {
            next[i] = j;
        }
    }

    let stride = (count + ANCHOR_LIMIT - 1) / ANCHOR_LIMIT;

    let mut examined = 0;

    for anchor in 0..count {
        let a = arcs[anchor];

        let useful_pulse = system >= 4 && field.pulses[a.n] > 84 && a.end - a.start >= W - 127;

        if anchor % stride != 0 && !useful_pulse {
            continue;
        }

        let target = a.start + M;
        let mut current = anchor;
        let mut path = vec![a.n];

        while arcs[current].end < target && path.len() < max_budget {
            let j = next[current];

            if j == usize::MAX || j >= anchor + count {
                break;
            }

            current = j;
            path.push(arcs[current].n);
        }

        if arcs[current].end < target {
            continue;
        }

        path.sort_unstable();
        path.dedup();

        if path.len() < MIN_BUDGET {
            continue;
        }

        examined += 1;
        visit(path);
    }

    examined
}

fn last(schedule: &[usize]) -> usize {
    *schedule.last().unwrap()
}

fn improves(schedule: &[usize], best: &[Option<Vec<usize>>]) -> bool {
    (schedule.len()..best.len()).any(|b| {
        best[b]
            .as_ref()
            .is_none_or(|old| last(schedule) < last(old))
    })
}

fn accept(
    field: &Field,
    schedule: &[usize],
    bounds: &[Bound],
    best: &mut [Option<Vec<usize>>],
) -> usize {
    if !improves(schedule, best) {
        return 0;
    }

    validate(field, schedule);

    let mut updated = 0;

    for bound in bounds {
        let b = bound.budget;

        if schedule.len() > b {
            continue;
        }

        let improvement = best[b]
            .as_ref()
            .is_none_or(|old| last(schedule) < last(old));

        if improvement {
            assert!(last(schedule) >= bound.lower);
            best[b] = Some(schedule.to_vec());
            updated += 1;
        }
    }

    if updated > 0 {
        println!(
            "IMPROVEMENT beta={} readings={} last={} pulse_spread={} budgets_updated={}",
            field.beta,
            schedule.len(),
            last(schedule),
            field.pulse_spread(schedule),
            updated
        );
    }

    updated
}

fn remember_near(
    near: &mut BTreeMap<usize, (usize, Vec<usize>)>,
    score: usize,
    schedule: Vec<usize>,
) {
    let key = schedule.len();

    let replace = near
        .get(&key)
        .is_none_or(|(old, path)| (score, last(&schedule), &schedule) < (*old, last(path), path));

    if replace {
        near.insert(key, (score, schedule));
    }
}

fn repair(
    field: &Field,
    horizon: usize,
    mut schedule: Vec<usize>,
    max_budget: usize,
) -> Vec<usize> {
    let stride = (horizon + REPAIR_SAMPLE - 1) / REPAIR_SAMPLE;

    let mut choices: BTreeSet<usize> = (1..=horizon).step_by(stride).collect();

    choices.insert(horizon);

    let strongest = (1..=horizon)
        .max_by_key(|&n| (field.pulses[n], Reverse(n)))
        .unwrap();

    choices.insert(strongest);

    for _ in 0..REPAIR_LIMIT {
        let current = penalty(field, &schedule);

        if current == 0 || schedule.len() == max_budget {
            break;
        }

        let mut best_choice = None;

        for &n in &choices {
            if schedule.binary_search(&n).is_ok() {
                continue;
            }

            let mut candidate = schedule.clone();
            candidate.push(n);
            candidate.sort_unstable();

            let score = penalty(field, &candidate);

            if score >= current {
                continue;
            }

            let key = (score, last(&candidate), n);

            if best_choice
                .as_ref()
                .is_none_or(|(old, _): &((usize, usize, usize), Vec<usize>)| key < *old)
            {
                best_choice = Some((key, candidate));
            }
        }

        match best_choice {
            Some((_, candidate)) => schedule = candidate,
            None => break,
        }
    }

    schedule
}

fn read_bounds() -> Vec<Bound> {
    let input = std::fs::read_to_string("m7j1-frontier.csv").unwrap();

    input
        .lines()
        .skip(1)
        .map(|line| {
            let parts: Vec<&str> = line.split(',').collect();

            assert_eq!(parts.len(), 7);

            Bound {
                beta: parts[0].parse().unwrap(),
                budget: parts[1].parse().unwrap(),
                lower: parts[2].parse().unwrap(),
                upper: parts[3].parse().unwrap(),
            }
        })
        .collect()
}

fn search_field(field: &Field, bounds: &[Bound]) -> (usize, usize) {
    let max_budget = bounds.iter().map(|b| b.budget).max().unwrap();

    let mut best: Vec<Option<Vec<usize>>> = vec![None; max_budget + 1];

    let sparse = baseline::sparse(field.beta);
    let fast = baseline::fast(field.beta);

    validate(field, &sparse);
    validate(field, &fast);

    for bound in bounds {
        let schedule = if bound.budget >= fast.len() {
            fast.clone()
        } else {
            sparse.clone()
        };

        assert_eq!(last(&schedule), bound.upper);
        best[bound.budget] = Some(schedule);
    }

    let upper = last(&sparse);

    let mut horizons: BTreeSet<usize> = bounds
        .iter()
        .filter(|b| b.lower < b.upper)
        .map(|b| b.lower)
        .collect();

    horizons.extend([
        160, 192, 224, 256, 320, 384, 512, 768, 1_024, 1_536, 2_048, 3_072, 4_096, 6_144, 8_192,
        12_288, 16_384, 24_576, 32_768, 49_152,
    ]);

    let mut total_candidates = 0usize;
    let mut total_updates = 0usize;

    for horizon in horizons {
        if horizon >= upper {
            continue;
        }

        let useful = bounds.iter().any(|bound| {
            bound.lower <= horizon && last(best[bound.budget].as_ref().unwrap()) > horizon
        });

        if !useful {
            continue;
        }

        let mut near = BTreeMap::new();
        let mut examined = 0usize;
        let mut updates = 0usize;

        for system in 0..6 {
            examined += cover_candidates(field, horizon, system, max_budget, |schedule| {
                if !improves(&schedule, &best) {
                    return;
                }

                let score = penalty(field, &schedule);

                if score == 0 {
                    updates += accept(field, &schedule, bounds, &mut best);
                } else if schedule.len() < max_budget {
                    remember_near(&mut near, score, schedule);
                }
            });
        }

        let mut promising: Vec<(usize, Vec<usize>)> = near.into_values().collect();

        promising.sort_by_key(|(score, s)| (*score, s.len(), last(s)));

        for (_, candidate) in promising.into_iter().take(3) {
            let repaired = repair(field, horizon, candidate, max_budget);

            if penalty(field, &repaired) == 0 {
                updates += accept(field, &repaired, bounds, &mut best);
            }
        }

        total_candidates += examined;
        total_updates += updates;

        println!(
            "SEARCH beta={} horizon={} candidates={} updates={}",
            field.beta, horizon, examined, updates
        );
    }

    let mut improved_rows = 0;
    let mut exact_rows = 0;
    let mut previous_upper = usize::MAX;

    for bound in bounds {
        let schedule = best[bound.budget].as_ref().unwrap();

        validate(field, schedule);

        let deadline = last(schedule);

        assert!(schedule.len() <= bound.budget);
        assert!(deadline >= bound.lower);
        assert!(deadline <= bound.upper);
        assert!(deadline <= previous_upper);

        previous_upper = deadline;

        let status = if deadline == bound.lower {
            exact_rows += 1;
            "EXACT"
        } else {
            "BOUNDED"
        };

        if deadline < bound.upper {
            improved_rows += 1;
        }

        println!(
            "FRONTIER {},{},{},{},{},{},{},{},{}",
            bound.beta,
            bound.budget,
            bound.lower,
            deadline,
            bound.lower * T,
            deadline * T,
            schedule.len(),
            bound.upper,
            status
        );

        let indices = schedule
            .iter()
            .map(usize::to_string)
            .collect::<Vec<_>>()
            .join(";");

        println!(
            "SCHEDULE {},{},{},{},{},{}",
            bound.beta,
            bound.budget,
            schedule.len(),
            deadline,
            field.pulse_spread(schedule),
            indices
        );
    }

    println!(
        "FIELD_COMPLETE beta={} candidates={} updates={} improved_rows={} exact_rows={}",
        field.beta, total_candidates, total_updates, improved_rows, exact_rows
    );

    (improved_rows, exact_rows)
}

fn main() {
    println!("MILESTONE=M7j.2");

    let intersection_checks = verify_intersections();

    assert_eq!(intersection_checks, 1_835_008);

    println!("M7J2_INTERSECTION_CHECKS={intersection_checks}");

    let bounds = read_bounds();

    assert_eq!(bounds.len(), 28);

    let mut width_checks = 0;
    let mut improved = 0;
    let mut exact = 0;

    for beta in [2i64, 7] {
        let field = Field::new(beta);

        width_checks += verify_reduced_widths(&field);

        let selected: Vec<Bound> = bounds.iter().filter(|b| b.beta == beta).cloned().collect();

        assert_eq!(selected.len(), if beta == 2 { 16 } else { 12 });

        let result = search_field(&field, &selected);

        improved += result.0;
        exact += result.1;
    }

    assert_eq!(width_checks, 112);

    println!("M7J2_WIDTH_EQUIVALENCE_CHECKS={width_checks}");
    println!("M7J2_IMPROVED_ROWS={improved}");
    println!("M7J2_EXACT_ROWS={exact}");
    println!("M7J2_CERTIFIED_FRONTIER_ROWS=28");
    println!("M7J2_SCHEDULE_CERTIFICATION=PASS");
    println!("M7J2_COMPLETE=PASS");
}
