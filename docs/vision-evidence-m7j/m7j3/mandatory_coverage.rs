use std::collections::BTreeMap;

#[allow(dead_code)]
mod baseline {
    include!("circular_coverage.rs");

    pub fn start_at(beta: i64, branch: usize, axis: usize, n: usize) -> usize {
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
}

const M: usize = 32_768;
const W: usize = 765;
const T: usize = 255;
const MAX_ROUNDS: usize = 64;

struct Cover {
    modulus: usize,
    width: usize,
    points: Vec<usize>,
    doubled: Vec<usize>,
    next: Vec<usize>,
}

impl Cover {
    fn new(modulus: usize, width: usize, starts: &[usize]) -> Option<Self> {
        assert!(width > 0 && width <= modulus);
        assert!(starts.iter().all(|&x| x < modulus));

        let mut points = starts.to_vec();

        points.sort_unstable();
        points.dedup();

        if points.is_empty() {
            return None;
        }

        let count = points.len();
        let mut doubled = points.clone();

        doubled.extend(points.iter().map(|&x| x + modulus));

        for i in 0..count {
            if doubled[i + 1] - doubled[i] > width {
                return None;
            }
        }

        let mut next = vec![0; doubled.len()];
        let mut j = 0;

        for i in 0..doubled.len() {
            j = j.max(i);

            while j + 1 < doubled.len() && doubled[j + 1] <= doubled[i] + width {
                j += 1;
            }

            next[i] = j;
        }

        Some(Self {
            modulus,
            width,
            points,
            doubled,
            next,
        })
    }

    fn additional(&self, left: usize, right: usize) -> usize {
        assert!(left < right);
        assert!(right < self.doubled.len());

        let mut current = left;
        let mut count = 0;

        while self.doubled[current] + self.width < self.doubled[right] {
            let next = self.next[current].min(right - 1);

            assert!(next > current);

            current = next;
            count += 1;
        }

        count
    }

    fn costs(&self, forced_starts: &[usize]) -> (usize, Vec<usize>) {
        let n = self.points.len();
        let mut costs = vec![usize::MAX; self.modulus];

        if forced_starts.is_empty() {
            let mut minimum = usize::MAX;

            for i in 0..n {
                let cost = 1 + self.additional(i, i + n);

                costs[self.points[i]] = cost;
                minimum = minimum.min(cost);
            }

            return (minimum, costs);
        }

        let forced_count = forced_starts.len();

        let mut anchors: Vec<usize> = forced_starts
            .iter()
            .map(|x| self.points.binary_search(x).unwrap())
            .collect();

        anchors.sort_unstable();
        anchors.dedup();

        let k = anchors.len();
        let mut gap_costs = Vec::with_capacity(k);

        for j in 0..k {
            let left = anchors[j];

            let right = if j + 1 < k {
                anchors[j + 1]
            } else {
                anchors[0] + n
            };

            gap_costs.push(self.additional(left, right));
        }

        let total_extra: usize = gap_costs.iter().sum();
        let base = forced_count + total_extra;

        for i in 0..n {
            let p = anchors.partition_point(|&a| a <= i);

            if p > 0 && anchors[p - 1] == i {
                costs[self.points[i]] = base + 1;
                continue;
            }

            let (gap, left, middle, right) = if p == 0 {
                (k - 1, anchors[k - 1], i + n, anchors[0] + n)
            } else {
                (
                    p - 1,
                    anchors[p - 1],
                    i,
                    if p < k { anchors[p] } else { anchors[0] + n },
                )
            };

            let extra = total_extra - gap_costs[gap]
                + self.additional(left, middle)
                + self.additional(middle, right);

            costs[self.points[i]] = forced_count + 1 + extra;
        }

        (base, costs)
    }
}

fn subset_starts(modulus: usize, mask: usize) -> Vec<usize> {
    (0..modulus)
        .filter(|&x| mask & (1usize << x) != 0)
        .collect()
}

fn covers_small(modulus: usize, width: usize, mask: usize) -> bool {
    let mut covered = 0usize;

    for start in subset_starts(modulus, mask) {
        for j in 0..width {
            covered |= 1usize << ((start + j) % modulus);
        }
    }

    covered == (1usize << modulus) - 1
}

fn verify_mandatory_oracle() {
    let mut checks = 0usize;

    for modulus in 2..=6 {
        for width in 1..=modulus {
            for available in 0..(1usize << modulus) {
                let starts = subset_starts(modulus, available);

                let mut covering = Vec::new();
                let mut sub = available;

                loop {
                    if covers_small(modulus, width, sub) {
                        covering.push(sub);
                    }

                    if sub == 0 {
                        break;
                    }

                    sub = (sub - 1) & available;
                }

                let cover = Cover::new(modulus, width, &starts);

                assert_eq!(cover.is_some(), !covering.is_empty());

                checks += 1;

                let Some(cover) = cover else {
                    continue;
                };

                let mut forced = available;

                loop {
                    let forced_starts = subset_starts(modulus, forced);

                    let (base, costs) = cover.costs(&forced_starts);

                    let expected = covering
                        .iter()
                        .filter(|&&s| s & forced == forced)
                        .map(|&s| s.count_ones() as usize)
                        .min()
                        .unwrap();

                    assert_eq!(base, expected);

                    checks += 1;

                    for &x in &starts {
                        let bit = 1usize << x;
                        let required = forced | bit;

                        let expected = covering
                            .iter()
                            .filter(|&&s| s & required == required)
                            .map(|&s| s.count_ones() as usize)
                            .min()
                            .unwrap();

                        let actual = if forced & bit != 0 { base } else { costs[x] };

                        assert_eq!(
                            actual, expected,
                            "m={modulus} w={width} available={available} forced={forced} x={x}"
                        );

                        checks += 1;
                    }

                    if forced == 0 {
                        break;
                    }

                    forced = (forced - 1) & available;
                }
            }
        }
    }

    let duplicate = Cover::new(8, 4, &[0, 4]).unwrap();

    let (base, costs) = duplicate.costs(&[0, 0]);

    assert_eq!(base, 3);
    assert_eq!(costs[0], 4);
    assert_eq!(costs[4], 3);

    println!("M7J3_MANDATORY_ORACLE_CHECKS={checks}");
    println!("M7J3_DUPLICATE_ANCHOR_CONTROL=PASS");
    println!("M7J3_MANDATORY_ORACLE=PASS");
}

fn full_track(orientation: usize, track: usize) -> bool {
    let axis = if track < 2 {
        orientation / 2
    } else {
        orientation % 2
    };

    track % 2 == axis
}

fn orientation_name(orientation: usize) -> &'static str {
    ["AA", "AC", "CA", "CC"][orientation]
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
            for t in 0..4 {
                starts[n][t] = baseline::start_at(beta, t / 2, t % 2, n);
            }

            pulses[n] = baseline::pulse_at(n);
        }

        Self {
            beta,
            starts,
            pulses,
        }
    }

    fn start(&self, orientation: usize, track: usize, n: usize) -> usize {
        let a = self.starts[n][track];

        if full_track(orientation, track) {
            a
        } else {
            (a + M - W) % M
        }
    }

    fn width(orientation: usize, track: usize) -> usize {
        if full_track(orientation, track) {
            W
        } else {
            2 * W
        }
    }

    fn pulse_spread(&self, schedule: &[usize]) -> i64 {
        let min = schedule.iter().map(|&n| self.pulses[n]).min().unwrap();

        let max = schedule.iter().map(|&n| self.pulses[n]).max().unwrap();

        max - min
    }
}

fn add_range(counts: &mut [i32], identities: &mut [usize], start: usize, end: usize, n: usize) {
    counts[start] += 1;
    counts[end] -= 1;

    identities[start] ^= n;
    identities[end] ^= n;
}

fn discover_mandatory(
    field: &Field,
    orientation: usize,
    track: usize,
    pool: &[usize],
    forced: &mut [bool],
) -> bool {
    let width = Field::width(orientation, track);

    let mut counts = vec![0i32; M + 1];
    let mut identities = vec![0usize; M + 1];

    for &n in pool {
        let start = field.start(orientation, track, n);

        let end = start + width;

        add_range(&mut counts, &mut identities, start, end.min(M), n);

        if end > M {
            add_range(&mut counts, &mut identities, 0, end - M, n);
        }
    }

    let mut count = 0i32;
    let mut identity = 0usize;
    let mut complete = true;

    for z in 0..M {
        count += counts[z];
        identity ^= identities[z];

        assert!(count >= 0);

        if count == 0 {
            complete = false;
        }

        if count == 1 {
            assert!(identity > 0);
            assert!(identity < forced.len());

            forced[identity] = true;
        }
    }

    complete
}

#[derive(Debug)]
struct Outcome {
    excluded: bool,
    remaining: usize,
    mandatory: usize,
    rounds: usize,
    reason: &'static str,
}

fn outcome(
    excluded: bool,
    pool: &[usize],
    forced: &[bool],
    rounds: usize,
    reason: &'static str,
) -> Outcome {
    Outcome {
        excluded,
        remaining: pool.len(),
        mandatory: forced.iter().filter(|&&v| v).count(),
        rounds,
        reason,
    }
}

fn propagate(
    field: &Field,
    orientation: usize,
    horizon: usize,
    budget: usize,
    witness: Option<&[usize]>,
) -> Outcome {
    let mut pool: Vec<usize> = (1..=horizon).collect();

    let mut forced = vec![false; horizon + 1];

    for round in 1..=MAX_ROUNDS {
        if let Some(w) = witness {
            assert!(w.iter().all(|n| { pool.binary_search(n).is_ok() }));
        }

        if pool.is_empty() {
            return outcome(true, &pool, &forced, round, "empty_pool");
        }

        if field.pulse_spread(&pool) == 0 {
            return outcome(true, &pool, &forced, round, "constant_pulse");
        }

        for track in 0..4 {
            let complete = discover_mandatory(field, orientation, track, &pool, &mut forced);

            if !complete {
                return outcome(true, &pool, &forced, round, "uncovered_position");
            }
        }

        let required: Vec<usize> = pool.iter().copied().filter(|&n| forced[n]).collect();

        if let Some(w) = witness {
            assert!(required.iter().all(|n| { w.binary_search(n).is_ok() }));
        }

        if required.len() > budget {
            return outcome(true, &pool, &forced, round, "mandatory_budget");
        }

        let mut remove = vec![false; horizon + 1];

        for track in 0..4 {
            let width = Field::width(orientation, track);

            let starts: Vec<usize> = pool
                .iter()
                .map(|&n| field.start(orientation, track, n))
                .collect();

            let cover = Cover::new(M, width, &starts).unwrap();

            let anchors: Vec<usize> = required
                .iter()
                .map(|&n| field.start(orientation, track, n))
                .collect();

            let (minimum, costs) = cover.costs(&anchors);

            if minimum > budget {
                return outcome(true, &pool, &forced, round, "scalar_budget");
            }

            for &n in &pool {
                if forced[n] {
                    continue;
                }

                let start = field.start(orientation, track, n);

                if costs[start] > budget {
                    remove[n] = true;
                }
            }
        }

        if let Some(w) = witness {
            assert!(w.iter().all(|&n| !remove[n]));
        }

        let before = pool.len();

        pool.retain(|&n| !remove[n]);

        if pool.len() == before {
            return outcome(false, &pool, &forced, round, "fixed_point");
        }
    }

    outcome(false, &pool, &forced, MAX_ROUNDS, "round_limit")
}

#[derive(Clone)]
struct Row {
    beta: i64,
    budget: usize,
    lower: usize,
    upper: usize,
    actual: usize,
    schedule: Vec<usize>,
}

fn read_rows() -> Vec<Row> {
    let schedules = std::fs::read_to_string("m7j2-schedules.csv").unwrap();

    let mut by_key = BTreeMap::new();

    for line in schedules.lines().skip(1) {
        let p: Vec<&str> = line.split(',').collect();

        assert_eq!(p.len(), 6);

        let beta: i64 = p[0].parse().unwrap();
        let budget: usize = p[1].parse().unwrap();

        let actual: usize = p[2].parse().unwrap();
        let deadline: usize = p[3].parse().unwrap();

        let schedule: Vec<usize> = p[5].split(';').map(|s| s.parse().unwrap()).collect();

        assert_eq!(schedule.len(), actual);
        assert_eq!(schedule.last(), Some(&deadline));
        assert!(schedule.windows(2).all(|w| w[0] < w[1]));

        assert!(by_key.insert((beta, budget), schedule).is_none());
    }

    let input = std::fs::read_to_string("m7j2-frontier.csv").unwrap();

    let mut rows = Vec::new();

    for line in input.lines().skip(1) {
        let p: Vec<&str> = line.split(',').collect();

        assert_eq!(p.len(), 9);

        let beta: i64 = p[0].parse().unwrap();
        let budget: usize = p[1].parse().unwrap();
        let lower: usize = p[2].parse().unwrap();
        let upper: usize = p[3].parse().unwrap();
        let actual: usize = p[6].parse().unwrap();

        let schedule = by_key.remove(&(beta, budget)).unwrap();

        assert_eq!(actual, schedule.len());
        assert!(actual <= budget);
        assert_eq!(schedule.last(), Some(&upper));
        assert!(lower <= upper);

        rows.push(Row {
            beta,
            budget,
            lower,
            upper,
            actual,
            schedule,
        });
    }

    assert!(by_key.is_empty());
    assert_eq!(rows.len(), 28);

    rows
}

fn certify_witness(field: &Field, row: &Row) {
    assert!(field.pulse_spread(&row.schedule) > 84);

    let mut widths = [0usize; 4];

    for track in 0..4 {
        let partition = baseline::partition_at(row.beta, track / 2, track % 2, &row.schedule);

        widths[track] = partition.1;
    }

    let orientation = (0..4)
        .find(|&o| (0..4).all(|t| widths[t] <= if full_track(o, t) { 1 } else { 2 }))
        .expect("invalid inherited schedule");

    let result = propagate(
        field,
        orientation,
        row.upper,
        row.budget,
        Some(&row.schedule),
    );

    assert!(
        !result.excluded,
        "known witness excluded: beta={} budget={} result={result:?}",
        row.beta, row.budget
    );

    println!(
        "WITNESS_CONTROL beta={} budget={} orientation={} deadline={} survivors={} mandatory={} rounds={}",
        row.beta,
        row.budget,
        orientation_name(orientation),
        row.upper,
        result.remaining,
        result.mandatory,
        result.rounds
    );
}

fn excluded(field: &Field, horizon: usize, budget: usize) -> bool {
    let mut excluded_count = 0;
    let mut descriptions = Vec::new();

    for orientation in 0..4 {
        let result = propagate(field, orientation, horizon, budget, None);

        if result.excluded {
            excluded_count += 1;
        }

        descriptions.push(format!(
            "{}:{}:{}:{}:{}",
            orientation_name(orientation),
            result.reason,
            result.remaining,
            result.mandatory,
            result.rounds
        ));
    }

    let impossible = excluded_count == 4;

    println!(
        "PROBE beta={} budget={} horizon={} excluded={}/4 result={} details={}",
        field.beta,
        budget,
        horizon,
        excluded_count,
        if impossible {
            "IMPOSSIBLE"
        } else {
            "UNRESOLVED"
        },
        descriptions.join(";")
    );

    impossible
}

fn strengthen(field: &Field, row: &Row) -> usize {
    if row.lower == row.upper {
        return row.lower;
    }

    if !excluded(field, row.lower, row.budget) {
        return row.lower;
    }

    let mut proven_lower = row.lower + 1;

    if proven_lower == row.upper {
        return proven_lower;
    }

    if excluded(field, row.upper - 1, row.budget) {
        return row.upper;
    }

    let mut search_upper = row.upper - 1;

    while proven_lower < search_upper {
        let mid = proven_lower + (search_upper - proven_lower) / 2;

        if excluded(field, mid, row.budget) {
            proven_lower = mid + 1;
        } else {
            search_upper = mid;
        }
    }

    proven_lower
}

fn main() {
    println!("MILESTONE=M7j.3");

    verify_mandatory_oracle();

    let rows = read_rows();

    let mut improved = 0usize;
    let mut exact = 0usize;
    let mut controls = 0usize;

    for beta in [2i64, 7] {
        let field = Field::new(beta);

        let selected: Vec<&Row> = rows.iter().filter(|r| r.beta == beta).collect();

        let mut previous_lower = usize::MAX;

        for row in selected {
            certify_witness(&field, row);
            controls += 1;

            let calculated = strengthen(&field, row);

            let lower = calculated.min(previous_lower);

            assert!(lower >= row.lower);
            assert!(lower <= row.upper);

            previous_lower = lower;

            if lower > row.lower {
                improved += 1;
            }

            let status = if lower == row.upper {
                exact += 1;
                "EXACT"
            } else {
                "BOUNDED"
            };

            println!(
                "FRONTIER {},{},{},{},{},{},{},{},{}",
                beta,
                row.budget,
                lower,
                row.upper,
                lower * T,
                row.upper * T,
                row.actual,
                row.lower,
                status
            );
        }
    }

    assert_eq!(controls, 28);

    println!("M7J3_WITNESS_CONTROLS={controls}");
    println!("M7J3_IMPROVED_LOWER_ROWS={improved}");
    println!("M7J3_EXACT_ROWS={exact}");
    println!("M7J3_CERTIFIED_FRONTIER_ROWS=28");
    println!("M7J3_COMPLETE=PASS");
}
