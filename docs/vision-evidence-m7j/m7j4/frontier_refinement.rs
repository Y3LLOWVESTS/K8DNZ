use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

#[allow(dead_code)]
mod prior {
    include!("mandatory_coverage.rs");

    pub struct Model(Field);

    impl Model {
        pub fn new(beta: i64) -> Self {
            Self(Field::new(beta))
        }

        pub fn pulse(&self, n: usize) -> i64 {
            self.0.pulses[n]
        }

        pub fn start(&self, orientation: usize, track: usize, n: usize) -> usize {
            self.0.start(orientation, track, n)
        }

        pub fn width(orientation: usize, track: usize) -> usize {
            Field::width(orientation, track)
        }

        pub fn certify(&self, schedule: &[usize]) {
            assert!(!schedule.is_empty());

            assert!(schedule.iter().all(|&n| n > 0 && n <= 65_536));

            assert!(schedule.windows(2).all(|w| w[0] < w[1]));

            assert!(self.0.pulse_spread(schedule) > 84);

            for branch in 0..2 {
                let a = baseline::partition_at(self.0.beta, branch, 0, schedule);

                let c = baseline::partition_at(self.0.beta, branch, 1, schedule);

                assert!((a.1 == 1 && c.1 <= 2) || (c.1 == 1 && a.1 <= 2));
            }
        }

        pub fn root(
            &self,
            orientation: usize,
            horizon: usize,
            budget: usize,
        ) -> Option<(Vec<usize>, Vec<usize>)> {
            let field = &self.0;

            let mut pool: Vec<usize> = (1..=horizon).collect();

            let mut forced = vec![false; horizon + 1];

            for _ in 0..MAX_ROUNDS {
                if pool.is_empty() {
                    return None;
                }

                if field.pulse_spread(&pool) == 0 {
                    return None;
                }

                for track in 0..4 {
                    if !discover_mandatory(field, orientation, track, &pool, &mut forced) {
                        return None;
                    }
                }

                let required: Vec<usize> = pool.iter().copied().filter(|&n| forced[n]).collect();

                if required.len() > budget {
                    return None;
                }

                let mut remove = vec![false; horizon + 1];

                for track in 0..4 {
                    let width = Field::width(orientation, track);

                    let starts: Vec<usize> = pool
                        .iter()
                        .map(|&n| field.start(orientation, track, n))
                        .collect();

                    let anchors: Vec<usize> = required
                        .iter()
                        .map(|&n| field.start(orientation, track, n))
                        .collect();

                    let cover = Cover::new(M, width, &starts)?;

                    let (minimum, costs) = cover.costs(&anchors);

                    if minimum > budget {
                        return None;
                    }

                    for &n in &pool {
                        if !forced[n] {
                            let start = field.start(orientation, track, n);

                            if costs[start] > budget {
                                remove[n] = true;
                            }
                        }
                    }
                }

                let before = pool.len();

                pool.retain(|&n| !remove[n]);

                if pool.len() == before {
                    return Some((pool, required));
                }
            }

            let required = pool.iter().copied().filter(|&n| forced[n]).collect();

            Some((pool, required))
        }
    }
}

const M: usize = 32_768;
const T: usize = 255;
const MAX_HORIZON: usize = 1_024;
const MAX_NODES: usize = 6_000;
const MAX_PROBES: usize = 5;

type Clause = Vec<usize>;

#[derive(Debug)]
enum ResultKind {
    Found(Vec<usize>),
    No,
    Unknown,
}

#[derive(Default)]
struct Stats {
    nodes: usize,
    empty_cuts: usize,
    budget_cuts: usize,
    packing_cuts: usize,
    gain_cuts: usize,
    pulse_cuts: usize,
    limit_hits: usize,
    weak_pulse_leaves: usize,
}

struct Solver<'a> {
    clauses: &'a [Clause],
    pulses: &'a [i64],
    require_pulse: bool,
    node_limit: usize,
    stats: Stats,
}

impl<'a> Solver<'a> {
    fn new(
        clauses: &'a [Clause],
        pulses: &'a [i64],
        require_pulse: bool,
        node_limit: usize,
    ) -> Self {
        Self {
            clauses,
            pulses,
            require_pulse,
            node_limit,
            stats: Stats::default(),
        }
    }

    fn finish(&mut self, available: &[bool], picked: &[usize], budget: usize) -> ResultKind {
        if !self.require_pulse {
            return ResultKind::Found(picked.to_vec());
        }

        assert!(!picked.is_empty());

        let min = picked.iter().map(|&n| self.pulses[n]).min().unwrap();

        let max = picked.iter().map(|&n| self.pulses[n]).max().unwrap();

        if max - min > 84 {
            return ResultKind::Found(picked.to_vec());
        }

        let room = picked.len() < budget;

        let mut differing_available = false;

        if room {
            for n in 1..available.len() {
                if !available[n] {
                    continue;
                }

                let pulse = self.pulses[n];

                if pulse != min {
                    differing_available = true;
                }

                if max.max(pulse) - min.min(pulse) > 84 {
                    let mut result = picked.to_vec();
                    result.push(n);

                    return ResultKind::Found(result);
                }
            }
        }

        if min == max && (!room || !differing_available) {
            self.stats.pulse_cuts += 1;

            return ResultKind::No;
        }

        self.stats.weak_pulse_leaves += 1;

        ResultKind::Unknown
    }

    fn search(
        &mut self,
        mut available: Vec<bool>,
        remaining: Vec<usize>,
        picked: &mut Vec<usize>,
        budget: usize,
    ) -> ResultKind {
        if self.stats.nodes >= self.node_limit {
            self.stats.limit_hits += 1;

            return ResultKind::Unknown;
        }

        self.stats.nodes += 1;

        if picked.len() > budget {
            self.stats.budget_cuts += 1;

            return ResultKind::No;
        }

        if remaining.is_empty() {
            return self.finish(&available, picked, budget);
        }

        let slots = budget - picked.len();

        if slots == 0 {
            self.stats.budget_cuts += 1;

            return ResultKind::No;
        }

        let mut counts = Vec::with_capacity(remaining.len());

        let mut gain = vec![0usize; available.len()];

        for &id in &remaining {
            let mut count = 0usize;

            for &n in &self.clauses[id] {
                if available[n] {
                    count += 1;
                    gain[n] += 1;
                }
            }

            if count == 0 {
                self.stats.empty_cuts += 1;

                return ResultKind::No;
            }

            counts.push((count, id));
        }

        let max_gain = gain.iter().copied().max().unwrap_or(0);

        if max_gain == 0 || remaining.len() > slots * max_gain {
            self.stats.gain_cuts += 1;

            return ResultKind::No;
        }

        counts.sort_unstable();

        let mut used = vec![false; available.len()];
        let mut packed = 0usize;

        for &(_, id) in &counts {
            let overlaps = self.clauses[id].iter().any(|&n| available[n] && used[n]);

            if overlaps {
                continue;
            }

            packed += 1;

            for &n in &self.clauses[id] {
                if available[n] {
                    used[n] = true;
                }
            }

            if packed > slots {
                self.stats.packing_cuts += 1;

                return ResultKind::No;
            }
        }

        let branch_id = counts[0].1;

        let mut choices: Vec<usize> = self.clauses[branch_id]
            .iter()
            .copied()
            .filter(|&n| available[n])
            .collect();

        choices.sort_unstable_by_key(|&n| (Reverse(gain[n]), n));

        let mut unknown = false;

        for n in choices {
            available[n] = false;

            let child_remaining: Vec<usize> = remaining
                .iter()
                .copied()
                .filter(|&id| self.clauses[id].binary_search(&n).is_err())
                .collect();

            picked.push(n);

            let result = self.search(available.clone(), child_remaining, picked, budget);

            picked.pop();

            match result {
                ResultKind::Found(schedule) => {
                    return ResultKind::Found(schedule);
                }
                ResultKind::No => {}
                ResultKind::Unknown => {
                    unknown = true;
                }
            }

            if self.stats.nodes >= self.node_limit {
                unknown = true;
                break;
            }
        }

        if unknown {
            ResultKind::Unknown
        } else {
            ResultKind::No
        }
    }

    fn run(&mut self, pool: &[usize], forced: &[usize], budget: usize) -> ResultKind {
        let mut available = vec![false; self.pulses.len()];

        for &n in pool {
            available[n] = true;
        }

        for &n in forced {
            assert!(available[n]);
            available[n] = false;
        }

        let remaining: Vec<usize> = (0..self.clauses.len())
            .filter(|&id| {
                !forced
                    .iter()
                    .any(|n| self.clauses[id].binary_search(n).is_ok())
            })
            .collect();

        self.search(available, remaining, &mut forced.to_vec(), budget)
    }
}

fn verify_solver() {
    let pool = vec![1, 2, 3];
    let pulses = vec![0i64; 4];

    let all_clauses: Vec<Clause> = (1usize..8)
        .map(|mask| (1..=3).filter(|&n| mask & (1 << (n - 1)) != 0).collect())
        .collect();

    let mut checks = 0usize;

    for mask in 0usize..128 {
        let clauses: Vec<Clause> = all_clauses
            .iter()
            .enumerate()
            .filter(|(i, _)| mask & (1 << i) != 0)
            .map(|(_, clause)| clause.clone())
            .collect();

        for forced_mask in 0usize..8 {
            let forced: Vec<usize> = (1..=3)
                .filter(|&n| forced_mask & (1 << (n - 1)) != 0)
                .collect();

            for budget in 0..=3 {
                let expected = (0usize..8).any(|s| {
                    if s.count_ones() as usize > budget {
                        return false;
                    }

                    if s & forced_mask != forced_mask {
                        return false;
                    }

                    clauses
                        .iter()
                        .all(|clause| clause.iter().any(|&n| s & (1 << (n - 1)) != 0))
                });

                let mut solver = Solver::new(&clauses, &pulses, false, 10_000);

                let result = solver.run(&pool, &forced, budget);

                match result {
                    ResultKind::Found(schedule) => {
                        assert!(expected);
                        assert!(schedule.len() <= budget);

                        assert!(forced.iter().all(|n| { schedule.contains(n) }));

                        assert!(clauses
                            .iter()
                            .all(|c| { c.iter().any(|n| { schedule.contains(n) }) }));
                    }
                    ResultKind::No => {
                        assert!(!expected);
                    }
                    ResultKind::Unknown => {
                        panic!("small oracle unresolved");
                    }
                }

                checks += 1;
            }
        }
    }

    assert_eq!(checks, 4_096);

    let clauses = vec![vec![1]];

    let mut limited = Solver::new(&clauses, &pulses, false, 0);

    assert!(matches!(limited.run(&pool, &[], 1), ResultKind::Unknown));

    let mut constant = Solver::new(&clauses, &pulses, true, 100);

    assert!(matches!(constant.run(&pool, &[], 2), ResultKind::No));

    let strong_pulses = vec![0, 0, 127, 0];

    let mut strong = Solver::new(&clauses, &strong_pulses, true, 100);

    assert!(matches!(strong.run(&pool, &[], 2), ResultKind::Found(_)));

    let weak_pulses = vec![0, 0, 1, 0];

    let mut weak = Solver::new(&clauses, &weak_pulses, true, 100);

    assert!(matches!(weak.run(&pool, &[], 2), ResultKind::Unknown));

    println!("M7J4_SOLVER_ORACLE_CHECKS={checks}");
    println!("M7J4_RESOURCE_LIMIT_CONTROL=PASS");
    println!("M7J4_PULSE_CONTROLS=PASS");
    println!("M7J4_SOLVER_ORACLE=PASS");
}

fn build_clauses(model: &prior::Model, orientation: usize, pool: &[usize]) -> Vec<Clause> {
    let mut clauses = Vec::new();

    for track in 0..4 {
        let width = prior::Model::width(orientation, track);

        let intervals: Vec<(usize, usize)> = pool
            .iter()
            .map(|&n| (n, model.start(orientation, track, n)))
            .collect();

        let mut endpoints = vec![0usize];

        for &(_, start) in &intervals {
            endpoints.push(start);
            endpoints.push((start + width) % M);
        }

        endpoints.sort_unstable();
        endpoints.dedup();

        for z in endpoints {
            let support: Clause = intervals
                .iter()
                .filter_map(|&(n, start)| {
                    if (z + M - start) % M < width {
                        Some(n)
                    } else {
                        None
                    }
                })
                .collect();

            assert!(support.windows(2).all(|w| w[0] < w[1]));

            clauses.push(support);
        }
    }

    clauses.sort_unstable();
    clauses.dedup();

    clauses.sort_unstable_by(|a, b| a.len().cmp(&b.len()).then(a.cmp(b)));

    clauses
}

fn verify_clause_reduction(
    model: &prior::Model,
    orientation: usize,
    pool: &[usize],
    schedule: &[usize],
) {
    let clauses = build_clauses(model, orientation, pool);

    let reduced = clauses
        .iter()
        .all(|clause| clause.iter().any(|n| schedule.binary_search(n).is_ok()));

    let mut direct = true;

    for track in 0..4 {
        let width = prior::Model::width(orientation, track);

        let mut covered = vec![false; M];

        for &n in schedule {
            let start = model.start(orientation, track, n);

            for j in 0..width {
                covered[(start + j) % M] = true;
            }
        }

        direct &= covered.iter().all(|&v| v);
    }

    assert_eq!(reduced, direct);
}

fn verify_reduction_controls() {
    let mut checks = 0usize;

    for beta in [2i64, 7] {
        let model = prior::Model::new(beta);

        let pool: Vec<usize> = (1..=150).collect();

        for orientation in 0..4 {
            for stride in [1usize, 2, 3, 7] {
                let schedule: Vec<usize> = pool.iter().copied().step_by(stride).collect();

                verify_clause_reduction(&model, orientation, &pool, &schedule);

                checks += 1;
            }
        }
    }

    assert_eq!(checks, 32);

    println!("M7J4_CLAUSE_REDUCTION_CHECKS={checks}");
    println!("M7J4_CLAUSE_REDUCTION=PASS");
}

#[derive(Clone)]
struct Row {
    beta: i64,
    budget: usize,
    lower: usize,
    previous_lower: usize,
    previous_upper: usize,
    schedule: Vec<usize>,
}

impl Row {
    fn upper(&self) -> usize {
        *self.schedule.last().unwrap()
    }
}

fn read_rows() -> Vec<Row> {
    let input = std::fs::read_to_string("m7j3-schedules.csv").unwrap();

    let mut schedules = BTreeMap::new();

    for line in input.lines().skip(1) {
        let p: Vec<&str> = line.split(',').collect();

        assert_eq!(p.len(), 6);

        let beta: i64 = p[0].parse().unwrap();
        let budget: usize = p[1].parse().unwrap();
        let actual: usize = p[2].parse().unwrap();
        let deadline: usize = p[3].parse().unwrap();

        let schedule: Vec<usize> = p[5].split(';').map(|v| v.parse().unwrap()).collect();

        assert_eq!(schedule.len(), actual);
        assert_eq!(schedule.last(), Some(&deadline));
        assert!(actual <= budget);
        assert!(schedule.windows(2).all(|w| w[0] < w[1]));

        assert!(schedules.insert((beta, budget), schedule,).is_none());
    }

    let input = std::fs::read_to_string("m7j3-frontier.csv").unwrap();

    let rows: Vec<Row> = input
        .lines()
        .skip(1)
        .map(|line| {
            let p: Vec<&str> = line.split(',').collect();

            assert_eq!(p.len(), 9);

            let beta: i64 = p[0].parse().unwrap();
            let budget: usize = p[1].parse().unwrap();
            let lower: usize = p[2].parse().unwrap();
            let upper: usize = p[3].parse().unwrap();

            let schedule = schedules.remove(&(beta, budget)).unwrap();

            assert_eq!(schedule.last(), Some(&upper));
            assert!(lower <= upper);

            Row {
                beta,
                budget,
                lower,
                previous_lower: lower,
                previous_upper: upper,
                schedule,
            }
        })
        .collect();

    assert!(schedules.is_empty());
    assert_eq!(rows.len(), 28);

    assert!(rows
        .windows(2)
        .all(|w| { (w[0].beta, w[0].budget) < (w[1].beta, w[1].budget) }));

    rows
}

fn check_inherited(model: &prior::Model, row: &Row) {
    model.certify(&row.schedule);

    if row.upper() > MAX_HORIZON {
        return;
    }

    let mut found = false;

    for orientation in 0..4 {
        let Some((pool, forced)) = model.root(orientation, row.upper(), row.budget) else {
            continue;
        };

        if !row.schedule.iter().all(|n| pool.binary_search(n).is_ok()) {
            continue;
        }

        if !forced.iter().all(|n| row.schedule.binary_search(n).is_ok()) {
            continue;
        }

        let clauses = build_clauses(model, orientation, &pool);

        if clauses
            .iter()
            .all(|clause| clause.iter().any(|n| row.schedule.binary_search(n).is_ok()))
        {
            verify_clause_reduction(model, orientation, &pool, &row.schedule);

            found = true;
            break;
        }
    }

    assert!(
        found,
        "inherited witness lost: beta={} budget={}",
        row.beta, row.budget
    );
}

fn probe(model: &prior::Model, beta: i64, budget: usize, horizon: usize) -> ResultKind {
    let pulses: Vec<i64> = (0..=horizon).map(|n| model.pulse(n)).collect();

    let mut unknown = false;
    let mut excluded = 0usize;

    for orientation in 0..4 {
        let Some((pool, forced)) = model.root(orientation, horizon, budget) else {
            excluded += 1;

            println!(
                "ORIENTATION beta={beta} budget={budget} horizon={horizon} orientation={orientation} result=ROOT_EXCLUDED"
            );

            continue;
        };

        let clauses = build_clauses(model, orientation, &pool);

        let mut solver = Solver::new(&clauses, &pulses, true, MAX_NODES);

        let result = solver.run(&pool, &forced, budget);

        let status = match &result {
            ResultKind::Found(_) => "FEASIBLE",
            ResultKind::No => "IMPOSSIBLE",
            ResultKind::Unknown => "UNRESOLVED",
        };

        let stats = &solver.stats;

        println!(
            "ORIENTATION beta={beta} budget={budget} horizon={horizon} orientation={orientation} result={status} pool={} forced={} clauses={} nodes={} empty_cuts={} budget_cuts={} packing_cuts={} gain_cuts={} pulse_cuts={} limit_hits={} weak_leaves={}",
            pool.len(),
            forced.len(),
            clauses.len(),
            stats.nodes,
            stats.empty_cuts,
            stats.budget_cuts,
            stats.packing_cuts,
            stats.gain_cuts,
            stats.pulse_cuts,
            stats.limit_hits,
            stats.weak_pulse_leaves
        );

        match result {
            ResultKind::Found(mut schedule) => {
                schedule.sort_unstable();
                schedule.dedup();

                assert!(schedule.len() <= budget);
                assert!(schedule.last().unwrap() <= &horizon);

                model.certify(&schedule);

                println!(
                    "PROBE beta={beta} budget={budget} horizon={horizon} result=FEASIBLE deadline={} readings={}",
                    schedule.last().unwrap(),
                    schedule.len()
                );

                return ResultKind::Found(schedule);
            }
            ResultKind::No => {
                excluded += 1;
            }
            ResultKind::Unknown => {
                unknown = true;
            }
        }
    }

    if excluded == 4 {
        println!("PROBE beta={beta} budget={budget} horizon={horizon} result=IMPOSSIBLE");

        ResultKind::No
    } else {
        assert!(unknown);

        println!(
            "PROBE beta={beta} budget={budget} horizon={horizon} result=UNRESOLVED excluded={excluded}/4"
        );

        ResultKind::Unknown
    }
}

fn next_horizon(row: &Row, tried: &BTreeSet<usize>) -> Option<usize> {
    let lo = row.lower;

    let hi = row.upper().saturating_sub(1).min(MAX_HORIZON);

    if lo > hi {
        return None;
    }

    if !tried.contains(&lo) {
        return Some(lo);
    }

    if !tried.contains(&hi) {
        return Some(hi);
    }

    let mut cuts = vec![lo - 1];

    cuts.extend(tried.range(lo..=hi).copied());

    cuts.push(hi + 1);

    let gap = cuts
        .windows(2)
        .filter(|w| w[1] - w[0] > 1)
        .max_by_key(|w| (w[1] - w[0], Reverse(w[0])))?;

    Some(gap[0] + (gap[1] - gap[0]) / 2)
}

fn accept_schedule(rows: &mut [Row], beta: i64, schedule: &[usize]) {
    let deadline = *schedule.last().unwrap();

    for row in rows.iter_mut() {
        if row.beta != beta || row.budget < schedule.len() {
            continue;
        }

        if deadline < row.upper() {
            assert!(deadline >= row.lower);

            row.schedule = schedule.to_vec();

            println!(
                "UPPER_IMPROVEMENT beta={beta} budget={} deadline={deadline} readings={}",
                row.budget,
                schedule.len()
            );
        }
    }
}

fn monotone_lower_bounds(rows: &mut [Row]) {
    for i in (0..rows.len() - 1).rev() {
        if rows[i].beta == rows[i + 1].beta {
            let lower = rows[i].lower.max(rows[i + 1].lower);

            assert!(lower <= rows[i].upper());

            rows[i].lower = lower;
        }
    }
}

fn pulse_spread(model: &prior::Model, schedule: &[usize]) -> i64 {
    let min = schedule.iter().map(|&n| model.pulse(n)).min().unwrap();

    let max = schedule.iter().map(|&n| model.pulse(n)).max().unwrap();

    max - min
}

fn main() {
    println!("MILESTONE=M7j.4");
    println!("MAX_HORIZON={MAX_HORIZON}");
    println!("MAX_NODES_PER_ORIENTATION={MAX_NODES}");
    println!("MAX_PROBES_PER_ROW={MAX_PROBES}");

    verify_solver();
    verify_reduction_controls();

    let mut rows = read_rows();

    let models = [prior::Model::new(2), prior::Model::new(7)];

    let mut controls = 0usize;

    for row in &rows {
        let model = &models[if row.beta == 2 { 0 } else { 1 }];

        check_inherited(model, row);

        controls += 1;

        println!(
            "WITNESS_CONTROL beta={} budget={} deadline={} result=PASS",
            row.beta,
            row.budget,
            row.upper()
        );
    }

    let mut probes = 0usize;
    let mut feasible = 0usize;
    let mut impossible = 0usize;
    let mut unresolved = 0usize;

    for i in 0..rows.len() {
        let beta = rows[i].beta;
        let budget = rows[i].budget;

        let model = &models[if beta == 2 { 0 } else { 1 }];

        let mut tried = BTreeSet::new();

        for _ in 0..MAX_PROBES {
            let Some(horizon) = next_horizon(&rows[i], &tried) else {
                break;
            };

            assert!(tried.insert(horizon));

            probes += 1;

            match probe(model, beta, budget, horizon) {
                ResultKind::Found(schedule) => {
                    feasible += 1;

                    accept_schedule(&mut rows, beta, &schedule);
                }
                ResultKind::No => {
                    impossible += 1;

                    for row in rows.iter_mut() {
                        if row.beta == beta && row.budget <= budget {
                            row.lower = row.lower.max(horizon + 1);

                            assert!(row.lower <= row.upper());
                        }
                    }
                }
                ResultKind::Unknown => {
                    unresolved += 1;
                }
            }
        }
    }

    monotone_lower_bounds(&mut rows);

    let mut lower_improved = 0usize;
    let mut upper_improved = 0usize;
    let mut exact = 0usize;

    for row in &rows {
        let model = &models[if row.beta == 2 { 0 } else { 1 }];

        model.certify(&row.schedule);

        assert!(row.schedule.len() <= row.budget);
        assert!(row.lower >= row.previous_lower);
        assert!(row.upper() <= row.previous_upper);
        assert!(row.lower <= row.upper());

        if row.lower > row.previous_lower {
            lower_improved += 1;
        }

        if row.upper() < row.previous_upper {
            upper_improved += 1;
        }

        let status = if row.lower == row.upper() {
            exact += 1;
            "EXACT"
        } else {
            "BOUNDED"
        };

        println!(
            "FRONTIER {},{},{},{},{},{},{},{},{},{}",
            row.beta,
            row.budget,
            row.lower,
            row.upper(),
            row.lower * T,
            row.upper() * T,
            row.schedule.len(),
            row.previous_lower,
            row.previous_upper,
            status
        );

        let indices = row
            .schedule
            .iter()
            .map(usize::to_string)
            .collect::<Vec<_>>()
            .join(";");

        println!(
            "SCHEDULE {},{},{},{},{},{}",
            row.beta,
            row.budget,
            row.schedule.len(),
            row.upper(),
            pulse_spread(model, &row.schedule),
            indices
        );
    }

    for pair in rows.windows(2) {
        if pair[0].beta == pair[1].beta {
            assert!(pair[0].lower >= pair[1].lower);
            assert!(pair[0].upper() >= pair[1].upper());
        }
    }

    assert_eq!(controls, 28);
    assert_eq!(probes, feasible + impossible + unresolved);
    assert!(exact >= 2);

    println!("M7J4_INHERITED_WITNESSES={controls}");
    println!("M7J4_TOTAL_PROBES={probes}");
    println!("M7J4_FEASIBLE_PROBES={feasible}");
    println!("M7J4_IMPOSSIBLE_PROBES={impossible}");
    println!("M7J4_UNRESOLVED_PROBES={unresolved}");
    println!("M7J4_IMPROVED_LOWER_ROWS={lower_improved}");
    println!("M7J4_IMPROVED_UPPER_ROWS={upper_improved}");
    println!("M7J4_EXACT_ROWS={exact}");
    println!("M7J4_CERTIFIED_FRONTIER_ROWS=28");
    println!("M7J4_COMPLETE=PASS");
}
