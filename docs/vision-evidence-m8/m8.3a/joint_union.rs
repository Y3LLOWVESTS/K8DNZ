use std::collections::BTreeMap;

pub const MAX_SEEDS: usize = 16;
pub const MAX_HORIZON: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JointError {
    EmptySeedSet,
    TooManySeeds,
    DuplicateSeed,
    UnsupportedHorizon,
    UnequalHorizons,
    UnsupportedSelection,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry<T> {
    pub output: Vec<T>,
    pub witnesses: BTreeMap<u32, Vec<usize>>,
}

impl<T> Entry<T> {
    pub fn canonical(&self) -> Option<(u32, &[usize])> {
        self.witnesses
            .iter()
            .next()
            .map(|(&seed, schedule)| {
                (seed, schedule.as_slice())
            })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JointStats {
    pub tagged_schedules: u128,
    pub tagged_distinct: u128,
    pub distinct_outputs: u128,
    pub shared_outputs: u128,
    pub per_seed: BTreeMap<u32, u128>,
    pub intersections: BTreeMap<(u32, u32), u128>,
}

impl JointStats {
    pub fn within_seed_redundancy(&self) -> u128 {
        self.tagged_schedules - self.tagged_distinct
    }

    pub fn cross_seed_redundancy(&self) -> u128 {
        self.tagged_distinct - self.distinct_outputs
    }

    pub fn equivalent(&self, a: u32, b: u32) -> Option<bool> {
        let da = *self.per_seed.get(&a)?;
        let db = *self.per_seed.get(&b)?;

        if a == b {
            return Some(true);
        }

        let key = (a.min(b), a.max(b));
        let overlap = *self.intersections.get(&key)?;

        Some(da == db && overlap == da)
    }
}

#[derive(Debug)]
pub struct JointIndex<T> {
    horizon: usize,
    selected: usize,
    seeds: Vec<u32>,
    entries: Vec<Entry<T>>,
}

fn choose(n: usize, k: usize) -> u128 {
    let k = k.min(n - k);
    let mut result = 1u128;

    for i in 1..=k {
        result = result * (n - k + i) as u128
            / i as u128;
    }

    result
}

fn enumerate<T: Copy + Ord>(
    stream: &[T],
    seed: u32,
    start: usize,
    remaining: usize,
    output: &mut Vec<T>,
    schedule: &mut Vec<usize>,
    table: &mut BTreeMap<Vec<T>, BTreeMap<u32, Vec<usize>>>,
) {
    if remaining == 0 {
        table
            .entry(output.clone())
            .or_default()
            .entry(seed)
            .or_insert_with(|| schedule.clone());

        return;
    }

    if remaining > stream.len() - start {
        return;
    }

    let last = stream.len() - remaining;

    for index in start..=last {
        output.push(stream[index]);
        schedule.push(index + 1);

        enumerate(
            stream,
            seed,
            index + 1,
            remaining - 1,
            output,
            schedule,
            table,
        );

        schedule.pop();
        output.pop();
    }
}

impl<T: Copy + Ord> JointIndex<T> {
    pub fn new(
        sources: &[(u32, Vec<T>)],
        selected: usize,
    ) -> Result<Self, JointError> {
        if sources.is_empty() {
            return Err(JointError::EmptySeedSet);
        }

        if sources.len() > MAX_SEEDS {
            return Err(JointError::TooManySeeds);
        }

        let horizon = sources[0].1.len();

        if horizon > MAX_HORIZON {
            return Err(JointError::UnsupportedHorizon);
        }

        if sources.iter().any(|(_, s)| s.len() != horizon) {
            return Err(JointError::UnequalHorizons);
        }

        if selected > horizon {
            return Err(JointError::UnsupportedSelection);
        }

        let mut seeds: Vec<u32> =
            sources.iter().map(|(seed, _)| *seed).collect();

        seeds.sort_unstable();

        if seeds.windows(2).any(|w| w[0] == w[1]) {
            return Err(JointError::DuplicateSeed);
        }

        let mut table = BTreeMap::new();

        for (seed, stream) in sources {
            enumerate(
                stream,
                *seed,
                0,
                selected,
                &mut Vec::with_capacity(selected),
                &mut Vec::with_capacity(selected),
                &mut table,
            );
        }

        let entries = table
            .into_iter()
            .map(|(output, witnesses)| Entry {
                output,
                witnesses,
            })
            .collect();

        Ok(Self {
            horizon,
            selected,
            seeds,
            entries,
        })
    }

    pub fn entries(&self) -> &[Entry<T>] {
        &self.entries
    }

    pub fn capacity(&self) -> u128 {
        self.entries.len() as u128
    }

    pub fn rank(&self, target: &[T]) -> Option<u128> {
        self.entries
            .binary_search_by(|entry| {
                entry.output.as_slice().cmp(target)
            })
            .ok()
            .map(|index| index as u128)
    }

    pub fn unrank(&self, rank: u128) -> Option<&Entry<T>> {
        if rank >= self.capacity() {
            return None;
        }

        self.entries.get(rank as usize)
    }

    pub fn stats(&self) -> JointStats {
        let mut per_seed = BTreeMap::new();
        let mut intersections = BTreeMap::new();

        for (i, &a) in self.seeds.iter().enumerate() {
            per_seed.insert(a, 0u128);

            for &b in &self.seeds[i + 1..] {
                intersections.insert((a, b), 0u128);
            }
        }

        let mut shared_outputs = 0u128;

        for entry in &self.entries {
            let support: Vec<u32> =
                entry.witnesses.keys().copied().collect();

            if support.len() > 1 {
                shared_outputs += 1;
            }

            for (i, &a) in support.iter().enumerate() {
                *per_seed.get_mut(&a).unwrap() += 1;

                for &b in &support[i + 1..] {
                    *intersections
                        .get_mut(&(a, b))
                        .unwrap() += 1;
                }
            }
        }

        JointStats {
            tagged_schedules: self.seeds.len() as u128
                * choose(self.horizon, self.selected),
            tagged_distinct: per_seed.values().sum(),
            distinct_outputs: self.capacity(),
            shared_outputs,
            per_seed,
            intersections,
        }
    }
}
