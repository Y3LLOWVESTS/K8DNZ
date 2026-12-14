use std::collections::BTreeMap;

const DEAD: u8 = u8::MAX;
pub const MAX_SEEDS: usize = 16;
pub const MAX_HORIZON: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    EmptySeeds, TooManySeeds, DuplicateSeed, Horizon, UnequalHorizons,
    Selection, Overflow, StateLimit, PositionLimit, Unreachable, RankOutOfRange,
    Invariant,
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub states: u64,
    pub positions: u64,
}
impl Default for Limits {
    fn default() -> Self { Self { states: 250_000, positions: 30_000_000 } }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub distinct: u128,
    pub shared: u128,
}
impl Counts {
    fn add(self, other: Self) -> Result<Self, Error> {
        Ok(Self {
            distinct: self.distinct.checked_add(other.distinct).ok_or(Error::Overflow)?,
            shared: self.shared.checked_add(other.shared).ok_or(Error::Overflow)?,
        })
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Work {
    pub states: u64,
    pub positions: u64,
    pub cache_hits: u64,
    pub branches: u64,
    pub peak_cached_states: usize,
    pub max_depth: usize,
}
impl Work {
    fn position(&mut self, limits: Limits) -> Result<(), Error> {
        self.positions = self.positions.checked_add(1).ok_or(Error::Overflow)?;
        if self.positions > limits.positions { return Err(Error::PositionLimit); }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct State { next: [u8; MAX_SEEDS], remaining: u8 }
impl State {
    fn support(self) -> usize { self.next.iter().filter(|&&p| p != DEAD).count() }
    fn terminal(self) -> Option<Counts> {
        let n = self.support();
        if n == 0 { Some(Counts::default()) }
        else if self.remaining == 0 { Some(Counts { distinct: 1, shared: u128::from(n > 1) }) }
        else { None }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Decoded<T> {
    pub output: Vec<T>,
    pub witnesses: BTreeMap<u32, Vec<usize>>,
}
impl<T> Decoded<T> {
    pub fn canonical(&self) -> Option<(u32, &[usize])> {
        self.witnesses.iter().next().map(|(&s, p)| (s, p.as_slice()))
    }
}

#[derive(Debug)]
pub struct JointAutomaton<T> {
    sources: Vec<(u32, Vec<T>)>,
    horizon: usize,
    root: State,
    limits: Limits,
    counts: Counts,
    memo: BTreeMap<State, Counts>,
    build_work: Work,
}

impl<T: Copy + Ord> JointAutomaton<T> {
    pub fn new(sources: &[(u32, Vec<T>)], selected: usize, limits: Limits) -> Result<Self, Error> {
        if sources.is_empty() { return Err(Error::EmptySeeds); }
        if sources.len() > MAX_SEEDS { return Err(Error::TooManySeeds); }
        let horizon = sources[0].1.len();
        if horizon > MAX_HORIZON { return Err(Error::Horizon); }
        if sources.iter().any(|(_, s)| s.len() != horizon) { return Err(Error::UnequalHorizons); }
        if selected > horizon { return Err(Error::Selection); }
        let mut sources = sources.to_vec();
        sources.sort_by_key(|(seed, _)| *seed);
        if sources.windows(2).any(|w| w[0].0 == w[1].0) { return Err(Error::DuplicateSeed); }
        let mut next = [DEAD; MAX_SEEDS];
        next[..sources.len()].fill(0);
        let root = State { next, remaining: selected as u8 };
        let mut index = Self { sources, horizon, root, limits, counts: Counts::default(), memo: BTreeMap::new(), build_work: Work::default() };
        let mut work = Work::default();
        // The index is published only after a complete successful count.
        index.counts = index.count(root, &mut work, 0)?;
        index.build_work = work;
        Ok(index)
    }

    pub fn counts(&self) -> Counts { self.counts }
    pub fn work(&self) -> Work { self.build_work }

    fn branches(&self, state: State, work: &mut Work) -> Result<BTreeMap<T, State>, Error> {
        let r = state.remaining as usize;
        if r == 0 { return Ok(BTreeMap::new()); }
        let last = self.horizon.checked_sub(r).ok_or(Error::Invariant)?;
        let mut out = BTreeMap::<T, State>::new();
        for (i, (_, stream)) in self.sources.iter().enumerate() {
            if state.next[i] == DEAD { continue; }
            let start = state.next[i] as usize;
            if start > last { continue; }
            for j in start..=last {
                work.position(self.limits)?;
                let child = out.entry(stream[j]).or_insert(State { next: [DEAD; MAX_SEEDS], remaining: state.remaining - 1 });
                if child.next[i] == DEAD { child.next[i] = (j + 1) as u8; }
            }
        }
        work.branches = work.branches.checked_add(out.len() as u64).ok_or(Error::Overflow)?;
        Ok(out)
    }

    fn count(&mut self, state: State, work: &mut Work, depth: usize) -> Result<Counts, Error> {
        work.max_depth = work.max_depth.max(depth);
        if let Some(c) = state.terminal() { return Ok(c); }
        if let Some(&c) = self.memo.get(&state) {
            work.cache_hits = work.cache_hits.checked_add(1).ok_or(Error::Overflow)?;
            return Ok(c);
        }
        work.states = work.states.checked_add(1).ok_or(Error::Overflow)?;
        if work.states > self.limits.states { return Err(Error::StateLimit); }
        let mut result = Counts::default();
        for child in self.branches(state, work)?.into_values() {
            result = result.add(self.count(child, work, depth + 1)?)?;
        }
        self.memo.insert(state, result);
        work.peak_cached_states = work.peak_cached_states.max(self.memo.len());
        Ok(result)
    }

    fn cached(&self, state: State) -> Result<Counts, Error> {
        state.terminal().or_else(|| self.memo.get(&state).copied()).ok_or(Error::Invariant)
    }

    pub fn rank(&self, target: &[T]) -> Result<u128, Error> {
        if target.len() != self.root.remaining as usize { return Err(Error::Unreachable); }
        let mut state = self.root;
        let mut work = Work::default();
        let mut rank = 0u128;
        for wanted in target {
            let mut found = None;
            for (symbol, child) in self.branches(state, &mut work)? {
                let count = self.cached(child)?.distinct;
                match symbol.cmp(wanted) {
                    std::cmp::Ordering::Less => rank = rank.checked_add(count).ok_or(Error::Overflow)?,
                    std::cmp::Ordering::Equal => { if count != 0 { found = Some(child); } break; }
                    std::cmp::Ordering::Greater => break,
                }
            }
            state = found.ok_or(Error::Unreachable)?;
        }
        if rank >= self.counts.distinct || state.support() == 0 { return Err(Error::Invariant); }
        Ok(rank)
    }

    pub fn unrank(&self, mut rank: u128) -> Result<Decoded<T>, Error> {
        if rank >= self.counts.distinct { return Err(Error::RankOutOfRange); }
        let mut state = self.root;
        let mut work = Work::default();
        let mut output = Vec::with_capacity(state.remaining as usize);
        while state.remaining != 0 {
            let mut found = None;
            for (symbol, child) in self.branches(state, &mut work)? {
                let count = self.cached(child)?.distinct;
                if rank < count { found = Some((symbol, child)); break; }
                rank -= count;
            }
            let (symbol, child) = found.ok_or(Error::Invariant)?;
            output.push(symbol);
            state = child;
        }
        if rank != 0 || state.support() == 0 { return Err(Error::Invariant); }
        let witnesses = self.witnesses(&output, &mut work)?;
        if witnesses.len() != state.support() { return Err(Error::Invariant); }
        Ok(Decoded { output, witnesses })
    }

    fn witnesses(&self, output: &[T], work: &mut Work) -> Result<BTreeMap<u32, Vec<usize>>, Error> {
        let mut result = BTreeMap::new();
        for (seed, stream) in &self.sources {
            let mut schedule = Vec::with_capacity(output.len());
            let mut cursor = 0;
            for wanted in output {
                while cursor < stream.len() {
                    work.position(self.limits)?;
                    cursor += 1;
                    if stream[cursor - 1] == *wanted { schedule.push(cursor); break; }
                }
                if schedule.len() == output.len() { break; }
            }
            if schedule.len() == output.len() { result.insert(*seed, schedule); }
        }
        Ok(result)
    }
}

pub fn choose(n: usize, k: usize) -> Result<u128, Error> {
    if n > MAX_HORIZON { return Err(Error::Horizon); }
    if k > n { return Ok(0); }
    let k = k.min(n-k);
    let mut row = vec![0u128; k+1];
    row[0] = 1;
    for i in 1..=n {
        for j in (1..=i.min(k)).rev() {
            row[j] = row[j].checked_add(row[j-1]).ok_or(Error::Overflow)?;
        }
    }
    Ok(row[k])
}
