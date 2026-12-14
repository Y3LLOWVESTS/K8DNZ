use std::cmp::Ordering;
use std::collections::BTreeMap;

pub const MAX_HORIZON: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutputRankError {
    UnsupportedHorizon,
    UnreachableTarget,
    RankOutOfRange,
    ArithmeticOverflow,
    InternalInvariant,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ranked {
    pub rank: u128,
    pub schedule: Vec<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Decoded<T> {
    pub output: Vec<T>,
    pub schedule: Vec<usize>,
}

#[derive(Debug)]
pub struct OutputIndex<T> {
    horizon: usize,
    branches: Vec<Vec<(T, usize)>>,
    counts: Vec<Vec<u128>>,
}

impl<T: Copy + Ord> OutputIndex<T> {
    pub fn new(
        stream: &[T],
    ) -> Result<Self, OutputRankError> {
        let horizon = stream.len();

        if horizon > MAX_HORIZON {
            return Err(
                OutputRankError::UnsupportedHorizon
            );
        }

        let mut branches =
            vec![Vec::new(); horizon + 1];

        let mut earliest =
            BTreeMap::<T, usize>::new();

        for i in (0..horizon).rev() {
            earliest.insert(stream[i], i + 1);

            branches[i] = earliest
                .iter()
                .map(|(&symbol, &position)| {
                    (symbol, position)
                })
                .collect();
        }

        let mut counts =
            vec![vec![0u128; horizon + 1]; horizon + 1];

        for i in (0..=horizon).rev() {
            counts[i][0] = 1;

            for k in 1..=horizon - i {
                let mut total = 0u128;

                for &(_, position) in &branches[i] {
                    total = total
                        .checked_add(
                            counts[position][k - 1]
                        )
                        .ok_or(
                            OutputRankError::ArithmeticOverflow
                        )?;
                }

                counts[i][k] = total;
            }
        }

        Ok(Self {
            horizon,
            branches,
            counts,
        })
    }

    pub fn horizon(&self) -> usize {
        self.horizon
    }

    pub fn capacity(&self, selected: usize) -> u128 {
        if selected > self.horizon {
            return 0;
        }

        self.counts[0][selected]
    }

    pub fn selector_bits(
        &self,
        selected: usize,
    ) -> Option<u32> {
        match self.capacity(selected) {
            0 => None,
            1 => Some(0),
            n => Some(
                u128::BITS - (n - 1).leading_zeros()
            ),
        }
    }

    pub fn rank(
        &self,
        target: &[T],
    ) -> Result<Ranked, OutputRankError> {
        let capacity = self.capacity(target.len());

        if capacity == 0 {
            return Err(
                OutputRankError::UnreachableTarget
            );
        }

        let mut rank = 0u128;
        let mut cursor = 0usize;

        let mut schedule =
            Vec::with_capacity(target.len());

        for (offset, wanted) in target.iter().enumerate() {
            let remaining = target.len() - offset - 1;

            let mut matched = None;

            for &(symbol, position) in &self.branches[cursor] {
                let branch_count =
                    self.counts[position][remaining];

                match symbol.cmp(wanted) {
                    Ordering::Less => {
                        rank = rank
                            .checked_add(branch_count)
                            .ok_or(
                                OutputRankError::ArithmeticOverflow
                            )?;
                    }

                    Ordering::Equal => {
                        if branch_count > 0 {
                            matched = Some(position);
                        }

                        break;
                    }

                    Ordering::Greater => {
                        break;
                    }
                }
            }

            let position = matched.ok_or(
                OutputRankError::UnreachableTarget
            )?;

            schedule.push(position);
            cursor = position;
        }

        if rank >= capacity {
            return Err(
                OutputRankError::InternalInvariant
            );
        }

        Ok(Ranked {
            rank,
            schedule,
        })
    }

    pub fn unrank(
        &self,
        selected: usize,
        rank: u128,
    ) -> Result<Decoded<T>, OutputRankError> {
        let capacity = self.capacity(selected);

        if rank >= capacity {
            return Err(
                OutputRankError::RankOutOfRange
            );
        }

        let mut residual = rank;
        let mut cursor = 0usize;

        let mut output =
            Vec::with_capacity(selected);

        let mut schedule =
            Vec::with_capacity(selected);

        for offset in 0..selected {
            let remaining = selected - offset - 1;

            let mut matched = None;

            for &(symbol, position) in &self.branches[cursor] {
                let branch_count =
                    self.counts[position][remaining];

                if branch_count == 0 {
                    continue;
                }

                if residual < branch_count {
                    matched = Some((symbol, position));
                    break;
                }

                residual = residual
                    .checked_sub(branch_count)
                    .ok_or(
                        OutputRankError::InternalInvariant
                    )?;
            }

            let (symbol, position) = matched.ok_or(
                OutputRankError::InternalInvariant
            )?;

            output.push(symbol);
            schedule.push(position);

            cursor = position;
        }

        if residual != 0 {
            return Err(
                OutputRankError::InternalInvariant
            );
        }

        Ok(Decoded {
            output,
            schedule,
        })
    }
}
