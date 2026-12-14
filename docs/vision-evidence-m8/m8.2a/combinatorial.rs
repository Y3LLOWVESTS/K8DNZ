pub const MAX_HORIZON: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RankError {
    UnsupportedHorizon,
    InvalidSelection,
    InvalidSchedule,
    RankOutOfRange,
    ArithmeticOverflow,
    InternalInvariant,
}

#[derive(Debug)]
pub struct Colex {
    horizon: usize,
    choose: Vec<Vec<u128>>,
}

impl Colex {
    pub fn new(horizon: usize) -> Result<Self, RankError> {
        if horizon > MAX_HORIZON {
            return Err(RankError::UnsupportedHorizon);
        }

        let mut choose =
            vec![vec![0u128; horizon + 1]; horizon + 1];

        for n in 0..=horizon {
            choose[n][0] = 1;

            for k in 1..=n {
                let left = choose[n - 1][k - 1];
                let right = choose[n - 1][k];

                choose[n][k] = left
                    .checked_add(right)
                    .ok_or(RankError::ArithmeticOverflow)?;
            }
        }

        Ok(Self { horizon, choose })
    }

    pub fn capacity(
        &self,
        selected: usize,
    ) -> Result<u128, RankError> {
        if selected > self.horizon {
            return Err(RankError::InvalidSelection);
        }

        Ok(self.choose[self.horizon][selected])
    }

    pub fn selector_bits(
        &self,
        selected: usize,
    ) -> Result<u32, RankError> {
        let capacity = self.capacity(selected)?;

        Ok(u128::BITS - (capacity - 1).leading_zeros())
    }

    pub fn rank(
        &self,
        schedule: &[usize],
    ) -> Result<u128, RankError> {
        let capacity = self.capacity(schedule.len())?;

        let mut previous = 0usize;
        let mut rank = 0u128;

        for (offset, &index) in schedule.iter().enumerate() {
            if index <= previous || index > self.horizon {
                return Err(RankError::InvalidSchedule);
            }

            let k = offset + 1;

            rank = rank
                .checked_add(self.choose[index - 1][k])
                .ok_or(RankError::ArithmeticOverflow)?;

            previous = index;
        }

        if rank >= capacity {
            return Err(RankError::InternalInvariant);
        }

        Ok(rank)
    }

    pub fn unrank(
        &self,
        selected: usize,
        rank: u128,
    ) -> Result<Vec<usize>, RankError> {
        let capacity = self.capacity(selected)?;

        if rank >= capacity {
            return Err(RankError::RankOutOfRange);
        }

        let mut remaining = rank;
        let mut upper = self.horizon;
        let mut schedule = vec![0usize; selected];

        for k in (1..=selected).rev() {
            let mut x = upper
                .checked_sub(1)
                .ok_or(RankError::InternalInvariant)?;

            while self.choose[x][k] > remaining {
                x = x
                    .checked_sub(1)
                    .ok_or(RankError::InternalInvariant)?;
            }

            if x + 1 < k {
                return Err(RankError::InternalInvariant);
            }

            remaining = remaining
                .checked_sub(self.choose[x][k])
                .ok_or(RankError::InternalInvariant)?;

            schedule[k - 1] = x + 1;
            upper = x;
        }

        if remaining != 0 {
            return Err(RankError::InternalInvariant);
        }

        if self.rank(&schedule)? != rank {
            return Err(RankError::InternalInvariant);
        }

        Ok(schedule)
    }
}
