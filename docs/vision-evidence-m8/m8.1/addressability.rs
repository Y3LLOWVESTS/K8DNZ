use std::collections::BTreeMap;

pub const MAX_HORIZON: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CountError {
    UnsupportedHorizon,
    ArithmeticOverflow,
    InvalidRecurrence,
}

pub fn distinct_count<T: Ord>(
    stream: &[T],
    selected: usize,
) -> Result<u128, CountError> {
    let horizon = stream.len();

    if horizon > MAX_HORIZON {
        return Err(CountError::UnsupportedHorizon);
    }

    if selected > horizon {
        return Ok(0);
    }

    if selected == 0 {
        return Ok(1);
    }

    let mut counts =
        vec![vec![0u128; selected + 1]; horizon + 1];

    let mut last = BTreeMap::<&T, usize>::new();

    counts[0][0] = 1;

    for (offset, symbol) in stream.iter().enumerate() {
        let i = offset + 1;

        counts[i][0] = 1;

        let previous = last.insert(symbol, i);

        for k in 1..=selected.min(i) {
            let retained = counts[i - 1][k];
            let appended = counts[i - 1][k - 1];

            let duplicate = previous
                .map(|p| counts[p - 1][k - 1])
                .unwrap_or(0);

            let fresh = appended
                .checked_sub(duplicate)
                .ok_or(CountError::InvalidRecurrence)?;

            counts[i][k] = retained
                .checked_add(fresh)
                .ok_or(CountError::ArithmeticOverflow)?;
        }
    }

    Ok(counts[horizon][selected])
}

pub fn schedule_count(
    horizon: usize,
    selected: usize,
) -> Result<u128, CountError> {
    if horizon > MAX_HORIZON {
        return Err(CountError::UnsupportedHorizon);
    }

    if selected > horizon {
        return Ok(0);
    }

    let selected = selected.min(horizon - selected);

    let mut row = vec![0u128; selected + 1];

    row[0] = 1;

    for i in 1..=horizon {
        for k in (1..=selected.min(i)).rev() {
            row[k] = row[k]
                .checked_add(row[k - 1])
                .ok_or(CountError::ArithmeticOverflow)?;
        }
    }

    Ok(row[selected])
}

pub fn selector_bits(alternatives: u128) -> Option<u32> {
    match alternatives {
        0 => None,
        1 => Some(0),
        n => Some(u128::BITS - (n - 1).leading_zeros()),
    }
}

pub fn canonical_schedule<T: Eq>(
    stream: &[T],
    target: &[T],
) -> Option<Vec<usize>> {
    if target.len() > stream.len() {
        return None;
    }

    let mut next = 0usize;

    let mut schedule = Vec::with_capacity(target.len());

    for wanted in target {
        let offset = stream[next..]
            .iter()
            .position(|symbol| symbol == wanted)?;

        let index = next + offset + 1;

        schedule.push(index);

        next = index;
    }

    Some(schedule)
}

pub fn replay<T: Copy>(
    stream: &[T],
    schedule: &[usize],
) -> Option<Vec<T>> {
    let mut previous = 0usize;

    let mut output = Vec::with_capacity(schedule.len());

    for &index in schedule {
        if index <= previous || index > stream.len() {
            return None;
        }

        output.push(stream[index - 1]);

        previous = index;
    }

    Some(output)
}
