use crate::timeexp::types::{PrimitiveRecipe, SrtmEntry};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeltaBucket {
    One,
    Two,
    Three,
    FourToSeven,
    EightToFifteen,
    SixteenToThirtyOne,
    ThirtyTwoToSixtyThree,
    SixtyFourToOneTwentySeven,
    OneTwentyEightPlus,
}

impl DeltaBucket {
    pub fn label(self) -> &'static str {
        match self {
            Self::One => "1",
            Self::Two => "2",
            Self::Three => "3",
            Self::FourToSeven => "4-7",
            Self::EightToFifteen => "8-15",
            Self::SixteenToThirtyOne => "16-31",
            Self::ThirtyTwoToSixtyThree => "32-63",
            Self::SixtyFourToOneTwentySeven => "64-127",
            Self::OneTwentyEightPlus => "128+",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct EncodedSizeEstimate {
    pub raw_absolute_u64: usize,
    pub raw_delta_u64: usize,
    pub delta_varint_estimate: usize,
    pub delta_of_delta_varint_estimate: usize,
}

pub fn mean_u64(values: &[u64]) -> u64 {
    if values.is_empty() {
        return 0;
    }
    let total: u128 = values.iter().map(|value| *value as u128).sum();
    (total / values.len() as u128) as u64
}

pub fn median_u64(values: &[u64]) -> u64 {
    if values.is_empty() {
        return 0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    sorted[sorted.len() / 2]
}

pub fn delta_histogram(entries: &[SrtmEntry]) -> Vec<(DeltaBucket, usize)> {
    let mut counts = [0usize; 9];
    for entry in entries {
        let idx = match entry.delta {
            1 => 0,
            2 => 1,
            3 => 2,
            4..=7 => 3,
            8..=15 => 4,
            16..=31 => 5,
            32..=63 => 6,
            64..=127 => 7,
            _ => 8,
        };
        counts[idx] += 1;
    }
    vec![
        (DeltaBucket::One, counts[0]),
        (DeltaBucket::Two, counts[1]),
        (DeltaBucket::Three, counts[2]),
        (DeltaBucket::FourToSeven, counts[3]),
        (DeltaBucket::EightToFifteen, counts[4]),
        (DeltaBucket::SixteenToThirtyOne, counts[5]),
        (DeltaBucket::ThirtyTwoToSixtyThree, counts[6]),
        (DeltaBucket::SixtyFourToOneTwentySeven, counts[7]),
        (DeltaBucket::OneTwentyEightPlus, counts[8]),
    ]
}

pub fn encoded_size_estimate(entries: &[SrtmEntry]) -> EncodedSizeEstimate {
    let raw_absolute_u64 = entries.len() * 8;
    let raw_delta_u64 = entries.len() * 8;
    let delta_varint_estimate = entries.iter().map(|entry| varint_len(entry.delta)).sum();
    let mut last = 0i128;
    let delta_of_delta_varint_estimate = entries
        .iter()
        .map(|entry| {
            let current = entry.delta as i128;
            let diff = current - last;
            last = current;
            zigzag_varint_len(diff)
        })
        .sum();

    EncodedSizeEstimate {
        raw_absolute_u64,
        raw_delta_u64,
        delta_varint_estimate,
        delta_of_delta_varint_estimate,
    }
}

pub fn score_raw(recipe: &PrimitiveRecipe, encoded_srtm_bytes: usize) -> usize {
    recipe.seed.byte_len() + recipe.law_byte_len_estimate() + encoded_srtm_bytes
}

pub fn score_closure(
    recipe: &PrimitiveRecipe,
    srtm_law_bytes: usize,
    srtm_seed_bytes: usize,
    correction_bytes: usize,
) -> usize {
    recipe.seed.byte_len()
        + recipe.law_byte_len_estimate()
        + srtm_law_bytes
        + srtm_seed_bytes
        + correction_bytes
}

fn varint_len(mut value: u64) -> usize {
    let mut len = 1usize;
    while value >= 0x80 {
        value >>= 7;
        len += 1;
    }
    len
}

fn zigzag_varint_len(value: i128) -> usize {
    let zigzag = ((value << 1) ^ (value >> 127)) as u128;
    let mut n = zigzag;
    let mut len = 1usize;
    while n >= 0x80 {
        n >>= 7;
        len += 1;
    }
    len
}
