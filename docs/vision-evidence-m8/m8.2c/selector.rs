#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SelectorError {
    EmptyDomain,
    InvalidLength,
    NonzeroPadding,
    RankOutOfRange,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SelectorLayout {
    capacity: u128,
    bits: u32,
    bytes: usize,
}

impl SelectorLayout {
    pub fn new(capacity: u128) -> Result<Self, SelectorError> {
        if capacity == 0 {
            return Err(SelectorError::EmptyDomain);
        }

        let bits = u128::BITS - (capacity - 1).leading_zeros();
        let bytes = ((bits + 7) / 8) as usize;

        Ok(Self {
            capacity,
            bits,
            bytes,
        })
    }

    pub fn bits(&self) -> u32 {
        self.bits
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn padding_bits(&self) -> u32 {
        self.bytes as u32 * 8 - self.bits
    }

    pub fn encode(&self, rank: u128) -> Result<Vec<u8>, SelectorError> {
        if rank >= self.capacity {
            return Err(SelectorError::RankOutOfRange);
        }

        let full = rank.to_be_bytes();

        Ok(full[full.len() - self.bytes..].to_vec())
    }

    pub fn decode(&self, input: &[u8]) -> Result<u128, SelectorError> {
        if input.len() != self.bytes {
            return Err(SelectorError::InvalidLength);
        }

        if let Some(&first) = input.first() {
            let permitted = u8::MAX >> self.padding_bits();

            if first & !permitted != 0 {
                return Err(SelectorError::NonzeroPadding);
            }
        }

        let mut full = [0u8; 16];
        full[16 - input.len()..].copy_from_slice(input);

        let rank = u128::from_be_bytes(full);

        if rank >= self.capacity {
            return Err(SelectorError::RankOutOfRange);
        }

        Ok(rank)
    }
}
