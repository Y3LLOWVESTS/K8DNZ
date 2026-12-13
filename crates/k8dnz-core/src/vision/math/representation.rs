use std::num::NonZeroU64;

use super::{
    inverse_emissions, joint_seed_intervals, pair_for_rank, rank_for_pair, ClosedForm,
    JointSeedReport, SeedConstraint,
};

use crate::vision::{VisionError, VisionRecipe};

pub const TIMING_PERIOD: u64 = 4096;
pub const TIMING_CYCLE_TICKS: u64 = 255;
pub const TIMING_SEED: u32 = 0;
pub const TIMING_ADDRESS_BITS: u32 = 12;
pub const TIMING_HEADER_BYTES: usize = 12;

const MAGIC: [u8; 4] = *b"K8T1";

#[derive(Debug)]
pub enum RepresentationError {
    Model(VisionError),
    ModelMismatch,
    MissingAddress(u8),
    InvalidAddress(u16),
    NonBytePair,
    InvalidHeader,
    InvalidLength,
    InvalidPadding,
    LengthOverflow,
}

impl From<VisionError> for RepresentationError {
    fn from(error: VisionError) -> Self {
        Self::Model(error)
    }
}

/// Map a byte to its canonical ordered RGB pair.
pub fn byte_to_pair(byte: u8) -> [u8; 6] {
    pair_for_rank(u16::from(byte)).expect("every byte has a valid canonical rank")
}

/// Recover a byte from its canonical ordered RGB pair.
///
/// Valid ranks above 255 are outside the byte alphabet.
pub fn pair_to_byte(pair: [u8; 6]) -> Option<u8> {
    u8::try_from(rank_for_pair(pair)?).ok()
}

/// Previously verified 255-tick recipe variant.
///
/// This does not modify the fixed-v1 reference recipe.
pub fn timing_recipe() -> VisionRecipe {
    let mut recipe = VisionRecipe::fixed_v1();

    recipe.a0 = recipe.a0.wrapping_add(recipe.v_a);
    recipe.c0 = recipe.c0.wrapping_sub(recipe.v_c);

    recipe
}

/// Number of bytes required to pack a sequence of
/// 12-bit timing addresses.
pub fn timing_payload_bytes(count: usize) -> Option<usize> {
    count.checked_add(count / 2)?.checked_add(count % 2)
}

/// Complete experimental descriptor size, including
/// model identifier, length and alignment padding.
pub fn timing_encoded_bytes(count: usize) -> Option<usize> {
    TIMING_HEADER_BYTES.checked_add(timing_payload_bytes(count)?)
}

/// Exact timing-address representation using a
/// fixed recipe and shared seed.
///
/// Addresses are zero-based. Physical emission
/// indices are one-based.
///
/// The encoder chooses the earliest matching
/// emission within one period.
///
/// Addresses are independent random-access queries,
/// not a chronological emission schedule.
pub struct TimingCodec {
    model: ClosedForm,
    addresses: [u16; 256],
}

impl TimingCodec {
    pub fn new() -> Result<Self, RepresentationError> {
        let recipe = timing_recipe();

        let model = ClosedForm::new(recipe, TIMING_SEED)?;

        if model.cycle_ticks() != Some(TIMING_CYCLE_TICKS) {
            return Err(RepresentationError::ModelMismatch);
        }

        let mut addresses = [0u16; 256];

        for byte in 0..=u8::MAX {
            let report = inverse_emissions(recipe, TIMING_SEED, byte_to_pair(byte))?
                .ok_or(RepresentationError::ModelMismatch)?;

            if report.period != TIMING_PERIOD || report.cycle_ticks != TIMING_CYCLE_TICKS {
                return Err(RepresentationError::ModelMismatch);
            }

            let index = report
                .indices
                .iter()
                .copied()
                .min()
                .ok_or(RepresentationError::MissingAddress(byte))?;

            if index == 0 || index > TIMING_PERIOD {
                return Err(RepresentationError::ModelMismatch);
            }

            addresses[usize::from(byte)] = (index - 1) as u16;
        }

        Ok(Self { model, addresses })
    }

    /// Return the canonical 12-bit address for a byte.
    pub fn address_for_byte(&self, byte: u8) -> u16 {
        self.addresses[usize::from(byte)]
    }

    /// Calculate the emitted pair at a timing address.
    pub fn pair_at_address(&self, address: u16) -> Result<[u8; 6], RepresentationError> {
        if u64::from(address) >= TIMING_PERIOD {
            return Err(RepresentationError::InvalidAddress(address));
        }

        let index = NonZeroU64::new(u64::from(address) + 1).expect("emission index is positive");

        let record = self
            .model
            .emission_at(index)?
            .ok_or(RepresentationError::ModelMismatch)?;

        let pair = record
            .event
            .pair()
            .ok_or(RepresentationError::ModelMismatch)?;

        Ok(pair.to_bytes())
    }

    /// Decode using the forward Cadence model rather
    /// than looking up the original input byte.
    pub fn byte_at_address(&self, address: u16) -> Result<u8, RepresentationError> {
        pair_to_byte(self.pair_at_address(address)?).ok_or(RepresentationError::NonBytePair)
    }

    /// Experimental binary representation:
    ///
    /// bytes 0..4:   K8T1 model identifier
    /// bytes 4..12:  original length, little-endian u64
    /// bytes 12..:   packed 12-bit timing addresses
    ///
    /// Two addresses occupy three bytes.
    /// An odd final address occupies two bytes,
    /// with four zero padding bits.
    pub fn encode(&self, input: &[u8]) -> Result<Vec<u8>, RepresentationError> {
        let length = u64::try_from(input.len()).map_err(|_| RepresentationError::LengthOverflow)?;

        let total = timing_encoded_bytes(input.len()).ok_or(RepresentationError::LengthOverflow)?;

        let mut output = Vec::with_capacity(total);

        output.extend_from_slice(&MAGIC);
        output.extend_from_slice(&length.to_le_bytes());

        for chunk in input.chunks(2) {
            let a = self.address_for_byte(chunk[0]);

            output.push((a >> 4) as u8);

            let upper = ((a & 0x0F) << 4) as u8;

            if chunk.len() == 2 {
                let b = self.address_for_byte(chunk[1]);

                output.push(upper | (b >> 8) as u8);
                output.push(b as u8);
            } else {
                output.push(upper);
            }
        }

        debug_assert_eq!(output.len(), total);

        Ok(output)
    }

    /// Decode from the descriptor and fixed model only.
    ///
    /// The target data is neither required nor consulted.
    pub fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, RepresentationError> {
        if encoded.len() < TIMING_HEADER_BYTES {
            return Err(RepresentationError::InvalidHeader);
        }

        if encoded[..4] != MAGIC {
            return Err(RepresentationError::InvalidHeader);
        }

        let mut length_bytes = [0u8; 8];

        length_bytes.copy_from_slice(&encoded[4..12]);

        let length = usize::try_from(u64::from_le_bytes(length_bytes))
            .map_err(|_| RepresentationError::LengthOverflow)?;

        let expected = timing_encoded_bytes(length).ok_or(RepresentationError::LengthOverflow)?;

        if encoded.len() != expected {
            return Err(RepresentationError::InvalidLength);
        }

        let payload = &encoded[TIMING_HEADER_BYTES..];

        if length % 2 != 0 && payload.last().copied().unwrap_or(0) & 0x0F != 0 {
            return Err(RepresentationError::InvalidPadding);
        }

        let mut output = Vec::with_capacity(length);

        for chunk in payload.chunks(3) {
            let a = (u16::from(chunk[0]) << 4) | (u16::from(chunk[1]) >> 4);

            output.push(self.byte_at_address(a)?);

            if chunk.len() == 3 {
                let b = (u16::from(chunk[1] & 0x0F) << 8) | u16::from(chunk[2]);

                output.push(self.byte_at_address(b)?);
            }
        }

        if output.len() != length {
            return Err(RepresentationError::InvalidLength);
        }

        Ok(output)
    }
}

/// Test whether consecutive emission indices can
/// reproduce a byte sequence using one shared seed.
///
/// This is exact inversion, not an optimizer.
///
/// A successful recipe may still return an empty
/// seed intersection for an unreachable sequence.
pub fn fit_shared_seed_bytes(
    recipe: VisionRecipe,
    input: &[u8],
) -> Result<Option<JointSeedReport>, VisionError> {
    let mut constraints = Vec::with_capacity(input.len());

    for (offset, &byte) in input.iter().enumerate() {
        let index = u64::try_from(offset)
            .ok()
            .and_then(|n| n.checked_add(1))
            .and_then(NonZeroU64::new)
            .ok_or(VisionError::ClockOverflow)?;

        constraints.push(SeedConstraint {
            index,
            pair: byte_to_pair(byte),
        });
    }

    joint_seed_intervals(recipe, &constraints)
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::BTreeSet;

    #[test]
    fn vision_representation_all_byte_pairs() {
        let mut seen = BTreeSet::new();

        for byte in 0..=u8::MAX {
            let pair = byte_to_pair(byte);

            assert_eq!(rank_for_pair(pair), Some(u16::from(byte)));

            assert_eq!(pair_to_byte(pair), Some(byte));
            assert!(seen.insert(pair));
        }

        assert_eq!(seen.len(), 256);

        assert_eq!(byte_to_pair(0), [255, 0, 0, 0, 255, 255]);

        assert_eq!(byte_to_pair(255), [255, 255, 0, 0, 0, 255]);

        assert_eq!(pair_to_byte([0; 6]), None);

        for rank in 256..1530 {
            assert_eq!(pair_to_byte(pair_for_rank(rank).unwrap()), None);
        }
    }

    #[test]
    fn vision_representation_exact_timing_addresses() {
        let codec = TimingCodec::new().unwrap();

        let mut first = [None; 256];
        let mut distinct = BTreeSet::new();
        let mut byte_address_count = 0usize;

        // Independent full-period scan.
        for address in 0..TIMING_PERIOD as u16 {
            let pair = codec.pair_at_address(address).unwrap();

            if let Some(byte) = pair_to_byte(pair) {
                byte_address_count += 1;

                let entry = &mut first[usize::from(byte)];

                if entry.is_none() {
                    *entry = Some(address);
                }

                assert_eq!(codec.byte_at_address(address).unwrap(), byte);
            } else {
                assert!(matches!(
                    codec.byte_at_address(address),
                    Err(RepresentationError::NonBytePair)
                ));
            }
        }

        for byte in 0..=u8::MAX {
            let address = codec.address_for_byte(byte);

            assert_eq!(first[usize::from(byte)], Some(address));

            assert_eq!(codec.byte_at_address(address).unwrap(), byte);

            assert!(distinct.insert(address));
        }

        assert_eq!(distinct.len(), 256);

        assert!(matches!(
            codec.byte_at_address(4096),
            Err(RepresentationError::InvalidAddress(4096))
        ));

        println!(
            "timing alphabet: {} canonical addresses, \
             {} matching addresses in one period",
            distinct.len(),
            byte_address_count
        );
    }

    #[test]
    fn vision_representation_all_two_byte_messages() {
        let codec = TimingCodec::new().unwrap();

        let mut count = 0u64;

        for a in 0..=u8::MAX {
            for b in 0..=u8::MAX {
                let input = [a, b];

                let encoded = codec.encode(&input).unwrap();

                assert_eq!(encoded.len(), 15);

                assert_eq!(codec.decode(&encoded).unwrap(), input);

                count += 1;
            }
        }

        assert_eq!(count, 65_536);

        println!("exhaustive two-byte roundtrip: {count} messages");
    }

    #[test]
    fn vision_representation_structured_fixtures() {
        let encoder = TimingCodec::new().unwrap();

        let fixtures = [
            Vec::new(),
            vec![0],
            vec![255],
            b"K8DNZ".to_vec(),
            vec![0; 256],
            vec![255; 257],
            (0..=255u8).collect::<Vec<_>>(),
            (0..257)
                .map(|i| if i % 2 == 0 { 0 } else { 255 })
                .collect::<Vec<_>>(),
        ];

        for input in fixtures {
            let encoded = encoder.encode(&input).unwrap();

            // A separate decoder instance, without
            // any target-specific configuration.
            let decoder = TimingCodec::new().unwrap();

            assert_eq!(decoder.decode(&encoded).unwrap(), input);

            assert_eq!(Some(encoded.len()), timing_encoded_bytes(input.len()));
        }

        let mut state = 0x12345678u32;

        let input: Vec<u8> = (0..4096)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state as u8
            })
            .collect();

        let encoded = encoder.encode(&input).unwrap();

        assert_eq!(encoded.len(), 6156);

        let decoder = TimingCodec::new().unwrap();

        assert_eq!(decoder.decode(&encoded).unwrap(), input);
    }

    #[test]
    fn vision_representation_malformed_descriptors() {
        let codec = TimingCodec::new().unwrap();

        let encoded = codec.encode(b"K8DNZ").unwrap();

        let mut wrong_magic = encoded.clone();
        wrong_magic[0] ^= 1;

        assert!(matches!(
            codec.decode(&wrong_magic),
            Err(RepresentationError::InvalidHeader)
        ));

        for length in 0..encoded.len() {
            assert!(codec.decode(&encoded[..length]).is_err());
        }

        let mut trailing = encoded.clone();
        trailing.push(0);

        assert!(matches!(
            codec.decode(&trailing),
            Err(RepresentationError::InvalidLength)
        ));

        let mut wrong_padding = encoded.clone();
        *wrong_padding.last_mut().unwrap() |= 1;

        assert!(matches!(
            codec.decode(&wrong_padding),
            Err(RepresentationError::InvalidPadding)
        ));

        let mut wrong_length = encoded.clone();

        wrong_length[4..12].copy_from_slice(&u64::MAX.to_le_bytes());

        assert!(codec.decode(&wrong_length).is_err());

        let invalid = (0..4096u16)
            .find(|&address| {
                matches!(
                    codec.byte_at_address(address),
                    Err(RepresentationError::NonBytePair)
                )
            })
            .unwrap();

        let mut wrong_address = codec.encode(&[0]).unwrap();

        wrong_address[12] = (invalid >> 4) as u8;
        wrong_address[13] = ((invalid & 0x0F) << 4) as u8;

        assert!(matches!(
            codec.decode(&wrong_address),
            Err(RepresentationError::NonBytePair)
        ));
    }

    #[test]
    fn vision_representation_single_byte_shared_seed() {
        for recipe in [VisionRecipe::fixed_v1(), timing_recipe()] {
            let empty = fit_shared_seed_bytes(recipe, &[]).unwrap().unwrap();

            assert_eq!(empty.total_seeds(), 1u64 << 32);

            for byte in 0..=u8::MAX {
                let report = fit_shared_seed_bytes(recipe, &[byte]).unwrap().unwrap();

                assert!(report.is_reachable());

                let witness = report.witness_seed().unwrap();

                let model = ClosedForm::new(recipe, witness).unwrap();

                let record = model
                    .emission_at(NonZeroU64::new(1).unwrap())
                    .unwrap()
                    .unwrap();

                let pair = record.event.pair().unwrap().to_bytes();

                assert_eq!(pair_to_byte(pair), Some(byte));
            }
        }
    }

    #[test]
    fn vision_representation_two_byte_shared_seed_limits() {
        let mut checked = 0u64;
        let mut reachable = 0u64;

        for recipe in [VisionRecipe::fixed_v1(), timing_recipe()] {
            for a in 0..=u8::MAX {
                for b in 0..=u8::MAX {
                    let report = fit_shared_seed_bytes(recipe, &[a, b]).unwrap().unwrap();

                    if report.is_reachable() {
                        reachable += 1;
                    }

                    checked += 1;
                }
            }
        }

        assert_eq!(checked, 131_072);
        assert_eq!(reachable, 0);

        println!(
            "consecutive byte seed inversion: \
             {checked} cases, {reachable} reachable"
        );
    }

    #[test]
    fn vision_representation_exact_size_accounting() {
        let codec = TimingCodec::new().unwrap();

        for (length, payload, total) in [
            (0, 0, 12),
            (1, 2, 14),
            (2, 3, 15),
            (3, 5, 17),
            (5, 8, 20),
            (16, 24, 36),
            (100, 150, 162),
            (256, 384, 396),
            (1024, 1536, 1548),
        ] {
            assert_eq!(timing_payload_bytes(length), Some(payload));

            assert_eq!(timing_encoded_bytes(length), Some(total));

            let input = vec![42; length];

            let encoded = codec.encode(&input).unwrap();

            assert_eq!(encoded.len(), total);
            assert_eq!(codec.decode(&encoded).unwrap(), input);
        }

        assert_eq!(timing_payload_bytes(usize::MAX), None);
        assert_eq!(timing_encoded_bytes(usize::MAX), None);

        println!("timing descriptor byte accounting verified");
    }
}
