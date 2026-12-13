//! Standalone descriptors for verified Cadence representations.
//!
//! K8T1: arbitrary bytes through independent timing addresses.
//! K8S1: reachable consecutive ordered RGB pair sequences.
//!
//! Neither format requires a target corpus or external dictionary.

use std::num::NonZeroU64;

use super::representation::{
    timing_encoded_bytes, timing_recipe, RepresentationError, TimingCodec,
};

use super::{SequenceError, SequenceIndex};
use crate::vision::VisionRecipe;

const TIMING_MAGIC: &[u8; 4] = b"K8T1";
const SEQUENCE_MAGIC: &[u8; 4] = b"K8S1";

const TIMING_HEADER: usize = 12;
const SEQUENCE_HEADER: usize = 13;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecipeId {
    FixedV1,
    ShiftedV1,
}

impl RecipeId {
    pub fn to_byte(self) -> u8 {
        match self {
            Self::FixedV1 => 0,
            Self::ShiftedV1 => 1,
        }
    }

    pub fn from_byte(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::FixedV1),
            1 => Some(Self::ShiftedV1),
            _ => None,
        }
    }

    pub fn recipe(self) -> VisionRecipe {
        match self {
            Self::FixedV1 => VisionRecipe::fixed_v1(),
            Self::ShiftedV1 => timing_recipe(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DescriptorMode {
    Timing,
    Sequence(RecipeId),
}

#[derive(Debug)]
pub enum DescriptorError {
    Representation(RepresentationError),
    Sequence(SequenceError),
    InvalidHeader,
    InvalidRecipe,
    InvalidLength,
    InvalidPadding,
    InvalidSelector,
    UnreachableSequence,
    LengthOverflow,
    OutputLimitExceeded,
    AllocationFailed,
    ModelMismatch,
}

impl From<RepresentationError> for DescriptorError {
    fn from(error: RepresentationError) -> Self {
        Self::Representation(error)
    }
}

impl From<SequenceError> for DescriptorError {
    fn from(error: SequenceError) -> Self {
        Self::Sequence(error)
    }
}

/// Every serialized bit belongs to exactly one category.
///
/// The format magic identifies the version, model family,
/// mapping convention and scheduling mode.
///
/// Recipe parameters, start time, seed conventions and
/// mapping rules are fixed by the shared implementation.
/// They are not separately serialized.
///
/// Both formats contain zero residual and checksum bits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BitLedger {
    pub mode: DescriptorMode,
    pub item_count: u64,
    pub output_bytes: u64,

    pub format_bits: u128,
    pub recipe_id_bits: u128,
    pub count_bits: u128,
    pub selection_bits: u128,
    pub padding_bits: u128,
}

impl BitLedger {
    pub fn total_bits(&self) -> u128 {
        self.format_bits
            + self.recipe_id_bits
            + self.count_bits
            + self.selection_bits
            + self.padding_bits
    }

    pub fn total_bytes(&self) -> u128 {
        debug_assert_eq!(self.total_bits() % 8, 0);

        self.total_bits() / 8
    }

    pub fn output_bits(&self) -> u128 {
        u128::from(self.output_bytes) * 8
    }
}

struct ParsedDescriptor {
    ledger: BitLedger,
    sequence: Option<(SequenceIndex, u64)>,
}

fn read_u64(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes.try_into().expect("validated eight-byte field"))
}

fn make_index(recipe: RecipeId, count: u64) -> Result<SequenceIndex, DescriptorError> {
    SequenceIndex::new(recipe.recipe(), count)?.ok_or(DescriptorError::ModelMismatch)
}

fn parse_timing(bytes: &[u8]) -> Result<ParsedDescriptor, DescriptorError> {
    if bytes.len() < TIMING_HEADER {
        return Err(DescriptorError::InvalidHeader);
    }

    let count = read_u64(&bytes[4..12]);

    let count_usize = usize::try_from(count).map_err(|_| DescriptorError::LengthOverflow)?;

    let expected = timing_encoded_bytes(count_usize).ok_or(DescriptorError::LengthOverflow)?;

    if bytes.len() != expected {
        return Err(DescriptorError::InvalidLength);
    }

    if count % 2 != 0 {
        let last = *bytes.last().ok_or(DescriptorError::InvalidLength)?;

        if last & 0x0f != 0 {
            return Err(DescriptorError::InvalidPadding);
        }
    }

    let selection_bits = u128::from(count) * 12;

    let payload_bits = (bytes.len() - TIMING_HEADER) as u128 * 8;

    let ledger = BitLedger {
        mode: DescriptorMode::Timing,
        item_count: count,
        output_bytes: count,
        format_bits: 32,
        recipe_id_bits: 0,
        count_bits: 64,
        selection_bits,
        padding_bits: payload_bits - selection_bits,
    };

    if ledger.total_bytes() != bytes.len() as u128 {
        return Err(DescriptorError::ModelMismatch);
    }

    Ok(ParsedDescriptor {
        ledger,
        sequence: None,
    })
}

fn parse_sequence(bytes: &[u8]) -> Result<ParsedDescriptor, DescriptorError> {
    if bytes.len() < SEQUENCE_HEADER {
        return Err(DescriptorError::InvalidHeader);
    }

    let recipe = RecipeId::from_byte(bytes[4]).ok_or(DescriptorError::InvalidRecipe)?;

    let count = read_u64(&bytes[5..13]);

    let output_bytes = count
        .checked_mul(6)
        .ok_or(DescriptorError::LengthOverflow)?;

    let index = make_index(recipe, count)?;

    let bits = index.selector_bits();

    let selector_bytes = ((bits + 7) / 8) as usize;

    let expected = SEQUENCE_HEADER + selector_bytes;

    if bytes.len() != expected {
        return Err(DescriptorError::InvalidLength);
    }

    // The selector occupies the low bits of a
    // little-endian integer. Unused high bits are zero.
    let mut raw = [0u8; 8];

    raw[..selector_bytes].copy_from_slice(&bytes[SEQUENCE_HEADER..]);

    let selector = u64::from_le_bytes(raw);

    if selector >> bits != 0 {
        return Err(DescriptorError::InvalidPadding);
    }

    if selector >= index.sequence_count() {
        return Err(DescriptorError::InvalidSelector);
    }

    let ledger = BitLedger {
        mode: DescriptorMode::Sequence(recipe),
        item_count: count,
        output_bytes,
        format_bits: 32,
        recipe_id_bits: 8,
        count_bits: 64,
        selection_bits: u128::from(bits),
        padding_bits: selector_bytes as u128 * 8 - u128::from(bits),
    };

    if ledger.total_bytes() != bytes.len() as u128 {
        return Err(DescriptorError::ModelMismatch);
    }

    Ok(ParsedDescriptor {
        ledger,
        sequence: Some((index, selector)),
    })
}

fn parse(bytes: &[u8]) -> Result<ParsedDescriptor, DescriptorError> {
    if bytes.starts_with(TIMING_MAGIC) {
        parse_timing(bytes)
    } else if bytes.starts_with(SEQUENCE_MAGIC) {
        parse_sequence(bytes)
    } else {
        Err(DescriptorError::InvalidHeader)
    }
}

/// Validate descriptor framing and return its exact ledger.
///
/// For timing descriptors, address-to-byte validity is
/// additionally checked by decode_descriptor.
pub fn inspect_descriptor(bytes: &[u8]) -> Result<BitLedger, DescriptorError> {
    Ok(parse(bytes)?.ledger)
}

/// Encode arbitrary binary input with the existing
/// mathematically verified timing codec.
pub fn encode_timing(input: &[u8]) -> Result<Vec<u8>, DescriptorError> {
    let codec = TimingCodec::new()?;

    Ok(codec.encode(input)?)
}

/// Encode a reachable consecutive sequence of RGB pairs.
///
/// Input consists of six raw bytes per pair, ordered
/// A-red, A-green, A-blue, C-red, C-green, C-blue.
///
/// No residual, target dictionary or explicit seed
/// is retained.
///
/// Unreachable input is rejected.
pub fn encode_sequence(recipe: RecipeId, input: &[u8]) -> Result<Vec<u8>, DescriptorError> {
    if input.len() % 6 != 0 {
        return Err(DescriptorError::InvalidLength);
    }

    let count = u64::try_from(input.len() / 6).map_err(|_| DescriptorError::LengthOverflow)?;

    let index = make_index(recipe, count)?;

    let mut pairs = Vec::new();

    pairs
        .try_reserve_exact(input.len() / 6)
        .map_err(|_| DescriptorError::AllocationFailed)?;

    for chunk in input.chunks_exact(6) {
        let pair: [u8; 6] = chunk.try_into().expect("exact six-byte chunk");

        pairs.push(pair);
    }

    let selector = index
        .rank_for_pairs(&pairs)?
        .ok_or(DescriptorError::UnreachableSequence)?;

    let bits = index.selector_bits();
    let selector_bytes = ((bits + 7) / 8) as usize;

    let mut output = Vec::with_capacity(SEQUENCE_HEADER + selector_bytes);

    output.extend_from_slice(SEQUENCE_MAGIC);
    output.push(recipe.to_byte());
    output.extend_from_slice(&count.to_le_bytes());

    output.extend_from_slice(&selector.to_le_bytes()[..selector_bytes]);

    Ok(output)
}

/// Decode using only the descriptor and the fixed model.
///
/// A caller-supplied output limit is enforced before
/// allocating the reconstructed output.
///
/// Invalid descriptors never return a partial output.
pub fn decode_descriptor(bytes: &[u8], max_output_bytes: u64) -> Result<Vec<u8>, DescriptorError> {
    let parsed = parse(bytes)?;

    if parsed.ledger.output_bytes > max_output_bytes {
        return Err(DescriptorError::OutputLimitExceeded);
    }

    let Some((index, selector)) = parsed.sequence else {
        let codec = TimingCodec::new()?;

        return Ok(codec.decode(bytes)?);
    };

    let output_len =
        usize::try_from(parsed.ledger.output_bytes).map_err(|_| DescriptorError::LengthOverflow)?;

    let model = index
        .model_for_rank(selector)?
        .ok_or(DescriptorError::InvalidSelector)?;

    let mut output = Vec::new();

    output
        .try_reserve_exact(output_len)
        .map_err(|_| DescriptorError::AllocationFailed)?;

    for n in 1..=parsed.ledger.item_count {
        let index = NonZeroU64::new(n).expect("positive emission index");

        let record = model
            .emission_at(index)
            .map_err(SequenceError::from)?
            .ok_or(DescriptorError::ModelMismatch)?;

        let pair = record.event.pair().ok_or(DescriptorError::ModelMismatch)?;

        output.extend_from_slice(&pair.to_bytes());
    }

    if output.len() != output_len {
        return Err(DescriptorError::ModelMismatch);
    }

    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vision::math::{pair_for_rank, ClosedForm};

    fn fixture(recipe: RecipeId, seed: u32, count: u64) -> Vec<u8> {
        let model = ClosedForm::new(recipe.recipe(), seed).unwrap();

        let mut bytes = Vec::new();

        for n in 1..=count {
            let record = model
                .emission_at(NonZeroU64::new(n).unwrap())
                .unwrap()
                .unwrap();

            bytes.extend_from_slice(&record.event.pair().unwrap().to_bytes());
        }

        bytes
    }

    fn assert_accounted(bytes: &[u8], ledger: BitLedger) {
        assert_eq!(ledger.total_bits(), bytes.len() as u128 * 8);

        assert_eq!(ledger.total_bytes(), bytes.len() as u128);
    }

    #[test]
    fn vision_descriptor_timing_ledger() {
        for count in [0usize, 1, 2, 3, 5, 16, 255, 256, 257, 4096] {
            let input: Vec<u8> = (0..count).map(|i| (i % 256) as u8).collect();

            let encoded = encode_timing(&input).unwrap();

            let ledger = inspect_descriptor(&encoded).unwrap();

            assert_eq!(ledger.mode, DescriptorMode::Timing);

            assert_eq!(ledger.item_count, count as u64);

            assert_eq!(ledger.output_bytes, count as u64);

            assert_eq!(ledger.format_bits, 32);
            assert_eq!(ledger.recipe_id_bits, 0);
            assert_eq!(ledger.count_bits, 64);

            assert_eq!(ledger.selection_bits, count as u128 * 12);

            assert_eq!(ledger.padding_bits, if count % 2 == 0 { 0 } else { 4 });

            assert_eq!(encoded.len(), 12 + (12 * count + 7) / 8);

            assert_accounted(&encoded, ledger);

            assert_eq!(decode_descriptor(&encoded, count as u64,).unwrap(), input);
        }

        let input = b"K8DNZ";
        let encoded = encode_timing(input).unwrap();

        assert_eq!(encoded.len(), 20);

        println!("timing ledger: 5 bytes -> 20 bytes");
    }

    #[test]
    fn vision_descriptor_fixed_sequence() {
        let input = fixture(RecipeId::FixedV1, 42, 16);

        assert_eq!(input.len(), 96);

        let encoded = encode_sequence(RecipeId::FixedV1, &input).unwrap();

        let mut expected = b"K8S1".to_vec();

        expected.push(0);
        expected.extend_from_slice(&16u64.to_le_bytes());
        expected.extend_from_slice(&[0, 0]);

        assert_eq!(encoded, expected);
        assert_eq!(encoded.len(), 15);

        let ledger = inspect_descriptor(&encoded).unwrap();

        assert_eq!(ledger.mode, DescriptorMode::Sequence(RecipeId::FixedV1));

        assert_eq!(ledger.item_count, 16);
        assert_eq!(ledger.output_bytes, 96);
        assert_eq!(ledger.format_bits, 32);
        assert_eq!(ledger.recipe_id_bits, 8);
        assert_eq!(ledger.count_bits, 64);
        assert_eq!(ledger.selection_bits, 14);
        assert_eq!(ledger.padding_bits, 2);

        assert_accounted(&encoded, ledger);

        assert_eq!(decode_descriptor(&encoded, 96).unwrap(), input);

        // Different seeds in the same observable class
        // must produce the same serialized descriptor.
        let equivalent = fixture(RecipeId::FixedV1, 350_896, 16);

        assert_eq!(
            encode_sequence(RecipeId::FixedV1, &equivalent,).unwrap(),
            encoded
        );

        let large = fixture(RecipeId::FixedV1, 0x12345678, 1024);

        let encoded_large = encode_sequence(RecipeId::FixedV1, &large).unwrap();

        assert_eq!(encoded_large.len(), 15);

        assert_eq!(decode_descriptor(&encoded_large, 6144,).unwrap(), large);

        println!("fixed sequence: 96 bytes -> 15 bytes");
        println!("fixed sequence: 6144 bytes -> 15 bytes");
    }

    #[test]
    fn vision_descriptor_shifted_sequence() {
        let input = fixture(RecipeId::ShiftedV1, 0x12345678, 4096);

        let encoded = encode_sequence(RecipeId::ShiftedV1, &input).unwrap();

        let ledger = inspect_descriptor(&encoded).unwrap();

        assert_eq!(input.len(), 24_576);
        assert_eq!(encoded.len(), 16);
        assert_eq!(encoded[4], 1);
        assert_eq!(ledger.selection_bits, 22);
        assert_eq!(ledger.padding_bits, 2);

        assert_accounted(&encoded, ledger);

        assert_eq!(decode_descriptor(&encoded, 24_576,).unwrap(), input);

        println!("shifted sequence: 24576 bytes -> 16 bytes");
    }

    #[test]
    fn vision_descriptor_empty_and_wrap() {
        for recipe in [RecipeId::FixedV1, RecipeId::ShiftedV1] {
            let encoded = encode_sequence(recipe, &[]).unwrap();

            let ledger = inspect_descriptor(&encoded).unwrap();

            assert_eq!(encoded.len(), 13);
            assert_eq!(ledger.selection_bits, 0);
            assert_eq!(ledger.padding_bits, 0);
            assert_eq!(ledger.output_bytes, 0);

            assert_accounted(&encoded, ledger);

            assert!(decode_descriptor(&encoded, 0).unwrap().is_empty());
        }

        let a = fixture(RecipeId::FixedV1, 0, 1);

        let b = fixture(RecipeId::FixedV1, u32::MAX, 1);

        assert_eq!(a, b);

        let encoded = encode_sequence(RecipeId::FixedV1, &a).unwrap();

        assert_eq!(encoded, encode_sequence(RecipeId::FixedV1, &b,).unwrap());

        assert_eq!(&encoded[13..], &[0xf9, 0x05]);

        assert_eq!(decode_descriptor(&encoded, 6).unwrap(), a);
    }

    #[test]
    fn vision_descriptor_unreachable_sequence() {
        let pair = pair_for_rank(0).unwrap();

        let mut input = pair.to_vec();
        input.extend_from_slice(&pair);

        for recipe in [RecipeId::FixedV1, RecipeId::ShiftedV1] {
            assert!(matches!(
                encode_sequence(recipe, &input),
                Err(DescriptorError::UnreachableSequence)
            ));

            assert!(matches!(
                encode_sequence(recipe, &[0; 6]),
                Err(DescriptorError::UnreachableSequence)
            ));

            assert!(matches!(
                encode_sequence(recipe, &[0; 5]),
                Err(DescriptorError::InvalidLength)
            ));
        }
    }

    #[test]
    fn vision_descriptor_malformed_sequence() {
        let input = fixture(RecipeId::FixedV1, 42, 16);

        let valid = encode_sequence(RecipeId::FixedV1, &input).unwrap();

        for n in 0..valid.len() {
            assert!(inspect_descriptor(&valid[..n]).is_err());
        }

        let mut bad = valid.clone();

        bad.push(0);

        assert!(matches!(
            inspect_descriptor(&bad),
            Err(DescriptorError::InvalidLength)
        ));

        let mut bad = valid.clone();

        bad[4] = 99;

        assert!(matches!(
            inspect_descriptor(&bad),
            Err(DescriptorError::InvalidRecipe)
        ));

        let mut bad = valid.clone();

        bad[14] = 0x80;

        assert!(matches!(
            inspect_descriptor(&bad),
            Err(DescriptorError::InvalidPadding)
        ));

        let mut bad = valid.clone();

        bad[13..15].copy_from_slice(&12_240u16.to_le_bytes());

        assert!(matches!(
            inspect_descriptor(&bad),
            Err(DescriptorError::InvalidSelector)
        ));

        let mut bad = valid.clone();

        bad[5..13].copy_from_slice(&u64::MAX.to_le_bytes());

        assert!(matches!(
            inspect_descriptor(&bad),
            Err(DescriptorError::LengthOverflow)
        ));
    }

    #[test]
    fn vision_descriptor_malformed_timing() {
        let valid = encode_timing(b"A").unwrap();

        for n in 0..valid.len() {
            assert!(inspect_descriptor(&valid[..n]).is_err());
        }

        let mut bad = valid.clone();

        bad[0] = b'X';

        assert!(matches!(
            inspect_descriptor(&bad),
            Err(DescriptorError::InvalidHeader)
        ));

        let mut bad = valid.clone();

        *bad.last_mut().unwrap() |= 1;

        assert!(matches!(
            inspect_descriptor(&bad),
            Err(DescriptorError::InvalidPadding)
        ));

        let mut bad = valid.clone();

        bad.push(0);

        assert!(matches!(
            inspect_descriptor(&bad),
            Err(DescriptorError::InvalidLength)
        ));

        let mut bad = valid.clone();

        bad[4..12].copy_from_slice(&u64::MAX.to_le_bytes());

        assert!(matches!(
            inspect_descriptor(&bad),
            Err(DescriptorError::LengthOverflow)
        ));

        // A structurally valid timing address may
        // produce a color outside the byte alphabet.
        let codec = TimingCodec::new().unwrap();

        let address = (0u16..4096)
            .find(|&a| codec.byte_at_address(a).is_err())
            .expect("non-byte address exists");

        let mut bad = valid.clone();

        bad[12] = (address >> 4) as u8;
        bad[13] = ((address & 15) << 4) as u8;

        assert!(inspect_descriptor(&bad).is_ok());

        assert!(matches!(
            decode_descriptor(&bad, 1),
            Err(DescriptorError::Representation(_))
        ));
    }

    #[test]
    fn vision_descriptor_output_limits() {
        let timing = encode_timing(b"K8DNZ").unwrap();

        assert!(matches!(
            decode_descriptor(&timing, 4),
            Err(DescriptorError::OutputLimitExceeded)
        ));

        assert_eq!(decode_descriptor(&timing, 5).unwrap(), b"K8DNZ");

        let input = fixture(RecipeId::FixedV1, 42, 16);

        let sequence = encode_sequence(RecipeId::FixedV1, &input).unwrap();

        assert!(matches!(
            decode_descriptor(&sequence, 95),
            Err(DescriptorError::OutputLimitExceeded)
        ));

        assert_eq!(decode_descriptor(&sequence, 96).unwrap(), input);

        // A tiny structurally valid descriptor can
        // request a huge output. Reject before
        // allocating or generating that output.
        let mut huge = sequence.clone();

        huge[5..13].copy_from_slice(&1_000_000_000u64.to_le_bytes());

        assert_eq!(
            inspect_descriptor(&huge).unwrap().output_bytes,
            6_000_000_000
        );

        assert!(matches!(
            decode_descriptor(&huge, 1024),
            Err(DescriptorError::OutputLimitExceeded)
        ));

        println!("descriptor output limits verified");
    }
}
