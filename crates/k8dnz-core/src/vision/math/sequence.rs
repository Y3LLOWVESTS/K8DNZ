use std::num::NonZeroU64;

use super::{
    joint_seed_intervals, pair_for_rank, prefix_sequence_count, sampled_hue_period, seed_interval,
    selection_bits, ClosedForm, SeedConstraint, UPPER_PAIR_ALPHABET,
};

use crate::vision::{VisionError, VisionRecipe};

const Q: u64 = 1u64 << 32;
const K: u64 = UPPER_PAIR_ALPHABET as u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SequenceError {
    Model(VisionError),
    ModelMismatch,
    OutputTooLarge,
}

impl From<VisionError> for SequenceError {
    fn from(error: VisionError) -> Self {
        Self::Model(error)
    }
}

/// Count canonical hue boundaries strictly below x.
///
/// Domain: 0 <= x <= Q.
///
/// Boundaries are ceil(k * Q / K), for 0 <= k < K.
fn boundaries_before(x: u64) -> u64 {
    debug_assert!(x <= Q);

    if x == 0 {
        0
    } else {
        1 + K * (x - 1) / Q
    }
}

/// Count translated seed boundaries in [0, seed].
///
/// The translated boundary set is:
///
/// `(boundary - base) mod Q`
///
/// Counting is performed on the original hue circle,
/// splitting the interval if it wraps across Q.
fn translated_count(base: u32, seed: u32) -> u64 {
    let base = u64::from(base);

    let end = base + u64::from(seed) + 1;

    if end <= Q {
        boundaries_before(end) - boundaries_before(base)
    } else {
        K - boundaries_before(base) + boundaries_before(end - Q)
    }
}

/// Canonical index of distinct emission sequences.
///
/// The recipe and prefix length define the sequence
/// family. Each distinct observable sequence receives
/// one selector in [0, sequence_count).
///
/// Selectors are ordered by the raw seed boundary
/// at which the corresponding sequence begins.
///
/// The last sequence class may wrap across seed zero.
///
/// The empty prefix has one selector, zero,
/// with canonical seed zero.
///
/// Non-emitting recipes do not produce an index.
pub struct SequenceIndex {
    recipe: VisionRecipe,
    length: u64,
    cycle_ticks: u64,
    period: u64,
    sequence_count: u64,
    bases: Vec<u32>,
}

impl SequenceIndex {
    pub fn new(recipe: VisionRecipe, length: u64) -> Result<Option<Self>, SequenceError> {
        let model = ClosedForm::new(recipe, 0)?;

        let Some(cycle_ticks) = model.cycle_ticks() else {
            return Ok(None);
        };

        cycle_ticks
            .checked_mul(length)
            .ok_or(VisionError::ClockOverflow)?;

        let cycle = NonZeroU64::new(cycle_ticks).ok_or(SequenceError::ModelMismatch)?;

        let period = sampled_hue_period(cycle);

        let period_nz = NonZeroU64::new(period).ok_or(SequenceError::ModelMismatch)?;

        let sequence_count =
            prefix_sequence_count(period_nz, length).ok_or(SequenceError::ModelMismatch)?;

        let class_count = length.min((period / 2).max(1));

        let rank_zero_pair = pair_for_rank(0).ok_or(SequenceError::ModelMismatch)?;

        let mut bases = Vec::with_capacity(class_count as usize);

        for n in 1..=class_count {
            let index = NonZeroU64::new(n).expect("positive observation index");

            // Rank zero begins at raw hue zero.
            //
            // Its modular seed interval therefore starts
            // at the negation of the zero-seed hue base.
            let interval = seed_interval(recipe, index, rank_zero_pair)?
                .ok_or(SequenceError::ModelMismatch)?;

            let base = 0u32.wrapping_sub(interval.start);

            bases.push(base);
        }

        Ok(Some(Self {
            recipe,
            length,
            cycle_ticks,
            period,
            sequence_count,
            bases,
        }))
    }

    pub fn length(&self) -> u64 {
        self.length
    }

    pub fn cycle_ticks(&self) -> u64 {
        self.cycle_ticks
    }

    pub fn period(&self) -> u64 {
        self.period
    }

    pub fn sequence_count(&self) -> u64 {
        self.sequence_count
    }

    pub fn boundary_class_count(&self) -> usize {
        self.bases.len()
    }

    pub fn selector_bits(&self) -> u32 {
        selection_bits(self.sequence_count).expect("sequence family is nonempty")
    }

    /// Count all distinct seed boundaries at or below
    /// the requested seed.
    ///
    /// Empty prefixes have no observable boundaries.
    pub fn boundary_count_at_or_below(&self, seed: u32) -> u64 {
        self.bases
            .iter()
            .map(|&base| translated_count(base, seed))
            .sum()
    }

    /// Determine the canonical selector for any seed.
    ///
    /// Different seeds producing the same observable
    /// prefix receive the same selector.
    pub fn rank_for_seed(&self, seed: u32) -> u64 {
        if self.length == 0 {
            return 0;
        }

        let count = self.boundary_count_at_or_below(seed);

        if count == 0 {
            // Before the first raw boundary, the seed
            // belongs to the final wrapping class.
            self.sequence_count - 1
        } else {
            count - 1
        }
    }

    /// Recover the canonical seed for a selector.
    ///
    /// The canonical seed is the starting boundary
    /// of its sequence class.
    ///
    /// Binary search takes at most 32 iterations.
    pub fn seed_for_rank(&self, selector: u64) -> Option<u32> {
        if selector >= self.sequence_count {
            return None;
        }

        if self.length == 0 {
            return Some(0);
        }

        let mut lo = 0u64;
        let mut hi = Q - 1;

        while lo < hi {
            let mid = lo + (hi - lo) / 2;

            let count = self.boundary_count_at_or_below(mid as u32);

            if count > selector {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }

        Some(lo as u32)
    }

    /// Canonicalize a raw seed without changing its
    /// observable emission prefix.
    pub fn canonical_seed(&self, seed: u32) -> u32 {
        self.seed_for_rank(self.rank_for_seed(seed))
            .expect("calculated selector is valid")
    }

    /// Invert an entire target emission sequence.
    ///
    /// None means incorrect length, invalid pair bytes,
    /// or a sequence outside this recipe's capacity.
    pub fn rank_for_pairs(&self, pairs: &[[u8; 6]]) -> Result<Option<u64>, SequenceError> {
        if u64::try_from(pairs.len()).ok() != Some(self.length) {
            return Ok(None);
        }

        let mut constraints = Vec::new();

        constraints
            .try_reserve_exact(pairs.len())
            .map_err(|_| SequenceError::OutputTooLarge)?;

        for (offset, &pair) in pairs.iter().enumerate() {
            let n = u64::try_from(offset)
                .ok()
                .and_then(|v| v.checked_add(1))
                .and_then(NonZeroU64::new)
                .ok_or(VisionError::ClockOverflow)?;

            constraints.push(SeedConstraint { index: n, pair });
        }

        let report =
            joint_seed_intervals(self.recipe, &constraints)?.ok_or(SequenceError::ModelMismatch)?;

        Ok(report.witness_seed().map(|seed| self.rank_for_seed(seed)))
    }

    /// Construct the exact forward model associated
    /// with a canonical sequence selector.
    ///
    /// Useful when the output is too large to
    /// materialize as a single vector.
    pub fn model_for_rank(&self, selector: u64) -> Result<Option<ClosedForm>, SequenceError> {
        let Some(seed) = self.seed_for_rank(selector) else {
            return Ok(None);
        };

        Ok(Some(ClosedForm::new(self.recipe, seed)?))
    }

    /// Reconstruct the full prefix from a selector.
    ///
    /// The original target is not consulted.
    ///
    /// For very long sequences, use model_for_rank
    /// and direct emission queries instead.
    pub fn decode_prefix(&self, selector: u64) -> Result<Option<Vec<[u8; 6]>>, SequenceError> {
        let Some(model) = self.model_for_rank(selector)? else {
            return Ok(None);
        };

        let length = usize::try_from(self.length).map_err(|_| SequenceError::OutputTooLarge)?;

        let mut pairs = Vec::new();

        pairs
            .try_reserve_exact(length)
            .map_err(|_| SequenceError::OutputTooLarge)?;

        for n in 1..=self.length {
            let index = NonZeroU64::new(n).expect("positive emission index");

            let record = model
                .emission_at(index)?
                .ok_or(SequenceError::ModelMismatch)?;

            let pair = record.event.pair().ok_or(SequenceError::ModelMismatch)?;

            pairs.push(pair.to_bytes());
        }

        Ok(Some(pairs))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::fixed::turn32::Turn32;
    use crate::vision::math::representation::timing_recipe;

    fn reference(length: u64) -> SequenceIndex {
        SequenceIndex::new(VisionRecipe::fixed_v1(), length)
            .unwrap()
            .unwrap()
    }

    fn shifted(length: u64) -> SequenceIndex {
        SequenceIndex::new(timing_recipe(), length)
            .unwrap()
            .unwrap()
    }

    fn emission(model: &ClosedForm, n: u64) -> [u8; 6] {
        model
            .emission_at(NonZeroU64::new(n).unwrap())
            .unwrap()
            .unwrap()
            .event
            .pair()
            .unwrap()
            .to_bytes()
    }

    fn forward_prefix(recipe: VisionRecipe, seed: u32, length: u64) -> Vec<[u8; 6]> {
        let model = ClosedForm::new(recipe, seed).unwrap();

        (1..=length).map(|n| emission(&model, n)).collect()
    }

    // Independent direct boundary enumeration for
    // the two known recipes with landing phase zero.
    //
    // This deliberately avoids the rank/unrank
    // counting functions and seed_interval.
    fn boundary_oracle(cycle_ticks: u64, observations: u64) -> Vec<u32> {
        let mut boundaries = Vec::with_capacity((K * observations) as usize);

        for n in 1..=observations {
            let tick = n * cycle_ticks;

            let base = (Q / 4 + (tick % 4096) * 5 * (Q / 4096)) % Q;

            for k in 0..K {
                let hue = (k * Q + K - 1) / K;

                boundaries.push((hue as u32).wrapping_sub(base as u32));
            }
        }

        boundaries.sort_unstable();

        boundaries
    }

    #[test]
    fn vision_sequence_empty_prefix() {
        let index = reference(0);

        assert_eq!(index.length(), 0);
        assert_eq!(index.sequence_count(), 1);
        assert_eq!(index.selector_bits(), 0);
        assert_eq!(index.boundary_class_count(), 0);

        for seed in [0, 42, 1u32 << 31, u32::MAX] {
            assert_eq!(index.rank_for_seed(seed), 0);
            assert_eq!(index.canonical_seed(seed), 0);
        }

        assert_eq!(index.seed_for_rank(0), Some(0));
        assert_eq!(index.seed_for_rank(1), None);

        assert_eq!(index.rank_for_pairs(&[]).unwrap(), Some(0));

        assert_eq!(index.decode_prefix(0).unwrap(), Some(Vec::new()));

        assert_eq!(index.decode_prefix(1).unwrap(), None);
    }

    #[test]
    fn vision_sequence_wrapping_class() {
        let index = reference(1);

        assert_eq!(index.sequence_count(), 1530);
        assert_eq!(index.selector_bits(), 11);

        assert_eq!(index.seed_for_rank(0), Some(1_052_689));

        assert_eq!(index.seed_for_rank(1529), Some(4_293_212_816));

        for seed in [0, 42, 1_052_688, 4_293_212_816, u32::MAX] {
            assert_eq!(index.rank_for_seed(seed), 1529);
        }

        assert_eq!(index.rank_for_seed(1_052_689), 0);

        assert_eq!(
            index.decode_prefix(1529).unwrap(),
            Some(forward_prefix(VisionRecipe::fixed_v1(), 42, 1,))
        );
    }

    #[test]
    fn vision_sequence_all_reference_selectors() {
        let index = reference(8);

        let oracle = boundary_oracle(256, 8);

        assert_eq!(oracle.len(), 12_240);
        assert_eq!(index.sequence_count(), 12_240);
        assert_eq!(index.selector_bits(), 14);
        assert_eq!(index.boundary_class_count(), 8);

        assert_eq!(oracle[0], 0);

        assert_eq!(oracle[oracle.len() - 1], 4_294_616_400);

        assert!(oracle.windows(2).all(|w| w[0] < w[1]));

        for (rank, &seed) in oracle.iter().enumerate() {
            let rank = rank as u64;

            assert_eq!(index.seed_for_rank(rank), Some(seed));

            assert_eq!(index.rank_for_seed(seed), rank);

            let before = seed.wrapping_sub(1);

            let previous = if rank == 0 {
                index.sequence_count() - 1
            } else {
                rank - 1
            };

            assert_eq!(index.rank_for_seed(before), previous);

            let decoded = index.decode_prefix(rank).unwrap().unwrap();

            assert_eq!(decoded, forward_prefix(VisionRecipe::fixed_v1(), seed, 8,));

            assert_eq!(index.rank_for_pairs(&decoded).unwrap(), Some(rank));
        }

        println!(
            "canonical reference roundtrip: \
             {} selectors",
            oracle.len()
        );
    }

    #[test]
    fn vision_sequence_prefix_saturation() {
        let seeds = [0, 42, 350_896, 350_897, 1u32 << 31, u32::MAX];

        for length in 1u64..=33 {
            let index = reference(length);

            assert_eq!(index.sequence_count(), K * length.min(8));

            for seed in seeds {
                let selector = index.rank_for_seed(seed);

                let canonical = index.canonical_seed(seed);

                assert_eq!(index.rank_for_seed(canonical), selector);

                let original = forward_prefix(VisionRecipe::fixed_v1(), seed, length);

                assert_eq!(index.decode_prefix(selector).unwrap(), Some(original));
            }
        }

        let index = reference(16);

        assert_eq!(index.rank_for_seed(42), 0);
        assert_eq!(index.canonical_seed(42), 0);

        assert_eq!(index.rank_for_seed(350_896), 0);

        assert_eq!(index.rank_for_seed(350_897), 1);

        let large = reference(1_000_000);

        assert_eq!(large.sequence_count(), 12_240);
        assert_eq!(large.selector_bits(), 14);
        assert_eq!(large.boundary_class_count(), 8);
    }

    #[test]
    fn vision_sequence_shifted_boundary_oracle() {
        let index = shifted(2048);

        assert_eq!(index.cycle_ticks(), 255);
        assert_eq!(index.period(), 4096);

        assert_eq!(index.sequence_count(), 3_133_440);

        assert_eq!(index.selector_bits(), 22);

        assert_eq!(index.boundary_class_count(), 2048);

        let oracle = boundary_oracle(255, 2048);

        assert_eq!(oracle.len(), 3_133_440);
        assert_eq!(oracle[0], 0);

        assert_eq!(oracle[oracle.len() - 1], 4_294_965_926);

        assert!(oracle.windows(2).all(|w| w[0] < w[1]));

        let mut checked = 0u64;

        for rank in [
            0, 1, 2, 1530, 12_240, 100_000, 1_000_000, 1_566_720, 3_133_438, 3_133_439,
        ] {
            let seed = oracle[rank as usize];

            assert_eq!(index.seed_for_rank(rank), Some(seed));

            assert_eq!(index.rank_for_seed(seed), rank);

            let pairs = index.decode_prefix(rank).unwrap().unwrap();

            assert_eq!(pairs, forward_prefix(timing_recipe(), seed, 2048,));

            assert_eq!(index.rank_for_pairs(&pairs).unwrap(), Some(rank));

            checked += 1;
        }

        // Additional deterministic rank samples.
        let mut state = 0x12345678u32;

        for _ in 0..256 {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;

            let rank = u64::from(state) % index.sequence_count();

            let seed = oracle[rank as usize];

            assert_eq!(index.seed_for_rank(rank), Some(seed));

            assert_eq!(index.rank_for_seed(seed), rank);

            checked += 1;
        }

        assert_eq!(checked, 266);

        println!(
            "shifted oracle: {} distinct boundaries, \
             {} selector checks",
            oracle.len(),
            checked
        );
    }

    #[test]
    fn vision_sequence_all_sampled_periods() {
        for exponent in 0u32..=12 {
            let period = 1u64 << exponent;

            let recipe = if period == 4096 {
                timing_recipe()
            } else {
                let mut recipe = VisionRecipe::fixed_v1();

                let ticks = 4096 / period;

                // Arrange simultaneous lower contact
                // on the first positive tick.
                recipe.a0 = Turn32::ZERO.wrapping_sub(recipe.v_a);

                recipe.c0 = Turn32::HALF.wrapping_add(recipe.v_c);

                // The remaining ticks are an odd
                // number of half-turn climb steps.
                recipe.climb_steps = (ticks - 1) as u32;

                recipe.v_l = Turn32::HALF;

                recipe
            };

            let length = (period / 2).max(1);

            let index = SequenceIndex::new(recipe, length).unwrap().unwrap();

            assert_eq!(index.period(), period);

            assert_eq!(index.sequence_count(), K * length);

            assert_eq!(
                index.boundary_count_at_or_below(u32::MAX),
                index.sequence_count()
            );

            for seed in [0, 42, 0x12345678, 1u32 << 31, u32::MAX] {
                let selector = index.rank_for_seed(seed);

                let canonical = index.canonical_seed(seed);

                assert_eq!(index.rank_for_seed(canonical), selector);

                assert_eq!(
                    forward_prefix(recipe, seed, length,),
                    forward_prefix(recipe, canonical, length,)
                );
            }
        }

        println!(
            "canonicalization verified for all \
             13 sampled periods"
        );
    }

    #[test]
    fn vision_sequence_rejects_unreachable_targets() {
        let index = reference(17);

        let mut pairs = forward_prefix(VisionRecipe::fixed_v1(), 42, 17);

        assert_eq!(index.rank_for_pairs(&pairs).unwrap(), Some(0));

        assert_eq!(index.rank_for_pairs(&pairs[..16]).unwrap(), None);

        // Emissions 1 and 17 must be identical.
        // Force a contradictory valid target.
        pairs[16] = pair_for_rank(0).unwrap();

        assert_eq!(index.rank_for_pairs(&pairs).unwrap(), None);

        // Reject an invalid upper-rim pair.
        pairs[16] = [0; 6];

        assert_eq!(index.rank_for_pairs(&pairs).unwrap(), None);

        assert_eq!(index.seed_for_rank(index.sequence_count()), None);

        assert_eq!(index.decode_prefix(index.sequence_count()).unwrap(), None);
    }

    #[test]
    fn vision_sequence_non_emitting_and_overflow() {
        let mut recipe = VisionRecipe::fixed_v1();

        recipe.a0 = recipe.a0.wrapping_add(recipe.v_a);

        assert!(SequenceIndex::new(recipe, 1).unwrap().is_none());

        let mut recipe = VisionRecipe::fixed_v1();

        recipe.v_l = Turn32(recipe.v_l.0.wrapping_add(1));

        assert!(SequenceIndex::new(recipe, 1).unwrap().is_none());

        let mut recipe = VisionRecipe::fixed_v1();

        recipe.v_a = Turn32::ZERO;

        assert!(matches!(
            SequenceIndex::new(recipe, 1),
            Err(SequenceError::Model(VisionError::InvalidVelocity))
        ));

        assert!(matches!(
            SequenceIndex::new(VisionRecipe::fixed_v1(), u64::MAX / 256 + 1,),
            Err(SequenceError::Model(VisionError::ClockOverflow))
        ));
    }

    #[test]
    fn vision_sequence_large_prefix_direct_access() {
        let length = u64::MAX / 256;

        let index = reference(length);

        assert_eq!(index.sequence_count(), 12_240);
        assert_eq!(index.selector_bits(), 14);
        assert_eq!(index.boundary_class_count(), 8);

        let seed = 0x12345678;

        let selector = index.rank_for_seed(seed);

        let original = ClosedForm::new(VisionRecipe::fixed_v1(), seed).unwrap();

        let reconstructed = index.model_for_rank(selector).unwrap().unwrap();

        for n in [1, 8, 16, 17, 1_000_000_000, length] {
            assert_eq!(emission(&original, n), emission(&reconstructed, n));
        }
    }
}
