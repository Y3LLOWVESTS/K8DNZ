use std::collections::BTreeSet;
use std::num::NonZeroU64;

use super::{
    sampled_hue_period, seed_interval, ClosedForm, SeedInterval, FIELD_PERIOD_TICKS,
    UPPER_PAIR_ALPHABET,
};

use crate::vision::{VisionError, VisionRecipe};

const Q: u64 = 1u64 << 32;

/// One desired ordered color pair at a positive emission index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SeedConstraint {
    pub index: NonZeroU64,
    pub pair: [u8; 6],
}

/// A half-open, non-wrapping seed interval [lo, hi).
///
/// The exclusive upper endpoint may equal 2^32.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SeedSpan {
    pub lo: u64,
    pub hi: u64,
}

/// Exact shared-seed solution for a collection of observations.
///
/// Spans are sorted, disjoint and nonempty.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JointSeedReport {
    pub cycle_ticks: u64,
    pub period: u64,
    spans: Vec<SeedSpan>,
}

impl JointSeedReport {
    pub fn spans(&self) -> &[SeedSpan] {
        &self.spans
    }

    pub fn total_seeds(&self) -> u64 {
        self.spans.iter().map(|s| s.hi - s.lo).sum()
    }

    pub fn is_reachable(&self) -> bool {
        !self.spans.is_empty()
    }

    pub fn contains(&self, seed: u32) -> bool {
        let seed = u64::from(seed);

        self.spans.iter().any(|s| s.lo <= seed && seed < s.hi)
    }

    /// Lowest valid raw seed, if a solution exists.
    pub fn witness_seed(&self) -> Option<u32> {
        self.spans.first().map(|s| s.lo as u32)
    }
}

/// Convert a modular interval into canonical linear spans.
fn linearize(interval: SeedInterval) -> Vec<SeedSpan> {
    if interval.len == 0 {
        return Vec::new();
    }

    let lo = u64::from(interval.start);
    let hi = lo + u64::from(interval.len);

    if hi <= Q {
        vec![SeedSpan { lo, hi }]
    } else {
        vec![SeedSpan { lo: 0, hi: hi - Q }, SeedSpan { lo, hi: Q }]
    }
}

/// Intersect two sorted, disjoint canonical span sets.
fn intersect(a: &[SeedSpan], b: &[SeedSpan]) -> Vec<SeedSpan> {
    let mut result = Vec::new();

    let mut i = 0;
    let mut j = 0;

    while i < a.len() && j < b.len() {
        let lo = a[i].lo.max(b[j].lo);
        let hi = a[i].hi.min(b[j].hi);

        if lo < hi {
            result.push(SeedSpan { lo, hi });
        }

        if a[i].hi < b[j].hi {
            i += 1;
        } else if b[j].hi < a[i].hi {
            j += 1;
        } else {
            i += 1;
            j += 1;
        }
    }

    result
}

/// Solve all observations using one shared seed.
///
/// Ok(None):
///     Valid recipe that cannot emit.
///
/// Ok(Some(report)):
///     Exact shared-seed solution, possibly empty.
///
/// Invalid target pairs are treated as unreachable.
/// Invalid recipes and overflowing emission ticks are errors.
///
/// Every constraint is evaluated even if an earlier constraint
/// has already made the intersection empty.
pub fn joint_seed_intervals(
    recipe: VisionRecipe,
    constraints: &[SeedConstraint],
) -> Result<Option<JointSeedReport>, VisionError> {
    let model = ClosedForm::new(recipe, 0)?;

    let Some(cycle_ticks) = model.cycle_ticks() else {
        return Ok(None);
    };

    let duration = NonZeroU64::new(cycle_ticks).expect("successful cycle has positive duration");

    let period = sampled_hue_period(duration);

    let mut spans = vec![SeedSpan { lo: 0, hi: Q }];

    for constraint in constraints {
        let interval = seed_interval(recipe, constraint.index, constraint.pair)?;

        match interval {
            Some(interval) => {
                spans = intersect(&spans, &linearize(interval));
            }
            None => {
                spans.clear();
            }
        }

        debug_assert!(spans.len() <= 2);
    }

    Ok(Some(JointSeedReport {
        cycle_ticks,
        period,
        spans,
    }))
}

/// Number of distinct boundary classes for a supported hue period.
fn boundary_classes(period: NonZeroU64) -> Option<u64> {
    let p = period.get();

    if !p.is_power_of_two() || p > FIELD_PERIOD_TICKS {
        return None;
    }

    Some((p / 2).max(1))
}

/// Exact number of distinct consecutive output sequences
/// obtainable by varying the shared seed.
///
/// This is an abstract periodic count. It does not validate
/// absolute emission ticks against the runtime clock.
///
/// None means the period is unsupported.
pub fn prefix_sequence_count(period: NonZeroU64, length: u64) -> Option<u64> {
    let classes = boundary_classes(period)?;

    if length == 0 {
        return Some(1);
    }

    u64::from(UPPER_PAIR_ALPHABET).checked_mul(length.min(classes))
}

/// Exact number of distinct ordered output vectors at the
/// specified emission indices as the shared seed varies.
///
/// Duplicate indices and half-period-equivalent indices
/// introduce no additional boundary classes.
///
/// This is an abstract periodic count, not a clock check.
pub fn selected_sequence_count(period: NonZeroU64, indices: &[NonZeroU64]) -> Option<u64> {
    let classes = boundary_classes(period)?;

    if indices.is_empty() {
        return Some(1);
    }

    let residues: BTreeSet<u64> = indices.iter().map(|index| index.get() % classes).collect();

    u64::from(UPPER_PAIR_ALPHABET).checked_mul(residues.len() as u64)
}

/// Minimum fixed-width bits needed to distinguish `count`
/// possible values. Zero values have no valid encoding.
pub fn selection_bits(count: u64) -> Option<u32> {
    if count == 0 {
        return None;
    }

    Some(u64::BITS - (count - 1).leading_zeros())
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::fixed::turn32::Turn32;

    const TARGET: [u8; 6] = [0x00, 0xA0, 0xFF, 0xFF, 0x5F, 0x00];

    const SWAPPED: [u8; 6] = [0xFF, 0x5F, 0x00, 0x00, 0xA0, 0xFF];

    fn nz(n: u64) -> NonZeroU64 {
        NonZeroU64::new(n).unwrap()
    }

    fn constraint(n: u64, pair: [u8; 6]) -> SeedConstraint {
        SeedConstraint { index: nz(n), pair }
    }

    fn solve(constraints: &[SeedConstraint]) -> JointSeedReport {
        joint_seed_intervals(VisionRecipe::fixed_v1(), constraints)
            .unwrap()
            .unwrap()
    }

    fn bytes(model: &ClosedForm, n: u64) -> [u8; 6] {
        model
            .emission_at(nz(n))
            .unwrap()
            .unwrap()
            .event
            .pair()
            .unwrap()
            .to_bytes()
    }

    fn shifted_recipe() -> VisionRecipe {
        let mut recipe = VisionRecipe::fixed_v1();

        recipe.a0 = recipe.a0.wrapping_add(recipe.v_a);
        recipe.c0 = recipe.c0.wrapping_sub(recipe.v_c);

        recipe
    }

    fn matches(recipe: VisionRecipe, seed: u32, constraints: &[SeedConstraint]) -> bool {
        let model = ClosedForm::new(recipe, seed).unwrap();

        constraints
            .iter()
            .all(|c| bytes(&model, c.index.get()) == c.pair)
    }

    fn check_endpoints(
        recipe: VisionRecipe,
        report: &JointSeedReport,
        constraints: &[SeedConstraint],
    ) {
        for span in report.spans() {
            for seed in [
                span.lo as u32,
                (span.hi - 1) as u32,
                (span.lo as u32).wrapping_sub(1),
                span.hi as u32,
            ] {
                assert_eq!(
                    report.contains(seed),
                    matches(recipe, seed, constraints),
                    "seed={seed}"
                );
            }
        }

        if let Some(seed) = report.witness_seed() {
            assert!(matches(recipe, seed, constraints));
        }
    }

    #[test]
    fn vision_capacity_empty_constraints() {
        let report = solve(&[]);

        assert_eq!(report.cycle_ticks, 256);
        assert_eq!(report.period, 16);
        assert_eq!(report.total_seeds(), Q);
        assert_eq!(report.spans(), &[SeedSpan { lo: 0, hi: Q }]);
        assert_eq!(report.witness_seed(), Some(0));
        assert!(report.contains(u32::MAX));
    }

    #[test]
    fn vision_capacity_wrapping_interval() {
        let constraints = [constraint(1, TARGET)];

        let report = solve(&constraints);

        assert_eq!(
            report.spans(),
            &[
                SeedSpan {
                    lo: 0,
                    hi: 1_052_689,
                },
                SeedSpan {
                    lo: 4_293_212_816,
                    hi: Q,
                },
            ]
        );

        assert_eq!(report.total_seeds(), 2_807_169);

        check_endpoints(VisionRecipe::fixed_v1(), &report, &constraints);
    }

    #[test]
    fn vision_capacity_duplicate_and_period_constraints() {
        let baseline = solve(&[constraint(1, TARGET)]);

        for constraints in [
            vec![constraint(1, TARGET), constraint(1, TARGET)],
            vec![constraint(1, TARGET), constraint(17, TARGET)],
            vec![constraint(1, TARGET), constraint(9, SWAPPED)],
            vec![
                constraint(9, SWAPPED),
                constraint(17, TARGET),
                constraint(1, TARGET),
            ],
        ] {
            assert_eq!(solve(&constraints), baseline);
        }
    }

    #[test]
    fn vision_capacity_impossible_constraints() {
        for constraints in [
            [constraint(1, TARGET), constraint(1, SWAPPED)],
            [constraint(1, TARGET), constraint(9, TARGET)],
            [constraint(1, TARGET), constraint(17, SWAPPED)],
        ] {
            let report = solve(&constraints);

            assert!(!report.is_reachable());
            assert_eq!(report.total_seeds(), 0);
            assert_eq!(report.witness_seed(), None);
            assert!(report.spans().is_empty());
        }

        assert!(!solve(&[constraint(1, [0; 6])]).is_reachable());
    }

    #[test]
    fn vision_capacity_reference_seed_42() {
        let recipe = VisionRecipe::fixed_v1();

        let model = ClosedForm::new(recipe, 42).unwrap();

        let constraints: Vec<_> = (1..=16).map(|n| constraint(n, bytes(&model, n))).collect();

        let report = solve(&constraints);

        assert!(report.contains(42));

        assert_eq!(report.spans(), &[SeedSpan { lo: 0, hi: 350_897 }]);

        assert_eq!(report.total_seeds(), 350_897);

        check_endpoints(recipe, &report, &constraints);

        let mut reversed = constraints.clone();
        reversed.reverse();

        assert_eq!(solve(&reversed), report);

        println!("seed 42: {} equivalent seeds", report.total_seeds());
    }

    #[test]
    fn vision_capacity_shifted_recipe() {
        let recipe = shifted_recipe();

        let seed = Turn32::HALF.0;

        let model = ClosedForm::new(recipe, seed).unwrap();

        let constraints: Vec<_> = [1, 7, 21, 2049, 4096, 4097, 8193]
            .into_iter()
            .map(|n| constraint(n, bytes(&model, n)))
            .collect();

        let report = joint_seed_intervals(recipe, &constraints).unwrap().unwrap();

        assert_eq!(report.cycle_ticks, 255);
        assert_eq!(report.period, 4096);
        assert!(report.contains(seed));
        assert!(report.is_reachable());

        check_endpoints(recipe, &report, &constraints);
    }

    #[test]
    fn vision_capacity_large_valid_index() {
        let recipe = VisionRecipe::fixed_v1();
        let model = ClosedForm::new(recipe, 42).unwrap();

        let n = u64::MAX / 256;

        let constraints = [
            constraint(1, bytes(&model, 1)),
            constraint(n, bytes(&model, n)),
        ];

        let report = solve(&constraints);

        assert!(report.contains(42));

        check_endpoints(recipe, &report, &constraints);
    }

    #[test]
    fn vision_capacity_non_emitting_and_invalid_recipes() {
        let mut recipe = VisionRecipe::fixed_v1();

        recipe.a0 = recipe.a0.wrapping_add(recipe.v_a);

        assert_eq!(joint_seed_intervals(recipe, &[]), Ok(None));

        let mut recipe = VisionRecipe::fixed_v1();

        recipe.v_l = Turn32(recipe.v_l.0 + 1);

        assert_eq!(joint_seed_intervals(recipe, &[]), Ok(None));

        let mut recipe = VisionRecipe::fixed_v1();

        recipe.v_a = Turn32::ZERO;

        assert_eq!(
            joint_seed_intervals(recipe, &[]),
            Err(VisionError::InvalidVelocity)
        );
    }

    #[test]
    fn vision_capacity_overflow_after_impossible_target() {
        let recipe = VisionRecipe::fixed_v1();

        let constraints = [constraint(1, [0; 6]), constraint(u64::MAX, TARGET)];

        assert_eq!(
            joint_seed_intervals(recipe, &constraints),
            Err(VisionError::ClockOverflow)
        );
    }

    #[test]
    fn vision_capacity_prefix_counts() {
        for (p, length, expected) in [
            (1, 0, 1),
            (1, 100, 1530),
            (2, 100, 1530),
            (4, 2, 3060),
            (8, 4, 6120),
            (16, 1, 1530),
            (16, 2, 3060),
            (16, 8, 12240),
            (16, 16, 12240),
            (16, u64::MAX, 12240),
            (4096, 16, 24480),
            (4096, 2048, 3133440),
            (4096, 4096, 3133440),
        ] {
            assert_eq!(prefix_sequence_count(nz(p), length), Some(expected));
        }

        assert_eq!(prefix_sequence_count(nz(3), 1), None);
        assert_eq!(prefix_sequence_count(nz(8192), 1), None);
    }

    #[test]
    fn vision_capacity_selected_counts() {
        assert_eq!(selected_sequence_count(nz(16), &[]), Some(1));

        assert_eq!(
            selected_sequence_count(nz(16), &[nz(1), nz(9), nz(17)]),
            Some(1530)
        );

        assert_eq!(
            selected_sequence_count(nz(16), &[nz(1), nz(2), nz(9), nz(10)]),
            Some(3060)
        );

        assert_eq!(
            selected_sequence_count(nz(16), &[nz(3), nz(2), nz(1), nz(3)]),
            Some(4590)
        );

        assert_eq!(selected_sequence_count(nz(3), &[nz(1)]), None);
    }

    #[test]
    fn vision_capacity_selection_bits() {
        for (count, expected) in [
            (1, 0),
            (2, 1),
            (3, 2),
            (256, 8),
            (1530, 11),
            (12240, 14),
            (3133440, 22),
            (Q, 32),
            (u64::MAX, 64),
        ] {
            assert_eq!(selection_bits(count), Some(expected));
        }

        assert_eq!(selection_bits(0), None);
    }

    /// Independent boundary oracle for fixed-v1.
    ///
    /// Uses the reference field equation directly rather
    /// than the M4 inverse interval implementation.
    #[test]
    fn vision_capacity_reference_boundary_oracle() {
        let recipe = VisionRecipe::fixed_v1();

        let k = 1530u64;
        let mut boundaries = BTreeSet::new();

        for n in 1..=8u64 {
            let offset = (Q / 4 + n * 5 * (Q / 16)) % Q;

            for rank in 0..k {
                let boundary = (rank * Q + k - 1) / k;

                let seed = (boundary + Q - offset) % Q;

                boundaries.insert(seed as u32);
            }
        }

        assert_eq!(boundaries.len(), 12_240);

        let mut sequences = BTreeSet::new();

        let reference = ClosedForm::new(recipe, 42).unwrap();

        let constraints: Vec<_> = (1..=8)
            .map(|n| constraint(n, bytes(&reference, n)))
            .collect();

        let report = solve(&constraints);

        for seed in boundaries.iter().copied() {
            let model = ClosedForm::new(recipe, seed).unwrap();

            let previous = ClosedForm::new(recipe, seed.wrapping_sub(1)).unwrap();

            let sequence: Vec<_> = (1..=8).map(|n| bytes(&model, n)).collect();

            let previous_sequence: Vec<_> = (1..=8).map(|n| bytes(&previous, n)).collect();

            assert_ne!(sequence, previous_sequence);

            assert_eq!(report.contains(seed), matches(recipe, seed, &constraints));

            let before = seed.wrapping_sub(1);

            assert_eq!(
                report.contains(before),
                matches(recipe, before, &constraints)
            );

            assert!(
                sequences.insert(sequence),
                "two distinct seed cells produced one vector"
            );
        }

        assert_eq!(sequences.len(), 12_240);

        assert_eq!(
            Some(sequences.len() as u64),
            prefix_sequence_count(nz(16), 8)
        );

        println!(
            "capacity oracle: {} boundaries, {} unique sequences",
            boundaries.len(),
            sequences.len()
        );
    }

    #[test]
    fn vision_capacity_shifted_boundary_count() {
        let k = 1530u64;
        let mut boundaries = BTreeSet::new();

        for n in 1..=16u64 {
            let offset = (Q / 4 + n * 1275 * (Q / 4096)) % Q;

            for rank in 0..k {
                let boundary = (rank * Q + k - 1) / k;

                boundaries.insert(((boundary + Q - offset) % Q) as u32);
            }
        }

        assert_eq!(boundaries.len(), 24_480);

        assert_eq!(
            Some(boundaries.len() as u64),
            prefix_sequence_count(nz(4096), 16)
        );
    }
}
