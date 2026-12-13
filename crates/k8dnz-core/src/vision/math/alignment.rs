use crate::fixed::turn32::Turn32;
use crate::vision::{VisionError, VisionRecipe};

const Q: u64 = 1u64 << 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Alignment {
    pub first_tick: u64,
    pub period: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Congruence {
    residue: u64,
    period: u64,
}

// Multiplicative inverse of an odd integer modulo 2^32.
fn inverse_odd(odd: u32) -> u32 {
    debug_assert_eq!(odd & 1, 1);

    let mut x = 1u32;

    for _ in 0..5 {
        x = x.wrapping_mul(2u32.wrapping_sub(odd.wrapping_mul(x)));
    }

    x
}

// Solve velocity * t = distance (mod 2^32).
fn solve_linear(velocity: u32, distance: u32) -> Option<Congruence> {
    if velocity == 0 {
        return if distance == 0 {
            Some(Congruence {
                residue: 0,
                period: 1,
            })
        } else {
            None
        };
    }

    let shift = velocity.trailing_zeros();
    let divisor = 1u64 << shift;

    if u64::from(distance) % divisor != 0 {
        return None;
    }

    let period = Q / divisor;

    let reduced_velocity = velocity >> shift;
    let reduced_distance = distance >> shift;

    let inverse = inverse_odd(reduced_velocity);

    let residue = u64::from(reduced_distance.wrapping_mul(inverse)) & (period - 1);

    Some(Congruence { residue, period })
}

// Combine two congruences whose periods are powers of two.
fn combine(a: Congruence, c: Congruence) -> Option<Congruence> {
    let (large, small) = if a.period >= c.period { (a, c) } else { (c, a) };

    if large.residue & (small.period - 1) != small.residue {
        return None;
    }

    Some(large)
}

/// Solve simultaneous lower contact for unrestricted free orbit.
///
/// A advances by v_a; C retreats by v_c.
/// Both velocities are unsigned angular increments.
///
/// The first tick is strictly positive, matching the
/// reference engine's move-before-contact convention.
///
/// The period describes uninterrupted free orbit,
/// not the full cycle after transfer into the frustum.
///
/// Zero and equal velocities are supported mathematically.
/// VisionRecipe validation imposes its own restrictions.
pub fn solve_alignment(a0: Turn32, c0: Turn32, v_a: Turn32, v_c: Turn32) -> Option<Alignment> {
    let distance_a = 0u32.wrapping_sub(a0.0);

    let distance_c = c0.0.wrapping_sub(Turn32::HALF.0);

    let a = solve_linear(v_a.0, distance_a)?;
    let c = solve_linear(v_c.0, distance_c)?;

    let solution = combine(a, c)?;

    let first_tick = if solution.residue == 0 {
        solution.period
    } else {
        solution.residue
    };

    Some(Alignment {
        first_tick,
        period: solution.period,
    })
}

/// Calculate the first lower contact for a valid vision recipe.
pub fn alignment_for_recipe(recipe: VisionRecipe) -> Result<Option<Alignment>, VisionError> {
    recipe.validate()?;

    Ok(solve_alignment(
        recipe.a0, recipe.c0, recipe.v_a, recipe.v_c,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::vision::{MotionEvent, VisionMachine};

    const U: u32 = 1 << 24;
    const GRID: u32 = 1 << 28;

    #[test]
    fn vision_alignment_reference_recipe() {
        let result = alignment_for_recipe(VisionRecipe::fixed_v1()).unwrap();

        assert_eq!(
            result,
            Some(Alignment {
                first_tick: 128,
                period: 256,
            })
        );

        println!("reference alignment: {result:?}");
    }

    #[test]
    fn vision_alignment_incompatible_contacts() {
        let mut recipe = VisionRecipe::fixed_v1();

        recipe.a0 = recipe.a0.wrapping_add(recipe.v_a);

        assert_eq!(alignment_for_recipe(recipe), Ok(None));

        recipe.c0 = recipe.c0.wrapping_sub(recipe.v_c);

        assert_eq!(
            alignment_for_recipe(recipe),
            Ok(Some(Alignment {
                first_tick: 127,
                period: 256,
            }))
        );
    }

    #[test]
    fn vision_alignment_unreachable_individual_contact() {
        let result = solve_alignment(Turn32(1), Turn32::HALF, Turn32(2), Turn32(3));

        assert_eq!(result, None);

        // C cannot reach the half-turn position
        // when its displacement is odd and speed is even.
        let result = solve_alignment(
            Turn32::ZERO,
            Turn32(Turn32::HALF.0 + 1),
            Turn32(3),
            Turn32(2),
        );

        assert_eq!(result, None);
    }

    #[test]
    fn vision_alignment_initial_contact_uses_positive_tick() {
        let result = solve_alignment(Turn32::ZERO, Turn32::HALF, Turn32(1), Turn32(3));

        assert_eq!(
            result,
            Some(Alignment {
                first_tick: Q,
                period: Q,
            })
        );

        println!("initial contact recurrence: {result:?}");
    }

    #[test]
    fn vision_alignment_near_maximum_period() {
        let v_a = Turn32(u32::MAX);
        let v_c = Turn32(0x8000_0001);

        let a0 = v_a;
        let c0 = Turn32::HALF.wrapping_sub(v_c);

        let result = solve_alignment(a0, c0, v_a, v_c);

        assert_eq!(
            result,
            Some(Alignment {
                first_tick: Q - 1,
                period: Q,
            })
        );

        let tick = result.unwrap().first_tick as u32;

        assert_eq!(a0.0.wrapping_add(v_a.0.wrapping_mul(tick)), Turn32::ZERO.0);

        assert_eq!(c0.0.wrapping_sub(v_c.0.wrapping_mul(tick)), Turn32::HALF.0);

        println!("maximum-period alignment: {result:?}");
    }

    #[test]
    fn vision_alignment_stationary_cases() {
        assert_eq!(
            solve_alignment(Turn32::ZERO, Turn32::HALF, Turn32::ZERO, Turn32::ZERO,),
            Some(Alignment {
                first_tick: 1,
                period: 1,
            })
        );

        assert_eq!(
            solve_alignment(Turn32(1), Turn32::HALF, Turn32::ZERO, Turn32(3),),
            None
        );

        assert_eq!(
            solve_alignment(
                Turn32::ZERO,
                Turn32(Turn32::HALF.0 + 4),
                Turn32::ZERO,
                Turn32(2),
            ),
            Some(Alignment {
                first_tick: 2,
                period: Q / 2,
            })
        );
    }

    #[test]
    fn vision_alignment_rejects_invalid_recipe() {
        let mut recipe = VisionRecipe::fixed_v1();

        recipe.v_a = Turn32::ZERO;

        assert_eq!(
            alignment_for_recipe(recipe),
            Err(VisionError::InvalidVelocity)
        );
    }

    #[test]
    fn vision_alignment_exhaustive_grid16() {
        let mut cases = 0u64;

        for a in 0i32..16 {
            for c in 0i32..16 {
                for va in 0i32..16 {
                    for vc in 0i32..16 {
                        let expected_tick = (1i32..=16).find(|&t| {
                            (a + va * t).rem_euclid(16) == 0 && (c - vc * t).rem_euclid(16) == 8
                        });

                        let expected_period = (1i32..=16)
                            .find(|&t| (va * t).rem_euclid(16) == 0 && (vc * t).rem_euclid(16) == 0)
                            .unwrap();

                        let expected = expected_tick.map(|t| Alignment {
                            first_tick: t as u64,
                            period: expected_period as u64,
                        });

                        let actual = solve_alignment(
                            Turn32(a as u32 * GRID),
                            Turn32(c as u32 * GRID),
                            Turn32(va as u32 * GRID),
                            Turn32(vc as u32 * GRID),
                        );

                        assert_eq!(actual, expected, "a={a} c={c} va={va} vc={vc}");

                        cases += 1;
                    }
                }
            }
        }

        assert_eq!(cases, 65_536);

        println!("alignment grid16: {cases} exact matches");
    }

    #[test]
    fn vision_alignment_matches_motion_engine() {
        let mut hits = 0u64;
        let mut misses = 0u64;

        for a in 0u32..16 {
            for c in 0u32..16 {
                for va in 1u32..=7 {
                    for vc in 1u32..=7 {
                        if va == vc {
                            continue;
                        }

                        let mut recipe = VisionRecipe::fixed_v1();

                        recipe.a0 = Turn32(a * GRID);
                        recipe.c0 = Turn32(c * GRID);
                        recipe.v_a = Turn32(va * GRID);
                        recipe.v_c = Turn32(vc * GRID);

                        let predicted = alignment_for_recipe(recipe).unwrap().map(|x| x.first_tick);

                        let mut machine = VisionMachine::new(recipe, 0).unwrap();

                        let mut observed = None;

                        for _ in 1..=16 {
                            let record = machine.step().unwrap();

                            if matches!(record.event, MotionEvent::Transfer { .. }) {
                                observed = Some(record.tick);
                                break;
                            }
                        }

                        assert_eq!(predicted, observed, "a={a} c={c} va={va} vc={vc}");

                        if observed.is_some() {
                            hits += 1;
                        } else {
                            misses += 1;
                        }
                    }
                }
            }
        }

        assert_eq!((hits, misses), (624, 10_128));

        println!(
            "engine comparison: {} cases; \
             {hits} hits; {misses} misses",
            hits + misses
        );

        // Confirm the reference orbital increments.
        let reference = VisionRecipe::fixed_v1();

        assert_eq!(reference.v_a, Turn32(5 * U));
        assert_eq!(reference.v_c, Turn32(7 * U));
    }
}
