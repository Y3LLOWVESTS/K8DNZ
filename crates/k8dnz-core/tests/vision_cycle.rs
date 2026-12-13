use std::collections::HashSet;

use k8dnz_core::fixed::turn32::Turn32;

use k8dnz_core::vision::{color_at, MotionEvent, Stage, TickRecord, VisionMachine, VisionRecipe};

const U: u32 = 1 << 24;

fn trace(seed: u32) -> Vec<TickRecord> {
    let mut m = VisionMachine::new(VisionRecipe::fixed_v1(), seed).unwrap();

    let mut records = vec![m.snapshot()];

    for _ in 0..256 {
        records.push(m.step().unwrap());
    }

    assert_eq!(m.emissions(), 1);
    assert_eq!(m.snapshot(), records[256]);

    records
}

#[test]
fn reference_cycle_matches_every_free_and_climb_position() {
    let recipe = VisionRecipe::fixed_v1();
    let g = recipe.geometry();

    assert_eq!((g.base_radius, g.top_radius, g.height), (128, 256, 640));

    assert_eq!(g.centers_x(), [-256, 0, 256]);
    assert_eq!(recipe.climb_steps(), 128);

    let mut m = VisionMachine::new(recipe, 0).unwrap();

    let mut records = vec![m.snapshot()];

    for _ in 0..256 {
        records.push(m.step().unwrap());

        assert_eq!(m.recipe().geometry(), g);
    }

    assert_eq!(records.len(), 257);
    assert_eq!(records[0].event, MotionEvent::Initial);

    assert_eq!((records[0].a, records[0].c), (Turn32::HALF, Turn32::ZERO));

    for (t, s) in records.iter().enumerate() {
        assert_eq!(s.tick, t as u64);
        assert_eq!(s.cycle, 1);
        assert_eq!(s.total_climb_steps, 128);

        assert_eq!(s.event.pair().is_some(), t == 256);

        assert!(!s.event.is_terminal());

        if t < 128 {
            assert_eq!(s.stage, Stage::Free, "tick={t}");
            assert_eq!(s.climb_step, None);

            assert_eq!(s.a.0, ((128 + 5 * t as u32) % 256) * U, "tick={t}");

            assert_eq!(
                s.c.0,
                ((-7 * t as i32).rem_euclid(256) as u32) * U,
                "tick={t}"
            );

            if t > 0 {
                assert_eq!(s.event, MotionEvent::Advance);

                assert_eq!(s.a.0.wrapping_sub(records[t - 1].a.0), 5 * U);

                assert_eq!(records[t - 1].c.0.wrapping_sub(s.c.0), 7 * U);
            }
        } else {
            let j = (t - 128) as u32;

            assert_eq!(s.stage, Stage::Climb);
            assert_eq!(s.climb_step, Some(j));

            assert_eq!(s.a.0, ((128 + 3 * j) % 256) * U, "tick={t}");

            assert_eq!(s.c.0, ((3 * j) % 256) * U, "tick={t}");

            assert_eq!(s.c.0.wrapping_sub(s.a.0), Turn32::HALF.0);

            if j > 0 {
                assert_eq!(s.a.0.wrapping_sub(records[t - 1].a.0), 3 * U);

                assert_eq!(s.c.0.wrapping_sub(records[t - 1].c.0), 3 * U);
            }

            let section = g.section(j, 128).unwrap();

            assert_eq!(section.denominator, 128);

            assert_eq!(section.radius_num, u64::from(128 + j) * 128);

            assert_eq!(section.height_num, u64::from(5 * j) * 128);

            if j > 0 && j < 128 {
                assert_eq!(s.event, MotionEvent::Advance);
            }
        }
    }

    let transfer = records[128];

    assert_eq!(
        transfer.event,
        MotionEvent::Transfer {
            incoming_a: Turn32::ZERO,
            incoming_c: Turn32::HALF,
        }
    );

    assert_eq!((transfer.a, transfer.c), (Turn32::HALF, Turn32::ZERO));

    let r = i64::from(g.base_radius);
    let [ax, bx, cx] = g.centers_x();

    assert_eq!(ax + r, bx - r);
    assert_eq!(cx - r, bx + r);

    assert_eq!((ax + r, cx - r), (-128, 128));

    assert_eq!(records[255].event, MotionEvent::Advance);

    let landing = records[256];

    assert_eq!((landing.a, landing.c), (Turn32::ZERO, Turn32::HALF));

    assert_eq!(
        landing.event.pair().unwrap().to_bytes(),
        [0x00, 0xA0, 0xFF, 0xFF, 0x5F, 0x00]
    );

    assert_eq!(128u64 * u64::from(3 * U) % u64::from(Turn32::HALF.0), 0);

    assert_eq!(
        records
            .iter()
            .filter(|s| { matches!(s.event, MotionEvent::Transfer { .. }) })
            .count(),
        1
    );

    assert_eq!(
        records.iter().filter(|s| s.event.pair().is_some()).count(),
        1
    );

    assert_eq!(m.emissions(), 1);

    println!(
        "tick stage a_raw c_raw climb_step \
         radius_num height_num denominator event"
    );

    for t in [0, 1, 32, 96, 127, 128, 129, 160, 192, 224, 255, 256] {
        let s = records[t];

        let section = g.section(s.climb_step.unwrap_or(0), 128).unwrap();

        println!(
            "{} {:?} {} {} {:?} {} {} {} {:?}",
            s.tick,
            s.stage,
            s.a.0,
            s.c.0,
            s.climb_step,
            section.radius_num,
            section.height_num,
            section.denominator,
            s.event
        );
    }
}

#[test]
fn equal_local_phases_at_tick_32_do_not_release() {
    let s = trace(0)[32];

    assert_eq!((s.a.0, s.c.0), (32 * U, 32 * U));

    assert_eq!((s.stage, s.event), (Stage::Free, MotionEvent::Advance));

    assert_eq!(s.event.pair(), None);
}

#[test]
fn equal_local_phases_at_tick_96_do_not_release() {
    let s = trace(0)[96];

    assert_eq!((s.a.0, s.c.0), (96 * U, 96 * U));

    assert_eq!((s.stage, s.event), (Stage::Free, MotionEvent::Advance));

    assert_eq!(s.event.pair(), None);
}

#[test]
fn replay_is_exact_and_seed_does_not_change_motion() {
    let first = trace(0);
    let repeated = trace(0);

    assert_eq!(first, repeated);

    let shifted = trace(Turn32::HALF.0);

    for (x, y) in first.iter().zip(shifted.iter()) {
        assert_eq!(x.event.pair().is_some(), y.event.pair().is_some());

        if x.event.pair().is_some() {
            assert_eq!(
                *x,
                TickRecord {
                    event: x.event,
                    ..*y
                }
            );

            assert_ne!(x.event, y.event);
        } else {
            assert_eq!(x, y);
        }
    }

    let m = VisionMachine::new(VisionRecipe::fixed_v1(), u32::MAX).unwrap();

    assert_eq!(m.seed(), u32::MAX);
}

#[test]
fn geometry_preserves_exact_fractional_sections() {
    let g = VisionRecipe::fixed_v1().geometry();

    let s = g.section(1, 3).unwrap();

    assert_eq!((s.radius_num, s.height_num, s.denominator), (512, 640, 3));

    assert_eq!(g.section(1, 3), Some(s));

    assert_eq!(g.section(0, 0), None);
    assert_eq!(g.section(4, 3), None);
}

#[test]
fn seventeen_cycles_preserve_motion_and_field_period() {
    let recipe = VisionRecipe::fixed_v1();
    let geometry = recipe.geometry();

    let reference = trace(0);

    let mut m = VisionMachine::new(recipe, 0).unwrap();

    let mut pairs = Vec::new();
    let mut transfers = 0u64;

    for tick in 1u64..=(17 * 256) {
        let s = m.step().unwrap();

        let local_tick = ((tick - 1) % 256 + 1) as usize;

        let expected_cycle = (tick - 1) / 256 + 1;

        let expected = reference[local_tick];

        assert_eq!(s.tick, tick);
        assert_eq!(s.cycle, expected_cycle);
        assert_eq!(s.stage, expected.stage);
        assert_eq!(s.a, expected.a);
        assert_eq!(s.c, expected.c);

        assert_eq!(s.climb_step, expected.climb_step);

        assert_eq!(s.total_climb_steps, expected.total_climb_steps);

        assert_eq!(m.recipe().geometry(), geometry);

        if local_tick != 256 {
            assert_eq!(s.event, expected.event);
        }

        if matches!(s.event, MotionEvent::Transfer { .. }) {
            transfers += 1;
            assert_eq!(local_tick, 128);
        }

        assert_eq!(s.event.pair().is_some(), local_tick == 256);

        if let Some(pair) = s.event.pair() {
            let bytes = pair.to_bytes();

            pairs.push(bytes);

            println!("pair={} tick={} bytes={:02X?}", pairs.len(), tick, bytes);
        }

        assert_eq!(m.emissions(), tick / 256);
        assert_eq!(m.snapshot(), s);
    }

    assert_eq!(transfers, 17);
    assert_eq!(pairs.len(), 17);

    assert_eq!(pairs[0], [0x00, 0xA0, 0xFF, 0xFF, 0x5F, 0x00]);

    assert_eq!(pairs[1], [0xFF, 0x00, 0xC0, 0x00, 0xFF, 0x3F]);

    assert_eq!(pairs[2], [0xE0, 0xFF, 0x00, 0x1F, 0x00, 0xFF]);

    assert_eq!(pairs[3], [0x00, 0xFF, 0xFF, 0xFF, 0x00, 0x00]);

    assert_eq!(pairs[15], [0x80, 0xFF, 0x00, 0x7F, 0x00, 0xFF]);

    assert_eq!(pairs[16], pairs[0]);

    let unique: HashSet<[u8; 6]> = pairs[..16].iter().copied().collect();

    assert_eq!(unique.len(), 16);

    println!(
        "period: {} distinct pairs; \
         pair 17 repeats pair 1",
        unique.len()
    );
}

#[test]
fn emission_colors_match_independent_surface_samples() {
    for seed in [0, 1, 42, Turn32::HALF.0, u32::MAX] {
        let mut m = VisionMachine::new(VisionRecipe::fixed_v1(), seed).unwrap();

        for _ in 0..1024 {
            let s = m.step().unwrap();

            if let Some(pair) = s.event.pair() {
                let j = s.climb_step.unwrap();
                let n = s.total_climb_steps;

                assert_eq!(j, n);

                assert_eq!(pair.a, color_at(s.a, j, n, s.tick, seed).unwrap());

                assert_eq!(pair.c, color_at(s.c, j, n, s.tick, seed).unwrap());
            }
        }

        assert_eq!(m.emissions(), 4);
    }
}

#[test]
fn half_turn_seed_swaps_colors_without_changing_timing() {
    let baseline = trace(0);
    let shifted = trace(Turn32::HALF.0);

    let a = baseline[256];
    let b = shifted[256];

    assert_eq!(a.tick, b.tick);
    assert_eq!(a.cycle, b.cycle);
    assert_eq!(a.a, b.a);
    assert_eq!(a.c, b.c);

    let original = a.event.pair().unwrap();
    let shifted = b.event.pair().unwrap();

    assert_eq!(original.a, shifted.c);
    assert_eq!(original.c, shifted.a);

    assert_eq!(shifted.to_bytes(), [0xFF, 0x5F, 0x00, 0x00, 0xA0, 0xFF]);
}
