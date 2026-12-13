use std::num::NonZeroU64;

use k8dnz_core::fixed::turn32::Turn32;
use k8dnz_core::signal::token::Rgb;
use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::math::ClosedForm;
use k8dnz_core::vision::{
    color_at as reference_color_at, wave_field as wave, VisionMachine, VisionRecipe,
};

const Q: i128 = 1i128 << 32;
const H: i128 = Q / 2;
const L: i64 = 65536;
const K: i64 = 1530;

fn rank_rgb(rank: i64, brightness: i64) -> Rgb {
    let up = (rank % brightness) as u8;
    let b = brightness as u8;
    let down = b - up;

    match rank / brightness {
        0 => Rgb::new(b, up, 0),
        1 => Rgb::new(down, b, 0),
        2 => Rgb::new(0, b, up),
        3 => Rgb::new(0, down, b),
        4 => Rgb::new(up, 0, b),
        5 => Rgb::new(b, 0, down),
        _ => unreachable!(),
    }
}

fn oracle_color(phase: Turn32, j: u32, n: u32, tick: u64, seed: u32) -> Option<Rgb> {
    if n == 0 || j > n {
        return None;
    }

    let p = i128::from(phase.0);
    let j = i128::from(j);
    let n = i128::from(n);

    let common = i128::from(seed >> 16) * 65536;

    let low = i128::from(seed & 0xffff);

    let signed_low = if low >= 32768 { low - 65536 } else { low };

    let differential = signed_low * 65536;

    let triangle = if p <= H { H - 2 * p } else { 2 * p - 3 * H };

    let displacement = differential * triangle / H;

    let height = Q * j / (4 * n);

    let time = i128::from(tick % 4096) * 5 * (Q / 4096);

    let hue = (p + common + displacement + height + time).rem_euclid(Q);

    let brightness = 128 + 127 * j / n;

    let rank = 6 * brightness * hue / Q;

    Some(rank_rgb(rank as i64, brightness as i64))
}

#[test]
fn vision_m7c_independent_surface_oracle() {
    let mut checked = 0u64;

    for i in 0..=256u32 {
        let p = Turn32(i.wrapping_mul(0x01010101));

        for (j, n) in [
            (0, 1),
            (1, 1),
            (0, 128),
            (1, 128),
            (64, 128),
            (127, 128),
            (128, 128),
            (1, u32::MAX),
            (u32::MAX - 1, u32::MAX),
            (u32::MAX, u32::MAX),
        ] {
            for tick in [0, 1, 256, 4095, 4096, u64::MAX] {
                for seed in [
                    0,
                    1,
                    0x00004000,
                    0x00007fff,
                    0x00008000,
                    0x12345678,
                    0x80008000,
                    u32::MAX,
                ] {
                    assert_eq!(
                        wave::color_at(p, j, n, tick, seed),
                        oracle_color(p, j, n, tick, seed),
                        "phase={} j={j} n={n} tick={tick} seed={seed:08x}",
                        p.0
                    );

                    checked += 1;
                }
            }
        }
    }

    assert_eq!(checked, 123_360);

    for seed in [0, 0x12345678, u32::MAX] {
        assert_eq!(wave::color_at(Turn32::ZERO, 0, 0, 0, seed), None);

        assert_eq!(wave::color_at(Turn32::ZERO, 129, 128, 0, seed), None);
    }

    println!("M7C_SURFACE_ORACLE_CHECKS={checked}");
}

#[test]
fn vision_m7c_zero_differential_matches_reference() {
    for common in [0u32, 1, 32767, 32768, 65535] {
        let seed = common << 16;

        for p in [
            Turn32::ZERO,
            Turn32(1),
            Turn32(123456789),
            Turn32(1 << 30),
            Turn32::HALF,
            Turn32(u32::MAX),
        ] {
            for j in [0, 1, 64, 127, 128] {
                for tick in [0, 1, 256, 4095, u64::MAX] {
                    assert_eq!(
                        wave::color_at(p, j, 128, tick, seed),
                        reference_color_at(p, j, 128, tick, seed)
                    );
                }
            }
        }
    }
}

#[test]
fn vision_m7c_sequential_and_direct_agree() {
    for (recipe_id, cycle) in [(RecipeId::FixedV1, 256u64), (RecipeId::ShiftedV1, 255u64)] {
        let recipe = recipe_id.recipe();

        let mut machine = VisionMachine::new(recipe, 0).unwrap();

        let model = ClosedForm::new(recipe, 0).unwrap();

        let mut emissions = 0u64;

        for tick in 0..=3 * cycle {
            let sequential = if tick == 0 {
                machine.snapshot()
            } else {
                machine.step().unwrap()
            };

            let direct = model.record_at(tick).unwrap();

            assert_eq!(sequential, direct);

            let authorized = tick != 0 && tick % cycle == 0;

            for seed in [0, 0x00004000, 0x12345678, u32::MAX] {
                let a = wave::sample_landing(&sequential, seed);

                let b = wave::sample_landing(&direct, seed);

                assert_eq!(a, b);
                assert_eq!(a.is_some(), authorized);
            }

            if authorized {
                emissions += 1;
            }
        }

        assert_eq!(emissions, 3);

        println!("M7C_AUTHORIZED cycle={cycle} emissions={emissions}");
    }
}

#[test]
fn vision_m7c_kernel_and_temporal_period() {
    for seed in [0, 1, 0x12345678, 0x00004000, 0x80008000, u32::MAX] {
        let alias = seed ^ 0x80008000;

        for p in [Turn32::ZERO, Turn32::HALF] {
            for tick in [0, 1, 256, 4095, u64::MAX] {
                assert_eq!(
                    wave::color_at(p, 128, 128, tick, seed),
                    wave::color_at(p, 128, 128, tick, alias)
                );
            }
        }

        for p in [
            Turn32::ZERO,
            Turn32(123456789),
            Turn32(1 << 30),
            Turn32::HALF,
            Turn32(u32::MAX),
        ] {
            for tick in [0, 1, 255, 256, 4095] {
                assert_eq!(
                    wave::color_at(p, 64, 128, tick, seed),
                    wave::color_at(p, 64, 128, tick + 4096, seed,)
                );
            }

            assert_eq!(
                wave::color_at(p, 128, 128, u64::MAX, seed),
                wave::color_at(p, 128, 128, 4095, seed)
            );
        }
    }

    let quarter = Turn32(1 << 30);

    assert_ne!(
        wave::color_at(quarter, 64, 128, 256, 0),
        wave::color_at(quarter, 64, 128, 256, 0x80008000,)
    );
}

fn even_coordinate(rank: i64) -> i64 {
    let lo = (rank * L + K - 1) / K;
    let hi = ((rank + 1) * L + K - 1) / K;

    let x = lo + lo.rem_euclid(2);

    assert!(x < hi);

    x
}

fn witness_seed(rank_a: i64, rank_c: i64, tick: u64) -> u32 {
    let x = even_coordinate(rank_a);
    let y = even_coordinate(rank_c);

    let offset = (L / 4 + 80 * (tick % 4096) as i64).rem_euclid(L);

    let common = ((x + y - L / 2) / 2 - offset).rem_euclid(L);

    let differential = ((x - y + L / 2) / 2).rem_euclid(L);

    ((common as u32) << 16) | differential as u32
}

#[test]
fn vision_m7c_full_alphabet_through_public_api() {
    let model = ClosedForm::new(VisionRecipe::fixed_v1(), 0).unwrap();

    let record = model
        .emission_at(NonZeroU64::new(1).unwrap())
        .unwrap()
        .unwrap();

    let mut checked = 0u64;

    for rank_a in 0..K {
        for rank_c in 0..K {
            let seed = witness_seed(rank_a, rank_c, record.tick);

            let pair = wave::sample_landing(&record, seed).unwrap();

            assert_eq!(
                pair.a,
                rank_rgb(rank_a, 255),
                "rank_a={rank_a} rank_c={rank_c} seed={seed:08x}"
            );

            assert_eq!(
                pair.c,
                rank_rgb(rank_c, 255),
                "rank_a={rank_a} rank_c={rank_c} seed={seed:08x}"
            );

            checked += 1;
        }
    }

    assert_eq!(checked, 2_340_900);

    println!("M7C_PUBLIC_API_WITNESSES={checked}");
}
