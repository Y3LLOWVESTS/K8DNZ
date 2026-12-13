use std::collections::BTreeSet;
use std::num::NonZeroU64;

use k8dnz_core::fixed::turn32::Turn32;
use k8dnz_core::vision::color_at;
use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::math::ClosedForm;

const Q: i64 = 1i64 << 32;
const H: i64 = Q / 2;
const L: i64 = 1i64 << 16;
const K: i64 = 1530;

fn wrap(x: i64, modulus: i64) -> i64 {
    x.rem_euclid(modulus)
}

fn ceil_div(n: i64, d: i64) -> i64 {
    n / d + i64::from(n % d != 0)
}

fn triangle(p: u32) -> i64 {
    let p = i64::from(p);
    let d = p.min(Q - p);
    H - 2 * d
}

fn displacement(p: u32, v: i64) -> i64 {
    ((i128::from(v) * i128::from(triangle(p))) / i128::from(H)) as i64
}

fn split_seed(seed: u32) -> (i64, i64) {
    let u = i64::from(seed >> 16) * L;
    let v = i64::from(seed as u16 as i16) * L;
    (u, v)
}

fn baseline_rgb(p: u32, j: u32, n: u32, tick: u64, seed: u32) -> [u8; 3] {
    let rgb = color_at(Turn32(p), j, n, tick, seed).expect("valid field coordinates");

    [rgb.r, rgb.g, rgb.b]
}

fn candidate_rgb(p: u32, j: u32, n: u32, tick: u64, seed: u32) -> [u8; 3] {
    let (u, v) = split_seed(seed);
    let offset = wrap(u + displacement(p, v), Q);

    baseline_rgb(p, j, n, tick, offset as u32)
}

fn candidate_pair(p: u32, tick: u64, seed: u32) -> [u8; 6] {
    let a = candidate_rgb(p, 128, 128, tick, seed);

    let c = candidate_rgb(p.wrapping_add(H as u32), 128, 128, tick, seed);

    [a[0], a[1], a[2], c[0], c[1], c[2]]
}

fn rgb_for_rank(rank: i64) -> [u8; 3] {
    assert!((0..K).contains(&rank));

    let up = (rank % 255) as u8;
    let down = 255 - up;

    match rank / 255 {
        0 => [255, up, 0],
        1 => [down, 255, 0],
        2 => [0, 255, up],
        3 => [0, down, 255],
        4 => [up, 0, 255],
        5 => [255, 0, down],
        _ => unreachable!(),
    }
}

fn complementary(a: [u8; 3], c: [u8; 3], b: u8) -> bool {
    a.iter()
        .zip(c.iter())
        .all(|(&x, &y)| u16::from(x) + u16::from(y) == u16::from(b))
}

fn rank_bounds(rank: i64) -> (i64, i64) {
    (ceil_div(rank * L, K), ceil_div((rank + 1) * L, K))
}

fn even_coordinate(rank: i64) -> i64 {
    let (lo, hi) = rank_bounds(rank);
    let x = lo + lo.rem_euclid(2);

    assert!(x < hi);

    x
}

fn inverse_witness(rank_a: i64, rank_c: i64, tick: u64) -> u32 {
    let x = even_coordinate(rank_a);
    let y = even_coordinate(rank_c);

    let a = wrap(L / 4 + 80 * (tick % 4096) as i64, L);

    let c = (x + y - L / 2) / 2;
    let v = (x - y + L / 2) / 2;

    let u = wrap(c - a, L);
    let v = wrap(v, L);

    ((u as u32) << 16) | v as u32
}

fn boundary_classes(cycle_ticks: i64, prefix: i64) -> (u64, u64, u64) {
    assert!(prefix > 0);

    let mut boundaries = vec![false; L as usize];

    for t in 1..=prefix {
        let shift = wrap(80 * cycle_ticks * t, L);

        for rank in 0..K {
            let boundary = ceil_div(rank * L, K);
            let translated = wrap(boundary - shift, L);

            boundaries[translated as usize] = true;
        }
    }

    let starts: Vec<i64> = boundaries
        .iter()
        .enumerate()
        .filter_map(|(i, &present)| present.then_some(i as i64))
        .collect();

    let mut even_only = 0u64;
    let mut odd_only = 0u64;

    for i in 0..starts.len() {
        let start = starts[i];

        let end = if i + 1 < starts.len() {
            starts[i + 1]
        } else {
            starts[0] + L
        };

        let width = end - start;

        assert!(width > 0);

        if width == 1 {
            if start % 2 == 0 {
                even_only += 1;
            } else {
                odd_only += 1;
            }
        }
    }

    (starts.len() as u64, even_only, odd_only)
}

fn sequence_capacity(cycle_ticks: i64, prefix: i64) -> u64 {
    let (m, e, o) = boundary_classes(cycle_ticks, prefix);
    m * m - 2 * e * o
}

#[test]
fn vision_m7b_triangle_symmetry() {
    assert_eq!(triangle(0), H);
    assert_eq!(triangle((Q / 4) as u32), 0);
    assert_eq!(triangle(H as u32), -H);
    assert_eq!(triangle((3 * Q / 4) as u32), 0);
    assert_eq!(triangle(u32::MAX), H - 2);

    for i in 0..65536u32 {
        let p = i << 16;
        let opposite = p.wrapping_add(H as u32);

        assert_eq!(triangle(p), -triangle(opposite));

        for k in [2u32, 4, 6] {
            assert_eq!(
                triangle(p.wrapping_mul(k)),
                triangle(opposite.wrapping_mul(k))
            );
        }

        for k in [1u32, 3, 5] {
            assert_eq!(
                triangle(p.wrapping_mul(k)),
                -triangle(opposite.wrapping_mul(k))
            );
        }
    }

    for p in [0, 1, 3, 123456789, u32::MAX] {
        for v in [-H, -1234567, -1, 0, 1, 1234567, H - 1] {
            assert_eq!(
                displacement(p, v),
                -displacement(p.wrapping_add(H as u32), v)
            );
        }
    }
}

#[test]
fn vision_m7b_integer_decomposition() {
    for b in 0i64..=16 {
        for a in 0..=b {
            for c in 0..=b {
                let e2 = a + c;
                let o2 = a - c;

                assert!((0..=2 * b).contains(&e2));
                assert!(o2.abs() <= e2.min(2 * b - e2));
                assert_eq!(e2.rem_euclid(2), o2.rem_euclid(2));

                assert_eq!((e2 + o2) / 2, a);
                assert_eq!((e2 - o2) / 2, c);
            }
        }

        for e2 in -1..=2 * b + 1 {
            for o2 in -2 * b - 1..=2 * b + 1 {
                let valid = e2 >= 0
                    && e2 <= 2 * b
                    && o2.abs() <= e2.min(2 * b - e2)
                    && e2.rem_euclid(2) == o2.rem_euclid(2);

                let reconstructs = (e2 + o2) % 2 == 0
                    && (e2 - o2) % 2 == 0
                    && (0..=b).contains(&((e2 + o2) / 2))
                    && (0..=b).contains(&((e2 - o2) / 2));

                assert_eq!(valid, reconstructs);
            }
        }
    }
}

#[test]
fn vision_m7b_reference_and_negative_controls() {
    for p in [0u32, 1, 123456789, H as u32, u32::MAX] {
        let opposite = p.wrapping_add(H as u32);

        for j in [0u32, 1, 64, 127, 128] {
            let brightness = (128 + 127 * j / 128) as u8;

            for tick in [0, 1, 256, 4095, u64::MAX] {
                for seed in [0u32, 0x00010000, 0x80000000, 0xffff0000] {
                    assert_eq!(
                        candidate_rgb(p, j, 128, tick, seed),
                        baseline_rgb(p, j, 128, tick, seed)
                    );
                }

                let even_a = triangle(p.wrapping_mul(2)) as u32;
                let even_c = triangle(opposite.wrapping_mul(2)) as u32;

                assert_eq!(even_a, even_c);

                let a = baseline_rgb(p, j, 128, tick, even_a);
                let c = baseline_rgb(opposite, j, 128, tick, even_c);

                assert!(complementary(a, c, brightness));
            }
        }
    }

    let reference = candidate_pair(0, 256, 0);

    assert_eq!(reference, [0x00, 0xa0, 0xff, 0xff, 0x5f, 0x00]);

    let identical = candidate_pair(0, 256, 0x00004000);

    assert_eq!(identical, [0xdf, 0x00, 0xff, 0xdf, 0x00, 0xff]);

    assert!(!complementary(
        [identical[0], identical[1], identical[2]],
        [identical[3], identical[4], identical[5]],
        255,
    ));

    let swapped = candidate_pair(H as u32, 256, 0x00004001);
    let original = candidate_pair(0, 256, 0x00004001);

    assert_eq!(
        swapped,
        [
            original[3],
            original[4],
            original[5],
            original[0],
            original[1],
            original[2],
        ]
    );
}

#[test]
fn vision_m7b_reduced_lattice_kernel() {
    for modulus in [16i64, 32, 64] {
        let mut counts = vec![0u32; (modulus * modulus) as usize];

        for u in 0..modulus {
            for v in 0..modulus {
                let x = wrap(u + v, modulus);
                let y = wrap(u - v, modulus);

                counts[(x * modulus + y) as usize] += 1;
            }
        }

        for x in 0..modulus {
            for y in 0..modulus {
                let expected = if x % 2 == y % 2 { 2 } else { 0 };

                assert_eq!(counts[(x * modulus + y) as usize], expected);
            }
        }
    }
}

#[test]
fn vision_m7b_full_rank_pair_witnesses() {
    let mut width_42 = 0u64;
    let mut width_43 = 0u64;

    for rank in 0..K {
        let (lo, hi) = rank_bounds(rank);

        match hi - lo {
            42 => width_42 += 1,
            43 => width_43 += 1,
            width => panic!("unexpected rank width {width}"),
        }

        assert!(lo + lo.rem_euclid(2) < hi);
        assert!(lo + 1 - lo.rem_euclid(2) < hi);
    }

    assert_eq!(width_42, 254);
    assert_eq!(width_43, 1276);

    let mut witnesses = 0u64;

    for rank_a in 0..K {
        for rank_c in 0..K {
            let seed = inverse_witness(rank_a, rank_c, 256);
            let actual = candidate_pair(0, 256, seed);

            let a = rgb_for_rank(rank_a);
            let c = rgb_for_rank(rank_c);

            let expected = [a[0], a[1], a[2], c[0], c[1], c[2]];

            assert_eq!(
                actual, expected,
                "rank_a={rank_a} rank_c={rank_c} seed={seed:08x}"
            );

            witnesses += 1;
        }
    }

    assert_eq!(witnesses, 2_340_900);

    println!("M7B_RANK_WIDTH_42={width_42}");
    println!("M7B_RANK_WIDTH_43={width_43}");
    println!("M7B_WITNESSES={witnesses}");
}

#[test]
fn vision_m7b_exact_sequence_capacity() {
    let cases = [
        (256, 1, 2_340_900),
        (256, 2, 9_363_600),
        (256, 4, 37_454_400),
        (256, 8, 149_817_600),
        (256, 16, 149_817_600),
        (255, 1, 2_340_900),
        (255, 2, 9_363_600),
        (255, 4, 37_454_400),
        (255, 8, 139_420_800),
        (255, 16, 505_699_200),
        (255, 32, 1_835_954_468),
        (255, 64, 2_146_875_248),
        (255, 66, 2_147_483_648),
    ];

    for (cycle, prefix, expected) in cases {
        let actual = sequence_capacity(cycle, prefix);

        assert_eq!(actual, expected, "cycle={cycle} prefix={prefix}");

        println!("M7B_CAPACITY cycle={cycle} prefix={prefix} sequences={actual}");
    }

    assert_eq!(boundary_classes(256, 8), (12_240, 0, 0));

    assert!(boundary_classes(255, 65).0 < 65_536);

    assert_eq!(boundary_classes(255, 66), (65_536, 32_768, 32_768));

    println!("M7B_FIXED_SATURATION=8");
    println!("M7B_SHIFTED_SATURATION=66");
}

#[test]
fn vision_m7b_authorized_timing_and_periods() {
    for (recipe_id, cycle, period) in [
        (RecipeId::FixedV1, 256u64, 16u64),
        (RecipeId::ShiftedV1, 255u64, 4096u64),
    ] {
        let model = ClosedForm::new(recipe_id.recipe(), 0).unwrap();

        assert_eq!(model.cycle_ticks(), Some(cycle));

        assert!(model.record_at(cycle - 1).unwrap().event.pair().is_none());

        for seed in [0u32, 0x00004000, 0x00008000, 0x12345678, u32::MAX] {
            let mut pairs = BTreeSet::new();

            for index in 1..=period {
                let record = model
                    .emission_at(NonZeroU64::new(index).unwrap())
                    .unwrap()
                    .unwrap();

                assert_eq!(record.tick, index * cycle);
                assert!(record.event.pair().is_some());
                assert_eq!(record.a.0, 0);
                assert_eq!(record.c.0, H as u32);

                let pair = candidate_pair(record.a.0, record.tick, seed);

                assert_eq!(
                    pair,
                    candidate_pair(record.a.0, record.tick + period * cycle, seed,)
                );

                assert_ne!(
                    pair,
                    candidate_pair(record.a.0, record.tick + (period / 2) * cycle, seed,)
                );

                assert_eq!(
                    pair,
                    candidate_pair(record.a.0, record.tick, seed ^ 0x80008000,)
                );

                pairs.insert(pair);
            }

            if cycle == 256 {
                assert_eq!(pairs.len(), 16);
            } else {
                assert!((1530..=3060).contains(&pairs.len()));
            }

            println!(
                "M7B_DIVERSITY cycle={cycle} seed={seed:08x} period={period} distinct={}",
                pairs.len()
            );
        }
    }

    for seed in [0, 0x12345678, u32::MAX] {
        assert_eq!(
            candidate_pair(0, u64::MAX, seed),
            candidate_pair(0, 4095, seed)
        );
    }
}
