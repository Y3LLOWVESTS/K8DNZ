use std::collections::BTreeSet;
use std::num::NonZeroU64;

use k8dnz_core::fixed::turn32::Turn32;
use k8dnz_core::signal::token::Rgb;

use k8dnz_core::vision::math::descriptor::RecipeId;
use k8dnz_core::vision::math::ClosedForm;

use k8dnz_core::vision::wave_b_field::WaveBField;
use k8dnz_core::vision::VisionMachine;

const Q: i128 = 1i128 << 32;
const H: i128 = Q / 2;
const L: i128 = 65536;

const ALIAS: u32 = 0x80008000;

const SEEDS: [u32; 8] = [
    0,
    1,
    0x00004000,
    0x00008000,
    0x12345678,
    0xabcdef01,
    u32::MAX,
    ALIAS,
];

const RECIPES: [RecipeId; 2] = [RecipeId::FixedV1, RecipeId::ShiftedV1];

fn rgb_for_rank(rank: i128, brightness: i128) -> Rgb {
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

fn oracle_color(
    field: WaveBField,
    phase: Turn32,
    j: u32,
    n: u32,
    tick: u64,
    seed: u32,
) -> Option<Rgb> {
    if n == 0 || j > n {
        return None;
    }

    let p = i128::from(phase.0);
    let r = i128::from(tick % 65536);

    let w = if r <= 32768 { r } else { 65536 - r };

    let pulse = if r <= 32768 {
        0
    } else if r <= 49152 {
        r - 32768
    } else {
        65536 - r
    };

    let tri = if p <= H { H - 2 * p } else { 2 * p - 3 * H };

    let u = i128::from(seed >> 16);
    let low = i128::from(seed & 0xffff);

    let v = if low >= 32768 { low - L } else { low };

    let beta = match field {
        WaveBField::Triangle2 | WaveBField::Modulated2 => 2,
        _ => 7,
    };

    let common_pulse = match field {
        WaveBField::Modulated2 | WaveBField::Modulated7 => i128::from(seed >> 31) * pulse,
        _ => 0,
    };

    let amplitude = (v + beta * w) * L;

    let hue = (p
        + Q * i128::from(j) / (4 * i128::from(n))
        + 80 * r * L
        + (u + common_pulse) * L
        + amplitude * tri / H)
        .rem_euclid(Q);

    let brightness = 128 + 127 * i128::from(j) / i128::from(n);

    let rank = 6 * brightness * hue / Q;

    Some(rgb_for_rank(rank, brightness))
}

#[test]
fn vision_m7g_field_identifiers() {
    let mut identifiers = BTreeSet::new();

    for field in WaveBField::ALL {
        assert!(identifiers.insert(field.id()));
    }

    assert_eq!(WaveBField::Modulated7.id(), "wave-b2-v1-beta7");

    assert_eq!(identifiers.len(), 4);
}

#[test]
fn vision_m7g_full_surface_integer_oracle() {
    let phases = [
        0,
        1,
        0x3fffffff,
        0x40000000,
        0x40000001,
        0x7fffffff,
        0x80000000,
        0x80000001,
        0xc0000000,
        u32::MAX,
    ];

    let ticks = [
        0,
        255,
        256,
        32767,
        32768,
        32769,
        49152,
        65535,
        65536,
        u64::MAX,
    ];

    let mut checked = 0u64;

    for field in WaveBField::ALL {
        for seed in SEEDS {
            for p in phases {
                for t in ticks {
                    for j in [0, 1, 64, 127, 128] {
                        let phase = Turn32(p);

                        let actual = field.color_at(phase, j, 128, t, seed);

                        assert_eq!(actual, oracle_color(field, phase, j, 128, t, seed));

                        assert_eq!(actual, field.color_at(phase, j, 128, t % 65536, seed));

                        checked += 1;
                    }
                }
            }
        }

        assert_eq!(field.color_at(Turn32::ZERO, 0, 0, 0, 0), None);

        assert_eq!(field.color_at(Turn32::ZERO, 129, 128, 0, 0), None);
    }

    assert_eq!(checked, 16000);

    println!("M7G_SURFACE_ORACLE_CASES={checked}");
}

#[test]
fn vision_m7g_actual_motion_landing_gate() {
    let mut checked = 0u64;

    for recipe in RECIPES {
        let mut machine = VisionMachine::new(recipe.recipe(), 0).unwrap();

        let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

        let cycle = model.cycle_ticks().unwrap();
        let mut emissions = 0u64;

        for _ in 0..cycle * 3 {
            let record = machine.step().unwrap();

            let authorized = record.event.pair().is_some();

            if authorized {
                emissions += 1;

                assert_eq!(record.tick, emissions * cycle);
            }

            for field in WaveBField::ALL {
                for seed in SEEDS {
                    let pair = field.sample_landing(&record, seed);

                    assert_eq!(pair.is_some(), authorized);

                    if let Some(pair) = pair {
                        let n = record.total_climb_steps;

                        assert_eq!(
                            Some(pair.a),
                            oracle_color(field, record.a, n, n, record.tick, seed)
                        );

                        assert_eq!(
                            Some(pair.c),
                            oracle_color(field, record.c, n, n, record.tick, seed)
                        );
                    }

                    checked += 1;
                }
            }
        }

        assert_eq!(emissions, 3);
    }

    println!("M7G_MOTION_GATE_CASES={checked}");
}

#[test]
fn vision_m7g_seed_symmetry_and_break() {
    let mut checked = 0u64;

    for recipe in RECIPES {
        let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

        for n in 1..=129 {
            let record = model
                .emission_at(NonZeroU64::new(n).unwrap())
                .unwrap()
                .unwrap();

            for field in WaveBField::ALL {
                for seed in SEEDS {
                    let a = field.sample_landing(&record, seed).unwrap();

                    let b = field.sample_landing(&record, seed ^ ALIAS).unwrap();

                    if field.uses_seed_pulse() && n == 129 {
                        assert_ne!(a.a, b.a);
                        assert_ne!(a.c, b.c);
                    } else {
                        assert_eq!(a, b);
                    }

                    checked += 1;
                }
            }
        }
    }

    assert_eq!(checked, 8256);

    println!("M7G_ALIAS_COMPARISONS={checked}");
    println!("M7G_ALIAS_SPLIT_EMISSION=129");
}

#[test]
fn vision_m7g_orientation_and_invalid_record() {
    let model = ClosedForm::new(RecipeId::FixedV1.recipe(), 0).unwrap();

    let record = model
        .emission_at(NonZeroU64::new(129).unwrap())
        .unwrap()
        .unwrap();

    for field in WaveBField::ALL {
        for seed in SEEDS {
            let original = field.sample_landing(&record, seed).unwrap();

            let mut swapped = record.clone();

            swapped.a = record.c;
            swapped.c = record.a;

            let reversed = field.sample_landing(&swapped, seed).unwrap();

            assert_eq!(original.a, reversed.c);
            assert_eq!(original.c, reversed.a);

            let mut invalid = record.clone();

            invalid.a = Turn32(1);

            assert!(field.sample_landing(&invalid, seed).is_none());

            let mut invalid = record.clone();

            invalid.c = invalid.a;

            assert!(field.sample_landing(&invalid, seed).is_none());

            let mut invalid = record.clone();

            invalid.tick = 0;

            assert!(field.sample_landing(&invalid, seed).is_none());
        }
    }
}

#[test]
fn vision_m7g_complete_sampled_periods() {
    let mut checked = 0u64;

    for recipe in RECIPES {
        let model = ClosedForm::new(recipe.recipe(), 0).unwrap();

        let cycle = model.cycle_ticks().unwrap();

        let period = if cycle == 256 { 256 } else { 65536 };

        let records: Vec<_> = (1..=period)
            .map(|n| {
                model
                    .emission_at(NonZeroU64::new(n).unwrap())
                    .unwrap()
                    .unwrap()
            })
            .collect();

        for field in WaveBField::ALL {
            let mut counts = Vec::new();

            for seed in SEEDS {
                let mut distinct = BTreeSet::new();

                for record in &records {
                    let pair = field.sample_landing(record, seed).unwrap();

                    let n = record.total_climb_steps;

                    assert_eq!(
                        Some(pair.a),
                        oracle_color(field, record.a, n, n, record.tick, seed)
                    );

                    assert_eq!(
                        Some(pair.c),
                        oracle_color(field, record.c, n, n, record.tick, seed)
                    );

                    distinct.insert(pair.to_bytes());

                    checked += 1;
                }

                let first = field.sample_landing(&records[0], seed).unwrap();

                let halfway = field
                    .sample_landing(&records[(period / 2) as usize], seed)
                    .unwrap();

                let repeated = model
                    .emission_at(NonZeroU64::new(period + 1).unwrap())
                    .unwrap()
                    .unwrap();

                assert_eq!(Some(first), field.sample_landing(&repeated, seed));

                assert_ne!(first, halfway);

                counts.push(distinct.len());
            }

            let zero = counts[0];
            let min = *counts.iter().min().unwrap();
            let max = *counts.iter().max().unwrap();

            let expected = match (cycle, field) {
                (256, WaveBField::Triangle2) => (224, 224, 224),

                (256, WaveBField::Triangle7) => (241, 241, 241),

                (256, WaveBField::Modulated2) => (224, 224, 255),

                (256, WaveBField::Modulated7) => (241, 241, 256),

                (255, WaveBField::Triangle2) => (65072, 65060, 65096),

                (255, WaveBField::Triangle7) => (65093, 65059, 65094),

                (255, WaveBField::Modulated2) => (65072, 65060, 65121),

                (255, WaveBField::Modulated7) => (65093, 64945, 65093),

                _ => unreachable!(),
            };

            assert_eq!(
                (zero, min, max),
                expected,
                "cycle={cycle} field={}",
                field.id()
            );

            println!(
                "M7G_DIVERSITY cycle={cycle} field={} period={period} seed_zero={zero} min={min} max={max}",
                field.id()
            );
        }
    }

    assert_eq!(checked, 2105344);

    println!("M7G_PERIOD_ORACLE_PAIRS={checked}");
}
